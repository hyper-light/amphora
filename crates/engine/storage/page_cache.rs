use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::{Arc, Weak};
use intrusive_collections::{intrusive_adapter, LinkedList, LinkedListLink};
use rustc_hash::{FxHashMap as HashMap, FxHashSet};
use tracing::trace;

use crate::{
    storage::{btree::PinGuard, sqlite3_ondisk::DatabaseHeader},
    turso_assert,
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

/// An entry in the page cache.
///
/// The entry is stored in the intrusive linked list in PageCache::list`.
struct PageCacheEntry {
    /// Key identifying this page
    key: PageCacheKey,
    /// The cached page
    page: PageRef,
    /// Intrusive link for SIEVE queue
    link: LinkedListLink,
}

intrusive_adapter!(EntryAdapter = Box<PageCacheEntry>: PageCacheEntry { link: LinkedListLink });

/// What the cache's map holds for a page: its entry in the queue, and what a
/// hit needs without reaching the entry, so a hit under the shared lock reads
/// only what the map owns (`get_shared`; docs/design/executor.md, decision 7;
/// QT.3).
struct Slot {
    entry: *mut PageCacheEntry,
    /// The entry's page. Weak, so `evictable`'s count of holders stays the
    /// entry's and its readers'; it upgrades while the entry holds the page,
    /// which is until the entry leaves the map under the exclusive lock.
    page: Weak<Page>,
    /// Reference counter (SIEVE/GClock): starts at zero, bumped on access,
    /// decremented during eviction, only pages at 0 are evicted. Atomic so that
    /// a hit bumps it under the cache's shared lock; the sweep that decrements
    /// it holds the exclusive lock, so a bump never races a decrement, and two
    /// hits at once may count as one.
    ref_bit: AtomicU8,
}

impl Slot {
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

impl PageCacheEntry {
    fn new(key: PageCacheKey, page: PageRef) -> Box<Self> {
        Box::new(Self {
            key,
            page,
            link: LinkedListLink::new(),
        })
    }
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

/// PageCache implements a variation of the SIEVE algorithm that maintains an intrusive linked list queue of
/// pages which keep a 'reference_bit' to determine how recently/frequently the page has been accessed.
/// The bit is set to `Clear` on initial insertion and then bumped on each access and decremented
/// during eviction scans.
///
/// The ring is circular. `clock_hand` points at the tail (LRU).
/// Sweep order follows next: tail (LRU) -> head (MRU) -> .. -> tail
/// New pages are inserted after the clock hand in the `next` direction,
/// which places them at head (MRU) (i.e. `tail.next` is the head).
#[cfg_attr(feature = "aristo-instr", derive(aristo::instrument::Inspect))]
pub struct PageCache {
    /// Capacity in pages
    capacity: usize,
    /// Map of Key -> pointer to entry in the queue
    map: HashMap<PageCacheKey, Slot>,
    /// The eviction queue (intrusive doubly-linked list)
    queue: LinkedList<EntryAdapter>,
    /// Clock hand cursor for SIEVE eviction (pointer to an entry in the queue, or null)
    clock_hand: *mut PageCacheEntry,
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
    /// Amphora: spare pages taken by misses so far.
    recycled: u64,
    /// Amphora (W3E): clean cached pages loaded from WAL frames, bounded by `map.len()`.
    /// Lets snapshot advance and idle-reader reclamation evict superseded/backfilled WAL-frame
    /// `Arc<Buffer>` references in O(|wal_frames|) without scanning hot `Version::File` pages.
    wal_frames: FxHashSet<PageCacheKey>,
}

unsafe impl Send for PageCache {}
unsafe impl Sync for PageCache {}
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
        let spill_threshold = (capacity * DEFAULT_SPILL_THRESHOLD_PERCENT) / 100;
        Self {
            capacity,
            map: HashMap::default(),
            queue: LinkedList::new(EntryAdapter::new()),
            clock_hand: std::ptr::null_mut(),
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

    /// Amphora (decision 42): spare pages misses have taken.
    pub fn recycled(&self) -> u64 {
        self.recycled
    }

    /// Advances the clock hand to the next entry in the circular queue.
    /// Follows the "next" direction: from tail/LRU through the list back to tail.
    /// With our insertion-after-hand strategy, this moves through entries in age order.
    fn advance_clock_hand(&mut self) {
        if self.clock_hand.is_null() {
            return;
        }

        unsafe {
            let mut cursor = self.queue.cursor_mut_from_ptr(self.clock_hand);
            cursor.move_next();

            if cursor.get().is_some() {
                self.clock_hand =
                    cursor.as_cursor().get().unwrap() as *const _ as *mut PageCacheEntry;
            } else {
                // Reached end, wrap to front
                let front_cursor = self.queue.front_mut();
                if front_cursor.get().is_some() {
                    self.clock_hand =
                        front_cursor.as_cursor().get().unwrap() as *const _ as *mut PageCacheEntry;
                } else {
                    self.clock_hand = std::ptr::null_mut();
                }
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
                let slot = self
                    .map
                    .get(&key)
                    .ok_or_else(|| CacheError::InternalError("a held key has no entry".into()))?;
                // SAFETY: a slot's entry points into `queue`, which holds it while the map does.
                let entry = unsafe { &*slot.entry };
                Ok(Some(entry.page.clone()))
            }
            Err(error) => Err(error),
        }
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

        if let Some(slot) = self.map.get_mut(&key) {
            let entry = unsafe { &mut *slot.entry };
            let p = &entry.page;

            if !p.is_loaded() && !p.is_locked() {
                // evict, then continue with fresh insert
                self._delete(key, true)?;
                // Proceed to insert new entry
            } else {
                slot.bump_ref();
                if update_in_place {
                    // Track evictable count change if page state differs
                    let old_evictable = Self::counted_as_evictable(&entry.page);
                    let new_evictable = Self::counted_as_evictable(&value);
                    if old_evictable && !new_evictable {
                        self.evictable_count = self.evictable_count.saturating_sub(1);
                    } else if !old_evictable && new_evictable {
                        self.evictable_count += 1;
                    }
                    slot.page = Arc::downgrade(&value);
                    let tracks_wal = value.has_shared_wal_version() && !value.is_dirty();
                    entry.page = value;
                    if tracks_wal {
                        self.wal_frames.insert(key);
                    } else {
                        self.wal_frames.remove(&key);
                    }
                    return Ok(());
                } else {
                    // Amphora (QT.6): a typed refusal, not a panic: the first copy stays.
                    if !Arc::ptr_eq(&entry.page, &value) {
                        return Err(CacheError::KeyHeld);
                    }
                    return Err(CacheError::KeyExists);
                }
            }
        }

        // Key doesn't exist, proceed with new entry
        self.make_room_for(1, bypass_capacity)?;

        // Track evictable count for the new page
        let is_evictable = Self::counted_as_evictable(&value);
        let tracks_wal = value.has_shared_wal_version() && !value.is_dirty();

        let slot_page = Arc::downgrade(&value);
        let entry = PageCacheEntry::new(key, value);

        // Amphora (decision 19, lane Q2): a new page joins just behind the hand, where the sweep
        // looks last, so the hand reaches it after every page already cached. Inserted just after
        // the hand, a page read once was the next one examined. At the queue's back it came after
        // only the pages between the hand and the back: with the hand 143 pages from the back after
        // point lookups, a count's 607 pages evicted one another before each was read again.
        let entry_ptr = if self.clock_hand.is_null() {
            self.queue.push_back(entry);
            self.queue.back().get().map(std::ptr::from_ref)
        } else {
            // SAFETY: the hand points into `queue` whenever it is not null.
            let mut hand = unsafe { self.queue.cursor_mut_from_ptr(self.clock_hand) };
            hand.insert_before(entry);
            hand.peek_prev().get().map(std::ptr::from_ref)
        }
        .ok_or_else(|| CacheError::InternalError("Failed to get inserted entry pointer".into()))?
        .cast_mut();
        self.map.insert(
            key,
            Slot {
                entry: entry_ptr,
                page: slot_page,
                ref_bit: AtomicU8::new(CLEAR),
            },
        );
        if self.clock_hand.is_null() {
            self.clock_hand = entry_ptr;
        }

        // Update evictable count after successful insertion
        if is_evictable {
            self.evictable_count += 1;
        }
        if tracks_wal {
            self.wal_frames.insert(key);
        }

        Ok(())
    }

    fn _delete(&mut self, key: PageCacheKey, clean_page: bool) -> Result<(), CacheError> {
        let Some(entry_ptr) = self.map.get(&key).map(|slot| slot.entry) else {
            return Ok(());
        };

        let entry = unsafe { &mut *entry_ptr };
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

        // Track evictable count before removing
        let was_evictable = Self::counted_as_evictable(page);

        if clean_page {
            page.clear_loaded();
            let _ = page.get().take_buffer();
        }

        // Remove from map first
        self.map.remove(&key);
        self.wal_frames.remove(&key);

        // If clock hand points to this entry, advance it before removing
        if self.clock_hand == entry_ptr {
            self.advance_clock_hand();
            // If hand is still pointing to the same entry after advance, we're removing the last entry
            if self.clock_hand == entry_ptr {
                self.clock_hand = std::ptr::null_mut();
            }
        }

        // Remove the entry from the queue
        unsafe {
            let mut cursor = self.queue.cursor_mut_from_ptr(entry_ptr);
            cursor.remove();
        }

        // Update evictable count after successful removal
        if was_evictable {
            self.evictable_count = self.evictable_count.saturating_sub(1);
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
        let Some(slot) = self.map.get(key) else {
            return Ok(None);
        };

        let entry = unsafe { &*slot.entry };
        let page = entry.page.clone();

        // Because we can abort a read_page completion, this means a page can be in the cache but be unloaded and unlocked.
        // However, if we do not evict that page from the page cache, we will return an unloaded page later which will trigger
        // assertions later on. This is worsened by the fact that page cache is not per `Statement`, so you can abort a completion
        // in one Statement, and trigger some error in the next one if we don't evict the page here.
        if !page.is_loaded() && !page.is_locked() {
            self.delete(*key)?;
            return Ok(None);
        }

        slot.bump_ref();
        Ok(Some(page))
    }

    /// A lookup under the cache's shared lock: a hit takes no exclusive lock,
    /// so lookups by many readers at once (a B-tree descent's three or four
    /// pages each) don't serialize on the cache (docs/design/executor.md,
    /// decision 7; QT.3).
    #[inline]
    pub fn get_shared(&self, key: &PageCacheKey) -> SharedLookup {
        let Some(slot) = self.map.get(key) else {
            return SharedLookup::Miss;
        };
        // The entry holds the page while its slot is in the map, and both
        // leave only under the exclusive lock, so the upgrade fails only if
        // that ever stops holding: then the exclusive path decides.
        let Some(page) = slot.page.upgrade() else {
            return SharedLookup::NeedsExclusive;
        };
        // `get` deletes such a page, which takes the exclusive lock.
        if !page.is_loaded() && !page.is_locked() {
            return SharedLookup::NeedsExclusive;
        }
        slot.bump_ref();
        SharedLookup::Hit(page)
    }

    #[inline]
    pub fn peek(&mut self, key: &PageCacheKey, touch: bool) -> Option<PageRef> {
        let slot = self.map.get(key)?;
        let entry = unsafe { &*slot.entry };
        let page = entry.page.clone();
        if touch {
            slot.bump_ref();
        }
        Some(page)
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
        self.spill_threshold = ((new_cap * DEFAULT_SPILL_THRESHOLD_PERCENT) / 100).max(1);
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
            .filter(|slot| {
                let entry = unsafe { &*slot.entry };
                Self::evictable(&entry.page)
            })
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
        if let Some(entry_ptr) = self.map.get(&key).map(|slot| slot.entry) {
            let entry = unsafe { &*entry_ptr };
            let page = &entry.page;
            // Page was evictable (clean or spilled) before becoming dirty,
            // now it's dirty && !spilled, so not evictable
            if page.get().id() != DatabaseHeader::PAGE_ID {
                // Only decrement if we were counting it as evictable
                // (it was clean or spilled before this call)
                self.evictable_count = self.evictable_count.saturating_sub(1);
            }
        }
    }

    /// Notify the cache that a page has been spilled.
    /// This should be called when a page transitions from dirty to spilled.
    /// The page must already be in the cache.
    pub fn notify_page_spilled(&mut self, key: PageCacheKey) {
        if let Some(entry_ptr) = self.map.get(&key).map(|slot| slot.entry) {
            let entry = unsafe { &*entry_ptr };
            let page = &entry.page;
            // Page was dirty && !spilled (not evictable), now it's spilled (evictable)
            if page.get().id() != DatabaseHeader::PAGE_ID {
                self.evictable_count += 1;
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

        for entry_ptr in self.map.values().map(|slot| slot.entry) {
            let entry = unsafe { &*entry_ptr };
            let page = &entry.page;
            if Self::spillable(page) {
                spillable.push(PinGuard::new(page.clone()));
            }
            if spillable.len() >= max_pages {
                break;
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

    /// Ensures at least `n` free slots are available
    ///
    /// Uses the SIEVE algorithm to evict pages if necessary:
    /// Start at clock hand position
    /// If page ref_bit > 0, decrement and continue
    /// If page ref_bit == 0 and evictable, evict it
    /// If page is unevictable (dirty/locked/pinned), continue sweep
    /// On sweep, pages with ref_bit > 0 are given a second chance by decrementing
    /// their ref_bit and leaving them in place; only pages with ref_bit == 0 are evicted.
    ///
    /// Returns `CacheError::Full` if not enough pages can be evicted
    ///
    /// Verification-only: the `aristo-instr` `expose_pub` raises this to a public
    /// `inspect_make_room_for()` so the aretta-books page-cache conformance harness
    /// can drive the real SIEVE eviction sweep directly (aretta-books accessor A-29).
    /// This exposes an existing internal eviction primitive; it adds no new
    /// behaviour. NEVER use in production.
    #[cfg_attr(
        feature = "aristo-instr",
        aristo::instrument::expose_pub(as = "inspect_make_room_for")
    )]
    fn make_room_for(&mut self, n: usize, bypass_capacity: bool) -> Result<(), CacheError> {
        if bypass_capacity {
            return Ok(());
        }
        if n > self.capacity {
            return Err(CacheError::Full);
        }

        let target_len = self.capacity - n;
        while self.len() > target_len {
            self.evict_one()?;
        }
        Ok(())
    }

    #[inline]
    fn evictable(page: &PageRef) -> bool {
        (!page.is_dirty() || page.is_spilled())
            && !page.is_locked()
            && !page.is_pinned()
            && page.get().id().ne(&DatabaseHeader::PAGE_ID)
            && Arc::strong_count(page) == 1
    }

    /// Evicts a single page using the SIEVE algorithm
    fn evict_one(&mut self) -> Result<(), CacheError> {
        if self.len() == 0 {
            return Err(CacheError::InternalError(
                "Cannot evict from empty cache".into(),
            ));
        }

        let mut examined = 0usize;
        let max_examinations = self.len().saturating_mul(REF_MAX as usize + 1);

        while examined < max_examinations {
            // Clock hand should never be null here since we checked len() > 0
            turso_assert!(
                !self.clock_hand.is_null(),
                "page_cache: clock hand is null during eviction",
                { "entries": self.len() }
            );

            let entry_ptr = self.clock_hand;
            let entry = unsafe { &mut *entry_ptr };
            let key = entry.key;
            let page = &entry.page;

            let evictable = Self::evictable(page);

            let ref_count = self.map.get(&key).map_or(CLEAR, Slot::ref_count);
            if evictable && ref_count == CLEAR {
                turso_assert!(
                    Self::counted_as_evictable(page),
                    "mismatched evictable count state"
                );

                // Evict this entry
                self.advance_clock_hand();
                // Check if clock hand wrapped back to the same entry (meaning this is the only/last entry)
                if self.clock_hand == entry_ptr {
                    self.clock_hand = std::ptr::null_mut();
                }

                self.map.remove(&key);
                self.wal_frames.remove(&key);
                // Clean the page
                page.clear_loaded();
                // Amphora (decision 42): a plain page no one else holds keeps its buffer, to be
                // the next miss's (`take_spare`); a shared page's buffer is the pool's.
                let spare = page.is_plain() && !page.is_shared();
                if !spare {
                    let _ = page.get().take_buffer();
                }

                // Remove from queue
                let removed = unsafe {
                    let mut cursor = self.queue.cursor_mut_from_ptr(entry_ptr);
                    cursor.remove()
                };
                if spare {
                    self.spare = removed.map(|entry| entry.page);
                }

                // Update evictable count after successful eviction
                self.evictable_count = self.evictable_count.saturating_sub(1);

                return Ok(());
            } else if evictable {
                // Decrement ref bit and continue
                if let Some(slot) = self.map.get(&key) {
                    slot.decrement_ref();
                }
                self.advance_clock_hand();
                examined += 1;
            } else {
                // Skip unevictable page
                self.advance_clock_hand();
                examined += 1;
            }
        }

        Err(CacheError::Full)
    }

    pub fn clear(&mut self, clear_dirty: bool) -> Result<(), CacheError> {
        // Check all pages are clean
        for entry_ptr in self.map.values().map(|slot| slot.entry) {
            let entry = unsafe { &*entry_ptr };
            if entry.page.is_dirty() && !clear_dirty {
                return Err(CacheError::Dirty {
                    pgno: entry.page.get().id(),
                });
            }
        }

        // Clean all pages
        for entry_ptr in self.map.values().map(|slot| slot.entry) {
            let entry = unsafe { &*entry_ptr };
            entry.page.clear_loaded();
            let _ = entry.page.get().take_buffer();
        }

        self.map.clear();
        self.wal_frames.clear();
        self.queue.clear();
        self.clock_hand = std::ptr::null_mut();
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
    /// cursor, pin, I/O lock, or dirty state). Note: `slot.page.upgrade()` temporarily holds a
    /// second strong reference beside `entry.page`, so `strong_count == 2` means unreferenced
    /// outside this cache.
    #[inline]
    fn clean_unheld_upgraded(page: &PageRef) -> bool {
        !page.is_dirty() && !page.is_locked() && !page.is_pinned() && Arc::strong_count(page) == 2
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
            let Some(page) = self.map.get(&key).and_then(|slot| slot.page.upgrade()) else {
                stale_tracking.push(key);
                continue;
            };
            let Some((generation, frame)) = page.shared_wal_version() else {
                stale_tracking.push(key);
                continue;
            };
            if Self::clean_unheld_upgraded(&page)
                && should_evict(page.get().id(), generation, frame)
            {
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
        for (&key, slot) in &self.map {
            let Some(page) = slot.page.upgrade() else {
                continue;
            };
            if !page.is_shared() || !Self::clean_unheld_upgraded(&page) {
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
            .filter_map(|(key, slot)| {
                let entry = unsafe { &*slot.entry };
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

        let mut cursor = self.queue.front();
        let mut i = 0;
        while let Some(entry) = cursor.get() {
            let page = &entry.page;
            tracing::debug!(
                "slot={}, page={:?}, flags={}, pin_count={}, ref_bit={:?}",
                i,
                entry.key,
                page.get().flags.load(Ordering::SeqCst),
                page.get().pin_count.load(Ordering::SeqCst),
                self.map.get(&entry.key).map_or(CLEAR, Slot::ref_count),
            );
            cursor.move_next();
            i += 1;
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
    fn verify_cache_integrity(&self) {
        use rustc_hash::FxHashSet as HashSet;

        let map_len = self.map.len();

        // Count entries in queue
        let mut queue_len = 0;
        let mut cursor = self.queue.front();
        let mut seen_keys = HashSet::default();

        while let Some(entry) = cursor.get() {
            queue_len += 1;
            seen_keys.insert(entry.key);
            cursor.move_next();
        }

        assert_eq!(map_len, queue_len, "map and queue length mismatch");
        assert_eq!(map_len, seen_keys.len(), "duplicate keys in queue");

        // Verify all map entries are in queue
        for &key in self.map.keys() {
            assert!(seen_keys.contains(&key), "map key not in queue");
        }
        for &key in &self.wal_frames {
            assert!(
                self.map.contains_key(&key),
                "wal_frames key not present in map"
            );
        }

        // Verify clock hand
        if !self.clock_hand.is_null() {
            assert!(map_len > 0, "clock hand set but map is empty");
            let hand_key = unsafe { (*self.clock_hand).key };
            assert!(
                self.map.contains_key(&hand_key),
                "clock hand points to non-existent entry"
            );
        } else {
            assert_eq!(map_len, 0, "clock hand null but map not empty");
        }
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

        // Walk the queue: count entries and collect distinct keys.
        let mut queue_len = 0;
        let mut cursor = self.queue.front();
        let mut seen_keys = HashSet::default();
        while let Some(entry) = cursor.get() {
            queue_len += 1;
            seen_keys.insert(entry.key);
            cursor.move_next();
        }

        // map.len() == queue length.
        if map_len != queue_len {
            return false;
        }
        // map.len() == count of distinct keys seen in queue (no duplicates).
        if map_len != seen_keys.len() {
            return false;
        }
        // Every map key present in the queue.
        for &key in self.map.keys() {
            if !seen_keys.contains(&key) {
                return false;
            }
        }
        // clock_hand consistency: non-null => map non-empty AND hand key
        // in map; null => map empty.
        if !self.clock_hand.is_null() {
            if map_len == 0 {
                return false;
            }
            let hand_key = unsafe { (*self.clock_hand).key };
            if !self.map.contains_key(&hand_key) {
                return false;
            }
        } else if map_len != 0 {
            return false;
        }

        true
    }

    #[cfg(test)]
    fn ref_of(&self, key: &PageCacheKey) -> Option<u8> {
        self.map.get(key).map(Slot::ref_count)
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
