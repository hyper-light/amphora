//! A gateway's cache of range descriptors (docs/design/DISTRIBUTED.md, item 14.2): filled from
//! `Meta2` on a miss, kept inside a byte budget, and evicted by `SIEVE` (Zhang, Yang, Yue, Vigna
//! and Rashmi, "SIEVE is Simpler than LRU: an Efficient Turn-Key Eviction Algorithm for Web
//! Caches", NSDI 2024, Algorithm 1).
//!
//! Every byte is reserved when the cache is made: the cached ranges' first positions, sorted, in
//! one slab (a lookup is one binary search over it) and their entries in another, so neither a hit
//! nor a fill allocates. A hit changes nothing but its entry's visited bit, and only while it is
//! clear, so lookups through a shared reference write nothing on a hot entry; a fill or an eviction
//! takes the cache exclusively.

use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};

use super::RangeDescriptor;
use crate::reshard::Pos;

/// The bytes a gateway's cache may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetaCacheBudget {
    pub bytes: usize,
}

/// Why a cache can't be made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CacheRefusal {
    #[error("a budget of {bytes} bytes holds no entry")]
    TooSmall { bytes: usize },
}

/// What [`MetaCache::fill`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Filled {
    New,
    /// The same descriptor was cached already.
    Already,
    /// A cached range it overlaps is newer: it was fetched before a change the cache has seen.
    Stale,
}

/// What the cache has done since it was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
    pub fills: u64,
    pub evictions: u64,
    pub invalidations: u64,
}

/// No entry: the end of the `SIEVE` queue.
const NONE: u32 = u32::MAX;

#[derive(Debug)]
struct Entry {
    desc: RangeDescriptor,
    visited: AtomicBool,
    /// The entry filled next after this one, toward the queue's head.
    newer: u32,
    /// The entry filled just before it, toward the tail.
    older: u32,
}

/// The cache: `starts` sorted, `slots[i]` the entry of `starts[i]`, and the `SIEVE` queue linked
/// through the entries from `tail` (oldest) to `head` (newest).
#[derive(Debug)]
pub struct MetaCache {
    starts: Vec<Pos>,
    slots: Vec<u32>,
    entries: Vec<Entry>,
    free: Vec<u32>,
    head: u32,
    tail: u32,
    hand: u32,
    capacity: usize,
    stats: CacheStats,
}

/// The bytes one entry reserves: its first position, its slot, the entry and its place on the
/// free list.
fn entry_bytes() -> usize {
    size_of::<Pos>()
        .saturating_add(size_of::<u32>())
        .saturating_add(size_of::<Entry>())
        .saturating_add(size_of::<u32>())
}

impl MetaCache {
    /// The most entries `budget` holds, beside the cache's own fields.
    #[must_use]
    pub fn capacity_for(budget: MetaCacheBudget) -> usize {
        let entries = budget
            .bytes
            .saturating_sub(size_of::<Self>())
            .checked_div(entry_bytes())
            .unwrap_or(0);
        entries.min(usize::try_from(NONE).unwrap_or(usize::MAX))
    }

    /// The budget holding `entries` entries.
    #[must_use]
    pub fn budget_for(entries: usize) -> Option<MetaCacheBudget> {
        let bytes = entries
            .checked_mul(entry_bytes())?
            .checked_add(size_of::<Self>())?;
        Some(MetaCacheBudget { bytes })
    }

    /// A cache reserving all it will hold out of `budget` now.
    pub fn new(budget: MetaCacheBudget) -> Result<Self, CacheRefusal> {
        let capacity = Self::capacity_for(budget);
        if capacity == 0 {
            return Err(CacheRefusal::TooSmall {
                bytes: budget.bytes,
            });
        }
        Ok(Self {
            starts: Vec::with_capacity(capacity),
            slots: Vec::with_capacity(capacity),
            entries: Vec::with_capacity(capacity),
            free: Vec::with_capacity(capacity),
            head: NONE,
            tail: NONE,
            hand: NONE,
            capacity,
            stats: CacheStats::default(),
        })
    }

    /// The bytes the cache holds: its fields and every slab as reserved.
    #[must_use]
    pub fn charged_bytes(&self) -> usize {
        let slab = |len: usize, each: usize| len.saturating_mul(each);
        size_of::<Self>()
            .saturating_add(slab(self.starts.capacity(), size_of::<Pos>()))
            .saturating_add(slab(self.slots.capacity(), size_of::<u32>()))
            .saturating_add(slab(self.entries.capacity(), size_of::<Entry>()))
            .saturating_add(slab(self.free.capacity(), size_of::<u32>()))
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.starts.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.starts.is_empty()
    }

    #[must_use]
    pub fn stats(&self) -> CacheStats {
        self.stats
    }

    fn entry(&self, slot: u32) -> Option<&Entry> {
        self.entries.get(usize::try_from(slot).ok()?)
    }

    fn entry_mut(&mut self, slot: u32) -> Option<&mut Entry> {
        self.entries.get_mut(usize::try_from(slot).ok()?)
    }

    /// The index in `starts` of the cached range holding `pos`.
    fn holding(&self, pos: Pos) -> Option<(usize, &Entry)> {
        let i = self.starts.partition_point(|&s| s <= pos).checked_sub(1)?;
        let entry = self.entry(*self.slots.get(i)?)?;
        if entry.desc.span.contains(pos) {
            Some((i, entry))
        } else {
            None
        }
    }

    /// The cached descriptor of the range holding `pos`.
    pub fn lookup(&self, pos: Pos) -> Option<RangeDescriptor> {
        let (_, entry) = self.holding(pos)?;
        // A hint for eviction only: nothing else is published through it.
        if !entry.visited.load(Ordering::Relaxed) {
            entry.visited.store(true, Ordering::Relaxed);
        }
        Some(entry.desc)
    }

    /// Drop the cached range holding `pos` (a group refused a route by it as stale).
    pub fn invalidate(&mut self, pos: Pos) -> bool {
        let Some((i, _)) = self.holding(pos) else {
            return false;
        };
        let removed = self.remove_at(i);
        if removed {
            self.stats.invalidations = self.stats.invalidations.saturating_add(1);
        }
        removed
    }

    /// The index in `starts` of a cached range sharing a position with `desc`'s.
    fn overlapping(&self, desc: &RangeDescriptor) -> Option<usize> {
        let span = desc.span;
        let before = self
            .starts
            .partition_point(|&s| s <= span.lo())
            .checked_sub(1);
        if let Some(i) = before
            && self
                .slots
                .get(i)
                .and_then(|&s| self.entry(s))
                .is_some_and(|e| e.desc.span.meets(&span))
        {
            return Some(i);
        }
        let next = self.starts.partition_point(|&s| s < span.lo());
        if self.starts.get(next).is_some_and(|&s| s <= span.hi()) {
            Some(next)
        } else {
            None
        }
    }

    /// Cache `desc`, fetched from `Meta2`. Cached ranges it overlaps were fetched before the
    /// change that made it and are dropped; if one of them is newer than it, `desc` is the stale
    /// one, and is not cached.
    pub fn fill(&mut self, desc: RangeDescriptor) -> Filled {
        for _ in 0..=self.starts.len() {
            let Some(i) = self.overlapping(&desc) else {
                break;
            };
            let Some(old) = self
                .slots
                .get(i)
                .and_then(|&s| self.entry(s))
                .map(|e| e.desc)
            else {
                break;
            };
            if old == desc {
                return Filled::Already;
            }
            if old.epoch > desc.epoch {
                return Filled::Stale;
            }
            self.remove_at(i);
        }
        if self.free.is_empty() && self.entries.len() >= self.capacity {
            self.evict();
        }
        let Some(slot) = self.take_slot(desc) else {
            return Filled::Stale;
        };
        let at = self.starts.partition_point(|&s| s < desc.span.lo());
        if at > self.starts.len() || self.starts.len() >= self.capacity {
            return Filled::Stale;
        }
        self.starts.insert(at, desc.span.lo());
        self.slots.insert(at, slot);
        self.link_head(slot);
        self.stats.fills = self.stats.fills.saturating_add(1);
        Filled::New
    }

    /// A slot holding `desc`, unvisited and unlinked: a freed one, or a new one while the slab
    /// has room.
    fn take_slot(&mut self, desc: RangeDescriptor) -> Option<u32> {
        if let Some(slot) = self.free.pop() {
            let entry = self.entry_mut(slot)?;
            entry.desc = desc;
            *entry.visited.get_mut() = false;
            return Some(slot);
        }
        if self.entries.len() >= self.capacity {
            return None;
        }
        let slot = u32::try_from(self.entries.len()).ok()?;
        self.entries.push(Entry {
            desc,
            visited: AtomicBool::new(false),
            newer: NONE,
            older: NONE,
        });
        Some(slot)
    }

    fn link_head(&mut self, slot: u32) {
        let head = self.head;
        if let Some(e) = self.entry_mut(slot) {
            e.newer = NONE;
            e.older = head;
        }
        match self.entry_mut(head) {
            Some(h) => h.newer = slot,
            None => self.tail = slot,
        }
        self.head = slot;
    }

    fn unlink(&mut self, slot: u32) {
        let Some((newer, older)) = self.entry(slot).map(|e| (e.newer, e.older)) else {
            return;
        };
        if self.hand == slot {
            self.hand = newer;
        }
        match self.entry_mut(newer) {
            Some(n) => n.older = older,
            None => self.head = older,
        }
        match self.entry_mut(older) {
            Some(o) => o.newer = newer,
            None => self.tail = newer,
        }
    }

    /// Remove the range at `i` in `starts`, freeing its slot.
    fn remove_at(&mut self, i: usize) -> bool {
        if i >= self.starts.len() || i >= self.slots.len() {
            return false;
        }
        self.starts.remove(i);
        let slot = self.slots.remove(i);
        self.unlink(slot);
        if self.free.len() < self.capacity {
            self.free.push(slot);
        }
        true
    }

    /// `SIEVE`'s eviction: from the hand (the tail at first) toward the head, clear each visited
    /// entry's bit and pass it, and evict the first unvisited one, leaving the hand at the entry
    /// newer than it. One pass clears every bit, so the second ends it.
    fn evict(&mut self) {
        let mut slot = if self.hand == NONE {
            self.tail
        } else {
            self.hand
        };
        let budget = self.entries.len().saturating_mul(2).saturating_add(1);
        for _ in 0..budget {
            let Some(entry) = self.entry(slot) else {
                return;
            };
            if entry.visited.load(Ordering::Relaxed) {
                entry.visited.store(false, Ordering::Relaxed);
                slot = if entry.newer == NONE {
                    self.tail
                } else {
                    entry.newer
                };
                continue;
            }
            let lo = entry.desc.span.lo();
            self.hand = slot;
            if let Ok(i) = self.starts.binary_search(&lo)
                && self.remove_at(i)
            {
                self.stats.evictions = self.stats.evictions.saturating_add(1);
            }
            return;
        }
    }
}
