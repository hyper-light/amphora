//! Amphora: the log's frame index and header read without the locks every page read took
//! (G3 step 2; docs/research/read-path.md fix 1(b); docs/design/store.md decision 40).
//!
//! Every page read took the read side of the `RwLock` over the log's shared state, then the frame
//! index's lock (`find_frame`) or the header's (`wal_header`): at 32 point readers those were the
//! three hottest leaves (`find_frame` 26.9%, `wal_header` 23.4%, `lock_shared_slow` 13.2%). This is
//! the way decision 40 kept, measured against the lock and two others (bench/records/
//! 2026-11-24-adacachy2-perf-reads-q5.md):
//!
//! - A page with no frame in the log is answered from an exact bitmap of the pages the log holds.
//! - A page the log holds is answered from the latest frame of each page in a table sharded by the
//!   page's hash, read under each shard's version (LeanStore's validate-after-read: a read whose
//!   version moved, or that finds a frame newer than its snapshot, is answered under the lock
//!   instead, never retried).
//!
//! What the structures hold is stamped with the index's generation. Appends (the only change made
//! often) update them in place, under the frame index's lock that every change already takes; any
//! other change (frames cut by a rollback or written again, the log restarted, a recovery or a
//! restore) moves the generation on, and the next reader rebuilds them from the index under its
//! lock. A reader that loaded a structure just before the generation moved still answers right:
//! frames cut or written again are past every committed snapshot, and a restart happens only when
//! no reader reads the log.

use crate::storage::sqlite3_ondisk::WalHeader;
use crate::storage::wal::{HeaderCell, PageFrames};
use crate::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};
use arc_swap::{ArcSwap, ArcSwapOption};
use rustc_hash::FxHashMap;
use std::sync::Arc;

/// Called with the frame index, under the index's lock.
pub(crate) type FromIndex<'a> = dyn FnMut(&FxHashMap<u64, PageFrames>) + 'a;
/// Takes the index's lock and calls what it is given with it.
pub(crate) type IndexUnderLock<'a> = dyn Fn(&mut FromIndex<'_>) + 'a;

/// What the lock-free path says of a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lookup {
    /// The snapshot holds no frame of the page: read it from the database file.
    Absent,
    /// The page's latest frame in the snapshot.
    Frame(u64),
    /// Not answered without the lock: look it up there.
    Ask,
}

/// The log's header, readable without its lock: its eight words under a sequence that is odd while
/// a writer changes them (a seqlock, as `crossbeam`'s `AtomicCell` keeps a value too wide for one
/// atomic). Written only by the header's guard, under the header's lock, so writers never race.
#[derive(Debug, Default)]
pub(crate) struct HeaderCopy {
    sequence: AtomicU64,
    words: [AtomicU32; 8],
}

impl HeaderCopy {
    pub(crate) fn new(header: &WalHeader) -> Self {
        let copy = Self::default();
        copy.store(header);
        copy
    }

    /// Called with the header's lock held.
    pub(crate) fn store(&self, header: &WalHeader) {
        let words = Self::words_of(header);
        let begun = self.sequence.load(Ordering::Relaxed).wrapping_add(1);
        self.sequence.store(begun, Ordering::Relaxed);
        fence(Ordering::Release);
        for (slot, word) in self.words.iter().zip(words) {
            slot.store(word, Ordering::Relaxed);
        }
        self.sequence
            .store(begun.wrapping_add(1), Ordering::Release);
    }

    /// The header as its last guard left it, or None while a guard is writing it (one attempt:
    /// the caller then takes the lock).
    pub(crate) fn load(&self) -> Option<WalHeader> {
        let before = self.sequence.load(Ordering::Acquire);
        if before % 2 == 1 {
            return None;
        }
        let mut words = [0u32; 8];
        for (word, slot) in words.iter_mut().zip(self.words.iter()) {
            *word = slot.load(Ordering::Relaxed);
        }
        fence(Ordering::Acquire);
        (self.sequence.load(Ordering::Relaxed) == before).then(|| Self::header_of(words))
    }

    fn words_of(header: &WalHeader) -> [u32; 8] {
        [
            header.magic,
            header.file_format,
            header.page_size,
            header.checkpoint_seq,
            header.salt_1,
            header.salt_2,
            header.checksum_1,
            header.checksum_2,
        ]
    }

    fn header_of(words: [u32; 8]) -> WalHeader {
        let [magic, file_format, page_size, checkpoint_seq, salt_1, salt_2, checksum_1, checksum_2] =
            words;
        WalHeader {
            magic,
            file_format,
            page_size,
            checkpoint_seq,
            salt_1,
            salt_2,
            checksum_1,
            checksum_2,
        }
    }
}

/// An exact set of the pages the log holds: one bit a page number, as many words as the highest
/// page the log has held needs (the log's own size; grown by doubling, so its copies cost O(1) a
/// page). Exact: it never says a page is held that isn't, past what was cut since it was built.
#[derive(Debug)]
struct PageBits {
    generation: u64,
    words: Box<[AtomicU64]>,
}

impl PageBits {
    fn with_words(generation: u64, count: usize) -> Self {
        Self {
            generation,
            words: (0..count).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn place(page: u64) -> Option<(usize, u64)> {
        let word = usize::try_from(page / 64).ok()?;
        Some((word, 1u64 << (page % 64)))
    }

    /// A page past the words is past every page the log holds: an append of one grows them before
    /// its frame is published (AUDIT 2.1, perf-B4: asking those under the lock sent half the
    /// lookup bench's reads there). None only for a page no word can number.
    fn holds(&self, page: u64) -> Option<bool> {
        let (word, bit) = Self::place(page)?;
        Some(
            self.words
                .get(word)
                .is_some_and(|value| value.load(Ordering::Acquire) & bit != 0),
        )
    }

    /// False when the page is past their reach: the caller grows them.
    fn set(&self, page: u64) -> bool {
        let Some((word, bit)) = Self::place(page) else {
            return false;
        };
        match self.words.get(word) {
            Some(slot) => {
                slot.fetch_or(bit, Ordering::Release);
                true
            }
            None => false,
        }
    }

    fn words_for(highest: u64) -> usize {
        usize::try_from(highest / 64)
            .ok()
            .and_then(|word| word.checked_add(1))
            .and_then(usize::checked_next_power_of_two)
            .unwrap_or(usize::MAX)
    }
}

/// Each page's latest frame, in shards that each carry a version. A shard's slots are
/// open-addressed with linear probing, kept at most half full (Knuth, TAOCP vol. 3 §6.4: at load
/// 1/2 a search that misses probes 2.5 slots expected, one that hits 1.5).
#[derive(Debug)]
struct Latest {
    generation: u64,
    shard_bits: u32,
    shards: Box<[Shard]>,
}

#[derive(Debug)]
struct Shard {
    version: AtomicU64,
    /// The page plus one; zero is an empty slot.
    keys: Box<[AtomicU64]>,
    frames: Box<[AtomicU64]>,
    used: AtomicU64,
}

/// Fibonacci hashing's multiplier, 2^64 divided by the golden ratio (Knuth, TAOCP vol. 3 §6.4): a
/// format constant, spreading consecutive page numbers over the shards and slots.
const FIBONACCI: u64 = 0x9E37_79B9_7F4A_7C15;

impl Latest {
    fn max_shard_count() -> usize {
        std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1)
            .checked_next_power_of_two()
            .unwrap_or(1)
    }

    fn shard_count_for(pages: usize) -> usize {
        let max_shards = Self::max_shard_count();
        let page_shards = pages
            .max(1)
            .checked_next_power_of_two()
            .unwrap_or(max_shards);
        max_shards.min(page_shards).max(1)
    }

    /// Shards: scaled smoothly with `pages` up to `available_parallelism().next_power_of_two()`;
    /// slots: twice `pages` distributed across shards, so each shard starts at most half full.
    fn sized(generation: u64, pages: usize) -> Self {
        Self::with_shards(generation, Self::shard_count_for(pages), pages)
    }

    fn with_shards(generation: u64, shard_count: usize, pages: usize) -> Self {
        let shard_count = shard_count.max(1);
        let shard_bits = shard_count.trailing_zeros();
        let slots = pages
            .checked_mul(2)
            .and_then(|slots| slots.checked_div(shard_count))
            .and_then(|slots| slots.checked_add(1))
            .and_then(usize::checked_next_power_of_two)
            .unwrap_or(1)
            .max(1);
        let shards = (0..shard_count)
            .map(|_| Shard {
                version: AtomicU64::new(0),
                keys: (0..slots).map(|_| AtomicU64::new(0)).collect(),
                frames: (0..slots).map(|_| AtomicU64::new(0)).collect(),
                used: AtomicU64::new(0),
            })
            .collect();
        Self {
            generation,
            shard_bits,
            shards,
        }
    }

    fn place(&self, page: u64) -> (Option<&Shard>, u64) {
        let hash = page.wrapping_mul(FIBONACCI);
        let shard = hash
            .checked_shr(64u32.saturating_sub(self.shard_bits))
            .unwrap_or(0);
        let shard = usize::try_from(shard)
            .ok()
            .filter(|_| self.shard_bits > 0)
            .unwrap_or(0);
        (self.shards.get(shard), hash)
    }

    /// Under the version check: the page's latest frame, None when it has none.
    fn get(&self, page: u64) -> Option<Option<u64>> {
        let (shard, hash) = self.place(page);
        let shard = shard?;
        let before = shard.version.load(Ordering::Acquire);
        if before % 2 == 1 {
            return None;
        }
        let key = page.checked_add(1)?;
        let mask = u64::try_from(shard.keys.len()).ok()?.checked_sub(1)?;
        let mut found = None;
        let mut slot = hash & mask;
        for _ in 0..shard.keys.len() {
            let index = usize::try_from(slot).ok()?;
            let seen = shard.keys.get(index)?.load(Ordering::Relaxed);
            if seen == 0 {
                break;
            }
            if seen == key {
                found = Some(shard.frames.get(index)?.load(Ordering::Relaxed));
                break;
            }
            slot = slot.wrapping_add(1) & mask;
        }
        fence(Ordering::Acquire);
        if shard.version.load(Ordering::Relaxed) == before {
            Some(found)
        } else {
            None
        }
    }

    /// Under the frame index's lock. False when the shard would pass half full: the caller
    /// rebuilds the table at twice its size.
    fn put(&self, page: u64, frame: u64) -> bool {
        let (Some(shard), hash) = self.place(page) else {
            return false;
        };
        let Some(key) = page.checked_add(1) else {
            return false;
        };
        let Ok(len) = u64::try_from(shard.keys.len()) else {
            return false;
        };
        let Some(mask) = len.checked_sub(1) else {
            return false;
        };
        let mut slot = hash & mask;
        for _ in 0..shard.keys.len() {
            let Ok(index) = usize::try_from(slot) else {
                return false;
            };
            let (Some(keys), Some(frames)) = (shard.keys.get(index), shard.frames.get(index))
            else {
                return false;
            };
            let seen = keys.load(Ordering::Relaxed);
            if seen == key || seen == 0 {
                if seen == 0 {
                    let used = shard.used.load(Ordering::Relaxed).saturating_add(1);
                    if used.saturating_mul(2) > len {
                        return false;
                    }
                    shard.used.store(used, Ordering::Relaxed);
                }
                let begun = shard.version.load(Ordering::Relaxed).wrapping_add(1);
                shard.version.store(begun, Ordering::Relaxed);
                fence(Ordering::Release);
                frames.store(frame, Ordering::Relaxed);
                keys.store(key, Ordering::Relaxed);
                shard
                    .version
                    .store(begun.wrapping_add(1), Ordering::Release);
                return true;
            }
            slot = slot.wrapping_add(1) & mask;
        }
        false
    }
}

/// The lock-free side of the log's frame index: one per log, never replaced, so a connection holds
/// it without the shared state's lock.
#[derive(Debug)]
pub(crate) struct ReadIndex {
    /// Moved on by every change to the index other than an append.
    generation: AtomicU64,
    bits: ArcSwap<PageBits>,
    latest: ArcSwap<Latest>,
    /// The log's header as the shared state holds it, set wherever that `Arc` is replaced.
    header: ArcSwapOption<HeaderCell>,
}

impl Default for ReadIndex {
    fn default() -> Self {
        // Generation 1: nothing is built for it until a reader builds it from the index.
        Self {
            generation: AtomicU64::new(1),
            bits: ArcSwap::from_pointee(PageBits::with_words(0, 0)),
            latest: ArcSwap::from_pointee(Latest::sized(0, 0)),
            header: ArcSwapOption::empty(),
        }
    }
}

impl ReadIndex {
    /// Called wherever the shared state's header `Arc` is set or replaced.
    pub(crate) fn set_header(&self, header: Arc<HeaderCell>) {
        self.header.store(Some(header));
    }

    /// The header without the shared state's lock or the header's, or None (then read it there).
    pub(crate) fn header(&self) -> Option<WalHeader> {
        self.header.load().as_ref()?.copy().load()
    }

    /// Any change to the index but an append: what was built is stale.
    pub(crate) fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    /// An append of `frame` holding `pages`, under the index's lock.
    pub(crate) fn appended(
        &self,
        index: &FxHashMap<u64, PageFrames>,
        pages: &mut dyn Iterator<Item = u64>,
        frame: u64,
    ) {
        let generation = self.generation.load(Ordering::Acquire);
        let bits = self.bits.load();
        if bits.generation != generation {
            return;
        }
        let latest = Some(self.latest.load()).filter(|latest| latest.generation == generation);
        let (mut grow_bits, mut grow_latest) = (false, false);
        for page in pages {
            grow_bits |= !bits.set(page);
            if let Some(latest) = &latest {
                grow_latest |= !latest.put(page, frame);
            }
        }
        if grow_bits || grow_latest {
            self.build(index, generation, grow_bits, grow_latest);
        }
    }

    /// Builds the bitmap and the table of latest frames from `index`, under its lock, for
    /// `generation`; at twice their size where an append outgrew them (`grow_bits`, `grow_latest`).
    fn build(
        &self,
        index: &FxHashMap<u64, PageFrames>,
        generation: u64,
        grow_bits: bool,
        grow_latest: bool,
    ) {
        let highest = index.keys().copied().max().unwrap_or(0);
        let previous = self.bits.load();
        let words =
            PageBits::words_for(highest).max(if grow_bits && previous.generation == generation {
                previous.words.len().saturating_mul(2)
            } else {
                0
            });
        let bits = PageBits::with_words(generation, words);
        for &page in index.keys() {
            bits.set(page);
        }
        let previous = self.latest.load();
        let slots: usize = previous.shards.iter().map(|shard| shard.keys.len()).sum();
        let shard_count = Latest::shard_count_for(index.len());
        let mut pages = index
            .len()
            .max(if grow_latest && previous.generation == generation {
                slots
            } else {
                0
            });
        // Keep `shard_count` fixed to `index.len()` while doubling `pages` on hash collisions:
        // at most `shard_count.ilog2() + 1` doublings suffice even if every page hits one shard.
        let max_doublings = shard_count.ilog2().saturating_add(1);
        for _ in 0..=max_doublings {
            let latest = Latest::with_shards(generation, shard_count, pages);
            let whole = index
                .iter()
                .all(|(&page, frames)| frames.last().is_none_or(|&frame| latest.put(page, frame)));
            if whole {
                self.latest.store(Arc::new(latest));
                break;
            }
            pages = pages.saturating_mul(2).max(1);
        }
        // The bitmap last: a reader that finds it current finds the table current too.
        self.bits.store(Arc::new(bits));
    }

    /// The page's latest frame in `min_frame ..= max_frame` without the index's lock, or `Ask`.
    /// `index` is called (to take the lock) only when what was built is stale.
    pub(crate) fn find(
        &self,
        page: u64,
        min_frame: u64,
        max_frame: u64,
        index: &IndexUnderLock<'_>,
    ) -> Lookup {
        let generation = self.generation.load(Ordering::Acquire);
        if self.bits.load().generation != generation {
            index(&mut |held| {
                let generation = self.generation.load(Ordering::Acquire);
                if self.bits.load().generation != generation {
                    self.build(held, generation, false, false);
                }
            });
        }
        let bits = self.bits.load();
        if bits.generation != generation {
            return Lookup::Ask;
        }
        match bits.holds(page) {
            Some(false) => return Lookup::Absent,
            None => return Lookup::Ask,
            Some(true) => {}
        }
        let latest = self.latest.load();
        if latest.generation != generation {
            return Lookup::Ask;
        }
        match latest.get(page) {
            None => Lookup::Ask,
            Some(None) => Lookup::Absent,
            Some(Some(frame)) if frame > max_frame => Lookup::Ask,
            Some(Some(frame)) if frame < min_frame => Lookup::Absent,
            Some(Some(frame)) => Lookup::Frame(frame),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latest_scales_shards_smoothly_with_page_count() {
        let max_shards = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1)
            .checked_next_power_of_two()
            .unwrap_or(1);

        assert_eq!(Latest::sized(1, 0).shards.len(), 1);
        assert_eq!(Latest::sized(1, 1).shards.len(), 1);
        assert_eq!(Latest::sized(1, 2).shards.len(), max_shards.min(2));
        assert_eq!(Latest::sized(1, 5).shards.len(), max_shards.min(8));
        assert_eq!(Latest::sized(1, 4096).shards.len(), max_shards);
    }

    #[test]
    fn read_index_grows_shards_and_answers_every_page() {
        let index = ReadIndex::default();
        assert_eq!(index.latest.load().shards.len(), 1);

        let mut map: FxHashMap<u64, PageFrames> = FxHashMap::default();
        // Start with 1 page -> builds 1-shard Latest.
        map.insert(1, PageFrames::One(10));
        let ask = |build: &mut FromIndex<'_>| build(&map);
        assert_eq!(index.find(1, 1, 100, &ask), Lookup::Frame(10));
        assert_eq!(index.find(2, 1, 100, &ask), Lookup::Absent);
        assert_eq!(index.latest.load().shards.len(), 1);

        // Grow smoothly to 512 pages via `appended`.
        for p in 2..=512u64 {
            let frame = p * 10;
            map.insert(p, PageFrames::One(frame));
            index.appended(&map, &mut std::iter::once(p), frame);
        }
        let expected_max = Latest::max_shard_count();
        assert_eq!(index.latest.load().shards.len(), expected_max);
        let ask = |build: &mut FromIndex<'_>| build(&map);
        for p in 1..=512u64 {
            assert_eq!(index.find(p, 1, 10_000, &ask), Lookup::Frame(p * 10));
        }
        assert_eq!(index.find(999, 1, 10_000, &ask), Lookup::Absent);
    }
}
