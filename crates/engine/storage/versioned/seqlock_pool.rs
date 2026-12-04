//! Amphora: buffer-pool frames read under a sequence check, never a lock, kept in slabs grown on
//! demand under an adaptive replacement policy (`docs/CONCURRENCY_DESIGN.md` Phase 1 Item 1.4,
//! §5.1 risk 2).
//!
//! A frame is a page of atomic words under a sequence that is odd while a writer holds the frame
//! (LeanStore's optimistic latch: Leis et al., "LeanStore", ICDE 2018). A reader loads the
//! sequence, the words it needs (relaxed), an acquire fence, and the sequence again: equal and even,
//! the words are one writer's whole image (Boehm, "Can Seqlocks Get Along with Programming Language
//! Memory Models?", MSPC 2012). It loads only the words it asks for, a point lookup's header, slots
//! and cell rather than the page (§5.1 risk 2), and stores to no line a reader of the page loads,
//! but its frame's reference flag once per pass of the replacement clock.
//!
//! Frames live in segments that double in length, the first the largest power of two of frames
//! that fits the machine's slab unit (`MachineProfile::slab_align_bytes`: the OS page, or the large
//! page where a shard's share of memory holds one), each made when its first frame is needed and
//! written whole when made (faulted in then, never on a read), never moved, and not given back to
//! the system while the pool lives: a frame freed is reused by its `u32` index, with no
//! `mmap`/`munmap`/`madvise` in steady state. Safe Rust can't align a slice beyond its type's
//! alignment (128 bytes here), so a segment of at least two slab units holds a whole slab-aligned
//! run the kernel can back with a large page; smaller ones are what a small pool needs.
//!
//! Which page leaves is CAR (Bansal & Modha, "CAR: Clock with Adaptive Replacement", FAST 2004):
//! ARC's recency and frequency lists, their ghosts and its adaptive recency target (Megiddo &
//! Modha, "ARC", FAST 2003), the lists as clocks, so a hit sets its frame's reference flag instead
//! of moving a list entry under a lock. The policy's only constant is the pool's capacity. Misses,
//! evictions and pins go through one lock (the policy's lists are one invariant); reads take none.
//! A pinned frame is never chosen, and a pool whose every frame is pinned refuses a new page with
//! [`LimboError::MemoryBudget`].

use crate::storage::machine_profile::MachineProfile;
use crate::storage::versioned::page::PAGE_SIZE;
use crate::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, Ordering};
use crate::sync::{Mutex, OnceLock};
use crate::{BudgetFull, LimboError};
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroU64;
use std::ops::Range;

/// The words of a page: `PAGE_SIZE` bytes as `u64`s.
pub const PAGE_WORDS: usize = match PAGE_SIZE.checked_div(std::mem::size_of::<u64>()) {
    Some(words) => words,
    None => 0,
};

/// Bytes one frame takes in its segment: its page, sequence, tag, pin count and reference flag,
/// padded to its 128-byte alignment.
const FRAME_BYTES: usize = std::mem::size_of::<OptimisticFrame>();

/// The tag of a frame holding no page.
const EMPTY_TAG: u64 = 0;

/// A page's number in the pool: never 0, the tag of a frame holding none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageId(NonZeroU64);

impl PageId {
    /// Page `page`, or None for 0.
    #[must_use]
    pub fn new(page: u64) -> Option<Self> {
        NonZeroU64::new(page).map(Self)
    }

    #[must_use]
    pub fn get(self) -> u64 {
        self.0.get()
    }
}

/// A frame's index in its pool: four bytes, not a pointer's eight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FrameId(u32);

impl FrameId {
    #[must_use]
    pub fn index(self) -> u32 {
        self.0
    }
}

/// Why an optimistic read gave no words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadRefused {
    /// A writer holds the frame: read again.
    Latched,
    /// A writer changed the frame while it was read: read again.
    Changed,
    /// The frame holds another page, or none: fix the page in its pool again.
    NotResident,
    /// The words asked for are not all in a page, or more than the reader's buffer holds.
    OutOfFrame,
}

/// A write of words not all in a page: `len` words at word `at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfFrame {
    pub at: usize,
    pub len: usize,
}

/// A page frame whose readers take no lock: the page as atomic words under a sequence, even while
/// no writer holds the frame and odd while one does, and a tag naming the page it holds.
///
/// Alone on its 128-byte lines: x86_64's adjacent-line prefetcher pulls 64-byte lines in pairs, and
/// Apple Silicon's lines are 128 bytes. `repr(C)` keeps the sequence and tag on the first line,
/// which every read loads, and the pin count and reference flag on the last, beside the page's
/// last two words, where their stores meet only readers of the page's end.
#[repr(C, align(128))]
pub struct OptimisticFrame {
    seq: AtomicU64,
    tag: AtomicU64,
    words: [AtomicU64; PAGE_WORDS],
    pins: AtomicU32,
    referenced: AtomicBool,
}

impl OptimisticFrame {
    fn empty() -> Self {
        Self {
            seq: AtomicU64::new(0),
            tag: AtomicU64::new(EMPTY_TAG),
            words: std::array::from_fn(|_| AtomicU64::new(0)),
            pins: AtomicU32::new(0),
            referenced: AtomicBool::new(false),
        }
    }

    /// The frame's sequence: even while no writer holds it, and moved on by every write.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Starts an optimistic read of `expected`: refused if a writer holds the frame or it holds
    /// another page. Words read through the snapshot are one image only once
    /// [`ReadSnapshot::finish`] says so.
    pub fn begin_read(&self, expected: PageId) -> Result<ReadSnapshot<'_>, ReadRefused> {
        let seq = self.seq.load(Ordering::Acquire);
        if seq & 1 == 1 {
            return Err(ReadRefused::Latched);
        }
        if self.tag.load(Ordering::Relaxed) != expected.get() {
            fence(Ordering::Acquire);
            return if self.seq.load(Ordering::Relaxed) == seq {
                Err(ReadRefused::NotResident)
            } else {
                Err(ReadRefused::Changed)
            };
        }
        Ok(ReadSnapshot { frame: self, seq })
    }

    /// Copies words `word_range` of page `expected` into the front of `out`, loading no other
    /// word of the page and storing to nothing shared: the generation they were read at, or why
    /// not.
    pub fn try_read_cell_words(
        &self,
        expected: PageId,
        word_range: Range<usize>,
        out: &mut [u64],
    ) -> Result<u64, ReadRefused> {
        let snapshot = self.begin_read(expected)?;
        snapshot.read_words(word_range, out)?;
        snapshot.finish()
    }

    /// Copies all of page `expected` into `out` (a scan's read): the generation it was read at.
    pub fn try_read_page_words(
        &self,
        expected: PageId,
        out: &mut [u64; PAGE_WORDS],
    ) -> Result<u64, ReadRefused> {
        self.try_read_cell_words(expected, 0..PAGE_WORDS, out)
    }

    /// Takes the frame for writing if no writer has it: its sequence turned odd by a
    /// compare-and-swap. The latch gives the frame back, its sequence even again, when dropped.
    #[must_use]
    pub fn try_write_lock(&self) -> Option<WriteLatch<'_>> {
        let even = self.seq.load(Ordering::Relaxed);
        if even & 1 == 1 {
            return None;
        }
        let begun = even.wrapping_add(1);
        self.seq
            .compare_exchange(even, begun, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        // Boehm 2012's writer: the odd sequence ordered before any word stored.
        fence(Ordering::Release);
        Some(WriteLatch { frame: self, begun })
    }

    fn mark_referenced(&self) {
        if !self.referenced.load(Ordering::Relaxed) {
            self.referenced.store(true, Ordering::Relaxed);
        }
    }

    fn pinned(&self) -> bool {
        self.pins.load(Ordering::Acquire) != 0 || self.seq.load(Ordering::Relaxed) & 1 == 1
    }
}

/// An optimistic read under way: the frame and the even sequence it began at.
pub struct ReadSnapshot<'f> {
    frame: &'f OptimisticFrame,
    seq: u64,
}

impl ReadSnapshot<'_> {
    /// Copies words `word_range` into the front of `out` (relaxed loads, not yet checked): how
    /// many.
    pub fn read_words(
        &self,
        word_range: Range<usize>,
        out: &mut [u64],
    ) -> Result<usize, ReadRefused> {
        let words = self
            .frame
            .words
            .get(word_range)
            .ok_or(ReadRefused::OutOfFrame)?;
        let dest = out.get_mut(..words.len()).ok_or(ReadRefused::OutOfFrame)?;
        for (slot, word) in dest.iter_mut().zip(words) {
            *slot = word.load(Ordering::Relaxed);
        }
        Ok(words.len())
    }

    /// Whether no writer touched the frame since the read began: the generation the words read are
    /// one image of, or [`ReadRefused::Changed`].
    pub fn finish(self) -> Result<u64, ReadRefused> {
        fence(Ordering::Acquire);
        if self.frame.seq.load(Ordering::Relaxed) == self.seq {
            Ok(self.seq)
        } else {
            Err(ReadRefused::Changed)
        }
    }
}

/// A frame held for writing: its sequence odd until this is dropped.
pub struct WriteLatch<'f> {
    frame: &'f OptimisticFrame,
    begun: u64,
}

impl WriteLatch<'_> {
    /// Stores `words` at word `at` of the page.
    pub fn write_words(&self, at: usize, words: &[u64]) -> Result<(), OutOfFrame> {
        let refused = OutOfFrame {
            at,
            len: words.len(),
        };
        let end = at.checked_add(words.len()).ok_or(refused)?;
        let dest = self.frame.words.get(at..end).ok_or(refused)?;
        for (slot, word) in dest.iter().zip(words) {
            slot.store(*word, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Gives the frame back: the even generation its readers now see.
    pub fn write_unlock(self) -> u64 {
        let generation = self.begun.wrapping_add(1);
        drop(self);
        generation
    }

    fn retag(&self, page: Option<PageId>) {
        self.frame
            .tag
            .store(page.map_or(EMPTY_TAG, PageId::get), Ordering::Relaxed);
    }
}

impl Drop for WriteLatch<'_> {
    fn drop(&mut self) {
        self.frame
            .seq
            .store(self.begun.wrapping_add(1), Ordering::Release);
    }
}

/// A page held in its frame: never evicted while this lives.
pub struct Pinned<'p> {
    frame: &'p OptimisticFrame,
    id: FrameId,
    page: PageId,
}

impl<'p> Pinned<'p> {
    /// Pins `frame`; called under the pool's lock, so only unpins race it and the count can't pass
    /// `u32::MAX`.
    fn take(frame: &'p OptimisticFrame, id: FrameId, page: PageId) -> crate::Result<Self> {
        if frame.pins.load(Ordering::Acquire) == u32::MAX {
            return Err(LimboError::InternalError(format!(
                "seqlock pool: frame {} holds u32::MAX pins",
                id.0
            )));
        }
        frame.pins.fetch_add(1, Ordering::AcqRel);
        Ok(Self { frame, id, page })
    }

    #[must_use]
    pub fn frame_id(&self) -> FrameId {
        self.id
    }

    #[must_use]
    pub fn page(&self) -> PageId {
        self.page
    }

    /// The frame: for optimistic reads and, under [`OptimisticFrame::try_write_lock`], writes.
    #[must_use]
    pub fn frame(&self) -> &OptimisticFrame {
        self.frame
    }

    /// Takes the frame for writing if no writer has it.
    #[must_use]
    pub fn try_write_lock(&self) -> Option<WriteLatch<'_>> {
        self.frame.try_write_lock()
    }
}

impl Drop for Pinned<'_> {
    fn drop(&mut self) {
        self.frame.pins.fetch_sub(1, Ordering::Release);
    }
}

/// What a pool holds, for its budget's accounting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    /// Frames the budget holds.
    pub capacity_frames: u32,
    /// Frames in the segments made so far: what the pool's memory holds.
    pub made_frames: usize,
    /// Bytes those frames take.
    pub made_bytes: u64,
    /// Segments made so far.
    pub segments: usize,
    /// Pages held in frames.
    pub resident_pages: usize,
}

/// Frames for pages, at most a byte budget's worth, read without a lock (module docs).
pub struct SlabPool {
    /// Frames in segment 0, a power of two; segment `s` holds `first << s` but the last, which
    /// holds what is left of the capacity.
    first_segment_frames: u32,
    first_shift: u32,
    capacity: u32,
    segments: Box<[OnceLock<Box<[OptimisticFrame]>>]>,
    residency: Mutex<Residency>,
}

struct Residency {
    pages: HashMap<PageId, FrameId>,
    policy: EvictionPolicy,
    /// Frames made and holding no page.
    free: Vec<FrameId>,
    /// Frames made: `0..grown`.
    grown: u32,
}

impl SlabPool {
    /// A pool of at most `budget_bytes` of frames (no more than `profile`'s memory limit), its
    /// segments sized from `profile`'s slab unit; [`LimboError::MemoryBudget`] if that holds no
    /// frame. Frame indices are `u32`s, so a budget past `u32::MAX` frames holds that many.
    pub fn new(profile: &MachineProfile, budget_bytes: u64) -> crate::Result<Self> {
        let budget = budget_bytes.min(profile.memory_limit_bytes);
        let frames = budget.checked_div(bytes_of(1)).unwrap_or(0);
        let capacity = u32::try_from(frames).unwrap_or(u32::MAX);
        if capacity == 0 {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "seqlock pool frame",
                asked: bytes_of(1),
                held: 0,
                limit: budget,
            })));
        }
        let per_slab = profile
            .slab_align_bytes()
            .checked_div(FRAME_BYTES)
            .unwrap_or(0)
            .max(1);
        let fit = u32::try_from(per_slab).unwrap_or(u32::MAX).min(capacity);
        let first_shift = fit.checked_ilog2().unwrap_or(0);
        let first_segment_frames = 1u32.checked_shl(first_shift).unwrap_or(1);
        let segments = segment_count(first_segment_frames, capacity);
        Ok(Self {
            first_segment_frames,
            first_shift,
            capacity,
            segments: (0..segments).map(|_| OnceLock::new()).collect(),
            residency: Mutex::new(Residency {
                pages: HashMap::new(),
                policy: EvictionPolicy::new(usize::try_from(capacity).unwrap_or(usize::MAX)),
                free: Vec::new(),
                grown: 0,
            }),
        })
    }

    /// Page `page`, pinned in a frame: found there, or put in a free frame, a new one, or the one
    /// the policy evicts, and filled by `fill` under the frame's write latch before any reader can
    /// see it. A `fill` that fails leaves the page out and its error returned.
    /// [`LimboError::MemoryBudget`] if every frame the budget holds is pinned.
    pub fn fix<F>(&self, page: PageId, fill: F) -> crate::Result<Pinned<'_>>
    where
        F: FnOnce(&WriteLatch<'_>) -> crate::Result<()>,
    {
        let mut guard = self.residency.lock();
        let residency = &mut *guard;
        if let Some(&id) = residency.pages.get(&page) {
            let frame = self.frame(id).ok_or_else(|| lost(id))?;
            frame.mark_referenced();
            return Pinned::take(frame, id, page);
        }
        residency
            .free
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        residency
            .pages
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        let ghost = residency.policy.ghosts.of(page);
        let id = match residency.free.pop() {
            Some(id) => id,
            None => match self.grow(residency)? {
                Some(id) => id,
                None => self.evict(residency, ghost.is_none())?,
            },
        };
        if let Err(err) = residency.policy.reserve_admission() {
            residency.free.push(id);
            return Err(err);
        }
        let Some(frame) = self.frame(id) else {
            return Err(lost(id));
        };
        let Some(latch) = frame.try_write_lock() else {
            residency.free.push(id);
            return Err(lost(id));
        };
        latch.retag(Some(page));
        frame.referenced.store(false, Ordering::Relaxed);
        if let Err(err) = fill(&latch) {
            latch.retag(None);
            drop(latch);
            residency.free.push(id);
            return Err(err);
        }
        residency.policy.admit(page, id, ghost);
        residency.pages.insert(page, id);
        let pinned = Pinned::take(frame, id, page);
        drop(latch);
        pinned
    }

    /// Words `word_range` of page `page` from frame `at`, without a lock (as
    /// [`OptimisticFrame::try_read_cell_words`]).
    ///
    /// A hit is a request to the replacement policy, as a [`Self::fix`] that finds its page is:
    /// it sets the frame's reference flag. The caller of the `fix` that loaded a page reads it
    /// through [`Pinned::frame`] instead, which sets nothing, so the loading request's own reads
    /// are not counted as a second use (Johnson & Shasha's correlated references, 2Q, VLDB 1994).
    pub fn read_cell_words(
        &self,
        at: FrameId,
        page: PageId,
        word_range: Range<usize>,
        out: &mut [u64],
    ) -> Result<u64, ReadRefused> {
        let frame = self.frame(at).ok_or(ReadRefused::NotResident)?;
        let generation = frame.try_read_cell_words(page, word_range, out)?;
        frame.mark_referenced();
        Ok(generation)
    }

    /// All of page `page` from frame `at`, without a lock: a request, as [`Self::read_cell_words`].
    pub fn read_page_words(
        &self,
        at: FrameId,
        page: PageId,
        out: &mut [u64; PAGE_WORDS],
    ) -> Result<u64, ReadRefused> {
        self.read_cell_words(at, page, 0..PAGE_WORDS, out)
    }

    /// The frame holding `page`, if one does (under the pool's lock; not a hit).
    #[must_use]
    pub fn resident(&self, page: PageId) -> Option<FrameId> {
        self.residency.lock().pages.get(&page).copied()
    }

    #[must_use]
    pub fn stats(&self) -> PoolStats {
        let resident_pages = self.residency.lock().pages.len();
        let made = self.segments.iter().filter_map(OnceLock::get);
        let (segments, made_frames) = made.fold((0usize, 0usize), |(count, frames), segment| {
            (
                count.saturating_add(1),
                frames.saturating_add(segment.len()),
            )
        });
        PoolStats {
            capacity_frames: self.capacity,
            made_frames,
            made_bytes: bytes_of(u64::try_from(made_frames).unwrap_or(u64::MAX)),
            segments,
            resident_pages,
        }
    }

    /// Segment and offset of frame `id`: segment `s` begins at frame `first * (2^s - 1)`, so
    /// `id + first` has its top bit at `s + log2(first)` and its offset below it.
    fn locate(&self, id: FrameId) -> Option<(usize, usize)> {
        let shifted = u64::from(id.0).checked_add(u64::from(self.first_segment_frames))?;
        let top = shifted.checked_ilog2()?;
        let segment = top.checked_sub(self.first_shift)?;
        let offset = shifted.checked_sub(1u64.checked_shl(top)?)?;
        Some((
            usize::try_from(segment).ok()?,
            usize::try_from(offset).ok()?,
        ))
    }

    fn frame(&self, id: FrameId) -> Option<&OptimisticFrame> {
        let (segment, offset) = self.locate(id)?;
        self.segments.get(segment)?.get()?.get(offset)
    }

    /// Frames segment `segment` holds: `first << segment`, but the last holds the capacity's rest.
    fn segment_len(&self, segment: u32) -> Option<usize> {
        let first = u64::from(self.first_segment_frames);
        let start = first.checked_mul(1u64.checked_shl(segment)?.checked_sub(1)?)?;
        let full = first.checked_shl(segment)?;
        let rest = u64::from(self.capacity).checked_sub(start)?;
        usize::try_from(full.min(rest)).ok()
    }

    /// The next frame never made, its segment made first if this is its first frame; None once
    /// the budget's frames are all made.
    fn grow(&self, residency: &mut Residency) -> crate::Result<Option<FrameId>> {
        if residency.grown >= self.capacity {
            return Ok(None);
        }
        let id = FrameId(residency.grown);
        let (segment, _) = self.locate(id).ok_or_else(|| lost(id))?;
        let slot = self.segments.get(segment).ok_or_else(|| lost(id))?;
        if slot.get().is_none() {
            let len = u32::try_from(segment)
                .ok()
                .and_then(|segment| self.segment_len(segment))
                .ok_or_else(|| lost(id))?;
            let mut frames = Vec::new();
            frames
                .try_reserve_exact(len)
                .map_err(|_| LimboError::OutOfMemory)?;
            // Every word stored as the segment is made: its pages faulted in now, not on a read.
            frames.extend((0..len).map(|_| OptimisticFrame::empty()));
            if slot.set(frames.into_boxed_slice()).is_err() {
                return Err(lost(id));
            }
        }
        residency.grown = residency.grown.checked_add(1).ok_or_else(|| lost(id))?;
        Ok(Some(id))
    }

    /// The frame of the page the policy evicts, out of the residency map and holding no page, so
    /// a reader still holding the page's old frame index is told it is not resident whatever
    /// the frame does next; refused when every frame is pinned.
    fn evict(&self, residency: &mut Residency, unseen: bool) -> crate::Result<FrameId> {
        let victim = residency.policy.replace(|id| match self.frame(id) {
            Some(frame) if !frame.pinned() => {
                if frame.referenced.swap(false, Ordering::Relaxed) {
                    Candidate::Referenced
                } else {
                    Candidate::Cold
                }
            }
            _ => Candidate::Pinned,
        })?;
        let Some(victim) = victim else {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "seqlock pool frame (every frame pinned)",
                asked: bytes_of(1),
                held: bytes_of(u64::from(residency.grown)),
                limit: bytes_of(u64::from(self.capacity)),
            })));
        };
        residency.pages.remove(&victim.page);
        if unseen {
            residency.policy.trim_ghosts();
        }
        // Unpinned, so no writer holds it: only pinned frames are latched, and pins are taken
        // under this lock.
        let latch = self
            .frame(victim.frame)
            .and_then(OptimisticFrame::try_write_lock)
            .ok_or_else(|| lost(victim.frame))?;
        latch.retag(None);
        drop(latch);
        Ok(victim.frame)
    }
}

/// Bytes `frames` frames take, saturating at `u64::MAX`: never reached by a pool, whose frames
/// were counted from a `u64` budget of bytes.
fn bytes_of(frames: u64) -> u64 {
    u64::try_from(FRAME_BYTES).map_or(u64::MAX, |bytes| frames.saturating_mul(bytes))
}

/// Segments covering `capacity` frames when segment `s` holds `first << s`: at most 33, as
/// `first` is at least 1 and `capacity` at most `u32::MAX`.
fn segment_count(first: u32, capacity: u32) -> usize {
    let mut count = 0usize;
    let mut start = 0u64;
    let mut len = u64::from(first);
    for _ in 0..=u32::BITS {
        if start >= u64::from(capacity) {
            break;
        }
        let (Some(next_count), Some(next_start), Some(next_len)) = (
            count.checked_add(1),
            start.checked_add(len),
            len.checked_mul(2),
        ) else {
            break;
        };
        count = next_count;
        start = next_start;
        len = next_len;
    }
    count
}

fn lost(id: FrameId) -> LimboError {
    LimboError::InternalError(format!(
        "seqlock pool: frame {} is not where it was made",
        id.0
    ))
}

/// A resident page and its frame, as the policy's clocks hold them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Resident {
    page: PageId,
    frame: FrameId,
}

/// Which ghost list a page evicted from a clock goes to: CAR's B1 (from the recency clock T1) or
/// B2 (from the frequency clock T2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ghost {
    Recent,
    Frequent,
}

/// What the pool says of a frame at a clock's hand.
enum Candidate {
    /// Pinned or latched: never evicted, its turn passed.
    Pinned,
    /// Hit since the hand last passed (its flag now cleared): a second chance, in T2.
    Referenced,
    Cold,
}

/// CAR (Bansal & Modha, FAST 2004, Fig. 2) over `capacity` frames: T1 and T2 as clocks (head the
/// hand, tail the newest), B1 and B2 as ghost lists, and `target_recent` ARC's adaptive target
/// for T1's length (`p`).
struct EvictionPolicy {
    capacity: usize,
    target_recent: usize,
    recent: VecDeque<Resident>,
    frequent: VecDeque<Resident>,
    ghosts: Ghosts,
}

impl EvictionPolicy {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            target_recent: 0,
            recent: VecDeque::new(),
            frequent: VecDeque::new(),
            ghosts: Ghosts::default(),
        }
    }

    /// Room for [`Self::admit`]'s one push, so it can't fail after a frame is filled.
    fn reserve_admission(&mut self) -> crate::Result<()> {
        reserve(&mut self.recent)?;
        reserve(&mut self.frequent)
    }

    /// Puts `page` in `frame` into T1, or, if it was a ghost, into T2 with the target moved
    /// toward the list that would have kept it (CAR's lines 14-20). After `reserve_admission`.
    fn admit(&mut self, page: PageId, frame: FrameId, ghost: Option<Ghost>) {
        let resident = Resident { page, frame };
        let recent_ghosts = self.ghosts.len(Ghost::Recent);
        let frequent_ghosts = self.ghosts.len(Ghost::Frequent);
        match ghost {
            None => {
                self.recent.push_back(resident);
                return;
            }
            Some(Ghost::Recent) => {
                let step = frequent_ghosts
                    .checked_div(recent_ghosts)
                    .unwrap_or(0)
                    .max(1);
                self.target_recent = self.target_recent.saturating_add(step).min(self.capacity);
            }
            Some(Ghost::Frequent) => {
                let step = recent_ghosts
                    .checked_div(frequent_ghosts)
                    .unwrap_or(0)
                    .max(1);
                self.target_recent = self.target_recent.saturating_sub(step);
            }
        }
        self.ghosts.take(page);
        self.frequent.push_back(resident);
    }

    /// CAR's `replace` (lines 23-39): moves the hands until a cold, unpinned page leaves T1 (to B1)
    /// while T1 is at least its target, else T2 (to B2). Pinned pages keep their place and are
    /// passed; a referenced one is passed into T2's tail. The hands move at most twice the
    /// resident count plus one (a flag set again by readers can't keep them moving); then the
    /// first unpinned page leaves, whatever its flag. None when every page is pinned.
    fn replace(
        &mut self,
        mut candidate: impl FnMut(FrameId) -> Candidate,
    ) -> crate::Result<Option<Resident>> {
        let resident = self.recent.len().saturating_add(self.frequent.len());
        let moves = resident.saturating_mul(2).saturating_add(1);
        for _ in 0..moves {
            let from_recent = !self.recent.is_empty()
                && (self.recent.len() >= self.target_recent.max(1) || self.frequent.is_empty());
            let ghost = if from_recent {
                Ghost::Recent
            } else {
                Ghost::Frequent
            };
            reserve(&mut self.frequent)?;
            self.ghosts.reserve(ghost)?;
            let head = if from_recent {
                self.recent.pop_front()
            } else {
                self.frequent.pop_front()
            };
            let Some(head) = head else {
                break;
            };
            match candidate(head.frame) {
                Candidate::Pinned if from_recent => self.recent.push_back(head),
                Candidate::Pinned | Candidate::Referenced => self.frequent.push_back(head),
                Candidate::Cold => {
                    self.ghosts.push(ghost, head.page);
                    return Ok(Some(head));
                }
            }
        }
        for ghost in [Ghost::Recent, Ghost::Frequent] {
            let clock = match ghost {
                Ghost::Recent => &mut self.recent,
                Ghost::Frequent => &mut self.frequent,
            };
            let Some(at) = clock
                .iter()
                .position(|r| !matches!(candidate(r.frame), Candidate::Pinned))
            else {
                continue;
            };
            self.ghosts.reserve(ghost)?;
            if let Some(victim) = clock.remove(at) {
                self.ghosts.push(ghost, victim.page);
                return Ok(Some(victim));
            }
        }
        Ok(None)
    }

    /// CAR's directory replacement (lines 7-10), after an eviction for a page in no ghost list:
    /// T1 and B1 together, and all four together, stay within one and two capacities.
    fn trim_ghosts(&mut self) {
        let recent_side = self
            .recent
            .len()
            .saturating_add(self.ghosts.len(Ghost::Recent));
        let all = recent_side
            .saturating_add(self.frequent.len())
            .saturating_add(self.ghosts.len(Ghost::Frequent));
        if recent_side >= self.capacity {
            self.ghosts.discard_oldest(Ghost::Recent);
        } else if all >= self.capacity.saturating_mul(2) {
            self.ghosts.discard_oldest(Ghost::Frequent);
        }
    }
}

/// B1 and B2: pages recently evicted, oldest at each queue's front. A page leaving a list early
/// (a ghost hit) leaves its queue entry stale, told apart by its stamp; a queue is compacted when
/// its stale entries outnumber its live ones, so it stays under twice its list's length plus one.
#[derive(Default)]
struct Ghosts {
    index: HashMap<PageId, (Ghost, u64)>,
    recent: VecDeque<(PageId, u64)>,
    frequent: VecDeque<(PageId, u64)>,
    recent_len: usize,
    frequent_len: usize,
    stamp: u64,
}

impl Ghosts {
    fn of(&self, page: PageId) -> Option<Ghost> {
        self.index.get(&page).map(|(ghost, _)| *ghost)
    }

    fn len(&self, ghost: Ghost) -> usize {
        match ghost {
            Ghost::Recent => self.recent_len,
            Ghost::Frequent => self.frequent_len,
        }
    }

    /// Room for one [`Self::push`] onto `ghost`'s list.
    fn reserve(&mut self, ghost: Ghost) -> crate::Result<()> {
        self.index
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        match ghost {
            Ghost::Recent => reserve(&mut self.recent),
            Ghost::Frequent => reserve(&mut self.frequent),
        }
    }

    /// Adds `page` as `ghost`'s newest. After [`Self::reserve`].
    fn push(&mut self, ghost: Ghost, page: PageId) {
        // A u64 stamp a push: it would take centuries of pushes to come around.
        self.stamp = self.stamp.wrapping_add(1);
        let stamp = self.stamp;
        if let Some((was, _)) = self.index.insert(page, (ghost, stamp)) {
            self.shrink(was);
        }
        let (queue, len) = self.list(ghost);
        queue.push_back((page, stamp));
        *len = len.saturating_add(1);
        self.compact(ghost);
    }

    /// Takes `page` out of its list, if in one.
    fn take(&mut self, page: PageId) {
        if let Some((ghost, _)) = self.index.remove(&page) {
            self.shrink(ghost);
            self.compact(ghost);
        }
    }

    /// Drops `ghost`'s oldest page; stale entries ahead of it go with it.
    fn discard_oldest(&mut self, ghost: Ghost) {
        loop {
            let (queue, _) = self.list(ghost);
            let Some((page, stamp)) = queue.pop_front() else {
                return;
            };
            if self.index.get(&page) == Some(&(ghost, stamp)) {
                self.index.remove(&page);
                self.shrink(ghost);
                return;
            }
        }
    }

    fn shrink(&mut self, ghost: Ghost) {
        let (_, len) = self.list(ghost);
        *len = len.saturating_sub(1);
    }

    fn compact(&mut self, ghost: Ghost) {
        let Self {
            index,
            recent,
            frequent,
            recent_len,
            frequent_len,
            ..
        } = self;
        let (queue, live) = match ghost {
            Ghost::Recent => (recent, *recent_len),
            Ghost::Frequent => (frequent, *frequent_len),
        };
        if queue.len() > live.saturating_mul(2).saturating_add(1) {
            queue.retain(|(page, stamp)| index.get(page) == Some(&(ghost, *stamp)));
        }
    }

    fn list(&mut self, ghost: Ghost) -> (&mut VecDeque<(PageId, u64)>, &mut usize) {
        match ghost {
            Ghost::Recent => (&mut self.recent, &mut self.recent_len),
            Ghost::Frequent => (&mut self.frequent, &mut self.frequent_len),
        }
    }
}

fn reserve<T>(queue: &mut VecDeque<T>) -> crate::Result<()> {
    queue.try_reserve(1).map_err(|_| LimboError::OutOfMemory)
}
