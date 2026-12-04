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
//! of moving a list entry under a lock. The policy's only constant is the pool's capacity. Misses
//! reserve a frame under the residency lock, mark the page `Loading`, and drop the lock before
//! calling `fill`, so disk I/O never stalls concurrent hits or misses on unrelated pages; a
//! concurrent `fix` for the same loading page parks event-driven on `load_ready` until the load
//! finishes or fails. A pinned frame is never chosen, and a pool whose every frame is pinned
//! refuses a new page with [`LimboError::MemoryBudget`].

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

    #[must_use]
    pub(crate) fn from_index(index: u32) -> Self {
        Self(index)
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

    /// The even sequence of `expected` if this frame currently holds `expected` unlatched; `None`
    /// if latched, changed, or holding another page.
    #[must_use]
    pub(crate) fn consistent_generation(&self, expected: PageId) -> Option<u64> {
        let seq = self.seq.load(Ordering::Acquire);
        if seq & 1 == 1 || self.tag.load(Ordering::Relaxed) != expected.get() {
            return None;
        }
        fence(Ordering::Acquire);
        if self.seq.load(Ordering::Relaxed) == seq {
            Some(seq)
        } else {
            None
        }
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

    /// Copies all of page `expected` as little-endian bytes into `out` without a lock: the
    /// generation it was read at, or why not.
    pub(crate) fn try_read_page_bytes(
        &self,
        expected: PageId,
        out: &mut [u8; PAGE_SIZE],
    ) -> Result<u64, ReadRefused> {
        let snapshot = self.begin_read(expected)?;
        for (dst, word) in out.as_chunks_mut::<8>().0.iter_mut().zip(&self.words) {
            *dst = word.load(Ordering::Relaxed).to_le_bytes();
        }
        snapshot.finish()
    }

    /// Copies all words into `out` while an external shared or exclusive latch prevents writers.
    pub(crate) fn read_bytes_locked(&self, out: &mut [u8; PAGE_SIZE]) {
        for (dst, word) in out.as_chunks_mut::<8>().0.iter_mut().zip(&self.words) {
            *dst = word.load(Ordering::Relaxed).to_le_bytes();
        }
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
        Some(WriteLatch {
            frame: self,
            unlock_seq: begun.wrapping_add(1),
        })
    }

    pub(crate) fn touch(&self) {
        self.mark_referenced();
    }

    #[must_use]
    pub(crate) fn is_referenced(&self) -> bool {
        self.referenced.load(Ordering::Relaxed)
    }

    pub(crate) fn clear_referenced(&self) -> bool {
        self.referenced.swap(false, Ordering::Relaxed)
    }

    pub(crate) fn set_referenced(&self, value: bool) {
        self.referenced.store(value, Ordering::Relaxed);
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

    /// Copies bytes `byte_range` into the front of `out`, loading only the `u64` words overlapping
    /// `byte_range` (relaxed loads, checked by [`Self::validate`] / [`Self::finish`]): how many.
    pub fn read_bytes(
        &self,
        byte_range: Range<usize>,
        out: &mut [u8],
    ) -> Result<usize, ReadRefused> {
        read_atomic_byte_range(&self.frame.words, byte_range, out).ok_or(ReadRefused::OutOfFrame)
    }

    /// Checks that no writer has touched the frame since the read began without consuming the
    /// snapshot, so callers can safely interpret bytes already read before loading further words.
    pub fn validate(&self) -> Result<(), ReadRefused> {
        fence(Ordering::Acquire);
        if self.frame.seq.load(Ordering::Relaxed) == self.seq {
            Ok(())
        } else {
            Err(ReadRefused::Changed)
        }
    }

    /// Whether no writer touched the frame since the read began: the generation the words read are
    /// one image of, or [`ReadRefused::Changed`].
    pub fn finish(self) -> Result<u64, ReadRefused> {
        self.validate()?;
        Ok(self.seq)
    }
}

/// Copies bytes `byte_range` from `words` into the front of `out`, touching only overlapping
/// `AtomicU64` words. Returns `None` if `byte_range` or `out` is out of bounds.
fn read_atomic_byte_range(
    words_all: &[AtomicU64; PAGE_WORDS],
    byte_range: Range<usize>,
    out: &mut [u8],
) -> Option<usize> {
    if byte_range.start > byte_range.end || byte_range.end > PAGE_SIZE {
        return None;
    }
    let len = byte_range.end.checked_sub(byte_range.start)?;
    let dst = out.get_mut(..len)?;
    if len == 0 {
        return Some(0);
    }
    let word_bytes = std::mem::size_of::<u64>();
    let start_word = byte_range.start.checked_div(word_bytes)?;
    let end_word = byte_range
        .end
        .checked_sub(1)?
        .checked_div(word_bytes)?
        .checked_add(1)?;
    let words = words_all.get(start_word..end_word)?;
    let mut written = 0usize;
    for (idx, word_atomic) in words.iter().enumerate() {
        let word_idx = start_word.checked_add(idx)?;
        let word_byte_start = word_idx.checked_mul(word_bytes)?;
        let word_byte_end = word_byte_start.checked_add(word_bytes)?;
        let copy_start = byte_range.start.max(word_byte_start);
        let copy_end = byte_range.end.min(word_byte_end);
        let in_word_start = copy_start.checked_sub(word_byte_start)?;
        let in_word_end = copy_end.checked_sub(word_byte_start)?;
        let chunk_len = in_word_end.checked_sub(in_word_start)?;
        let le = word_atomic.load(Ordering::Relaxed).to_le_bytes();
        let src_slice = le.get(in_word_start..in_word_end)?;
        let dst_end = written.checked_add(chunk_len)?;
        let dst_slice = dst.get_mut(written..dst_end)?;
        dst_slice.copy_from_slice(src_slice);
        written = dst_end;
    }
    Some(written)
}

/// A frame held for writing: its sequence odd until this is dropped.
pub struct WriteLatch<'f> {
    frame: &'f OptimisticFrame,
    unlock_seq: u64,
}

impl WriteLatch<'_> {
    /// Copies bytes `byte_range` directly from the exclusively latched frame into the front of
    /// `out`, loading only the `AtomicU64` words overlapping `byte_range`.
    pub fn read_bytes_locked(
        &self,
        byte_range: Range<usize>,
        out: &mut [u8],
    ) -> Result<usize, OutOfFrame> {
        let refused = OutOfFrame {
            at: byte_range.start,
            len: byte_range.end.saturating_sub(byte_range.start),
        };
        read_atomic_byte_range(&self.frame.words, byte_range, out).ok_or(refused)
    }

    /// Copies all `PAGE_SIZE` bytes of the exclusively latched frame into `out`.
    pub(crate) fn read_full_locked(&self, out: &mut [u8; PAGE_SIZE]) {
        self.frame.read_bytes_locked(out);
    }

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

    /// Stores `bytes` starting at `byte_offset`, writing ONLY the `AtomicU64` words overlapping
    /// `[byte_offset .. byte_offset + bytes.len())` under this exclusive latch (Boehm MSPC 2012
    /// compliant). Returns the exact number of `AtomicU64` words written.
    pub fn write_byte_range(&self, byte_offset: usize, bytes: &[u8]) -> Result<usize, OutOfFrame> {
        let refused = OutOfFrame {
            at: byte_offset,
            len: bytes.len(),
        };
        let end = byte_offset.checked_add(bytes.len()).ok_or(refused)?;
        if end > PAGE_SIZE {
            return Err(refused);
        }
        if bytes.is_empty() {
            return Ok(0);
        }
        let word_bytes = std::mem::size_of::<u64>();
        let start_word = byte_offset.checked_div(word_bytes).ok_or(refused)?;
        let end_word = end
            .checked_sub(1)
            .and_then(|last| last.checked_div(word_bytes))
            .and_then(|w| w.checked_add(1))
            .ok_or(refused)?;
        let slots = self.frame.words.get(start_word..end_word).ok_or(refused)?;
        let mut read = 0usize;
        for (idx, slot) in slots.iter().enumerate() {
            let word_idx = start_word.checked_add(idx).ok_or(refused)?;
            let word_byte_start = word_idx.checked_mul(word_bytes).ok_or(refused)?;
            let word_byte_end = word_byte_start.checked_add(word_bytes).ok_or(refused)?;
            let copy_start = byte_offset.max(word_byte_start);
            let copy_end = end.min(word_byte_end);
            let in_word_start = copy_start.checked_sub(word_byte_start).ok_or(refused)?;
            let in_word_end = copy_end.checked_sub(word_byte_start).ok_or(refused)?;
            let chunk_len = in_word_end.checked_sub(in_word_start).ok_or(refused)?;
            let read_end = read.checked_add(chunk_len).ok_or(refused)?;
            let src = bytes.get(read..read_end).ok_or(refused)?;
            if in_word_start == 0 && in_word_end == word_bytes {
                let arr: [u8; 8] = src.try_into().map_err(|_| refused)?;
                slot.store(u64::from_le_bytes(arr), Ordering::Relaxed);
            } else {
                let mut le = slot.load(Ordering::Relaxed).to_le_bytes();
                let dst = le.get_mut(in_word_start..in_word_end).ok_or(refused)?;
                dst.copy_from_slice(src);
                slot.store(u64::from_le_bytes(le), Ordering::Relaxed);
            }
            read = read_end;
        }
        Ok(slots.len())
    }

    /// Stores all `PAGE_SIZE` bytes of `bytes` as little-endian words.
    pub(crate) fn write_bytes(&self, bytes: &[u8; PAGE_SIZE]) {
        for (slot, chunk) in self.frame.words.iter().zip(bytes.as_chunks::<8>().0) {
            slot.store(u64::from_le_bytes(*chunk), Ordering::Relaxed);
        }
    }

    /// Zeroes every word of the page.
    pub(crate) fn fill_zero(&self) {
        for slot in &self.frame.words {
            slot.store(0, Ordering::Relaxed);
        }
    }

    /// Raises the even generation published on unlock to at least `min_even` (monotonic).
    pub(crate) fn advance_to_even(&mut self, min_even: u64) {
        if (min_even & 1) == 0 && min_even > self.unlock_seq {
            self.unlock_seq = min_even;
        }
    }

    /// The even generation that will be published when this latch drops.
    #[must_use]
    pub(crate) fn unlock_seq(&self) -> u64 {
        self.unlock_seq
    }

    /// Gives the frame back: the even generation its readers now see.
    pub fn write_unlock(self) -> u64 {
        let generation = self.unlock_seq;
        drop(self);
        generation
    }

    pub(crate) fn retag_page(&self, page: Option<PageId>) {
        self.frame
            .tag
            .store(page.map_or(EMPTY_TAG, PageId::get), Ordering::Relaxed);
    }
}

impl Drop for WriteLatch<'_> {
    fn drop(&mut self) {
        self.frame.seq.store(self.unlock_seq, Ordering::Release);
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

/// Doubling contiguous slab segments of [`OptimisticFrame`]s, sized from a machine's slab unit
/// (`MachineProfile::slab_align_bytes`). Published via [`OnceLock`], so lookups are lock-free and
/// frames never move while the pool lives.
pub(crate) struct FrameSegments {
    first_segment_frames: u32,
    first_shift: u32,
    capacity: u32,
    segments: Box<[OnceLock<Box<[OptimisticFrame]>>]>,
}

impl FrameSegments {
    pub(crate) fn new(slab_align_bytes: usize, capacity: u32) -> Self {
        if capacity == 0 {
            return Self {
                first_segment_frames: 1,
                first_shift: 0,
                capacity: 0,
                segments: Box::new([]),
            };
        }
        let per_slab = slab_align_bytes
            .checked_div(FRAME_BYTES)
            .unwrap_or(0)
            .max(1);
        let fit = u32::try_from(per_slab).unwrap_or(u32::MAX).min(capacity);
        let first_shift = fit.checked_ilog2().unwrap_or(0);
        let first_segment_frames = 1u32.checked_shl(first_shift).unwrap_or(1);
        let segments = segment_count(first_segment_frames, capacity);
        Self {
            first_segment_frames,
            first_shift,
            capacity,
            segments: (0..segments).map(|_| OnceLock::new()).collect(),
        }
    }

    pub(crate) fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Segment and offset of frame `id`: segment `s` begins at frame `first * (2^s - 1)`, so
    /// `id + first` has its top bit at `s + log2(first)` and its offset below it.
    fn locate(&self, id: FrameId) -> Option<(usize, usize)> {
        if id.0 >= self.capacity {
            return None;
        }
        let shifted = u64::from(id.0).checked_add(u64::from(self.first_segment_frames))?;
        let top = shifted.checked_ilog2()?;
        let segment = top.checked_sub(self.first_shift)?;
        let offset = shifted.checked_sub(1u64.checked_shl(top)?)?;
        Some((
            usize::try_from(segment).ok()?,
            usize::try_from(offset).ok()?,
        ))
    }

    /// Lock-free lookup of a frame whose segment has already been made.
    #[inline]
    pub(crate) fn get(&self, id: FrameId) -> Option<&OptimisticFrame> {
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

    /// Ensures the segment holding `id` is allocated and pre-faulted.
    pub(crate) fn ensure_segment(&self, id: FrameId) -> crate::Result<()> {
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
        Ok(())
    }

    pub(crate) fn stats(&self) -> (usize, usize) {
        let made = self.segments.iter().filter_map(OnceLock::get);
        made.fold((0usize, 0usize), |(count, frames), segment| {
            (
                count.saturating_add(1),
                frames.saturating_add(segment.len()),
            )
        })
    }

    pub(crate) fn clear(&mut self) {
        for cell in self.segments.iter_mut() {
            drop(cell.take());
        }
    }
}

/// Slab-backed allocator of [`OptimisticFrame`]s with lock-free lookup and user-space recycling
/// (`pool.rs` uses this in place of per-page `Box<[u8]>` heap allocations).
pub(crate) struct FrameSlab {
    segments: FrameSegments,
    alloc: Mutex<SlabAlloc>,
}

struct SlabAlloc {
    free: Vec<FrameId>,
    grown: u32,
}

impl FrameSlab {
    pub(crate) fn new(slab_align_bytes: usize, capacity: u32) -> Self {
        Self {
            segments: FrameSegments::new(slab_align_bytes, capacity),
            alloc: Mutex::new(SlabAlloc {
                free: Vec::new(),
                grown: 0,
            }),
        }
    }

    #[inline]
    pub(crate) fn get(&self, id: FrameId) -> Option<&OptimisticFrame> {
        self.segments.get(id)
    }

    /// Checks out a free or newly grown [`OptimisticFrame`] from the slab without touching any
    /// pool `Source`.
    pub(crate) fn acquire(&self) -> crate::Result<Option<FrameId>> {
        let mut alloc = self.alloc.lock();
        if let Some(id) = alloc.free.pop() {
            return Ok(Some(id));
        }
        if alloc.grown >= self.segments.capacity() {
            return Ok(None);
        }
        // Reserve one slot in `free` before growing so `release` can never allocate or fail.
        alloc
            .free
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        let id = FrameId(alloc.grown);
        self.segments.ensure_segment(id)?;
        alloc.grown = alloc.grown.checked_add(1).ok_or_else(|| lost(id))?;
        Ok(Some(id))
    }

    /// Returns an empty (`tag == EMPTY_TAG`) frame to the user-space free list for reuse.
    pub(crate) fn release(&self, id: FrameId) {
        self.alloc.lock().free.push(id);
    }

    pub(crate) fn clear(&mut self) {
        self.segments.clear();
        let mut alloc = self.alloc.lock();
        alloc.free.clear();
        alloc.grown = 0;
    }
}

/// Lifecycle state of a page tracked by [`SlabPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageState {
    /// Loaded and readable; present in the CAR clocks.
    Resident(FrameId),
    /// Reserved by an in-flight loader running `fill` outside `SlabPool::residency`.
    Loading(FrameId),
}

/// Frames for pages, at most a byte budget's worth, read without a lock (module docs).
pub struct SlabPool {
    segments: FrameSegments,
    residency: parking_lot::Mutex<Residency>,
    load_ready: parking_lot::Condvar,
}

struct Residency {
    pages: HashMap<PageId, PageState>,
    resident_count: usize,
    policy: EvictionPolicy,
    /// Frames made and holding no page.
    free: Vec<FrameId>,
    /// Frames made: `0..grown`.
    grown: u32,
}

/// RAII cleanup guard for an in-flight [`SlabPool::fix`] load running outside `residency`.
struct LoadingFlight<'p> {
    pool: &'p SlabPool,
    page: PageId,
    id: FrameId,
    frame: &'p OptimisticFrame,
    latch: Option<WriteLatch<'p>>,
    active: bool,
}

impl<'p> LoadingFlight<'p> {
    fn latch(&self) -> Option<&WriteLatch<'p>> {
        self.latch.as_ref()
    }

    fn commit(mut self) -> crate::Result<Pinned<'p>> {
        let mut guard = self.pool.residency.lock();
        let residency = &mut *guard;
        if let Err(err) = residency.policy.reserve_admission() {
            // Clean up under the lock we already hold, then disarm Drop.
            if let Some(latch) = self.latch.take() {
                latch.retag_page(None);
                drop(latch);
            }
            if residency.pages.get(&self.page) == Some(&PageState::Loading(self.id)) {
                residency.pages.remove(&self.page);
            }
            residency.free.push(self.id);
            self.active = false;
            self.pool.load_ready.notify_all();
            return Err(err);
        }
        let pinned = match Pinned::take(self.frame, self.id, self.page) {
            Ok(pinned) => pinned,
            Err(err) => {
                if let Some(latch) = self.latch.take() {
                    latch.retag_page(None);
                    drop(latch);
                }
                if residency.pages.get(&self.page) == Some(&PageState::Loading(self.id)) {
                    residency.pages.remove(&self.page);
                }
                residency.free.push(self.id);
                self.active = false;
                self.pool.load_ready.notify_all();
                return Err(err);
            }
        };
        residency.policy.admit(self.page, self.id);
        residency
            .pages
            .insert(self.page, PageState::Resident(self.id));
        residency.resident_count = residency.resident_count.saturating_add(1);
        // Drop the write latch so `seq` becomes even before waking waiters or returning `Pinned`.
        drop(self.latch.take());
        self.active = false;
        self.pool.load_ready.notify_all();
        Ok(pinned)
    }
}

impl Drop for LoadingFlight<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some(latch) = self.latch.take() {
            latch.retag_page(None);
            drop(latch);
        }
        let mut residency = self.pool.residency.lock();
        if residency.pages.get(&self.page) == Some(&PageState::Loading(self.id)) {
            residency.pages.remove(&self.page);
        }
        residency.free.push(self.id);
        self.pool.load_ready.notify_all();
    }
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
        Ok(Self {
            segments: FrameSegments::new(profile.slab_align_bytes(), capacity),
            residency: parking_lot::Mutex::new(Residency {
                pages: HashMap::new(),
                resident_count: 0,
                policy: EvictionPolicy::new(usize::try_from(capacity).unwrap_or(usize::MAX)),
                free: Vec::new(),
                grown: 0,
            }),
            load_ready: parking_lot::Condvar::new(),
        })
    }

    /// Page `page`, pinned in a frame: found there, or put in a free frame, a new one, or the one
    /// the policy evicts, and filled by `fill` under the frame's write latch outside the pool's
    /// residency lock before any reader can see it. Concurrent hits and misses on unrelated pages
    /// never block behind `fill`; a concurrent `fix` for the same loading page waits event-driven
    /// until the load settles. A `fill` that fails leaves the page out and its error returned.
    /// [`LimboError::MemoryBudget`] if every frame the budget holds is pinned or loading.
    pub fn fix<F>(&self, page: PageId, fill: F) -> crate::Result<Pinned<'_>>
    where
        F: FnOnce(&WriteLatch<'_>) -> crate::Result<()>,
    {
        let flight = loop {
            let mut guard = self.residency.lock();
            match guard.pages.get(&page).copied() {
                Some(PageState::Resident(id)) => {
                    let frame = self.segments.get(id).ok_or_else(|| lost(id))?;
                    frame.mark_referenced();
                    return Pinned::take(frame, id, page);
                }
                Some(PageState::Loading(_)) => {
                    self.load_ready.wait(&mut guard);
                    continue;
                }
                None => {}
            }
            let residency = &mut *guard;
            residency
                .free
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            residency
                .pages
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            residency.policy.reserve_admission()?;
            let unseen = !residency.policy.is_ghost(page);
            let id = match residency.free.pop() {
                Some(id) => id,
                None => match self.grow(residency)? {
                    Some(id) => id,
                    None => self.evict(residency, unseen)?,
                },
            };
            let Some(frame) = self.segments.get(id) else {
                residency.free.push(id);
                return Err(lost(id));
            };
            let Some(latch) = frame.try_write_lock() else {
                residency.free.push(id);
                return Err(lost(id));
            };
            latch.retag_page(Some(page));
            frame.set_referenced(false);
            residency.pages.insert(page, PageState::Loading(id));
            break LoadingFlight {
                pool: self,
                page,
                id,
                frame,
                latch: Some(latch),
                active: true,
            };
        };

        let latch = flight.latch().ok_or_else(|| lost(flight.id))?;
        if let Err(err) = fill(latch) {
            drop(flight);
            return Err(err);
        }
        flight.commit()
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
        let frame = self.segments.get(at).ok_or(ReadRefused::NotResident)?;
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

    /// The frame holding `page`, if one does (under the pool's lock; not a hit). Returns `None`
    /// while `page` is still loading.
    #[must_use]
    pub fn resident(&self, page: PageId) -> Option<FrameId> {
        match self.residency.lock().pages.get(&page).copied() {
            Some(PageState::Resident(id)) => Some(id),
            Some(PageState::Loading(_)) | None => None,
        }
    }

    #[must_use]
    pub fn stats(&self) -> PoolStats {
        let resident_pages = self.residency.lock().resident_count;
        let (segments, made_frames) = self.segments.stats();
        PoolStats {
            capacity_frames: self.segments.capacity(),
            made_frames,
            made_bytes: bytes_of(u64::try_from(made_frames).unwrap_or(u64::MAX)),
            segments,
            resident_pages,
        }
    }

    /// The next frame never made, its segment made first if this is its first frame; None once
    /// the budget's frames are all made.
    fn grow(&self, residency: &mut Residency) -> crate::Result<Option<FrameId>> {
        if residency.grown >= self.segments.capacity() {
            return Ok(None);
        }
        let id = FrameId(residency.grown);
        self.segments.ensure_segment(id)?;
        residency.grown = residency.grown.checked_add(1).ok_or_else(|| lost(id))?;
        Ok(Some(id))
    }

    /// The frame of the page the policy evicts, out of the residency map and holding no page, so
    /// a reader still holding the page's old frame index is told it is not resident whatever
    /// the frame does next; refused when every frame is pinned or loading.
    fn evict(&self, residency: &mut Residency, unseen: bool) -> crate::Result<FrameId> {
        let victim = residency
            .policy
            .replace(|_, id, force| match self.segments.get(id) {
                Some(frame) if !frame.pinned() => {
                    if !force && frame.referenced.swap(false, Ordering::Relaxed) {
                        Candidate::Referenced
                    } else {
                        Candidate::Cold
                    }
                }
                _ => Candidate::Pinned,
            })?;
        let Some((victim_page, victim_frame)) = victim else {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "seqlock pool frame (every frame pinned)",
                asked: bytes_of(1),
                held: bytes_of(u64::from(residency.grown)),
                limit: bytes_of(u64::from(self.segments.capacity())),
            })));
        };
        if residency.pages.remove(&victim_page).is_some() {
            residency.resident_count = residency.resident_count.saturating_sub(1);
        }
        if unseen {
            residency.policy.trim_ghosts();
        }
        // Unpinned, so no writer holds it: only pinned frames are latched, and pins are taken
        // under this lock.
        let latch = self
            .segments
            .get(victim_frame)
            .and_then(OptimisticFrame::try_write_lock)
            .ok_or_else(|| lost(victim_frame))?;
        latch.retag_page(None);
        drop(latch);
        Ok(victim_frame)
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

/// A resident page and its frame, stamped for O(1) lazy deletion on external eviction/reclaim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Resident {
    page: PageId,
    frame: FrameId,
    stamp: u64,
}

/// Which ghost list a page evicted from a clock goes to: CAR's B1 (from the recency clock T1) or
/// B2 (from the frequency clock T2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ghost {
    Recent,
    Frequent,
}

/// What the pool says of a frame at a clock's hand.
pub(crate) enum Candidate {
    /// Pinned or latched: never evicted, its turn passed.
    Pinned,
    /// Hit since the hand last passed (its flag now cleared): a second chance, in T2.
    Referenced,
    /// Evictable cold candidate.
    Cold,
}

/// CAR (Bansal & Modha, FAST 2004, Fig. 2) over `capacity` frames: T1 and T2 as clocks (head the
/// hand, tail the newest), B1 and B2 as ghost lists, and `target_recent` ARC's adaptive target
/// for T1's length (`p`). Supports O(1) external removal (`reclaim` / `reusable`) via stamped
/// entries with bounded compaction.
pub(crate) struct EvictionPolicy {
    capacity: usize,
    target_recent: usize,
    recent: VecDeque<Resident>,
    frequent: VecDeque<Resident>,
    recent_live: usize,
    frequent_live: usize,
    present: HashMap<PageId, (Ghost, u64)>,
    stamp: u64,
    ghosts: Ghosts,
}

impl EvictionPolicy {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            target_recent: 0,
            recent: VecDeque::new(),
            frequent: VecDeque::new(),
            recent_live: 0,
            frequent_live: 0,
            present: HashMap::new(),
            stamp: 0,
            ghosts: Ghosts::default(),
        }
    }

    pub(crate) fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;
        self.target_recent = self.target_recent.min(capacity);
    }

    #[must_use]
    pub(crate) fn is_ghost(&self, page: PageId) -> bool {
        self.ghosts.of(page).is_some()
    }

    /// Room for [`Self::admit`]'s pushes, so admission can't fail after a frame is filled.
    pub(crate) fn reserve_admission(&mut self) -> crate::Result<()> {
        reserve(&mut self.recent)?;
        reserve(&mut self.frequent)?;
        self.present
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)
    }

    /// Puts `page` in `frame` into T1, or, if it was a ghost, into T2 with the target moved
    /// toward the list that would have kept it (CAR's lines 14-20). After `reserve_admission`.
    pub(crate) fn admit(&mut self, page: PageId, frame: FrameId) {
        if let Some((old_side, _)) = self.present.remove(&page) {
            self.shrink_live(old_side);
        }
        let ghost = self.ghosts.of(page);
        let recent_ghosts = self.ghosts.len(Ghost::Recent);
        let frequent_ghosts = self.ghosts.len(Ghost::Frequent);
        self.stamp = self.stamp.wrapping_add(1);
        let stamp = self.stamp;
        let resident = Resident { page, frame, stamp };
        match ghost {
            None => {
                self.present.insert(page, (Ghost::Recent, stamp));
                self.recent.push_back(resident);
                self.recent_live = self.recent_live.saturating_add(1);
                self.compact_clock(Ghost::Recent);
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
        self.present.insert(page, (Ghost::Frequent, stamp));
        self.frequent.push_back(resident);
        self.frequent_live = self.frequent_live.saturating_add(1);
        self.compact_clock(Ghost::Frequent);
    }

    /// Removes `page` evicted outside [`Self::replace`] (e.g., `reclaim` or shared-pool
    /// `reusable`) in O(1), optionally recording it in its ghost list.
    pub(crate) fn remove_external(&mut self, page: PageId, record_ghost: bool) {
        let Some((side, _)) = self.present.remove(&page) else {
            return;
        };
        self.shrink_live(side);
        self.compact_clock(side);
        if record_ghost && self.ghosts.reserve(side).is_ok() {
            self.ghosts.push(side, page);
            self.trim_ghosts();
        }
    }

    /// CAR's `replace` (lines 23-39): moves the hands until a cold, unpinned page leaves T1 (to B1)
    /// while T1 is at least its target, else T2 (to B2). Pinned pages keep their place and are
    /// passed; a referenced one is passed into T2's tail. The hands move at most twice the
    /// resident count plus one (a flag set again by readers can't keep them moving); then the
    /// first unpinned page leaves (`force == true`), whatever its flag. None when every page is
    /// pinned.
    pub(crate) fn replace(
        &mut self,
        mut candidate: impl FnMut(PageId, FrameId, bool) -> Candidate,
    ) -> crate::Result<Option<(PageId, FrameId)>> {
        let resident = self.recent_live.saturating_add(self.frequent_live);
        if resident == 0 {
            return Ok(None);
        }
        let moves = resident.saturating_mul(2).saturating_add(1);
        for _ in 0..moves {
            let from_recent = self.recent_live > 0
                && (self.recent_live >= self.target_recent.max(1) || self.frequent_live == 0);
            let side = if from_recent {
                Ghost::Recent
            } else {
                Ghost::Frequent
            };
            reserve(&mut self.frequent)?;
            self.ghosts.reserve(side)?;
            let Some(head) = self.pop_live(side) else {
                break;
            };
            match candidate(head.page, head.frame, false) {
                Candidate::Pinned => {
                    if from_recent {
                        self.recent.push_back(head);
                    } else {
                        self.frequent.push_back(head);
                    }
                }
                Candidate::Referenced => {
                    if from_recent {
                        self.recent_live = self.recent_live.saturating_sub(1);
                        self.frequent_live = self.frequent_live.saturating_add(1);
                        self.present
                            .insert(head.page, (Ghost::Frequent, head.stamp));
                    }
                    self.frequent.push_back(head);
                }
                Candidate::Cold => {
                    self.present.remove(&head.page);
                    self.shrink_live(side);
                    self.ghosts.push(side, head.page);
                    return Ok(Some((head.page, head.frame)));
                }
            }
        }
        for side in [Ghost::Recent, Ghost::Frequent] {
            self.compact_clock(side);
            let len = match side {
                Ghost::Recent => self.recent.len(),
                Ghost::Frequent => self.frequent.len(),
            };
            for _ in 0..len {
                let Some(head) = self.pop_live(side) else {
                    break;
                };
                match candidate(head.page, head.frame, true) {
                    Candidate::Pinned => {
                        if matches!(side, Ghost::Recent) {
                            self.recent.push_back(head);
                        } else {
                            self.frequent.push_back(head);
                        }
                    }
                    Candidate::Cold | Candidate::Referenced => {
                        self.ghosts.reserve(side)?;
                        self.present.remove(&head.page);
                        self.shrink_live(side);
                        self.ghosts.push(side, head.page);
                        return Ok(Some((head.page, head.frame)));
                    }
                }
            }
        }
        Ok(None)
    }

    /// CAR's directory replacement (lines 7-10), after an eviction for a page in no ghost list:
    /// T1 and B1 together, and all four together, stay within one and two capacities.
    pub(crate) fn trim_ghosts(&mut self) {
        let recent_side = self
            .recent_live
            .saturating_add(self.ghosts.len(Ghost::Recent));
        let all = recent_side
            .saturating_add(self.frequent_live)
            .saturating_add(self.ghosts.len(Ghost::Frequent));
        if recent_side >= self.capacity {
            self.ghosts.discard_oldest(Ghost::Recent);
        } else if all >= self.capacity.saturating_mul(2) {
            self.ghosts.discard_oldest(Ghost::Frequent);
        }
    }

    fn pop_live(&mut self, side: Ghost) -> Option<Resident> {
        let queue = match side {
            Ghost::Recent => &mut self.recent,
            Ghost::Frequent => &mut self.frequent,
        };
        while let Some(head) = queue.pop_front() {
            if self.present.get(&head.page) == Some(&(side, head.stamp)) {
                return Some(head);
            }
        }
        None
    }

    fn shrink_live(&mut self, side: Ghost) {
        match side {
            Ghost::Recent => self.recent_live = self.recent_live.saturating_sub(1),
            Ghost::Frequent => self.frequent_live = self.frequent_live.saturating_sub(1),
        }
    }

    fn compact_clock(&mut self, side: Ghost) {
        let Self {
            present,
            recent,
            frequent,
            recent_live,
            frequent_live,
            ..
        } = self;
        let (queue, live) = match side {
            Ghost::Recent => (recent, *recent_live),
            Ghost::Frequent => (frequent, *frequent_live),
        };
        if queue.len() > live.saturating_mul(2).saturating_add(1) {
            queue.retain(|r| present.get(&r.page) == Some(&(side, r.stamp)));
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
