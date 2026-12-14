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
//! Which page leaves is zero-lock `SIEVE` (Zhang et al., NSDI 2024) or `S3-FIFO` (Yang et al.,
//! SOSP 2023) via [`super::sieve_page::EvictionRing`], reversible in place via
//! [`SlabPool::set_eviction_policy`]. Hot hits resolve through a lock-free cache-line directory
//! and touch the frame's visited/frequency counters without taking any eviction mutex or writing
//! to a hot frame's cache line. Misses reserve a frame under the residency lock, mark the page
//! `Loading`, and drop the lock before calling `fill`, so disk I/O never stalls concurrent hits
//! or misses on unrelated pages; a concurrent `fix` for the same loading page parks event-driven
//! on `load_ready` until the load finishes or fails. Eviction scans are strictly bounded to
//! `<= 2 * frame_count` steps, kick dirty victims via [`EvictDecision::KickDirtyWriteback`], and
//! refuse a pool whose every frame is pinned with [`LimboError::MemoryBudget`].

use crate::storage::machine_profile::MachineProfile;
use crate::storage::versioned::page::PAGE_SIZE;
use crate::storage::versioned::sieve_page::{
    touch_meta, EvictDecision, EvictStats, EvictionPolicy, EvictionRing, FrameMetaView, CLAIMED,
    MAX_PINS,
};
use crate::sync::atomic::{
    fence, AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use crate::sync::{Mutex, OnceLock};
use crate::{BudgetFull, LimboError};
use std::collections::HashMap;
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
    freq: AtomicU8,
    dirty: AtomicBool,
    mutation_epoch: AtomicU64,
}

impl OptimisticFrame {
    fn empty() -> Self {
        Self {
            seq: AtomicU64::new(0),
            tag: AtomicU64::new(EMPTY_TAG),
            words: std::array::from_fn(|_| AtomicU64::new(0)),
            pins: AtomicU32::new(CLAIMED),
            referenced: AtomicBool::new(false),
            freq: AtomicU8::new(0),
            dirty: AtomicBool::new(false),
            mutation_epoch: AtomicU64::new(0),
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

    /// Advances the frame's mutation epoch on an actual page content, dirty-mark, or residency
    /// change. Acquiring [`Self::try_write_lock`] solely for read-only inspection does not call
    /// this.
    #[inline]
    pub(crate) fn bump_mutation_epoch(&self) {
        self.mutation_epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// The mutation epoch of `expected` if this frame currently holds `expected` unlatched;
    /// `None` if latched, changed mid-check, or holding another page.
    ///
    /// Unlike [`Self::consistent_generation`], read-only `WriteLatch` acquisitions do not advance
    /// this epoch.
    #[must_use]
    pub(crate) fn consistent_mutation_epoch(&self, expected: PageId) -> Option<u64> {
        let seq = self.seq.load(Ordering::Acquire);
        if seq & 1 == 1 || self.tag.load(Ordering::Relaxed) != expected.get() {
            return None;
        }
        let epoch = self.mutation_epoch.load(Ordering::SeqCst);
        fence(Ordering::Acquire);
        if self.seq.load(Ordering::Relaxed) == seq {
            Some(epoch)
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
            dirty: std::cell::Cell::new(false),
        })
    }

    /// Acquires [`WriteLatch`] when the caller already holds exclusive external mutual exclusion
    /// over this frame (e.g. `Pool::Frame::page` write guard), avoiding an unnecessary CAS while
    /// preserving Boehm MSPC 2012 odd-sequence ordering before any word store.
    #[inline]
    pub(crate) fn write_lock_exclusive(&self) -> Option<WriteLatch<'_>> {
        let even = self.seq.load(Ordering::Relaxed);
        if (even & 1) == 1 {
            return None;
        }
        let begun = even.wrapping_add(1);
        self.seq.store(begun, Ordering::Relaxed);
        fence(Ordering::Release);
        Some(WriteLatch {
            frame: self,
            unlock_seq: begun.wrapping_add(1),
            dirty: std::cell::Cell::new(false),
        })
    }

    /// Zero-lock `SIEVE`/`S3-FIFO` touch: zero dirty cache-line stores once hot.
    #[inline]
    pub(crate) fn touch(&self) {
        touch_meta(&self.referenced, &self.freq);
    }

    pub(crate) fn reset_eviction(&self) {
        self.referenced.store(false, Ordering::Relaxed);
        self.freq.store(0, Ordering::Relaxed);
    }

    pub(crate) fn carry_to_sieve(&self) {
        let hit = self.freq.swap(0, Ordering::Relaxed) > 0;
        self.referenced.store(hit, Ordering::Relaxed);
    }

    pub(crate) fn carry_to_s3fifo(&self) {
        let hit = self.referenced.swap(false, Ordering::Relaxed);
        self.freq.store(u8::from(hit), Ordering::Relaxed);
    }

    #[must_use]
    pub(crate) fn is_referenced(&self) -> bool {
        self.referenced.load(Ordering::Relaxed)
    }

    pub(crate) fn clear_referenced(&self) {
        self.referenced.store(false, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn take_referenced(&self) -> bool {
        self.referenced.swap(false, Ordering::Relaxed)
    }

    #[must_use]
    pub(crate) fn freq(&self) -> u8 {
        self.freq.load(Ordering::Relaxed)
    }

    pub(crate) fn set_freq(&self, freq: u8) {
        self.freq.store(freq, Ordering::Relaxed);
    }

    #[must_use]
    pub(crate) fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    pub(crate) fn set_dirty(&self, dirty: bool) {
        self.dirty.store(dirty, Ordering::SeqCst);
    }

    /// Advances the mutation epoch before setting `dirty = true` so concurrent writeback sees
    /// either the bumped epoch before `take_dirty` or `dirty == true` after `take_dirty`.
    pub(crate) fn mark_dirty(&self) {
        self.bump_mutation_epoch();
        self.dirty.store(true, Ordering::SeqCst);
    }

    /// Atomically clears the dirty flag with `SeqCst` ordering and returns its prior state.
    pub(crate) fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::SeqCst)
    }

    fn is_pinned(&self) -> bool {
        (self.pins.load(Ordering::Acquire) & !CLAIMED) != 0
            || (self.seq.load(Ordering::Relaxed) & 1) == 1
    }

    /// Claims an unpinned, unlatched frame for eviction in one CAS (never loops).
    fn try_claim(&self) -> bool {
        if (self.seq.load(Ordering::Acquire) & 1) == 1 {
            return false;
        }
        if self
            .pins
            .compare_exchange(0, CLAIMED, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return false;
        }
        if (self.seq.load(Ordering::Acquire) & 1) == 1 {
            self.release_claim();
            return false;
        }
        true
    }

    fn release_claim(&self) {
        self.pins.fetch_and(!CLAIMED, Ordering::Release);
    }

    /// Publishes an admitted frame with `pins == 1` (clearing `CLAIMED`) for its loader's `Pinned`.
    fn admit_pinned(&self) {
        self.pins.store(1, Ordering::Release);
    }

    /// Lock-free atomic pin attempt: fails immediately while `CLAIMED` or at `MAX_PINS`.
    fn try_pin(&self) -> Option<()> {
        let mut cur = self.pins.load(Ordering::Acquire);
        loop {
            if (cur & CLAIMED) != 0 || cur == MAX_PINS {
                return None;
            }
            let next = cur.checked_add(1)?;
            match self
                .pins
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some(()),
                Err(seen) => {
                    cur = seen;
                    std::hint::spin_loop();
                }
            }
        }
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
    #[inline]
    pub fn read_bytes(
        &self,
        byte_range: Range<usize>,
        out: &mut [u8],
    ) -> Result<usize, ReadRefused> {
        read_atomic_byte_range(&self.frame.words, byte_range, out).ok_or(ReadRefused::OutOfFrame)
    }

    /// Reads a little-endian `u16` at `at` directly from 1–2 relaxed `AtomicU64` word loads
    /// without intermediate byte-buffer copies (validated by [`Self::validate`] / [`Self::finish`]).
    #[inline]
    pub fn read_u16(&self, at: usize) -> Result<u16, ReadRefused> {
        read_atomic_u16(&self.frame.words, at).ok_or(ReadRefused::OutOfFrame)
    }

    /// Reads a little-endian `u64` at `at` directly from 1–2 relaxed `AtomicU64` word loads
    /// without intermediate byte-buffer copies.
    #[inline]
    pub fn read_u64_le(&self, at: usize) -> Result<u64, ReadRefused> {
        read_atomic_u64_le(&self.frame.words, at).ok_or(ReadRefused::OutOfFrame)
    }

    /// Copies `len` bytes starting at `start` into `out[rem..rem + len]` (where `rem = start & 7`)
    /// via pure aligned relaxed `AtomicU64` word loads and fixed 8-byte stores with zero bit-shift
    /// carry loop, returning `rem`. Callers must provide `out.len() >= (rem + len).div_ceil(8) * 8`.
    #[inline(always)]
    pub fn read_bytes_aligned(
        &self,
        start: usize,
        len: usize,
        out: &mut [u8],
    ) -> Result<usize, ReadRefused> {
        read_atomic_bytes_aligned(&self.frame.words, start, len, out).ok_or(ReadRefused::OutOfFrame)
    }

    /// Out-of-line cold variant of [`Self::read_bytes_aligned`] for fallback branches (e.g. non-8B
    /// keys in `optimistic_leaf_lookup_bytes_u64`) so hot lookup bodies stay compact in L1i.
    #[cold]
    #[inline(never)]
    pub fn read_bytes_aligned_cold(
        &self,
        start: usize,
        len: usize,
        out: &mut [u8],
    ) -> Result<usize, ReadRefused> {
        read_atomic_bytes_aligned(&self.frame.words, start, len, out).ok_or(ReadRefused::OutOfFrame)
    }

    /// Reads a big-endian `u64` at `at` directly from 1–2 relaxed `AtomicU64` word loads
    /// without intermediate byte-buffer copies.
    #[inline]
    pub fn read_u64_be(&self, at: usize) -> Result<u64, ReadRefused> {
        read_atomic_u64_le(&self.frame.words, at)
            .map(u64::swap_bytes)
            .ok_or(ReadRefused::OutOfFrame)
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

/// Reads a little-endian `u16` at byte offset `at` from `words_all` using 1–2 relaxed word loads.
#[inline]
fn read_atomic_u16(words_all: &[AtomicU64; PAGE_WORDS], at: usize) -> Option<u16> {
    let end = at.checked_add(2)?;
    if end > PAGE_SIZE {
        return None;
    }
    let w = at >> 3;
    let rem = at & 7;
    let lo = words_all.get(w)?.load(Ordering::Relaxed);
    if rem <= 6 {
        let shift = rem << 3;
        u16::try_from((lo >> shift) & 0xffff).ok()
    } else {
        let hi = words_all.get(w.checked_add(1)?)?.load(Ordering::Relaxed);
        let merged = (lo >> 56) | ((hi & 0xff) << 8);
        u16::try_from(merged).ok()
    }
}

/// Reads a little-endian `u64` at byte offset `at` from `words_all` using 1–2 relaxed word loads.
#[inline]
fn read_atomic_u64_le(words_all: &[AtomicU64; PAGE_WORDS], at: usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    if end > PAGE_SIZE {
        return None;
    }
    let w = at >> 3;
    let rem = at & 7;
    let lo = words_all.get(w)?.load(Ordering::Relaxed);
    if rem == 0 {
        Some(lo)
    } else {
        let hi = words_all.get(w.checked_add(1)?)?.load(Ordering::Relaxed);
        let shift = rem << 3;
        let inv = 64usize.checked_sub(shift)?;
        Some((lo >> shift) | (hi << inv))
    }
}

/// Pairwise (`2 x u64` = 128-bit) copy for wider cells (> 4 words), kept out-of-line so hot
/// leaf lookup functions stay compact in L1i while avoiding LLVM's mod-3 unroll (`umulh`) prolog.
#[inline(never)]
fn copy_atomic_words_wide(src_words: &[AtomicU64], dst_chunks: &mut [[u8; 8]]) {
    let (src_pairs, src_tail) = src_words.as_chunks::<2>();
    let (dst_pairs, dst_tail) = dst_chunks.as_chunks_mut::<2>();
    for ([s0, s1], [d0, d1]) in src_pairs.iter().zip(dst_pairs) {
        *d0 = s0.load(Ordering::Relaxed).to_le_bytes();
        *d1 = s1.load(Ordering::Relaxed).to_le_bytes();
    }
    if let (Some(s), Some(d)) = (src_tail.first(), dst_tail.first_mut()) {
        *d = s.load(Ordering::Relaxed).to_le_bytes();
    }
}

/// Copies `len` bytes starting at `start` into `out[rem..rem + len]` (where `rem = start & 7`)
/// using pure aligned relaxed `AtomicU64` word loads and fixed 8-byte stores with zero bit-shift
/// carry loop, returning `rem`. Callers must provide `out.len() >= (rem + len).div_ceil(8) * 8`.
#[inline(always)]
fn read_atomic_bytes_aligned(
    words_all: &[AtomicU64; PAGE_WORDS],
    start: usize,
    len: usize,
    out: &mut [u8],
) -> Option<usize> {
    let end = start.checked_add(len)?;
    if end > PAGE_SIZE {
        return None;
    }
    if len == 0 {
        return Some(0);
    }
    let w0 = start >> 3;
    let rem = start & 7;
    // Since `rem <= 7`, `len` bytes span either `k = len.div_ceil(8)` or `k + 1` aligned words.
    // Copying `k + 1` words whenever inside the page frame and output buffer makes the word count
    // independent of `rem`, eliminating unpredictable `rem`-driven branch mispredictions.
    let fixed_words = len.div_ceil(8).saturating_add(1);
    let words = if w0.saturating_add(fixed_words) <= PAGE_WORDS
        && fixed_words.saturating_mul(8) <= out.len()
    {
        fixed_words
    } else {
        rem.checked_add(len)?.div_ceil(8)
    };
    let padded_len = words.checked_mul(8)?;
    let dst = out.get_mut(..padded_len)?;
    let src_words = words_all.get(w0..w0.checked_add(words)?)?;
    let (dst_chunks, _) = dst.as_chunks_mut::<8>();
    match (src_words, dst_chunks) {
        ([s0, s1, s2, s3], [d0, d1, d2, d3]) => {
            *d0 = s0.load(Ordering::Relaxed).to_le_bytes();
            *d1 = s1.load(Ordering::Relaxed).to_le_bytes();
            *d2 = s2.load(Ordering::Relaxed).to_le_bytes();
            *d3 = s3.load(Ordering::Relaxed).to_le_bytes();
        }
        ([s0, s1, s2], [d0, d1, d2]) => {
            *d0 = s0.load(Ordering::Relaxed).to_le_bytes();
            *d1 = s1.load(Ordering::Relaxed).to_le_bytes();
            *d2 = s2.load(Ordering::Relaxed).to_le_bytes();
        }
        ([s0, s1], [d0, d1]) => {
            *d0 = s0.load(Ordering::Relaxed).to_le_bytes();
            *d1 = s1.load(Ordering::Relaxed).to_le_bytes();
        }
        ([s0], [d0]) => {
            *d0 = s0.load(Ordering::Relaxed).to_le_bytes();
        }
        (src_rest, dst_rest) => copy_atomic_words_wide(src_rest, dst_rest),
    }
    Some(rem)
}

/// Copies bytes `byte_range` from `words` into the front of `out`, touching only overlapping
/// `AtomicU64` words. Returns `None` if `byte_range` or `out` is out of bounds.
#[inline]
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
    let mut pos = byte_range.start;
    let mut written = 0usize;
    let head_rem = pos & 7;
    if head_rem != 0 {
        let take = (8usize.checked_sub(head_rem)?).min(len);
        let le = words_all
            .get(pos >> 3)?
            .load(Ordering::Relaxed)
            .to_le_bytes();
        let src = le.get(head_rem..head_rem.checked_add(take)?)?;
        dst.get_mut(..take)?.copy_from_slice(src);
        pos = pos.checked_add(take)?;
        written = take;
    }
    let remaining = len.checked_sub(written)?;
    let full_words = remaining >> 3;
    if full_words > 0 {
        let start_word = pos >> 3;
        let words = words_all.get(start_word..start_word.checked_add(full_words)?)?;
        let mid_end = written.checked_add(full_words << 3)?;
        let mid_dst = dst.get_mut(written..mid_end)?;
        let (dst_chunks, _) = mid_dst.as_chunks_mut::<8>();
        for (word_atomic, dst_chunk) in words.iter().zip(dst_chunks) {
            *dst_chunk = word_atomic.load(Ordering::Relaxed).to_le_bytes();
        }
        pos = pos.checked_add(full_words << 3)?;
        written = mid_end;
    }
    let tail = len.checked_sub(written)?;
    if tail > 0 {
        let le = words_all
            .get(pos >> 3)?
            .load(Ordering::Relaxed)
            .to_le_bytes();
        dst.get_mut(written..len)?.copy_from_slice(le.get(..tail)?);
    }
    Some(len)
}

/// A frame held for writing: its sequence odd until this is dropped.
pub struct WriteLatch<'f> {
    frame: &'f OptimisticFrame,
    unlock_seq: u64,
    dirty: std::cell::Cell<bool>,
}

impl WriteLatch<'_> {
    /// Reads a little-endian `u16` at `at` from the exclusively latched frame with 1–2 relaxed
    /// word loads.
    #[inline]
    pub fn read_u16_locked(&self, at: usize) -> Result<u16, OutOfFrame> {
        read_atomic_u16(&self.frame.words, at).ok_or(OutOfFrame { at, len: 2 })
    }

    /// Reads a little-endian `u64` at `at` from the exclusively latched frame with 1–2 relaxed word
    /// loads.
    #[inline]
    pub fn read_u64_le_locked(&self, at: usize) -> Result<u64, OutOfFrame> {
        read_atomic_u64_le(&self.frame.words, at).ok_or(OutOfFrame { at, len: 8 })
    }

    /// Reads a big-endian `u64` at `at` from the exclusively latched frame with 1–2 relaxed word
    /// loads.
    #[inline]
    pub fn read_u64_be_locked(&self, at: usize) -> Result<u64, OutOfFrame> {
        read_atomic_u64_le(&self.frame.words, at)
            .map(u64::swap_bytes)
            .ok_or(OutOfFrame { at, len: 8 })
    }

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
        if !words.is_empty() {
            self.dirty.set(true);
        }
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
        let len = bytes.len();
        let end = byte_offset.checked_add(len).ok_or(refused)?;
        if end > PAGE_SIZE {
            return Err(refused);
        }
        if len == 0 {
            return Ok(0);
        }
        self.dirty.set(true);
        let mut pos = byte_offset;
        let mut read = 0usize;
        let mut words_written = 0usize;
        let head_rem = pos & 7;
        if head_rem != 0 {
            let take = (8usize.checked_sub(head_rem).ok_or(refused)?).min(len);
            let slot = self.frame.words.get(pos >> 3).ok_or(refused)?;
            let mut val = 0u64;
            let mut mask = 0u64;
            for (k, &b) in bytes.get(..take).ok_or(refused)?.iter().enumerate() {
                let shift = head_rem.checked_add(k).ok_or(refused)? << 3;
                val |= u64::from(b) << shift;
                mask |= 0xffu64 << shift;
            }
            let cur = slot.load(Ordering::Relaxed);
            slot.store((cur & !mask) | val, Ordering::Relaxed);
            pos = pos.checked_add(take).ok_or(refused)?;
            read = take;
            words_written = words_written.checked_add(1).ok_or(refused)?;
        }
        let remaining = len.checked_sub(read).ok_or(refused)?;
        let full_words = remaining >> 3;
        if full_words > 0 {
            let start_word = pos >> 3;
            let slots = self
                .frame
                .words
                .get(start_word..start_word.checked_add(full_words).ok_or(refused)?)
                .ok_or(refused)?;
            let mid_end = read.checked_add(full_words << 3).ok_or(refused)?;
            let mid_src = bytes.get(read..mid_end).ok_or(refused)?;
            for (slot, chunk) in slots.iter().zip(mid_src.as_chunks::<8>().0) {
                slot.store(u64::from_le_bytes(*chunk), Ordering::Relaxed);
            }
            pos = pos.checked_add(full_words << 3).ok_or(refused)?;
            read = mid_end;
            words_written = words_written.checked_add(full_words).ok_or(refused)?;
        }
        let tail = len.checked_sub(read).ok_or(refused)?;
        if tail > 0 {
            let slot = self.frame.words.get(pos >> 3).ok_or(refused)?;
            let mut val = 0u64;
            for (k, &b) in bytes.get(read..len).ok_or(refused)?.iter().enumerate() {
                val |= u64::from(b) << (k << 3);
            }
            let keep_mask = !0u64 << (tail << 3);
            let cur = slot.load(Ordering::Relaxed);
            slot.store((cur & keep_mask) | val, Ordering::Relaxed);
            words_written = words_written.checked_add(1).ok_or(refused)?;
        }
        Ok(words_written)
    }

    /// Writes a 2-byte-aligned little-endian `u16` directly in one `AtomicU64` word RMW.
    #[inline]
    pub fn write_u16_aligned(&self, byte_offset: usize, val: u16) -> Result<usize, OutOfFrame> {
        let refused = OutOfFrame {
            at: byte_offset,
            len: 2,
        };
        let end = byte_offset.checked_add(2).ok_or(refused)?;
        if (byte_offset & 1) != 0 || end > PAGE_SIZE {
            return Err(refused);
        }
        let slot = self.frame.words.get(byte_offset >> 3).ok_or(refused)?;
        let shift = (byte_offset & 7) << 3;
        let mask = !(0xffffu64 << shift);
        self.dirty.set(true);
        let cur = slot.load(Ordering::Relaxed);
        slot.store((cur & mask) | (u64::from(val) << shift), Ordering::Relaxed);
        Ok(1)
    }

    /// Writes the page header `(count, content)` pair at bytes `2..6` inside word 0 in one word RMW.
    #[inline]
    pub fn write_header_count_content(
        &self,
        count: u16,
        content: u16,
    ) -> Result<usize, OutOfFrame> {
        let slot0 = self
            .frame
            .words
            .first()
            .ok_or(OutOfFrame { at: 2, len: 4 })?;
        self.dirty.set(true);
        let cur = slot0.load(Ordering::Relaxed);
        let next = (cur & !0x0000_ffff_ffff_0000u64)
            | (u64::from(count) << 16)
            | (u64::from(content) << 32);
        slot0.store(next, Ordering::Relaxed);
        Ok(1)
    }

    /// Writes a little-endian `u64` at `byte_offset` directly using 1–2 word stores without a
    /// byte-range bounce loop.
    #[inline]
    pub fn write_u64_le(&self, byte_offset: usize, val: u64) -> Result<usize, OutOfFrame> {
        let refused = OutOfFrame {
            at: byte_offset,
            len: 8,
        };
        let end = byte_offset.checked_add(8).ok_or(refused)?;
        if end > PAGE_SIZE {
            return Err(refused);
        }
        let w = byte_offset >> 3;
        let rem = byte_offset & 7;
        self.dirty.set(true);
        if rem == 0 {
            self.frame
                .words
                .get(w)
                .ok_or(refused)?
                .store(val, Ordering::Relaxed);
            return Ok(1);
        }
        let shift = rem << 3;
        let inv = 64usize.checked_sub(shift).ok_or(refused)?;
        let lo_slot = self.frame.words.get(w).ok_or(refused)?;
        let hi_slot = self
            .frame
            .words
            .get(w.checked_add(1).ok_or(refused)?)
            .ok_or(refused)?;
        let lo_keep = 1u64
            .checked_shl(u32::try_from(shift).map_err(|_| refused)?)
            .ok_or(refused)?
            .wrapping_sub(1);
        let lo_cur = lo_slot.load(Ordering::Relaxed);
        lo_slot.store((lo_cur & lo_keep) | (val << shift), Ordering::Relaxed);
        let hi_cur = hi_slot.load(Ordering::Relaxed);
        hi_slot.store((hi_cur & !lo_keep) | (val >> inv), Ordering::Relaxed);
        Ok(2)
    }

    /// Shifts `shift_slots` consecutive 2-byte slots starting at 2-byte-aligned `slot_pos` right
    /// by one slot (`+2` bytes) in place across `self.frame.words` and writes `new_slot` at
    /// `slot_pos`, with zero scratch-buffer copy-out/copy-in.
    #[inline]
    pub fn shift_u16_slots_right(
        &self,
        slot_pos: usize,
        shift_slots: usize,
        new_slot: u16,
    ) -> Result<usize, OutOfFrame> {
        if shift_slots == 0 {
            return self.write_u16_aligned(slot_pos, new_slot);
        }
        let total_slots = shift_slots.checked_add(1).ok_or(OutOfFrame {
            at: slot_pos,
            len: 2,
        })?;
        let total_bytes = total_slots.checked_mul(2).ok_or(OutOfFrame {
            at: slot_pos,
            len: 2,
        })?;
        let refused = OutOfFrame {
            at: slot_pos,
            len: total_bytes,
        };
        let dst_end = slot_pos.checked_add(total_bytes).ok_or(refused)?;
        if (slot_pos & 1) != 0 || dst_end > PAGE_SIZE {
            return Err(refused);
        }
        let start_w = slot_pos >> 3;
        let end_w = dst_end.checked_sub(1).ok_or(refused)? >> 3;
        self.dirty.set(true);
        if start_w == end_w {
            let lo_bit = (slot_pos & 7) << 3;
            let end_bytes = dst_end.checked_sub(start_w << 3).ok_or(refused)?;
            let hi_bit = end_bytes << 3;
            let lo_mask = 1u64
                .checked_shl(u32::try_from(lo_bit).map_err(|_| refused)?)
                .ok_or(refused)?
                .wrapping_sub(1);
            let hi_mask = if hi_bit == 64 {
                !0u64
            } else {
                1u64.checked_shl(u32::try_from(hi_bit).map_err(|_| refused)?)
                    .ok_or(refused)?
                    .wrapping_sub(1)
            };
            let span_mask = hi_mask & !lo_mask;
            let src_hi_bit = hi_bit.checked_sub(16).ok_or(refused)?;
            let src_hi_mask = 1u64
                .checked_shl(u32::try_from(src_hi_bit).map_err(|_| refused)?)
                .ok_or(refused)?
                .wrapping_sub(1);
            let src_mask = src_hi_mask & !lo_mask;
            let slot = self.frame.words.get(start_w).ok_or(refused)?;
            let cur = slot.load(Ordering::Relaxed);
            let shifted = ((cur & src_mask) << 16) | (u64::from(new_slot) << lo_bit);
            slot.store((cur & !span_mask) | shifted, Ordering::Relaxed);
            return Ok(1);
        }

        let end_bytes = dst_end.checked_sub(end_w << 3).ok_or(refused)?;
        let hi_bit = end_bytes << 3;
        let dst_mask = if hi_bit == 64 {
            !0u64
        } else {
            1u64.checked_shl(u32::try_from(hi_bit).map_err(|_| refused)?)
                .ok_or(refused)?
                .wrapping_sub(1)
        };
        let mut prev_w = end_w.checked_sub(1).ok_or(refused)?;
        let end_slot = self.frame.words.get(end_w).ok_or(refused)?;
        let end_cur = end_slot.load(Ordering::Relaxed);
        let mut prev_val = self
            .frame
            .words
            .get(prev_w)
            .ok_or(refused)?
            .load(Ordering::Relaxed);
        let end_shifted = ((end_cur << 16) | (prev_val >> 48)) & dst_mask;
        end_slot.store((end_cur & !dst_mask) | end_shifted, Ordering::Relaxed);

        let mut cur_w = prev_w;
        while cur_w > start_w {
            prev_w = cur_w.checked_sub(1).ok_or(refused)?;
            let next_prev = self
                .frame
                .words
                .get(prev_w)
                .ok_or(refused)?
                .load(Ordering::Relaxed);
            self.frame
                .words
                .get(cur_w)
                .ok_or(refused)?
                .store((prev_val << 16) | (next_prev >> 48), Ordering::Relaxed);
            prev_val = next_prev;
            cur_w = prev_w;
        }

        let lo_bit = (slot_pos & 7) << 3;
        let keep_mask = 1u64
            .checked_shl(u32::try_from(lo_bit).map_err(|_| refused)?)
            .ok_or(refused)?
            .wrapping_sub(1);
        let start_shifted = ((prev_val & !keep_mask) << 16) | (u64::from(new_slot) << lo_bit);
        self.frame
            .words
            .get(start_w)
            .ok_or(refused)?
            .store((prev_val & keep_mask) | start_shifted, Ordering::Relaxed);
        end_w
            .checked_sub(start_w)
            .and_then(|d| d.checked_add(1))
            .ok_or(refused)
    }

    /// Stores all `PAGE_SIZE` bytes of `bytes` as little-endian words.
    pub(crate) fn write_bytes(&self, bytes: &[u8; PAGE_SIZE]) {
        self.dirty.set(true);
        for (slot, chunk) in self.frame.words.iter().zip(bytes.as_chunks::<8>().0) {
            slot.store(u64::from_le_bytes(*chunk), Ordering::Relaxed);
        }
    }

    /// Zeroes every word of the page.
    pub(crate) fn fill_zero(&self) {
        self.dirty.set(true);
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
        self.dirty.set(true);
        self.frame
            .tag
            .store(page.map_or(EMPTY_TAG, PageId::get), Ordering::Relaxed);
    }
}

impl Drop for WriteLatch<'_> {
    fn drop(&mut self) {
        if self.dirty.get() {
            self.frame.mutation_epoch.fetch_add(1, Ordering::Release);
        }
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
    /// Lock-free hot-hit pin: pins `frame`, re-verifies `tag == page` under the pin, and records
    /// a zero-lock `SIEVE`/`S3-FIFO` touch. Returns `None` if `frame` is claimed, loading,
    /// maxed out, or holds another page.
    fn try_pin_resident(frame: &'p OptimisticFrame, id: FrameId, page: PageId) -> Option<Self> {
        let pinned = Self::try_pin_resident_no_touch(frame, id, page)?;
        frame.touch();
        Some(pinned)
    }

    /// Lock-free pin without recording a hit (used when pinning a kicked dirty victim for
    /// writeback so the writeback itself does not artificially heat the evicted page).
    fn try_pin_resident_no_touch(
        frame: &'p OptimisticFrame,
        id: FrameId,
        page: PageId,
    ) -> Option<Self> {
        frame.try_pin()?;
        if frame.tag.load(Ordering::Acquire) == page.get() {
            Some(Self { frame, id, page })
        } else {
            frame.pins.fetch_sub(1, Ordering::Release);
            None
        }
    }

    /// Pins a resident frame while holding `SlabPool::residency`.
    fn take_locked(frame: &'p OptimisticFrame, id: FrameId, page: PageId) -> crate::Result<Self> {
        frame.try_pin().ok_or_else(|| {
            LimboError::InternalError(format!(
                "seqlock pool: frame {} cannot be pinned while resident",
                id.0
            ))
        })?;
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

    /// Marks the pinned frame dirty so eviction triggers [`EvictDecision::KickDirtyWriteback`]
    /// instead of silently dropping unwritten changes.
    pub fn mark_dirty(&self) {
        self.frame.mark_dirty();
    }

    /// Marks the pinned frame clean after its contents have been written back.
    pub fn mark_clean(&self) {
        self.frame.set_dirty(false);
    }

    /// Whether the pinned frame is currently marked dirty.
    #[must_use]
    pub fn is_dirty(&self) -> bool {
        self.frame.is_dirty()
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

/// Doubling levels in [`FrameSegments::tail_dirs`], covering up to `2^32 - 1` uniform tail
/// chunks lazily with zero upfront heap allocation even when `capacity == u32::MAX`.
const TAIL_DIR_LEVELS: usize = u32::BITS as usize;

/// Located position of a [`FrameId`] inside [`FrameSegments`]: either inside the doubling prefix
/// (`id < prefix_frames`) or inside the uniform bounded-chunk tail directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SegmentPos {
    Prefix {
        seg: usize,
        offset: usize,
    },
    Tail {
        dir: usize,
        dir_off: usize,
        offset: usize,
    },
}

/// Hardware-derived maximum segment size in frames: the largest power-of-two frame count fitting
/// within one OS page-table span (`os_page_size * PAGE_WORDS`: 2 MiB on 4 KiB kernels, 8 MiB on
/// 16 KiB Apple Silicon, 32 MiB on 64 KiB arm64 Linux), never smaller than `first_segment_frames`
/// (`no-picked-constants`, `CLAUDE.md §5`). Bounds every growth allocation and fault pause to a
/// few milliseconds instead of multi-gigabyte doubling cliffs.
fn max_segment_shift(first_shift: u32) -> u32 {
    let os_page = super::memory::os_page_size().unwrap_or(PAGE_SIZE);
    let span_bytes = os_page.saturating_mul(PAGE_WORDS);
    let fit =
        u32::try_from(span_bytes.checked_div(FRAME_BYTES).unwrap_or(0).max(1)).unwrap_or(u32::MAX);
    fit.checked_ilog2().unwrap_or(0).max(first_shift)
}

/// Lazily initialized contiguous frame segment slot.
type SegmentSlot = OnceLock<Box<[OptimisticFrame]>>;
/// Lazily initialized directory level of uniform tail [`SegmentSlot`]s.
type TailDirSlot = OnceLock<Box<[SegmentSlot]>>;

/// Contiguous slab segments of [`OptimisticFrame`]s that double from `first_segment_frames`
/// (derived from `MachineProfile::slab_align_bytes`) up to a hardware-bounded chunk size
/// (`max_segment_frames`), then grow in uniform bounded chunks through a lazy two-level
/// [`OnceLock`] directory so lookups remain lock-free O(1), frames never move, and RSS/fault
/// pauses never jump by gigabytes.
pub(crate) struct FrameSegments {
    first_segment_frames: u32,
    first_shift: u32,
    max_segment_frames: u32,
    max_shift: u32,
    prefix_frames: u32,
    capacity: u32,
    prefix_segs: Box<[SegmentSlot]>,
    tail_dirs: [TailDirSlot; TAIL_DIR_LEVELS],
}

impl FrameSegments {
    pub(crate) fn new(slab_align_bytes: usize, capacity: u32) -> Self {
        let empty_dirs = || std::array::from_fn(|_| OnceLock::new());
        if capacity == 0 {
            return Self {
                first_segment_frames: 1,
                first_shift: 0,
                max_segment_frames: 1,
                max_shift: 0,
                prefix_frames: 0,
                capacity: 0,
                prefix_segs: Box::new([]),
                tail_dirs: empty_dirs(),
            };
        }
        let per_slab = slab_align_bytes
            .checked_div(FRAME_BYTES)
            .unwrap_or(0)
            .max(1);
        let fit = u32::try_from(per_slab).unwrap_or(u32::MAX).min(capacity);
        let first_shift = fit.checked_ilog2().unwrap_or(0);
        let first_segment_frames = 1u32.checked_shl(first_shift).unwrap_or(1);
        let max_shift = max_segment_shift(first_shift);
        let max_segment_frames = 1u32.checked_shl(max_shift).unwrap_or(first_segment_frames);
        let prefix_frames = max_segment_frames.saturating_sub(first_segment_frames);
        let prefix_cap = capacity.min(prefix_frames);
        let prefix_count = segment_count(first_segment_frames, prefix_cap);
        Self {
            first_segment_frames,
            first_shift,
            max_segment_frames,
            max_shift,
            prefix_frames,
            capacity,
            prefix_segs: (0..prefix_count).map(|_| OnceLock::new()).collect(),
            tail_dirs: empty_dirs(),
        }
    }

    pub(crate) fn capacity(&self) -> u32 {
        self.capacity
    }

    /// O(1) lock-free location of frame `id`: doubling prefix while `id < prefix_frames`, else
    /// uniform `max_segment_frames` chunks indexed via doubling `tail_dirs`.
    #[inline]
    fn locate(&self, id: FrameId) -> Option<SegmentPos> {
        if id.0 >= self.capacity {
            return None;
        }
        if id.0 < self.prefix_frames {
            let shifted = u64::from(id.0).checked_add(u64::from(self.first_segment_frames))?;
            let top = shifted.checked_ilog2()?;
            let seg = top.checked_sub(self.first_shift)?;
            let offset = shifted.checked_sub(1u64.checked_shl(top)?)?;
            Some(SegmentPos::Prefix {
                seg: usize::try_from(seg).ok()?,
                offset: usize::try_from(offset).ok()?,
            })
        } else {
            let tail = u64::from(id.0.checked_sub(self.prefix_frames)?);
            let chunk = tail.checked_shr(self.max_shift)?;
            let mask = u64::from(self.max_segment_frames.saturating_sub(1));
            let offset = tail & mask;
            let c1 = chunk.checked_add(1)?;
            let dir = c1.checked_ilog2()?;
            let dir_off = c1.checked_sub(1u64.checked_shl(dir)?)?;
            Some(SegmentPos::Tail {
                dir: usize::try_from(dir).ok()?,
                dir_off: usize::try_from(dir_off).ok()?,
                offset: usize::try_from(offset).ok()?,
            })
        }
    }

    /// Lock-free lookup of a frame whose segment has already been made.
    #[inline]
    pub(crate) fn get(&self, id: FrameId) -> Option<&OptimisticFrame> {
        match self.locate(id)? {
            SegmentPos::Prefix { seg, offset } => self.prefix_segs.get(seg)?.get()?.get(offset),
            SegmentPos::Tail {
                dir,
                dir_off,
                offset,
            } => self
                .tail_dirs
                .get(dir)?
                .get()?
                .get(dir_off)?
                .get()?
                .get(offset),
        }
    }

    /// Frame count of the segment containing `id`, clamped at `capacity`.
    pub(crate) fn segment_len_for(&self, id: FrameId) -> Option<usize> {
        match self.locate(id)? {
            SegmentPos::Prefix { seg, .. } => {
                let seg_u32 = u32::try_from(seg).ok()?;
                let first = u64::from(self.first_segment_frames);
                let start = first.checked_mul(1u64.checked_shl(seg_u32)?.checked_sub(1)?)?;
                let full = first.checked_shl(seg_u32)?;
                let rest = u64::from(self.capacity).checked_sub(start)?;
                usize::try_from(full.min(rest)).ok()
            }
            SegmentPos::Tail { dir, dir_off, .. } => {
                let dir_u32 = u32::try_from(dir).ok()?;
                let chunk = 1u64
                    .checked_shl(dir_u32)?
                    .checked_sub(1)?
                    .checked_add(u64::try_from(dir_off).ok()?)?;
                let start = u64::from(self.prefix_frames)
                    .checked_add(chunk.checked_shl(self.max_shift)?)?;
                let rest = u64::from(self.capacity).checked_sub(start)?;
                usize::try_from(u64::from(self.max_segment_frames).min(rest)).ok()
            }
        }
    }

    /// Allocates and pre-faults the backing frame slice for the segment containing `id` without
    /// installing it into the directory (safe to run outside any lock).
    pub(crate) fn allocate_segment(&self, id: FrameId) -> crate::Result<Box<[OptimisticFrame]>> {
        let len = self.segment_len_for(id).ok_or_else(|| lost(id))?;
        let mut frames = Vec::new();
        frames
            .try_reserve_exact(len)
            .map_err(|_| LimboError::OutOfMemory)?;
        // Every word stored as the segment is made: its pages faulted in now, not on a read.
        frames.extend((0..len).map(|_| OptimisticFrame::empty()));
        Ok(frames.into_boxed_slice())
    }

    /// Publishes a pre-allocated segment into the slot for `id`.
    pub(crate) fn install_segment(
        &self,
        id: FrameId,
        frames: Box<[OptimisticFrame]>,
    ) -> crate::Result<()> {
        let pos = self.locate(id).ok_or_else(|| lost(id))?;
        let slot = match pos {
            SegmentPos::Prefix { seg, .. } => self.prefix_segs.get(seg).ok_or_else(|| lost(id))?,
            SegmentPos::Tail { dir, dir_off, .. } => {
                let dir_cell = self.tail_dirs.get(dir).ok_or_else(|| lost(id))?;
                if dir_cell.get().is_none() {
                    let dir_u32 = u32::try_from(dir).map_err(|_| lost(id))?;
                    let dir_len = 1usize.checked_shl(dir_u32).ok_or_else(|| lost(id))?;
                    let mut cells = Vec::new();
                    cells
                        .try_reserve_exact(dir_len)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    cells.resize_with(dir_len, OnceLock::new);
                    let _ = dir_cell.set(cells.into_boxed_slice());
                }
                dir_cell
                    .get()
                    .and_then(|d| d.get(dir_off))
                    .ok_or_else(|| lost(id))?
            }
        };
        if slot.get().is_none() && slot.set(frames).is_err() {
            return Err(lost(id));
        }
        Ok(())
    }

    /// Ensures the segment holding `id` is allocated and pre-faulted.
    pub(crate) fn ensure_segment(&self, id: FrameId) -> crate::Result<()> {
        if self.get(id).is_some() {
            return Ok(());
        }
        let frames = self.allocate_segment(id)?;
        self.install_segment(id, frames)
    }

    pub(crate) fn stats(&self) -> (usize, usize) {
        let mut count = 0usize;
        let mut frames = 0usize;
        for seg in self.prefix_segs.iter().filter_map(OnceLock::get) {
            count = count.saturating_add(1);
            frames = frames.saturating_add(seg.len());
        }
        for dir in self.tail_dirs.iter().filter_map(OnceLock::get) {
            for seg in dir.iter().filter_map(OnceLock::get) {
                count = count.saturating_add(1);
                frames = frames.saturating_add(seg.len());
            }
        }
        (count, frames)
    }

    pub(crate) fn clear(&mut self) {
        for cell in self.prefix_segs.iter_mut() {
            drop(cell.take());
        }
        for dir in self.tail_dirs.iter_mut() {
            drop(dir.take());
        }
    }
}

/// Cache-line-isolated recycled-frame shard for [`FrameSlab`] (`no-shared-writes`).
#[repr(align(128))]
struct FreeShard {
    list: Mutex<Vec<FrameId>>,
    count: AtomicUsize,
}

impl FreeShard {
    fn new() -> Self {
        Self {
            list: Mutex::new(Vec::new()),
            count: AtomicUsize::new(0),
        }
    }
}

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

/// Hardware-derived power-of-two shard count for [`FrameSlab`] free lists (`no-picked-constants`).
fn frame_slab_shard_count(capacity: u32) -> usize {
    let hw = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .next_power_of_two();
    let cap = usize::try_from(capacity).unwrap_or(1).max(1);
    let clamped = hw.min(cap).max(1);
    let shift = usize::BITS
        .saturating_sub(1)
        .saturating_sub(clamped.leading_zeros());
    1usize.checked_shl(shift).unwrap_or(1)
}

#[inline]
fn slab_thread_stripe(mask: usize) -> usize {
    static NEXT_SLAB_STRIPE: AtomicUsize = AtomicUsize::new(0);
    std::thread_local! {
        static LOCAL_SLAB_STRIPE: std::cell::Cell<Option<usize>> =
            const { std::cell::Cell::new(None) };
    }
    let id = LOCAL_SLAB_STRIPE.with(|cell| {
        if let Some(v) = cell.get() {
            v
        } else {
            let v = NEXT_SLAB_STRIPE.fetch_add(1, Ordering::Relaxed);
            cell.set(Some(v));
            v
        }
    });
    id & mask
}

/// Slab-backed allocator of [`OptimisticFrame`]s with lock-free lookup, lock-free segment-batched
/// growth (`grown < prepared`), and cache-line-sharded user-space recycling (`pool.rs` uses this
/// in place of per-page `Box<[u8]>` heap allocations).
pub(crate) struct FrameSlab {
    segments: FrameSegments,
    grow_lock: Mutex<()>,
    grown: AtomicU32,
    prepared: AtomicU32,
    prefetching: AtomicBool,
    free_total: PaddedAtomicUsize,
    free_shards: Box<[FreeShard]>,
    free_mask: usize,
    free_shift: u32,
}

impl FrameSlab {
    pub(crate) fn new(slab_align_bytes: usize, capacity: u32) -> Self {
        let shard_count = frame_slab_shard_count(capacity);
        let free_shards: Box<[FreeShard]> = (0..shard_count).map(|_| FreeShard::new()).collect();
        Self {
            segments: FrameSegments::new(slab_align_bytes, capacity),
            grow_lock: Mutex::new(()),
            grown: AtomicU32::new(0),
            prepared: AtomicU32::new(0),
            prefetching: AtomicBool::new(false),
            free_total: PaddedAtomicUsize(AtomicUsize::new(0)),
            free_shards,
            free_mask: shard_count.saturating_sub(1),
            free_shift: shard_count.trailing_zeros(),
        }
    }

    #[inline]
    pub(crate) fn get(&self, id: FrameId) -> Option<&OptimisticFrame> {
        self.segments.get(id)
    }

    #[inline]
    fn try_pop_free(&self) -> Option<FrameId> {
        if self.free_total.0.load(Ordering::Acquire) == 0 {
            return None;
        }
        let len = self.free_shards.len();
        let start = slab_thread_stripe(self.free_mask);
        // Probe caller's home shard first, then steal from any non-empty peer shard.
        for step in 0..len {
            let idx = start.wrapping_add(step) & self.free_mask;
            let Some(shard) = self.free_shards.get(idx) else {
                continue;
            };
            if shard.count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let mut list = shard.list.lock();
            if let Some(id) = list.pop() {
                shard.count.store(list.len(), Ordering::Release);
                drop(list);
                self.free_total.0.fetch_sub(1, Ordering::AcqRel);
                return Some(id);
            }
        }
        None
    }

    /// Pre-reserves each deterministic `id.0 & free_mask` shard before publishing `prepared`
    /// so `release(id)` never allocates or fails. Caller must hold `self.grow_lock`.
    fn reserve_free_shards_locked(&self, new_prep: u32) -> crate::Result<()> {
        let new_prep_usize = usize::try_from(new_prep).map_err(|_| LimboError::OutOfMemory)?;
        for (s_idx, shard) in self.free_shards.iter().enumerate() {
            let target_cap = if new_prep_usize <= s_idx {
                0
            } else {
                new_prep_usize
                    .saturating_sub(1)
                    .saturating_sub(s_idx)
                    .checked_shr(self.free_shift)
                    .unwrap_or(0)
                    .saturating_add(1)
            };
            if target_cap > 0 {
                let mut list = shard.list.lock();
                if list.capacity() < target_cap {
                    let extra = target_cap.saturating_sub(list.len());
                    list.try_reserve(extra)
                        .map_err(|_| LimboError::OutOfMemory)?;
                }
            }
        }
        Ok(())
    }

    /// Allocates and pre-faults the next uniform tail segment strictly outside `self.grow_lock`
    /// while peer threads consume the remaining half of the active segment lock-free.
    #[cold]
    #[inline(never)]
    fn prefetch_next_segment(&self, prep: u32) {
        struct PrefetchGuard<'a>(&'a AtomicBool);
        impl Drop for PrefetchGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = PrefetchGuard(&self.prefetching);
        let next_id = FrameId(prep);
        let Ok(boxed) = self.segments.allocate_segment(next_id) else {
            return;
        };
        let Ok(seg_len_u32) = u32::try_from(boxed.len()) else {
            return;
        };
        let Some(new_prep) = prep.checked_add(seg_len_u32) else {
            return;
        };
        let _grow = self.grow_lock.lock();
        if self.prepared.load(Ordering::Acquire) != prep {
            return;
        }
        if self.reserve_free_shards_locked(new_prep).is_err() {
            return;
        }
        if self.segments.install_segment(next_id, boxed).is_ok() {
            self.prepared.store(new_prep, Ordering::Release);
        }
    }

    /// Checks out a free or newly grown [`OptimisticFrame`] from the slab without touching any
    /// pool `Source`. Lock-free in steady-state growth once the current segment is prepared.
    pub(crate) fn acquire(&self) -> crate::Result<Option<FrameId>> {
        loop {
            if let Some(id) = self.try_pop_free() {
                return Ok(Some(id));
            }
            let cur = self.grown.load(Ordering::Acquire);
            if cur >= self.segments.capacity() {
                return Ok(None);
            }
            let prep = self.prepared.load(Ordering::Acquire);
            if cur < prep {
                if self
                    .grown
                    .compare_exchange_weak(
                        cur,
                        cur.saturating_add(1),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
                {
                    let half = self.segments.max_segment_frames.checked_shr(1).unwrap_or(0);
                    if half > 0
                        && prep >= self.segments.prefix_frames
                        && prep < self.segments.capacity()
                        && cur == prep.saturating_sub(half)
                        && self
                            .prefetching
                            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                    {
                        self.prefetch_next_segment(prep);
                    }
                    return Ok(Some(FrameId(cur)));
                }
                continue;
            }
            let _grow = self.grow_lock.lock();
            let prep_now = self.prepared.load(Ordering::Acquire);
            if prep_now >= self.segments.capacity() {
                if self.grown.load(Ordering::Acquire) >= self.segments.capacity() {
                    return Ok(None);
                }
                continue;
            }
            if self.grown.load(Ordering::Acquire) < prep_now {
                continue;
            }
            let next_id = FrameId(prep_now);
            let seg_len = self
                .segments
                .segment_len_for(next_id)
                .ok_or_else(|| lost(next_id))?;
            let seg_len_u32 = u32::try_from(seg_len).map_err(|_| lost(next_id))?;
            let new_prep = prep_now
                .checked_add(seg_len_u32)
                .ok_or_else(|| lost(next_id))?;
            self.reserve_free_shards_locked(new_prep)?;
            self.segments.ensure_segment(next_id)?;
            self.prepared.store(new_prep, Ordering::Release);
        }
    }

    /// Returns an empty (`tag == EMPTY_TAG`) frame to its deterministic user-space free shard.
    pub(crate) fn release(&self, id: FrameId) {
        let shard_idx = usize::try_from(id.0).unwrap_or(0) & self.free_mask;
        if let Some(shard) = self.free_shards.get(shard_idx) {
            // Counted under the list's lock and before its count is published, so no `try_pop_free`
            // can take the frame (and decrement) before it is counted: `free_total` never reads 0
            // while a shard holds a free frame.
            let mut list = shard.list.lock();
            list.push(id);
            self.free_total.0.fetch_add(1, Ordering::AcqRel);
            shard.count.store(list.len(), Ordering::Release);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.segments.clear();
        for shard in self.free_shards.iter() {
            let mut list = shard.list.lock();
            list.clear();
            shard.count.store(0, Ordering::Release);
        }
        self.free_total.0.store(0, Ordering::Release);
        self.grown.store(0, Ordering::Release);
        self.prepared.store(0, Ordering::Release);
        self.prefetching.store(false, Ordering::Release);
    }
}

/// Associative ways per cache-line bucket in [`HitDir`]: 8 `u64` page keys fill exactly one
/// 64-byte cache line, and the full `HitBucket` fills one 128-byte Apple Silicon / x86_64 line pair.
const HIT_WAYS: usize = 8;

/// Doubling levels in [`HitDir`], covering up to `2^27 * 8 = 2^30` slots lazily with zero upfront
/// allocation while a pool is idle.
const HIT_LEVELS: usize = 28;

#[repr(C, align(128))]
struct HitBucket {
    pages: [AtomicU64; HIT_WAYS],
    frames: [AtomicU32; HIT_WAYS],
}

impl HitBucket {
    fn empty() -> Self {
        Self {
            pages: std::array::from_fn(|_| AtomicU64::new(EMPTY_TAG)),
            frames: std::array::from_fn(|_| AtomicU32::new(0)),
        }
    }
}

/// SplitMix64 mixing hash (Steele, Lea, Flood, OOPSLA 2014) mapping arbitrary `PageId` values
/// uniformly across power-of-two [`HitDir`] buckets.
#[inline]
fn hash_page(page: u64) -> usize {
    let mut z = page.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z ^= z.wrapping_shr(30);
    z = z.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z ^= z.wrapping_shr(27);
    usize::try_from(z & u64::from(u32::MAX)).unwrap_or(0)
}

/// Lock-free cache-line-aligned resident page directory for [`SlabPool::fix`] hot hits.
///
/// Writers are already serialized under `SlabPool::residency`; readers never lock and validate
/// every hit against `OptimisticFrame::tag` under a `CLAIMED`-checked atomic pin, so stale or
/// colliding entries simply fall back to `residency` with zero safety or linearizability risk.
struct HitDir {
    levels: [OnceLock<Box<[HitBucket]>>; HIT_LEVELS],
    /// `0` when empty; `lvl >= 1` indexes `levels[lvl - 1]` with `1 << (lvl - 1)` buckets.
    active_level: AtomicU8,
}

impl HitDir {
    fn new() -> Self {
        Self {
            levels: std::array::from_fn(|_| OnceLock::new()),
            active_level: AtomicU8::new(0),
        }
    }

    #[inline]
    fn lookup(&self, page: PageId) -> Option<FrameId> {
        let lvl = usize::from(self.active_level.load(Ordering::Acquire));
        let idx = lvl.checked_sub(1)?;
        let table = self.levels.get(idx)?.get()?;
        let mask = table.len().checked_sub(1)?;
        let bucket = table.get(hash_page(page.get()) & mask)?;
        let target = page.get();
        for (p_slot, f_slot) in bucket.pages.iter().zip(bucket.frames.iter()) {
            if p_slot.load(Ordering::Acquire) == target {
                let raw = f_slot.load(Ordering::Acquire);
                if let Some(fid) = raw.checked_sub(1) {
                    return Some(FrameId(fid));
                }
            }
        }
        None
    }

    fn write_entry(table: &[HitBucket], page: PageId, frame: FrameId) {
        let Some(mask) = table.len().checked_sub(1) else {
            return;
        };
        let hash = hash_page(page.get());
        let Some(bucket) = table.get(hash & mask) else {
            return;
        };
        let target = page.get();
        let encoded = frame.0.saturating_add(1);
        let mut empty_way: Option<usize> = None;
        for way in 0..HIT_WAYS {
            let Some(p_slot) = bucket.pages.get(way) else {
                continue;
            };
            let cur = p_slot.load(Ordering::Relaxed);
            if cur == target {
                if let Some(f_slot) = bucket.frames.get(way) {
                    f_slot.store(encoded, Ordering::Release);
                }
                return;
            }
            if cur == EMPTY_TAG && empty_way.is_none() {
                empty_way = Some(way);
            }
        }
        let way = empty_way.unwrap_or_else(|| hash.wrapping_shr(16) & HIT_WAYS.saturating_sub(1));
        if let (Some(p_slot), Some(f_slot)) = (bucket.pages.get(way), bucket.frames.get(way)) {
            f_slot.store(encoded, Ordering::Release);
            p_slot.store(target, Ordering::Release);
        }
    }

    /// Ensures the active level stays at `<= 25%` load factor (mean `<= 2` items per 8-way bucket)
    /// so steady-state hot hits stay 100% lock-free.
    fn ensure_capacity(&self, target_residents: usize, pages: &HashMap<PageId, PageState>) {
        // 4x resident slots divided across `HIT_WAYS`-slot buckets -> <= 25% load factor.
        let need_buckets = target_residents
            .saturating_mul(4)
            .div_ceil(HIT_WAYS)
            .max(1)
            .next_power_of_two();
        let max_idx = HIT_LEVELS.saturating_sub(1);
        let need_idx = usize::try_from(need_buckets.trailing_zeros())
            .unwrap_or(max_idx)
            .min(max_idx);
        let cur_lvl = usize::from(self.active_level.load(Ordering::Acquire));
        if need_idx.saturating_add(1) <= cur_lvl {
            return;
        }
        let Some(cell) = self.levels.get(need_idx) else {
            return;
        };
        if cell.get().is_none() {
            let len = 1usize.checked_shl(u32::try_from(need_idx).unwrap_or(0));
            let Some(bucket_count) = len else {
                return;
            };
            let mut buckets = Vec::new();
            if buckets.try_reserve_exact(bucket_count).is_err() {
                return;
            }
            buckets.resize_with(bucket_count, HitBucket::empty);
            for (&p, &state) in pages {
                if let PageState::Resident(fid) = state {
                    Self::write_entry(&buckets, p, fid);
                }
            }
            let _ = cell.set(buckets.into_boxed_slice());
        }
        if let Ok(next_lvl) = u8::try_from(need_idx.saturating_add(1)) {
            self.active_level.store(next_lvl, Ordering::Release);
        }
    }

    fn insert(&self, page: PageId, frame: FrameId) {
        let lvl = usize::from(self.active_level.load(Ordering::Acquire));
        let Some(idx) = lvl.checked_sub(1) else {
            return;
        };
        if let Some(table) = self.levels.get(idx).and_then(OnceLock::get) {
            Self::write_entry(table, page, frame);
        }
    }

    fn remove(&self, page: PageId) {
        let lvl = usize::from(self.active_level.load(Ordering::Acquire));
        let Some(idx) = lvl.checked_sub(1) else {
            return;
        };
        let Some(table) = self.levels.get(idx).and_then(OnceLock::get) else {
            return;
        };
        let Some(mask) = table.len().checked_sub(1) else {
            return;
        };
        let Some(bucket) = table.get(hash_page(page.get()) & mask) else {
            return;
        };
        let target = page.get();
        for (p_slot, f_slot) in bucket.pages.iter().zip(bucket.frames.iter()) {
            if p_slot.load(Ordering::Relaxed) == target {
                p_slot.store(EMPTY_TAG, Ordering::Release);
                f_slot.store(0, Ordering::Release);
                return;
            }
        }
    }
}

/// [`FrameMetaView`] adapter connecting [`SlabPool`]'s [`FrameSegments`] to [`EvictionRing`].
struct SlabFrameView<'a> {
    segments: &'a FrameSegments,
    frame_count: usize,
    admit_with_pin: bool,
}

impl SlabFrameView<'_> {
    fn frame(&self, frame: u32) -> crate::Result<&OptimisticFrame> {
        let id = FrameId(frame);
        self.segments.get(id).ok_or_else(|| lost(id))
    }
}

impl FrameMetaView for SlabFrameView<'_> {
    fn frame_count(&self) -> usize {
        self.frame_count
    }

    fn reset_on_admit(&mut self, frame: u32) -> crate::Result<()> {
        let f = self.frame(frame)?;
        f.reset_eviction();
        f.set_dirty(false);
        if self.admit_with_pin {
            f.admit_pinned();
        } else {
            f.release_claim();
        }
        Ok(())
    }

    fn carry_to_sieve(&mut self, frame: u32) -> crate::Result<()> {
        self.frame(frame)?.carry_to_sieve();
        Ok(())
    }

    fn carry_to_s3fifo(&mut self, frame: u32) -> crate::Result<()> {
        self.frame(frame)?.carry_to_s3fifo();
        Ok(())
    }

    fn is_pinned(&mut self, frame: u32) -> crate::Result<bool> {
        Ok(self.frame(frame)?.is_pinned())
    }

    fn visited(&self, frame: u32) -> crate::Result<bool> {
        Ok(self.frame(frame)?.is_referenced())
    }

    fn clear_visited(&mut self, frame: u32) -> crate::Result<()> {
        self.frame(frame)?.clear_referenced();
        Ok(())
    }

    fn freq(&self, frame: u32) -> crate::Result<u8> {
        Ok(self.frame(frame)?.freq())
    }

    fn set_freq(&mut self, frame: u32, freq: u8) -> crate::Result<()> {
        self.frame(frame)?.set_freq(freq);
        Ok(())
    }

    fn try_claim(&mut self, frame: u32) -> crate::Result<bool> {
        Ok(self.frame(frame)?.try_claim())
    }

    fn release_claim(&mut self, frame: u32) -> crate::Result<()> {
        self.frame(frame)?.release_claim();
        Ok(())
    }

    fn is_dirty(&self, frame: u32) -> crate::Result<bool> {
        Ok(self.frame(frame)?.is_dirty())
    }
}

fn encode_policy(policy: EvictionPolicy) -> u8 {
    match policy {
        EvictionPolicy::Sieve => 0,
        EvictionPolicy::S3Fifo => 1,
    }
}

fn decode_policy(raw: u8) -> EvictionPolicy {
    match raw {
        1 => EvictionPolicy::S3Fifo,
        _ => EvictionPolicy::Sieve,
    }
}

/// Lifecycle state of a page tracked by [`SlabPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageState {
    /// Loaded and readable; present in the [`EvictionRing`].
    Resident(FrameId),
    /// Reserved by an in-flight loader running `fill` outside `SlabPool::residency`.
    Loading(FrameId),
}

/// Frames for pages, at most a byte budget's worth, read without a lock (module docs).
pub struct SlabPool {
    segments: FrameSegments,
    hit_dir: HitDir,
    residency: parking_lot::Mutex<Residency>,
    load_ready: parking_lot::Condvar,
    policy_bits: AtomicU8,
    eviction_locks: AtomicU64,
}

struct Residency {
    pages: HashMap<PageId, PageState>,
    resident_count: usize,
    ring: EvictionRing,
    /// Frames made and holding no page (each kept in `CLAIMED` pin state until admitted).
    free: Vec<FrameId>,
    /// Frames made: `0..grown`.
    grown: u32,
}

/// RAII guard restoring a frame's dirty flag if writeback returns `Err`, unwinds via panic, or
/// observes a concurrent mutation epoch change before completion.
struct DirtyWritebackGuard<'a> {
    frame: &'a OptimisticFrame,
    restore: bool,
}

impl Drop for DirtyWritebackGuard<'_> {
    fn drop(&mut self) {
        if self.restore {
            self.frame.set_dirty(true);
        }
    }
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
        self.pool.eviction_locks.fetch_add(1, Ordering::Relaxed);
        let residency = &mut *guard;
        // Drop the write latch so `seq` becomes even before clearing `CLAIMED` or waking waiters.
        let latch = self.latch.take();
        if let Err(err) = residency.ring.grow_to(residency.grown) {
            if let Some(l) = latch {
                l.retag_page(None);
                drop(l);
            }
            if residency.pages.get(&self.page) == Some(&PageState::Loading(self.id)) {
                residency.pages.remove(&self.page);
            }
            residency.free.push(self.id);
            self.active = false;
            self.pool.load_ready.notify_all();
            return Err(err);
        }
        drop(latch);
        let mut view = SlabFrameView {
            segments: &self.pool.segments,
            frame_count: residency.ring.frame_count(),
            admit_with_pin: true,
        };
        if let Err(err) = residency
            .ring
            .admit_with(&mut view, self.id.0, self.page.get())
        {
            if let Some(l) = self.frame.try_write_lock() {
                l.retag_page(None);
            }
            self.frame.pins.store(CLAIMED, Ordering::Release);
            if residency.pages.get(&self.page) == Some(&PageState::Loading(self.id)) {
                residency.pages.remove(&self.page);
            }
            residency.free.push(self.id);
            self.active = false;
            self.pool.load_ready.notify_all();
            return Err(err);
        }
        residency
            .pages
            .insert(self.page, PageState::Resident(self.id));
        residency.resident_count = residency.resident_count.saturating_add(1);
        self.pool
            .hit_dir
            .ensure_capacity(residency.resident_count, &residency.pages);
        self.pool.hit_dir.insert(self.page, self.id);
        self.active = false;
        self.pool.load_ready.notify_all();
        Ok(Pinned {
            frame: self.frame,
            id: self.id,
            page: self.page,
        })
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
    /// segments sized from `profile`'s slab unit, using zero-lock [`EvictionPolicy::Sieve`] by
    /// default; [`LimboError::MemoryBudget`] if that holds no frame. Frame indices are `u32`s, so
    /// a budget past `u32::MAX` frames holds that many.
    pub fn new(profile: &MachineProfile, budget_bytes: u64) -> crate::Result<Self> {
        Self::new_with_policy(profile, budget_bytes, EvictionPolicy::Sieve)
    }

    /// Like [`Self::new`], selecting an initial [`EvictionPolicy`] (`Sieve` or `S3Fifo`).
    pub fn new_with_policy(
        profile: &MachineProfile,
        budget_bytes: u64,
        policy: EvictionPolicy,
    ) -> crate::Result<Self> {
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
            hit_dir: HitDir::new(),
            residency: parking_lot::Mutex::new(Residency {
                pages: HashMap::new(),
                resident_count: 0,
                ring: EvictionRing::new_growable(policy),
                free: Vec::new(),
                grown: 0,
            }),
            load_ready: parking_lot::Condvar::new(),
            policy_bits: AtomicU8::new(encode_policy(policy)),
            eviction_locks: AtomicU64::new(0),
        })
    }

    /// Current eviction policy (`Sieve` or `S3Fifo`).
    #[must_use]
    pub fn eviction_policy(&self) -> EvictionPolicy {
        decode_policy(self.policy_bits.load(Ordering::Acquire))
    }

    /// Switches eviction policy in place (`Sieve <-> S3Fifo`), preserving all resident frames.
    pub fn set_eviction_policy(&self, policy: EvictionPolicy) -> crate::Result<()> {
        let mut residency = self.residency.lock();
        let mut view = SlabFrameView {
            segments: &self.segments,
            frame_count: residency.ring.frame_count(),
            admit_with_pin: false,
        };
        residency.ring.switch_policy_with(&mut view, policy)?;
        self.policy_bits
            .store(encode_policy(policy), Ordering::Release);
        Ok(())
    }

    /// Eviction scan statistics accumulated by the underlying [`EvictionRing`].
    #[must_use]
    pub fn eviction_stats(&self) -> EvictStats {
        self.residency.lock().ring.stats()
    }

    /// Total cold-path residency/eviction mutex acquisitions (hot hits acquire zero locks).
    #[must_use]
    pub fn eviction_lock_acquisitions(&self) -> u64 {
        self.eviction_locks.load(Ordering::Acquire)
    }

    /// Page `page`, pinned in a frame: hot hits resolve through [`HitDir`] with zero mutex
    /// acquisitions and zero allocations. Misses load through `fill` outside the residency lock,
    /// and refuse dirty-only pools with [`LimboError::Busy`] (use [`Self::fix_with_writeback`]
    /// when dirty frames are present). [`LimboError::MemoryBudget`] if every frame is pinned.
    pub fn fix<F>(&self, page: PageId, fill: F) -> crate::Result<Pinned<'_>>
    where
        F: FnOnce(&WriteLatch<'_>) -> crate::Result<()>,
    {
        self.fix_with_writeback(page, fill, |_, _| Err(LimboError::Busy))
    }

    /// Like [`Self::fix`], invoking `writeback` outside the residency lock whenever eviction
    /// returns [`EvictDecision::KickDirtyWriteback`] for a dirty victim frame.
    pub fn fix_with_writeback<F, W>(
        &self,
        page: PageId,
        fill: F,
        mut writeback: W,
    ) -> crate::Result<Pinned<'_>>
    where
        F: FnOnce(&WriteLatch<'_>) -> crate::Result<()>,
        W: FnMut(PageId, &OptimisticFrame) -> crate::Result<()>,
    {
        // Fast path: 100% lock-free hot cache hit with zero eviction mutexes and zero allocs.
        if let Some(id) = self.hit_dir.lookup(page) {
            if let Some(frame) = self.segments.get(id) {
                if let Some(pinned) = Pinned::try_pin_resident(frame, id, page) {
                    return Ok(pinned);
                }
            }
        }

        let mut dirty_kicks = 0u32;
        // Bound writeback retries to one two-pass ring cycle (2 * capacity, matching EvictionRing).
        let max_kicks = self.segments.capacity().saturating_mul(2).max(2);
        let flight = loop {
            let mut guard = self.residency.lock();
            self.eviction_locks.fetch_add(1, Ordering::Relaxed);
            match guard.pages.get(&page).copied() {
                Some(PageState::Resident(id)) => {
                    let frame = self.segments.get(id).ok_or_else(|| lost(id))?;
                    self.hit_dir.insert(page, id);
                    frame.touch();
                    return Pinned::take_locked(frame, id, page);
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
            let id = if let Some(id) = residency.free.pop() {
                id
            } else if let Some(id) = self.grow(residency)? {
                id
            } else {
                let mut view = SlabFrameView {
                    segments: &self.segments,
                    frame_count: residency.ring.frame_count(),
                    admit_with_pin: false,
                };
                match residency.ring.evict_with(&mut view) {
                    Ok(EvictDecision::Evict { frame_idx }) => {
                        self.finish_evicted_frame(residency, FrameId(frame_idx))?
                    }
                    Ok(EvictDecision::KickDirtyWriteback { frame_idx }) => {
                        if dirty_kicks >= max_kicks {
                            return Err(LimboError::Busy);
                        }
                        dirty_kicks = dirty_kicks.saturating_add(1);
                        let victim_frame = FrameId(frame_idx);
                        let Some(victim_page) =
                            residency.ring.last_page(frame_idx).and_then(PageId::new)
                        else {
                            return Err(lost(victim_frame));
                        };
                        let Some(frame) = self.segments.get(victim_frame) else {
                            return Err(lost(victim_frame));
                        };
                        let Some(dirty_pin) =
                            Pinned::try_pin_resident_no_touch(frame, victim_frame, victim_page)
                        else {
                            continue;
                        };
                        drop(guard);
                        // Clear `dirty` atomically BEFORE reading/writing page contents so any
                        // concurrent writer modifying bytes or marking dirty either happened-before
                        // `mut_before` or leaves `dirty == true` / advances `mutation_epoch`.
                        if !dirty_pin.frame().take_dirty() {
                            drop(dirty_pin);
                            continue;
                        }
                        let mut dirty_guard = DirtyWritebackGuard {
                            frame: dirty_pin.frame(),
                            restore: true,
                        };
                        let Some(mut_before) =
                            dirty_pin.frame().consistent_mutation_epoch(victim_page)
                        else {
                            drop(dirty_guard);
                            drop(dirty_pin);
                            continue;
                        };
                        if let Err(err) = writeback(victim_page, dirty_pin.frame()) {
                            drop(dirty_guard);
                            drop(dirty_pin);
                            return Err(err);
                        }
                        if !dirty_pin.frame().is_dirty()
                            && dirty_pin.frame().consistent_mutation_epoch(victim_page)
                                == Some(mut_before)
                        {
                            dirty_guard.restore = false;
                        }
                        drop(dirty_guard);
                        drop(dirty_pin);

                        let mut guard2 = self.residency.lock();
                        self.eviction_locks.fetch_add(1, Ordering::Relaxed);
                        if guard2.free.try_reserve(1).is_ok() {
                            if let Some(frame2) = self.segments.get(victim_frame) {
                                if guard2.pages.get(&victim_page)
                                    == Some(&PageState::Resident(victim_frame))
                                    && !frame2.is_dirty()
                                    && frame2.consistent_mutation_epoch(victim_page)
                                        == Some(mut_before)
                                    && frame2.try_claim()
                                {
                                    if frame2.is_dirty()
                                        || frame2.consistent_mutation_epoch(victim_page)
                                            != Some(mut_before)
                                    {
                                        frame2.release_claim();
                                    } else {
                                        let _ = guard2.ring.remove_kicked(frame_idx)?;
                                        let ready =
                                            self.finish_evicted_frame(&mut guard2, victim_frame)?;
                                        guard2.free.push(ready);
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    Err(LimboError::Busy) => {
                        return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                            what: "seqlock pool frame (every frame pinned)",
                            asked: bytes_of(1),
                            held: bytes_of(u64::from(residency.grown)),
                            limit: bytes_of(u64::from(self.segments.capacity())),
                        })));
                    }
                    Err(err) => return Err(err),
                }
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
            frame.reset_eviction();
            frame.set_dirty(false);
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
    /// it updates the frame's zero-lock `SIEVE`/`S3-FIFO` metadata without taking any mutex.
    pub fn read_cell_words(
        &self,
        at: FrameId,
        page: PageId,
        word_range: Range<usize>,
        out: &mut [u64],
    ) -> Result<u64, ReadRefused> {
        let frame = self.segments.get(at).ok_or(ReadRefused::NotResident)?;
        let generation = frame.try_read_cell_words(page, word_range, out)?;
        frame.touch();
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

    /// The next frame never made, its segment and eviction link grown first; `None` once the
    /// budget's frames are all made.
    fn grow(&self, residency: &mut Residency) -> crate::Result<Option<FrameId>> {
        if residency.grown >= self.segments.capacity() {
            return Ok(None);
        }
        let id = FrameId(residency.grown);
        let next_grown = residency.grown.checked_add(1).ok_or_else(|| lost(id))?;
        self.segments.ensure_segment(id)?;
        residency.ring.grow_to(next_grown)?;
        residency.grown = next_grown;
        Ok(Some(id))
    }

    /// Finalizes eviction of a `CLAIMED` victim frame: removes it from `pages` and `hit_dir`,
    /// decrements `resident_count`, and clears its tag under its write latch.
    fn finish_evicted_frame(
        &self,
        residency: &mut Residency,
        victim_frame: FrameId,
    ) -> crate::Result<FrameId> {
        let Some(victim_page) = residency
            .ring
            .last_page(victim_frame.0)
            .and_then(PageId::new)
        else {
            return Err(lost(victim_frame));
        };
        if residency.pages.remove(&victim_page).is_some() {
            residency.resident_count = residency.resident_count.saturating_sub(1);
        }
        self.hit_dir.remove(victim_page);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_segments_caps_chunk_growth_and_maps_prefix_and_tail_bijectively() {
        // Huge `u32::MAX` capacity must allocate zero frames while idle and cap every tail chunk.
        let huge = FrameSegments::new(16 << 10, u32::MAX);
        assert_eq!(huge.stats(), (0, 0));
        let cap_frames = huge.max_segment_frames as usize;
        assert!(cap_frames >= 1 && cap_frames.is_power_of_two());
        let tail_id = FrameId(
            huge.prefix_frames
                .saturating_add(huge.max_segment_frames * 5),
        );
        assert_eq!(huge.segment_len_for(tail_id), Some(cap_frames));

        // Grow through the entire doubling prefix plus 4 uniform tail chunks and a partial final
        // chunk via `FrameSlab::acquire`, proving every boundary aligns and every frame is distinct.
        let total = huge.prefix_frames + huge.max_segment_frames * 4 + 17;
        let slab = FrameSlab::new(16 << 10, total);
        let mut seen = Vec::with_capacity(total as usize);
        for expected in 0..total {
            let id = slab.acquire().unwrap().expect("frame within capacity");
            assert_eq!(id.index(), expected);
            let seg_len = slab.segments.segment_len_for(id).unwrap();
            assert!(seg_len <= cap_frames);
            let frame = slab.get(id).expect("acquired frame must resolve");
            let latch = frame.try_write_lock().expect("fresh frame unlatched");
            latch.retag_page(PageId::new(u64::from(expected) + 1));
            seen.push(id);
        }
        assert!(slab.acquire().unwrap().is_none());
        let (_seg_count, made_frames) = slab.segments.stats();
        assert_eq!(made_frames, total as usize);
        for (idx, id) in seen.iter().enumerate() {
            let pid = PageId::new(idx as u64 + 1).unwrap();
            let frame = slab.get(*id).unwrap();
            assert!(frame.begin_read(pid).is_ok());
        }
    }

    #[test]
    fn write_latch_word_ops_match_byte_oracle_across_all_alignments() {
        let frame = OptimisticFrame::empty();
        let mut oracle = [0u8; PAGE_SIZE];
        for (i, b) in oracle.iter_mut().enumerate() {
            *b = (i.wrapping_mul(37).wrapping_add(13) & 0xff) as u8;
        }
        {
            let latch = frame.try_write_lock().expect("unlatched");
            latch.write_byte_range(0, &oracle).unwrap();

            // `write_header_count_content` at word 0 bytes 2..6.
            latch.write_header_count_content(0x1234, 0x0fed).unwrap();
            oracle[2..4].copy_from_slice(&0x1234u16.to_le_bytes());
            oracle[4..6].copy_from_slice(&0x0fedu16.to_le_bytes());

            // `write_u64_le` + `read_u64_le_locked` across all 8 byte alignments (0..=7).
            for align in 0..8usize {
                let off = 64 + align * 16 + align;
                let val = 0x0123_4567_89ab_cdef_u64.rotate_left((align * 7) as u32);
                latch.write_u64_le(off, val).unwrap();
                oracle[off..off + 8].copy_from_slice(&val.to_le_bytes());
                assert_eq!(latch.read_u64_le_locked(off).unwrap(), val);
            }

            // `shift_u16_slots_right` across all 2-byte alignments (0, 2, 4, 6) and lengths 0..=40.
            for base_align in [0usize, 2, 4, 6] {
                for shift_slots in [0usize, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 40] {
                    let slot_pos = 512 + base_align;
                    let new_slot =
                        (0xa000u16).wrapping_add((base_align * 100 + shift_slots) as u16);
                    // Oracle shift right by 2 bytes then insert new_slot at slot_pos.
                    let byte_len = shift_slots * 2;
                    oracle.copy_within(slot_pos..slot_pos + byte_len, slot_pos + 2);
                    oracle[slot_pos..slot_pos + 2].copy_from_slice(&new_slot.to_le_bytes());
                    latch
                        .shift_u16_slots_right(slot_pos, shift_slots, new_slot)
                        .unwrap();

                    let mut actual = [0u8; PAGE_SIZE];
                    latch.read_full_locked(&mut actual);
                    assert_eq!(
                        actual, oracle,
                        "mismatch at base_align={base_align}, shift_slots={shift_slots}"
                    );
                }
            }

            // `write_byte_range` bit-packed head/body/tail across all 8 alignments and lengths 0..=33.
            let mut src = [0u8; 33];
            for (i, b) in src.iter_mut().enumerate() {
                *b = (i.wrapping_mul(53).wrapping_add(7) & 0xff) as u8;
            }
            for align in 0..8usize {
                for len in 0..=33usize {
                    let off = 1024 + align * 48 + align;
                    let slice = &src[..len];
                    latch.write_byte_range(off, slice).unwrap();
                    oracle[off..off + len].copy_from_slice(slice);
                    let mut actual = [0u8; PAGE_SIZE];
                    latch.read_full_locked(&mut actual);
                    assert_eq!(
                        actual, oracle,
                        "write_byte_range mismatch at align={align}, len={len}"
                    );
                }
            }
        }
    }
}
