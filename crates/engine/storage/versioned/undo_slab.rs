//! Inline 8-byte [`VersionHandle`], safe-Rust 8B-aligned `AtomicU64` [`UndoSlabBank`], and
//! LeanStore [`GraveyardIndex`] (Phase 1 Item 1.3, `docs/CONCURRENCY_DESIGN.md`).
//!
//! - [`VersionHandle`] packs `(worker: 12b, segment: 20b, offset: 32b)` into a `u64` with `0`
//!   reserved for [`VersionHandle::NONE`].
//! - [`UndoSlabBank`] stores historical undo deltas in per-worker cache-line-isolated append-only
//!   segmented slabs backed by doubling [`ArcSwapOption`] segment buckets (never moving or
//!   reallocating prior segments). Active segments store 8-byte-aligned records in
//!   `Box<[AtomicU64]>` so an owning worker appends at higher word boundaries while concurrent
//!   readers decode earlier offsets wait-free with zero locks, zero overlapping words, zero
//!   `Vec<u8>` clones, and zero `unsafe`. Overflow and Steam-compacted segments are published as
//!   immutable `Box<[u8]>` slices.
//! - [`GraveyardIndex`] stores logically deleted tombstones outside hot primary leaves. Snapshots
//!   with `snap_ts >= graveyard_max_ts` skip the graveyard in one `Acquire` load.

use super::memory::Source;
use super::page::PAGE_SIZE;
use crate::error::LimboError;
use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use crate::sync::{Arc, OnceLock, RwLock};
use crate::Result;
use arc_swap::{ArcSwapOption, Guard};
use crossbeam_utils::CachePadded;
use parking_lot::{Mutex, MutexGuard};
use rustc_hash::FxHashSet;
use std::collections::BTreeMap;
use std::fmt;
use std::mem::size_of;
use std::ops::{Bound, RangeBounds};

/// Bit 0 of [`UndoDeltaGuard::flags`]: this version marks a logical row deletion (tombstone).
pub const UNDO_FLAG_REMOVED: u8 = 1 << 0;

/// Bit 1 of [`UndoDeltaGuard::flags`]: payload encodes a delta rather than a full row image.
pub const UNDO_FLAG_DELTA: u8 = 1 << 1;

const UNDO_FLAGS_VALID_MASK: u8 = UNDO_FLAG_REMOVED | UNDO_FLAG_DELTA;

/// Width in bytes of one active-segment atomic word (`u64`).
const WORD_BYTES: usize = size_of::<u64>();
const WORD_MASK: usize = WORD_BYTES.saturating_sub(1);
const WORD_SHIFT: u32 = WORD_BYTES.trailing_zeros();

/// Fixed 8-byte segment header (`magic: [u8; 4]` + `worker_and_flags: u32`).
/// Ensures every valid record starts at `offset >= 8`, so even `(worker=0, segment=0)` never
/// collides with [`VersionHandle::NONE`].
pub const SEGMENT_HEADER_BYTES: usize = 8;

/// Fixed 32-byte undo record header:
/// `magic(4) + flags(1) + reserved(3) + payload_len(4) + header_tag(4) + commit_ts(8) + prev(8)`.
pub const RECORD_HEADER_BYTES: usize = 32;
const RECORD_HEADER_WORDS: usize = RECORD_HEADER_BYTES.wrapping_shr(WORD_SHIFT);

const SEGMENT_MAGIC: [u8; 4] = *b"AUS1";
const RECORD_MAGIC: u32 = 0x554E_444F; // "UNDO"
const SEG_FLAG_OVERFLOW: u16 = 1 << 0;
const SEG_FLAG_COMPACTED: u16 = 1 << 1;

/// Doubling bucket count covering segment IDs `0..VersionHandle::MAX_SEGMENTS` (`2^20`).
/// Index `segment_id + 1` spans `1..=2^20`, requiring `floor(log2(2^20)) + 1 = 21` buckets.
const SEGMENT_BUCKETS: usize = 21;

/// The segment id that names none: no active append segment is open, or a lane's live segments end.
const NO_SEGMENT: u32 = u32::MAX;

#[inline]
fn align_up_word(bytes: usize) -> Result<usize> {
    let rem = bytes & WORD_MASK;
    if rem == 0 {
        Ok(bytes)
    } else {
        bytes
            .checked_add(WORD_BYTES.saturating_sub(rem))
            .ok_or(LimboError::TooBig)
    }
}

#[inline]
fn words_for_aligned(aligned_bytes: usize) -> usize {
    aligned_bytes.wrapping_shr(WORD_SHIFT)
}

/// Shared cache-line-isolated counters coupling [`UndoSlabBank`] segment seals/drops with MVCC
/// writer epochs and background collection wakeups (`no-shared-writes`).
pub struct UndoSlabCounters {
    /// Monotonic writer-epoch counter starting at `1`; incremented (`SeqCst`) strictly on segment
    /// seal so writers read a read-mostly line without per-commit shared writes.
    writer_epoch: CachePadded<AtomicU64>,
    /// Incremented (`SeqCst`) on the cold orphan-abort path (`Txn::drop` with uncommitted changes)
    /// before releasing the writer's `WorkerSlot`.
    orphan_abort_gen: CachePadded<AtomicU64>,
    /// Total bytes held across currently sealed undo segments sharing these counters.
    sealed_bytes: CachePadded<AtomicU64>,
    /// Total bytes held across currently active (open) undo segments sharing these counters.
    active_bytes: CachePadded<AtomicU64>,
}

impl UndoSlabCounters {
    pub fn new() -> Self {
        Self {
            writer_epoch: CachePadded::new(AtomicU64::new(1)),
            orphan_abort_gen: CachePadded::new(AtomicU64::new(0)),
            sealed_bytes: CachePadded::new(AtomicU64::new(0)),
            active_bytes: CachePadded::new(AtomicU64::new(0)),
        }
    }

    #[inline]
    pub fn current_writer_epoch(&self) -> u64 {
        self.writer_epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub fn advance_writer_epoch(&self) -> u64 {
        self.writer_epoch.fetch_add(1, Ordering::SeqCst)
    }

    #[inline]
    pub fn orphan_abort_gen(&self) -> u64 {
        self.orphan_abort_gen.load(Ordering::Acquire)
    }

    #[inline]
    pub fn note_orphan_abort(&self) {
        self.orphan_abort_gen.fetch_add(1, Ordering::SeqCst);
    }

    #[inline]
    pub fn sealed_bytes(&self) -> u64 {
        self.sealed_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn active_bytes(&self) -> u64 {
        self.active_bytes.load(Ordering::Acquire)
    }

    #[inline]
    fn add_active(&self, bytes: u64) {
        if bytes > 0 {
            self.active_bytes.fetch_add(bytes, Ordering::Release);
        }
    }

    #[inline]
    fn sub_active(&self, bytes: u64) {
        if bytes > 0 {
            self.active_bytes.fetch_sub(bytes, Ordering::Release);
        }
    }

    #[inline]
    fn add_sealed(&self, bytes: u64) {
        if bytes > 0 {
            self.sealed_bytes.fetch_add(bytes, Ordering::Release);
        }
    }

    #[inline]
    fn sub_sealed(&self, bytes: u64) {
        if bytes > 0 {
            self.sealed_bytes.fetch_sub(bytes, Ordering::Release);
        }
    }

    #[inline]
    fn transition_active_to_sealed(&self, bytes: u64) {
        if bytes > 0 {
            self.sealed_bytes.fetch_add(bytes, Ordering::Release);
            self.active_bytes.fetch_sub(bytes, Ordering::Release);
        }
    }
}

impl Default for UndoSlabCounters {
    fn default() -> Self {
        Self::new()
    }
}

/// Default active segment byte size derived at runtime from the host kernel's virtual memory page
/// size (`sysconf(_SC_PAGESIZE)` / `GetSystemInfo().dwPageSize`), falling back to [`PAGE_SIZE`].
#[must_use]
pub fn default_segment_bytes() -> usize {
    super::memory::os_page_size().unwrap_or(PAGE_SIZE)
}

/// Packed 64-bit safe handle into immutable append-only undo segments (`docs/CONCURRENCY_DESIGN.md`
/// §1.3). Raw value `0` is [`VersionHandle::NONE`].
///
/// Bit layout (MSB -> LSB): `worker: 12b | segment: 20b | offset: 32b`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
#[repr(transparent)]
pub struct VersionHandle(u64);

impl VersionHandle {
    /// Sentinel representing the absence of an older version chain.
    pub const NONE: Self = Self(0);

    /// Exclusive upper bound on worker IDs (`2^12 = 4096`).
    pub const MAX_WORKERS: u16 = 0x1000;

    /// Exclusive upper bound on per-worker segment IDs (`2^20 = 1_048_576`).
    pub const MAX_SEGMENTS: u32 = 0x0010_0000;

    const WORKER_SHIFT: u32 = 52;
    const SEGMENT_SHIFT: u32 = 32;
    const SEGMENT_MASK: u64 = 0xF_FFFF;
    const OFFSET_MASK: u64 = 0xFFFF_FFFF;

    /// Packs `(worker, segment, offset)` into an 8-byte handle.
    ///
    /// Rejects `worker >= 4096` and `segment >= 2^20` with [`LimboError::IntegerOverflow`], and
    /// rejects `(0, 0, 0)` with [`LimboError::InvalidArgument`] because raw `0` is reserved for
    /// [`VersionHandle::NONE`].
    #[inline]
    pub fn pack(worker: u16, segment: u32, offset: u32) -> Result<Self> {
        if worker >= Self::MAX_WORKERS || segment >= Self::MAX_SEGMENTS {
            return Err(LimboError::IntegerOverflow);
        }
        let bits = u64::from(worker).wrapping_shl(Self::WORKER_SHIFT)
            | u64::from(segment).wrapping_shl(Self::SEGMENT_SHIFT)
            | u64::from(offset);
        if bits == 0 {
            return Err(LimboError::InvalidArgument(
                "VersionHandle (0, 0, 0) is reserved for VersionHandle::NONE".into(),
            ));
        }
        Ok(Self(bits))
    }

    /// Unpacks a non-`NONE` handle into `(worker, segment, offset)`.
    #[inline]
    pub fn unpack(self) -> Option<(usize, usize, usize)> {
        if self.0 == 0 {
            return None;
        }
        let worker = usize::try_from(self.0.wrapping_shr(Self::WORKER_SHIFT)).ok()?;
        let segment =
            usize::try_from(self.0.wrapping_shr(Self::SEGMENT_SHIFT) & Self::SEGMENT_MASK).ok()?;
        let offset = usize::try_from(self.0 & Self::OFFSET_MASK).ok()?;
        Some((worker, segment, offset))
    }

    #[inline]
    pub const fn is_none(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn is_some(self) -> bool {
        self.0 != 0
    }

    #[inline]
    pub const fn to_raw(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }
}

/// Zero-copy borrowed payload view valid inside wait-free callback reads
/// ([`UndoSlabBank::with_get`], [`UndoSlabBank::with_resolved_as_of`]) and from
/// [`UndoPayload::borrow`].
#[derive(Clone, Copy)]
pub enum BorrowedUndoPayload<'a> {
    /// Immutable byte slice from a sealed, overflow, or compacted segment.
    Sealed(&'a [u8]),
    /// Word-wide atomic slice from an 8-byte-aligned active append-only segment, synchronized by
    /// the segment's `committed_len` Acquire/Release watermark (zero overlapping words).
    Active {
        words: &'a [AtomicU64],
        byte_len: usize,
    },
}

impl<'a> BorrowedUndoPayload<'a> {
    #[inline]
    pub const fn len(&self) -> usize {
        match self {
            Self::Sealed(s) => s.len(),
            Self::Active { byte_len, .. } => *byte_len,
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the plain byte slice directly when backed by an immutable sealed segment.
    #[inline]
    pub const fn as_slice(&self) -> Option<&'a [u8]> {
        match self {
            Self::Sealed(s) => Some(s),
            Self::Active { .. } => None,
        }
    }

    /// Reads the byte at `idx` without allocating.
    #[inline]
    pub fn get(&self, idx: usize) -> Option<u8> {
        match self {
            Self::Sealed(s) => s.get(idx).copied(),
            Self::Active { words, byte_len } => {
                if idx >= *byte_len {
                    return None;
                }
                let word = words
                    .get(idx.wrapping_shr(WORD_SHIFT))?
                    .load(Ordering::Relaxed);
                let shift = u32::try_from(idx & WORD_MASK).ok()?.wrapping_mul(8);
                u8::try_from(word.wrapping_shr(shift) & 0xFF).ok()
            }
        }
    }

    /// Compares payload bytes against `expected` without allocating (word-wide on active slabs).
    pub fn eq_bytes(&self, expected: &[u8]) -> bool {
        match self {
            Self::Sealed(s) => *s == expected,
            Self::Active { words, byte_len } => {
                if *byte_len != expected.len() {
                    return false;
                }
                let (chunks, rem) = expected.as_chunks::<WORD_BYTES>();
                let mut word_iter = words.iter();
                for arr in chunks {
                    let Some(w) = word_iter.next() else {
                        return false;
                    };
                    if w.load(Ordering::Relaxed) != u64::from_le_bytes(*arr) {
                        return false;
                    }
                }
                if rem.is_empty() {
                    return true;
                }
                let Some(last) = word_iter.next() else {
                    return false;
                };
                let bytes = last.load(Ordering::Relaxed).to_le_bytes();
                bytes.get(..rem.len()) == Some(rem)
            }
        }
    }

    /// Copies payload bytes into `dst`, returning [`LimboError::InvalidBlobSize`] if lengths
    /// differ.
    pub fn copy_to_slice(&self, dst: &mut [u8]) -> Result<()> {
        if dst.len() != self.len() {
            return Err(LimboError::InvalidBlobSize(self.len()));
        }
        match self {
            Self::Sealed(s) => dst.copy_from_slice(s),
            Self::Active { words, .. } => {
                let (chunks, rem) = dst.as_chunks_mut::<WORD_BYTES>();
                let mut word_iter = words.iter();
                for chunk in chunks {
                    if let Some(w) = word_iter.next() {
                        *chunk = w.load(Ordering::Relaxed).to_le_bytes();
                    }
                }
                if !rem.is_empty() {
                    if let Some(last) = word_iter.next() {
                        let bytes = last.load(Ordering::Relaxed).to_le_bytes();
                        if let Some(src) = bytes.get(..rem.len()) {
                            rem.copy_from_slice(src);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Materializes an owned copy using fallible allocation.
    pub fn to_vec(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        out.try_reserve_exact(self.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        self.extend_into(&mut out);
        Ok(out)
    }

    /// Appends payload bytes onto `dst` using fallible capacity reservation.
    pub fn append_to(&self, dst: &mut Vec<u8>) -> Result<()> {
        dst.try_reserve(self.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        self.extend_into(dst);
        Ok(())
    }

    /// Appends payload bytes onto `dst` assuming `dst` already has sufficient capacity.
    fn extend_into(&self, dst: &mut Vec<u8>) {
        match self {
            Self::Sealed(s) => dst.extend_from_slice(s),
            Self::Active { words, byte_len } => {
                let full_words = byte_len.wrapping_shr(WORD_SHIFT);
                let rem = *byte_len & WORD_MASK;
                if let Some(full) = words.get(..full_words) {
                    for w in full {
                        dst.extend_from_slice(&w.load(Ordering::Relaxed).to_le_bytes());
                    }
                }
                if rem > 0 {
                    if let Some(last) = words.get(full_words) {
                        let bytes = last.load(Ordering::Relaxed).to_le_bytes();
                        if let Some(prefix) = bytes.get(..rem) {
                            dst.extend_from_slice(prefix);
                        }
                    }
                }
            }
        }
    }
}

impl PartialEq<[u8]> for BorrowedUndoPayload<'_> {
    fn eq(&self, other: &[u8]) -> bool {
        self.eq_bytes(other)
    }
}

impl PartialEq<&[u8]> for BorrowedUndoPayload<'_> {
    fn eq(&self, other: &&[u8]) -> bool {
        self.eq_bytes(other)
    }
}

impl PartialEq for BorrowedUndoPayload<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Sealed(a), Self::Sealed(b)) => a == b,
            (a @ Self::Active { .. }, Self::Sealed(b)) => a.eq_bytes(b),
            (Self::Sealed(a), b @ Self::Active { .. }) => b.eq_bytes(a),
            (
                Self::Active {
                    words: aw,
                    byte_len: alen,
                },
                Self::Active {
                    words: bw,
                    byte_len: blen,
                },
            ) => {
                if alen != blen {
                    return false;
                }
                let full = alen.wrapping_shr(WORD_SHIFT);
                let rem = *alen & WORD_MASK;
                let (Some(af), Some(bf)) = (aw.get(..full), bw.get(..full)) else {
                    return false;
                };
                if !af
                    .iter()
                    .zip(bf.iter())
                    .all(|(x, y)| x.load(Ordering::Relaxed) == y.load(Ordering::Relaxed))
                {
                    return false;
                }
                if rem == 0 {
                    return true;
                }
                let (Some(al), Some(bl)) = (aw.get(full), bw.get(full)) else {
                    return false;
                };
                let ab = al.load(Ordering::Relaxed).to_le_bytes();
                let bb = bl.load(Ordering::Relaxed).to_le_bytes();
                ab.get(..rem) == bb.get(..rem)
            }
        }
    }
}

impl Eq for BorrowedUndoPayload<'_> {}

impl fmt::Debug for BorrowedUndoPayload<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::Sealed(_) => "Sealed",
            Self::Active { .. } => "Active",
        };
        write!(f, "BorrowedUndoPayload::{kind}(len={})", self.len())
    }
}

/// Zero-copy borrowed view over an undo delta record valid inside wait-free callbacks.
#[derive(Clone, Copy, Debug)]
pub struct BorrowedUndoDelta<'a> {
    pub commit_ts: u64,
    pub prev: VersionHandle,
    pub flags: u8,
    pub payload: BorrowedUndoPayload<'a>,
}

impl BorrowedUndoDelta<'_> {
    #[inline]
    pub const fn is_removed(&self) -> bool {
        self.flags & UNDO_FLAG_REMOVED != 0
    }

    #[inline]
    pub const fn is_delta(&self) -> bool {
        self.flags & UNDO_FLAG_DELTA != 0
    }
}

/// Guard-pinned immutable byte payload inside a sealed, overflow, or compacted segment.
pub struct SealedUndoPayload {
    guard: Guard<Option<std::sync::Arc<Segment>>>,
    start: usize,
    end: usize,
}

/// Guard-pinned word-wide atomic payload inside an 8-byte-aligned active segment.
pub struct ActiveUndoPayload {
    guard: Guard<Option<std::sync::Arc<Segment>>>,
    word_start: usize,
    word_end: usize,
    byte_len: usize,
}

impl ActiveUndoPayload {
    #[inline]
    pub fn words(&self) -> &[AtomicU64] {
        match self.guard.as_ref().map(|s| &s.storage) {
            Some(SegmentStorage::Active(words)) => {
                words.get(self.word_start..self.word_end).unwrap_or(&[])
            }
            _ => &[],
        }
    }

    #[inline]
    pub const fn byte_len(&self) -> usize {
        self.byte_len
    }
}

/// Wait-free guard-pinned zero-copy payload view inside an undo slab segment.
pub enum UndoPayload {
    /// Immutable byte slice from a sealed, overflow, or compacted segment.
    Sealed(SealedUndoPayload),
    /// Word-wide `AtomicU64` slice from an 8-byte-aligned active segment.
    Active(ActiveUndoPayload),
}

impl UndoPayload {
    /// Borrows this pinned payload as a zero-copy [`BorrowedUndoPayload`].
    #[inline]
    pub fn borrow(&self) -> BorrowedUndoPayload<'_> {
        match self {
            Self::Sealed(s) => {
                let slice = match s.guard.as_ref().map(|seg| &seg.storage) {
                    Some(SegmentStorage::Sealed(bytes)) => bytes.get(s.start..s.end).unwrap_or(&[]),
                    _ => &[],
                };
                BorrowedUndoPayload::Sealed(slice)
            }
            Self::Active(a) => BorrowedUndoPayload::Active {
                words: a.words(),
                byte_len: a.byte_len,
            },
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        match self {
            Self::Sealed(s) => s.end.saturating_sub(s.start),
            Self::Active(a) => a.byte_len,
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the plain byte slice directly when backed by an immutable sealed segment.
    #[inline]
    pub fn as_slice(&self) -> Option<&[u8]> {
        self.borrow().as_slice()
    }

    /// Reads the byte at `idx` without allocating.
    #[inline]
    pub fn get(&self, idx: usize) -> Option<u8> {
        self.borrow().get(idx)
    }

    /// Compares payload bytes against `expected` without allocating.
    #[inline]
    pub fn eq_bytes(&self, expected: &[u8]) -> bool {
        self.borrow().eq_bytes(expected)
    }

    /// Copies payload bytes into `dst`, returning [`LimboError::InvalidBlobSize`] if lengths
    /// differ.
    #[inline]
    pub fn copy_to_slice(&self, dst: &mut [u8]) -> Result<()> {
        self.borrow().copy_to_slice(dst)
    }

    /// Materializes an owned copy using fallible allocation.
    #[inline]
    pub fn to_vec(&self) -> Result<Vec<u8>> {
        self.borrow().to_vec()
    }

    /// Appends payload bytes onto `dst` using fallible capacity reservation.
    #[inline]
    pub fn append_to(&self, dst: &mut Vec<u8>) -> Result<()> {
        self.borrow().append_to(dst)
    }
}

impl PartialEq<[u8]> for UndoPayload {
    fn eq(&self, other: &[u8]) -> bool {
        self.eq_bytes(other)
    }
}

impl PartialEq<&[u8]> for UndoPayload {
    fn eq(&self, other: &&[u8]) -> bool {
        self.eq_bytes(other)
    }
}

impl PartialEq for UndoPayload {
    fn eq(&self, other: &Self) -> bool {
        self.borrow() == other.borrow()
    }
}

impl Eq for UndoPayload {}

impl fmt::Debug for UndoPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::Sealed(_) => "Sealed",
            Self::Active(_) => "Active",
        };
        write!(f, "UndoPayload::{kind}(len={})", self.len())
    }
}

/// Wait-free guard-pinned view over an immutable undo delta record inside a slab segment.
#[derive(Debug)]
pub struct UndoDeltaGuard {
    pub commit_ts: u64,
    pub prev: VersionHandle,
    pub flags: u8,
    pub payload: UndoPayload,
}

impl UndoDeltaGuard {
    #[inline]
    pub const fn is_removed(&self) -> bool {
        self.flags & UNDO_FLAG_REMOVED != 0
    }

    #[inline]
    pub const fn is_delta(&self) -> bool {
        self.flags & UNDO_FLAG_DELTA != 0
    }
}

/// Configuration for [`UndoSlabBank::with_config`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UndoSlabConfig {
    pub worker_count: usize,
    pub segment_bytes: usize,
    pub budget_bytes: u64,
}

/// Summary returned by [`UndoSlabBank::reclaim`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReclaimStats {
    pub segments_reclaimed: usize,
    pub bytes_reclaimed: u64,
    pub records_reclaimed: u64,
}

/// Summary returned by [`UndoSlabBank::compact_for_snapshots`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactionStats {
    pub segments_reclaimed: usize,
    pub bytes_reclaimed: u64,
    pub records_kept: u64,
    pub records_dropped: u64,
    pub compacted_segments: usize,
}

/// Snapshot of a single segment's timestamp bounds and occupancy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentMeta {
    pub min_commit_ts: u64,
    pub max_commit_ts: u64,
    pub record_count: u32,
    pub capacity_bytes: usize,
    pub committed_bytes: usize,
    pub is_sealed: bool,
}

enum BudgetBacking {
    Capped {
        limit: u64,
        held: AtomicU64,
    },
    Shared {
        source: Arc<dyn Source>,
        held: AtomicU64,
    },
}

impl BudgetBacking {
    fn capped(limit: u64) -> Self {
        Self::Capped {
            limit,
            held: AtomicU64::new(0),
        }
    }

    fn shared(source: Arc<dyn Source>) -> Self {
        Self::Shared {
            source,
            held: AtomicU64::new(0),
        }
    }

    fn held(&self) -> u64 {
        match self {
            Self::Capped { held, .. } | Self::Shared { held, .. } => held.load(Ordering::Acquire),
        }
    }

    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        match self {
            Self::Capped { limit, held } => loop {
                let cur = held.load(Ordering::Acquire);
                let next = match cur.checked_add(bytes) {
                    Some(n) if n <= *limit => n,
                    _ => {
                        return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                            what,
                            asked: bytes,
                            held: cur,
                            limit: *limit,
                        })));
                    }
                };
                if held
                    .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Ok(());
                }
            },
            Self::Shared { source, held } => {
                source.take(what, bytes)?;
                loop {
                    let cur = held.load(Ordering::Acquire);
                    let Some(next) = cur.checked_add(bytes) else {
                        source.give(bytes);
                        return Err(LimboError::IntegerOverflow);
                    };
                    if held
                        .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        return Ok(());
                    }
                }
            }
        }
    }

    fn give(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match self {
            Self::Capped { held, .. } => loop {
                let cur = held.load(Ordering::Acquire);
                let next = cur.saturating_sub(bytes);
                if held
                    .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return;
                }
            },
            Self::Shared { source, held } => {
                let released = loop {
                    let cur = held.load(Ordering::Acquire);
                    let drop_bytes = cur.min(bytes);
                    let next = cur.saturating_sub(drop_bytes);
                    if held
                        .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break drop_bytes;
                    }
                };
                if released > 0 {
                    source.give(released);
                }
            }
        }
    }
}

impl Drop for BudgetBacking {
    fn drop(&mut self) {
        if let Self::Shared { source, held } = self {
            let remaining = held.swap(0, Ordering::AcqRel);
            if remaining > 0 {
                source.give(remaining);
            }
        }
    }
}

/// Explicit reclamation lifecycle of a [`Segment`] (`no-implicit-states`), packed into one
/// `AtomicU64` (`[tag: 2b | value: 62b]`) so transitions (`Active -> SealedPending ->
/// AllPushersEnded`) are single-instruction atomic CAS operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReclaimState {
    Active,
    SealedPending(u64),
    AllPushersEnded(u64),
    MustScan,
}

impl ReclaimState {
    const TAG_SHIFT: u32 = 62;
    const VAL_MASK: u64 = 0x3FFF_FFFF_FFFF_FFFF;
    const TAG_ACTIVE: u64 = 0;
    const TAG_SEALED_PENDING: u64 = 1u64.wrapping_shl(Self::TAG_SHIFT);
    const TAG_ALL_PUSHERS_ENDED: u64 = 2u64.wrapping_shl(Self::TAG_SHIFT);
    const TAG_MUST_SCAN: u64 = 3u64.wrapping_shl(Self::TAG_SHIFT);

    #[inline]
    const fn encode(self) -> u64 {
        match self {
            Self::Active => Self::TAG_ACTIVE,
            Self::SealedPending(epoch) => {
                if epoch == 0 || epoch > Self::VAL_MASK {
                    Self::TAG_MUST_SCAN
                } else {
                    Self::TAG_SEALED_PENDING | epoch
                }
            }
            Self::AllPushersEnded(ts) => {
                if ts > Self::VAL_MASK {
                    Self::TAG_MUST_SCAN
                } else {
                    Self::TAG_ALL_PUSHERS_ENDED | ts
                }
            }
            Self::MustScan => Self::TAG_MUST_SCAN,
        }
    }

    #[inline]
    const fn decode(raw: u64) -> Self {
        let tag = raw & Self::TAG_MUST_SCAN;
        let val = raw & Self::VAL_MASK;
        if tag == Self::TAG_ACTIVE {
            Self::Active
        } else if tag == Self::TAG_SEALED_PENDING {
            Self::SealedPending(val)
        } else if tag == Self::TAG_ALL_PUSHERS_ENDED {
            Self::AllPushersEnded(val)
        } else {
            Self::MustScan
        }
    }
}

enum SegmentStorage {
    Sealed(Box<[u8]>),
    Active(Box<[AtomicU64]>),
}

impl SegmentStorage {
    #[inline]
    fn capacity(&self) -> usize {
        match self {
            Self::Sealed(b) => b.len(),
            Self::Active(w) => w.len().saturating_mul(WORD_BYTES),
        }
    }
}

struct Segment {
    storage: SegmentStorage,
    committed_len: AtomicUsize,
    min_commit_ts: AtomicU64,
    max_commit_ts: AtomicU64,
    /// Lower bound on the end timestamp of already-committed pushers (e.g. escrow materialization).
    min_end_ts: AtomicU64,
    record_count: AtomicU32,
    reclaim_state: AtomicU64,
    /// Set wait-free if an orphaned `Writer::Aborted` head referencing this segment is adopted by
    /// another writer, forcing exact reachability scanning instead of O(1) watermark drop.
    must_scan: AtomicBool,
    /// Intrusive live-segment doubly-linked list maintained strictly under `WorkerLane::writer`.
    prev_live: AtomicU32,
    next_live: AtomicU32,
    budget: Arc<BudgetBacking>,
    counters: Option<Arc<UndoSlabCounters>>,
    /// Tracks whether this segment's capacity is still charged to `budget` and `counters`;
    /// cleared atomically once on unlink or `Drop` so charges are never leaked or double-refunded.
    charged: AtomicBool,
}

impl Segment {
    fn new_active(
        words: Box<[AtomicU64]>,
        budget: Arc<BudgetBacking>,
        counters: Option<Arc<UndoSlabCounters>>,
    ) -> Self {
        let cap = u64::try_from(words.len().saturating_mul(WORD_BYTES)).unwrap_or(u64::MAX);
        if let Some(ref c) = counters {
            c.add_active(cap);
        }
        Self {
            storage: SegmentStorage::Active(words),
            committed_len: AtomicUsize::new(SEGMENT_HEADER_BYTES),
            min_commit_ts: AtomicU64::new(u64::MAX),
            max_commit_ts: AtomicU64::new(0),
            min_end_ts: AtomicU64::new(0),
            record_count: AtomicU32::new(0),
            reclaim_state: AtomicU64::new(ReclaimState::Active.encode()),
            must_scan: AtomicBool::new(false),
            prev_live: AtomicU32::new(NO_SEGMENT),
            next_live: AtomicU32::new(NO_SEGMENT),
            budget,
            counters,
            charged: AtomicBool::new(true),
        }
    }

    fn new_sealed(
        bytes: Box<[u8]>,
        meta: SealedInit,
        budget: Arc<BudgetBacking>,
        counters: Option<Arc<UndoSlabCounters>>,
    ) -> Self {
        let len = bytes.len();
        let cap = u64::try_from(len).unwrap_or(u64::MAX);
        if let Some(ref c) = counters {
            c.add_sealed(cap);
        }
        let initial_state = match meta.seal_epoch {
            Some(epoch) => ReclaimState::SealedPending(epoch),
            None => ReclaimState::MustScan,
        };
        Self {
            storage: SegmentStorage::Sealed(bytes),
            committed_len: AtomicUsize::new(len),
            min_commit_ts: AtomicU64::new(meta.min_commit_ts),
            max_commit_ts: AtomicU64::new(meta.max_commit_ts),
            min_end_ts: AtomicU64::new(meta.min_end_ts),
            record_count: AtomicU32::new(meta.record_count),
            reclaim_state: AtomicU64::new(initial_state.encode()),
            must_scan: AtomicBool::new(false),
            prev_live: AtomicU32::new(NO_SEGMENT),
            next_live: AtomicU32::new(NO_SEGMENT),
            budget,
            counters,
            charged: AtomicBool::new(true),
        }
    }

    #[inline]
    fn claim_charge(&self) -> bool {
        self.charged.swap(false, Ordering::AcqRel)
    }

    #[inline]
    fn capacity_bytes(&self) -> u64 {
        u64::try_from(self.storage.capacity()).unwrap_or(u64::MAX)
    }

    #[inline]
    fn reclaim_state(&self) -> ReclaimState {
        ReclaimState::decode(self.reclaim_state.load(Ordering::Acquire))
    }

    /// Transitions an `Active` segment to sealed once (`Active -> SealedPending | MustScan`),
    /// allocating a monotonic `seal_epoch` strictly after sealing so every writer that appended
    /// into this segment holds `0 < writing_gen <= seal_epoch`.
    fn seal(&self) {
        if self.is_sealed() {
            return;
        }
        let next_state = if self.must_scan.load(Ordering::Acquire) {
            ReclaimState::MustScan
        } else if let Some(ref c) = self.counters {
            ReclaimState::SealedPending(c.advance_writer_epoch())
        } else {
            ReclaimState::MustScan
        };
        if self
            .reclaim_state
            .compare_exchange(
                ReclaimState::Active.encode(),
                next_state.encode(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            if let Some(ref c) = self.counters {
                c.transition_active_to_sealed(self.capacity_bytes());
            }
        }
    }

    #[inline]
    fn mark_must_scan(&self) {
        self.must_scan.store(true, Ordering::Release);
    }

    #[inline]
    fn try_latch_pushers_ended(&self, seal_epoch: u64, ended_ts: u64) -> Option<u64> {
        if self.must_scan.load(Ordering::Acquire) {
            return None;
        }
        let final_ts = ended_ts.max(self.min_end_ts.load(Ordering::Acquire));
        let next_state = ReclaimState::AllPushersEnded(final_ts);
        let next_raw = next_state.encode();
        if self
            .reclaim_state
            .compare_exchange(
                ReclaimState::SealedPending(seal_epoch).encode(),
                next_raw,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            if self.must_scan.load(Ordering::Acquire) {
                return None;
            }
            match ReclaimState::decode(next_raw) {
                ReclaimState::AllPushersEnded(ts) => Some(ts),
                ReclaimState::Active | ReclaimState::SealedPending(_) | ReclaimState::MustScan => {
                    None
                }
            }
        } else {
            None
        }
    }

    #[inline]
    fn is_sealed(&self) -> bool {
        self.reclaim_state() != ReclaimState::Active
    }

    fn meta(&self) -> SegmentMeta {
        let count = self.record_count.load(Ordering::Acquire);
        let min_ts = if count == 0 {
            0
        } else {
            self.min_commit_ts.load(Ordering::Acquire)
        };
        SegmentMeta {
            min_commit_ts: min_ts,
            max_commit_ts: self.max_commit_ts.load(Ordering::Acquire),
            record_count: count,
            capacity_bytes: self.storage.capacity(),
            committed_bytes: self.committed_len.load(Ordering::Acquire),
            is_sealed: self.is_sealed(),
        }
    }

    /// Validates and decodes the record header and payload bounds starting at `offset` with zero
    /// locks and zero heap allocations.
    fn decode_header_and_bounds(&self, offset: usize) -> Result<DecodedRecordBounds> {
        let committed = self.committed_len.load(Ordering::Acquire);
        if offset < SEGMENT_HEADER_BYTES {
            return Err(corrupt("undo handle offset points inside segment header"));
        }
        let header_end = offset
            .checked_add(RECORD_HEADER_BYTES)
            .ok_or_else(|| corrupt("undo record header offset overflow"))?;
        if header_end > committed {
            return Err(corrupt("undo record header truncated or out of bounds"));
        }

        let (flags, payload_len_u32, commit_ts, prev_raw) = match &self.storage {
            SegmentStorage::Sealed(bytes) => {
                let header = bytes
                    .get(offset..header_end)
                    .ok_or_else(|| corrupt("sealed header slice out of bounds"))?;
                let magic = read_u32_le(header, 0)?;
                if magic != RECORD_MAGIC {
                    return Err(corrupt("undo record magic mismatch"));
                }
                let flags = header
                    .get(4)
                    .copied()
                    .ok_or_else(|| corrupt("missing undo record flags"))?;
                if flags & !UNDO_FLAGS_VALID_MASK != 0 {
                    return Err(corrupt("unknown undo record flag bits"));
                }
                if header.get(5..8) != Some(&[0u8, 0, 0][..]) {
                    return Err(corrupt("non-zero undo record reserved header bytes"));
                }
                let payload_len_u32 = read_u32_le(header, 8)?;
                let header_tag = read_u32_le(header, 12)?;
                let commit_ts = read_u64_le(header, 16)?;
                let prev_raw = read_u64_le(header, 24)?;
                let expected_tag = compute_header_tag(flags, payload_len_u32, commit_ts, prev_raw);
                if header_tag != expected_tag {
                    return Err(corrupt("undo record header integrity tag mismatch"));
                }
                (flags, payload_len_u32, commit_ts, prev_raw)
            }
            SegmentStorage::Active(words) => {
                if (offset & WORD_MASK) != 0 {
                    return Err(corrupt("active undo record offset not 8-byte aligned"));
                }
                let w_start = words_for_aligned(offset);
                let w_end = w_start
                    .checked_add(RECORD_HEADER_WORDS)
                    .ok_or_else(|| corrupt("active header word offset overflow"))?;
                let hdr_words = words
                    .get(w_start..w_end)
                    .ok_or_else(|| corrupt("active header word slice out of bounds"))?;
                let w0 = hdr_words
                    .first()
                    .ok_or_else(|| corrupt("missing active header word 0"))?
                    .load(Ordering::Relaxed);
                let w1 = hdr_words
                    .get(1)
                    .ok_or_else(|| corrupt("missing active header word 1"))?
                    .load(Ordering::Relaxed);
                let commit_ts = hdr_words
                    .get(2)
                    .ok_or_else(|| corrupt("missing active header word 2"))?
                    .load(Ordering::Relaxed);
                let prev_raw = hdr_words
                    .get(3)
                    .ok_or_else(|| corrupt("missing active header word 3"))?
                    .load(Ordering::Relaxed);

                let magic = u32::try_from(w0 & 0xFFFF_FFFF)
                    .map_err(|_| corrupt("active header magic truncation"))?;
                if magic != RECORD_MAGIC {
                    return Err(corrupt("undo record magic mismatch"));
                }
                let flags_and_res = w0.wrapping_shr(32);
                let flags = u8::try_from(flags_and_res & 0xFF)
                    .map_err(|_| corrupt("active header flags truncation"))?;
                if flags & !UNDO_FLAGS_VALID_MASK != 0 {
                    return Err(corrupt("unknown undo record flag bits"));
                }
                if flags_and_res.wrapping_shr(8) != 0 {
                    return Err(corrupt("non-zero undo record reserved header bytes"));
                }
                let payload_len_u32 = u32::try_from(w1 & 0xFFFF_FFFF)
                    .map_err(|_| corrupt("active payload len truncation"))?;
                let header_tag = u32::try_from(w1.wrapping_shr(32))
                    .map_err(|_| corrupt("active header tag truncation"))?;
                let expected_tag = compute_header_tag(flags, payload_len_u32, commit_ts, prev_raw);
                if header_tag != expected_tag {
                    return Err(corrupt("undo record header integrity tag mismatch"));
                }
                (flags, payload_len_u32, commit_ts, prev_raw)
            }
        };

        let payload_len = usize::try_from(payload_len_u32)
            .map_err(|_| corrupt("undo payload length exceeds platform address space"))?;
        let payload_end = header_end
            .checked_add(payload_len)
            .ok_or_else(|| corrupt("undo payload end offset overflow"))?;
        if payload_end > committed {
            return Err(corrupt("undo record payload truncated past committed end"));
        }

        let payload_bounds = match &self.storage {
            SegmentStorage::Sealed(bytes) => {
                if bytes.get(header_end..payload_end).is_none() {
                    return Err(corrupt("sealed payload slice out of bounds"));
                }
                DecodedPayloadBounds::Sealed {
                    start: header_end,
                    end: payload_end,
                }
            }
            SegmentStorage::Active(words) => {
                let aligned_payload_len = align_up_word(payload_len)
                    .map_err(|_| corrupt("active payload alignment overflow"))?;
                let aligned_end = header_end
                    .checked_add(aligned_payload_len)
                    .ok_or_else(|| corrupt("active payload aligned end overflow"))?;
                if aligned_end > committed {
                    return Err(corrupt("active undo record truncated past committed end"));
                }
                let word_start = words_for_aligned(header_end);
                let word_end = words_for_aligned(aligned_end);
                if words.get(word_start..word_end).is_none() {
                    return Err(corrupt("active payload word slice out of bounds"));
                }
                DecodedPayloadBounds::Active {
                    word_start,
                    word_end,
                    byte_len: payload_len,
                }
            }
        };

        Ok(DecodedRecordBounds {
            commit_ts,
            prev: VersionHandle::from_raw(prev_raw),
            flags,
            payload: payload_bounds,
        })
    }

    /// Reads and validates a single record starting at `offset` as a borrowed view.
    fn decode_at(&self, offset: usize) -> Result<BorrowedUndoDelta<'_>> {
        let decoded = self.decode_header_and_bounds(offset)?;
        let payload = match (&self.storage, decoded.payload) {
            (SegmentStorage::Sealed(bytes), DecodedPayloadBounds::Sealed { start, end }) => {
                let slice = bytes
                    .get(start..end)
                    .ok_or_else(|| corrupt("sealed payload slice out of bounds"))?;
                BorrowedUndoPayload::Sealed(slice)
            }
            (
                SegmentStorage::Active(words),
                DecodedPayloadBounds::Active {
                    word_start,
                    word_end,
                    byte_len,
                },
            ) => {
                let slice = words
                    .get(word_start..word_end)
                    .ok_or_else(|| corrupt("active payload word slice out of bounds"))?;
                BorrowedUndoPayload::Active {
                    words: slice,
                    byte_len,
                }
            }
            _ => return Err(corrupt("segment storage mismatch during decode")),
        };
        Ok(BorrowedUndoDelta {
            commit_ts: decoded.commit_ts,
            prev: decoded.prev,
            flags: decoded.flags,
            payload,
        })
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        let cap = self.capacity_bytes();
        let was_sealed = self.is_sealed();
        // Free the backing buffer BEFORE updating counters and refunding budget (`CLAUDE.md §2`).
        self.storage = SegmentStorage::Sealed(Box::new([]));
        if self.claim_charge() {
            if let Some(ref c) = self.counters {
                if was_sealed {
                    c.sub_sealed(cap);
                } else {
                    c.sub_active(cap);
                }
            }
            self.budget.give(cap);
        }
    }
}

#[derive(Clone, Copy)]
enum DecodedPayloadBounds {
    Sealed {
        start: usize,
        end: usize,
    },
    Active {
        word_start: usize,
        word_end: usize,
        byte_len: usize,
    },
}

#[derive(Clone, Copy)]
struct DecodedRecordBounds {
    commit_ts: u64,
    prev: VersionHandle,
    flags: u8,
    payload: DecodedPayloadBounds,
}

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("undo slab: {what}"))
}

fn compute_header_tag(flags: u8, payload_len: u32, commit_ts: u64, prev_raw: u64) -> u32 {
    // Deterministic 64-bit FNV-1a fold over all fixed header fields (O(1), zero allocations).
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut mix = |word: u64| {
        h ^= word;
        h = h.wrapping_mul(0x0100_0000_01b3);
    };
    mix(u64::from(RECORD_MAGIC));
    mix(u64::from(flags).wrapping_shl(32) | u64::from(payload_len));
    mix(commit_ts);
    mix(prev_raw);
    let folded = h ^ h.wrapping_shr(32);
    u32::try_from(folded & 0xFFFF_FFFF).unwrap_or(0)
}

fn encode_segment_header(worker_id: u16, seg_flags: u16) -> [u8; SEGMENT_HEADER_BYTES] {
    let meta = u32::from(worker_id) | u32::from(seg_flags).wrapping_shl(16);
    let [m0, m1, m2, m3] = SEGMENT_MAGIC;
    let [b0, b1, b2, b3] = meta.to_le_bytes();
    [m0, m1, m2, m3, b0, b1, b2, b3]
}

fn encode_record_header(
    flags: u8,
    payload_len: u32,
    commit_ts: u64,
    prev: VersionHandle,
) -> [u8; RECORD_HEADER_BYTES] {
    let mut hdr = [0u8; RECORD_HEADER_BYTES];
    let prev_raw = prev.to_raw();
    let tag = compute_header_tag(flags, payload_len, commit_ts, prev_raw);

    let magic_b = RECORD_MAGIC.to_le_bytes();
    let len_b = payload_len.to_le_bytes();
    let tag_b = tag.to_le_bytes();
    let ts_b = commit_ts.to_le_bytes();
    let prev_b = prev_raw.to_le_bytes();

    if let Some(s) = hdr.get_mut(0..4) {
        s.copy_from_slice(&magic_b);
    }
    if let Some(f) = hdr.get_mut(4) {
        *f = flags;
    }
    if let Some(s) = hdr.get_mut(8..12) {
        s.copy_from_slice(&len_b);
    }
    if let Some(s) = hdr.get_mut(12..16) {
        s.copy_from_slice(&tag_b);
    }
    if let Some(s) = hdr.get_mut(16..24) {
        s.copy_from_slice(&ts_b);
    }
    if let Some(s) = hdr.get_mut(24..32) {
        s.copy_from_slice(&prev_b);
    }
    hdr
}

fn read_u32_le(buf: &[u8], at: usize) -> Result<u32> {
    let end = at
        .checked_add(4)
        .ok_or_else(|| corrupt("u32 offset overflow"))?;
    let slice = buf
        .get(at..end)
        .ok_or_else(|| corrupt("u32 slice out of bounds"))?;
    let arr: [u8; 4] = slice
        .try_into()
        .map_err(|_| corrupt("u32 byte width mismatch"))?;
    Ok(u32::from_le_bytes(arr))
}

fn read_u64_le(buf: &[u8], at: usize) -> Result<u64> {
    let end = at
        .checked_add(8)
        .ok_or_else(|| corrupt("u64 offset overflow"))?;
    let slice = buf
        .get(at..end)
        .ok_or_else(|| corrupt("u64 slice out of bounds"))?;
    let arr: [u8; 8] = slice
        .try_into()
        .map_err(|_| corrupt("u64 byte width mismatch"))?;
    Ok(u64::from_le_bytes(arr))
}

/// Exclusive per-lane mutable state guarded by [`WorkerLane::writer`]: owns segment ID allocation,
/// the intrusive live-segment list, and the currently open active segment handle.
struct LaneWriterState {
    next_segment_id: u32,
    first_live: u32,
    last_live: u32,
    active_segment_id: u32,
    active_segment: Option<std::sync::Arc<Segment>>,
}

impl LaneWriterState {
    fn new() -> Self {
        Self {
            next_segment_id: 0,
            first_live: NO_SEGMENT,
            last_live: NO_SEGMENT,
            active_segment_id: NO_SEGMENT,
            active_segment: None,
        }
    }
}

/// Cache-line-isolated per-worker undo slab lane (`no-shared-writes`).
///
/// Readers load segments wait-free from [`WorkerLane::buckets`] via [`ArcSwapOption::load`]
/// without acquiring [`WorkerLane::writer`]. Writers, tail pops, and per-lane segment drops
/// serialize strictly on this lane's own [`WorkerLane::writer`].
#[repr(align(128))]
struct WorkerLane {
    writer: CachePadded<Mutex<LaneWriterState>>,
    buckets: [OnceLock<Box<[ArcSwapOption<Segment>]>>; SEGMENT_BUCKETS],
}

impl WorkerLane {
    fn new() -> Self {
        Self {
            writer: CachePadded::new(Mutex::new(LaneWriterState::new())),
            buckets: std::array::from_fn(|_| OnceLock::new()),
        }
    }

    fn at(segment_id: u32) -> Option<(usize, usize)> {
        if segment_id >= VersionHandle::MAX_SEGMENTS {
            return None;
        }
        let idx = u64::from(segment_id).checked_add(1)?;
        let b_u32 = 63u32.checked_sub(idx.leading_zeros())?;
        let first = 1u64.checked_shl(b_u32)?;
        let pos = idx.checked_sub(first)?;
        Some((usize::try_from(b_u32).ok()?, usize::try_from(pos).ok()?))
    }

    fn bucket_len(bucket: usize) -> Result<usize> {
        if bucket == SEGMENT_BUCKETS.saturating_sub(1) {
            return Ok(1);
        }
        let shift = u32::try_from(bucket).map_err(|_| LimboError::IntegerOverflow)?;
        1usize.checked_shl(shift).ok_or(LimboError::IntegerOverflow)
    }

    #[inline]
    fn load_segment(&self, segment_id: u32) -> Option<Guard<Option<std::sync::Arc<Segment>>>> {
        #[cfg(test)]
        SLOT_LOOKUPS.with(|n| n.set(n.get().saturating_add(1)));
        let (b, i) = Self::at(segment_id)?;
        let guard = self.buckets.get(b)?.get()?.get(i)?.load();
        if guard.is_some() {
            Some(guard)
        } else {
            None
        }
    }

    /// Publishes `segment` at `segment_id` as the lane's newest live segment while holding
    /// `state` (`self.writer.lock()`).
    fn publish_locked(
        &self,
        state: &mut LaneWriterState,
        segment_id: u32,
        segment: std::sync::Arc<Segment>,
    ) -> Result<()> {
        let slot = self.ensure_slot(segment_id)?;
        if slot.load().is_some() {
            return Err(corrupt("segment slot already occupied"));
        }
        let last = state.last_live;
        segment.prev_live.store(last, Ordering::Relaxed);
        segment.next_live.store(NO_SEGMENT, Ordering::Relaxed);
        slot.store(Some(segment));
        if last != NO_SEGMENT {
            if let Some(before) = self.load_segment(last) {
                if let Some(seg) = before.as_ref() {
                    seg.next_live.store(segment_id, Ordering::Release);
                }
            }
        } else {
            state.first_live = segment_id;
        }
        state.last_live = segment_id;
        Ok(())
    }

    /// Removes `segment_id` from `buckets` and unlinks it from the lane's live list while holding
    /// `state` (`self.writer.lock()`). Clears `state.active_segment` if `segment_id` was active so
    /// dropping the returned `Arc<Segment>` frees the buffer immediately when no reader pins it.
    fn take_segment_locked(
        &self,
        state: &mut LaneWriterState,
        segment_id: u32,
    ) -> Option<std::sync::Arc<Segment>> {
        let (b, i) = Self::at(segment_id)?;
        let slot = self.buckets.get(b)?.get()?.get(i)?;
        let taken = slot.swap(None)?;
        if state.active_segment_id == segment_id {
            state.active_segment_id = NO_SEGMENT;
            state.active_segment = None;
        }
        let before = taken.prev_live.load(Ordering::Acquire);
        let after = taken.next_live.load(Ordering::Acquire);
        if before != NO_SEGMENT {
            if let Some(prev_guard) = self.load_segment(before) {
                if let Some(seg) = prev_guard.as_ref() {
                    seg.next_live.store(after, Ordering::Release);
                }
            }
        } else {
            state.first_live = after;
        }
        if after != NO_SEGMENT {
            if let Some(next_guard) = self.load_segment(after) {
                if let Some(seg) = next_guard.as_ref() {
                    seg.prev_live.store(before, Ordering::Release);
                }
            }
        } else {
            state.last_live = before;
        }
        Some(taken)
    }

    /// Iterates live segment IDs oldest-first while holding `state`.
    fn for_each_live_locked(&self, state: &LaneWriterState, mut f: impl FnMut(u32, &Segment)) {
        let mut at = state.first_live;
        while at != NO_SEGMENT {
            let Some(guard) = self.load_segment(at) else {
                break;
            };
            let Some(seg) = guard.as_ref() else {
                break;
            };
            let next = seg.next_live.load(Ordering::Acquire);
            f(at, seg);
            at = next;
        }
    }

    /// Counts non-active sealed segments in this lane while holding `state`.
    fn count_sealed_locked(&self, state: &LaneWriterState) -> usize {
        let active = state.active_segment_id;
        let mut count = 0usize;
        self.for_each_live_locked(state, |id, seg| {
            if id != active && seg.is_sealed() {
                count = count.saturating_add(1);
            }
        });
        count
    }

    /// Collects non-active sealed segment IDs into `out` up to `room` while holding `state`.
    fn collect_sealed_locked(
        &self,
        state: &LaneWriterState,
        worker: u16,
        room: usize,
        out: &mut Vec<SealedCandidate>,
    ) {
        let active = state.active_segment_id;
        let mut added = 0usize;
        self.for_each_live_locked(state, |seg_id, seg| {
            if added < room && seg_id != active && seg.is_sealed() {
                out.push(SealedCandidate {
                    seg_id,
                    worker,
                    referenced: false,
                });
                added = added.saturating_add(1);
            }
        });
    }

    fn ensure_slot(&self, segment_id: u32) -> Result<&ArcSwapOption<Segment>> {
        let (b, i) = Self::at(segment_id).ok_or(LimboError::IntegerOverflow)?;
        let cell = self.buckets.get(b).ok_or(LimboError::IntegerOverflow)?;
        if cell.get().is_none() {
            let len = Self::bucket_len(b)?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(len)
                .map_err(|_| LimboError::OutOfMemory)?;
            slots.resize_with(len, ArcSwapOption::empty);
            let _ = cell.set(slots.into_boxed_slice());
        }
        cell.get()
            .and_then(|s| s.get(i))
            .ok_or(LimboError::IntegerOverflow)
    }
}

/// Exclusive handle to a single worker's append lane, guarding its [`LaneWriterState`].
pub struct WorkerSlab<'a> {
    bank: &'a UndoSlabBank,
    lane: &'a WorkerLane,
    worker_id: u16,
    state: MutexGuard<'a, LaneWriterState>,
}

impl WorkerSlab<'_> {
    #[inline]
    pub const fn worker_id(&self) -> u16 {
        self.worker_id
    }

    /// Appends one undo delta record to this worker's slab, returning its packed
    /// [`VersionHandle`]. Concurrent readers may immediately read the returned handle wait-free
    /// with zero locks and zero allocations.
    pub fn append(
        &mut self,
        commit_ts: u64,
        prev: VersionHandle,
        flags: u8,
        payload: &[u8],
    ) -> Result<VersionHandle> {
        self.bank.append_in_lane(
            self.lane,
            &mut self.state,
            self.worker_id,
            AppendSpec {
                commit_ts,
                prev,
                flags,
                payload,
                known_pusher_end_ts: 0,
            },
        )
    }

    /// Seals this worker's currently active segment so subsequent appends open a new segment.
    pub fn seal_active(&mut self) {
        if let Some(seg) = self.state.active_segment.take() {
            seg.seal();
        }
        self.state.active_segment_id = NO_SEGMENT;
    }
}

/// Per-worker append-only segmented undo slab bank for MVCC history.
///
/// Readers resolve [`VersionHandle`]s wait-free via [`ArcSwapOption::load`] with zero locks,
/// zero `RwLock`, zero `Vec<u8>` clones, and zero `unsafe`.
pub struct UndoSlabBank {
    workers: Box<[WorkerLane]>,
    segment_bytes: usize,
    budget: Arc<BudgetBacking>,
    counters: Option<Arc<UndoSlabCounters>>,
    live_segments: AtomicUsize,
    total_records: AtomicU64,
}

impl UndoSlabBank {
    /// Creates a bank with `worker_count` lanes (`1..=4096`), default OS-page-derived segment
    /// sizing, and an internal capped byte budget.
    pub fn new(worker_count: usize, budget_bytes: u64) -> Result<Self> {
        Self::with_config(UndoSlabConfig {
            worker_count,
            segment_bytes: default_segment_bytes(),
            budget_bytes,
        })
    }

    /// Creates a bank with explicit worker count, segment size, and capped byte budget.
    pub fn with_config(config: UndoSlabConfig) -> Result<Self> {
        Self::build(
            config.worker_count,
            config.segment_bytes,
            BudgetBacking::capped(config.budget_bytes),
            None,
        )
    }

    /// Creates a bank charging all allocated segment buffers to a shared [`Source`].
    pub fn with_source(
        worker_count: usize,
        segment_bytes: usize,
        source: Arc<dyn Source>,
    ) -> Result<Self> {
        Self::build(
            worker_count,
            segment_bytes,
            BudgetBacking::shared(source),
            None,
        )
    }

    /// Creates a bank charging allocated segment buffers to a shared [`Source`] and coupling
    /// segment seal/drop lifecycle with store-wide [`UndoSlabCounters`].
    pub fn with_source_and_counters(
        worker_count: usize,
        segment_bytes: usize,
        source: Arc<dyn Source>,
        counters: Arc<UndoSlabCounters>,
    ) -> Result<Self> {
        Self::build(
            worker_count,
            segment_bytes,
            BudgetBacking::shared(source),
            Some(counters),
        )
    }

    fn build(
        worker_count: usize,
        segment_bytes: usize,
        budget: BudgetBacking,
        counters: Option<Arc<UndoSlabCounters>>,
    ) -> Result<Self> {
        let max_workers = usize::from(VersionHandle::MAX_WORKERS);
        if worker_count == 0 || worker_count > max_workers {
            return Err(LimboError::InvalidArgument(format!(
                "undo slab worker_count must be in 1..={max_workers}, got {worker_count}"
            )));
        }
        let min_seg = SEGMENT_HEADER_BYTES
            .checked_add(RECORD_HEADER_BYTES)
            .ok_or(LimboError::IntegerOverflow)?;
        if segment_bytes < min_seg || u32::try_from(segment_bytes).is_err() {
            return Err(LimboError::InvalidArgument(format!(
                "undo slab segment_bytes must be in {min_seg}..={}, got {segment_bytes}",
                u32::MAX
            )));
        }
        let aligned_segment_bytes = align_up_word(segment_bytes).map_err(|_| {
            LimboError::InvalidArgument(format!(
                "undo slab segment_bytes {segment_bytes} overflows 8-byte alignment"
            ))
        })?;
        if u32::try_from(aligned_segment_bytes).is_err() {
            return Err(LimboError::InvalidArgument(format!(
                "undo slab aligned segment_bytes {aligned_segment_bytes} exceeds u32::MAX"
            )));
        }
        let mut workers = Vec::new();
        workers
            .try_reserve_exact(worker_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        workers.resize_with(worker_count, WorkerLane::new);
        Ok(Self {
            workers: workers.into_boxed_slice(),
            segment_bytes: aligned_segment_bytes,
            budget: Arc::new(budget),
            counters,
            live_segments: AtomicUsize::new(0),
            total_records: AtomicU64::new(0),
        })
    }

    /// Acquires exclusive write ownership of `worker_id`'s lane without blocking (`try_lock`).
    /// Returns [`LimboError::Busy`] if another caller currently owns the same lane.
    pub fn acquire_worker(&self, worker_id: u16) -> Result<WorkerSlab<'_>> {
        let lane = self
            .workers
            .get(usize::from(worker_id))
            .ok_or_else(|| LimboError::InvalidArgument("worker_id out of range".into()))?;
        let state = lane.writer.try_lock().ok_or(LimboError::Busy)?;
        Ok(WorkerSlab {
            bank: self,
            lane,
            worker_id,
            state,
        })
    }

    /// Convenience single-record append acquiring and releasing `worker_id`'s lane non-blockingly.
    pub fn append(
        &self,
        worker_id: u16,
        commit_ts: u64,
        prev: VersionHandle,
        flags: u8,
        payload: &[u8],
    ) -> Result<VersionHandle> {
        let mut worker = self.acquire_worker(worker_id)?;
        worker.append(commit_ts, prev, flags, payload)
    }

    /// Thread-affine routed append: tries the thread's preferred lane non-blockingly first,
    /// probes remaining lanes on oversubscription, and falls back to OS-parked locking on the
    /// preferred lane with zero global bank lock.
    pub fn append_routed(
        &self,
        lane_hint: usize,
        commit_ts: u64,
        prev: VersionHandle,
        flags: u8,
        payload: &[u8],
        known_pusher_end_ts: u64,
    ) -> Result<VersionHandle> {
        let len = self.workers.len();
        let start = lane_hint.checked_rem(len).unwrap_or(0);
        let spec = AppendSpec {
            commit_ts,
            prev,
            flags,
            payload,
            known_pusher_end_ts,
        };
        for offset in 0..len {
            let raw = start.saturating_add(offset);
            let idx = if raw >= len {
                raw.saturating_sub(len)
            } else {
                raw
            };
            let Some(lane) = self.workers.get(idx) else {
                continue;
            };
            if let Some(mut state) = lane.writer.try_lock() {
                let worker_id = u16::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
                return self.append_in_lane(lane, &mut state, worker_id, spec);
            }
        }
        let lane = self
            .workers
            .get(start)
            .ok_or_else(|| LimboError::InvalidArgument("worker lane out of range".into()))?;
        let mut state = lane.writer.lock();
        let worker_id = u16::try_from(start).map_err(|_| LimboError::IntegerOverflow)?;
        self.append_in_lane(lane, &mut state, worker_id, spec)
    }

    fn append_in_lane(
        &self,
        lane: &WorkerLane,
        state: &mut LaneWriterState,
        worker_id: u16,
        spec: AppendSpec<'_>,
    ) -> Result<VersionHandle> {
        let AppendSpec {
            commit_ts,
            prev,
            flags,
            payload,
            known_pusher_end_ts,
        } = spec;
        if flags & !UNDO_FLAGS_VALID_MASK != 0 {
            return Err(LimboError::InvalidArgument(
                "undo record contains unknown flag bits".into(),
            ));
        }
        let payload_len_u32 = u32::try_from(payload.len()).map_err(|_| LimboError::TooBig)?;
        let raw_record_len = RECORD_HEADER_BYTES
            .checked_add(payload.len())
            .ok_or(LimboError::TooBig)?;
        let aligned_record_len = align_up_word(raw_record_len)?;
        let min_needed_active = SEGMENT_HEADER_BYTES
            .checked_add(aligned_record_len)
            .ok_or(LimboError::TooBig)?;
        let _ = u32::try_from(min_needed_active).map_err(|_| LimboError::TooBig)?;

        if min_needed_active > self.segment_bytes {
            return self.append_overflow_locked(lane, state, worker_id, payload_len_u32, spec);
        }

        let reuse = match state.active_segment.as_ref() {
            Some(seg) => {
                let committed = seg.committed_len.load(Ordering::Relaxed);
                match committed.checked_add(aligned_record_len) {
                    Some(end) if end <= seg.storage.capacity() => {
                        Some((state.active_segment_id, committed, end))
                    }
                    _ => {
                        if let Some(old) = state.active_segment.take() {
                            old.seal();
                        }
                        state.active_segment_id = NO_SEGMENT;
                        None
                    }
                }
            }
            None => None,
        };

        let (seg_id, offset, end) = match reuse {
            Some(found) => found,
            None => {
                let new_seg_id = self.open_active_segment_locked(lane, state, worker_id)?;
                let end = SEGMENT_HEADER_BYTES
                    .checked_add(aligned_record_len)
                    .ok_or(LimboError::TooBig)?;
                (new_seg_id, SEGMENT_HEADER_BYTES, end)
            }
        };

        let seg = state
            .active_segment
            .as_deref()
            .ok_or_else(|| corrupt("active segment missing after open"))?;
        let offset_u32 = u32::try_from(offset).map_err(|_| LimboError::TooBig)?;
        let handle = VersionHandle::pack(worker_id, seg_id, offset_u32)?;
        let prev_raw = prev.to_raw();
        let header_tag = compute_header_tag(flags, payload_len_u32, commit_ts, prev_raw);
        let w0 = u64::from(RECORD_MAGIC) | u64::from(flags).wrapping_shl(32);
        let w1 = u64::from(payload_len_u32) | u64::from(header_tag).wrapping_shl(32);

        match &seg.storage {
            SegmentStorage::Active(words) => {
                let word_start = words_for_aligned(offset);
                let payload_word_start = word_start
                    .checked_add(RECORD_HEADER_WORDS)
                    .ok_or(LimboError::TooBig)?;
                let word_end = words_for_aligned(end);

                let hdr_dst = words
                    .get(word_start..payload_word_start)
                    .ok_or_else(|| corrupt("active header word destination out of bounds"))?;
                if let Some(slot) = hdr_dst.first() {
                    slot.store(w0, Ordering::Relaxed);
                }
                if let Some(slot) = hdr_dst.get(1) {
                    slot.store(w1, Ordering::Relaxed);
                }
                if let Some(slot) = hdr_dst.get(2) {
                    slot.store(commit_ts, Ordering::Relaxed);
                }
                if let Some(slot) = hdr_dst.get(3) {
                    slot.store(prev_raw, Ordering::Relaxed);
                }

                let payload_dst = words
                    .get(payload_word_start..word_end)
                    .ok_or_else(|| corrupt("active payload word destination out of bounds"))?;
                let (chunks, rem) = payload.as_chunks::<WORD_BYTES>();
                let mut dst_iter = payload_dst.iter();
                for arr in chunks {
                    if let Some(dst) = dst_iter.next() {
                        dst.store(u64::from_le_bytes(*arr), Ordering::Relaxed);
                    }
                }
                if !rem.is_empty() {
                    let mut tail = [0u8; WORD_BYTES];
                    if let Some(prefix) = tail.get_mut(..rem.len()) {
                        prefix.copy_from_slice(rem);
                    }
                    if let Some(dst) = dst_iter.next() {
                        dst.store(u64::from_le_bytes(tail), Ordering::Relaxed);
                    }
                }
            }
            SegmentStorage::Sealed(_) => {
                return Err(corrupt("active segment unexpectedly sealed"));
            }
        }

        // Update timestamp metadata and counters before the Release publish fence.
        seg.min_commit_ts.fetch_min(commit_ts, Ordering::Relaxed);
        seg.max_commit_ts.fetch_max(commit_ts, Ordering::Relaxed);
        if known_pusher_end_ts > 0 {
            seg.min_end_ts
                .fetch_max(known_pusher_end_ts, Ordering::Relaxed);
        }
        seg.record_count.fetch_add(1, Ordering::Relaxed);
        self.total_records.fetch_add(1, Ordering::Relaxed);
        seg.committed_len.store(end, Ordering::Release);

        Ok(handle)
    }

    fn open_active_segment_locked(
        &self,
        lane: &WorkerLane,
        state: &mut LaneWriterState,
        worker_id: u16,
    ) -> Result<u32> {
        let seg_id = state.next_segment_id;
        if seg_id >= VersionHandle::MAX_SEGMENTS {
            return Err(LimboError::IntegerOverflow);
        }
        let seg_bytes_u64 =
            u64::try_from(self.segment_bytes).map_err(|_| LimboError::IntegerOverflow)?;
        let word_count = words_for_aligned(self.segment_bytes);
        self.budget.take("undo slab segment", seg_bytes_u64)?;

        let mut buf = Vec::new();
        if buf.try_reserve_exact(word_count).is_err() {
            self.budget.give(seg_bytes_u64);
            return Err(LimboError::OutOfMemory);
        }
        buf.resize_with(word_count, || AtomicU64::new(0));
        let seg_hdr = u64::from_le_bytes(encode_segment_header(worker_id, 0));
        if let Some(first) = buf.first() {
            first.store(seg_hdr, Ordering::Relaxed);
        }

        // From this point on, `Segment::drop` owns refunding `seg_bytes_u64` and `active_bytes`.
        let seg_arc = std::sync::Arc::new(Segment::new_active(
            buf.into_boxed_slice(),
            Arc::clone(&self.budget),
            self.counters.clone(),
        ));
        lane.publish_locked(state, seg_id, std::sync::Arc::clone(&seg_arc))?;

        let next_id = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        state.next_segment_id = next_id;
        state.active_segment_id = seg_id;
        state.active_segment = Some(seg_arc);
        self.live_segments.fetch_add(1, Ordering::AcqRel);
        Ok(seg_id)
    }

    fn append_overflow_locked(
        &self,
        lane: &WorkerLane,
        state: &mut LaneWriterState,
        worker_id: u16,
        payload_len_u32: u32,
        spec: AppendSpec<'_>,
    ) -> Result<VersionHandle> {
        let AppendSpec {
            commit_ts,
            prev,
            flags,
            payload,
            known_pusher_end_ts,
        } = spec;
        let seg_id = state.next_segment_id;
        if seg_id >= VersionHandle::MAX_SEGMENTS {
            return Err(LimboError::IntegerOverflow);
        }
        let total_bytes = SEGMENT_HEADER_BYTES
            .checked_add(RECORD_HEADER_BYTES)
            .and_then(|n| n.checked_add(payload.len()))
            .ok_or(LimboError::TooBig)?;
        let total_bytes_u64 =
            u64::try_from(total_bytes).map_err(|_| LimboError::IntegerOverflow)?;
        let offset_u32 =
            u32::try_from(SEGMENT_HEADER_BYTES).map_err(|_| LimboError::IntegerOverflow)?;
        let handle = VersionHandle::pack(worker_id, seg_id, offset_u32)?;

        self.budget
            .take("undo slab overflow segment", total_bytes_u64)?;

        let mut buf = Vec::new();
        if buf.try_reserve_exact(total_bytes).is_err() {
            self.budget.give(total_bytes_u64);
            return Err(LimboError::OutOfMemory);
        }
        buf.extend_from_slice(&encode_segment_header(worker_id, SEG_FLAG_OVERFLOW));
        buf.extend_from_slice(&encode_record_header(
            flags,
            payload_len_u32,
            commit_ts,
            prev,
        ));
        buf.extend_from_slice(payload);

        let seal_epoch = self.counters.as_ref().map(|c| c.advance_writer_epoch());
        let segment = std::sync::Arc::new(Segment::new_sealed(
            buf.into_boxed_slice(),
            SealedInit {
                min_commit_ts: commit_ts,
                max_commit_ts: commit_ts,
                record_count: 1,
                seal_epoch,
                min_end_ts: known_pusher_end_ts,
            },
            Arc::clone(&self.budget),
            self.counters.clone(),
        ));
        lane.publish_locked(state, seg_id, segment)?;

        let next_id = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        state.next_segment_id = next_id;
        self.live_segments.fetch_add(1, Ordering::AcqRel);
        self.total_records.fetch_add(1, Ordering::AcqRel);
        Ok(handle)
    }

    /// Wait-free callback-scoped decode of `handle` into a zero-copy [`BorrowedUndoDelta`] with
    /// zero locks, zero `Arc` refcount bouncing, and zero heap allocations.
    #[inline]
    pub fn with_get<R>(
        &self,
        handle: VersionHandle,
        f: impl FnOnce(BorrowedUndoDelta<'_>) -> Result<R>,
    ) -> Result<R> {
        let (worker, segment, offset) = handle
            .unpack()
            .ok_or_else(|| corrupt("cannot read VersionHandle::NONE"))?;
        let lane = self
            .workers
            .get(worker)
            .ok_or_else(|| corrupt("VersionHandle worker out of range"))?;
        let seg_id = u32::try_from(segment)
            .map_err(|_| corrupt("VersionHandle segment exceeds u32 range"))?;
        let guard = lane
            .load_segment(seg_id)
            .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
        let seg = guard
            .as_ref()
            .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
        let delta = seg.decode_at(offset)?;
        f(delta)
    }

    /// Decodes `handle` into a wait-free guard-pinned [`UndoDeltaGuard`] with zero locks and zero
    /// heap allocations.
    #[inline]
    pub fn get(&self, handle: VersionHandle) -> Result<UndoDeltaGuard> {
        let (worker, segment, offset) = handle
            .unpack()
            .ok_or_else(|| corrupt("cannot read VersionHandle::NONE"))?;
        let lane = self
            .workers
            .get(worker)
            .ok_or_else(|| corrupt("VersionHandle worker out of range"))?;
        let seg_id = u32::try_from(segment)
            .map_err(|_| corrupt("VersionHandle segment exceeds u32 range"))?;
        let guard = lane
            .load_segment(seg_id)
            .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
        let decoded = {
            let seg = guard
                .as_ref()
                .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
            seg.decode_header_and_bounds(offset)?
        };
        let payload = match decoded.payload {
            DecodedPayloadBounds::Sealed { start, end } => {
                UndoPayload::Sealed(SealedUndoPayload { guard, start, end })
            }
            DecodedPayloadBounds::Active {
                word_start,
                word_end,
                byte_len,
            } => UndoPayload::Active(ActiveUndoPayload {
                guard,
                word_start,
                word_end,
                byte_len,
            }),
        };
        Ok(UndoDeltaGuard {
            commit_ts: decoded.commit_ts,
            prev: decoded.prev,
            flags: decoded.flags,
            payload,
        })
    }

    /// Wait-free callback-scoped version chain walk returning the newest [`BorrowedUndoDelta`]
    /// with `commit_ts <= snap_ts` (or `None` if absent at `snap_ts`).
    pub fn with_resolved_as_of<R>(
        &self,
        head: VersionHandle,
        snap_ts: u64,
        f: impl FnOnce(Option<BorrowedUndoDelta<'_>>) -> Result<R>,
    ) -> Result<R> {
        if head.is_none() {
            return f(None);
        }
        let max_steps = self.total_records.load(Ordering::Acquire);
        let mut steps = 0u64;
        let mut cur = head;
        let mut prev_seen_ts = u64::MAX;

        while cur.is_some() {
            if steps >= max_steps {
                return Err(corrupt("undo version chain cycle detected"));
            }
            let (worker, segment, offset) = cur
                .unpack()
                .ok_or_else(|| corrupt("cannot read VersionHandle::NONE"))?;
            let lane = self
                .workers
                .get(worker)
                .ok_or_else(|| corrupt("VersionHandle worker out of range"))?;
            let seg_id = u32::try_from(segment)
                .map_err(|_| corrupt("VersionHandle segment exceeds u32 range"))?;
            let guard = lane
                .load_segment(seg_id)
                .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
            let seg = guard
                .as_ref()
                .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
            let delta = seg.decode_at(offset)?;
            if steps > 0 && delta.commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if delta.commit_ts <= snap_ts {
                return f(Some(delta));
            }
            if delta.prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            prev_seen_ts = delta.commit_ts;
            cur = delta.prev;
            steps = steps.saturating_add(1);
        }
        f(None)
    }

    /// Iteratively walks the version chain starting at `head` (newest-first) and returns the
    /// newest [`UndoDeltaGuard`] with `commit_ts <= snap_ts`, or `None` if the row did not yet
    /// exist at `snap_ts`.
    ///
    /// Bounded strictly by live record count (`CLAUDE.md §2, §11`) so cycles and corrupted links
    /// always return [`LimboError::Corrupt`] without recursing or looping forever.
    pub fn resolve_as_of(
        &self,
        head: VersionHandle,
        snap_ts: u64,
    ) -> Result<Option<UndoDeltaGuard>> {
        if head.is_none() {
            return Ok(None);
        }
        let max_steps = self.total_records.load(Ordering::Acquire);
        let mut steps = 0u64;
        let mut cur = head;
        let mut prev_seen_ts = u64::MAX;

        while cur.is_some() {
            if steps >= max_steps {
                return Err(corrupt("undo version chain cycle detected"));
            }
            let delta = self.get(cur)?;
            if steps > 0 && delta.commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if delta.commit_ts <= snap_ts {
                return Ok(Some(delta));
            }
            if delta.prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            prev_seen_ts = delta.commit_ts;
            cur = delta.prev;
            steps = steps.saturating_add(1);
        }
        Ok(None)
    }

    /// Walks the entire version chain starting at `head`, verifying zero dangling handles, zero
    /// cycles, and monotonic timestamps, returning the chain length.
    pub fn validate_chain(&self, head: VersionHandle) -> Result<usize> {
        let max_steps = self.total_records.load(Ordering::Acquire);
        let mut steps = 0u64;
        let mut cur = head;
        let mut prev_seen_ts = u64::MAX;

        while cur.is_some() {
            if steps >= max_steps {
                return Err(corrupt("undo version chain cycle detected"));
            }
            let (commit_ts, prev) = self.with_get(cur, |d| Ok((d.commit_ts, d.prev)))?;
            if steps > 0 && commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            prev_seen_ts = commit_ts;
            cur = prev;
            steps = steps.saturating_add(1);
        }
        usize::try_from(steps).map_err(|_| LimboError::IntegerOverflow)
    }

    /// Marks the segment named by `handle` as requiring exact reachability scanning (used when an
    /// orphaned `Writer::Aborted` head is adopted by a newer transaction).
    pub fn mark_segment_must_scan(&self, handle: VersionHandle) {
        let Some((worker, segment, _)) = handle.unpack() else {
            return;
        };
        let Some(lane) = self.workers.get(worker) else {
            return;
        };
        let Ok(seg_id) = u32::try_from(segment) else {
            return;
        };
        if let Some(guard) = lane.load_segment(seg_id) {
            if let Some(seg) = guard.as_ref() {
                seg.mark_must_scan();
            }
        }
    }

    /// Drops an unlinked segment, freeing its backing buffer before refunding its exact charge
    /// to `budget` and `counters` (`CLAUDE.md §2`).
    fn release_unlinked_segment(&self, segment: std::sync::Arc<Segment>) -> (u64, u64) {
        let cap = segment.capacity_bytes();
        let was_sealed = segment.is_sealed();
        let recs = u64::from(segment.record_count.load(Ordering::Acquire));
        let refund = segment.claim_charge();
        drop(segment);
        if refund {
            if let Some(ref c) = self.counters {
                if was_sealed {
                    c.sub_sealed(cap);
                } else {
                    c.sub_active(cap);
                }
            }
            self.budget.give(cap);
        }
        self.live_segments.fetch_sub(1, Ordering::AcqRel);
        self.total_records.fetch_sub(recs, Ordering::AcqRel);
        (cap, recs)
    }

    /// Sound O(segments) sealed-segment reclamation (`all_pushers_ended_ts <= low_watermark`):
    /// latches `all_pushers_ended_ts` for any sealed segment whose `seal_epoch <
    /// min_active_writer_gen` (once `allow_latch_and_drop` confirms zero concurrent orphan
    /// aborts), drops every sealed segment whose `all_pushers_ended_ts <= low_watermark` in O(1)
    /// without walking live heads, and reports whether any non-active sealed segment still remains
    /// for fallback reachability scanning.
    pub fn reclaim_sealed_by_watermark(
        &self,
        min_active_writer_gen: u64,
        current_max_commit_ts: u64,
        low_watermark: u64,
        allow_latch_and_drop: bool,
    ) -> (ReclaimStats, bool) {
        let mut stats = ReclaimStats::default();
        let mut has_remaining_sealed = false;

        for lane in &self.workers {
            let mut state = lane.writer.lock();
            let active_id = state.active_segment_id;
            let mut at = state.first_live;
            while at != NO_SEGMENT {
                let id = at;
                let (next_id, can_drop, is_non_active_sealed) = {
                    let Some(guard) = lane.load_segment(id) else {
                        break;
                    };
                    let Some(seg) = guard.as_ref() else {
                        break;
                    };
                    let next = seg.next_live.load(Ordering::Acquire);
                    if id == active_id || !seg.is_sealed() {
                        (next, false, false)
                    } else if seg.must_scan.load(Ordering::Acquire) {
                        (next, false, true)
                    } else {
                        let drop_now = match seg.reclaim_state() {
                            ReclaimState::Active | ReclaimState::MustScan => false,
                            ReclaimState::SealedPending(seal_epoch) => {
                                if allow_latch_and_drop && min_active_writer_gen > seal_epoch {
                                    seg.try_latch_pushers_ended(seal_epoch, current_max_commit_ts)
                                        .is_some_and(|ended_ts| ended_ts <= low_watermark)
                                } else {
                                    false
                                }
                            }
                            ReclaimState::AllPushersEnded(ended_ts) => {
                                allow_latch_and_drop && ended_ts <= low_watermark
                            }
                        };
                        (next, drop_now, true)
                    }
                };
                at = next_id;
                if can_drop {
                    if let Some(removed) = lane.take_segment_locked(&mut state, id) {
                        let (cap, recs) = self.release_unlinked_segment(removed);
                        stats.segments_reclaimed = stats.segments_reclaimed.saturating_add(1);
                        stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(cap);
                        stats.records_reclaimed = stats.records_reclaimed.saturating_add(recs);
                    }
                } else if is_non_active_sealed {
                    has_remaining_sealed = true;
                }
            }
        }

        (stats, has_remaining_sealed)
    }

    /// Reclaims every segment whose `max_commit_ts <= low_watermark` in O(1) per segment,
    /// dropping its backing buffer and returning its exact bytes to the memory budget.
    pub fn reclaim(&mut self, low_watermark: u64) -> ReclaimStats {
        let mut guards = self.lock_all_lanes();
        self.drop_segments_locked(&mut guards, |_, _, segment| {
            segment.max_commit_ts.load(Ordering::Acquire) <= low_watermark
        })
    }

    fn lock_all_lanes(&self) -> Vec<MutexGuard<'_, LaneWriterState>> {
        self.workers.iter().map(|l| l.writer.lock()).collect()
    }

    /// Drops every live segment `dead` picks while all lanes are locked in ascending order.
    fn drop_segments_locked(
        &self,
        lane_states: &mut [MutexGuard<'_, LaneWriterState>],
        dead: impl Fn(usize, u32, &Segment) -> bool,
    ) -> ReclaimStats {
        let mut stats = ReclaimStats::default();
        for (w_idx, (lane, state)) in self.workers.iter().zip(lane_states.iter_mut()).enumerate() {
            let mut at = state.first_live;
            while at != NO_SEGMENT {
                let id = at;
                let (next_id, should_drop) = {
                    let Some(guard) = lane.load_segment(id) else {
                        break;
                    };
                    let Some(segment) = guard.as_ref() else {
                        break;
                    };
                    (
                        segment.next_live.load(Ordering::Acquire),
                        dead(w_idx, id, segment),
                    )
                };
                at = next_id;
                if !should_drop {
                    continue;
                }
                let Some(segment) = lane.take_segment_locked(state, id) else {
                    continue;
                };
                let (cap, recs) = self.release_unlinked_segment(segment);
                stats.segments_reclaimed = stats.segments_reclaimed.saturating_add(1);
                stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(cap);
                stats.records_reclaimed = stats.records_reclaimed.saturating_add(recs);
            }
        }
        stats
    }

    /// Steam interval compaction (Alhomssi & Leis PVLDB 2023): copies only the latest version
    /// visible to each distinct snapshot interval in `open_snaps` into fresh sealed compacted
    /// segments, rewrites `heads` in place, and reclaims all pre-compaction segments.
    ///
    /// Atomic on error: if any handle in `heads` is corrupt or if the memory budget cannot hold
    /// the compacted segments alongside pre-compaction segments during migration, all input
    /// `heads` and segments remain untouched.
    pub fn compact_for_snapshots(
        &mut self,
        open_snaps: &[u64],
        heads: &mut [VersionHandle],
    ) -> Result<CompactionStats> {
        let mut lane_states = self.lock_all_lanes();
        let mut snaps = Vec::new();
        snaps
            .try_reserve_exact(open_snaps.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        snaps.extend_from_slice(open_snaps);
        snaps.sort_unstable();
        snaps.dedup();

        let mut planned_chains: Vec<(u16, Vec<PlannedRecord>)> = Vec::new();
        planned_chains
            .try_reserve_exact(heads.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut total_kept = 0u64;

        for &head in heads.iter() {
            if head.is_none() {
                planned_chains.push((0, Vec::new()));
                continue;
            }
            let (worker_usize, _, _) = head
                .unpack()
                .ok_or_else(|| corrupt("invalid head handle during compaction"))?;
            let worker_id = u16::try_from(worker_usize)
                .map_err(|_| corrupt("head worker_id exceeds u16 during compaction"))?;
            if worker_usize >= self.workers.len() {
                return Err(corrupt("head worker_id out of range during compaction"));
            }
            let kept = self.plan_chain_for_snapshots(head, &snaps)?;
            let kept_u64 = u64::try_from(kept.len()).map_err(|_| LimboError::IntegerOverflow)?;
            total_kept = total_kept
                .checked_add(kept_u64)
                .ok_or(LimboError::IntegerOverflow)?;
            planned_chains.push((worker_id, kept));
        }

        let old_next = Self::next_segment_ids_locked(&lane_states)?;
        let pre_total_records = self.total_records.load(Ordering::Acquire);

        if total_kept == 0 {
            for head in heads.iter_mut() {
                *head = VersionHandle::NONE;
            }
            let dropped = self.drop_segments_before_locked(&mut lane_states, &old_next);
            return Ok(CompactionStats {
                segments_reclaimed: dropped.segments_reclaimed,
                bytes_reclaimed: dropped.bytes_reclaimed,
                records_kept: 0,
                records_dropped: pre_total_records,
                compacted_segments: 0,
            });
        }

        let (chunk_plans, new_heads, total_new_bytes) =
            self.build_compaction_chunks(&planned_chains, &old_next)?;

        // Pre-allocate destination segment slots before charging budget so publishing cannot OOM.
        for plan in &chunk_plans {
            let lane = self
                .workers
                .get(usize::from(plan.worker_id))
                .ok_or_else(|| corrupt("compacted worker lane missing"))?;
            let _ = lane.ensure_slot(plan.seg_id)?;
        }

        self.budget
            .take("undo slab compacted segments", total_new_bytes)?;
        let mut unowned_bytes = total_new_bytes;

        let materialized = match self.materialize_compacted_chunks(&chunk_plans, &mut unowned_bytes)
        {
            Ok(chunks) => chunks,
            Err(e) => {
                self.budget.give(unowned_bytes);
                return Err(e);
            }
        };

        let compacted_segments = materialized.len();
        for (worker_id, seg_id, segment) in materialized {
            let w_idx = usize::from(worker_id);
            let lane = self
                .workers
                .get(w_idx)
                .ok_or_else(|| corrupt("compacted worker lane missing"))?;
            let state = lane_states
                .get_mut(w_idx)
                .ok_or_else(|| corrupt("compacted lane state missing"))?;
            lane.publish_locked(state, seg_id, segment)?;
            let next_after = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            state.next_segment_id = state.next_segment_id.max(next_after);
            self.live_segments.fetch_add(1, Ordering::AcqRel);
        }
        self.total_records.fetch_add(total_kept, Ordering::AcqRel);

        heads.copy_from_slice(&new_heads);
        let dropped = self.drop_segments_before_locked(&mut lane_states, &old_next);

        Ok(CompactionStats {
            segments_reclaimed: dropped.segments_reclaimed,
            bytes_reclaimed: dropped.bytes_reclaimed,
            records_kept: total_kept,
            records_dropped: pre_total_records.saturating_sub(total_kept),
            compacted_segments,
        })
    }

    fn plan_chain_for_snapshots(
        &self,
        head: VersionHandle,
        sorted_snaps: &[u64],
    ) -> Result<Vec<PlannedRecord>> {
        let max_steps = self.total_records.load(Ordering::Acquire);
        let mut steps = 0u64;
        let mut cur = head;
        let mut prev_seen_ts = u64::MAX;
        let mut snap_idx = sorted_snaps.len();
        let mut kept = Vec::new();

        while cur.is_some() {
            if steps >= max_steps {
                return Err(corrupt("undo version chain cycle detected"));
            }
            let (commit_ts, prev, flags, payload_len) =
                self.with_get(cur, |d| Ok((d.commit_ts, d.prev, d.flags, d.payload.len())))?;
            if steps > 0 && commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }

            let mut satisfied = false;
            while snap_idx > 0 {
                let probe_idx = snap_idx.saturating_sub(1);
                let Some(&snap_ts) = sorted_snaps.get(probe_idx) else {
                    break;
                };
                if snap_ts >= commit_ts {
                    snap_idx = probe_idx;
                    satisfied = true;
                } else {
                    break;
                }
            }

            if satisfied {
                let payload_len_u32 = u32::try_from(payload_len).map_err(|_| LimboError::TooBig)?;
                kept.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                kept.push(PlannedRecord {
                    src_handle: cur,
                    commit_ts,
                    flags,
                    payload_len_u32,
                });
            }

            prev_seen_ts = commit_ts;
            cur = prev;
            steps = steps.saturating_add(1);
        }

        Ok(kept)
    }

    fn build_compaction_chunks(
        &self,
        planned_chains: &[(u16, Vec<PlannedRecord>)],
        old_next: &[u32],
    ) -> Result<(Vec<ChunkPlan>, Vec<VersionHandle>, u64)> {
        let mut next_seg_per_worker: Vec<u32> = Vec::new();
        next_seg_per_worker
            .try_reserve_exact(self.workers.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        next_seg_per_worker.extend_from_slice(old_next);

        let mut open_chunk_idx: Vec<Option<usize>> = Vec::new();
        open_chunk_idx
            .try_reserve_exact(self.workers.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        open_chunk_idx.resize(self.workers.len(), None);

        let mut chunks: Vec<ChunkPlan> = Vec::new();
        let mut new_heads: Vec<VersionHandle> = Vec::new();
        new_heads
            .try_reserve_exact(planned_chains.len())
            .map_err(|_| LimboError::OutOfMemory)?;

        for (worker_id, chain_newest_first) in planned_chains {
            if chain_newest_first.is_empty() {
                new_heads.push(VersionHandle::NONE);
                continue;
            }
            let w_idx = usize::from(*worker_id);
            let mut new_prev = VersionHandle::NONE;

            // Emit oldest-to-newest so each record's compacted `prev` handle is already assigned.
            for rec in chain_newest_first.iter().rev() {
                let payload_len = usize::try_from(rec.payload_len_u32)
                    .map_err(|_| LimboError::IntegerOverflow)?;
                let rec_bytes = RECORD_HEADER_BYTES
                    .checked_add(payload_len)
                    .ok_or(LimboError::TooBig)?;
                let min_seg_bytes = SEGMENT_HEADER_BYTES
                    .checked_add(rec_bytes)
                    .ok_or(LimboError::TooBig)?;
                let is_overflow = min_seg_bytes > self.segment_bytes;

                let chunk_idx = if is_overflow {
                    let seg_id = allocate_next_seg_id(&mut next_seg_per_worker, w_idx)?;
                    chunks.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                    let idx = chunks.len();
                    chunks.push(ChunkPlan::new(*worker_id, seg_id, true));
                    idx
                } else {
                    let existing = open_chunk_idx
                        .get(w_idx)
                        .copied()
                        .flatten()
                        .and_then(|idx| {
                            let c = chunks.get(idx)?;
                            let next_len = c.byte_len.checked_add(rec_bytes)?;
                            if next_len <= self.segment_bytes {
                                Some(idx)
                            } else {
                                None
                            }
                        });
                    match existing {
                        Some(idx) => idx,
                        None => {
                            let seg_id = allocate_next_seg_id(&mut next_seg_per_worker, w_idx)?;
                            chunks.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                            let idx = chunks.len();
                            chunks.push(ChunkPlan::new(*worker_id, seg_id, false));
                            if let Some(slot) = open_chunk_idx.get_mut(w_idx) {
                                *slot = Some(idx);
                            }
                            idx
                        }
                    }
                };

                let chunk = chunks
                    .get_mut(chunk_idx)
                    .ok_or_else(|| corrupt("chunk plan index out of bounds"))?;
                let offset_u32 = u32::try_from(chunk.byte_len).map_err(|_| LimboError::TooBig)?;
                let handle = VersionHandle::pack(*worker_id, chunk.seg_id, offset_u32)?;
                chunk.byte_len = chunk
                    .byte_len
                    .checked_add(rec_bytes)
                    .ok_or(LimboError::TooBig)?;
                chunk.min_commit_ts = chunk.min_commit_ts.min(rec.commit_ts);
                chunk.max_commit_ts = chunk.max_commit_ts.max(rec.commit_ts);
                chunk
                    .entries
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                chunk.entries.push(ChunkEntry {
                    src_handle: rec.src_handle,
                    new_prev,
                    commit_ts: rec.commit_ts,
                    flags: rec.flags,
                    payload_len_u32: rec.payload_len_u32,
                });
                new_prev = handle;
            }
            new_heads.push(new_prev);
        }

        let mut total_new_bytes = 0u64;
        for chunk in &chunks {
            let chunk_bytes =
                u64::try_from(chunk.byte_len).map_err(|_| LimboError::IntegerOverflow)?;
            total_new_bytes = total_new_bytes
                .checked_add(chunk_bytes)
                .ok_or(LimboError::IntegerOverflow)?;
        }

        Ok((chunks, new_heads, total_new_bytes))
    }

    fn materialize_compacted_chunks(
        &self,
        chunk_plans: &[ChunkPlan],
        unowned_bytes: &mut u64,
    ) -> Result<Vec<(u16, u32, std::sync::Arc<Segment>)>> {
        let mut out = Vec::new();
        out.try_reserve_exact(chunk_plans.len())
            .map_err(|_| LimboError::OutOfMemory)?;

        for plan in chunk_plans {
            let mut buf = Vec::new();
            buf.try_reserve_exact(plan.byte_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            let seg_flags = if plan.is_overflow {
                SEG_FLAG_COMPACTED | SEG_FLAG_OVERFLOW
            } else {
                SEG_FLAG_COMPACTED
            };
            buf.extend_from_slice(&encode_segment_header(plan.worker_id, seg_flags));

            for entry in &plan.entries {
                self.with_get(entry.src_handle, |src| {
                    buf.extend_from_slice(&encode_record_header(
                        entry.flags,
                        entry.payload_len_u32,
                        entry.commit_ts,
                        entry.new_prev,
                    ));
                    src.payload.extend_into(&mut buf);
                    Ok(())
                })?;
            }

            let record_count =
                u32::try_from(plan.entries.len()).map_err(|_| LimboError::IntegerOverflow)?;
            let chunk_bytes = u64::try_from(buf.len()).map_err(|_| LimboError::IntegerOverflow)?;
            // Compacted segments carry surviving records pinned by open snapshots; mark MustScan
            // so future sweeps check reachability rather than dropping on an obsolete seal epoch.
            let segment = std::sync::Arc::new(Segment::new_sealed(
                buf.into_boxed_slice(),
                SealedInit {
                    min_commit_ts: plan.min_commit_ts,
                    max_commit_ts: plan.max_commit_ts,
                    record_count,
                    seal_epoch: None,
                    min_end_ts: 0,
                },
                Arc::clone(&self.budget),
                self.counters.clone(),
            ));
            *unowned_bytes = unowned_bytes.saturating_sub(chunk_bytes);
            out.push((plan.worker_id, plan.seg_id, segment));
        }

        Ok(out)
    }

    fn next_segment_ids_locked(
        lane_states: &[MutexGuard<'_, LaneWriterState>],
    ) -> Result<Vec<u32>> {
        let mut ids = Vec::new();
        ids.try_reserve_exact(lane_states.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        ids.extend(lane_states.iter().map(|s| s.next_segment_id));
        Ok(ids)
    }

    fn drop_segments_before_locked(
        &self,
        lane_states: &mut [MutexGuard<'_, LaneWriterState>],
        next: &[u32],
    ) -> ReclaimStats {
        self.drop_segments_locked(lane_states, |w_idx, id, _| {
            next.get(w_idx).is_some_and(|n| id < *n)
        })
    }

    #[inline]
    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    #[inline]
    pub const fn segment_bytes(&self) -> usize {
        self.segment_bytes
    }

    /// Total segment bytes currently allocated and charged to the memory budget.
    #[inline]
    pub fn allocated_bytes(&self) -> u64 {
        self.budget.held()
    }

    /// Total live segments currently held across all workers.
    #[inline]
    pub fn live_segments(&self) -> usize {
        self.live_segments.load(Ordering::Acquire)
    }

    /// Total live undo records currently stored across all segments.
    #[inline]
    pub fn live_records(&self) -> u64 {
        self.total_records.load(Ordering::Acquire)
    }

    /// Snapshots every currently immutable sealed segment across all worker lanes (including
    /// sealed overflow segments with IDs newer than the active open segment while excluding each
    /// lane's active open generation) into a memory-budgeted [`SealedGcMarkTable`].
    ///
    /// Returns `Ok(None)` with zero allocations when no sealed candidate segments exist, or
    /// `Err(LimboError::MemoryBudget(_))` / `Err(LimboError::OutOfMemory)` without mutating state
    /// if the bounded scratch table cannot be charged or reserved.
    pub fn snapshot_sealed_candidates(&self) -> Result<Option<SealedGcMarkTable>> {
        let mut total_candidates = 0usize;
        for lane in &self.workers {
            let state = lane.writer.lock();
            total_candidates = total_candidates
                .checked_add(lane.count_sealed_locked(&state))
                .ok_or(LimboError::IntegerOverflow)?;
        }
        if total_candidates == 0 {
            return Ok(None);
        }
        let scratch_bytes = total_candidates
            .checked_mul(size_of::<SealedCandidate>())
            .ok_or(LimboError::IntegerOverflow)?;
        let scratch_bytes_u64 =
            u64::try_from(scratch_bytes).map_err(|_| LimboError::IntegerOverflow)?;
        self.budget
            .take("undo sealed gc mark table", scratch_bytes_u64)?;

        let mut candidates = Vec::new();
        if candidates.try_reserve_exact(total_candidates).is_err() {
            self.budget.give(scratch_bytes_u64);
            return Err(LimboError::OutOfMemory);
        }
        for (w_idx, lane) in self.workers.iter().enumerate() {
            let Ok(worker) = u16::try_from(w_idx) else {
                break;
            };
            let room = total_candidates.saturating_sub(candidates.len());
            if room == 0 {
                break;
            }
            let state = lane.writer.lock();
            lane.collect_sealed_locked(&state, worker, room, &mut candidates);
        }
        let unmarked = candidates.len();
        Ok(Some(SealedGcMarkTable {
            candidates,
            unmarked,
            charged_bytes: scratch_bytes_u64,
            budget: Arc::clone(&self.budget),
        }))
    }

    /// Marks every candidate `(worker_id, segment_id)` reachable along `head`'s undo chain in
    /// `marks` without allocating.
    pub fn mark_chain_segments(
        &self,
        head: VersionHandle,
        marks: &mut SealedGcMarkTable,
    ) -> Result<()> {
        self.mark_chain_segments_as_of(head, None, marks)
    }

    /// Marks every candidate `(worker_id, segment_id)` reachable along `head`'s undo chain up to
    /// and including the first record with `commit_ts <= stop_at_or_below_ts` (if provided).
    /// Records older than that boundary can never be read by any snapshot `>= lwm` and may have
    /// already been reclaimed in O(1) via `all_pushers_ended_ts <= lwm`.
    pub fn mark_chain_segments_as_of(
        &self,
        head: VersionHandle,
        stop_at_or_below_ts: Option<u64>,
        marks: &mut SealedGcMarkTable,
    ) -> Result<()> {
        let max_steps = self.total_records.load(Ordering::Acquire).max(1);
        let mut steps = 0u64;
        let mut cur = head;
        while cur.is_some() {
            if steps >= max_steps {
                return Err(corrupt("undo version chain cycle detected"));
            }
            let (w, seg, _) = cur
                .unpack()
                .ok_or_else(|| corrupt("invalid undo handle while marking live segments"))?;
            if let (Ok(w_u16), Ok(seg_u32)) = (u16::try_from(w), u32::try_from(seg)) {
                marks.mark(w_u16, seg_u32);
            }
            let (commit_ts, prev) = self.with_get(cur, |d| Ok((d.commit_ts, d.prev)))?;
            if stop_at_or_below_ts.is_some_and(|lwm| commit_ts <= lwm) {
                break;
            }
            if prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            cur = prev;
            steps = steps.saturating_add(1);
        }
        Ok(())
    }

    /// Reclaims every snapshotted sealed candidate segment in `marks` not marked reachable without
    /// rewriting surviving chains or holding a global bank lock.
    pub fn drop_unreferenced_sealed_segments(&self, marks: &SealedGcMarkTable) -> (usize, u64) {
        let mut segments_reclaimed = 0usize;
        let mut bytes_reclaimed = 0u64;

        let mut cur_worker: Option<u16> = None;
        let mut cur_guard: Option<MutexGuard<'_, LaneWriterState>> = None;

        for candidate in &marks.candidates {
            if candidate.referenced {
                continue;
            }
            if cur_worker != Some(candidate.worker) {
                drop(cur_guard.take());
                cur_worker = Some(candidate.worker);
                cur_guard = self
                    .workers
                    .get(usize::from(candidate.worker))
                    .map(|l| l.writer.lock());
            }
            let (Some(lane), Some(state)) = (
                self.workers.get(usize::from(candidate.worker)),
                cur_guard.as_mut(),
            ) else {
                continue;
            };
            if candidate.seg_id == state.active_segment_id {
                continue;
            }
            if let Some(seg) = lane.take_segment_locked(state, candidate.seg_id) {
                let (cap, _) = self.release_unlinked_segment(seg);
                segments_reclaimed = segments_reclaimed.saturating_add(1);
                bytes_reclaimed = bytes_reclaimed.saturating_add(cap);
            }
        }

        (segments_reclaimed, bytes_reclaimed)
    }

    /// Returns timestamp bounds and occupancy metadata for `(worker_id, segment_id)` if live.
    pub fn segment_meta(&self, worker_id: u16, segment_id: u32) -> Option<SegmentMeta> {
        let lane = self.workers.get(usize::from(worker_id))?;
        let guard = lane.load_segment(segment_id)?;
        guard.as_ref().map(|s| s.meta())
    }

    /// O(1) active-segment tail pop for an uncommitted detached undo record (used by rollback /
    /// `VTree::restore` on both success and refused-split failure paths).
    ///
    /// - If `handle` is the sole record in its segment (active or single-record overflow), drops
    ///   the segment immediately and returns its full capacity bytes to the memory budget.
    /// - If `handle` sits at the exact tail of an active segment with earlier records preceding
    ///   it, rewinds `committed_len` in place so subsequent appends immediately reuse those bytes.
    /// - Otherwise returns [`PopTailOutcome::NotAtTail`] without mutating state.
    pub fn pop_tail(&self, handle: VersionHandle) -> Result<PopTailOutcome> {
        let Some((worker, segment, offset)) = handle.unpack() else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let Some(lane) = self.workers.get(worker) else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let Ok(seg_id) = u32::try_from(segment) else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let mut state = lane.writer.lock();
        let (record_len, count) = {
            let Some(guard) = lane.load_segment(seg_id) else {
                return Ok(PopTailOutcome::NotAtTail);
            };
            let Some(seg) = guard.as_ref() else {
                return Ok(PopTailOutcome::NotAtTail);
            };
            let committed = seg.committed_len.load(Ordering::Acquire);
            let decoded = seg.decode_header_and_bounds(offset)?;
            let raw_len = match decoded.payload {
                DecodedPayloadBounds::Sealed { start, end } => RECORD_HEADER_BYTES
                    .checked_add(end.saturating_sub(start))
                    .ok_or(LimboError::IntegerOverflow)?,
                DecodedPayloadBounds::Active { byte_len, .. } => align_up_word(
                    RECORD_HEADER_BYTES
                        .checked_add(byte_len)
                        .ok_or(LimboError::IntegerOverflow)?,
                )?,
            };
            let record_end = offset
                .checked_add(raw_len)
                .ok_or(LimboError::IntegerOverflow)?;
            if record_end != committed {
                return Ok(PopTailOutcome::NotAtTail);
            }
            (raw_len, seg.record_count.load(Ordering::Acquire))
        };

        let active_id = state.active_segment_id;
        if count == 1 && offset == SEGMENT_HEADER_BYTES {
            if let Some(removed) = lane.take_segment_locked(&mut state, seg_id) {
                let (cap, _) = self.release_unlinked_segment(removed);
                return Ok(PopTailOutcome::SegmentFreed {
                    bytes_reclaimed: cap,
                });
            }
            return Ok(PopTailOutcome::NotAtTail);
        }
        if seg_id != active_id {
            return Ok(PopTailOutcome::NotAtTail);
        }
        if let Some(seg) = state.active_segment.as_deref() {
            seg.committed_len.store(offset, Ordering::Release);
            seg.record_count.fetch_sub(1, Ordering::AcqRel);
            self.total_records.fetch_sub(1, Ordering::AcqRel);
            return Ok(PopTailOutcome::Rewound {
                bytes_reusable: record_len,
            });
        }
        Ok(PopTailOutcome::NotAtTail)
    }
}

/// One snapshotted sealed candidate segment tracked by [`SealedGcMarkTable`].
#[derive(Clone, Copy, Debug)]
struct SealedCandidate {
    seg_id: u32,
    worker: u16,
    referenced: bool,
}

/// Memory-budgeted bounded mark table for read-only background sealed-segment undo collection.
///
/// Charges its exact heap footprint (`candidates.capacity() * size_of::<SealedCandidate>()`) to
/// the owning [`UndoSlabBank`]'s budget on construction and frees the backing `Vec` BEFORE
/// refunding that charge on drop (`CLAUDE.md §2`).
pub struct SealedGcMarkTable {
    candidates: Vec<SealedCandidate>,
    unmarked: usize,
    charged_bytes: u64,
    budget: Arc<BudgetBacking>,
}

impl SealedGcMarkTable {
    /// Marks `(worker, seg_id)` reachable in `O(log C)` without allocating.
    #[inline]
    pub fn mark(&mut self, worker: u16, seg_id: u32) {
        if let Ok(idx) = self
            .candidates
            .binary_search_by_key(&(worker, seg_id), |c| (c.worker, c.seg_id))
        {
            if let Some(slot) = self.candidates.get_mut(idx) {
                if !slot.referenced {
                    slot.referenced = true;
                    self.unmarked = self.unmarked.saturating_sub(1);
                }
            }
        }
    }

    /// Returns `true` once every snapshotted sealed candidate has been marked reachable.
    #[inline]
    pub const fn all_marked(&self) -> bool {
        self.unmarked == 0
    }

    /// Number of snapshotted sealed candidate segments.
    #[inline]
    pub fn candidate_count(&self) -> usize {
        self.candidates.len()
    }

    /// Exact byte charge currently held against the bank's memory budget for this table.
    #[inline]
    pub const fn charged_bytes(&self) -> u64 {
        self.charged_bytes
    }
}

impl Drop for SealedGcMarkTable {
    fn drop(&mut self) {
        // Free the candidate vector BEFORE refunding its byte charge (`CLAUDE.md §2`).
        let _ = std::mem::take(&mut self.candidates);
        if self.charged_bytes > 0 {
            self.budget.give(self.charged_bytes);
        }
    }
}

/// Outcome of an O(1) tail pop via [`UndoSlabBank::pop_tail`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PopTailOutcome {
    /// Record sat at the tail of an active segment with earlier records; `committed_len` rewound
    /// in place so subsequent appends immediately reuse `bytes_reusable`.
    Rewound { bytes_reusable: usize },
    /// Record was the sole record in its segment (active or overflow); the segment was dropped
    /// and `bytes_reclaimed` immediately refunded to the memory budget.
    SegmentFreed { bytes_reclaimed: u64 },
    /// Record did not sit at the tail of an active segment (or was already reclaimed).
    NotAtTail,
}

/// Per-head specification passed into [`UndoSlabBank::compact_for_per_head_snapshots`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PerHeadCompaction {
    /// Current undo chain head handle; updated in place with the compacted/pruned handle.
    pub head: VersionHandle,
    /// Commit timestamp of the leaf cell (or graveyard tombstone), or `None` when the leaf cell
    /// is owned by an open/aborted transaction (so the newest undo record must stay for restore).
    pub cell_ts: Option<u64>,
    /// Output count of live undo records remaining on this head after pruning/compaction.
    pub kept_count: usize,
}

impl UndoSlabBank {
    /// Per-head Steam interval compaction (`Head::prune` semantics): prunes undo records no open
    /// snapshot needs given each head's own `cell_ts`, drops unreferenced segments FIRST (zero
    /// temporary headroom required), and compacts surviving fragmented/gapped chains into sealed
    /// segments when memory budget permits. Acquires all per-lane writer mutexes in strictly
    /// ascending order `0..N` to prevent deadlock.
    pub fn compact_for_per_head_snapshots(
        &self,
        open_snaps: &[u64],
        visible: u64,
        specs: &mut [PerHeadCompaction],
    ) -> Result<CompactionStats> {
        let mut lane_states = self.lock_all_lanes();
        let mut snaps = Vec::new();
        snaps
            .try_reserve_exact(open_snaps.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        snaps.extend_from_slice(open_snaps);
        snaps.sort_unstable();
        snaps.dedup();
        let lwm = snaps.first().copied().unwrap_or(visible).min(visible);

        let pre_total_records = self.total_records.load(Ordering::Acquire);
        let mut planned_chains: Vec<(u16, Vec<PlannedRecord>)> = Vec::new();
        planned_chains
            .try_reserve_exact(specs.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut exact_suffix_flags: Vec<bool> = Vec::new();
        exact_suffix_flags
            .try_reserve_exact(specs.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut orig_lens: Vec<usize> = Vec::new();
        orig_lens
            .try_reserve_exact(specs.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut referenced_segments: FxHashSet<(usize, u32)> = FxHashSet::default();
        let mut total_kept = 0u64;
        let mut any_non_suffix = false;

        for spec in specs.iter_mut() {
            if spec.head.is_none() {
                spec.kept_count = 0;
                planned_chains.push((0, Vec::new()));
                exact_suffix_flags.push(true);
                orig_lens.push(0);
                continue;
            }
            let (worker_usize, _, _) = spec
                .head
                .unpack()
                .ok_or_else(|| corrupt("invalid head handle during per-head compaction"))?;
            let worker_id = u16::try_from(worker_usize)
                .map_err(|_| corrupt("head worker_id exceeds u16 during compaction"))?;
            if worker_usize >= self.workers.len() {
                return Err(corrupt("head worker_id out of range during compaction"));
            }

            let (chain, kept, is_suffix) =
                self.plan_chain_with_cell_ts(spec.head, spec.cell_ts, &snaps, visible, lwm)?;
            let orig_len = chain.len();
            let kept_len = kept.len();
            let kept_u64 = u64::try_from(kept_len).map_err(|_| LimboError::IntegerOverflow)?;
            total_kept = total_kept
                .checked_add(kept_u64)
                .ok_or(LimboError::IntegerOverflow)?;

            if is_suffix {
                spec.head = kept.first().map_or(VersionHandle::NONE, |r| r.src_handle);
                for rec in &kept {
                    if let Some((w, seg, _)) = rec.src_handle.unpack() {
                        if let Ok(seg_u32) = u32::try_from(seg) {
                            referenced_segments.insert((w, seg_u32));
                        }
                    }
                }
            } else {
                any_non_suffix = true;
                for handle in &chain {
                    if let Some((w, seg, _)) = handle.unpack() {
                        if let Ok(seg_u32) = u32::try_from(seg) {
                            referenced_segments.insert((w, seg_u32));
                        }
                    }
                }
            }
            spec.kept_count = kept_len;
            planned_chains.push((worker_id, kept));
            exact_suffix_flags.push(is_suffix);
            orig_lens.push(orig_len);
        }

        // Phase 1 (zero headroom required): drop every segment no longer referenced by any live
        // head or graveyard handle BEFORE attempting any compacted copy allocation.
        let unreferenced = self.drop_segments_locked(&mut lane_states, |w_idx, id, _| {
            !referenced_segments.contains(&(w_idx, id))
        });
        let mut segments_reclaimed = unreferenced.segments_reclaimed;
        let mut bytes_reclaimed = unreferenced.bytes_reclaimed;

        if total_kept == 0 {
            return Ok(CompactionStats {
                segments_reclaimed,
                bytes_reclaimed,
                records_kept: 0,
                records_dropped: pre_total_records,
                compacted_segments: 0,
            });
        }

        let live_after_phase1 = self.total_records.load(Ordering::Acquire);
        let needs_copy = any_non_suffix || live_after_phase1 > total_kept;
        if !needs_copy {
            for state in lane_states.iter_mut() {
                if let Some(seg) = state.active_segment.take() {
                    seg.seal();
                }
                state.active_segment_id = NO_SEGMENT;
            }
            return Ok(CompactionStats {
                segments_reclaimed,
                bytes_reclaimed,
                records_kept: total_kept,
                records_dropped: pre_total_records.saturating_sub(total_kept),
                compacted_segments: 0,
            });
        }

        let old_next = Self::next_segment_ids_locked(&lane_states)?;

        let (chunk_plans, new_heads, total_new_bytes) =
            self.build_compaction_chunks(&planned_chains, &old_next)?;

        for plan in &chunk_plans {
            let lane = self
                .workers
                .get(usize::from(plan.worker_id))
                .ok_or_else(|| corrupt("compacted worker lane missing"))?;
            let _ = lane.ensure_slot(plan.seg_id)?;
        }

        match self
            .budget
            .take("undo slab compacted segments", total_new_bytes)
        {
            Ok(()) => {}
            Err(LimboError::MemoryBudget(_)) => {
                // Zero temporary headroom for fragment compaction copy right now: every
                // unreferenced segment from Phase 1 is already reclaimed and every spec handle
                // remains 100% valid. Restore accurate physical chain length for any non-suffix
                // spec whose middle records were not yet rewritten.
                for ((spec, &is_suffix), &orig_len) in specs
                    .iter_mut()
                    .zip(exact_suffix_flags.iter())
                    .zip(orig_lens.iter())
                {
                    if !is_suffix {
                        spec.kept_count = orig_len;
                    }
                }
                let remaining = self.total_records.load(Ordering::Acquire);
                return Ok(CompactionStats {
                    segments_reclaimed,
                    bytes_reclaimed,
                    records_kept: remaining,
                    records_dropped: pre_total_records.saturating_sub(remaining),
                    compacted_segments: 0,
                });
            }
            Err(other) => return Err(other),
        }

        let mut unowned_bytes = total_new_bytes;
        let materialized = match self.materialize_compacted_chunks(&chunk_plans, &mut unowned_bytes)
        {
            Ok(chunks) => chunks,
            Err(e) => {
                self.budget.give(unowned_bytes);
                return Err(e);
            }
        };

        let compacted_segments = materialized.len();
        for (worker_id, seg_id, segment) in materialized {
            let w_idx = usize::from(worker_id);
            let lane = self
                .workers
                .get(w_idx)
                .ok_or_else(|| corrupt("compacted worker lane missing"))?;
            let state = lane_states
                .get_mut(w_idx)
                .ok_or_else(|| corrupt("compacted lane state missing"))?;
            lane.publish_locked(state, seg_id, segment)?;
            let next_after = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            state.next_segment_id = state.next_segment_id.max(next_after);
            self.live_segments.fetch_add(1, Ordering::AcqRel);
        }
        self.total_records.fetch_add(total_kept, Ordering::AcqRel);

        for (spec, &new_head) in specs.iter_mut().zip(new_heads.iter()) {
            spec.head = new_head;
        }
        let copied = self.drop_segments_before_locked(&mut lane_states, &old_next);
        segments_reclaimed = segments_reclaimed.saturating_add(copied.segments_reclaimed);
        bytes_reclaimed = bytes_reclaimed.saturating_add(copied.bytes_reclaimed);

        Ok(CompactionStats {
            segments_reclaimed,
            bytes_reclaimed,
            records_kept: total_kept,
            records_dropped: pre_total_records.saturating_sub(total_kept),
            compacted_segments,
        })
    }

    fn plan_chain_with_cell_ts(
        &self,
        head: VersionHandle,
        cell_ts: Option<u64>,
        sorted_snaps: &[u64],
        visible: u64,
        lwm: u64,
    ) -> Result<(Vec<VersionHandle>, Vec<PlannedRecord>, bool)> {
        // When the leaf cell itself is committed at `<= lwm`, every open and future snapshot sees
        // the leaf cell directly and zero older undo records are reachable (and older segments
        // below `lwm` may already have been dropped in O(1) via `all_pushers_ended_ts <= lwm`).
        if cell_ts.is_some_and(|c| c <= lwm) {
            return Ok((Vec::new(), Vec::new(), true));
        }

        let max_steps = self.total_records.load(Ordering::Acquire);
        let mut steps = 0u64;
        let mut cur = head;
        let mut prev_seen_ts = u64::MAX;
        let mut all_handles: Vec<VersionHandle> = Vec::new();
        let mut all_records: Vec<PlannedRecord> = Vec::new();

        while cur.is_some() {
            if steps >= max_steps {
                return Err(corrupt("undo version chain cycle detected"));
            }
            let (commit_ts, prev, flags, payload_len) =
                self.with_get(cur, |d| Ok((d.commit_ts, d.prev, d.flags, d.payload.len())))?;
            if steps > 0 && commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            let payload_len_u32 = u32::try_from(payload_len).map_err(|_| LimboError::TooBig)?;
            all_handles
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            all_records
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            all_handles.push(cur);
            all_records.push(PlannedRecord {
                src_handle: cur,
                commit_ts,
                flags,
                payload_len_u32,
            });
            // Stop at the first record `<= lwm`: no snapshot `>= lwm` can ever traverse past it,
            // and its `prev` may already reference an O(1)-reclaimed segment.
            if commit_ts <= lwm {
                break;
            }
            prev_seen_ts = commit_ts;
            cur = prev;
            steps = steps.saturating_add(1);
        }

        let mut keep: Vec<bool> = Vec::new();
        keep.try_reserve_exact(all_records.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for rec in &all_records {
            keep.push(rec.commit_ts > visible);
        }

        let mut mark = |at: u64| {
            if cell_ts.is_some_and(|c| c <= at) {
                return;
            }
            if let Some(pos) = all_records.iter().position(|r| r.commit_ts <= at) {
                if let Some(slot) = keep.get_mut(pos) {
                    *slot = true;
                }
            }
        };
        for &at in sorted_snaps {
            mark(at);
        }
        mark(visible);
        if cell_ts.is_none() {
            if let Some(first) = keep.first_mut() {
                *first = true;
            }
        }

        let mut kept: Vec<PlannedRecord> = Vec::new();
        let mut first_kept: Option<usize> = None;
        let mut is_suffix = true;
        for (idx, (rec, &stay)) in all_records.into_iter().zip(keep.iter()).enumerate() {
            if stay {
                if first_kept.is_none() {
                    first_kept = Some(idx);
                }
                kept.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                kept.push(rec);
            } else if first_kept.is_some() {
                is_suffix = false;
            }
        }

        Ok((all_handles, kept, is_suffix))
    }
}

#[derive(Clone, Copy)]
struct SealedInit {
    min_commit_ts: u64,
    max_commit_ts: u64,
    record_count: u32,
    seal_epoch: Option<u64>,
    min_end_ts: u64,
}

#[derive(Clone, Copy)]
struct AppendSpec<'a> {
    commit_ts: u64,
    prev: VersionHandle,
    flags: u8,
    payload: &'a [u8],
    known_pusher_end_ts: u64,
}

struct PlannedRecord {
    src_handle: VersionHandle,
    commit_ts: u64,
    flags: u8,
    payload_len_u32: u32,
}

struct ChunkEntry {
    src_handle: VersionHandle,
    new_prev: VersionHandle,
    commit_ts: u64,
    flags: u8,
    payload_len_u32: u32,
}

struct ChunkPlan {
    worker_id: u16,
    seg_id: u32,
    is_overflow: bool,
    byte_len: usize,
    min_commit_ts: u64,
    max_commit_ts: u64,
    entries: Vec<ChunkEntry>,
}

impl ChunkPlan {
    fn new(worker_id: u16, seg_id: u32, is_overflow: bool) -> Self {
        Self {
            worker_id,
            seg_id,
            is_overflow,
            byte_len: SEGMENT_HEADER_BYTES,
            min_commit_ts: u64::MAX,
            max_commit_ts: 0,
            entries: Vec::new(),
        }
    }
}

fn allocate_next_seg_id(next_seg_per_worker: &mut [u32], w_idx: usize) -> Result<u32> {
    let slot = next_seg_per_worker
        .get_mut(w_idx)
        .ok_or_else(|| corrupt("worker index out of bounds in compaction"))?;
    let seg_id = *slot;
    if seg_id >= VersionHandle::MAX_SEGMENTS {
        return Err(LimboError::IntegerOverflow);
    }
    *slot = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    Ok(seg_id)
}

/// Tombstone entry stored inside [`GraveyardIndex`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GraveyardEntry {
    /// Commit timestamp at which the row was logically deleted (`delete_ts >= 1`).
    pub delete_ts: u64,
    /// Handle to the row's pre-delete version chain in [`UndoSlabBank`].
    pub prev_handle: VersionHandle,
}

/// Summary returned by [`GraveyardIndex::prune_below`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GraveyardPruneStats {
    pub tombstones_pruned: usize,
    pub keys_pruned: usize,
    pub bytes_reclaimed: u64,
}

enum KeyTombstones {
    /// Single deletion since the oldest active snapshot (zero auxiliary heap allocation).
    One(GraveyardEntry),
    /// Multiple deletions of the same key (delete -> re-insert -> delete), kept sorted ascending
    /// by `delete_ts`.
    Many(Vec<GraveyardEntry>),
}

impl KeyTombstones {
    fn lookup_as_of(&self, snap_ts: u64) -> Option<GraveyardEntry> {
        match self {
            Self::One(e) => {
                if e.delete_ts > snap_ts {
                    Some(*e)
                } else {
                    None
                }
            }
            Self::Many(entries) => {
                let idx = entries.partition_point(|e| e.delete_ts <= snap_ts);
                entries.get(idx).copied()
            }
        }
    }

    fn max_delete_ts(&self) -> u64 {
        match self {
            Self::One(e) => e.delete_ts,
            Self::Many(entries) => entries.last().map_or(0, |e| e.delete_ts),
        }
    }
}

fn key_entry_bytes(key_len: usize) -> Result<u64> {
    let overhead = size_of::<Box<[u8]>>()
        .checked_add(size_of::<KeyTombstones>())
        .ok_or(LimboError::IntegerOverflow)?;
    let total = key_len
        .checked_add(overhead)
        .ok_or(LimboError::IntegerOverflow)?;
    u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)
}

fn vec_entries_bytes(cap: usize) -> Result<u64> {
    let total = cap
        .checked_mul(size_of::<GraveyardEntry>())
        .ok_or(LimboError::IntegerOverflow)?;
    u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)
}

fn map_bound<'a>(bound: Bound<&&'a [u8]>) -> Bound<&'a [u8]> {
    match bound {
        Bound::Included(k) => Bound::Included(*k),
        Bound::Excluded(k) => Bound::Excluded(*k),
        Bound::Unbounded => Bound::Unbounded,
    }
}

/// Validates range bounds before passing them to [`BTreeMap::range`] (which panics on inverted
/// bounds or empty `(Excluded(x), Excluded(x))`). Returns `Ok(false)` when the interval is empty.
fn validate_range_bounds(start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<bool> {
    match (start, end) {
        (Bound::Included(s), Bound::Included(e)) => {
            if s > e {
                return Err(LimboError::InvalidArgument(
                    "graveyard scan range start > end".into(),
                ));
            }
            Ok(true)
        }
        (Bound::Included(s), Bound::Excluded(e)) | (Bound::Excluded(s), Bound::Included(e)) => {
            if s > e {
                return Err(LimboError::InvalidArgument(
                    "graveyard scan range start > end".into(),
                ));
            }
            Ok(s < e)
        }
        (Bound::Excluded(s), Bound::Excluded(e)) => {
            if s > e {
                return Err(LimboError::InvalidArgument(
                    "graveyard scan range start > end".into(),
                ));
            }
            Ok(s < e)
        }
        _ => Ok(true),
    }
}

struct GraveyardInner {
    entries: BTreeMap<Box<[u8]>, KeyTombstones>,
    tombstone_count: usize,
}

impl GraveyardInner {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            tombstone_count: 0,
        }
    }
}

/// LeanStore-style auxiliary ordered graveyard holding logically deleted tombstones still visible
/// to older snapshots (`docs/CONCURRENCY_DESIGN.md` §1.3).
///
/// Hot snapshots with `snap_ts >= graveyard_max_ts` bypass this structure in one `Acquire` load
/// with zero locks and zero allocations.
pub struct GraveyardIndex {
    graveyard_max_ts: AtomicU64,
    inner: RwLock<GraveyardInner>,
    budget: BudgetBacking,
}

impl GraveyardIndex {
    /// Creates an empty graveyard index bounded by `budget_bytes`.
    pub fn new(budget_bytes: u64) -> Self {
        Self {
            graveyard_max_ts: AtomicU64::new(0),
            inner: RwLock::new(GraveyardInner::new()),
            budget: BudgetBacking::capped(budget_bytes),
        }
    }

    /// Creates an empty graveyard index charging memory to a shared [`Source`].
    pub fn with_source(source: Arc<dyn Source>) -> Self {
        Self {
            graveyard_max_ts: AtomicU64::new(0),
            inner: RwLock::new(GraveyardInner::new()),
            budget: BudgetBacking::shared(source),
        }
    }

    /// Fast-path gate: returns `false` in one `Acquire` load whenever `snap_ts >= graveyard_max_ts`
    /// (including whenever the graveyard is empty, since `graveyard_max_ts == 0`).
    #[inline]
    pub fn needs_graveyard(&self, snap_ts: u64) -> bool {
        snap_ts < self.graveyard_max_ts.load(Ordering::Acquire)
    }

    /// Highest `delete_ts` currently retained in the graveyard, or `0` when empty.
    #[inline]
    pub fn graveyard_max_ts(&self) -> u64 {
        self.graveyard_max_ts.load(Ordering::Acquire)
    }

    /// Moves a committed tombstone into the graveyard index.
    ///
    /// Rejects `delete_ts == 0` with [`LimboError::InvalidArgument`] and refuses past memory
    /// budget with [`LimboError::MemoryBudget`] without mutating existing state.
    pub fn move_tombstone_to_graveyard(
        &self,
        key: &[u8],
        delete_ts: u64,
        prev_handle: VersionHandle,
    ) -> Result<()> {
        if delete_ts == 0 {
            return Err(LimboError::InvalidArgument(
                "graveyard delete_ts must be non-zero".into(),
            ));
        }

        let new_entry = GraveyardEntry {
            delete_ts,
            prev_handle,
        };
        let mut inner = self.inner.write();

        if let Some(existing) = inner.entries.get_mut(key) {
            match existing {
                KeyTombstones::One(cur) => {
                    if cur.delete_ts == delete_ts {
                        cur.prev_handle = prev_handle;
                    } else {
                        let mut vec = Vec::new();
                        vec.try_reserve_exact(2)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        let extra_bytes = vec_entries_bytes(vec.capacity())?;
                        self.budget.take("graveyard tombstone chain", extra_bytes)?;
                        if delete_ts < cur.delete_ts {
                            vec.push(new_entry);
                            vec.push(*cur);
                        } else {
                            vec.push(*cur);
                            vec.push(new_entry);
                        }
                        *existing = KeyTombstones::Many(vec);
                        inner.tombstone_count = inner.tombstone_count.saturating_add(1);
                    }
                }
                KeyTombstones::Many(vec) => match vec
                    .binary_search_by_key(&delete_ts, |e| e.delete_ts)
                {
                    Ok(pos) => {
                        if let Some(slot) = vec.get_mut(pos) {
                            slot.prev_handle = prev_handle;
                        }
                    }
                    Err(pos) => {
                        if vec.len() == vec.capacity() {
                            let old_cap = vec.capacity();
                            let preferred_cap = old_cap.saturating_mul(2).max(2);
                            let exact_cap = vec
                                .len()
                                .checked_add(1)
                                .ok_or(LimboError::IntegerOverflow)?;
                            let target_cap = if let Some(delta_slots) =
                                preferred_cap.checked_sub(old_cap)
                            {
                                let pref_bytes = vec_entries_bytes(delta_slots)?;
                                if self
                                    .budget
                                    .take("graveyard tombstone chain", pref_bytes)
                                    .is_ok()
                                {
                                    preferred_cap
                                } else {
                                    let exact_delta = exact_cap.saturating_sub(old_cap);
                                    let exact_bytes = vec_entries_bytes(exact_delta)?;
                                    self.budget.take("graveyard tombstone chain", exact_bytes)?;
                                    exact_cap
                                }
                            } else {
                                let exact_delta = exact_cap.saturating_sub(old_cap);
                                let exact_bytes = vec_entries_bytes(exact_delta)?;
                                self.budget.take("graveyard tombstone chain", exact_bytes)?;
                                exact_cap
                            };

                            let mut grown = Vec::new();
                            if grown.try_reserve_exact(target_cap).is_err() {
                                let reserved_slots = target_cap.saturating_sub(old_cap);
                                if let Ok(b) = vec_entries_bytes(reserved_slots) {
                                    self.budget.give(b);
                                }
                                return Err(LimboError::OutOfMemory);
                            }
                            let actual_cap = grown.capacity();
                            if actual_cap > target_cap {
                                let extra = actual_cap.saturating_sub(target_cap);
                                if let Ok(extra_b) = vec_entries_bytes(extra) {
                                    if let Err(e) =
                                        self.budget.take("graveyard tombstone chain", extra_b)
                                    {
                                        let prev_reserved = target_cap.saturating_sub(old_cap);
                                        if let Ok(b) = vec_entries_bytes(prev_reserved) {
                                            self.budget.give(b);
                                        }
                                        return Err(e);
                                    }
                                }
                            }
                            grown.extend_from_slice(vec);
                            *vec = grown;
                        }
                        vec.insert(pos, new_entry);
                        inner.tombstone_count = inner.tombstone_count.saturating_add(1);
                    }
                },
            }
        } else {
            let entry_bytes = key_entry_bytes(key.len())?;
            self.budget.take("graveyard tombstone", entry_bytes)?;
            let mut key_vec = Vec::new();
            if key_vec.try_reserve_exact(key.len()).is_err() {
                self.budget.give(entry_bytes);
                return Err(LimboError::OutOfMemory);
            }
            key_vec.extend_from_slice(key);
            inner
                .entries
                .insert(key_vec.into_boxed_slice(), KeyTombstones::One(new_entry));
            inner.tombstone_count = inner.tombstone_count.saturating_add(1);
        }

        self.graveyard_max_ts
            .fetch_max(delete_ts, Ordering::Release);
        Ok(())
    }

    /// Looks up the earliest tombstone for `key` with `delete_ts > snap_ts`.
    ///
    /// Fast path: skips immediately with 1 `Acquire` load and 0 locks when
    /// `!self.needs_graveyard(snap_ts)`.
    #[inline]
    pub fn lookup_as_of(&self, key: &[u8], snap_ts: u64) -> Option<GraveyardEntry> {
        if !self.needs_graveyard(snap_ts) {
            return None;
        }
        let inner = self.inner.read();
        inner.entries.get(key)?.lookup_as_of(snap_ts)
    }

    /// Runs `f` with the earliest visible tombstone for `key` at `snap_ts` while holding the
    /// graveyard read lock, keeping any nested [`UndoSlabBank`] handle dereference atomic against
    /// concurrent handle rewrites during compaction.
    ///
    /// Fast path: invokes `f(None)` with 1 `Acquire` load and 0 locks when
    /// `!self.needs_graveyard(snap_ts)`.
    #[inline]
    pub fn lookup_with<R>(
        &self,
        key: &[u8],
        snap_ts: u64,
        f: impl FnOnce(Option<GraveyardEntry>) -> Result<R>,
    ) -> Result<R> {
        if !self.needs_graveyard(snap_ts) {
            return f(None);
        }
        let inner = self.inner.read();
        let entry = inner.entries.get(key).and_then(|t| t.lookup_as_of(snap_ts));
        f(entry)
    }

    /// Scans all tombstones in `range` visible to `snap_ts` (`delete_ts > snap_ts`) in sorted key
    /// order.
    ///
    /// Fast path: returns an empty `Vec` (zero heap allocations, zero locks) in 1 `Acquire` load
    /// when `!self.needs_graveyard(snap_ts)`.
    pub fn scan_as_of<'a, R>(
        &self,
        range: R,
        snap_ts: u64,
    ) -> Result<Vec<(Vec<u8>, GraveyardEntry)>>
    where
        R: RangeBounds<&'a [u8]>,
    {
        let start = map_bound(range.start_bound());
        let end = map_bound(range.end_bound());
        let non_empty = validate_range_bounds(start, end)?;
        if !non_empty || !self.needs_graveyard(snap_ts) {
            return Ok(Vec::new());
        }

        let inner = self.inner.read();
        let mut results = Vec::new();
        for (key, tombstones) in inner.entries.range::<[u8], _>((start, end)) {
            if let Some(entry) = tombstones.lookup_as_of(snap_ts) {
                results
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                let mut owned_key = Vec::new();
                owned_key
                    .try_reserve_exact(key.len())
                    .map_err(|_| LimboError::OutOfMemory)?;
                owned_key.extend_from_slice(key);
                results.push((owned_key, entry));
            }
        }
        Ok(results)
    }

    /// Streaming zero-allocation scan over all tombstones in `range` visible to `snap_ts`.
    pub fn visit_as_of<'a, R, F>(&self, range: R, snap_ts: u64, mut visit: F) -> Result<usize>
    where
        R: RangeBounds<&'a [u8]>,
        F: FnMut(&[u8], GraveyardEntry) -> Result<()>,
    {
        let start = map_bound(range.start_bound());
        let end = map_bound(range.end_bound());
        let non_empty = validate_range_bounds(start, end)?;
        if !non_empty || !self.needs_graveyard(snap_ts) {
            return Ok(0);
        }

        let inner = self.inner.read();
        let mut count = 0usize;
        for (key, tombstones) in inner.entries.range::<[u8], _>((start, end)) {
            if let Some(entry) = tombstones.lookup_as_of(snap_ts) {
                visit(key, entry)?;
                count = count.saturating_add(1);
            }
        }
        Ok(count)
    }

    /// Prunes every tombstone with `delete_ts <= low_watermark`, returning reclaimed bytes to the
    /// memory budget and resetting `graveyard_max_ts` to `0` once empty.
    pub fn prune_below(&self, low_watermark: u64) -> GraveyardPruneStats {
        let mut stats = GraveyardPruneStats::default();
        let mut inner = self.inner.write();
        if inner.entries.is_empty() {
            self.graveyard_max_ts.store(0, Ordering::Release);
            return stats;
        }

        let mut new_max_ts = 0u64;
        inner.entries.retain(|key, tombstones| match tombstones {
            KeyTombstones::One(e) => {
                if e.delete_ts <= low_watermark {
                    stats.tombstones_pruned = stats.tombstones_pruned.saturating_add(1);
                    stats.keys_pruned = stats.keys_pruned.saturating_add(1);
                    let freed = key_entry_bytes(key.len()).unwrap_or(0);
                    stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(freed);
                    false
                } else {
                    new_max_ts = new_max_ts.max(e.delete_ts);
                    true
                }
            }
            KeyTombstones::Many(vec) => {
                let before_len = vec.len();
                let old_extra = vec_entries_bytes(vec.capacity()).unwrap_or(0);
                vec.retain(|e| e.delete_ts > low_watermark);
                let dropped = before_len.saturating_sub(vec.len());
                stats.tombstones_pruned = stats.tombstones_pruned.saturating_add(dropped);

                match vec.as_slice() {
                    [] => {
                        stats.keys_pruned = stats.keys_pruned.saturating_add(1);
                        let key_b = key_entry_bytes(key.len()).unwrap_or(0);
                        let freed = key_b.saturating_add(old_extra);
                        stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(freed);
                        false
                    }
                    [only] => {
                        let kept = *only;
                        *tombstones = KeyTombstones::One(kept);
                        stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(old_extra);
                        new_max_ts = new_max_ts.max(kept.delete_ts);
                        true
                    }
                    _ => {
                        // Amortized contraction (CLRS §17.4.2): shrink capacity when under 25% full.
                        if vec.len().saturating_mul(4) < vec.capacity() {
                            let target = vec.len().saturating_mul(2);
                            let mut shrunk = Vec::new();
                            if shrunk.try_reserve_exact(target).is_ok()
                                && shrunk.capacity() < vec.capacity()
                            {
                                shrunk.extend_from_slice(vec);
                                let new_extra = vec_entries_bytes(shrunk.capacity()).unwrap_or(0);
                                let delta = old_extra.saturating_sub(new_extra);
                                stats.bytes_reclaimed = stats.bytes_reclaimed.saturating_add(delta);
                                *vec = shrunk;
                            }
                        }
                        new_max_ts = new_max_ts.max(tombstones.max_delete_ts());
                        true
                    }
                }
            }
        });

        inner.tombstone_count = inner
            .tombstone_count
            .saturating_sub(stats.tombstones_pruned);
        if inner.entries.is_empty() {
            // Replace BTreeMap so root node memory is also released when empty.
            inner.entries = BTreeMap::new();
            inner.tombstone_count = 0;
            new_max_ts = 0;
        }
        self.budget.give(stats.bytes_reclaimed);
        self.graveyard_max_ts.store(new_max_ts, Ordering::Release);
        stats
    }

    /// Appends every tombstone's `(delete_ts, prev_handle)` into `out` in the exact deterministic
    /// traversal order used by [`GraveyardIndex::rewrite_handles`], allowing atomic compaction
    /// alongside live table version heads.
    pub fn collect_entries_for_compaction(&self, out: &mut Vec<PerHeadCompaction>) -> Result<()> {
        let inner = self.inner.read();
        for tombstones in inner.entries.values() {
            match tombstones {
                KeyTombstones::One(entry) => {
                    out.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                    out.push(PerHeadCompaction {
                        head: entry.prev_handle,
                        cell_ts: Some(entry.delete_ts),
                        kept_count: 0,
                    });
                }
                KeyTombstones::Many(vec) => {
                    out.try_reserve(vec.len())
                        .map_err(|_| LimboError::OutOfMemory)?;
                    for entry in vec {
                        out.push(PerHeadCompaction {
                            head: entry.prev_handle,
                            cell_ts: Some(entry.delete_ts),
                            kept_count: 0,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Rewrites every stored `prev_handle` using `rewrite`, keeping graveyard tombstones
    /// synchronized across [`UndoSlabBank::compact_for_snapshots`].
    pub fn rewrite_handles<F>(&self, mut rewrite: F) -> Result<usize>
    where
        F: FnMut(VersionHandle) -> Result<VersionHandle>,
    {
        let mut inner = self.inner.write();
        let mut rewritten = 0usize;
        for tombstones in inner.entries.values_mut() {
            match tombstones {
                KeyTombstones::One(entry) => {
                    entry.prev_handle = rewrite(entry.prev_handle)?;
                    rewritten = rewritten.saturating_add(1);
                }
                KeyTombstones::Many(vec) => {
                    for entry in vec.iter_mut() {
                        entry.prev_handle = rewrite(entry.prev_handle)?;
                        rewritten = rewritten.saturating_add(1);
                    }
                }
            }
        }
        Ok(rewritten)
    }

    /// Atomically collects every graveyard tombstone into `specs`, runs `compact` (which compacts
    /// `UndoSlabBank` and updates `specs` in place), and rewrites every graveyard `prev_handle`
    /// while continuously holding the graveyard write lock so no concurrent reader or pruner can
    /// observe stale pre-compaction handles or shift entry order.
    /// Visits every non-empty `prev_handle` currently held in the graveyard under a shared read
    /// lock so sealed-segment reclamation never blocks concurrent readers.
    pub fn for_each_prev_handle(
        &self,
        mut visit: impl FnMut(VersionHandle) -> Result<()>,
    ) -> Result<()> {
        let inner = self.inner.read();
        for tombstones in inner.entries.values() {
            match tombstones {
                KeyTombstones::One(entry) => {
                    if entry.prev_handle.is_some() {
                        visit(entry.prev_handle)?;
                    }
                }
                KeyTombstones::Many(vec) => {
                    for entry in vec {
                        if entry.prev_handle.is_some() {
                            visit(entry.prev_handle)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn compact_with_lock<F>(&self, specs: &mut Vec<PerHeadCompaction>, compact: F) -> Result<()>
    where
        F: FnOnce(&mut [PerHeadCompaction]) -> Result<()>,
    {
        let mut inner = self.inner.write();
        let start = specs.len();
        for tombstones in inner.entries.values() {
            match tombstones {
                KeyTombstones::One(entry) => {
                    specs.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                    specs.push(PerHeadCompaction {
                        head: entry.prev_handle,
                        cell_ts: Some(entry.delete_ts),
                        kept_count: 0,
                    });
                }
                KeyTombstones::Many(vec) => {
                    specs
                        .try_reserve(vec.len())
                        .map_err(|_| LimboError::OutOfMemory)?;
                    for entry in vec {
                        specs.push(PerHeadCompaction {
                            head: entry.prev_handle,
                            cell_ts: Some(entry.delete_ts),
                            kept_count: 0,
                        });
                    }
                }
            }
        }
        compact(specs.as_mut_slice())?;
        if let Some(gy_specs) = specs.get(start..) {
            let mut idx = 0usize;
            for tombstones in inner.entries.values_mut() {
                match tombstones {
                    KeyTombstones::One(entry) => {
                        if let Some(spec) = gy_specs.get(idx) {
                            entry.prev_handle = spec.head;
                        }
                        idx = idx.saturating_add(1);
                    }
                    KeyTombstones::Many(vec) => {
                        for entry in vec.iter_mut() {
                            if let Some(spec) = gy_specs.get(idx) {
                                entry.prev_handle = spec.head;
                            }
                            idx = idx.saturating_add(1);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Counts distinct keys currently in the graveyard that do not satisfy `already_counted`.
    pub fn count_keys_not_in(&self, already_counted: impl Fn(&[u8]) -> bool) -> usize {
        if self.graveyard_max_ts.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let inner = self.inner.read();
        inner.entries.keys().filter(|k| !already_counted(k)).count()
    }

    /// Exact bytes currently held by tombstones in the graveyard.
    #[inline]
    pub fn allocated_bytes(&self) -> u64 {
        self.budget.held()
    }

    /// Total tombstone entries currently retained (including multiple deletes per key).
    pub fn tombstone_count(&self) -> usize {
        self.inner.read().tombstone_count
    }

    /// Distinct keys currently present in the graveyard.
    pub fn key_count(&self) -> usize {
        self.inner.read().entries.len()
    }

    /// Whether the graveyard holds zero tombstones.
    pub fn is_empty(&self) -> bool {
        self.inner.read().entries.is_empty()
    }
}

#[cfg(test)]
std::thread_local! {
    /// The segment slots this thread looked up ([`WorkerLane::get_segment`]): a walk's work, counted
    /// for its bound.
    static SLOT_LOOKUPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod rev_l137_tests {
    use super::*;

    /// REV-MAIN-L137-L139 P2 #5 & P3 #3: `snapshot_sealed_candidates` charges its exact scratch
    /// footprint to the bank's budget, refuses with typed `MemoryBudget` when headroom is 0,
    /// refunds 100% on drop, and includes sealed overflow segments newer than open segment 0.
    #[test]
    fn rev_l137_sealed_gc_mark_table_budgets_exact_scratch_and_reclaims_overflow_after_open_zero() {
        let seg_bytes = 256usize;
        let overflow_payload = vec![0xCDu8; 512];
        let overflow_seg_bytes =
            SEGMENT_HEADER_BYTES + RECORD_HEADER_BYTES + overflow_payload.len();
        let exact_cap = u64::try_from(seg_bytes + overflow_seg_bytes).unwrap();
        let bank = UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 1,
            segment_bytes: seg_bytes,
            budget_bytes: exact_cap,
        })
        .unwrap();

        // Open active segment 0, then allocate sealed overflow segment 1 filling 100% of budget.
        let h_small = bank.append(0, 1, VersionHandle::NONE, 0, b"tiny").unwrap();
        let _h_over = bank
            .append(0, 2, VersionHandle::NONE, 0, &overflow_payload)
            .unwrap();
        assert_eq!(bank.allocated_bytes(), exact_cap);
        assert_eq!(bank.live_segments(), 2);

        // Zero headroom left -> snapshot must refuse with typed MemoryBudget without dropping.
        assert!(matches!(
            bank.snapshot_sealed_candidates(),
            Err(LimboError::MemoryBudget(_))
        ));
        assert_eq!(bank.live_segments(), 2);
        assert_eq!(bank.allocated_bytes(), exact_cap);
        assert_eq!(bank.get(h_small).unwrap().payload, b"tiny".as_slice());

        // With enough room for the mark table, sealed overflow segment 1 (> open segment 0) is
        // snapshotted, charged while held, reclaimed without rotating segment 0, and refunded.
        let room_cap = exact_cap + 64;
        let bank2 = UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 1,
            segment_bytes: seg_bytes,
            budget_bytes: room_cap,
        })
        .unwrap();
        let h_keep = bank2.append(0, 1, VersionHandle::NONE, 0, b"keep").unwrap();
        let _h_drop = bank2
            .append(0, 2, VersionHandle::NONE, 0, &overflow_payload)
            .unwrap();
        assert_eq!(bank2.live_segments(), 2);
        assert_eq!(bank2.allocated_bytes(), exact_cap);

        let marks = bank2
            .snapshot_sealed_candidates()
            .unwrap()
            .expect("sealed overflow segment 1 must be snapshotted");
        assert_eq!(marks.candidate_count(), 1);
        assert_eq!(
            marks.charged_bytes(),
            u64::try_from(size_of::<SealedCandidate>()).unwrap()
        );
        assert_eq!(bank2.allocated_bytes(), exact_cap + marks.charged_bytes());

        let (reclaimed_segs, reclaimed_bytes) = bank2.drop_unreferenced_sealed_segments(&marks);
        assert_eq!(reclaimed_segs, 1);
        assert_eq!(reclaimed_bytes, u64::try_from(overflow_seg_bytes).unwrap());
        assert_eq!(bank2.live_segments(), 1);
        assert_eq!(bank2.get(h_keep).unwrap().payload, b"keep".as_slice());

        let scratch_charge = marks.charged_bytes();
        drop(marks);
        assert_eq!(
            bank2.allocated_bytes(),
            u64::try_from(seg_bytes).unwrap(),
            "dropping mark table must refund exact {scratch_charge} scratch bytes"
        );
    }

    /// What `find` looked up.
    fn lookups(find: impl FnOnce()) -> u64 {
        let before = SLOT_LOOKUPS.with(std::cell::Cell::get);
        find();
        SLOT_LOOKUPS.with(std::cell::Cell::get) - before
    }

    /// REV-MAIN-L140-L142 P4 (AC-NS.2.1). Do: beside an open segment 0, make and reclaim 64 and
    /// 4,096 overflow segments; look for sealed ones with none left, then with one past them all.
    /// Expect: none, then that one, by as many slot lookups after 4,096 as after 64.
    #[test]
    fn a_sealed_sweep_looks_up_no_reclaimed_segment() {
        let large = vec![7u8; 512];
        let swept = |reclaimed: u64| {
            let bank = UndoSlabBank::with_config(UndoSlabConfig {
                worker_count: 1,
                segment_bytes: 256,
                budget_bytes: u64::MAX,
            })
            .unwrap();
            let open = bank.append(0, 1, VersionHandle::NONE, 0, b"open").unwrap();
            for _ in 0..reclaimed {
                bank.append(0, 2, VersionHandle::NONE, 0, &large).unwrap();
                let marks = bank.snapshot_sealed_candidates().unwrap().unwrap();
                assert_eq!(bank.drop_unreferenced_sealed_segments(&marks).0, 1);
            }
            let none = lookups(|| assert!(bank.snapshot_sealed_candidates().unwrap().is_none()));
            let kept = bank.append(0, 3, VersionHandle::NONE, 0, &large).unwrap();
            let one = lookups(|| {
                let marks = bank.snapshot_sealed_candidates().unwrap().unwrap();
                assert_eq!(marks.candidate_count(), 1);
            });
            assert_eq!(bank.get(open).unwrap().payload, b"open".as_slice());
            assert_eq!(bank.get(kept).unwrap().payload, large.as_slice());
            (none, one)
        };
        assert_eq!(swept(64), swept(4_096));
    }

    /// REV-MAIN-L140-L142 P4. Do: 4,000 changes drawn from a seed over two lanes: appends that fit
    /// and that overflow, seals, pops, reclaims, sealed sweeps and compactions. Expect: after each,
    /// a lane's linked segments are, forwards and backwards, the ids of its filled slots in order,
    /// the sealed ones those a look at every slot finds, and every record still named read whole.
    #[test]
    fn a_lanes_linked_segments_are_its_filled_slots_after_any_change() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut draw = |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        let mut bank = UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 2,
            segment_bytes: 256,
            budget_bytes: u64::MAX,
        })
        .unwrap();
        // Each record a head names, beside the byte its payload is full of.
        let mut heads: Vec<(VersionHandle, u8)> = Vec::new();
        let (mut sweeps, mut compactions) = (0, 0);
        for ts in 1..=4_000u64 {
            let worker = u16::try_from(draw(2)).unwrap();
            match draw(16) {
                0..=6 => {
                    let fill = u8::try_from(draw(256)).unwrap();
                    let payload = vec![fill; usize::try_from(draw(120)).unwrap()];
                    let handle = bank.append(worker, ts, VersionHandle::NONE, 0, &payload);
                    heads.push((handle.unwrap(), fill));
                }
                7..=9 => {
                    let fill = u8::try_from(draw(256)).unwrap();
                    let handle = bank.append(worker, ts, VersionHandle::NONE, 0, &[fill; 400]);
                    heads.push((handle.unwrap(), fill));
                }
                10 => bank.acquire_worker(worker).unwrap().seal_active(),
                11 => {
                    if let Some((handle, _)) = heads.last().copied() {
                        if bank.pop_tail(handle).unwrap() != PopTailOutcome::NotAtTail {
                            heads.pop();
                        }
                    }
                }
                12 => {
                    bank.reclaim(ts.saturating_sub(draw(64)));
                    heads.retain(|(handle, _)| bank.get(*handle).is_ok());
                }
                13 | 14 => {
                    heads.retain(|_| draw(4) != 0);
                    if let Some(mut marks) = bank.snapshot_sealed_candidates().unwrap() {
                        for (handle, _) in &heads {
                            bank.mark_chain_segments(*handle, &mut marks).unwrap();
                        }
                        bank.drop_unreferenced_sealed_segments(&marks);
                        sweeps += 1;
                    }
                }
                _ => {
                    let mut handles: Vec<_> = heads.iter().map(|(handle, _)| *handle).collect();
                    bank.compact_for_snapshots(&[ts], &mut handles).unwrap();
                    for (head, handle) in heads.iter_mut().zip(handles) {
                        head.0 = handle;
                    }
                    compactions += 1;
                }
            }

            let mut live = 0;
            for lane in &bank.workers {
                let state = lane.writer.lock();
                let next = state.next_segment_id;
                let filled: Vec<u32> = (0..next)
                    .filter(|id| lane.load_segment(*id).is_some())
                    .collect();
                let mut forwards = Vec::new();
                lane.for_each_live_locked(&state, |id, _| forwards.push(id));
                assert_eq!(forwards, filled, "after change {ts}");
                let mut backwards = Vec::new();
                let mut at = state.last_live;
                while at != NO_SEGMENT {
                    let Some(guard) = lane.load_segment(at) else {
                        break;
                    };
                    let Some(segment) = guard.as_ref() else {
                        break;
                    };
                    backwards.push(at);
                    at = segment.prev_live.load(Ordering::Acquire);
                }
                backwards.reverse();
                assert_eq!(backwards, filled, "after change {ts}");
                let active = state.active_segment_id;
                let sealed: Vec<u32> = filled
                    .iter()
                    .copied()
                    .filter(|id| {
                        *id != active
                            && lane
                                .load_segment(*id)
                                .and_then(|g| g.as_ref().map(|s| s.is_sealed()))
                                .unwrap_or(false)
                    })
                    .collect();
                let mut collected_sealed = Vec::new();
                lane.collect_sealed_locked(&state, 0, filled.len(), &mut collected_sealed);
                let collected_ids: Vec<u32> = collected_sealed.iter().map(|c| c.seg_id).collect();
                assert_eq!(collected_ids, sealed, "after change {ts}");
                live += filled.len();
            }
            assert_eq!(bank.live_segments(), live, "after change {ts}");
            for (handle, fill) in &heads {
                let payload = bank.get(*handle).unwrap().payload.to_vec().unwrap();
                assert!(payload.iter().all(|byte| byte == fill), "after change {ts}");
            }
        }
        assert!(
            sweeps > 100 && compactions > 100,
            "{sweeps} sweeps, {compactions} compactions"
        );
    }

    /// W50-2a: active segments round odd `segment_bytes` up to 8-byte word boundaries, align every
    /// active record to an 8-byte offset (`AtomicU64` words with zero overlap), round-trip exact
    /// payload boundaries (`0, 1, 7, 8, 9, 15, 16, 63, 64, 4097` bytes), and support aligned O(1)
    /// `pop_tail` rewind and sole-record segment freeing.
    #[test]
    fn w50_2a_word_aligned_atomic_u64_boundaries_odd_segment_and_pop_tail() {
        let pattern = |len: usize, seed: u8| -> Vec<u8> {
            (0..len)
                .map(|i| {
                    seed.wrapping_add(u8::try_from(i & 0xFF).unwrap())
                        .wrapping_mul(31)
                })
                .collect()
        };

        // 1. Odd segment_bytes values round safely up to a multiple of 8 bytes.
        for &odd_seg in &[41usize, 47, 73, 257] {
            let expected_aligned = (odd_seg + 7) & !7;
            let bank = UndoSlabBank::with_config(UndoSlabConfig {
                worker_count: 1,
                segment_bytes: odd_seg,
                budget_bytes: 1024 * 1024,
            })
            .unwrap();
            assert_eq!(
                bank.segment_bytes(),
                expected_aligned,
                "odd segment_bytes {odd_seg} must round up to 8B multiple {expected_aligned}"
            );
            let p1 = pattern(1, 0x11);
            let h1 = bank.append(0, 1, VersionHandle::NONE, 0, &p1).unwrap();
            let (_, _, off1) = h1.unpack().unwrap();
            assert_eq!(off1 % 8, 0, "record 1 offset {off1} must be 8B-aligned");
            assert_eq!(bank.get(h1).unwrap().payload, p1.as_slice());

            let p7 = pattern(7, 0x22);
            let h2 = bank.append(0, 2, h1, 0, &p7).unwrap();
            let (_, _, off2) = h2.unpack().unwrap();
            assert_eq!(off2 % 8, 0, "record 2 offset {off2} must be 8B-aligned");
            assert_eq!(bank.get(h2).unwrap().payload, p7.as_slice());
            assert_eq!(bank.get(h1).unwrap().payload, p1.as_slice());

            // Pop tail on odd-sized payload must rewind or free cleanly.
            let popped = bank.pop_tail(h2).unwrap();
            assert_ne!(popped, PopTailOutcome::NotAtTail);
            assert!(matches!(bank.get(h2), Err(LimboError::Corrupt(_))));
            assert_eq!(bank.get(h1).unwrap().payload, p1.as_slice());
        }

        // 2. Boundary payload lengths across active and overflow segments + pop_tail fuzz.
        let lengths = [0usize, 1, 7, 8, 9, 15, 16, 63, 64, 4097];
        let bank = UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 2,
            segment_bytes: 513, // odd -> rounds up to 520
            budget_bytes: 4 * 1024 * 1024,
        })
        .unwrap();
        assert_eq!(bank.segment_bytes(), 520);

        let mut history: Vec<(VersionHandle, Vec<u8>, u64)> = Vec::new();
        let mut prev = VersionHandle::NONE;
        for (idx, &len) in lengths.iter().enumerate() {
            let ts = u64::try_from(idx + 1).unwrap();
            let payload = pattern(len, u8::try_from(idx * 17 + 3).unwrap());
            let h = bank.append(0, ts, prev, 0, &payload).unwrap();
            let (_, _, off) = h.unpack().unwrap();
            assert_eq!(
                off % 8,
                0,
                "payload len {len} record offset {off} must be 8B-aligned"
            );
            // Verify every previously written record remains byte-identical (zero word overlap).
            let delta = bank.get(h).unwrap();
            assert_eq!(delta.payload.len(), len);
            assert!(delta.payload.eq_bytes(&payload));
            let mut copied = vec![0u8; len];
            delta.payload.copy_to_slice(&mut copied).unwrap();
            assert_eq!(copied, payload);
            assert_eq!(delta.payload.to_vec().unwrap(), payload);
            let mut appended = Vec::new();
            delta.payload.append_to(&mut appended).unwrap();
            assert_eq!(appended, payload);
            for check_idx in [0usize, len / 2, len.saturating_sub(1)] {
                assert_eq!(
                    delta.payload.get(check_idx),
                    payload.get(check_idx).copied()
                );
            }
            assert_eq!(delta.payload.get(len), None);

            history.push((h, payload, ts));
            prev = h;
        }
        // Re-verify full chain after all appends.
        for (h, expected, ts) in &history {
            let d = bank.resolve_as_of(prev, *ts).unwrap().unwrap();
            assert_eq!(d.commit_ts, *ts);
            assert!(d.payload.eq_bytes(expected));
            assert_eq!(bank.get(*h).unwrap().payload, expected.as_slice());
        }

        // 3. Active pop_tail rewind and immediate reuse across every boundary payload length.
        let reuse_bank = UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 1,
            segment_bytes: 256,
            budget_bytes: 1024 * 1024,
        })
        .unwrap();
        let anchor = reuse_bank
            .append(0, 1, VersionHandle::NONE, 0, b"anchor!")
            .unwrap();
        for (i, &len) in [0usize, 1, 7, 8, 9, 15, 16, 63, 64].iter().enumerate() {
            let p = pattern(len, u8::try_from(i + 5).unwrap());
            let h = reuse_bank
                .append(0, u64::try_from(i + 2).unwrap(), anchor, 0, &p)
                .unwrap();
            let (_, _, off) = h.unpack().unwrap();
            assert_eq!(off % 8, 0);
            assert_eq!(reuse_bank.get(h).unwrap().payload, p.as_slice());
            let outcome = reuse_bank.pop_tail(h).unwrap();
            assert!(
                matches!(outcome, PopTailOutcome::Rewound { bytes_reusable } if bytes_reusable % 8 == 0 && bytes_reusable >= RECORD_HEADER_BYTES + len),
                "pop_tail on len={len} expected 8B-aligned Rewound, got {outcome:?}"
            );
            assert!(matches!(reuse_bank.get(h), Err(LimboError::Corrupt(_))));
            assert_eq!(
                reuse_bank.get(anchor).unwrap().payload,
                b"anchor!".as_slice()
            );
        }
        assert!(matches!(
            reuse_bank.pop_tail(anchor).unwrap(),
            PopTailOutcome::SegmentFreed {
                bytes_reclaimed: 256
            }
        ));
        assert_eq!(reuse_bank.allocated_bytes(), 0);
        assert_eq!(reuse_bank.live_segments(), 0);
    }
}
