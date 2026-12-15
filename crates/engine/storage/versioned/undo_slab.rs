//! Inline 8-byte [`VersionHandle`], safe-Rust segmented [`UndoSlabBank`], and LeanStore
//! [`GraveyardIndex`] (Phase 1 Item 1.3, `docs/CONCURRENCY_DESIGN.md`).
//!
//! - [`VersionHandle`] packs `(worker: 12b, segment: 20b, offset: 32b)` into a `u64` with `0`
//!   reserved for [`VersionHandle::NONE`].
//! - [`UndoSlabBank`] stores historical undo deltas in per-worker cache-line-isolated append-only
//!   segmented byte slabs backed by doubling [`OnceLock`] segment buckets (never moving or
//!   reallocating prior segments). Active segments store bytes in `Box<[AtomicU8]>` so an owning
//!   worker appends at higher offsets while concurrent readers decode earlier offsets with zero
//!   locks, zero `Arc`, zero `Vec<u8>` clones, and zero `unsafe`. Overflow and Steam-compacted
//!   segments are published as immutable `Box<[u8]>` slices.
//! - [`GraveyardIndex`] stores logically deleted tombstones outside hot primary leaves. Snapshots
//!   with `snap_ts >= graveyard_max_ts` skip the graveyard in one `Acquire` load.

use super::memory::Source;
use super::page::PAGE_SIZE;
use crate::error::LimboError;
use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use crate::sync::{Arc, OnceLock, RwLock};
use crate::Result;
use rustc_hash::FxHashSet;
use std::collections::BTreeMap;
use std::fmt;
use std::mem::size_of;
use std::ops::{Bound, RangeBounds};

/// Bit 0 of [`UndoDelta::flags`]: this version marks a logical row deletion (tombstone).
pub const UNDO_FLAG_REMOVED: u8 = 1 << 0;

/// Bit 1 of [`UndoDelta::flags`]: payload encodes a delta rather than a full row image.
pub const UNDO_FLAG_DELTA: u8 = 1 << 1;

const UNDO_FLAGS_VALID_MASK: u8 = UNDO_FLAG_REMOVED | UNDO_FLAG_DELTA;

/// Fixed 8-byte segment header (`magic: [u8; 4]` + `worker_and_flags: u32`).
/// Ensures every valid record starts at `offset >= 8`, so even `(worker=0, segment=0)` never
/// collides with [`VersionHandle::NONE`].
pub const SEGMENT_HEADER_BYTES: usize = 8;

/// Fixed 32-byte undo record header:
/// `magic(4) + flags(1) + reserved(3) + payload_len(4) + header_tag(4) + commit_ts(8) + prev(8)`.
pub const RECORD_HEADER_BYTES: usize = 32;

const SEGMENT_MAGIC: [u8; 4] = *b"AUS1";
const RECORD_MAGIC: u32 = 0x554E_444F; // "UNDO"
const SEG_FLAG_OVERFLOW: u16 = 1 << 0;
const SEG_FLAG_COMPACTED: u16 = 1 << 1;

/// Doubling bucket count covering segment IDs `0..VersionHandle::MAX_SEGMENTS` (`2^20`).
/// Index `segment_id + 1` spans `1..=2^20`, requiring `floor(log2(2^20)) + 1 = 21` buckets.
const SEGMENT_BUCKETS: usize = 21;

/// The segment id that names none: no active append segment is open, or a lane's live segments end.
const NO_SEGMENT: u32 = u32::MAX;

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

/// Zero-copy borrowed payload view inside an undo slab segment.
#[derive(Clone, Copy)]
pub enum UndoPayload<'a> {
    /// Immutable byte slice from a sealed, overflow, or compacted segment.
    Sealed(&'a [u8]),
    /// Atomic byte slice from an active append-only segment, synchronized by the segment's
    /// `committed_len` Acquire/Release watermark.
    Active(&'a [AtomicU8]),
}

impl<'a> UndoPayload<'a> {
    #[inline]
    pub const fn len(&self) -> usize {
        match self {
            Self::Sealed(s) => s.len(),
            Self::Active(s) => s.len(),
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
            Self::Active(_) => None,
        }
    }

    /// Reads the byte at `idx` without allocating.
    #[inline]
    pub fn get(&self, idx: usize) -> Option<u8> {
        match self {
            Self::Sealed(s) => s.get(idx).copied(),
            Self::Active(s) => s.get(idx).map(|b| b.load(Ordering::Relaxed)),
        }
    }

    /// Compares payload bytes against `expected` without allocating.
    pub fn eq_bytes(&self, expected: &[u8]) -> bool {
        match self {
            Self::Sealed(s) => *s == expected,
            Self::Active(s) => {
                if s.len() != expected.len() {
                    return false;
                }
                s.iter()
                    .zip(expected.iter())
                    .all(|(a, &b)| a.load(Ordering::Relaxed) == b)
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
            Self::Active(s) => {
                for (d, src) in dst.iter_mut().zip(s.iter()) {
                    *d = src.load(Ordering::Relaxed);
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
        match self {
            Self::Sealed(s) => out.extend_from_slice(s),
            Self::Active(s) => {
                for b in *s {
                    out.push(b.load(Ordering::Relaxed));
                }
            }
        }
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
            Self::Active(s) => {
                for b in *s {
                    dst.push(b.load(Ordering::Relaxed));
                }
            }
        }
    }
}

impl PartialEq<[u8]> for UndoPayload<'_> {
    fn eq(&self, other: &[u8]) -> bool {
        self.eq_bytes(other)
    }
}

impl PartialEq<&[u8]> for UndoPayload<'_> {
    fn eq(&self, other: &&[u8]) -> bool {
        self.eq_bytes(other)
    }
}

impl PartialEq for UndoPayload<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Sealed(a), Self::Sealed(b)) => a == b,
            (Self::Active(a), Self::Sealed(b)) => Self::Active(a).eq_bytes(b),
            (Self::Sealed(a), Self::Active(b)) => Self::Active(b).eq_bytes(a),
            (Self::Active(a), Self::Active(b)) => {
                if a.len() != b.len() {
                    return false;
                }
                a.iter()
                    .zip(b.iter())
                    .all(|(x, y)| x.load(Ordering::Relaxed) == y.load(Ordering::Relaxed))
            }
        }
    }
}

impl Eq for UndoPayload<'_> {}

impl fmt::Debug for UndoPayload<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::Sealed(_) => "Sealed",
            Self::Active(_) => "Active",
        };
        write!(f, "UndoPayload::{kind}(len={})", self.len())
    }
}

/// Zero-copy borrowed view over an immutable undo delta record inside a slab segment.
#[derive(Clone, Copy, Debug)]
pub struct UndoDelta<'a> {
    pub commit_ts: u64,
    pub prev: VersionHandle,
    pub flags: u8,
    pub payload: UndoPayload<'a>,
}

impl UndoDelta<'_> {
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

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum SegmentState {
    Active = 0,
    Sealed = 1,
}

impl SegmentState {
    fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::Active),
            1 => Some(Self::Sealed),
            _ => None,
        }
    }
}

enum SegmentStorage {
    Sealed(Box<[u8]>),
    Active(Box<[AtomicU8]>),
}

impl SegmentStorage {
    fn capacity(&self) -> usize {
        match self {
            Self::Sealed(b) => b.len(),
            Self::Active(b) => b.len(),
        }
    }
}

struct Segment {
    storage: SegmentStorage,
    committed_len: AtomicUsize,
    min_commit_ts: AtomicU64,
    max_commit_ts: AtomicU64,
    record_count: AtomicU32,
    state: AtomicU8,
    /// Its lane's live segments before and after it by id ([`WorkerLane::live`]).
    prev_live: AtomicU32,
    next_live: AtomicU32,
}

impl Segment {
    fn new_active(bytes: Box<[AtomicU8]>) -> Self {
        Self {
            storage: SegmentStorage::Active(bytes),
            committed_len: AtomicUsize::new(SEGMENT_HEADER_BYTES),
            min_commit_ts: AtomicU64::new(u64::MAX),
            max_commit_ts: AtomicU64::new(0),
            record_count: AtomicU32::new(0),
            state: AtomicU8::new(SegmentState::Active as u8),
            prev_live: AtomicU32::new(NO_SEGMENT),
            next_live: AtomicU32::new(NO_SEGMENT),
        }
    }

    fn new_sealed(
        bytes: Box<[u8]>,
        min_commit_ts: u64,
        max_commit_ts: u64,
        record_count: u32,
    ) -> Self {
        let len = bytes.len();
        Self {
            storage: SegmentStorage::Sealed(bytes),
            committed_len: AtomicUsize::new(len),
            min_commit_ts: AtomicU64::new(min_commit_ts),
            max_commit_ts: AtomicU64::new(max_commit_ts),
            record_count: AtomicU32::new(record_count),
            state: AtomicU8::new(SegmentState::Sealed as u8),
            prev_live: AtomicU32::new(NO_SEGMENT),
            next_live: AtomicU32::new(NO_SEGMENT),
        }
    }

    fn capacity_bytes(&self) -> u64 {
        u64::try_from(self.storage.capacity()).unwrap_or(u64::MAX)
    }

    fn seal(&self) {
        self.state
            .store(SegmentState::Sealed as u8, Ordering::Release);
    }

    #[inline]
    fn is_sealed(&self) -> bool {
        SegmentState::from_u8(self.state.load(Ordering::Acquire)) == Some(SegmentState::Sealed)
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
            is_sealed: SegmentState::from_u8(self.state.load(Ordering::Acquire))
                == Some(SegmentState::Sealed),
        }
    }

    /// Reads and validates a single record starting at `offset` with zero locks and zero heap
    /// allocations.
    fn decode_at(&self, offset: usize) -> Result<UndoDelta<'_>> {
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

        let header = read_header_bytes(&self.storage, offset, header_end)?;
        let magic = read_u32_le(&header, 0)?;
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
        let payload_len_u32 = read_u32_le(&header, 8)?;
        let header_tag = read_u32_le(&header, 12)?;
        let commit_ts = read_u64_le(&header, 16)?;
        let prev_raw = read_u64_le(&header, 24)?;

        let expected_tag = compute_header_tag(flags, payload_len_u32, commit_ts, prev_raw);
        if header_tag != expected_tag {
            return Err(corrupt("undo record header integrity tag mismatch"));
        }

        let payload_len = usize::try_from(payload_len_u32)
            .map_err(|_| corrupt("undo payload length exceeds platform address space"))?;
        let payload_end = header_end
            .checked_add(payload_len)
            .ok_or_else(|| corrupt("undo payload end offset overflow"))?;
        if payload_end > committed {
            return Err(corrupt("undo record payload truncated past committed end"));
        }

        let payload = match &self.storage {
            SegmentStorage::Sealed(bytes) => {
                let slice = bytes
                    .get(header_end..payload_end)
                    .ok_or_else(|| corrupt("sealed payload slice out of bounds"))?;
                UndoPayload::Sealed(slice)
            }
            SegmentStorage::Active(bytes) => {
                let slice = bytes
                    .get(header_end..payload_end)
                    .ok_or_else(|| corrupt("active payload slice out of bounds"))?;
                UndoPayload::Active(slice)
            }
        };

        Ok(UndoDelta {
            commit_ts,
            prev: VersionHandle::from_raw(prev_raw),
            flags,
            payload,
        })
    }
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

fn read_header_bytes(
    storage: &SegmentStorage,
    start: usize,
    end: usize,
) -> Result<[u8; RECORD_HEADER_BYTES]> {
    let mut hdr = [0u8; RECORD_HEADER_BYTES];
    match storage {
        SegmentStorage::Sealed(bytes) => {
            let slice = bytes
                .get(start..end)
                .ok_or_else(|| corrupt("sealed header slice out of bounds"))?;
            hdr.copy_from_slice(slice);
        }
        SegmentStorage::Active(bytes) => {
            let slice = bytes
                .get(start..end)
                .ok_or_else(|| corrupt("active header slice out of bounds"))?;
            for (dst, src) in hdr.iter_mut().zip(slice.iter()) {
                *dst = src.load(Ordering::Relaxed);
            }
        }
    }
    Ok(hdr)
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

/// 128-byte aligned per-worker undo slab lane preventing false sharing on both 64 B x86_64
/// spatial prefetch pairs and 128 B Apple Silicon cache lines (`docs/CONCURRENCY_DESIGN.md` §0).
#[repr(align(128))]
struct WorkerLane {
    writer_busy: AtomicBool,
    next_segment_id: AtomicU32,
    /// The oldest and the newest live segment. Those between are linked in id order, so a walk of
    /// them ([`WorkerLane::live`]) costs nothing for the ids reclaimed among them.
    first_live: AtomicU32,
    last_live: AtomicU32,
    active_segment_id: AtomicU32,
    buckets: [OnceLock<Box<[OnceLock<Segment>]>>; SEGMENT_BUCKETS],
}

impl WorkerLane {
    fn new() -> Self {
        Self {
            writer_busy: AtomicBool::new(false),
            next_segment_id: AtomicU32::new(0),
            first_live: AtomicU32::new(NO_SEGMENT),
            last_live: AtomicU32::new(NO_SEGMENT),
            active_segment_id: AtomicU32::new(NO_SEGMENT),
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
    fn get_segment(&self, segment_id: u32) -> Option<&Segment> {
        #[cfg(test)]
        SLOT_LOOKUPS.with(|n| n.set(n.get().saturating_add(1)));
        let (b, i) = Self::at(segment_id)?;
        self.buckets.get(b)?.get()?.get(i)?.get()
    }

    /// Puts `segment` in the lane as its newest, under `segment_id`, past every id it gave before.
    /// For the lane's one writer, beside readers and [`WorkerLane::live`] walks.
    fn publish(&self, segment_id: u32, segment: Segment) -> Result<()> {
        let last = self.last_live.load(Ordering::Acquire);
        segment.prev_live.store(last, Ordering::Relaxed);
        if self.ensure_slot(segment_id)?.set(segment).is_err() {
            return Err(corrupt("segment slot already occupied"));
        }
        match self.get_segment(last) {
            Some(before) => before.next_live.store(segment_id, Ordering::Release),
            None => self.first_live.store(segment_id, Ordering::Release),
        }
        self.last_live.store(segment_id, Ordering::Release);
        Ok(())
    }

    fn take_segment(&mut self, segment_id: u32) -> Option<Segment> {
        let (b, i) = Self::at(segment_id)?;
        let taken = self.buckets.get_mut(b)?.get_mut()?.get_mut(i)?.take()?;
        let before = taken.prev_live.load(Ordering::Acquire);
        let after = taken.next_live.load(Ordering::Acquire);
        match self.get_segment(before) {
            Some(segment) => segment.next_live.store(after, Ordering::Release),
            None => self.first_live.store(after, Ordering::Release),
        }
        match self.get_segment(after) {
            Some(segment) => segment.prev_live.store(before, Ordering::Release),
            None => self.last_live.store(before, Ordering::Release),
        }
        Some(taken)
    }

    /// The lane's live segments by id, oldest first. One its writer publishes meanwhile may be
    /// left out.
    fn live(&self) -> impl Iterator<Item = (u32, &Segment)> + '_ {
        let mut at = self.first_live.load(Ordering::Acquire);
        std::iter::from_fn(move || {
            let id = at;
            let segment = self.get_segment(id)?;
            at = segment.next_live.load(Ordering::Acquire);
            Some((id, segment))
        })
    }

    /// The live segments a sweep may drop while the lane's writer goes on: every sealed one but the
    /// active one, which its writer seals in place as it fills.
    fn sealed(&self) -> impl Iterator<Item = u32> + '_ {
        let active = self.active_segment_id.load(Ordering::Acquire);
        self.live()
            .filter(move |(id, segment)| *id != active && segment.is_sealed())
            .map(|(id, _)| id)
    }

    fn ensure_slot(&self, segment_id: u32) -> Result<&OnceLock<Segment>> {
        let (b, i) = Self::at(segment_id).ok_or(LimboError::IntegerOverflow)?;
        let cell = self.buckets.get(b).ok_or(LimboError::IntegerOverflow)?;
        if cell.get().is_none() {
            let len = Self::bucket_len(b)?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(len)
                .map_err(|_| LimboError::OutOfMemory)?;
            slots.resize_with(len, OnceLock::new);
            let _ = cell.set(slots.into_boxed_slice());
        }
        cell.get()
            .and_then(|s| s.get(i))
            .ok_or(LimboError::IntegerOverflow)
    }
}

/// Exclusive structural handle to a single worker's append lane (zero mutexes).
pub struct WorkerSlab<'a> {
    bank: &'a UndoSlabBank,
    worker_id: u16,
}

impl WorkerSlab<'_> {
    #[inline]
    pub const fn worker_id(&self) -> u16 {
        self.worker_id
    }

    /// Appends one undo delta record to this worker's slab, returning its packed
    /// [`VersionHandle`]. Concurrent readers may immediately read the returned handle with zero
    /// locks and zero allocations.
    pub fn append(
        &mut self,
        commit_ts: u64,
        prev: VersionHandle,
        flags: u8,
        payload: &[u8],
    ) -> Result<VersionHandle> {
        if flags & !UNDO_FLAGS_VALID_MASK != 0 {
            return Err(LimboError::InvalidArgument(
                "undo record contains unknown flag bits".into(),
            ));
        }
        let payload_len_u32 = u32::try_from(payload.len()).map_err(|_| LimboError::TooBig)?;
        let record_len = RECORD_HEADER_BYTES
            .checked_add(payload.len())
            .ok_or(LimboError::TooBig)?;
        let min_needed_seg = SEGMENT_HEADER_BYTES
            .checked_add(record_len)
            .ok_or(LimboError::TooBig)?;
        let _ = u32::try_from(min_needed_seg).map_err(|_| LimboError::TooBig)?;

        let lane = self
            .bank
            .workers
            .get(usize::from(self.worker_id))
            .ok_or_else(|| LimboError::InvalidArgument("worker_id out of range".into()))?;

        if min_needed_seg > self.bank.segment_bytes {
            return self.append_overflow(lane, commit_ts, prev, flags, payload_len_u32, payload);
        }

        let active_id = lane.active_segment_id.load(Ordering::Acquire);
        let reuse_active = if active_id != NO_SEGMENT {
            if let Some(seg) = lane.get_segment(active_id) {
                let committed = seg.committed_len.load(Ordering::Relaxed);
                let end = committed.checked_add(record_len);
                match end {
                    Some(e) if e <= seg.storage.capacity() => Some((active_id, seg, committed, e)),
                    _ => {
                        seg.seal();
                        None
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        let (seg_id, seg, offset, end) = match reuse_active {
            Some(found) => found,
            None => {
                let new_seg_id = self.open_active_segment(lane)?;
                let seg = lane
                    .get_segment(new_seg_id)
                    .ok_or_else(|| corrupt("newly published active segment missing"))?;
                let end = SEGMENT_HEADER_BYTES
                    .checked_add(record_len)
                    .ok_or(LimboError::TooBig)?;
                (new_seg_id, seg, SEGMENT_HEADER_BYTES, end)
            }
        };

        let offset_u32 = u32::try_from(offset).map_err(|_| LimboError::TooBig)?;
        let handle = VersionHandle::pack(self.worker_id, seg_id, offset_u32)?;
        let header = encode_record_header(flags, payload_len_u32, commit_ts, prev);

        match &seg.storage {
            SegmentStorage::Active(bytes) => {
                let hdr_end = offset
                    .checked_add(RECORD_HEADER_BYTES)
                    .ok_or(LimboError::TooBig)?;
                let hdr_dst = bytes
                    .get(offset..hdr_end)
                    .ok_or_else(|| corrupt("active header destination out of bounds"))?;
                for (dst, &src) in hdr_dst.iter().zip(header.iter()) {
                    dst.store(src, Ordering::Relaxed);
                }
                let payload_dst = bytes
                    .get(hdr_end..end)
                    .ok_or_else(|| corrupt("active payload destination out of bounds"))?;
                for (dst, &src) in payload_dst.iter().zip(payload.iter()) {
                    dst.store(src, Ordering::Relaxed);
                }
            }
            SegmentStorage::Sealed(_) => {
                return Err(corrupt("active segment unexpectedly sealed"));
            }
        }

        // Update timestamp metadata and record counters before the Release publish fence.
        seg.min_commit_ts.fetch_min(commit_ts, Ordering::Relaxed);
        seg.max_commit_ts.fetch_max(commit_ts, Ordering::Relaxed);
        seg.record_count.fetch_add(1, Ordering::Relaxed);
        self.bank.total_records.fetch_add(1, Ordering::Relaxed);
        seg.committed_len.store(end, Ordering::Release);

        Ok(handle)
    }

    /// Seals this worker's currently active segment so subsequent appends open a new segment.
    pub fn seal_active(&mut self) {
        if let Some(lane) = self.bank.workers.get(usize::from(self.worker_id)) {
            let active_id = lane.active_segment_id.swap(NO_SEGMENT, Ordering::AcqRel);
            if active_id != NO_SEGMENT {
                if let Some(seg) = lane.get_segment(active_id) {
                    seg.seal();
                }
            }
        }
    }

    fn open_active_segment(&self, lane: &WorkerLane) -> Result<u32> {
        let seg_id = lane.next_segment_id.load(Ordering::Acquire);
        if seg_id >= VersionHandle::MAX_SEGMENTS {
            return Err(LimboError::IntegerOverflow);
        }
        let seg_bytes_u64 =
            u64::try_from(self.bank.segment_bytes).map_err(|_| LimboError::IntegerOverflow)?;
        self.bank.budget.take("undo slab segment", seg_bytes_u64)?;

        let mut buf = Vec::new();
        if buf.try_reserve_exact(self.bank.segment_bytes).is_err() {
            self.bank.budget.give(seg_bytes_u64);
            return Err(LimboError::OutOfMemory);
        }
        buf.resize_with(self.bank.segment_bytes, || AtomicU8::new(0));
        let seg_hdr = encode_segment_header(self.worker_id, 0);
        if let Some(dst) = buf.get(0..SEGMENT_HEADER_BYTES) {
            for (slot, &b) in dst.iter().zip(seg_hdr.iter()) {
                slot.store(b, Ordering::Relaxed);
            }
        }

        if let Err(e) = lane.publish(seg_id, Segment::new_active(buf.into_boxed_slice())) {
            self.bank.budget.give(seg_bytes_u64);
            return Err(e);
        }

        let next_id = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        lane.next_segment_id.store(next_id, Ordering::Release);
        lane.active_segment_id.store(seg_id, Ordering::Release);
        self.bank.live_segments.fetch_add(1, Ordering::AcqRel);
        Ok(seg_id)
    }

    fn append_overflow(
        &self,
        lane: &WorkerLane,
        commit_ts: u64,
        prev: VersionHandle,
        flags: u8,
        payload_len_u32: u32,
        payload: &[u8],
    ) -> Result<VersionHandle> {
        let seg_id = lane.next_segment_id.load(Ordering::Acquire);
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
        let handle = VersionHandle::pack(self.worker_id, seg_id, offset_u32)?;

        self.bank
            .budget
            .take("undo slab overflow segment", total_bytes_u64)?;

        let mut buf = Vec::new();
        if buf.try_reserve_exact(total_bytes).is_err() {
            self.bank.budget.give(total_bytes_u64);
            return Err(LimboError::OutOfMemory);
        }
        buf.extend_from_slice(&encode_segment_header(self.worker_id, SEG_FLAG_OVERFLOW));
        buf.extend_from_slice(&encode_record_header(
            flags,
            payload_len_u32,
            commit_ts,
            prev,
        ));
        buf.extend_from_slice(payload);

        let segment = Segment::new_sealed(buf.into_boxed_slice(), commit_ts, commit_ts, 1);
        if let Err(e) = lane.publish(seg_id, segment) {
            self.bank.budget.give(total_bytes_u64);
            return Err(e);
        }

        let next_id = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        lane.next_segment_id.store(next_id, Ordering::Release);
        self.bank.live_segments.fetch_add(1, Ordering::AcqRel);
        self.bank.total_records.fetch_add(1, Ordering::AcqRel);
        Ok(handle)
    }
}

impl Drop for WorkerSlab<'_> {
    fn drop(&mut self) {
        if let Some(lane) = self.bank.workers.get(usize::from(self.worker_id)) {
            lane.writer_busy.store(false, Ordering::Release);
        }
    }
}

/// Per-worker append-only segmented byte slab bank for MVCC undo deltas.
///
/// Readers resolve [`VersionHandle`]s via `&UndoSlabBank` with zero locks, zero `Arc`, zero
/// `Vec<u8>` clones, and zero `unsafe`.
pub struct UndoSlabBank {
    workers: Box<[WorkerLane]>,
    segment_bytes: usize,
    budget: Arc<BudgetBacking>,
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
        )
    }

    /// Creates a bank charging all allocated segment buffers to a shared [`Source`].
    pub fn with_source(
        worker_count: usize,
        segment_bytes: usize,
        source: Arc<dyn Source>,
    ) -> Result<Self> {
        Self::build(worker_count, segment_bytes, BudgetBacking::shared(source))
    }

    fn build(worker_count: usize, segment_bytes: usize, budget: BudgetBacking) -> Result<Self> {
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
        let mut workers = Vec::new();
        workers
            .try_reserve_exact(worker_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        workers.resize_with(worker_count, WorkerLane::new);
        Ok(Self {
            workers: workers.into_boxed_slice(),
            segment_bytes,
            budget: Arc::new(budget),
            live_segments: AtomicUsize::new(0),
            total_records: AtomicU64::new(0),
        })
    }

    /// Acquires exclusive structural write ownership of `worker_id`'s lane (lock-free CAS).
    /// Returns [`LimboError::Busy`] if another caller currently owns the same lane.
    pub fn acquire_worker(&self, worker_id: u16) -> Result<WorkerSlab<'_>> {
        let lane = self
            .workers
            .get(usize::from(worker_id))
            .ok_or_else(|| LimboError::InvalidArgument("worker_id out of range".into()))?;
        if lane
            .writer_busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(LimboError::Busy);
        }
        Ok(WorkerSlab {
            bank: self,
            worker_id,
        })
    }

    /// Convenience single-record append acquiring and releasing `worker_id`'s lane.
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

    /// Decodes `handle` into a zero-copy [`UndoDelta`] with zero locks, zero `Arc`, and zero
    /// heap allocations.
    #[inline]
    pub fn get(&self, handle: VersionHandle) -> Result<UndoDelta<'_>> {
        let (worker, segment, offset) = handle
            .unpack()
            .ok_or_else(|| corrupt("cannot read VersionHandle::NONE"))?;
        let lane = self
            .workers
            .get(worker)
            .ok_or_else(|| corrupt("VersionHandle worker out of range"))?;
        let seg_id = u32::try_from(segment)
            .map_err(|_| corrupt("VersionHandle segment exceeds u32 range"))?;
        let seg = lane
            .get_segment(seg_id)
            .ok_or_else(|| corrupt("VersionHandle points to missing or reclaimed segment"))?;
        seg.decode_at(offset)
    }

    /// Iteratively walks the version chain starting at `head` (newest-first) and returns the
    /// newest [`UndoDelta`] with `commit_ts <= snap_ts`, or `None` if the row did not yet exist
    /// at `snap_ts`.
    ///
    /// Bounded strictly by live record count (`CLAUDE.md §2, §11`) so cycles and corrupted links
    /// always return [`LimboError::Corrupt`] without recursing or looping forever.
    pub fn resolve_as_of(
        &self,
        head: VersionHandle,
        snap_ts: u64,
    ) -> Result<Option<UndoDelta<'_>>> {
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
            let delta = self.get(cur)?;
            if steps > 0 && delta.commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if delta.prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            prev_seen_ts = delta.commit_ts;
            cur = delta.prev;
            steps = steps.saturating_add(1);
        }
        usize::try_from(steps).map_err(|_| LimboError::IntegerOverflow)
    }

    /// Reclaims every segment whose `max_commit_ts <= low_watermark` in O(1) per segment,
    /// dropping its backing buffer and returning its exact bytes to the memory budget.
    pub fn reclaim(&mut self, low_watermark: u64) -> ReclaimStats {
        self.drop_segments(|_, _, segment| {
            segment.max_commit_ts.load(Ordering::Acquire) <= low_watermark
        })
    }

    /// Drops every live segment `dead` picks, by its lane's index and its id: its buffer freed, then
    /// its exact bytes given back to the memory budget.
    fn drop_segments(&mut self, dead: impl Fn(usize, u32, &Segment) -> bool) -> ReclaimStats {
        let mut stats = ReclaimStats::default();
        for (w_idx, lane) in self.workers.iter_mut().enumerate() {
            let mut at = lane.first_live.load(Ordering::Acquire);
            while let Some(segment) = lane.get_segment(at) {
                let id = at;
                at = segment.next_live.load(Ordering::Acquire);
                if !dead(w_idx, id, segment) {
                    continue;
                }
                let Some(segment) = lane.take_segment(id) else {
                    continue;
                };
                if lane.active_segment_id.load(Ordering::Acquire) == id {
                    lane.active_segment_id.store(NO_SEGMENT, Ordering::Release);
                }
                let cap = segment.capacity_bytes();
                let recs = u64::from(segment.record_count.load(Ordering::Acquire));
                drop(segment);
                self.budget.give(cap);
                self.live_segments.fetch_sub(1, Ordering::AcqRel);
                self.total_records.fetch_sub(recs, Ordering::AcqRel);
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

        let old_next = self.next_segment_ids()?;
        let pre_total_records = self.total_records.load(Ordering::Acquire);

        if total_kept == 0 {
            for head in heads.iter_mut() {
                *head = VersionHandle::NONE;
            }
            let dropped = self.drop_segments_before(&old_next);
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

        let materialized = match self.materialize_compacted_chunks(&chunk_plans) {
            Ok(chunks) => chunks,
            Err(e) => {
                self.budget.give(total_new_bytes);
                return Err(e);
            }
        };

        let compacted_segments = materialized.len();
        for (worker_id, seg_id, segment) in materialized {
            let lane = self
                .workers
                .get(usize::from(worker_id))
                .ok_or_else(|| corrupt("compacted worker lane missing"))?;
            lane.publish(seg_id, segment)?;
            let next_after = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            lane.next_segment_id.fetch_max(next_after, Ordering::AcqRel);
            self.live_segments.fetch_add(1, Ordering::AcqRel);
        }
        self.total_records.fetch_add(total_kept, Ordering::AcqRel);

        heads.copy_from_slice(&new_heads);
        let dropped = self.drop_segments_before(&old_next);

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
            let delta = self.get(cur)?;
            if steps > 0 && delta.commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if delta.prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }

            let mut satisfied = false;
            while snap_idx > 0 {
                let probe_idx = snap_idx.saturating_sub(1);
                let Some(&snap_ts) = sorted_snaps.get(probe_idx) else {
                    break;
                };
                if snap_ts >= delta.commit_ts {
                    snap_idx = probe_idx;
                    satisfied = true;
                } else {
                    break;
                }
            }

            if satisfied {
                let payload_len_u32 =
                    u32::try_from(delta.payload.len()).map_err(|_| LimboError::TooBig)?;
                kept.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                kept.push(PlannedRecord {
                    src_handle: cur,
                    commit_ts: delta.commit_ts,
                    flags: delta.flags,
                    payload_len_u32,
                });
            }

            prev_seen_ts = delta.commit_ts;
            cur = delta.prev;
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
    ) -> Result<Vec<(u16, u32, Segment)>> {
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
                let src = self.get(entry.src_handle)?;
                buf.extend_from_slice(&encode_record_header(
                    entry.flags,
                    entry.payload_len_u32,
                    entry.commit_ts,
                    entry.new_prev,
                ));
                src.payload.extend_into(&mut buf);
            }

            let record_count =
                u32::try_from(plan.entries.len()).map_err(|_| LimboError::IntegerOverflow)?;
            let segment = Segment::new_sealed(
                buf.into_boxed_slice(),
                plan.min_commit_ts,
                plan.max_commit_ts,
                record_count,
            );
            out.push((plan.worker_id, plan.seg_id, segment));
        }

        Ok(out)
    }

    /// The next segment id of each lane.
    fn next_segment_ids(&self) -> Result<Vec<u32>> {
        let mut ids = Vec::new();
        ids.try_reserve_exact(self.workers.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        ids.extend(
            self.workers
                .iter()
                .map(|lane| lane.next_segment_id.load(Ordering::Acquire)),
        );
        Ok(ids)
    }

    /// Drops every segment a lane made before its id in `next` ([`UndoSlabBank::next_segment_ids`]).
    fn drop_segments_before(&mut self, next: &[u32]) -> ReclaimStats {
        self.drop_segments(|w_idx, id, _| next.get(w_idx).is_some_and(|next| id < *next))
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
            total_candidates = total_candidates
                .checked_add(lane.sealed().count())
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
            // Segments published since they were counted wait for the next sweep.
            let room = total_candidates.saturating_sub(candidates.len());
            candidates.extend(lane.sealed().take(room).map(|seg_id| SealedCandidate {
                seg_id,
                worker,
                referenced: false,
            }));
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
            let delta = self.get(cur)?;
            if delta.prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            cur = delta.prev;
            steps = steps.saturating_add(1);
        }
        Ok(())
    }

    /// Reclaims every snapshotted sealed candidate segment in `marks` not marked reachable without
    /// rewriting surviving chains or blocking concurrent head-shard writers on active segments.
    pub fn drop_unreferenced_sealed_segments(&mut self, marks: &SealedGcMarkTable) -> (usize, u64) {
        let mut segments_reclaimed = 0usize;
        let mut bytes_reclaimed = 0u64;

        for candidate in &marks.candidates {
            if candidate.referenced {
                continue;
            }
            let Some(lane) = self.workers.get_mut(usize::from(candidate.worker)) else {
                continue;
            };
            let active = lane.active_segment_id.load(Ordering::Acquire);
            if candidate.seg_id == active {
                continue;
            }
            if let Some(seg) = lane.take_segment(candidate.seg_id) {
                let cap = seg.capacity_bytes();
                let recs = u64::from(seg.record_count.load(Ordering::Acquire));
                drop(seg);
                self.budget.give(cap);
                self.live_segments.fetch_sub(1, Ordering::AcqRel);
                self.total_records.fetch_sub(recs, Ordering::AcqRel);
                segments_reclaimed = segments_reclaimed.saturating_add(1);
                bytes_reclaimed = bytes_reclaimed.saturating_add(cap);
            }
        }

        (segments_reclaimed, bytes_reclaimed)
    }

    /// Returns timestamp bounds and occupancy metadata for `(worker_id, segment_id)` if live.
    pub fn segment_meta(&self, worker_id: u16, segment_id: u32) -> Option<SegmentMeta> {
        self.workers
            .get(usize::from(worker_id))?
            .get_segment(segment_id)
            .map(Segment::meta)
    }

    /// O(1) active-segment tail pop for an uncommitted detached undo record (used by rollback /
    /// `VTree::restore` on both success and refused-split failure paths).
    ///
    /// - If `handle` is the sole record in its segment (active or single-record overflow), drops
    ///   the segment immediately and returns its full capacity bytes to the memory budget.
    /// - If `handle` sits at the exact tail of an active segment with earlier records preceding
    ///   it, rewinds `committed_len` in place so subsequent appends immediately reuse those bytes.
    /// - Otherwise returns [`PopTailOutcome::NotAtTail`] without mutating state.
    pub fn pop_tail(&mut self, handle: VersionHandle) -> Result<PopTailOutcome> {
        let Some((worker, segment, offset)) = handle.unpack() else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let Some(lane) = self.workers.get_mut(worker) else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let Ok(seg_id) = u32::try_from(segment) else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let Some(seg) = lane.get_segment(seg_id) else {
            return Ok(PopTailOutcome::NotAtTail);
        };
        let committed = seg.committed_len.load(Ordering::Acquire);
        let delta = seg.decode_at(offset)?;
        let record_len = RECORD_HEADER_BYTES
            .checked_add(delta.payload.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let record_end = offset
            .checked_add(record_len)
            .ok_or(LimboError::IntegerOverflow)?;
        if record_end != committed {
            return Ok(PopTailOutcome::NotAtTail);
        }

        let count = seg.record_count.load(Ordering::Acquire);
        let active_id = lane.active_segment_id.load(Ordering::Acquire);
        if count == 1 && offset == SEGMENT_HEADER_BYTES {
            if let Some(removed) = lane.take_segment(seg_id) {
                let cap = removed.capacity_bytes();
                drop(removed);
                self.budget.give(cap);
                self.live_segments.fetch_sub(1, Ordering::AcqRel);
                self.total_records.fetch_sub(1, Ordering::AcqRel);
                if seg_id == active_id {
                    lane.active_segment_id.store(NO_SEGMENT, Ordering::Release);
                }
                return Ok(PopTailOutcome::SegmentFreed {
                    bytes_reclaimed: cap,
                });
            }
            return Ok(PopTailOutcome::NotAtTail);
        }
        if seg_id != active_id {
            return Ok(PopTailOutcome::NotAtTail);
        }
        seg.committed_len.store(offset, Ordering::Release);
        seg.record_count.fetch_sub(1, Ordering::AcqRel);
        self.total_records.fetch_sub(1, Ordering::AcqRel);
        Ok(PopTailOutcome::Rewound {
            bytes_reusable: record_len,
        })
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
    /// segments when memory budget permits.
    pub fn compact_for_per_head_snapshots(
        &mut self,
        open_snaps: &[u64],
        visible: u64,
        specs: &mut [PerHeadCompaction],
    ) -> Result<CompactionStats> {
        let mut snaps = Vec::new();
        snaps
            .try_reserve_exact(open_snaps.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        snaps.extend_from_slice(open_snaps);
        snaps.sort_unstable();
        snaps.dedup();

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
                self.plan_chain_with_cell_ts(spec.head, spec.cell_ts, &snaps, visible)?;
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
        let unreferenced =
            self.drop_segments(|w_idx, id, _| !referenced_segments.contains(&(w_idx, id)));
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
            for lane in self.workers.iter() {
                let active_id = lane.active_segment_id.swap(NO_SEGMENT, Ordering::AcqRel);
                if active_id != NO_SEGMENT {
                    if let Some(seg) = lane.get_segment(active_id) {
                        seg.seal();
                    }
                }
            }
            return Ok(CompactionStats {
                segments_reclaimed,
                bytes_reclaimed,
                records_kept: total_kept,
                records_dropped: pre_total_records.saturating_sub(total_kept),
                compacted_segments: 0,
            });
        }

        let old_next = self.next_segment_ids()?;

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

        let materialized = match self.materialize_compacted_chunks(&chunk_plans) {
            Ok(chunks) => chunks,
            Err(e) => {
                self.budget.give(total_new_bytes);
                return Err(e);
            }
        };

        let compacted_segments = materialized.len();
        for (worker_id, seg_id, segment) in materialized {
            let lane = self
                .workers
                .get(usize::from(worker_id))
                .ok_or_else(|| corrupt("compacted worker lane missing"))?;
            lane.publish(seg_id, segment)?;
            let next_after = seg_id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            lane.next_segment_id.fetch_max(next_after, Ordering::AcqRel);
            self.live_segments.fetch_add(1, Ordering::AcqRel);
        }
        self.total_records.fetch_add(total_kept, Ordering::AcqRel);

        for (spec, &new_head) in specs.iter_mut().zip(new_heads.iter()) {
            spec.head = new_head;
        }
        let copied = self.drop_segments_before(&old_next);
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
    ) -> Result<(Vec<VersionHandle>, Vec<PlannedRecord>, bool)> {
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
            let delta = self.get(cur)?;
            if steps > 0 && delta.commit_ts > prev_seen_ts {
                return Err(corrupt("non-monotonic commit_ts in undo version chain"));
            }
            if delta.prev == cur {
                return Err(corrupt("self-referential handle in undo version chain"));
            }
            let payload_len_u32 =
                u32::try_from(delta.payload.len()).map_err(|_| LimboError::TooBig)?;
            all_handles
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            all_records
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            all_handles.push(cur);
            all_records.push(PlannedRecord {
                src_handle: cur,
                commit_ts: delta.commit_ts,
                flags: delta.flags,
                payload_len_u32,
            });
            prev_seen_ts = delta.commit_ts;
            cur = delta.prev;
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
        let mut bank2 = UndoSlabBank::with_config(UndoSlabConfig {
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
            let mut bank = UndoSlabBank::with_config(UndoSlabConfig {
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
                let next = lane.next_segment_id.load(Ordering::Acquire);
                let filled: Vec<u32> = (0..next)
                    .filter(|id| lane.get_segment(*id).is_some())
                    .collect();
                let forwards: Vec<u32> = lane.live().map(|(id, _)| id).collect();
                assert_eq!(forwards, filled, "after change {ts}");
                let mut backwards = Vec::new();
                let mut at = lane.last_live.load(Ordering::Acquire);
                while let Some(segment) = lane.get_segment(at) {
                    backwards.push(at);
                    at = segment.prev_live.load(Ordering::Acquire);
                }
                backwards.reverse();
                assert_eq!(backwards, filled, "after change {ts}");
                let active = lane.active_segment_id.load(Ordering::Acquire);
                let sealed: Vec<u32> = filled
                    .iter()
                    .copied()
                    .filter(|id| *id != active && lane.get_segment(*id).unwrap().is_sealed())
                    .collect();
                assert_eq!(
                    lane.sealed().collect::<Vec<_>>(),
                    sealed,
                    "after change {ts}"
                );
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
}
