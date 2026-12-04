//! Single-encode, zero-copy [`CommitEnvelope`] backed by pooled immutable byte slabs
//! (`docs/CONCURRENCY_DESIGN.md`, Phase 3 Item 3.1).
//!
//! A transaction's write set (`Put`, `Remove`, `Header`, `EscrowAdd`) is serialized and
//! XXH3-64 checksummed once into a pre-allocated slab inside [`EnvelopeSlabPool`]. Downstream
//! stages (Resolver, VirtualLog, Log-Tail Overlay, Materializer, feeds) consume zero-copy
//! [`EnvelopeSlice`] views and [`SlabSliceRef`] key coordinates without re-encoding or copying
//! key bytes.

use crate::error::{BudgetFull, LimboError};
use crate::storage::MachineProfile;
use crate::Result;

/// Magic bytes for Amphora Commit Envelope v1 (`b"ACE1"` LE).
pub const ENVELOPE_MAGIC: u32 = 0x3145_4341;
const ENVELOPE_MAGIC_BYTES: [u8; 4] = ENVELOPE_MAGIC.to_le_bytes();

/// Wire format version for [`CommitEnvelope`].
pub const ENVELOPE_VERSION: u8 = 1;

/// Exact fixed byte width of a [`CommitEnvelope`] header (`0..48`):
/// `magic(4) + version(1) + flags(1) + reserved(2) + op_count(4) + payload_len(4) +
/// txn_id(8) + snap_ts(8) + payload_checksum(8) + header_checksum(8)`.
pub const ENVELOPE_HEADER_BYTES: usize = 48;

/// Prefix of the header covered by `header_checksum` (`0..40`).
const HEADER_HASHED_LEN: usize = 40;

/// Byte range of `payload_len` inside a [`CommitEnvelope`] header
/// (`magic(4) + version(1) + flags(1) + reserved(2) + op_count(4)` precede it).
const HEADER_PAYLOAD_LEN_OFFSET: usize = 12;
const HEADER_PAYLOAD_LEN_END: usize = 16;

/// Reads the unauthenticated `payload_len` field from the start of an encoded [`CommitEnvelope`]
/// frame so stream decoders can slice a candidate frame before calling [`EnvelopeSlice::decode`].
/// Returns `None` when fewer than [`ENVELOPE_HEADER_BYTES`] bytes are present.
#[inline]
#[must_use]
pub fn peek_envelope_payload_len(bytes: &[u8]) -> Option<u32> {
    if bytes.len() < ENVELOPE_HEADER_BYTES {
        return None;
    }
    let raw: [u8; 4] = bytes
        .get(HEADER_PAYLOAD_LEN_OFFSET..HEADER_PAYLOAD_LEN_END)?
        .try_into()
        .ok()?;
    Some(u32::from_le_bytes(raw))
}

/// Minimum encoded byte width of one [`EnvelopeOp`] (`Remove` with 0-byte key = 13 bytes).
pub const MIN_ENVELOPE_OP_BYTES: usize = 13;

/// Fixed byte width of a `Header` op (`tree(8) + kind(1) + field(4) + value(8)`).
const HEADER_OP_BYTES: usize = 21;

/// Fixed overhead of an `EscrowAdd` op excluding key bytes
/// (`tree(8) + kind(1) + key_len(4) + column(2) + delta(8) + min_bound(8)`).
const ESCROW_OP_FIXED_BYTES: usize = 31;

/// Fixed overhead of a `Put` op excluding key and value bytes
/// (`tree(8) + kind(1) + key_len(4) + val_len(4)`).
const PUT_OP_FIXED_BYTES: usize = 17;

/// Byte offset of `key` inside `Put`, `Remove`, and `EscrowAdd` op records
/// (`tree(8) + kind(1) + key_len(4)`).
const OP_KEY_DATA_OFFSET: usize = 13;

const KIND_PUT: u8 = 1;
const KIND_REMOVE: u8 = 2;
const KIND_HEADER: u8 = 3;
const KIND_ESCROW_ADD: u8 = 4;

fn corrupt(msg: &str) -> LimboError {
    LimboError::Corrupt(format!("commit_envelope: {msg}"))
}

/// Big-endian 8-byte key prefix padded with trailing zero bytes.
///
/// Preserves exact lexicographic ordering for any byte-slice comparison whenever two prefixes
/// differ, and exact total ordering for keys of length `<= 8` when paired with key length.
#[inline]
#[must_use]
pub fn key_prefix_u64(key: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = key.len().min(8);
    if let (Some(dst), Some(src)) = (buf.get_mut(..n), key.get(..n)) {
        dst.copy_from_slice(src);
    }
    u64::from_be_bytes(buf)
}

/// Coordinate referencing an immutable byte slice inside an [`EnvelopeSlabPool`].
///
/// 16 bytes, `Copy`, zero heap allocation, zero `Arc`. Carries `generation` so a stale
/// reference into a recycled slab fails closed instead of aliasing newer bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct SlabSliceRef {
    pub slab_id: u32,
    pub generation: u32,
    pub offset: u32,
    pub len: u32,
}

/// Zero-copy borrowed operation encoded inside a [`CommitEnvelope`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnvelopeOp<'a> {
    Put {
        tree: u64,
        key: &'a [u8],
        value: &'a [u8],
    },
    Remove {
        tree: u64,
        key: &'a [u8],
    },
    Header {
        field: u32,
        value: u64,
    },
    EscrowAdd {
        tree: u64,
        key: &'a [u8],
        column: u16,
        delta: i64,
        min_bound: i64,
    },
}

/// Zero-copy key span located inside an encoded [`CommitEnvelope`].
///
/// `key_offset` is relative to byte `0` of the enclosing envelope frame so callers can compute a
/// direct [`SlabSliceRef`] into the immutable slab without copying key bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnvelopeKeySpan<'a> {
    pub tree: u64,
    pub key_offset: u32,
    pub key_len: u32,
    pub key: &'a [u8],
}

/// Compact handle for a single-encoded [`CommitEnvelope`] inside an [`EnvelopeSlabPool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitEnvelope {
    pub slice_ref: SlabSliceRef,
    pub txn_id: u64,
    pub snap_ts: u64,
    pub op_count: u32,
    pub payload_len: u32,
    pub payload_checksum: u64,
    pub header_checksum: u64,
}

/// Exact encoded byte length of one [`EnvelopeOp`].
pub fn op_encoded_len(op: &EnvelopeOp<'_>) -> Result<usize> {
    match op {
        EnvelopeOp::Put { key, value, .. } => {
            let _ = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
            let _ = u32::try_from(value.len()).map_err(|_| LimboError::TooBig)?;
            PUT_OP_FIXED_BYTES
                .checked_add(key.len())
                .and_then(|n| n.checked_add(value.len()))
                .ok_or(LimboError::TooBig)
        }
        EnvelopeOp::Remove { key, .. } => {
            let _ = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
            MIN_ENVELOPE_OP_BYTES
                .checked_add(key.len())
                .ok_or(LimboError::TooBig)
        }
        EnvelopeOp::Header { .. } => Ok(HEADER_OP_BYTES),
        EnvelopeOp::EscrowAdd { key, .. } => {
            let _ = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
            ESCROW_OP_FIXED_BYTES
                .checked_add(key.len())
                .ok_or(LimboError::TooBig)
        }
    }
}

/// Exact encoded byte length of a full [`CommitEnvelope`] frame for `ops`.
pub fn envelope_encoded_len(ops: &[EnvelopeOp<'_>]) -> Result<usize> {
    let _ = u32::try_from(ops.len()).map_err(|_| LimboError::TooBig)?;
    let mut payload_len = 0usize;
    for op in ops {
        let add = op_encoded_len(op)?;
        payload_len = payload_len.checked_add(add).ok_or(LimboError::TooBig)?;
    }
    let _ = u32::try_from(payload_len).map_err(|_| LimboError::TooBig)?;
    ENVELOPE_HEADER_BYTES
        .checked_add(payload_len)
        .ok_or(LimboError::TooBig)
}

fn write_bytes(dst: &mut [u8], at: &mut usize, src: &[u8]) -> Result<()> {
    let end = at.checked_add(src.len()).ok_or(LimboError::TooBig)?;
    let slot = dst
        .get_mut(*at..end)
        .ok_or_else(|| corrupt("envelope encode destination buffer too small"))?;
    slot.copy_from_slice(src);
    *at = end;
    Ok(())
}

struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireReader<'a> {
    const fn new(buf: &'a [u8], start: usize) -> Self {
        Self { buf, pos: start }
    }

    const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).and_then(|b| b.first().copied())
    }

    fn u16(&mut self) -> Option<u16> {
        let b: [u8; 2] = self.take(2)?.try_into().ok()?;
        Some(u16::from_le_bytes(b))
    }

    fn u32_raw(&mut self) -> Option<u32> {
        let b: [u8; 4] = self.take(4)?.try_into().ok()?;
        Some(u32::from_le_bytes(b))
    }

    fn u32_usize(&mut self) -> Option<usize> {
        usize::try_from(self.u32_raw()?).ok()
    }

    fn u64(&mut self) -> Option<u64> {
        let b: [u8; 8] = self.take(8)?.try_into().ok()?;
        Some(u64::from_le_bytes(b))
    }

    fn i64(&mut self) -> Option<i64> {
        let b: [u8; 8] = self.take(8)?.try_into().ok()?;
        Some(i64::from_le_bytes(b))
    }
}

fn decode_one_op<'a>(
    r: &mut WireReader<'a>,
) -> Result<(EnvelopeOp<'a>, Option<EnvelopeKeySpan<'a>>)> {
    let bad = || corrupt("malformed envelope operation stream");
    let op_start = r.pos;
    let tree = r.u64().ok_or_else(bad)?;
    let kind = r.u8().ok_or_else(bad)?;
    match kind {
        KIND_PUT => {
            let klen_raw = r.u32_raw().ok_or_else(bad)?;
            let klen = usize::try_from(klen_raw).map_err(|_| bad())?;
            let key_offset = op_start
                .checked_add(OP_KEY_DATA_OFFSET)
                .and_then(|o| u32::try_from(o).ok())
                .ok_or_else(bad)?;
            let key = r.take(klen).ok_or_else(bad)?;
            let vlen = r.u32_usize().ok_or_else(bad)?;
            let value = r.take(vlen).ok_or_else(bad)?;
            Ok((
                EnvelopeOp::Put { tree, key, value },
                Some(EnvelopeKeySpan {
                    tree,
                    key_offset,
                    key_len: klen_raw,
                    key,
                }),
            ))
        }
        KIND_REMOVE => {
            let klen_raw = r.u32_raw().ok_or_else(bad)?;
            let klen = usize::try_from(klen_raw).map_err(|_| bad())?;
            let key_offset = op_start
                .checked_add(OP_KEY_DATA_OFFSET)
                .and_then(|o| u32::try_from(o).ok())
                .ok_or_else(bad)?;
            let key = r.take(klen).ok_or_else(bad)?;
            Ok((
                EnvelopeOp::Remove { tree, key },
                Some(EnvelopeKeySpan {
                    tree,
                    key_offset,
                    key_len: klen_raw,
                    key,
                }),
            ))
        }
        KIND_HEADER => {
            if tree != 0 {
                return Err(corrupt("header op must have zero tree id"));
            }
            let field = r.u32_raw().ok_or_else(bad)?;
            let value = r.u64().ok_or_else(bad)?;
            Ok((EnvelopeOp::Header { field, value }, None))
        }
        KIND_ESCROW_ADD => {
            let klen_raw = r.u32_raw().ok_or_else(bad)?;
            let klen = usize::try_from(klen_raw).map_err(|_| bad())?;
            let key_offset = op_start
                .checked_add(OP_KEY_DATA_OFFSET)
                .and_then(|o| u32::try_from(o).ok())
                .ok_or_else(bad)?;
            let key = r.take(klen).ok_or_else(bad)?;
            let column = r.u16().ok_or_else(bad)?;
            let delta = r.i64().ok_or_else(bad)?;
            let min_bound = r.i64().ok_or_else(bad)?;
            Ok((
                EnvelopeOp::EscrowAdd {
                    tree,
                    key,
                    column,
                    delta,
                    min_bound,
                },
                Some(EnvelopeKeySpan {
                    tree,
                    key_offset,
                    key_len: klen_raw,
                    key,
                }),
            ))
        }
        _ => Err(bad()),
    }
}

/// Validated zero-copy borrowed view over an encoded [`CommitEnvelope`] byte frame.
///
/// Constructed only after authenticating both XXH3-64 checksums and validating every op in the
/// payload (or directly from a freshly single-encoded slab), so callers borrow key and value
/// slices straight from the slab with zero heap allocations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnvelopeSlice<'a> {
    bytes: &'a [u8],
    txn_id: u64,
    snap_ts: u64,
    op_count: u32,
    payload_len: u32,
    payload_checksum: u64,
    header_checksum: u64,
}

impl<'a> EnvelopeSlice<'a> {
    /// Fail-closed decoder validating header checksum, magic, version, reserved fields, exact
    /// frame length, payload XXH3-64 checksum, and structural validity of every encoded operation.
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < ENVELOPE_HEADER_BYTES {
            return Err(corrupt("truncated envelope header"));
        }
        let hashed_header = bytes
            .get(..HEADER_HASHED_LEN)
            .ok_or_else(|| corrupt("missing header hash prefix"))?;
        let stored_hdr_sum_bytes: [u8; 8] = bytes
            .get(HEADER_HASHED_LEN..ENVELOPE_HEADER_BYTES)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| corrupt("missing header checksum"))?;
        let header_checksum = u64::from_le_bytes(stored_hdr_sum_bytes);
        let computed_hdr_sum = twox_hash::XxHash3_64::oneshot(hashed_header);
        if computed_hdr_sum != header_checksum {
            return Err(corrupt("envelope header XXH3-64 checksum mismatch"));
        }

        let mut r = WireReader::new(hashed_header, 0);
        let magic = r
            .u32_raw()
            .ok_or_else(|| corrupt("truncated envelope magic"))?;
        if magic != ENVELOPE_MAGIC {
            return Err(corrupt("unexpected envelope magic"));
        }
        let version = r
            .u8()
            .ok_or_else(|| corrupt("truncated envelope version"))?;
        if version != ENVELOPE_VERSION {
            return Err(corrupt("unsupported envelope version"));
        }
        let flags = r.u8().ok_or_else(|| corrupt("truncated envelope flags"))?;
        if flags != 0 {
            return Err(corrupt("envelope has nonzero reserved flags"));
        }
        let reserved = r
            .u16()
            .ok_or_else(|| corrupt("truncated envelope reserved field"))?;
        if reserved != 0 {
            return Err(corrupt("envelope has nonzero reserved bytes"));
        }
        let op_count = r
            .u32_raw()
            .ok_or_else(|| corrupt("truncated envelope op_count"))?;
        let payload_len = r
            .u32_raw()
            .ok_or_else(|| corrupt("truncated envelope payload_len"))?;
        let txn_id = r
            .u64()
            .ok_or_else(|| corrupt("truncated envelope txn_id"))?;
        let snap_ts = r
            .u64()
            .ok_or_else(|| corrupt("truncated envelope snap_ts"))?;
        let payload_checksum = r
            .u64()
            .ok_or_else(|| corrupt("truncated envelope payload_checksum"))?;

        let payload_len_usize =
            usize::try_from(payload_len).map_err(|_| corrupt("envelope payload_len overflow"))?;
        let expected_total = ENVELOPE_HEADER_BYTES
            .checked_add(payload_len_usize)
            .ok_or_else(|| corrupt("envelope frame length overflow"))?;
        if bytes.len() != expected_total {
            return Err(corrupt("envelope length does not match payload_len"));
        }

        let op_count_usize =
            usize::try_from(op_count).map_err(|_| corrupt("envelope op_count overflow"))?;
        let max_ops = payload_len_usize
            .checked_div(MIN_ENVELOPE_OP_BYTES)
            .unwrap_or(0);
        if op_count_usize > max_ops {
            return Err(corrupt("envelope op_count exceeds payload capacity"));
        }
        if op_count_usize == 0 && payload_len_usize != 0 {
            return Err(corrupt("empty envelope carries nonzero payload"));
        }

        let payload = bytes
            .get(ENVELOPE_HEADER_BYTES..)
            .ok_or_else(|| corrupt("envelope payload slice out of range"))?;
        let computed_payload_sum = twox_hash::XxHash3_64::oneshot(payload);
        if computed_payload_sum != payload_checksum {
            return Err(corrupt("envelope payload XXH3-64 checksum mismatch"));
        }

        // Structural validation pass at the boundary so downstream iterators never see
        // malformed op streams.
        let mut op_reader = WireReader::new(bytes, ENVELOPE_HEADER_BYTES);
        for _ in 0..op_count_usize {
            let _ = decode_one_op(&mut op_reader)?;
        }
        if op_reader.remaining() != 0 {
            return Err(corrupt("trailing bytes after declared op_count"));
        }

        Ok(Self {
            bytes,
            txn_id,
            snap_ts,
            op_count,
            payload_len,
            payload_checksum,
            header_checksum,
        })
    }

    #[inline]
    #[must_use]
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    #[inline]
    #[must_use]
    pub const fn txn_id(&self) -> u64 {
        self.txn_id
    }

    #[inline]
    #[must_use]
    pub const fn snap_ts(&self) -> u64 {
        self.snap_ts
    }

    #[inline]
    #[must_use]
    pub const fn op_count(&self) -> u32 {
        self.op_count
    }

    #[inline]
    #[must_use]
    pub const fn payload_len(&self) -> u32 {
        self.payload_len
    }

    #[inline]
    #[must_use]
    pub const fn payload_checksum(&self) -> u64 {
        self.payload_checksum
    }

    #[inline]
    #[must_use]
    pub const fn header_checksum(&self) -> u64 {
        self.header_checksum
    }

    /// Where `part`, a key or value one of this frame's [`EnvelopeOp`]s borrowed, starts, counted
    /// from byte `0` of the frame: its zero-copy coordinate. [`LimboError::Corrupt`] for bytes
    /// that are not inside the frame.
    pub fn offset_of(&self, part: &[u8]) -> Result<u32> {
        let at = part
            .as_ptr()
            .addr()
            .checked_sub(self.bytes.as_ptr().addr())
            .ok_or_else(|| corrupt("a slice starts before the envelope frame"))?;
        let end = at
            .checked_add(part.len())
            .ok_or_else(|| corrupt("a slice's end overflows"))?;
        if end > self.bytes.len() {
            return Err(corrupt("a slice runs past the envelope frame"));
        }
        u32::try_from(at).map_err(|_| corrupt("a slice offset exceeds u32"))
    }

    /// Zero-copy streaming iterator over every encoded [`EnvelopeOp`].
    #[inline]
    #[must_use]
    pub fn ops(&self) -> EnvelopeOpIter<'a> {
        EnvelopeOpIter {
            reader: WireReader::new(self.bytes, ENVELOPE_HEADER_BYTES),
            remaining_ops: usize::try_from(self.op_count).unwrap_or(0),
        }
    }

    /// Zero-copy streaming iterator over every row-key-bearing operation (`Put`, `Remove`,
    /// `EscrowAdd`), yielding each key's offset relative to byte `0` of this envelope frame.
    #[inline]
    #[must_use]
    pub fn key_spans(&self) -> EnvelopeKeySpanIter<'a> {
        EnvelopeKeySpanIter {
            reader: WireReader::new(self.bytes, ENVELOPE_HEADER_BYTES),
            remaining_ops: usize::try_from(self.op_count).unwrap_or(0),
        }
    }
}

/// Zero-copy iterator over [`EnvelopeOp`] items inside an [`EnvelopeSlice`].
pub struct EnvelopeOpIter<'a> {
    reader: WireReader<'a>,
    remaining_ops: usize,
}

impl<'a> Iterator for EnvelopeOpIter<'a> {
    type Item = Result<EnvelopeOp<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining_ops == 0 {
            return None;
        }
        self.remaining_ops = self.remaining_ops.saturating_sub(1);
        Some(decode_one_op(&mut self.reader).map(|(op, _)| op))
    }
}

/// Zero-copy iterator over row keys inside an [`EnvelopeSlice`].
pub struct EnvelopeKeySpanIter<'a> {
    reader: WireReader<'a>,
    remaining_ops: usize,
}

impl<'a> Iterator for EnvelopeKeySpanIter<'a> {
    type Item = Result<EnvelopeKeySpan<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.remaining_ops > 0 {
            self.remaining_ops = self.remaining_ops.saturating_sub(1);
            match decode_one_op(&mut self.reader) {
                Ok((_, Some(span))) => return Some(Ok(span)),
                Ok((_, None)) => continue,
                Err(err) => return Some(Err(err)),
            }
        }
        None
    }
}

/// Single-owner pre-allocated immutable-once-written slab inside [`EnvelopeSlabPool`].
struct SlabSlot {
    bytes: Box<[u8]>,
    len: usize,
    generation: u32,
    max_commit_ts: u64,
    unmarked_count: u32,
    sealed: bool,
}

impl SlabSlot {
    fn new(slab_bytes: usize) -> Result<Self> {
        let mut buf = Vec::new();
        buf.try_reserve_exact(slab_bytes)
            .map_err(|_| LimboError::OutOfMemory)?;
        buf.resize(slab_bytes, 0);
        Ok(Self {
            bytes: buf.into_boxed_slice(),
            len: 0,
            generation: 1,
            max_commit_ts: 0,
            unmarked_count: 0,
            sealed: false,
        })
    }

    fn next_generation(cur: u32) -> u32 {
        let bumped = cur.wrapping_add(1);
        if bumped == 0 {
            1
        } else {
            bumped
        }
    }

    fn recycle(&mut self) {
        self.len = 0;
        self.generation = Self::next_generation(self.generation);
        self.max_commit_ts = 0;
        self.unmarked_count = 0;
        self.sealed = false;
    }
}

/// Single-owner byte-bounded pool of reusable slabs for single-encode [`CommitEnvelope`] frames.
///
/// Allocates `slab_count` slabs of `slab_bytes` once at construction and recycles them in O(1)
/// as `oldest_active_snap` advances past each slab's `max_commit_ts`, achieving 0 heap
/// allocations per transaction in steady state.
pub struct EnvelopeSlabPool {
    slabs: Box<[SlabSlot]>,
    active_slab: usize,
    slab_bytes: usize,
    encode_calls: u64,
}

impl EnvelopeSlabPool {
    /// Allocates a bounded pool of `slab_count` contiguous slabs, each `slab_bytes` wide.
    pub fn new(slab_bytes: usize, slab_count: usize) -> Result<Self> {
        if slab_bytes < ENVELOPE_HEADER_BYTES {
            return Err(LimboError::InvalidArgument(format!(
                "slab_bytes ({slab_bytes}) must be at least {ENVELOPE_HEADER_BYTES}"
            )));
        }
        if u32::try_from(slab_bytes).is_err() {
            return Err(LimboError::InvalidArgument(
                "slab_bytes exceeds u32 offset range".into(),
            ));
        }
        if slab_count == 0 || u32::try_from(slab_count).is_err() {
            return Err(LimboError::InvalidArgument(
                "slab_count must be within 1..=u32::MAX".into(),
            ));
        }
        let mut slabs = Vec::new();
        slabs
            .try_reserve_exact(slab_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..slab_count {
            slabs.push(SlabSlot::new(slab_bytes)?);
        }
        Ok(Self {
            slabs: slabs.into_boxed_slice(),
            active_slab: 0,
            slab_bytes,
            encode_calls: 0,
        })
    }

    /// Derives slab size directly from [`MachineProfile::slab_align_bytes`] (zero picked
    /// constants).
    pub fn for_profile(profile: &MachineProfile, slab_count: usize) -> Result<Self> {
        Self::new(profile.slab_align_bytes(), slab_count)
    }

    /// Encodes and XXH3-64 checksums `ops` **once** directly into a pooled slab, incrementing
    /// [`EnvelopeSlabPool::encode_calls`] by 1.
    ///
    /// Refuses with [`LimboError::MemoryBudget`] if the frame exceeds `slab_bytes` or every slab
    /// is currently pinned by un-reclaimed commits.
    pub fn encode(
        &mut self,
        txn_id: u64,
        snap_ts: u64,
        ops: &[EnvelopeOp<'_>],
    ) -> Result<CommitEnvelope> {
        let total_len = envelope_encoded_len(ops)?;
        let op_count = u32::try_from(ops.len()).map_err(|_| LimboError::TooBig)?;
        let payload_len_usize = total_len
            .checked_sub(ENVELOPE_HEADER_BYTES)
            .ok_or(LimboError::TooBig)?;
        let payload_len = u32::try_from(payload_len_usize).map_err(|_| LimboError::TooBig)?;

        if total_len > self.slab_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "commit_envelope_slab",
                asked: u64::try_from(total_len).unwrap_or(u64::MAX),
                held: u64::try_from(self.total_used_bytes()).unwrap_or(u64::MAX),
                limit: u64::try_from(self.slab_bytes).unwrap_or(u64::MAX),
            })));
        }

        let target_slab = self.select_slab_for(total_len)?;
        let slab = self
            .slabs
            .get_mut(target_slab)
            .ok_or_else(|| corrupt("selected slab index out of bounds"))?;
        let start = slab.len;
        let end = start.checked_add(total_len).ok_or(LimboError::TooBig)?;
        let frame = slab
            .bytes
            .get_mut(start..end)
            .ok_or_else(|| corrupt("slab write range out of bounds"))?;

        let (payload_checksum, header_checksum) =
            encode_frame_into(frame, txn_id, snap_ts, op_count, payload_len, ops)?;

        slab.len = end;
        slab.unmarked_count = slab.unmarked_count.saturating_add(1);
        let generation = slab.generation;
        self.active_slab = target_slab;
        self.encode_calls = self.encode_calls.saturating_add(1);

        let slab_id = u32::try_from(target_slab).map_err(|_| LimboError::IntegerOverflow)?;
        let offset = u32::try_from(start).map_err(|_| LimboError::IntegerOverflow)?;
        let len = u32::try_from(total_len).map_err(|_| LimboError::IntegerOverflow)?;

        Ok(CommitEnvelope {
            slice_ref: SlabSliceRef {
                slab_id,
                generation,
                offset,
                len,
            },
            txn_id,
            snap_ts,
            op_count,
            payload_len,
            payload_checksum,
            header_checksum,
        })
    }

    fn select_slab_for(&mut self, total_len: usize) -> Result<usize> {
        if let Some(cur) = self.slabs.get(self.active_slab) {
            if !cur.sealed {
                if let Some(after) = cur.len.checked_add(total_len) {
                    if after <= self.slab_bytes {
                        return Ok(self.active_slab);
                    }
                }
            }
        }
        if let Some(cur) = self.slabs.get_mut(self.active_slab) {
            if cur.len > 0 {
                cur.sealed = true;
            }
        }

        let count = self.slabs.len();
        for step in 1..=count {
            let cand = self
                .active_slab
                .checked_add(step)
                .and_then(|v| v.checked_rem(count))
                .unwrap_or(0);
            if let Some(slot) = self.slabs.get(cand) {
                if slot.len == 0 && !slot.sealed {
                    return Ok(cand);
                }
            }
        }

        Err(LimboError::MemoryBudget(Box::new(BudgetFull {
            what: "commit_envelope_pool",
            asked: u64::try_from(total_len).unwrap_or(u64::MAX),
            held: u64::try_from(self.total_used_bytes()).unwrap_or(u64::MAX),
            limit: u64::try_from(self.total_bytes()).unwrap_or(u64::MAX),
        })))
    }

    /// Borrows a validated zero-copy [`EnvelopeSlice`] directly from the slab pool.
    pub fn slice(&self, envelope: CommitEnvelope) -> Result<EnvelopeSlice<'_>> {
        let bytes = self
            .bytes(envelope.slice_ref)
            .ok_or_else(|| corrupt("stale or out-of-range envelope slab reference"))?;
        Ok(EnvelopeSlice {
            bytes,
            txn_id: envelope.txn_id,
            snap_ts: envelope.snap_ts,
            op_count: envelope.op_count,
            payload_len: envelope.payload_len,
            payload_checksum: envelope.payload_checksum,
            header_checksum: envelope.header_checksum,
        })
    }

    /// Zero-copy slice borrow for any valid [`SlabSliceRef`] (envelope or key sub-slice).
    /// Returns `None` if the slab has been recycled (`generation` mismatch) or bounds are invalid.
    #[inline]
    #[must_use]
    pub fn bytes(&self, slice_ref: SlabSliceRef) -> Option<&[u8]> {
        let slab_idx = usize::try_from(slice_ref.slab_id).ok()?;
        let slab = self.slabs.get(slab_idx)?;
        if slab.generation != slice_ref.generation {
            return None;
        }
        let start = usize::try_from(slice_ref.offset).ok()?;
        let len = usize::try_from(slice_ref.len).ok()?;
        let end = start.checked_add(len)?;
        if end > slab.len {
            return None;
        }
        slab.bytes.get(start..end)
    }

    /// Builds a direct [`SlabSliceRef`] for a key located at `key_offset..key_offset + key_len`
    /// inside `envelope`, allowing resolvers to reference immutable key bytes without copying.
    pub fn key_slice_ref(
        &self,
        envelope: CommitEnvelope,
        key_offset: u32,
        key_len: u32,
    ) -> Result<SlabSliceRef> {
        let end_rel = key_offset
            .checked_add(key_len)
            .ok_or_else(|| corrupt("key slice relative overflow"))?;
        if end_rel > envelope.slice_ref.len {
            return Err(corrupt("key slice extends past envelope frame"));
        }
        let abs_off = envelope
            .slice_ref
            .offset
            .checked_add(key_offset)
            .ok_or_else(|| corrupt("key slice slab offset overflow"))?;
        let candidate = SlabSliceRef {
            slab_id: envelope.slice_ref.slab_id,
            generation: envelope.slice_ref.generation,
            offset: abs_off,
            len: key_len,
        };
        if self.bytes(candidate).is_none() {
            return Err(corrupt("stale envelope reference in key_slice_ref"));
        }
        Ok(candidate)
    }

    /// Associates a settled `commit_ts` (or abort `0` if aborted immediately) with `envelope`'s
    /// slab so [`EnvelopeSlabPool::reclaim_through`] can recycle the slab once `oldest_active_snap`
    /// passes every commit stored in it.
    pub fn mark_commit_ts(&mut self, envelope: CommitEnvelope, commit_ts: u64) -> Result<()> {
        let slab_idx =
            usize::try_from(envelope.slice_ref.slab_id).map_err(|_| corrupt("slab_id overflow"))?;
        let slab = self
            .slabs
            .get_mut(slab_idx)
            .ok_or_else(|| corrupt("unknown slab_id"))?;
        if slab.generation != envelope.slice_ref.generation {
            return Err(corrupt("stale envelope generation on mark_commit_ts"));
        }
        slab.unmarked_count = slab.unmarked_count.saturating_sub(1);
        if commit_ts > slab.max_commit_ts {
            slab.max_commit_ts = commit_ts;
        }
        Ok(())
    }

    /// Recycles every slab whose envelopes are all marked and have `max_commit_ts <= oldest_active_snap`.
    /// Returns the number of slabs recycled (0 heap allocations / deallocations).
    pub fn reclaim_through(&mut self, oldest_active_snap: u64) -> usize {
        let mut reclaimed = 0usize;
        for slab in self.slabs.iter_mut() {
            if slab.len > 0 && slab.unmarked_count == 0 && slab.max_commit_ts <= oldest_active_snap
            {
                slab.recycle();
                reclaimed = reclaimed.saturating_add(1);
            }
        }
        reclaimed
    }

    fn total_used_bytes(&self) -> usize {
        let mut used = 0usize;
        for slab in self.slabs.iter() {
            used = used.saturating_add(slab.len);
        }
        used
    }

    /// Exact number of times this pool encoded and checksummed a [`CommitEnvelope`].
    #[inline]
    #[must_use]
    pub const fn encode_calls(&self) -> u64 {
        self.encode_calls
    }

    #[inline]
    #[must_use]
    pub const fn total_bytes(&self) -> usize {
        self.slab_bytes.saturating_mul(self.slabs.len())
    }

    #[inline]
    #[must_use]
    pub const fn slab_bytes(&self) -> usize {
        self.slab_bytes
    }

    #[inline]
    #[must_use]
    pub const fn slab_count(&self) -> usize {
        self.slabs.len()
    }

    #[inline]
    #[must_use]
    pub fn live_slabs(&self) -> usize {
        let mut live = 0usize;
        for slab in self.slabs.iter() {
            if slab.len > 0 {
                live = live.saturating_add(1);
            }
        }
        live
    }
}

fn encode_frame_into(
    frame: &mut [u8],
    txn_id: u64,
    snap_ts: u64,
    op_count: u32,
    payload_len: u32,
    ops: &[EnvelopeOp<'_>],
) -> Result<(u64, u64)> {
    let mut at = ENVELOPE_HEADER_BYTES;
    for op in ops {
        match op {
            EnvelopeOp::Put { tree, key, value } => {
                let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
                let vlen = u32::try_from(value.len()).map_err(|_| LimboError::TooBig)?;
                write_bytes(frame, &mut at, &tree.to_le_bytes())?;
                write_bytes(frame, &mut at, &[KIND_PUT])?;
                write_bytes(frame, &mut at, &klen.to_le_bytes())?;
                write_bytes(frame, &mut at, key)?;
                write_bytes(frame, &mut at, &vlen.to_le_bytes())?;
                write_bytes(frame, &mut at, value)?;
            }
            EnvelopeOp::Remove { tree, key } => {
                let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
                write_bytes(frame, &mut at, &tree.to_le_bytes())?;
                write_bytes(frame, &mut at, &[KIND_REMOVE])?;
                write_bytes(frame, &mut at, &klen.to_le_bytes())?;
                write_bytes(frame, &mut at, key)?;
            }
            EnvelopeOp::Header { field, value } => {
                write_bytes(frame, &mut at, &0u64.to_le_bytes())?;
                write_bytes(frame, &mut at, &[KIND_HEADER])?;
                write_bytes(frame, &mut at, &field.to_le_bytes())?;
                write_bytes(frame, &mut at, &value.to_le_bytes())?;
            }
            EnvelopeOp::EscrowAdd {
                tree,
                key,
                column,
                delta,
                min_bound,
            } => {
                let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
                write_bytes(frame, &mut at, &tree.to_le_bytes())?;
                write_bytes(frame, &mut at, &[KIND_ESCROW_ADD])?;
                write_bytes(frame, &mut at, &klen.to_le_bytes())?;
                write_bytes(frame, &mut at, key)?;
                write_bytes(frame, &mut at, &column.to_le_bytes())?;
                write_bytes(frame, &mut at, &delta.to_le_bytes())?;
                write_bytes(frame, &mut at, &min_bound.to_le_bytes())?;
            }
        }
    }

    let payload = frame
        .get(ENVELOPE_HEADER_BYTES..at)
        .ok_or_else(|| corrupt("encoded payload range mismatch"))?;
    let payload_checksum = twox_hash::XxHash3_64::oneshot(payload);

    let mut hdr_at = 0usize;
    write_bytes(frame, &mut hdr_at, &ENVELOPE_MAGIC_BYTES)?;
    write_bytes(frame, &mut hdr_at, &[ENVELOPE_VERSION])?;
    write_bytes(frame, &mut hdr_at, &[0u8])?;
    write_bytes(frame, &mut hdr_at, &0u16.to_le_bytes())?;
    write_bytes(frame, &mut hdr_at, &op_count.to_le_bytes())?;
    write_bytes(frame, &mut hdr_at, &payload_len.to_le_bytes())?;
    write_bytes(frame, &mut hdr_at, &txn_id.to_le_bytes())?;
    write_bytes(frame, &mut hdr_at, &snap_ts.to_le_bytes())?;
    write_bytes(frame, &mut hdr_at, &payload_checksum.to_le_bytes())?;

    let header_checksum = frame
        .get(..HEADER_HASHED_LEN)
        .map_or(0, twox_hash::XxHash3_64::oneshot);
    write_bytes(frame, &mut hdr_at, &header_checksum.to_le_bytes())?;
    Ok((payload_checksum, header_checksum))
}
