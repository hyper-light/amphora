//! Amphora: the versioned storage's redo log (Amphora's `docs/design/engine.md`, decisions 6 and
//! 10).
//!
//! The log is in lanes, each a pair of files of its own: one lane is one group-committed log;
//! more are per-thread logs (Haubenschild et al., SIGMOD 2020), a writer appending to its own. A
//! commit appends one record of its row changes to its lane's pending bytes, under the clock's
//! publish lock, so commit timestamps run with no gap (every commit takes the next one and logs).
//! Whoever needs a commit durable makes each lane durable through it: a lane holding nothing at or
//! before it is already (no I/O); else it takes the lane's flush lock, writes everything the lane
//! holds pending in one write and flushes it (one submission on io_uring), so one flush serves
//! every commit appended to the lane before it began: a group commit with no timer and no group
//! size, each group what arrived while the flush before it ran. Lanes flush side by side, on the
//! threads that wait for them. A commit is acknowledged once every lane is durable through it, so
//! what a power cut keeps is a prefix of the commits: recovery merges the lanes by timestamp and
//! replays from the checkpoint up to the first timestamp no lane holds, then cuts every lane after
//! the last record it replayed (records past a gap were never acknowledged, and must not be read
//! back beside the commits that take their timestamps next). Two files a lane take turns: a
//! checkpoint switches appends to the other turn at its timestamp T, so the turn it switched from
//! holds only commits at or before T and is cut once the checkpoint is durable. A checkpoint
//! refused after its switch cuts nothing; the next one keeps appends where they go and cuts the
//! turn that one switched from ([`Redo::switch`]).
//!
//! A record (`MAGIC_V2`, `HEAD_V2 = 41` bytes LE, `docs/design/engine.md §16.1`):
//! `magic` (`u32` = `0x3244_5241` `b"ARD2"`), `flags` (`u8`: `0` raw, `1` LZ4; bits `1..=7`
//! reserved `0`), `op_count` (`u32`), `raw_len` (`u32`), `body_len` (`u32`), `ts` (`u64`),
//! `body_hash` (`u64` XXH3 over `payload`), `header_hash` (`u64` XXH3 over bytes `0..33`), then
//! `payload` (`body_len` bytes). Uncompressed `ops_stream` (`raw_len` bytes) starts at byte `0`
//! with `op_count` concatenated operations: `tree` (`u64`), `kind` (`u8`: `1` put, `2` remove,
//! `3` made, `4` dropped, `5` ordered), `key_len` (`u32`) + `key`, and for `kind == 1` only
//! `val_len` (`u32`) + `value`.

use super::disk::{Disk, File};
use crate::error::LimboError;
use crate::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use crate::sync::Mutex;
use crate::Result;

/// Native `MAGIC_V2` redo record magic (`b"ARD2"` LE; `docs/design/engine.md §16.1`).
pub const MAGIC_V2: u32 = 0x3244_5241;
const MAGIC_V2_BYTES: [u8; 4] = MAGIC_V2.to_le_bytes();
/// Retired pre-release v1 magic (`b"ARDO"` LE): rejected fail-closed (`LimboError::Corrupt`).
const RETIRED_MAGIC_V1: u32 = 0x4f44_5241;
/// Exact byte width of a `MAGIC_V2` header (`0..41`).
pub const HEAD_V2: usize = 41;
/// Byte prefix covered by `header_hash` (`0..33`).
const HEADER_HASHED_LEN: usize = 33;
/// Uncompressed `ops_stream` payload flag.
pub const FLAG_RAW: u8 = 0x00;
/// `lz4_flex::block`-compressed `ops_stream` payload flag (uncompressed length in `raw_len`).
pub const FLAG_LZ4: u8 = 0x01;
/// Minimum encoded `Op` width (`tree: u64` + `kind: u8` + `key_len: u32` = 13 bytes).
const MIN_OP_BYTES: usize = 13;

const KIND_PUT: u8 = 1;
const KIND_REMOVE: u8 = 2;
const KIND_MADE: u8 = 3;
const KIND_DROPPED: u8 = 4;
const KIND_ORDERED: u8 = 5;

/// A row change, as a commit's record carries it and recovery replays it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Op {
    Put {
        tree: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Remove {
        tree: u64,
        key: Vec<u8>,
    },
    /// Tree `tree` made, empty (`AC-NS.2.5`): a record of its own.
    Made {
        tree: u64,
    },
    /// Tree `tree` dropped (`AC-NS.2.5`): a record of its own.
    Dropped {
        tree: u64,
    },
    /// Tree `tree`'s keys ordered as `order` says (G7 step 2, `AC-NS.2.1`): a record of its own,
    /// durable before a row of the tree is written, or a checkpoint's list naming it, so recovery
    /// orders the tree before it replays a row of it. `order` is the opener's encoding.
    Ordered {
        tree: u64,
        order: Vec<u8>,
    },
}

/// Zero-allocation borrowed view of one encoded [`Op`] inside a pure `ops_stream`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OpRef<'a> {
    Put {
        tree: u64,
        key: &'a [u8],
        value: &'a [u8],
    },
    Remove {
        tree: u64,
        key: &'a [u8],
    },
    Made {
        tree: u64,
    },
    Dropped {
        tree: u64,
    },
    Ordered {
        tree: u64,
        order: &'a [u8],
    },
}

impl OpRef<'_> {
    pub fn to_owned(self) -> Op {
        match self {
            Self::Put { tree, key, value } => Op::Put {
                tree,
                key: key.to_vec(),
                value: value.to_vec(),
            },
            Self::Remove { tree, key } => Op::Remove {
                tree,
                key: key.to_vec(),
            },
            Self::Made { tree } => Op::Made { tree },
            Self::Dropped { tree } => Op::Dropped { tree },
            Self::Ordered { tree, order } => Op::Ordered {
                tree,
                order: order.to_vec(),
            },
        }
    }
}

/// A commit as the log holds it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Record {
    pub ts: u64,
    pub ops: Vec<Op>,
}

fn corrupt(msg: &str) -> LimboError {
    LimboError::Corrupt(format!("versioned storage: {msg}"))
}

fn write_fixed<const N: usize>(dst: &mut [u8], at: &mut usize, src: &[u8; N]) {
    if let Some(end) = at.checked_add(N) {
        if let Some(slot) = dst.get_mut(*at..end) {
            slot.copy_from_slice(src);
            *at = end;
        }
    }
}

/// Exact encoded byte length of a `Put` op inside `ops_stream`.
pub fn put_encoded_len(key_len: usize, value_len: usize) -> Result<usize> {
    let _ = u32::try_from(key_len).map_err(|_| LimboError::TooBig)?;
    let _ = u32::try_from(value_len).map_err(|_| LimboError::TooBig)?;
    MIN_OP_BYTES
        .checked_add(key_len)
        .and_then(|n| n.checked_add(size_of::<u32>()))
        .and_then(|n| n.checked_add(value_len))
        .ok_or(LimboError::TooBig)
}

/// Exact encoded byte length of a `Remove` op inside `ops_stream`.
pub fn remove_encoded_len(key_len: usize) -> Result<usize> {
    let _ = u32::try_from(key_len).map_err(|_| LimboError::TooBig)?;
    MIN_OP_BYTES.checked_add(key_len).ok_or(LimboError::TooBig)
}

/// Exact encoded byte length of `op` inside `ops_stream`.
pub fn op_encoded_len(op: &Op) -> Result<usize> {
    match op {
        Op::Put { key, value, .. } => put_encoded_len(key.len(), value.len()),
        Op::Remove { key, .. } => remove_encoded_len(key.len()),
        Op::Made { .. } | Op::Dropped { .. } => Ok(MIN_OP_BYTES),
        Op::Ordered { order, .. } => remove_encoded_len(order.len()),
    }
}

/// Appends one encoded `Put` op directly to `out` (validates lengths before mutating `out`).
pub fn encode_put_into(out: &mut Vec<u8>, tree: u64, key: &[u8], value: &[u8]) -> Result<()> {
    let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
    let vlen = u32::try_from(value.len()).map_err(|_| LimboError::TooBig)?;
    out.extend_from_slice(&tree.to_le_bytes());
    out.push(KIND_PUT);
    out.extend_from_slice(&klen.to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&vlen.to_le_bytes());
    out.extend_from_slice(value);
    Ok(())
}

/// Appends one encoded `Remove` op directly to `out` (validates length before mutating `out`).
pub fn encode_remove_into(out: &mut Vec<u8>, tree: u64, key: &[u8]) -> Result<()> {
    let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
    out.extend_from_slice(&tree.to_le_bytes());
    out.push(KIND_REMOVE);
    out.extend_from_slice(&klen.to_le_bytes());
    out.extend_from_slice(key);
    Ok(())
}

/// Appends one encoded [`Op`] directly to `out` (validates lengths before mutating `out`).
pub fn encode_op_into(out: &mut Vec<u8>, op: &Op) -> Result<()> {
    match op {
        Op::Put { tree, key, value } => encode_put_into(out, *tree, key, value),
        Op::Remove { tree, key } => encode_remove_into(out, *tree, key),
        Op::Made { tree } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(KIND_MADE);
            out.extend_from_slice(&0u32.to_le_bytes());
            Ok(())
        }
        Op::Dropped { tree } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(KIND_DROPPED);
            out.extend_from_slice(&0u32.to_le_bytes());
            Ok(())
        }
        Op::Ordered { tree, order } => {
            let olen = u32::try_from(order.len()).map_err(|_| LimboError::TooBig)?;
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(KIND_ORDERED);
            out.extend_from_slice(&olen.to_le_bytes());
            out.extend_from_slice(order);
            Ok(())
        }
    }
}

/// Builds the 41-byte `MAGIC_V2` header (`0..41`), hashing bytes `0..33` into `33..41`.
pub fn build_header(
    flags: u8,
    op_count: u32,
    raw_len: u32,
    body_len: u32,
    ts: u64,
    body_hash: u64,
) -> [u8; HEAD_V2] {
    let mut header = [0u8; HEAD_V2];
    let mut at = 0usize;
    write_fixed(&mut header, &mut at, &MAGIC_V2_BYTES);
    write_fixed(&mut header, &mut at, &[flags]);
    write_fixed(&mut header, &mut at, &op_count.to_le_bytes());
    write_fixed(&mut header, &mut at, &raw_len.to_le_bytes());
    write_fixed(&mut header, &mut at, &body_len.to_le_bytes());
    write_fixed(&mut header, &mut at, &ts.to_le_bytes());
    write_fixed(&mut header, &mut at, &body_hash.to_le_bytes());
    let header_hash = header
        .get(..HEADER_HASHED_LEN)
        .map_or(0, twox_hash::XxHash3_64::oneshot);
    write_fixed(&mut header, &mut at, &header_hash.to_le_bytes());
    header
}

/// Encodes one `MAGIC_V2` record with `FLAG_RAW` (`0x00`) payload.
pub fn encode(ts: u64, ops: &[Op]) -> Result<Vec<u8>> {
    let op_count = u32::try_from(ops.len()).map_err(|_| LimboError::TooBig)?;
    let mut raw_len = 0usize;
    for op in ops {
        let add = op_encoded_len(op)?;
        raw_len = raw_len.checked_add(add).ok_or(LimboError::TooBig)?;
    }
    let raw_len_u32 = u32::try_from(raw_len).map_err(|_| LimboError::TooBig)?;
    let total = HEAD_V2.checked_add(raw_len).ok_or(LimboError::TooBig)?;
    let mut out = Vec::new();
    out.try_reserve_exact(total)
        .map_err(|_| LimboError::OutOfMemory)?;
    out.resize(HEAD_V2, 0);
    for op in ops {
        encode_op_into(&mut out, op)?;
    }
    let payload = out
        .get(HEAD_V2..)
        .ok_or_else(|| corrupt("encoded redo payload slice out of range"))?;
    let body_hash = twox_hash::XxHash3_64::oneshot(payload);
    let header = build_header(FLAG_RAW, op_count, raw_len_u32, raw_len_u32, ts, body_hash);
    if let Some(slot) = out.get_mut(..HEAD_V2) {
        slot.copy_from_slice(&header);
    }
    Ok(out)
}

/// Reads fixed-width fields off the front of a buffer, None once it runs out.
struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.rest.len() < n {
            return None;
        }
        let (head, rest) = self.rest.split_at(n);
        self.rest = rest;
        Some(head)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).and_then(|b| b.first().copied())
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
}

fn decode_one_op<'a>(r: &mut Reader<'a>) -> Result<OpRef<'a>> {
    let bad = || corrupt("malformed redo operation stream");
    let tree = r.u64().ok_or_else(bad)?;
    let kind = r.u8().ok_or_else(bad)?;
    let klen = r.u32_usize().ok_or_else(bad)?;
    let key = r.take(klen).ok_or_else(bad)?;
    match kind {
        KIND_PUT => {
            let vlen = r.u32_usize().ok_or_else(bad)?;
            let value = r.take(vlen).ok_or_else(bad)?;
            Ok(OpRef::Put { tree, key, value })
        }
        KIND_REMOVE => Ok(OpRef::Remove { tree, key }),
        KIND_MADE if key.is_empty() => Ok(OpRef::Made { tree }),
        KIND_DROPPED if key.is_empty() => Ok(OpRef::Dropped { tree }),
        KIND_ORDERED => Ok(OpRef::Ordered { tree, order: key }),
        _ => Err(bad()),
    }
}

/// Zero-allocation streaming iterator over pure `ops_stream` bytes starting at offset `0`.
pub struct OpIter<'a> {
    reader: Reader<'a>,
}

impl<'a> OpIter<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            reader: Reader { rest: bytes },
        }
    }
}

impl<'a> Iterator for OpIter<'a> {
    type Item = Result<OpRef<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.reader.rest.is_empty() {
            return None;
        }
        Some(decode_one_op(&mut self.reader))
    }
}

struct HeaderV2 {
    flags: u8,
    op_count: usize,
    raw_len: usize,
    body_len: usize,
    ts: u64,
    body_hash: u64,
}

/// Parses and structurally validates a `MAGIC_V2` header whose `header_hash` has ALREADY passed.
fn parse_authenticated_header(hashed: &[u8]) -> Result<HeaderV2> {
    let mut r = Reader { rest: hashed };
    let magic = r
        .u32_raw()
        .ok_or_else(|| corrupt("truncated redo header magic"))?;
    if magic != MAGIC_V2 {
        return Err(corrupt("unexpected redo header magic"));
    }
    let flags = r
        .u8()
        .ok_or_else(|| corrupt("truncated redo header flags"))?;
    let op_count = r
        .u32_usize()
        .ok_or_else(|| corrupt("redo header op_count overflow"))?;
    let raw_len = r
        .u32_usize()
        .ok_or_else(|| corrupt("redo header raw_len overflow"))?;
    let body_len = r
        .u32_usize()
        .ok_or_else(|| corrupt("redo header body_len overflow"))?;
    let ts = r.u64().ok_or_else(|| corrupt("truncated redo header ts"))?;
    let body_hash = r
        .u64()
        .ok_or_else(|| corrupt("truncated redo header body_hash"))?;

    if flags & !FLAG_LZ4 != 0 {
        return Err(corrupt("redo header has nonzero reserved flags"));
    }
    let max_ops = raw_len.checked_div(MIN_OP_BYTES).unwrap_or(0);
    if op_count > max_ops {
        return Err(corrupt("redo header op_count exceeds payload capacity"));
    }
    if op_count == 0 && (raw_len != 0 || body_len != 0 || flags != FLAG_RAW) {
        return Err(corrupt("empty redo record has nonzero payload or flags"));
    }
    if flags == FLAG_RAW && raw_len != body_len {
        return Err(corrupt("raw redo record raw_len does not match body_len"));
    }
    if flags == FLAG_LZ4 && body_len >= raw_len {
        return Err(corrupt(
            "compressed redo record body_len is not smaller than raw_len",
        ));
    }
    let _ = HEAD_V2
        .checked_add(body_len)
        .ok_or_else(|| corrupt("redo record length overflow"))?;

    Ok(HeaderV2 {
        flags,
        op_count,
        raw_len,
        body_len,
        ts,
        body_hash,
    })
}

fn decode_ops_stream(ops_stream: &[u8], op_count: usize) -> Result<Vec<Op>> {
    let mut r = Reader { rest: ops_stream };
    let mut ops = Vec::new();
    ops.try_reserve_exact(op_count)
        .map_err(|_| LimboError::OutOfMemory)?;
    for _ in 0..op_count {
        ops.push(decode_one_op(&mut r)?.to_owned());
    }
    if !r.rest.is_empty() {
        return Err(corrupt("trailing bytes in redo operation stream"));
    }
    Ok(ops)
}

/// Decodes a payload whose `header_hash`, structural invariants, and `body_hash` have ALL passed.
fn decode_verified_payload(hdr: &HeaderV2, payload: &[u8]) -> Result<Record> {
    let ops = match hdr.flags {
        FLAG_RAW => decode_ops_stream(payload, hdr.op_count)?,
        FLAG_LZ4 => {
            let mut raw = Vec::new();
            raw.try_reserve_exact(hdr.raw_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            raw.resize(hdr.raw_len, 0);
            let written = lz4_flex::block::decompress_into(payload, &mut raw)
                .map_err(|_| corrupt("redo record LZ4 decompression failed"))?;
            if written != hdr.raw_len {
                return Err(corrupt("redo record LZ4 decompressed length mismatch"));
            }
            decode_ops_stream(&raw, hdr.op_count)?
        }
        _ => return Err(corrupt("redo header has nonzero reserved flags")),
    };
    Ok(Record { ts: hdr.ts, ops })
}

fn read_header_hash(slice: &[u8]) -> Option<u64> {
    let bytes: [u8; 8] = slice.get(HEADER_HASHED_LEN..HEAD_V2)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

fn is_zero_padded_magic_v2_prefix(prefix: [u8; 4], rest_after_4: &[u8]) -> bool {
    let strict_prefix = prefix == *b"A\0\0\0" || prefix == *b"AR\0\0" || prefix == *b"ARD\0";
    strict_prefix && rest_after_4.iter().all(|&b| b == 0)
}

/// Decodes a single `MAGIC_V2` record inside a seal-verified container (`Journal::read` and
/// `block_hash`-verified ring payloads): zero torn-tail tolerance; any corruption or trailing byte
/// fails closed with `Err(LimboError::Corrupt)`.
pub fn decode_sealed(bytes: &[u8]) -> Result<Record> {
    if bytes.len() < HEAD_V2 {
        return Err(corrupt("sealed redo record truncated"));
    }
    let hashed = bytes
        .get(..HEADER_HASHED_LEN)
        .ok_or_else(|| corrupt("sealed redo header truncated"))?;
    let stored_hdr_hash =
        read_header_hash(bytes).ok_or_else(|| corrupt("sealed redo header checksum truncated"))?;
    let magic_bytes: [u8; 4] = hashed
        .get(..4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt("sealed redo magic truncated"))?;
    let magic = u32::from_le_bytes(magic_bytes);
    if magic == RETIRED_MAGIC_V1 {
        return Err(corrupt("sealed redo record uses retired format v1"));
    }
    if magic != MAGIC_V2 {
        return Err(corrupt("sealed redo record has invalid magic"));
    }
    if twox_hash::XxHash3_64::oneshot(hashed) != stored_hdr_hash {
        return Err(corrupt("sealed redo record header checksum mismatch"));
    }
    let hdr = parse_authenticated_header(hashed)?;
    let end = HEAD_V2
        .checked_add(hdr.body_len)
        .ok_or_else(|| corrupt("sealed redo record length overflow"))?;
    if bytes.len() != end {
        return Err(corrupt(
            "sealed redo record length mismatch or trailing bytes",
        ));
    }
    let payload = bytes
        .get(HEAD_V2..end)
        .ok_or_else(|| corrupt("sealed redo record payload truncated"))?;
    if twox_hash::XxHash3_64::oneshot(payload) != hdr.body_hash {
        return Err(corrupt("sealed redo record body checksum mismatch"));
    }
    decode_verified_payload(&hdr, payload)
}

/// The `MAGIC_V2` records of an unframed redo turn file, in order, up to the first torn tail,
/// each with the byte offset it ends at (`docs/design/engine.md §16.1`).
///
/// Fails closed (`Err(LimboError::Corrupt)`) on retired v1 `MAGIC` (`b"ARDO"`) at any offset,
/// unrecognized/non-prefix magic at offset `0`, authenticated header structural corruption, or
/// payload decode errors after both checksums pass.
pub fn decode_spans(bytes: &[u8]) -> Result<Vec<(Record, usize)>> {
    let mut out = Vec::new();
    let mut offset = 0usize;

    while let Some(rest) = bytes.get(offset..) {
        if rest.is_empty() {
            break;
        }
        if offset == 0 {
            if rest.len() < 4 {
                if rest.iter().all(|&b| b == 0) || MAGIC_V2_BYTES.get(..rest.len()) == Some(rest) {
                    break;
                }
                return Err(corrupt("unexpected bytes at start of redo file"));
            }
            let prefix: [u8; 4] = rest
                .get(..4)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| corrupt("redo prefix slice failed"))?;
            let after_4 = rest.get(4..).unwrap_or_default();
            if prefix == [0, 0, 0, 0] || is_zero_padded_magic_v2_prefix(prefix, after_4) {
                break;
            }
            let magic = u32::from_le_bytes(prefix);
            if magic == RETIRED_MAGIC_V1 {
                return Err(corrupt("redo file uses retired format v1"));
            }
            if magic != MAGIC_V2 {
                return Err(corrupt("unexpected magic at start of redo file"));
            }
        } else {
            let Some(prefix_slice) = rest.get(..4) else {
                break;
            };
            let prefix: [u8; 4] = prefix_slice
                .try_into()
                .map_err(|_| corrupt("redo prefix slice failed"))?;
            let magic = u32::from_le_bytes(prefix);
            if magic == RETIRED_MAGIC_V1 {
                return Err(corrupt("redo file contains retired format v1 record"));
            }
            if magic != MAGIC_V2 {
                break;
            }
        }

        if rest.len() < HEAD_V2 {
            break;
        }
        let hashed = rest
            .get(..HEADER_HASHED_LEN)
            .ok_or_else(|| corrupt("redo header prefix out of range"))?;
        let Some(stored_hdr_hash) = read_header_hash(rest) else {
            break;
        };
        if twox_hash::XxHash3_64::oneshot(hashed) != stored_hdr_hash {
            break;
        }
        let hdr = parse_authenticated_header(hashed)?;
        let rec_len = HEAD_V2
            .checked_add(hdr.body_len)
            .ok_or_else(|| corrupt("redo record length overflow"))?;
        let end = offset
            .checked_add(rec_len)
            .ok_or_else(|| corrupt("redo record offset overflow"))?;
        let Some(payload) = rest.get(HEAD_V2..rec_len) else {
            break;
        };
        if twox_hash::XxHash3_64::oneshot(payload) != hdr.body_hash {
            break;
        }
        let record = decode_verified_payload(&hdr, payload)?;
        out.push((record, end));
        offset = end;
    }

    Ok(out)
}

/// The `MAGIC_V2` records of `bytes`, in order, up to the first torn tail, and the valid byte
/// span (`docs/design/engine.md §16.1`).
pub fn decode_all(bytes: &[u8]) -> Result<(Vec<Record>, usize)> {
    let spans = decode_spans(bytes)?;
    let valid = spans.last().map_or(0, |(_, end)| *end);
    Ok((spans.into_iter().map(|(r, _)| r).collect(), valid))
}

/// Immutable payload metadata computed off-lock before acquiring `Clock::publish`
/// (`docs/design/engine.md §16.1`).
#[derive(Clone, Copy, Debug)]
pub struct PreparedFrame {
    flags: u8,
    op_count: u32,
    raw_len: u32,
    body_len: u32,
    body_hash: u64,
}

impl PreparedFrame {
    /// Validates `ops_stream` lengths and computes `body_hash` off-lock for a raw (`FLAG_RAW`)
    /// `MAGIC_V2` record.
    pub fn prepare_raw(ops_stream: &[u8], op_count: u32) -> Result<Self> {
        let raw_len = u32::try_from(ops_stream.len()).map_err(|_| LimboError::TooBig)?;
        if op_count == 0 && raw_len != 0 {
            return Err(LimboError::InternalError(
                "versioned storage: non-empty redo stream with zero ops".into(),
            ));
        }
        let max_ops = ops_stream.len().checked_div(MIN_OP_BYTES).unwrap_or(0);
        if usize::try_from(op_count).ok().is_none_or(|c| c > max_ops) {
            return Err(LimboError::InternalError(
                "versioned storage: redo op_count exceeds stream bytes".into(),
            ));
        }
        let total = HEAD_V2
            .checked_add(ops_stream.len())
            .ok_or(LimboError::TooBig)?;
        let _ = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let body_hash = twox_hash::XxHash3_64::oneshot(ops_stream);
        Ok(Self {
            flags: FLAG_RAW,
            op_count,
            raw_len,
            body_len: raw_len,
            body_hash,
        })
    }

    /// Stamps `ts` and computes the O(1) 33-byte `header_hash` under `Clock::publish`.
    pub fn stamp(&self, ts: u64) -> [u8; HEAD_V2] {
        build_header(
            self.flags,
            self.op_count,
            self.raw_len,
            self.body_len,
            ts,
            self.body_hash,
        )
    }

    pub fn op_count(&self) -> u32 {
        self.op_count
    }
}

/// A lane's records appended and not yet flushed, and how many, by turn.
struct Pending {
    bytes: [Vec<u8>; 2],
    records: [u64; 2],
}

/// What the log's flushes have done: their count and the records they carried. Records over
/// flushes is the group size, which no constant sets: each flush carries what arrived while the
/// one before it ran, so it follows the device's flush time as the log measures it, flush by flush.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Counters {
    pub flushes: u64,
    pub records: u64,
}

/// A lane: its pending records, where its files' records end (held for a flush), and the newest
/// commit through which its every record is durable.
struct Lane {
    pending: Mutex<Pending>,
    ends: Mutex<[u64; 2]>,
    durable: AtomicU64,
}

/// Verified stack-framed `MAGIC_V2` append capability ([`Redo::ready_framed`],
/// [`Redo::push_framed`]): zero intermediate payload copy.
pub struct ReadyFrame<'a> {
    lane: LaneId,
    ts: u64,
    header: [u8; HEAD_V2],
    payload: &'a [u8],
}

/// A writer's lane, as [`Redo::lane`] hands them out.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LaneId(usize);

/// The redo log over a disk's lanes.
pub struct Redo {
    lanes: Vec<Lane>,
    /// The turn appends go to; switched by a checkpoint, under the clock's publish lock as appends.
    turn: AtomicUsize,
    /// The newest commit appended to any lane: set after its record is in its lane's pending bytes,
    /// so a flush that takes a lane's bytes takes every record of the lane up to it.
    appended: AtomicU64,
    /// Lanes handed to writers so far, round the lanes.
    handed: AtomicUsize,
    flushes: AtomicU64,
    flushed: AtomicU64,
    /// The bytes of the records each turn's files hold, flushed or pending: those appended since
    /// a checkpoint last cut the turn ([`Redo::cut`]), with what they held as the log was
    /// recovered ([`Redo::logged`]).
    logged: [AtomicU64; 2],
    /// A flush failed, of the log or a checkpoint: what it held may be lost, so nothing more is
    /// logged or made durable (as the store's flusher, store.md decision 9).
    failed: AtomicBool,
}

fn failed() -> LimboError {
    LimboError::InternalError(
        "versioned storage: a flush failed; nothing more is made durable until reopened".into(),
    )
}

fn missing() -> LimboError {
    LimboError::InternalError("versioned storage: a missing redo lane".into())
}

impl Redo {
    /// The log as recovery left it: `ends[lane][turn]` where each file's records end, appends going
    /// to `turn`, every commit through `durable` durable.
    pub fn new(ends: Vec<[u64; 2]>, turn: usize, durable: u64) -> Result<Self> {
        if ends.is_empty() {
            return Err(LimboError::InvalidArgument(
                "versioned storage: a redo log needs a lane".into(),
            ));
        }
        let mut logged = [0u64; 2];
        for lane in &ends {
            for (sum, n) in logged.iter_mut().zip(lane) {
                *sum = sum.checked_add(*n).ok_or(LimboError::IntegerOverflow)?;
            }
        }
        Ok(Self {
            lanes: ends
                .into_iter()
                .map(|e| Lane {
                    pending: Mutex::new(Pending {
                        bytes: [Vec::new(), Vec::new()],
                        records: [0, 0],
                    }),
                    ends: Mutex::new(e),
                    durable: AtomicU64::new(durable),
                })
                .collect(),
            turn: AtomicUsize::new(turn.min(1)),
            appended: AtomicU64::new(durable),
            handed: AtomicUsize::new(0),
            flushes: AtomicU64::new(0),
            flushed: AtomicU64::new(0),
            logged: logged.map(AtomicU64::new),
            failed: AtomicBool::new(false),
        })
    }

    /// A lane for a writer: each in turn, round the lanes (one each while there are as many lanes
    /// as writers).
    pub fn lane(&self) -> LaneId {
        let n = self.handed.fetch_add(1, Ordering::Relaxed);
        LaneId(n.checked_rem(self.lanes.len()).unwrap_or(0))
    }

    fn get(&self, lane: usize) -> Result<&Lane> {
        self.lanes.get(lane).ok_or_else(missing)
    }

    /// Appends the record of commit `ts` to `lane` (call in timestamp order, every timestamp: under
    /// the clock's publish lock).
    pub fn append(&self, lane: LaneId, ts: u64, ops: &[Op]) -> Result<()> {
        let op_count = u32::try_from(ops.len()).map_err(|_| LimboError::TooBig)?;
        let mut payload = Vec::new();
        let mut raw_len = 0usize;
        for op in ops {
            let add = op_encoded_len(op)?;
            raw_len = raw_len.checked_add(add).ok_or(LimboError::TooBig)?;
        }
        payload
            .try_reserve_exact(raw_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        for op in ops {
            encode_op_into(&mut payload, op)?;
        }
        let frame = PreparedFrame::prepare_raw(&payload, op_count)?;
        let ready = self.ready_framed(lane, ts, &frame, &payload)?;
        self.push_framed(ready)
    }

    /// Validates `lane` and log health, stamps `ts` into a 41-byte stack header, and computes the
    /// O(1) 33-byte `header_hash` under `Clock::publish` without copying `payload`. Everything
    /// that can refuse an append fails here BEFORE pager header commit (`with()?`).
    pub fn ready_framed<'a>(
        &self,
        lane: LaneId,
        ts: u64,
        frame: &PreparedFrame,
        payload: &'a [u8],
    ) -> Result<ReadyFrame<'a>> {
        self.usable()?;
        self.get(lane.0)?;
        let expected_body =
            usize::try_from(frame.body_len).map_err(|_| LimboError::IntegerOverflow)?;
        if payload.len() != expected_body {
            return Err(LimboError::InternalError(
                "versioned storage: redo payload length mismatch".into(),
            ));
        }
        let total = HEAD_V2
            .checked_add(payload.len())
            .ok_or(LimboError::TooBig)?;
        let _ = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let turn = self.turn.load(Ordering::Acquire);
        let _ = self.logged.get(turn).ok_or_else(missing)?;
        Ok(ReadyFrame {
            lane,
            ts,
            header: frame.stamp(ts),
            payload,
        })
    }

    /// Appends a framed `MAGIC_V2` record directly into `lane.pending.bytes[turn]` (under the
    /// same publish lock), avoiding any intermediate record `Vec<u8>`.
    pub fn push_framed(&self, ready: ReadyFrame<'_>) -> Result<()> {
        let ReadyFrame {
            lane,
            ts,
            header,
            payload,
        } = ready;
        let total = HEAD_V2
            .checked_add(payload.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let n = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let turn = self.turn.load(Ordering::Acquire);
        let logged = self.logged.get(turn).ok_or_else(missing)?;
        {
            let mut p = self.get(lane.0)?.pending.lock();
            let dst = p.bytes.get_mut(turn).ok_or_else(missing)?;
            dst.reserve(total);
            dst.extend_from_slice(&header);
            dst.extend_from_slice(payload);
            if let Some(count) = p.records.get_mut(turn) {
                *count = count.saturating_add(1);
            }
        }
        logged.fetch_add(n, Ordering::AcqRel);
        self.appended.store(ts, Ordering::Release);
        Ok(())
    }

    /// The turn a checkpoint cuts once it is durable (call under the clock's publish lock, at the
    /// checkpoint's timestamp): it holds only commits up to now and takes no appends until a later
    /// switch. Appends switch to the other turn unless that one still holds records, left uncut by
    /// a checkpoint refused after its switch: they are all older than now, so that turn is the one
    /// cut and appends stay where they go.
    pub fn switch(&self) -> usize {
        let from = self.turn.load(Ordering::Acquire);
        let other = 1usize.saturating_sub(from);
        if self.held(other) > 0 {
            return other;
        }
        self.turn.store(other, Ordering::Release);
        from
    }

    /// The bytes turn `turn`'s files hold, flushed or pending.
    fn held(&self, turn: usize) -> u64 {
        self.logged
            .get(turn)
            .map_or(0, |n| n.load(Ordering::Acquire))
    }

    /// Makes every commit through `ts` durable, `lane`'s first (where its writer's record is),
    /// then any other lane holding one not yet durable.
    pub fn sync(&self, disk: &dyn Disk, lane: LaneId, ts: u64) -> Result<()> {
        self.usable()?;
        self.flush_through(disk, lane.0, ts)?;
        self.sync_all(disk, ts)
    }

    /// Makes every commit through `ts` durable, lane by lane.
    pub fn sync_all(&self, disk: &dyn Disk, ts: u64) -> Result<()> {
        self.usable()?;
        for i in 0..self.lanes.len() {
            self.flush_through(disk, i, ts)?;
        }
        Ok(())
    }

    /// Makes lane `i` durable through `ts`: nothing to do if a flush did already; else, under its
    /// flush lock, what it holds pending written and flushed (none, if it holds nothing).
    fn flush_through(&self, disk: &dyn Disk, i: usize, ts: u64) -> Result<()> {
        let lane = self.get(i)?;
        if lane.durable.load(Ordering::Acquire) >= ts {
            return Ok(());
        }
        let mut ends = lane.ends.lock();
        self.usable()?;
        if lane.durable.load(Ordering::Acquire) >= ts {
            return Ok(());
        }
        let (bytes, records, through, turn) = {
            let mut p = lane.pending.lock();
            // Read under the lane's lock: every record of the lane up to it is in what is taken.
            let through = self.appended.load(Ordering::Acquire);
            (
                std::mem::take(&mut p.bytes),
                std::mem::take(&mut p.records)
                    .iter()
                    .fold(0u64, |a, n| a.saturating_add(*n)),
                through,
                self.turn.load(Ordering::Acquire),
            )
        };
        // The turn switched from first: its commits are older than the other's.
        for t in [1usize.saturating_sub(turn), turn] {
            let chunk = bytes.get(t).map(Vec::as_slice).unwrap_or_default();
            if chunk.is_empty() {
                continue;
            }
            let end = ends.get(t).copied().unwrap_or(0);
            if let Err(e) = disk.write_sync(File::Redo { lane: i, turn: t }, end, chunk) {
                self.poison();
                return Err(e);
            }
            let n = u64::try_from(chunk.len()).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(e) = ends.get_mut(t) {
                *e = end.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
            }
        }
        if records > 0 {
            self.flushes.fetch_add(1, Ordering::Relaxed);
            self.flushed.fetch_add(records, Ordering::Relaxed);
        }
        lane.durable.fetch_max(through, Ordering::AcqRel);
        Ok(())
    }

    /// The flushes so far and the records they carried.
    pub fn counters(&self) -> Counters {
        Counters {
            flushes: self.flushes.load(Ordering::Relaxed),
            records: self.flushed.load(Ordering::Relaxed),
        }
    }

    /// The bytes of the records both turns hold, flushed or pending, that no checkpoint has cut:
    /// what the next recovery reads if no checkpoint comes first.
    pub fn logged(&self) -> u64 {
        self.held(0).saturating_add(self.held(1))
    }

    /// The newest commit through which every lane is durable.
    pub fn durable(&self) -> u64 {
        self.lanes
            .iter()
            .map(|l| l.durable.load(Ordering::Acquire))
            .min()
            .unwrap_or(0)
    }

    /// Refused once a flush has failed.
    pub fn usable(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            Err(failed())
        } else {
            Ok(())
        }
    }

    /// Stops logging and flushing until reopened: a flush something durable depends on failed.
    pub fn poison(&self) {
        self.failed.store(true, Ordering::Release);
    }

    /// Cuts every lane's file of turn `turn` to nothing, with its records not yet flushed: a
    /// checkpoint durable on the data file holds its commits, every one up to `covered`.
    pub fn cut(&self, disk: &dyn Disk, turn: usize, covered: u64) -> Result<()> {
        for (i, lane) in self.lanes.iter().enumerate() {
            let mut ends = lane.ends.lock();
            {
                let mut p = lane.pending.lock();
                if let Some(bytes) = p.bytes.get_mut(turn) {
                    bytes.clear();
                }
                if let Some(n) = p.records.get_mut(turn) {
                    *n = 0;
                }
            }
            let file = File::Redo { lane: i, turn };
            disk.truncate(file, 0)?;
            disk.sync(file)?;
            if let Some(e) = ends.get_mut(turn) {
                *e = 0;
            }
            lane.durable.fetch_max(covered, Ordering::AcqRel);
        }
        if let Some(n) = self.logged.get(turn) {
            n.store(0, Ordering::Release);
        }
        Ok(())
    }
}

/// A redo file's records as recovery read them, each with the offset its bytes end at.
pub struct Found {
    pub lane: usize,
    pub turn: usize,
    records: Vec<(Record, u64)>,
}

impl Found {
    /// It holds no record.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

/// Every lane's files, read and decoded side by side (SiloR's parallel recovery: Zheng, Tu,
/// Liskov, Madden, OSDI 2014), as many at once as the machine runs threads.
pub fn read(disk: &dyn Disk) -> Result<Vec<Found>> {
    let files: Vec<(usize, usize)> = (0..disk.lanes())
        .flat_map(|lane| [(lane, 0), (lane, 1)])
        .collect();
    let one = |(lane, turn): (usize, usize)| -> Result<Found> {
        let file = File::Redo { lane, turn };
        let len = usize::try_from(disk.len(file)?).map_err(|_| LimboError::IntegerOverflow)?;
        let mut bytes = vec![0u8; len];
        let n = disk.read_at(file, 0, &mut bytes)?;
        bytes.truncate(n);
        let mut records = Vec::new();
        for (record, end) in decode_spans(&bytes)? {
            records.push((
                record,
                u64::try_from(end).map_err(|_| LimboError::IntegerOverflow)?,
            ));
        }
        Ok(Found {
            lane,
            turn,
            records,
        })
    };
    let next = AtomicUsize::new(0);
    let threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(files.len());
    let mut found = Vec::with_capacity(files.len());
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| -> Result<Vec<Found>> {
                    let mut mine = Vec::new();
                    while let Some(&f) = files.get(next.fetch_add(1, Ordering::Relaxed)) {
                        mine.push(one(f)?);
                    }
                    Ok(mine)
                })
            })
            .collect();
        for w in workers {
            let mine = w.join().map_err(|_| {
                LimboError::InternalError("versioned storage: a recovery reader ended".into())
            })??;
            found.extend(mine);
        }
        Ok::<(), LimboError>(())
    })?;
    Ok(found)
}

/// What recovery replays after a checkpoint, and where each redo file is cut.
pub struct Replay {
    /// The commits after the checkpoint, in timestamp order, with no gap.
    pub records: Vec<Record>,
    /// The last commit replayed (the checkpoint's, with none after it).
    pub newest: u64,
    /// `ends[lane][turn]`: where each file's records end once cut after the last it replayed.
    pub ends: Vec<[u64; 2]>,
}

/// The commit-order merge: the lanes' records after checkpoint `t`, by timestamp, up to the first
/// timestamp none holds. A file whose records aren't in timestamp order, or two records of one
/// timestamp after `t`, are damage no append makes.
pub fn merge(found: Vec<Found>, lanes: usize, t: u64) -> Result<Replay> {
    let mut after: Vec<(u64, usize)> = Vec::new();
    for (i, f) in found.iter().enumerate() {
        let mut last = 0u64;
        for (record, _) in &f.records {
            if record.ts <= last {
                return Err(LimboError::Corrupt(format!(
                    "versioned storage: redo lane {} turn {} holds commit {} after {last}",
                    f.lane, f.turn, record.ts
                )));
            }
            last = record.ts;
            if record.ts > t {
                after.push((record.ts, i));
            }
        }
    }
    after.sort_unstable();
    let mut newest = t;
    for (ts, _) in &after {
        if *ts == newest {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: two redo records of commit {ts}"
            )));
        }
        if Some(*ts) != newest.checked_add(1) {
            break;
        }
        newest = *ts;
    }
    let mut ends = vec![[0u64; 2]; lanes];
    let mut records = Vec::new();
    for f in found {
        let mut keep = 0u64;
        for (record, end) in f.records {
            if record.ts > newest {
                break;
            }
            keep = end;
            if record.ts > t {
                records.push(record);
            }
        }
        if let Some(e) = ends.get_mut(f.lane).and_then(|e| e.get_mut(f.turn)) {
            *e = keep;
        }
    }
    records.sort_unstable_by_key(|r| r.ts);
    Ok(Replay {
        records,
        newest,
        ends,
    })
}

/// Makes each recovered prefix durable and cuts off records past it. After a process restart
/// even a complete record may only be in the OS cache. Its file must be synced before the
/// reopened log can report the recovered timestamp durable (T-T1.3.1).
pub fn trim(disk: &dyn Disk, ends: &[[u64; 2]]) -> Result<()> {
    for (lane, turns) in ends.iter().enumerate() {
        for (turn, end) in turns.iter().enumerate() {
            let file = File::Redo { lane, turn };
            let cut = disk.len(file)? > *end;
            if cut {
                disk.truncate(file, *end)?;
            }
            if cut || *end > 0 {
                disk.sync(file)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::versioned::disk::Simulated;

    fn ops(n: u8) -> Vec<Op> {
        vec![
            Op::Put {
                tree: 1,
                key: vec![n],
                value: vec![n; 3],
            },
            Op::Remove {
                tree: 2,
                key: vec![n, n],
            },
            Op::Made { tree: u64::from(n) },
            Op::Dropped { tree: 3 },
        ]
    }

    /// Do: encode records and decode them, then a stream cut at every byte and one with a byte
    /// flipped. Expect: the records back; a cut stream yields the records wholly before the cut,
    /// a damaged one those before the damage.
    #[test]
    fn records_decode_up_to_the_first_torn_or_damaged_one() {
        let records: Vec<Vec<u8>> = (1..=5u8)
            .map(|n| encode(u64::from(n), &ops(n)).unwrap())
            .collect();
        let stream: Vec<u8> = records.concat();
        let (all, _) = decode_all(&stream).unwrap();
        assert_eq!(all.len(), 5);
        assert_eq!(all[2], Record { ts: 3, ops: ops(3) });
        let mut whole = 0;
        let mut at = 0;
        for cut in 0..=stream.len() {
            while whole < records.len() && at + records[whole].len() <= cut {
                at += records[whole].len();
                whole += 1;
            }
            assert_eq!(
                decode_all(&stream[..cut]).unwrap().0.len(),
                whole,
                "cut at {cut}"
            );
        }
        let mut damaged = stream;
        let third = records[0].len() + records[1].len() + 20;
        damaged[third] ^= 0xff;
        assert_eq!(decode_all(&damaged).unwrap().0.len(), 2);
    }

    /// A disk that counts its flushes.
    struct Counting {
        inner: Simulated,
        syncs: std::sync::atomic::AtomicU64,
    }

    impl Disk for Counting {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> Result<()> {
            self.syncs
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> Result<()> {
            self.inner.truncate(file, len)
        }
    }

    fn counting(lanes: usize) -> Counting {
        Counting {
            inner: Simulated::new(7, lanes).unwrap(),
            syncs: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The timestamps lane `lane`'s file of turn `turn` holds.
    fn held(disk: &dyn Disk, lane: usize, turn: usize) -> Vec<u64> {
        read(disk)
            .unwrap()
            .into_iter()
            .find(|f| f.lane == lane && f.turn == turn)
            .map(|f| f.records.iter().map(|(r, _)| r.ts).collect())
            .unwrap_or_default()
    }

    /// Do: append ten commits to one lane, ask for the last durable, then for each of them.
    /// Expect: one flush for all ten, and none for the asks after it (group commit: a flush makes
    /// every commit appended before it durable).
    #[test]
    fn one_flush_makes_every_commit_appended_before_it_durable() {
        let disk = counting(1);
        let redo = Redo::new(vec![[0, 0]], 0, 0).unwrap();
        let lane = redo.lane();
        for ts in 1..=10 {
            redo.append(lane, ts, &ops(1)).unwrap();
        }
        redo.sync(&disk, lane, 10).unwrap();
        assert_eq!(redo.durable(), 10);
        for ts in 1..=10 {
            redo.sync(&disk, lane, ts).unwrap();
        }
        assert_eq!(disk.syncs.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            redo.counters(),
            Counters {
                flushes: 1,
                records: 10
            }
        );
        assert_eq!(held(&disk, 0, 0), (1..=10).collect::<Vec<_>>());
    }

    /// Do: on three lanes, commit 1 to lane 0 and 2 to lane 1, then ask for commit 2 durable on
    /// lane 1. Expect: two flushes, lane 1's and lane 0's (commit 1 is before it), none of lane 2,
    /// which holds nothing, and every lane durable through 2.
    #[test]
    fn a_commit_is_durable_once_every_lane_is_through_it() {
        let disk = counting(3);
        let redo = Redo::new(vec![[0, 0]; 3], 0, 0).unwrap();
        let lanes: Vec<_> = (0..3).map(|_| redo.lane()).collect();
        redo.append(lanes[0], 1, &ops(1)).unwrap();
        redo.append(lanes[1], 2, &ops(2)).unwrap();
        redo.sync(&disk, lanes[1], 2).unwrap();
        assert_eq!(disk.syncs.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(redo.durable(), 2);
        assert_eq!(
            (held(&disk, 0, 0), held(&disk, 1, 0), held(&disk, 2, 0)),
            (vec![1], vec![2], vec![])
        );
    }

    /// Do: commits from 8 threads on 4 lanes (each under one lock, as the clock's), each thread
    /// then asking for its commit durable; then switch turns, append more, flush, merge and cut.
    /// Expect: every commit durable when its sync returns; the merge replays all 401 in order; the
    /// turn switched from cut to nothing.
    #[test]
    fn appended_commits_are_durable_once_synced_and_merged_in_order() {
        let disk = crate::sync::Arc::new(Simulated::new(3, 4).unwrap());
        let redo = crate::sync::Arc::new(Redo::new(vec![[0, 0]; 4], 0, 0).unwrap());
        let clock = crate::sync::Arc::new(Mutex::new(0u64));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (disk, redo, clock) = (disk.clone(), redo.clone(), clock.clone());
                std::thread::spawn(move || {
                    let lane = redo.lane();
                    for _ in 0..50 {
                        let ts = {
                            let mut c = clock.lock();
                            *c += 1;
                            redo.append(lane, *c, &ops(1)).unwrap();
                            *c
                        };
                        redo.sync(&*disk, lane, ts).unwrap();
                        assert!(redo.durable() >= ts);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(redo.durable(), 400);
        assert_eq!(redo.switch(), 0);
        let lane = redo.lane();
        redo.append(lane, 401, &ops(2)).unwrap();
        redo.sync(&*disk, lane, 401).unwrap();
        let replay = merge(read(&*disk).unwrap(), 4, 0).unwrap();
        assert_eq!(replay.newest, 401);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            (1..=401).collect::<Vec<_>>()
        );
        redo.cut(&*disk, 0, 400).unwrap();
        for l in 0..4 {
            assert!(held(&*disk, l, 0).is_empty());
        }
        assert_eq!(merge(read(&*disk).unwrap(), 4, 400).unwrap().newest, 401);
    }

    fn write(disk: &dyn Disk, lane: usize, tss: &[u64]) {
        let file = File::Redo { lane, turn: 0 };
        let mut at = disk.len(file).unwrap();
        for &ts in tss {
            let r = encode(ts, &ops(1)).unwrap();
            disk.write_sync(file, at, &r).unwrap();
            at += u64::try_from(r.len()).unwrap();
        }
    }

    /// Do: lane 0 holds commits 1, 3, 5 and 6, lane 1 commit 2 (4 was lost); merge after 0, cut
    /// the lanes where it says and read them back; then merge after 4. Expect: commits 1 to 3
    /// replayed, lane 0 cut after 3 and lane 1 after 2, so 5 and 6 (never acknowledged: 4 was
    /// not durable) can't be read back beside the commits that take their timestamps next; after
    /// 4 (a checkpoint covering it), 5 and 6.
    #[test]
    fn the_merge_replays_up_to_the_first_missing_commit_and_cuts_each_lane_there() {
        let disk = Simulated::new(5, 2).unwrap();
        write(&disk, 0, &[1, 3, 5, 6]);
        write(&disk, 1, &[2]);
        let replay = merge(read(&disk).unwrap(), 2, 0).unwrap();
        assert_eq!(replay.newest, 3);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(merge(read(&disk).unwrap(), 2, 4).unwrap().newest, 6);
        trim(&disk, &replay.ends).unwrap();
        assert_eq!(
            (held(&disk, 0, 0), held(&disk, 1, 0)),
            (vec![1, 3], vec![2])
        );
    }

    /// Do: a lane whose records go back in time, and two lanes holding one commit. Expect: each
    /// refused as damage (`Corrupt`), never replayed.
    #[test]
    fn records_out_of_order_or_twice_are_refused() {
        let disk = Simulated::new(5, 2).unwrap();
        write(&disk, 0, &[1, 3, 2]);
        assert!(matches!(
            merge(read(&disk).unwrap(), 2, 0),
            Err(LimboError::Corrupt(_))
        ));
        let disk = Simulated::new(5, 2).unwrap();
        write(&disk, 0, &[1, 2]);
        write(&disk, 1, &[2]);
        assert!(matches!(
            merge(read(&disk).unwrap(), 2, 0),
            Err(LimboError::Corrupt(_))
        ));
    }
}
