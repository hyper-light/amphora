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
//! A record (`MAGIC_V2`, base `HEAD_V2 = 41` bytes LE, up to `MAX_HEAD_V2 = 57` bytes LE,
//! `docs/design/engine.md §16.1`, `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.5`):
//! `magic` (`u32` = `0x3244_5241` `b"ARD2"`), `flags` (`u8`: bit `0` = `FLAG_LZ4`, bit `1` =
//! `FLAG_EPOCH_MEMBER`, bit `3` = `FLAG_HAS_COMMIT_SEC` (`0x08`), bit `4` = `FLAG_HAS_RAFT_INDEX`
//! (`0x10`); bits `0x04, 0x20, 0x40, 0x80` reserved `0`), `op_count` (`u32`), `raw_len` (`u32`),
//! `body_len` (`u32`), `ts` (`u64`), `body_hash` (`u64` XXH3 over `payload`), optional `commit_sec`
//! (`u64` when `FLAG_HAS_COMMIT_SEC`), optional `raft_index` (`u64` when `FLAG_HAS_RAFT_INDEX`),
//! `header_hash` (`u64` XXH3 over bytes `0..(hdr_len - 8)`), then `payload` (`body_len` bytes).
//! Uncompressed `ops_stream` (`raw_len` bytes) starts at byte `0` with `op_count` concatenated
//! operations: `tree` (`u64`), `kind` (`u8`: `1` put, `2` remove, `3` made, `4` dropped, `5`
//! ordered, `6` header, `7` epoch_seal, `8` escrow_add), `key_len` (`u32`) + `key`, then for
//! `kind == 1` `val_len` (`u32`) + `value`, and for `kind == 8` `col_idx` (`u16`) + `delta` (`i64`).

use super::disk::{Disk, File};
use super::page::PAGE_SIZE;
use super::txn_arena::{HeaderFormat, HeaderMetadata, HEADER_META_TREE};
use super::version::{contention_shard_count, CachePadded};
use crate::error::LimboError;
use crate::sync::atomic::{self, AtomicBool, AtomicU64, AtomicUsize, Ordering};
use crate::sync::{Arc, Mutex, OnceLock, Weak};
use crate::Result;
use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::time::Instant;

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
/// Parallel epoch-member commit flag (`T-T1.3.1`): written unsorted across thread-local stripes
/// via zero-copy `pwritev` and committed atomically on recovery iff covered by a valid durable
/// [`Op::EpochSeal`] fence.
pub const FLAG_EPOCH_MEMBER: u8 = 0x02;
/// Extended header carries an 8-byte LE causal `commit_sec` (`u64`) field before `header_hash`
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
pub const FLAG_HAS_COMMIT_SEC: u8 = 0x08;
/// Extended header carries an 8-byte LE deterministic replicated `raft_index` (`u64`) field before
/// `header_hash` (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
pub const FLAG_HAS_RAFT_INDEX: u8 = 0x10;
/// Maximum byte width of a `MAGIC_V2` header including both optional 8-byte metadata fields
/// (`41 + 16 = 57` bytes).
pub const MAX_HEAD_V2: usize = HEAD_V2 + 2 * size_of::<u64>();
/// Bitmask of all defined `MAGIC_V2` header flag bits (bits `0x04`, `0x20`, `0x40`, `0x80` remain
/// strictly reserved `0`).
const VALID_FLAGS_MASK: u8 =
    FLAG_LZ4 | FLAG_EPOCH_MEMBER | FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX;
/// Minimum encoded `Op` width (`tree: u64` + `kind: u8` + `key_len: u32` = 13 bytes).
const MIN_OP_BYTES: usize = 13;

const KIND_PUT: u8 = 1;
const KIND_REMOVE: u8 = 2;
const KIND_MADE: u8 = 3;
const KIND_DROPPED: u8 = 4;
const KIND_ORDERED: u8 = 5;
const KIND_HEADER: u8 = 6;
const KIND_EPOCH_SEAL: u8 = 7;
const KIND_ESCROW_ADD: u8 = 8;
/// Bytes an [`Op::EscrowAdd`] carries after its key: `col_idx` (`u16`) and `delta` (`i64`).
const ESCROW_ADD_TAIL: usize = size_of::<u16>() + size_of::<i64>();

/// System tree ID reserved exclusively for [`Op::EpochSeal`] prefix-fence records (`T-T1.3.1`).
pub const EPOCH_SEAL_TREE: u64 = u64::MAX;
/// System tree ID reserved exclusively for compact [`super::blink::FreshTreeBuilder`] page-image
/// records carried atomically inside a `MAGIC_V2` commit record (`L4`).
pub const BULK_PAGE_TREE: u64 = u64::MAX - 2;
/// System tree ID reserved exclusively for commit-bound [`PublishRoot`] records publishing a
/// freshly built B-link tree atomically (`L4`).
pub const PUBLISH_ROOT_TREE: u64 = u64::MAX - 3;
/// System tree ID reserved exclusively for sparse [`super::txn_arena::HeaderDelta`] ops carried
/// inside resolved commit batches (`apply_resolved`) so independent concurrent header updates
/// merge against `header.latest()` without clobbering unrelated fields (`§1.2`).
pub const HEADER_DELTA_TREE: u64 = u64::MAX - 4;

/// Key width for [`BULK_PAGE_TREE`] ops: `target_tree` (`u64` LE), `rel_page` (`u64` LE),
/// `head_len` (`u16` LE), and `tail_start` (`u16` LE).
const BULK_PAGE_KEY_LEN: usize = 2 * size_of::<u64>() + 2 * size_of::<u16>();
/// Key width for [`PUBLISH_ROOT_TREE`] ops: `target_tree` (`u64` LE), `root_rel_page` (`u64` LE),
/// `page_count` (`u64` LE), `key_count` (`u64` LE), and `height` (`u8`).
const PUBLISH_ROOT_KEY_LEN: usize = 4 * size_of::<u64>() + size_of::<u8>();

/// Whether `tree` is a reserved redo system tree ID (never a user B-link tree).
/// Note: [`HEADER_META_TREE`] (`0`) is distinguished solely by `KIND_HEADER`, not by tree ID.
#[inline]
#[must_use]
pub const fn is_system_tree(tree: u64) -> bool {
    tree == EPOCH_SEAL_TREE
        || tree == BULK_PAGE_TREE
        || tree == PUBLISH_ROOT_TREE
        || tree == HEADER_DELTA_TREE
}

/// Encodes a sparse [`super::txn_arena::HeaderDelta`] into a resolved [`Op::Put`] on
/// [`HEADER_DELTA_TREE`] (`key` = `mask` LE `u16`, `value` = 60-byte full `HeaderMetadata`).
pub fn encode_header_delta_op(delta: super::txn_arena::HeaderDelta) -> Op {
    Op::Put {
        tree: HEADER_DELTA_TREE,
        key: delta.mask.to_le_bytes().to_vec(),
        value: delta.values.encode_full().to_vec(),
    }
}

/// Decodes and validates a sparse [`super::txn_arena::HeaderDelta`] from a [`HEADER_DELTA_TREE`]
/// op payload.
pub fn decode_header_delta_op(key: &[u8], value: &[u8]) -> Result<super::txn_arena::HeaderDelta> {
    let mask_bytes: [u8; 2] = key
        .try_into()
        .map_err(|_| corrupt("header delta op key must be 2-byte mask"))?;
    let mask = u16::from_le_bytes(mask_bytes);
    if mask == 0 {
        return Err(corrupt("header delta op mask must be non-zero"));
    }
    let values = HeaderMetadata::decode(value)?;
    Ok(super::txn_arena::HeaderDelta { mask, values })
}

/// Borrowed view of one validated compact fresh-tree page record ([`BULK_PAGE_TREE`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct BulkPageRef<'a> {
    pub tree: u64,
    pub rel_page: u64,
    pub head_len: u16,
    pub tail_start: u16,
    pub data: &'a [u8],
}

/// Validated commit-bound fresh-tree root publication record ([`PUBLISH_ROOT_TREE`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PublishRoot {
    pub tree: u64,
    pub root_rel_page: u64,
    pub page_count: u64,
    pub height: u8,
    pub key_count: u64,
}
/// Byte width of an [`Op::EpochSeal`]'s key: `from_ts`, then [`EpochMembers`]'s `floor`,
/// `split_ts`, `below` (`count`, `digest`) and `above` (`count`, `digest`), each a `u64` LE.
const EPOCH_SEAL_KEY_LEN: usize = 7 * size_of::<u64>();
/// Exact encoded byte width of one [`Op::EpochSeal`] inside `ops_stream` (`13 + 56 = 69` bytes).
const EPOCH_SEAL_OP_LEN: usize = MIN_OP_BYTES + EPOCH_SEAL_KEY_LEN;
/// Exact wire byte width of a complete `MAGIC_V2` [`Op::EpochSeal`] frame (`41 + 69 = 110` bytes).
const EPOCH_SEAL_RECORD_LEN: usize = HEAD_V2 + EPOCH_SEAL_OP_LEN;

/// The commits an [`Op::EpochSeal`] vouches for: every record but a seal, serial or
/// `FLAG_EPOCH_MEMBER`, with `ts` in `(floor, seal_ts)` across all lanes, tallied in two halves
/// around the last checkpoint taken inside that range (`split_ts`; `floor` when none was):
/// `below` holds `(floor, split_ts]` and `above` holds `(split_ts, seal_ts)`.
///
/// Recovery from checkpoint `t` admits the seal only if the records it read match: those in
/// `(t, seal_ts)` match `above` when `t >= split_ts` (that checkpoint is durable and holds
/// `below`), and those in `(max(floor, t), seal_ts)` match `below` and `above` together when
/// `t < split_ts` (it never became durable). A seal never bridges a commit a power cut lost
/// (`T-T1.3.1`, `docs/design/engine.md` §16.1).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct EpochMembers {
    /// Records at or below it are older than the seal's parity or held by a checkpoint durable
    /// before the seal was written ([`Redo::held_by_checkpoint`]).
    pub floor: u64,
    /// The timestamp of the last checkpoint switched to inside the range ([`Redo::switch`]).
    pub split_ts: u64,
    /// The records in `(floor, split_ts]`.
    pub below: Tally,
    /// The records in `(split_ts, seal_ts)`.
    pub above: Tally,
}

/// A count and order-independent digest of commit records.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Tally {
    /// How many records. Each has its own commit timestamp, so it is below `2^64` and never wraps.
    pub count: u64,
    /// XOR of [`record_digest`] over the records: independent of the order lanes appended them,
    /// and changed by any record missing, added or altered.
    pub digest: u64,
}

impl Tally {
    fn add(&mut self, digest: u64) -> Result<()> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        self.digest ^= digest;
        Ok(())
    }

    fn join(self, other: Tally) -> Option<Tally> {
        Some(Tally {
            count: self.count.checked_add(other.count)?,
            digest: self.digest ^ other.digest,
        })
    }
}

/// Optional PITR and replication metadata carried in a `MAGIC_V2` redo record header
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct CommitMeta {
    /// Standalone causal publication second `max(prev_sec, wall_sec, observed_causal_sec)`.
    pub commit_sec: Option<u64>,
    /// Deterministic Raft log index persisted by replicated `apply_resolved`.
    pub raft_index: Option<u64>,
}

/// Stack-allocated encoded `MAGIC_V2` header (`41`, `49`, or `57` bytes; zero heap allocations).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StampedHeader {
    bytes: [u8; MAX_HEAD_V2],
    len: u8,
}

impl StampedHeader {
    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        self.bytes.get(..usize::from(self.len)).unwrap_or(&[])
    }

    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        usize::from(self.len)
    }

    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    #[must_use]
    pub fn flags(&self) -> u8 {
        self.bytes.get(4).copied().unwrap_or(0)
    }
}

/// Extra byte width added to `HEAD_V2` by optional header metadata flags (`0`, `8`, or `16`).
/// Returns `0` when any reserved flag bit is set so `parse_authenticated_header` fails closed on
/// authenticated 41-byte malformed headers.
#[inline]
const fn header_ext_len(flags: u8) -> usize {
    if (flags & !VALID_FLAGS_MASK) != 0 {
        return 0;
    }
    let mut ext = 0usize;
    if (flags & FLAG_HAS_COMMIT_SEC) != 0 {
        ext = ext.saturating_add(size_of::<u64>());
    }
    if (flags & FLAG_HAS_RAFT_INDEX) != 0 {
        ext = ext.saturating_add(size_of::<u64>());
    }
    ext
}

/// Total byte width of a `MAGIC_V2` header for `flags` (`41`, `49`, or `57`).
#[inline]
#[must_use]
pub const fn header_total_len(flags: u8) -> usize {
    HEAD_V2.saturating_add(header_ext_len(flags))
}

/// One record's share of a [`Tally`]: XXH3 over its whole 41-byte header, which holds its `ts`,
/// lengths, `body_hash` and `header_hash`.
#[must_use]
pub fn record_digest(header: &[u8; HEAD_V2]) -> u64 {
    twox_hash::XxHash3_64::oneshot(header)
}

/// [`record_digest`] over a variable-width `MAGIC_V2` header slice (`41`, `49`, or `57` bytes).
#[must_use]
pub fn record_digest_bytes(header: &[u8]) -> u64 {
    twox_hash::XxHash3_64::oneshot(header)
}

/// The [`Tally`] of encoded records `records`, each starting with its `MAGIC_V2` header.
pub fn tally<'a>(records: impl IntoIterator<Item = &'a [u8]>) -> Result<Tally> {
    let mut tally = Tally::default();
    for bytes in records {
        let flags = *bytes
            .get(4)
            .ok_or_else(|| corrupt("redo record shorter than its header"))?;
        let hdr_len = header_total_len(flags);
        let header = bytes
            .get(..hdr_len)
            .ok_or_else(|| corrupt("redo record shorter than its header"))?;
        tally.add(record_digest_bytes(header))?;
    }
    Ok(tally)
}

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
    /// Atomic database header metadata (`schema_cookie`, `user_version`, `application_id`,
    /// monotonic `pg_next_oid`) encoded as a 28-byte LE CRC32C record on system tree
    /// [`HEADER_META_TREE`] (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.5).
    Header(HeaderMetadata),
    /// Prefix-completeness epoch fence (`T-T1.3.1`): certifies every published commit in
    /// `(from_ts, record.ts)` across all lanes is durably flushed ahead of this marker, and
    /// names the epoch members it seals.
    EpochSeal {
        from_ts: u64,
        members: EpochMembers,
    },
    /// A commutative delta committed to column `col_idx` of row `key` (escrow,
    /// [`super::escrow_bamboo::EscrowSlot`]): replayed as the row's integer column plus `delta`.
    EscrowAdd {
        tree: u64,
        key: Vec<u8>,
        col_idx: u16,
        delta: i64,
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
    Header(HeaderMetadata),
    EpochSeal {
        from_ts: u64,
        members: EpochMembers,
    },
    EscrowAdd {
        tree: u64,
        key: &'a [u8],
        col_idx: u16,
        delta: i64,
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
            Self::Header(meta) => Op::Header(meta),
            Self::EpochSeal { from_ts, members } => Op::EpochSeal { from_ts, members },
            Self::EscrowAdd {
                tree,
                key,
                col_idx,
                delta,
            } => Op::EscrowAdd {
                tree,
                key: key.to_vec(),
                col_idx,
                delta,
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

/// Exact encoded byte length of an `EscrowAdd` op inside `ops_stream`.
pub fn escrow_add_encoded_len(key_len: usize) -> Result<usize> {
    remove_encoded_len(key_len)?
        .checked_add(ESCROW_ADD_TAIL)
        .ok_or(LimboError::TooBig)
}

/// Exact encoded byte length of a compact v1 `Header` op inside `ops_stream` (`13 + 28 = 41` bytes).
#[inline]
#[must_use]
pub const fn header_encoded_len() -> usize {
    MIN_OP_BYTES + HeaderMetadata::ENCODED_LEN
}

/// Exact encoded byte length of a full v2 `Header` op inside `ops_stream` (`13 + 60 = 73` bytes).
#[inline]
#[must_use]
pub const fn header_full_encoded_len() -> usize {
    MIN_OP_BYTES + HeaderMetadata::FULL_ENCODED_LEN
}

/// Exact encoded byte length of `meta`'s `Header` op inside `ops_stream`.
#[inline]
#[must_use]
pub const fn header_op_encoded_len(meta: HeaderMetadata) -> usize {
    MIN_OP_BYTES.saturating_add(meta.encoded_len())
}

/// Exact encoded byte length of `op` inside `ops_stream`.
pub fn op_encoded_len(op: &Op) -> Result<usize> {
    match op {
        Op::Put { key, value, .. } => put_encoded_len(key.len(), value.len()),
        Op::Remove { key, .. } => remove_encoded_len(key.len()),
        Op::Made { .. } | Op::Dropped { .. } => Ok(MIN_OP_BYTES),
        Op::Ordered { order, .. } => remove_encoded_len(order.len()),
        Op::Header(meta) => Ok(header_op_encoded_len(*meta)),
        Op::EpochSeal { .. } => Ok(EPOCH_SEAL_OP_LEN),
        Op::EscrowAdd { key, .. } => escrow_add_encoded_len(key.len()),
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

/// Appends one encoded `EscrowAdd` op directly to `out` (validates length before mutating `out`).
pub fn encode_escrow_add_into(
    out: &mut Vec<u8>,
    tree: u64,
    key: &[u8],
    col_idx: u16,
    delta: i64,
) -> Result<()> {
    let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
    out.extend_from_slice(&tree.to_le_bytes());
    out.push(KIND_ESCROW_ADD);
    out.extend_from_slice(&klen.to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&col_idx.to_le_bytes());
    out.extend_from_slice(&delta.to_le_bytes());
    Ok(())
}

/// Stack-allocated encoded `Op::Header` bytes (41-byte v1 compact or 73-byte v2 full).
#[derive(Clone, Copy, Debug)]
pub enum EncodedHeaderOp {
    V1([u8; header_encoded_len()]),
    V2([u8; header_full_encoded_len()]),
}

impl EncodedHeaderOp {
    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::V1(b) => b.as_slice(),
            Self::V2(b) => b.as_slice(),
        }
    }
}

/// Encodes one compact v1 `Header` op (28-byte LE CRC32C record on [`HEADER_META_TREE`]) into a
/// fixed-width stack byte array (zero heap allocations).
pub fn encode_header_bytes(meta: HeaderMetadata) -> Result<[u8; header_encoded_len()]> {
    let encoded = meta.encode();
    let len_u32 = u32::try_from(encoded.len()).map_err(|_| LimboError::TooBig)?;
    let mut out = [0u8; header_encoded_len()];
    let mut at = 0usize;
    write_fixed(&mut out, &mut at, &HEADER_META_TREE.to_le_bytes());
    write_fixed(&mut out, &mut at, &[KIND_HEADER]);
    write_fixed(&mut out, &mut at, &len_u32.to_le_bytes());
    write_fixed(&mut out, &mut at, &encoded);
    Ok(out)
}

/// Encodes one full v2 `Header` op (60-byte LE CRC32C record carrying all 12 fields on
/// [`HEADER_META_TREE`]) into a fixed-width stack byte array (zero heap allocations).
pub fn encode_header_full_bytes(meta: HeaderMetadata) -> Result<[u8; header_full_encoded_len()]> {
    let encoded = meta.encode_full();
    let len_u32 = u32::try_from(encoded.len()).map_err(|_| LimboError::TooBig)?;
    let mut out = [0u8; header_full_encoded_len()];
    let mut at = 0usize;
    write_fixed(&mut out, &mut at, &HEADER_META_TREE.to_le_bytes());
    write_fixed(&mut out, &mut at, &[KIND_HEADER]);
    write_fixed(&mut out, &mut at, &len_u32.to_le_bytes());
    write_fixed(&mut out, &mut at, &encoded);
    Ok(out)
}

/// Encodes one `Header` op into a stack buffer (v1 41B when extended fields are default, else
/// v2 73B carrying all 12 fields) with zero heap allocations.
pub fn encode_header_op_compact(meta: HeaderMetadata) -> Result<EncodedHeaderOp> {
    match meta.encode_compact() {
        super::txn_arena::EncodedHeader::V1(encoded) => {
            let len_u32 = u32::try_from(encoded.len()).map_err(|_| LimboError::TooBig)?;
            let mut out = [0u8; header_encoded_len()];
            let mut at = 0usize;
            write_fixed(&mut out, &mut at, &HEADER_META_TREE.to_le_bytes());
            write_fixed(&mut out, &mut at, &[KIND_HEADER]);
            write_fixed(&mut out, &mut at, &len_u32.to_le_bytes());
            write_fixed(&mut out, &mut at, &encoded);
            Ok(EncodedHeaderOp::V1(out))
        }
        super::txn_arena::EncodedHeader::V2(encoded) => {
            let len_u32 = u32::try_from(encoded.len()).map_err(|_| LimboError::TooBig)?;
            let mut out = [0u8; header_full_encoded_len()];
            let mut at = 0usize;
            write_fixed(&mut out, &mut at, &HEADER_META_TREE.to_le_bytes());
            write_fixed(&mut out, &mut at, &[KIND_HEADER]);
            write_fixed(&mut out, &mut at, &len_u32.to_le_bytes());
            write_fixed(&mut out, &mut at, &encoded);
            Ok(EncodedHeaderOp::V2(out))
        }
    }
}

/// Appends one encoded `Header` op (v1 41B compact or v2 73B full on [`HEADER_META_TREE`]) to `out`.
pub fn encode_header_into(out: &mut Vec<u8>, meta: HeaderMetadata) -> Result<()> {
    let encoded = encode_header_op_compact(meta)?;
    out.extend_from_slice(encoded.as_slice());
    Ok(())
}

/// Exact encoded byte length of one [`BULK_PAGE_TREE`] op inside `ops_stream`.
pub fn bulk_page_encoded_len(data_len: usize) -> Result<usize> {
    put_encoded_len(BULK_PAGE_KEY_LEN, data_len)
}

/// Exact encoded byte length of one [`PUBLISH_ROOT_TREE`] op inside `ops_stream`.
#[inline]
#[must_use]
pub const fn publish_root_encoded_len() -> usize {
    MIN_OP_BYTES + PUBLISH_ROOT_KEY_LEN + size_of::<u32>()
}

/// Appends one compact [`BULK_PAGE_TREE`] page-image op directly to `out`.
pub fn encode_bulk_page_into(
    out: &mut Vec<u8>,
    tree: u64,
    rel_page: u64,
    head_len: u16,
    tail_start: u16,
    data: &[u8],
) -> Result<()> {
    if is_system_tree(tree) {
        return Err(LimboError::InvalidArgument(
            "versioned storage: bulk page targets a system tree".into(),
        ));
    }
    let head = usize::from(head_len);
    let tail = usize::from(tail_start);
    let expected = tail
        .checked_sub(head)
        .and_then(|_| PAGE_SIZE.checked_sub(tail))
        .and_then(|t| head.checked_add(t))
        .ok_or_else(|| corrupt("bulk page compact bounds invalid"))?;
    if data.len() != expected {
        return Err(corrupt("bulk page compact data length mismatch"));
    }
    let mut key = [0u8; BULK_PAGE_KEY_LEN];
    let mut at = 0usize;
    write_fixed(&mut key, &mut at, &tree.to_le_bytes());
    write_fixed(&mut key, &mut at, &rel_page.to_le_bytes());
    write_fixed(&mut key, &mut at, &head_len.to_le_bytes());
    write_fixed(&mut key, &mut at, &tail_start.to_le_bytes());
    encode_put_into(out, BULK_PAGE_TREE, &key, data)
}

/// Appends one [`PUBLISH_ROOT_TREE`] op directly to `out`.
pub fn encode_publish_root_into(out: &mut Vec<u8>, publish: PublishRoot) -> Result<()> {
    if is_system_tree(publish.tree)
        || publish.page_count == 0
        || publish.root_rel_page >= publish.page_count
        || publish.height == 0
        || usize::from(publish.height) > super::blink::MAX_LEVELS
    {
        return Err(corrupt("publish root metadata out of bounds"));
    }
    let mut key = [0u8; PUBLISH_ROOT_KEY_LEN];
    let mut at = 0usize;
    write_fixed(&mut key, &mut at, &publish.tree.to_le_bytes());
    write_fixed(&mut key, &mut at, &publish.root_rel_page.to_le_bytes());
    write_fixed(&mut key, &mut at, &publish.page_count.to_le_bytes());
    write_fixed(&mut key, &mut at, &publish.key_count.to_le_bytes());
    write_fixed(&mut key, &mut at, &[publish.height]);
    encode_put_into(out, PUBLISH_ROOT_TREE, &key, &[])
}

/// Validates and decodes one [`BULK_PAGE_TREE`] payload fail-closed at the redo boundary.
pub fn decode_bulk_page<'a>(key: &[u8], value: &'a [u8]) -> Result<BulkPageRef<'a>> {
    let bad = || corrupt("malformed bulk page redo record");
    if key.len() != BULK_PAGE_KEY_LEN {
        return Err(bad());
    }
    let mut r = Reader { rest: key };
    let tree = r.u64().ok_or_else(bad)?;
    let rel_page = r.u64().ok_or_else(bad)?;
    let head_len = r.u16().ok_or_else(bad)?;
    let tail_start = r.u16().ok_or_else(bad)?;
    if is_system_tree(tree) {
        return Err(bad());
    }
    let head = usize::from(head_len);
    let tail = usize::from(tail_start);
    let expected = tail
        .checked_sub(head)
        .and_then(|_| PAGE_SIZE.checked_sub(tail))
        .and_then(|t| head.checked_add(t))
        .ok_or_else(bad)?;
    if value.len() != expected {
        return Err(bad());
    }
    Ok(BulkPageRef {
        tree,
        rel_page,
        head_len,
        tail_start,
        data: value,
    })
}

/// Validates and decodes one [`PUBLISH_ROOT_TREE`] payload fail-closed at the redo boundary.
pub fn decode_publish_root(key: &[u8], value: &[u8]) -> Result<PublishRoot> {
    let bad = || corrupt("malformed publish root redo record");
    if key.len() != PUBLISH_ROOT_KEY_LEN || !value.is_empty() {
        return Err(bad());
    }
    let mut r = Reader { rest: key };
    let tree = r.u64().ok_or_else(bad)?;
    let root_rel_page = r.u64().ok_or_else(bad)?;
    let page_count = r.u64().ok_or_else(bad)?;
    let key_count = r.u64().ok_or_else(bad)?;
    let height = r.u8().ok_or_else(bad)?;
    if is_system_tree(tree)
        || page_count == 0
        || root_rel_page >= page_count
        || height == 0
        || usize::from(height) > super::blink::MAX_LEVELS
    {
        return Err(bad());
    }
    Ok(PublishRoot {
        tree,
        root_rel_page,
        page_count,
        height,
        key_count,
    })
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
        Op::Header(meta) => encode_header_into(out, *meta),
        Op::EpochSeal { from_ts, members } => {
            out.extend_from_slice(&epoch_seal_op(*from_ts, *members));
            Ok(())
        }
        Op::EscrowAdd {
            tree,
            key,
            col_idx,
            delta,
        } => encode_escrow_add_into(out, *tree, key, *col_idx, *delta),
    }
}

/// Encodes one [`Op::EpochSeal`] inside `ops_stream` on the stack (zero alloc).
fn epoch_seal_op(from_ts: u64, members: EpochMembers) -> [u8; EPOCH_SEAL_OP_LEN] {
    let key_len = u32::try_from(EPOCH_SEAL_KEY_LEN).unwrap_or(u32::MAX);
    let mut op = [0u8; EPOCH_SEAL_OP_LEN];
    let mut at = 0usize;
    write_fixed(&mut op, &mut at, &EPOCH_SEAL_TREE.to_le_bytes());
    write_fixed(&mut op, &mut at, &[KIND_EPOCH_SEAL]);
    write_fixed(&mut op, &mut at, &key_len.to_le_bytes());
    for field in [
        from_ts,
        members.floor,
        members.split_ts,
        members.below.count,
        members.below.digest,
        members.above.count,
        members.above.digest,
    ] {
        write_fixed(&mut op, &mut at, &field.to_le_bytes());
    }
    op
}

/// Encodes one complete 86-byte `MAGIC_V2` [`Op::EpochSeal`] record on the stack (zero alloc).
fn encode_epoch_seal_record(
    from_ts: u64,
    seal_ts: u64,
    members: EpochMembers,
) -> [u8; EPOCH_SEAL_RECORD_LEN] {
    let op = epoch_seal_op(from_ts, members);
    let body_hash = twox_hash::XxHash3_64::oneshot(&op);
    let op_len_u32 = u32::try_from(EPOCH_SEAL_OP_LEN).unwrap_or(u32::MAX);
    let hdr = build_header(FLAG_RAW, 1, op_len_u32, op_len_u32, seal_ts, body_hash);
    let mut out = [0u8; EPOCH_SEAL_RECORD_LEN];
    let mut out_at = 0usize;
    write_fixed(&mut out, &mut out_at, &hdr);
    write_fixed(&mut out, &mut out_at, &op);
    out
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

/// Builds a `MAGIC_V2` header (`41`, `49`, or `57` bytes) carrying optional `commit_sec` and/or
/// `raft_index` authenticated by `header_hash` (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
pub fn build_header_with_meta(
    flags: u8,
    op_count: u32,
    raw_len: u32,
    body_len: u32,
    ts: u64,
    body_hash: u64,
    meta: CommitMeta,
) -> StampedHeader {
    let mut effective_flags = flags & !(FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX);
    if meta.commit_sec.is_some() {
        effective_flags |= FLAG_HAS_COMMIT_SEC;
    }
    if meta.raft_index.is_some() {
        effective_flags |= FLAG_HAS_RAFT_INDEX;
    }
    let mut bytes = [0u8; MAX_HEAD_V2];
    let mut at = 0usize;
    write_fixed(&mut bytes, &mut at, &MAGIC_V2_BYTES);
    write_fixed(&mut bytes, &mut at, &[effective_flags]);
    write_fixed(&mut bytes, &mut at, &op_count.to_le_bytes());
    write_fixed(&mut bytes, &mut at, &raw_len.to_le_bytes());
    write_fixed(&mut bytes, &mut at, &body_len.to_le_bytes());
    write_fixed(&mut bytes, &mut at, &ts.to_le_bytes());
    write_fixed(&mut bytes, &mut at, &body_hash.to_le_bytes());
    if let Some(sec) = meta.commit_sec {
        write_fixed(&mut bytes, &mut at, &sec.to_le_bytes());
    }
    if let Some(raft_index) = meta.raft_index {
        write_fixed(&mut bytes, &mut at, &raft_index.to_le_bytes());
    }
    let hashed_len = at;
    let header_hash = bytes
        .get(..hashed_len)
        .map_or(0, twox_hash::XxHash3_64::oneshot);
    write_fixed(&mut bytes, &mut at, &header_hash.to_le_bytes());
    let len = u8::try_from(at).unwrap_or(0);
    StampedHeader { bytes, len }
}

/// Encodes one `MAGIC_V2` record with `FLAG_RAW` (`0x00`) payload.
pub fn encode(ts: u64, ops: &[Op]) -> Result<Vec<u8>> {
    encode_with_flags_and_meta(ts, ops, FLAG_RAW, false, CommitMeta::default())
}

/// Encodes one `MAGIC_V2` record with `FLAG_RAW` payload and optional [`CommitMeta`] header fields.
pub fn encode_with_meta(ts: u64, ops: &[Op], meta: CommitMeta) -> Result<Vec<u8>> {
    encode_with_flags_and_meta(ts, ops, FLAG_RAW, false, meta)
}

/// Encodes one `MAGIC_V2` record with `FLAG_RAW`, encoding every [`Op::Header`] in full 60-byte
/// v2 format regardless of default extended cookies, with optional [`CommitMeta`] persisted in
/// the sealed journal header.
pub(super) fn encode_with_v2_headers_and_meta(
    ts: u64,
    ops: &[Op],
    meta: CommitMeta,
) -> Result<Vec<u8>> {
    encode_with_flags_and_meta(ts, ops, FLAG_RAW, true, meta)
}

/// Encodes one `MAGIC_V2` parallel epoch-member record (`FLAG_EPOCH_MEMBER`, `T-T1.3.1`).
pub fn encode_epoch_member(ts: u64, ops: &[Op]) -> Result<Vec<u8>> {
    encode_with_flags_and_meta(ts, ops, FLAG_EPOCH_MEMBER, false, CommitMeta::default())
}

/// Encodes one `MAGIC_V2` parallel epoch-member record carrying optional [`CommitMeta`] fields.
pub fn encode_epoch_member_with_meta(ts: u64, ops: &[Op], meta: CommitMeta) -> Result<Vec<u8>> {
    encode_with_flags_and_meta(ts, ops, FLAG_EPOCH_MEMBER, false, meta)
}

fn encode_with_flags_and_meta(
    ts: u64,
    ops: &[Op],
    flags: u8,
    force_v2_headers: bool,
    meta: CommitMeta,
) -> Result<Vec<u8>> {
    let op_count = u32::try_from(ops.len()).map_err(|_| LimboError::TooBig)?;
    let mut raw_len = 0usize;
    for op in ops {
        let add = match op {
            Op::Header(_) if force_v2_headers => header_full_encoded_len(),
            _ => op_encoded_len(op)?,
        };
        raw_len = raw_len.checked_add(add).ok_or(LimboError::TooBig)?;
    }
    let raw_len_u32 = u32::try_from(raw_len).map_err(|_| LimboError::TooBig)?;
    let mut effective_flags = flags & !(FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX);
    if meta.commit_sec.is_some() {
        effective_flags |= FLAG_HAS_COMMIT_SEC;
    }
    if meta.raft_index.is_some() {
        effective_flags |= FLAG_HAS_RAFT_INDEX;
    }
    let hdr_len = header_total_len(effective_flags);
    let total = hdr_len.checked_add(raw_len).ok_or(LimboError::TooBig)?;
    let mut out = Vec::new();
    out.try_reserve_exact(total)
        .map_err(|_| LimboError::OutOfMemory)?;
    out.resize(hdr_len, 0);
    for op in ops {
        match op {
            Op::Header(meta) if force_v2_headers => {
                out.extend_from_slice(&encode_header_full_bytes(*meta)?);
            }
            _ => encode_op_into(&mut out, op)?,
        }
    }
    let payload = out
        .get(hdr_len..)
        .ok_or_else(|| corrupt("encoded redo payload slice out of range"))?;
    let body_hash = twox_hash::XxHash3_64::oneshot(payload);
    let header = build_header_with_meta(
        effective_flags,
        op_count,
        raw_len_u32,
        raw_len_u32,
        ts,
        body_hash,
        meta,
    );
    if let Some(slot) = out.get_mut(..hdr_len) {
        slot.copy_from_slice(header.as_slice());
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

    fn u16(&mut self) -> Option<u16> {
        let b: [u8; 2] = self.take(2)?.try_into().ok()?;
        Some(u16::from_le_bytes(b))
    }

    fn i64(&mut self) -> Option<i64> {
        let b: [u8; 8] = self.take(8)?.try_into().ok()?;
        Some(i64::from_le_bytes(b))
    }
}

fn decode_one_op<'a>(r: &mut Reader<'a>) -> Result<OpRef<'a>> {
    decode_one_op_with_header_format(r).map(|(op, _)| op)
}

fn decode_one_op_with_header_format<'a>(
    r: &mut Reader<'a>,
) -> Result<(OpRef<'a>, Option<HeaderFormat>)> {
    let bad = || corrupt("malformed redo operation stream");
    let tree = r.u64().ok_or_else(bad)?;
    let kind = r.u8().ok_or_else(bad)?;
    let klen = r.u32_usize().ok_or_else(bad)?;
    let key = r.take(klen).ok_or_else(bad)?;
    match kind {
        KIND_PUT => {
            let vlen = r.u32_usize().ok_or_else(bad)?;
            let value = r.take(vlen).ok_or_else(bad)?;
            if tree == BULK_PAGE_TREE {
                let _ = decode_bulk_page(key, value)?;
            } else if tree == PUBLISH_ROOT_TREE {
                let _ = decode_publish_root(key, value)?;
            }
            Ok((OpRef::Put { tree, key, value }, None))
        }
        KIND_REMOVE if tree != BULK_PAGE_TREE && tree != PUBLISH_ROOT_TREE => {
            Ok((OpRef::Remove { tree, key }, None))
        }
        KIND_MADE if key.is_empty() && tree != BULK_PAGE_TREE && tree != PUBLISH_ROOT_TREE => {
            Ok((OpRef::Made { tree }, None))
        }
        KIND_DROPPED if key.is_empty() && tree != BULK_PAGE_TREE && tree != PUBLISH_ROOT_TREE => {
            Ok((OpRef::Dropped { tree }, None))
        }
        KIND_ORDERED if tree != BULK_PAGE_TREE && tree != PUBLISH_ROOT_TREE => {
            Ok((OpRef::Ordered { tree, order: key }, None))
        }
        KIND_HEADER if tree == HEADER_META_TREE => {
            let (meta, format) = HeaderMetadata::decode_versioned(key)?;
            Ok((OpRef::Header(meta), Some(format)))
        }
        KIND_EPOCH_SEAL if tree == EPOCH_SEAL_TREE && key.len() == EPOCH_SEAL_KEY_LEN => {
            let mut fields = Reader { rest: key };
            let mut field = || fields.u64().ok_or_else(bad);
            let from_ts = field()?;
            let members = EpochMembers {
                floor: field()?,
                split_ts: field()?,
                below: Tally {
                    count: field()?,
                    digest: field()?,
                },
                above: Tally {
                    count: field()?,
                    digest: field()?,
                },
            };
            Ok((OpRef::EpochSeal { from_ts, members }, None))
        }
        KIND_ESCROW_ADD => {
            let col_idx = r.u16().ok_or_else(bad)?;
            let delta = r.i64().ok_or_else(bad)?;
            Ok((
                OpRef::EscrowAdd {
                    tree,
                    key,
                    col_idx,
                    delta,
                },
                None,
            ))
        }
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
    meta: CommitMeta,
    header_len: usize,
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

    if flags & !VALID_FLAGS_MASK != 0 {
        return Err(corrupt("redo header has nonzero reserved flags"));
    }
    let commit_sec = if (flags & FLAG_HAS_COMMIT_SEC) != 0 {
        Some(
            r.u64()
                .ok_or_else(|| corrupt("truncated redo header commit_sec"))?,
        )
    } else {
        None
    };
    let raft_index = if (flags & FLAG_HAS_RAFT_INDEX) != 0 {
        Some(
            r.u64()
                .ok_or_else(|| corrupt("truncated redo header raft_index"))?,
        )
    } else {
        None
    };
    if !r.rest.is_empty() {
        return Err(corrupt("redo header has unexpected trailing bytes"));
    }
    let is_lz4 = (flags & FLAG_LZ4) != 0;
    let payload_flags = flags & !(FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX);
    let max_ops = raw_len.checked_div(MIN_OP_BYTES).unwrap_or(0);
    if op_count > max_ops {
        return Err(corrupt("redo header op_count exceeds payload capacity"));
    }
    if op_count == 0 && (raw_len != 0 || body_len != 0 || payload_flags != FLAG_RAW) {
        return Err(corrupt("empty redo record has nonzero payload or flags"));
    }
    if !is_lz4 && raw_len != body_len {
        return Err(corrupt("raw redo record raw_len does not match body_len"));
    }
    if is_lz4 && body_len >= raw_len {
        return Err(corrupt(
            "compressed redo record body_len is not smaller than raw_len",
        ));
    }
    let header_len = header_total_len(flags);
    let _ = header_len
        .checked_add(body_len)
        .ok_or_else(|| corrupt("redo record length overflow"))?;

    Ok(HeaderV2 {
        flags,
        op_count,
        raw_len,
        body_len,
        ts,
        body_hash,
        meta: CommitMeta {
            commit_sec,
            raft_index,
        },
        header_len,
    })
}

fn merge_header_format(
    acc: Option<HeaderFormat>,
    next: Option<HeaderFormat>,
) -> Option<HeaderFormat> {
    match (acc, next) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, b) => b,
    }
}

fn decode_ops_stream_with_header_format(
    ops_stream: &[u8],
    op_count: usize,
) -> Result<(Vec<Op>, Option<HeaderFormat>)> {
    let mut r = Reader { rest: ops_stream };
    let mut ops = Vec::new();
    ops.try_reserve_exact(op_count)
        .map_err(|_| LimboError::OutOfMemory)?;
    let mut header_format = None;
    for _ in 0..op_count {
        let (op, fmt) = decode_one_op_with_header_format(&mut r)?;
        header_format = merge_header_format(header_format, fmt);
        ops.push(op.to_owned());
    }
    if !r.rest.is_empty() {
        return Err(corrupt("trailing bytes in redo operation stream"));
    }
    Ok((ops, header_format))
}

/// Maximum mathematically possible LZ4 block expansion ratio (`lz4_Block_format.md`: every
/// `0xFF` match-length extension byte adds at most 255 output bytes, and every literal or match
/// sequence produces strictly fewer than `255 * input_bytes` output bytes).
const LZ4_MAX_EXPANSION_RATIO: usize = 255;

/// Internal hash-table heap workspace allocated transiently by `lz4_flex::block::compress_into`
/// (`lz4_flex 0.13.1`: `HashTable4KU16` = `4096 * size_of::<u16>()` when `raw_len < u16::MAX`,
/// else `HashTable4K` = `4096 * size_of::<u32>()`; `docs/design/engine.md §16.1`).
pub fn lz4_table_bytes(raw_len: usize) -> usize {
    const HASHTABLE_ENTRIES: usize = 4096;
    if raw_len < usize::from(u16::MAX) {
        HASHTABLE_ENTRIES.saturating_mul(size_of::<u16>())
    } else {
        HASHTABLE_ENTRIES.saturating_mul(size_of::<u32>())
    }
}

/// Zero-allocation structural pre-validation of an LZ4 raw block against `expected_raw_len`
/// (`lz4_Block_format.md`). Fails closed with `LimboError::Corrupt` before allocating
/// `expected_raw_len` bytes on truncated, malformed, or decompression-bomb payloads.
fn validate_lz4_block_len(payload: &[u8], expected_raw_len: usize) -> Result<()> {
    let bad = || corrupt("redo record LZ4 payload invalid or length mismatch");
    if payload.is_empty()
        || expected_raw_len > payload.len().saturating_mul(LZ4_MAX_EXPANSION_RATIO)
    {
        return Err(bad());
    }
    let mut pos = 0usize;
    let mut out_len = 0usize;
    loop {
        let token = *payload.get(pos).ok_or_else(bad)?;
        pos = pos.checked_add(1).ok_or_else(bad)?;

        let mut lit_len = usize::from(token.checked_shr(4).unwrap_or(0));
        if lit_len == 15 {
            loop {
                let ext = *payload.get(pos).ok_or_else(bad)?;
                pos = pos.checked_add(1).ok_or_else(bad)?;
                lit_len = lit_len.checked_add(usize::from(ext)).ok_or_else(bad)?;
                if ext != 255 {
                    break;
                }
            }
        }
        let lit_end = pos.checked_add(lit_len).ok_or_else(bad)?;
        if lit_end > payload.len() {
            return Err(bad());
        }
        pos = lit_end;
        out_len = out_len.checked_add(lit_len).ok_or_else(bad)?;
        if out_len > expected_raw_len {
            return Err(bad());
        }
        if pos == payload.len() {
            break;
        }

        let off_end = pos.checked_add(2).ok_or_else(bad)?;
        let off_bytes: [u8; 2] = payload
            .get(pos..off_end)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(bad)?;
        pos = off_end;
        let offset = usize::from(u16::from_le_bytes(off_bytes));
        if offset == 0 || offset > out_len {
            return Err(bad());
        }

        let ml_nibble = token & 0x0f;
        let mut match_len = usize::from(ml_nibble).checked_add(4).ok_or_else(bad)?;
        if ml_nibble == 15 {
            loop {
                let ext = *payload.get(pos).ok_or_else(bad)?;
                pos = pos.checked_add(1).ok_or_else(bad)?;
                match_len = match_len.checked_add(usize::from(ext)).ok_or_else(bad)?;
                if ext != 255 {
                    break;
                }
            }
        }
        out_len = out_len.checked_add(match_len).ok_or_else(bad)?;
        if out_len > expected_raw_len {
            return Err(bad());
        }
    }
    if out_len != expected_raw_len {
        return Err(bad());
    }
    Ok(())
}

/// Decodes a payload whose `header_hash`, structural invariants, and `body_hash` have ALL passed,
/// reusing `scratch` across LZ4 records in a scan.
fn decode_verified_payload(
    hdr: &HeaderV2,
    payload: &[u8],
    scratch: &mut Vec<u8>,
) -> Result<(Record, Option<HeaderFormat>)> {
    if hdr.flags & !VALID_FLAGS_MASK != 0 {
        return Err(corrupt("redo header has nonzero reserved flags"));
    }
    let (ops, header_format) = match hdr.flags & FLAG_LZ4 {
        FLAG_RAW => decode_ops_stream_with_header_format(payload, hdr.op_count)?,
        FLAG_LZ4 => {
            validate_lz4_block_len(payload, hdr.raw_len)?;
            scratch.clear();
            if scratch.capacity() < hdr.raw_len {
                scratch
                    .try_reserve_exact(hdr.raw_len)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
            scratch.resize(hdr.raw_len, 0);
            let written = lz4_flex::block::decompress_into(payload, scratch)
                .map_err(|_| corrupt("redo record LZ4 decompression failed"))?;
            if written != hdr.raw_len {
                return Err(corrupt("redo record LZ4 decompressed length mismatch"));
            }
            decode_ops_stream_with_header_format(scratch, hdr.op_count)?
        }
        _ => return Err(corrupt("redo header has nonzero reserved flags")),
    };
    Ok((Record { ts: hdr.ts, ops }, header_format))
}

fn read_header_hash_at(slice: &[u8], hashed_len: usize, hdr_len: usize) -> Option<u64> {
    let bytes: [u8; 8] = slice.get(hashed_len..hdr_len)?.try_into().ok()?;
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
    decode_sealed_with_header_format_and_meta(bytes).map(|(record, _, _)| record)
}

/// [`decode_sealed`], also returning the richest [`HeaderFormat`] and optional [`CommitMeta`].
pub(super) fn decode_sealed_with_header_format_and_meta(
    bytes: &[u8],
) -> Result<(Record, Option<HeaderFormat>, CommitMeta)> {
    if bytes.len() < HEAD_V2 {
        return Err(corrupt("sealed redo record truncated"));
    }
    let magic_bytes: [u8; 4] = bytes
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
    let flags = *bytes
        .get(4)
        .ok_or_else(|| corrupt("sealed redo flags truncated"))?;
    let ext = header_ext_len(flags);
    let hashed_len = HEADER_HASHED_LEN.saturating_add(ext);
    let hdr_len = HEAD_V2.saturating_add(ext);
    if bytes.len() < hdr_len {
        return Err(corrupt("sealed redo extended header truncated"));
    }
    let hashed = bytes
        .get(..hashed_len)
        .ok_or_else(|| corrupt("sealed redo header truncated"))?;
    let stored_hdr_hash = read_header_hash_at(bytes, hashed_len, hdr_len)
        .ok_or_else(|| corrupt("sealed redo header checksum truncated"))?;
    if twox_hash::XxHash3_64::oneshot(hashed) != stored_hdr_hash {
        return Err(corrupt("sealed redo record header checksum mismatch"));
    }
    let hdr = parse_authenticated_header(hashed)?;
    if (hdr.flags & FLAG_EPOCH_MEMBER) != 0 {
        return Err(corrupt(
            "sealed redo record must not carry FLAG_EPOCH_MEMBER",
        ));
    }
    let end = hdr
        .header_len
        .checked_add(hdr.body_len)
        .ok_or_else(|| corrupt("sealed redo record length overflow"))?;
    if bytes.len() != end {
        return Err(corrupt(
            "sealed redo record length mismatch or trailing bytes",
        ));
    }
    let payload = bytes
        .get(hdr.header_len..end)
        .ok_or_else(|| corrupt("sealed redo record payload truncated"))?;
    if twox_hash::XxHash3_64::oneshot(payload) != hdr.body_hash {
        return Err(corrupt("sealed redo record body checksum mismatch"));
    }
    let mut lz4_scratch = Vec::new();
    let (record, fmt) = decode_verified_payload(&hdr, payload, &mut lz4_scratch)?;
    Ok((record, fmt, hdr.meta))
}

/// The `MAGIC_V2` records of an unframed redo turn file, in order, up to the first torn tail,
/// each with the byte offset it ends at (`docs/design/engine.md §16.1`).
///
/// Fails closed (`Err(LimboError::Corrupt)`) on retired v1 `MAGIC` (`b"ARDO"`) at offset `0` or
/// an authenticated retired v1 record past it, unrecognized/non-prefix magic at offset `0`,
/// authenticated header structural corruption, or payload decode errors after both checksums
/// pass.
pub fn decode_spans(bytes: &[u8]) -> Result<Vec<(Record, usize)>> {
    Ok(decode_spans_flagged(bytes)?
        .into_iter()
        .map(|(record, end, _)| (record, end))
        .collect())
}

/// [`decode_spans`], also returning each record's header `flags` and optional [`CommitMeta`].
pub fn decode_spans_with_meta(bytes: &[u8]) -> Result<Vec<(Record, usize, u8, CommitMeta)>> {
    Ok(decode_spans_flagged(bytes)?
        .into_iter()
        .map(|(record, end, tallied)| (record, end, tallied.flags, tallied.meta))
        .collect())
}

/// True iff `rest` starts with a whole retired v1 record (`b"ARDO"`, `body_len: u32`,
/// `body_hash: u64` XXH3 over `body`, then `body`) whose body hash checks. Past offset `0`, stale
/// bytes of an older turn (a user value holding `"RICARDO"`, or a torn `b"ARD2"` over a stale
/// `b'O'`) can spell the magic; only an authenticated record is the retired format.
fn is_authenticated_retired_v1(rest: &[u8]) -> bool {
    let mut r = Reader { rest };
    let (Some(_magic), Some(body_len), Some(body_hash)) = (r.u32_raw(), r.u32_usize(), r.u64())
    else {
        return false;
    };
    r.take(body_len)
        .is_some_and(|body| twox_hash::XxHash3_64::oneshot(body) == body_hash)
}

/// How a record recovery read counts toward a seal's [`EpochMembers`], plus its optional header
/// metadata and byte location.
#[derive(Clone, Copy)]
struct Tallied {
    /// It carries [`FLAG_EPOCH_MEMBER`].
    member: bool,
    /// Header `flags` byte.
    flags: u8,
    /// Byte offset where this record started in its redo file.
    start_offset: u64,
    /// Its [`record_digest_bytes`].
    digest: u64,
    /// Optional `commit_sec` and `raft_index` header fields.
    meta: CommitMeta,
    /// Richest [`HeaderFormat`] decoded from any `Op::Header` inside this record.
    header_format: Option<HeaderFormat>,
}

fn decode_spans_flagged(bytes: &[u8]) -> Result<Vec<(Record, usize, Tallied)>> {
    let mut out = Vec::new();
    let mut lz4_scratch = Vec::new();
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
            if magic == RETIRED_MAGIC_V1 && is_authenticated_retired_v1(rest) {
                return Err(corrupt("redo file contains retired format v1 record"));
            }
            if magic != MAGIC_V2 {
                break;
            }
        }

        if rest.len() < HEAD_V2 {
            break;
        }
        let Some(&flags) = rest.get(4) else {
            break;
        };
        let ext = header_ext_len(flags);
        let hashed_len = HEADER_HASHED_LEN.saturating_add(ext);
        let hdr_len = HEAD_V2.saturating_add(ext);
        if rest.len() < hdr_len {
            break;
        }
        let hashed = rest
            .get(..hashed_len)
            .ok_or_else(|| corrupt("redo header prefix out of range"))?;
        let Some(stored_hdr_hash) = read_header_hash_at(rest, hashed_len, hdr_len) else {
            break;
        };
        if twox_hash::XxHash3_64::oneshot(hashed) != stored_hdr_hash {
            break;
        }
        let hdr = parse_authenticated_header(hashed)?;
        let rec_len = hdr
            .header_len
            .checked_add(hdr.body_len)
            .ok_or_else(|| corrupt("redo record length overflow"))?;
        let end = offset
            .checked_add(rec_len)
            .ok_or_else(|| corrupt("redo record offset overflow"))?;
        let Some(payload) = rest.get(hdr.header_len..rec_len) else {
            break;
        };
        if twox_hash::XxHash3_64::oneshot(payload) != hdr.body_hash {
            break;
        }
        let (record, header_format) = decode_verified_payload(&hdr, payload, &mut lz4_scratch)?;
        let header = rest
            .get(..hdr.header_len)
            .ok_or_else(|| corrupt("redo header out of range"))?;
        let start_offset = u64::try_from(offset).map_err(|_| LimboError::IntegerOverflow)?;
        let tallied = Tallied {
            member: (hdr.flags & FLAG_EPOCH_MEMBER) != 0,
            flags: hdr.flags,
            start_offset,
            digest: record_digest_bytes(header),
            meta: hdr.meta,
            header_format,
        };
        out.push((record, end, tallied));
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
        Self::prepare_raw_parts(ops_stream, &[], op_count)
    }

    /// Validates concatenated `prefix || suffix` lengths and computes streaming `body_hash`
    /// without copying into an intermediate buffer.
    pub fn prepare_raw_parts(prefix: &[u8], suffix: &[u8], op_count: u32) -> Result<Self> {
        use std::hash::Hasher;
        let combined_len = prefix
            .len()
            .checked_add(suffix.len())
            .ok_or(LimboError::TooBig)?;
        let raw_len = u32::try_from(combined_len).map_err(|_| LimboError::TooBig)?;
        if op_count == 0 && raw_len != 0 {
            return Err(LimboError::InternalError(
                "versioned storage: non-empty redo stream with zero ops".into(),
            ));
        }
        let max_ops = combined_len.checked_div(MIN_OP_BYTES).unwrap_or(0);
        if usize::try_from(op_count).ok().is_none_or(|c| c > max_ops) {
            return Err(LimboError::InternalError(
                "versioned storage: redo op_count exceeds stream bytes".into(),
            ));
        }
        let total = HEAD_V2
            .checked_add(combined_len)
            .ok_or(LimboError::TooBig)?;
        let _ = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let body_hash = if suffix.is_empty() {
            twox_hash::XxHash3_64::oneshot(prefix)
        } else {
            let mut hasher = twox_hash::XxHash3_64::with_seed(0);
            hasher.write(prefix);
            hasher.write(suffix);
            hasher.finish()
        };
        Ok(Self {
            flags: FLAG_RAW,
            op_count,
            raw_len,
            body_len: raw_len,
            body_hash,
        })
    }

    /// Validates lengths and computes `body_hash` off-lock for an LZ4-compressed (`FLAG_LZ4`)
    /// `MAGIC_V2` record (`compressed.len() < raw_len`, `docs/design/engine.md §16.1`).
    pub fn prepare_lz4(raw_len: usize, compressed: &[u8], op_count: u32) -> Result<Self> {
        if op_count == 0 || compressed.is_empty() || compressed.len() >= raw_len {
            return Err(LimboError::InternalError(
                "versioned storage: invalid LZ4 redo payload bounds".into(),
            ));
        }
        let raw_len_u32 = u32::try_from(raw_len).map_err(|_| LimboError::TooBig)?;
        let body_len_u32 = u32::try_from(compressed.len()).map_err(|_| LimboError::TooBig)?;
        let max_ops = raw_len.checked_div(MIN_OP_BYTES).unwrap_or(0);
        if usize::try_from(op_count).ok().is_none_or(|c| c > max_ops) {
            return Err(LimboError::InternalError(
                "versioned storage: redo op_count exceeds stream bytes".into(),
            ));
        }
        let total = HEAD_V2
            .checked_add(compressed.len())
            .ok_or(LimboError::TooBig)?;
        let _ = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let body_hash = twox_hash::XxHash3_64::oneshot(compressed);
        Ok(Self {
            flags: FLAG_LZ4,
            op_count,
            raw_len: raw_len_u32,
            body_len: body_len_u32,
            body_hash,
        })
    }

    /// Marks this frame as a parallel epoch-member commit (`FLAG_EPOCH_MEMBER`, `T-T1.3.1`).
    #[inline]
    pub const fn with_epoch_member(mut self) -> Self {
        if self.op_count > 0 {
            self.flags |= FLAG_EPOCH_MEMBER;
        }
        self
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

    /// Stamps `ts` and optional [`CommitMeta`] into a stack-allocated header (`41`, `49`, or `57` bytes).
    pub fn stamp_with_meta(&self, ts: u64, meta: CommitMeta) -> StampedHeader {
        build_header_with_meta(
            self.flags,
            self.op_count,
            self.raw_len,
            self.body_len,
            ts,
            self.body_hash,
            meta,
        )
    }

    pub fn flags(&self) -> u8 {
        self.flags
    }

    pub fn raw_len(&self) -> u32 {
        self.raw_len
    }

    pub fn body_len(&self) -> u32 {
        self.body_len
    }

    pub fn op_count(&self) -> u32 {
        self.op_count
    }
}

/// One stripe's pending `MAGIC_V2` records for a single redo turn.
struct StripeTurn {
    bytes: Vec<u8>,
    /// `(ts, byte_offset, byte_len)` for each framed record in `bytes`.
    index: Vec<(u64, u32, u32)>,
    first_ts: u64,
    last_ts: u64,
    sorted: bool,
    /// True iff every record currently buffered in `bytes` carries `FLAG_EPOCH_MEMBER`, allowing
    /// zero-sort, zero-copy vectored `pwritev` directly out of stripe buffers (`T-T1.3.1`).
    all_epoch_member: bool,
}

impl StripeTurn {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            index: Vec::new(),
            first_ts: 0,
            last_ts: 0,
            sorted: true,
            all_epoch_member: true,
        }
    }

    fn clear_reset(&mut self) {
        self.bytes = Vec::new();
        self.index = Vec::new();
        self.first_ts = 0;
        self.last_ts = 0;
        self.sorted = true;
        self.all_epoch_member = true;
    }

    fn clear_keep_cap(&mut self) {
        self.bytes.clear();
        self.index.clear();
        self.first_ts = 0;
        self.last_ts = 0;
        self.sorted = true;
        self.all_epoch_member = true;
    }

    /// Extracts all records with `ts <= ceiling` into `spare` (reusing its allocated buffers to
    /// avoid per-flush stripe reallocations), leaving any newer records (`ts > ceiling`) compacted
    /// in place so on-disk lane files remain strictly monotonic in `ts` across consecutive flushes
    /// (`T-T1.3.1`). Returns `true` iff at least one record was moved into `spare`.
    fn take_through_reusing(&mut self, ceiling: u64, spare: &mut Self) -> bool {
        if self.index.is_empty() || self.first_ts > ceiling {
            return false;
        }
        spare.clear_keep_cap();
        if self.last_ts <= ceiling {
            std::mem::swap(self, spare);
            return true;
        }
        if self.sorted {
            // Fast O(log N + suffix_len) split under the stripe lock: move the large `<= ceiling`
            // prefix into `spare` by O(1) buffer swap and copy only the tiny `> ceiling` tail.
            let split = self.index.partition_point(|&(ts, _, _)| ts <= ceiling);
            if split == 0 {
                return false;
            }
            if split >= self.index.len() {
                std::mem::swap(self, spare);
                return true;
            }
            let Some(&(_, cut_off_u32, _)) = self.index.get(split) else {
                return false;
            };
            let cut_off = usize::try_from(cut_off_u32).unwrap_or(self.bytes.len());
            let mut kept_first = u64::MAX;
            let mut kept_last = 0u64;
            let mut kept_all_epoch_member = self.all_epoch_member;
            let mut prefix_all_epoch_member = self.all_epoch_member;
            if let Some(tail_index) = self.index.get(split..) {
                if let Some(tail_bytes) = self.bytes.get(cut_off..) {
                    spare.bytes.extend_from_slice(tail_bytes);
                }
                spare.index.reserve(tail_index.len());
                if !self.all_epoch_member {
                    kept_all_epoch_member = true;
                }
                for &(rec_ts, off, len) in tail_index {
                    let rel_off = off.saturating_sub(cut_off_u32);
                    if !self.all_epoch_member && kept_all_epoch_member {
                        let flag_idx = usize::try_from(rel_off).ok().and_then(|o| o.checked_add(4));
                        let rec_epoch_member = flag_idx
                            .and_then(|idx| spare.bytes.get(idx))
                            .is_some_and(|&f| (f & FLAG_EPOCH_MEMBER) != 0);
                        if !rec_epoch_member {
                            kept_all_epoch_member = false;
                        }
                    }
                    if kept_first == u64::MAX {
                        kept_first = rec_ts;
                    }
                    kept_last = rec_ts;
                    spare.index.push((rec_ts, rel_off, len));
                }
            }
            if !self.all_epoch_member {
                prefix_all_epoch_member = true;
                if let Some(prefix_index) = self.index.get(..split) {
                    for &(_, off, _) in prefix_index {
                        let flag_idx = usize::try_from(off).ok().and_then(|o| o.checked_add(4));
                        let rec_epoch_member = flag_idx
                            .and_then(|idx| self.bytes.get(idx))
                            .is_some_and(|&f| (f & FLAG_EPOCH_MEMBER) != 0);
                        if !rec_epoch_member {
                            prefix_all_epoch_member = false;
                            break;
                        }
                    }
                }
            }
            let prefix_last = self
                .index
                .get(split.saturating_sub(1))
                .map_or(self.first_ts, |&(ts, _, _)| ts);
            self.bytes.truncate(cut_off);
            self.index.truncate(split);
            self.last_ts = prefix_last;
            self.all_epoch_member = prefix_all_epoch_member;
            spare.first_ts = if spare.index.is_empty() {
                0
            } else {
                kept_first
            };
            spare.last_ts = kept_last;
            spare.sorted = true;
            spare.all_epoch_member = kept_all_epoch_member;
            std::mem::swap(self, spare);
            return !spare.index.is_empty();
        }
        let mut kept_bytes = Vec::new();
        let mut kept_index = Vec::new();
        let mut kept_first = u64::MAX;
        let mut kept_last = 0u64;
        let mut kept_sorted = true;
        let mut kept_all_epoch_member = true;
        for &(rec_ts, off, len) in &self.index {
            let start = usize::try_from(off).unwrap_or(usize::MAX);
            let end = start.saturating_add(usize::try_from(len).unwrap_or(usize::MAX));
            let Some(slice) = self.bytes.get(start..end) else {
                continue;
            };
            let rec_epoch_member = slice.get(4).is_some_and(|&f| (f & FLAG_EPOCH_MEMBER) != 0);
            if rec_ts <= ceiling {
                let dst_off = u32::try_from(spare.bytes.len()).unwrap_or(u32::MAX);
                spare.bytes.extend_from_slice(slice);
                if !rec_epoch_member {
                    spare.all_epoch_member = false;
                }
                if spare.index.is_empty() {
                    spare.first_ts = rec_ts;
                    spare.last_ts = rec_ts;
                    spare.sorted = true;
                } else {
                    if rec_ts <= spare.last_ts {
                        spare.sorted = false;
                    }
                    spare.first_ts = spare.first_ts.min(rec_ts);
                    spare.last_ts = spare.last_ts.max(rec_ts);
                }
                spare.index.push((rec_ts, dst_off, len));
            } else {
                let dst_off = u32::try_from(kept_bytes.len()).unwrap_or(u32::MAX);
                kept_bytes.extend_from_slice(slice);
                if !rec_epoch_member {
                    kept_all_epoch_member = false;
                }
                if kept_index.is_empty() {
                    kept_first = rec_ts;
                    kept_last = rec_ts;
                    kept_sorted = true;
                } else {
                    if rec_ts <= kept_last {
                        kept_sorted = false;
                    }
                    kept_first = kept_first.min(rec_ts);
                    kept_last = kept_last.max(rec_ts);
                }
                kept_index.push((rec_ts, dst_off, len));
            }
        }
        self.bytes.clear();
        self.bytes.extend_from_slice(&kept_bytes);
        self.index.clear();
        self.index.extend_from_slice(&kept_index);
        self.first_ts = if self.index.is_empty() { 0 } else { kept_first };
        self.last_ts = kept_last;
        self.sorted = kept_sorted;
        self.all_epoch_member = kept_all_epoch_member;
        !spare.index.is_empty()
    }

    /// Discards every pending record with `ts <= ceiling` from this turn buffer so commits already
    /// durably covered by a checkpoint (`Redo::cut`) are never flushed behind newer records later.
    /// Returns the exact number of discarded framed bytes.
    fn drop_through(&mut self, ceiling: u64) -> u64 {
        if self.index.is_empty() || self.first_ts > ceiling {
            return 0;
        }
        if self.last_ts <= ceiling {
            let dropped = u64::try_from(self.bytes.len()).unwrap_or(u64::MAX);
            self.clear_reset();
            return dropped;
        }
        let mut discarded = Self::new();
        let _ = self.take_through_reusing(ceiling, &mut discarded);
        u64::try_from(discarded.bytes.len()).unwrap_or(u64::MAX)
    }

    fn earliest_above(&self, lane_durable: u64) -> Option<u64> {
        if self.index.is_empty() || self.last_ts <= lane_durable {
            return None;
        }
        if self.first_ts > lane_durable {
            return Some(self.first_ts);
        }
        self.index
            .iter()
            .filter_map(|&(ts, _, _)| if ts > lane_durable { Some(ts) } else { None })
            .min()
    }
}

/// Summary of the drained stripes belonging to a single epoch parity (`closed_parity` or
/// `active_parity`) within one flush pass, used to evaluate `straddles_boundary` per parity
/// partition rather than across the already-ordered parity seam (`T-T1.3.1`).
#[derive(Clone, Copy)]
struct ParityDrainSpan {
    count: usize,
    first_ts: u64,
    last_ts: u64,
    all_epoch_member: bool,
    single_sorted: bool,
}

impl ParityDrainSpan {
    const fn empty() -> Self {
        Self {
            count: 0,
            first_ts: u64::MAX,
            last_ts: 0,
            all_epoch_member: true,
            single_sorted: true,
        }
    }

    fn record(&mut self, st: &StripeTurn) {
        if self.count == 0 {
            self.first_ts = st.first_ts;
            self.last_ts = st.last_ts;
            self.all_epoch_member = st.all_epoch_member;
            self.single_sorted = st.sorted;
        } else {
            self.first_ts = self.first_ts.min(st.first_ts);
            self.last_ts = self.last_ts.max(st.last_ts);
            self.all_epoch_member &= st.all_epoch_member;
            self.single_sorted = false;
        }
        self.count = self.count.saturating_add(1);
    }

    const fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn vectored_ok(&self, redo: &Redo) -> bool {
        if self.count == 0 {
            return true;
        }
        if !self.all_epoch_member {
            return false;
        }
        (self.count == 1 && self.single_sorted)
            || !redo.straddles_boundary(self.first_ts, self.last_ts)
    }
}

/// One stripe's pending turns on a lane.
struct StripePending {
    turns: [StripeTurn; 2],
}

impl StripePending {
    fn new() -> Self {
        Self {
            turns: [StripeTurn::new(), StripeTurn::new()],
        }
    }

    /// Whether turn `turn` holds a record at or below `ceiling` (`first_ts` is its oldest).
    fn holds_through(&self, turn: usize, ceiling: u64) -> bool {
        self.turns
            .get(turn)
            .is_some_and(|tb| !tb.index.is_empty() && tb.first_ts <= ceiling)
    }

    fn earliest_undurable(&self, lane_durable: u64) -> u64 {
        let mut earliest = u64::MAX;
        for turn in &self.turns {
            if let Some(ts) = turn.earliest_above(lane_durable) {
                earliest = earliest.min(ts);
            }
        }
        earliest
    }
}

/// One epoch-parity bucket (`0` or `1`) of a stripe's pending `MAGIC_V2` records, isolated on its
/// own cache line and mutex so parallel writers appending to the new epoch parity never contend
/// with the durable flusher draining the frozen prior epoch parity (`no-shared-writes`, `T-T1.3.1`).
#[repr(align(128))]
struct ParityBucket {
    pending: Mutex<StripePending>,
    dirty_since_ts: AtomicU64,
    unreported_logged: [AtomicU64; 2],
    has_pending: [AtomicBool; 2],
    /// This bucket's share of its parity's [`EpochMembers::above`]: added to by the appender
    /// holding `pending`, moved into `below` by [`Redo::switch`] once no append at or below its
    /// checkpoint is in flight, and read once the parity is closed.
    member_count: AtomicU64,
    member_digest: AtomicU64,
}

impl ParityBucket {
    fn new() -> Self {
        Self {
            pending: Mutex::new(StripePending::new()),
            dirty_since_ts: AtomicU64::new(u64::MAX),
            unreported_logged: [AtomicU64::new(0), AtomicU64::new(0)],
            has_pending: [AtomicBool::new(false), AtomicBool::new(false)],
            member_count: AtomicU64::new(0),
            member_digest: AtomicU64::new(0),
        }
    }

    fn take_members(&self) -> Tally {
        Tally {
            count: self.member_count.swap(0, Ordering::AcqRel),
            digest: self.member_digest.swap(0, Ordering::AcqRel),
        }
    }
}

/// One parity's [`EpochMembers`] bounds and `below` half. Written only while no commit publishes
/// (`Clock::publish_gate.write()`): [`Redo::flip_epoch_parity`], [`Redo::switch`] and
/// [`Redo::held_by_checkpoint`].
struct ParityHalves {
    /// The seal timestamp reserved when this parity opened: it holds the records with `ts` past it.
    opened_at: AtomicU64,
    floor: AtomicU64,
    split_ts: AtomicU64,
    below_count: AtomicU64,
    below_digest: AtomicU64,
}

impl ParityHalves {
    fn new(opened_at: u64) -> Self {
        Self {
            opened_at: AtomicU64::new(opened_at),
            floor: AtomicU64::new(opened_at),
            split_ts: AtomicU64::new(opened_at),
            below_count: AtomicU64::new(0),
            below_digest: AtomicU64::new(0),
        }
    }

    fn open_at(&self, opened_at: u64) {
        self.opened_at.store(opened_at, Ordering::Release);
        self.floor.store(opened_at, Ordering::Release);
        self.split_ts.store(opened_at, Ordering::Release);
        self.below_count.store(0, Ordering::Release);
        self.below_digest.store(0, Ordering::Release);
    }

    fn below(&self) -> Tally {
        Tally {
            count: self.below_count.load(Ordering::Acquire),
            digest: self.below_digest.load(Ordering::Acquire),
        }
    }

    fn set_below(&self, below: Tally) {
        self.below_count.store(below.count, Ordering::Release);
        self.below_digest.store(below.digest, Ordering::Release);
    }

    /// Advances the parity's empty-epoch floor past a standalone serial commit (`!FLAG_EPOCH_MEMBER`)
    /// so the next parallel epoch's [`EpochMembers`] vouches strictly for `(from_ts, seal_ts)` and
    /// never includes pre-`from_ts` serial commits.
    fn advance_serial_floor(&self, ts: u64) {
        self.floor.fetch_max(ts, Ordering::AcqRel);
        self.split_ts.fetch_max(ts, Ordering::AcqRel);
    }
}

/// How a redo append interacts with the active parity's [`EpochMembers`] tally and serial floor
/// (`no-implicit-states`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum EpochTally {
    /// Record belongs to an open parallel epoch (either `FLAG_EPOCH_MEMBER` or a serial commit
    /// stamped while `Clock::has_pending_seal()` is true): tally into `bucket.member_count` and
    /// `bucket.member_digest`.
    Member,
    /// Standalone serial commit stamped under `Clock::publish_gate.write()` while
    /// `!Clock::has_pending_seal()`: skip bucket tallying and advance `halves.floor` /
    /// `halves.split_ts` inline.
    SerialAdvanceFloor,
    /// Flat-combiner serial commit stamped while `!Clock::has_pending_seal()` whose `ts` was
    /// already reflected in `halves.floor` / `halves.split_ts` via
    /// [`Redo::advance_serial_floor_locked`] under `Clock::publish_gate.write()`: skip bucket
    /// tallying without modifying `halves`.
    SerialPreAdvanced,
}

/// Double-buffer epoch parity count (`0` and `1`) per [`AppendStripe`].
const EPOCH_PARITIES: usize = 2;

/// Cache-line-isolated double-buffered append stripe on a [`Lane`] eliminating cross-core mutex
/// contention and tail-copy memmoves between concurrent writers and `amphora-vflush`.
struct AppendStripe {
    buckets: [ParityBucket; EPOCH_PARITIES],
}

impl AppendStripe {
    fn new() -> Self {
        Self {
            buckets: [ParityBucket::new(), ParityBucket::new()],
        }
    }
}

/// Cache-line-isolated in-flight commit timestamp slot used as a lock-free prefix fence
/// between parallel off-`Clock::publish` redo appends and [`Redo::sync_all_arc`] (`T-T1.3.1`).
#[repr(align(128))]
struct InFlightSlot(AtomicU64);

/// Number of fixed cache-line-padded in-flight slots, matching `CommitCombiner`'s 64-bit mask.
const IN_FLIGHT_SLOTS: usize = u64::BITS as usize;

/// What the log's flushes have done: their count and the records they carried. Records over
/// flushes is the group size, which no constant sets: each flush carries what arrived while the
/// one before it ran, so it follows the device's flush time as the log measures it, flush by flush.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Counters {
    pub flushes: u64,
    pub records: u64,
}

/// One-sided Bonferroni denominator for `alpha = 0.05` (`alpha / (2 * K) = 1 / (40 * K)`,
/// matching `learned_costs.rs:221-265` and `docs/design/engine.md §16.2`).
const ALPHA_ONE_SIDED_DENOM: u128 = 40;
/// Maximum exact power-of-two exponent representable in `u128` (`2^127`).
const MAX_BINOMIAL_N: u32 = u128::BITS.saturating_sub(1);

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a.checked_rem(b).unwrap_or(0);
        a = b;
        b = r;
    }
    a
}

fn ceil_log2_u128(x: u128) -> u32 {
    match x.checked_sub(1) {
        None | Some(0) => 0,
        Some(m) => u128::BITS.saturating_sub(m.leading_zeros()),
    }
}

/// Number of upward geometric doubling steps `K = max(1, ceil(log2(max_lanes)))` along the exact
/// lane ladder `{1, 2, 4, ..., 2^(K-1), max_lanes}` (`docs/design/engine.md §16.2`).
pub fn adaptive_doubling_steps(max_lanes: usize) -> usize {
    if max_lanes <= 1 {
        return 1;
    }
    let m = max_lanes.saturating_sub(1);
    let bits = usize::BITS.saturating_sub(m.leading_zeros());
    usize::try_from(bits).unwrap_or(1).max(1)
}

/// Next upward doubling step on `{1, 2, 4, ..., 2^(K-1), max_lanes}`.
pub fn adaptive_next_step(width: usize, max_lanes: usize) -> usize {
    width.max(1).saturating_mul(2).min(max_lanes.max(1))
}

/// Exact downward inverse along `{1, 2, 4, ..., 2^(K-1), max_lanes}` (`6 -> 4 -> 2 -> 1`,
/// `docs/design/engine.md §16.2`).
pub fn adaptive_prev_step(width: usize) -> usize {
    if width <= 1 {
        return 1;
    }
    let shift = usize::BITS
        .saturating_sub(1)
        .saturating_sub(width.saturating_sub(1).leading_zeros());
    1usize.checked_shl(shift).unwrap_or(1)
}

/// Base combinatorial minimum horizon `N_min(K) = ceil(log2(40 * K))` (`docs/design/engine.md §16.2`).
pub fn adaptive_min_horizon(max_lanes: usize) -> u32 {
    let k = u128::try_from(adaptive_doubling_steps(max_lanes)).unwrap_or(1);
    let denom = ALPHA_ONE_SIDED_DENOM.saturating_mul(k);
    ceil_log2_u128(denom)
}

/// Upward probe fixed horizon `N = min(N_r * (r + 1), 127)` and funding gate
/// `required_pairs = N_r * 2^r` for retry index `r = up_rejections[step]`, or `None` once
/// saturated past `127` / `u64` precision (`docs/design/engine.md §16.2`).
pub fn adaptive_up_horizon(max_lanes: usize, retry_index: u32) -> Option<(u32, u64)> {
    let n_min = adaptive_min_horizon(max_lanes);
    let n_r = n_min.checked_add(retry_index)?.checked_add(1)?;
    if n_r > MAX_BINOMIAL_N {
        return None;
    }
    let scale = 1u64.checked_shl(retry_index)?;
    let required_pairs = u64::from(n_r).checked_mul(scale)?;
    let horizon = n_r
        .saturating_mul(retry_index.saturating_add(1))
        .min(MAX_BINOMIAL_N);
    Some((horizon, required_pairs))
}

/// Exact overflow-free `u128` one-sided conditional binomial sign test deciding
/// `2^(-n) * sum_{k=successes}^{n} C(n, k) <= 1 / (40 * k_steps * 2^retry_shift)`
/// (`docs/design/engine.md §16.2`).
pub fn binomial_tail_le_alpha(n: u32, successes: u32, k_steps: usize, retry_shift: u32) -> bool {
    if n == 0 || n > MAX_BINOMIAL_N || successes > n || n <= retry_shift || k_steps == 0 {
        return false;
    }
    let exp = n.saturating_sub(retry_shift);
    let Some(power) = 1u128.checked_shl(exp) else {
        return false;
    };
    let Ok(k_u128) = u128::try_from(k_steps) else {
        return false;
    };
    let Some(denom) = ALPHA_ONE_SIDED_DENOM.checked_mul(k_u128) else {
        return false;
    };
    let Some(limit) = power.checked_div(denom) else {
        return false;
    };
    if limit == 0 {
        return false;
    }
    let mut term = 1u128;
    let mut sum = 1u128;
    if sum > limit {
        return false;
    }
    let mut j = n;
    while j > successes {
        let num = u128::from(j);
        let den = u128::from(n.saturating_sub(j).saturating_add(1));
        let g = gcd_u128(num, den);
        let Some(den_red) = den.checked_div(g) else {
            return false;
        };
        let Some(num_red) = num.checked_div(g) else {
            return false;
        };
        let Some(q) = term.checked_div(den_red) else {
            return false;
        };
        let Some(next_term) = q.checked_mul(num_red) else {
            return false;
        };
        term = next_term;
        let Some(next_sum) = sum.checked_add(term) else {
            return false;
        };
        sum = next_sum;
        if sum > limit {
            return false;
        }
        j = j.saturating_sub(1);
    }
    true
}

/// Snapshot of online lane-adaptation state (`Redo::adaptation_stats`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct AdaptationStats {
    pub enabled: bool,
    pub active_lanes: usize,
    pub routing_lanes: usize,
    pub prior_epoch_waves: u64,
    pub probes_completed: u64,
    pub probes_aborted: u64,
    pub promotions: u64,
    pub collapses: u64,
    pub up_rejections_at_current_step: u32,
    pub in_probe: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ProbeDirection {
    Up,
    Down,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ArmKind {
    Control,
    Candidate,
}

#[derive(Clone, Copy, Debug)]
struct ArmMetrics {
    records: u64,
    nanos: u128,
}

/// Exact integer rate comparison for `d_i = ln(r_cand) - ln(r_ctrl)` (zero FP rounding/NaN).
fn compare_arm_rates(cand: ArmMetrics, ctrl: ArmMetrics) -> std::cmp::Ordering {
    match (cand.nanos, ctrl.nanos) {
        (0, 0) => cand.records.cmp(&ctrl.records),
        (0, _) => {
            if cand.records > 0 {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        }
        (_, 0) => {
            if ctrl.records > 0 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        }
        (c_ns, t_ns) => {
            let lhs = u128::from(cand.records).saturating_mul(t_ns);
            let rhs = u128::from(ctrl.records).saturating_mul(c_ns);
            lhs.cmp(&rhs)
        }
    }
}

enum ProbeClock {
    Real,
    Virtual(Arc<dyn Fn() -> u64 + Send + Sync>),
}

#[derive(Clone, Copy, Debug)]
enum ArmStart {
    Real(Instant),
    Virtual(u64),
}

impl ProbeClock {
    fn now(&self) -> ArmStart {
        match self {
            Self::Real => ArmStart::Real(Instant::now()),
            Self::Virtual(f) => ArmStart::Virtual(f()),
        }
    }
}

impl ArmStart {
    fn elapsed_nanos(self, clock: &ProbeClock) -> u128 {
        match (self, clock) {
            (Self::Real(t), ProbeClock::Real) => t.elapsed().as_nanos(),
            (Self::Virtual(t0), ProbeClock::Virtual(f)) => u128::from(f().saturating_sub(t0)),
            _ => 0,
        }
    }
}

fn random_coin_seed() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let mut h = RandomState::new().build_hasher();
    h.write_u64(0x5734_4332_425f_4c41);
    h.finish()
}

fn draw_fair_coin(seed: u64, counter: &mut u64) -> bool {
    let mut input = [0u8; 16];
    if let Some(lo) = input.get_mut(..8) {
        lo.copy_from_slice(&seed.to_le_bytes());
    }
    if let Some(hi) = input.get_mut(8..16) {
        hi.copy_from_slice(&counter.to_le_bytes());
    }
    *counter = counter.wrapping_add(1);
    (twox_hash::XxHash3_64::oneshot(&input) & 1) == 0
}

#[derive(Clone, Copy, Debug)]
struct ActiveArm {
    kind: ArmKind,
    arm_seq: u64,
    reserved: u64,
    in_flight: u64,
    done: u64,
    records: u64,
    start: Option<ArmStart>,
    peak_concurrency: usize,
}

impl ActiveArm {
    fn new(kind: ArmKind, arm_seq: u64, initial_concurrency: usize) -> Self {
        Self {
            kind,
            arm_seq,
            reserved: 0,
            in_flight: 0,
            done: 0,
            records: 0,
            start: None,
            peak_concurrency: initial_concurrency,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ProbeSpec {
    direction: ProbeDirection,
    w_ctrl: usize,
    w_cand: usize,
    w_arm: u64,
    horizon: u32,
    retry_index: u32,
}

struct ActiveProbe {
    probe_id: u64,
    spec: ProbeSpec,
    completed_pairs: u32,
    pos: u32,
    neg: u32,
    first_arm: Option<(ArmKind, ArmMetrics)>,
    arm: ActiveArm,
    next_pair_control_first: Option<bool>,
}

impl ActiveProbe {
    fn start(
        probe_id: u64,
        spec: ProbeSpec,
        first_control_first: bool,
        initial_concurrency: usize,
    ) -> Self {
        let first_kind = if first_control_first {
            ArmKind::Control
        } else {
            ArmKind::Candidate
        };
        Self {
            probe_id,
            spec,
            completed_pairs: 0,
            pos: 0,
            neg: 0,
            first_arm: None,
            arm: ActiveArm::new(first_kind, 0, initial_concurrency),
            next_pair_control_first: None,
        }
    }
}

enum Phase {
    Steady,
    DrainingToProbe {
        spec: ProbeSpec,
        first_control_first: bool,
        last_obs: usize,
    },
    Probing(ActiveProbe),
}

struct ProbeState {
    active_lanes: usize,
    up_rejections: Vec<u32>,
    prior_epoch_waves: u64,
    total_in_flight: u64,
    transition_gen: u64,
    next_probe_id: u64,
    coin_seed: u64,
    coin_counter: u64,
    phase: Phase,
    probes_completed: u64,
    probes_aborted: u64,
    promotions: u64,
    collapses: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SyncTicketKind {
    Steady,
    ProbeArm { probe_id: u64, arm_seq: u64 },
}

enum TicketAttempt<'a> {
    Acquired(SyncTicket<'a>),
    Wait(u64),
}

struct SyncTicket<'a> {
    adaptive: &'a Adaptive,
    routing_lanes: &'a AtomicUsize,
    kind: SyncTicketKind,
    completed: bool,
}

impl<'a> SyncTicket<'a> {
    fn new(adaptive: &'a Adaptive, routing_lanes: &'a AtomicUsize, kind: SyncTicketKind) -> Self {
        Self {
            adaptive,
            routing_lanes,
            kind,
            completed: false,
        }
    }

    fn complete(mut self, records: u64) {
        self.completed = true;
        self.adaptive
            .on_ticket_complete(self.kind, records, self.routing_lanes);
    }
}

impl Drop for SyncTicket<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.adaptive
                .on_ticket_failed(self.kind, self.routing_lanes);
        }
    }
}

struct SyncDemandGuard<'a> {
    adaptive: &'a Adaptive,
}

impl<'a> SyncDemandGuard<'a> {
    fn enter(adaptive: &'a Adaptive) -> Self {
        let now = adaptive
            .concurrent_syncs
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        adaptive.window_peak_syncs.fetch_max(now, Ordering::AcqRel);
        Self { adaptive }
    }
}

impl Drop for SyncDemandGuard<'_> {
    fn drop(&mut self) {
        let _ =
            self.adaptive
                .concurrent_syncs
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    Some(n.saturating_sub(1))
                });
    }
}

/// Online demand-driven lane-adaptation controller (`docs/design/engine.md §16.2`).
/// Lock order: `lane.ends -> probe` (leaf lock; `probe_cv.wait` runs strictly outside lane locks).
#[repr(align(128))]
struct Adaptive {
    max_lanes: usize,
    k_steps: usize,
    concurrent_syncs: AtomicUsize,
    window_peak_syncs: AtomicUsize,
    clock: ProbeClock,
    probe: parking_lot::Mutex<ProbeState>,
    probe_cv: parking_lot::Condvar,
}

impl Adaptive {
    fn new(max_lanes: usize, seed: u64, clock: ProbeClock) -> Self {
        let k_steps = adaptive_doubling_steps(max_lanes);
        Self {
            max_lanes,
            k_steps,
            concurrent_syncs: AtomicUsize::new(0),
            window_peak_syncs: AtomicUsize::new(0),
            clock,
            probe: parking_lot::Mutex::new(ProbeState {
                active_lanes: 1,
                up_rejections: vec![0u32; k_steps],
                prior_epoch_waves: 0,
                total_in_flight: 0,
                transition_gen: 0,
                next_probe_id: 1,
                coin_seed: seed,
                coin_counter: 0,
                phase: Phase::Steady,
                probes_completed: 0,
                probes_aborted: 0,
                promotions: 0,
                collapses: 0,
            }),
            probe_cv: parking_lot::Condvar::new(),
        }
    }

    fn stats(&self, routing_lanes: usize) -> AdaptationStats {
        let state = self.probe.lock();
        let step = usize::try_from(state.active_lanes.trailing_zeros()).unwrap_or(0);
        let up_rejections_at_current_step = state.up_rejections.get(step).copied().unwrap_or(0);
        AdaptationStats {
            enabled: true,
            active_lanes: state.active_lanes,
            routing_lanes,
            prior_epoch_waves: state.prior_epoch_waves,
            probes_completed: state.probes_completed,
            probes_aborted: state.probes_aborted,
            promotions: state.promotions,
            collapses: state.collapses,
            up_rejections_at_current_step,
            in_probe: !matches!(state.phase, Phase::Steady),
        }
    }

    fn active_lanes(&self) -> usize {
        self.probe.lock().active_lanes
    }

    fn notify_poisoned(&self) {
        let mut state = self.probe.lock();
        state.transition_gen = state.transition_gen.wrapping_add(1);
        self.probe_cv.notify_all();
    }

    fn wait_transition(&self, wait_gen: u64, failed: &OnceLock<Failure>) {
        let mut state = self.probe.lock();
        while state.transition_gen == wait_gen && failed.get().is_none() {
            self.probe_cv.wait(&mut state);
        }
    }

    fn try_acquire_ticket<'a>(&'a self, routing_lanes: &'a AtomicUsize) -> TicketAttempt<'a> {
        let mut state = self.probe.lock();
        let cur = self.concurrent_syncs.load(Ordering::Acquire);
        let peak = self.window_peak_syncs.load(Ordering::Acquire).max(cur);
        let coin_seed = state.coin_seed;
        let mut coin_counter = state.coin_counter;
        let result = match &mut state.phase {
            Phase::Steady => {
                state.total_in_flight = state.total_in_flight.saturating_add(1);
                TicketAttempt::Acquired(SyncTicket::new(
                    self,
                    routing_lanes,
                    SyncTicketKind::Steady,
                ))
            }
            Phase::DrainingToProbe { .. } => TicketAttempt::Wait(state.transition_gen),
            Phase::Probing(probe) => {
                if probe.arm.reserved >= probe.spec.w_arm {
                    TicketAttempt::Wait(state.transition_gen)
                } else {
                    probe.arm.reserved = probe.arm.reserved.saturating_add(1);
                    probe.arm.in_flight = probe.arm.in_flight.saturating_add(1);
                    probe.arm.peak_concurrency = probe.arm.peak_concurrency.max(peak);
                    if probe.arm.reserved == 1 {
                        probe.arm.start = Some(self.clock.now());
                    }
                    if probe.arm.reserved == probe.spec.w_arm {
                        let next_width = if probe.first_arm.is_none() {
                            match probe.arm.kind {
                                ArmKind::Control => probe.spec.w_cand,
                                ArmKind::Candidate => probe.spec.w_ctrl,
                            }
                        } else if probe.completed_pairs.saturating_add(1) < probe.spec.horizon {
                            let next_ctrl_first = draw_fair_coin(coin_seed, &mut coin_counter);
                            probe.next_pair_control_first = Some(next_ctrl_first);
                            if next_ctrl_first {
                                probe.spec.w_ctrl
                            } else {
                                probe.spec.w_cand
                            }
                        } else {
                            probe.spec.w_ctrl.min(probe.spec.w_cand)
                        };
                        routing_lanes.store(next_width, Ordering::Release);
                    }
                    let kind = SyncTicketKind::ProbeArm {
                        probe_id: probe.probe_id,
                        arm_seq: probe.arm.arm_seq,
                    };
                    state.total_in_flight = state.total_in_flight.saturating_add(1);
                    TicketAttempt::Acquired(SyncTicket::new(self, routing_lanes, kind))
                }
            }
        };
        state.coin_counter = coin_counter;
        result
    }

    fn finish_drain_if_ready(
        &self,
        state: &mut ProbeState,
        cur: usize,
        routing_lanes: &AtomicUsize,
    ) {
        if state.total_in_flight != 0 {
            return;
        }
        let Phase::DrainingToProbe {
            spec,
            first_control_first,
            last_obs,
        } = state.phase
        else {
            return;
        };
        let demand_now = last_obs.max(cur);
        match spec.direction {
            ProbeDirection::Up if demand_now > spec.w_ctrl => {
                let probe_id = state.next_probe_id;
                state.next_probe_id = state.next_probe_id.wrapping_add(1);
                let arm1_width = if first_control_first {
                    spec.w_ctrl
                } else {
                    spec.w_cand
                };
                routing_lanes.store(arm1_width, Ordering::Release);
                self.window_peak_syncs.store(cur, Ordering::Release);
                state.phase =
                    Phase::Probing(ActiveProbe::start(probe_id, spec, first_control_first, cur));
            }
            ProbeDirection::Down if demand_now <= 1 => {
                state.active_lanes = 1;
                state.prior_epoch_waves = 0;
                state.collapses = state.collapses.saturating_add(1);
                state.phase = Phase::Steady;
                routing_lanes.store(1, Ordering::Release);
            }
            ProbeDirection::Down if demand_now <= spec.w_cand => {
                let probe_id = state.next_probe_id;
                state.next_probe_id = state.next_probe_id.wrapping_add(1);
                let arm1_width = if first_control_first {
                    spec.w_ctrl
                } else {
                    spec.w_cand
                };
                routing_lanes.store(arm1_width, Ordering::Release);
                self.window_peak_syncs.store(cur, Ordering::Release);
                state.phase =
                    Phase::Probing(ActiveProbe::start(probe_id, spec, first_control_first, cur));
            }
            _ => {
                // Demand vanished/returned before pair 1 began: keep `prior_epoch_waves` and
                // `up_rejections` intact (`docs/design/engine.md §16.2`).
                state.phase = Phase::Steady;
                routing_lanes.store(state.active_lanes, Ordering::Release);
            }
        }
        state.transition_gen = state.transition_gen.wrapping_add(1);
        self.probe_cv.notify_all();
    }

    fn begin_probe_or_drain(
        &self,
        state: &mut ProbeState,
        spec: ProbeSpec,
        obs: usize,
        cur: usize,
        routing_lanes: &AtomicUsize,
    ) {
        let first_control_first = draw_fair_coin(state.coin_seed, &mut state.coin_counter);
        let arm1_width = if first_control_first {
            spec.w_ctrl
        } else {
            spec.w_cand
        };
        routing_lanes.store(arm1_width, Ordering::Release);
        if state.total_in_flight == 0 {
            let probe_id = state.next_probe_id;
            state.next_probe_id = state.next_probe_id.wrapping_add(1);
            self.window_peak_syncs.store(cur, Ordering::Release);
            state.phase =
                Phase::Probing(ActiveProbe::start(probe_id, spec, first_control_first, cur));
        } else {
            state.phase = Phase::DrainingToProbe {
                spec,
                first_control_first,
                last_obs: obs,
            };
        }
        state.transition_gen = state.transition_gen.wrapping_add(1);
        self.probe_cv.notify_all();
    }

    fn funded_pairs(prior_epoch_waves: u64, w_arm: u64) -> u64 {
        w_arm
            .checked_mul(2)
            .and_then(|pair_syncs| prior_epoch_waves.checked_div(pair_syncs))
            .unwrap_or(0)
    }

    fn on_ticket_complete(&self, kind: SyncTicketKind, records: u64, routing_lanes: &AtomicUsize) {
        let mut state = self.probe.lock();
        state.total_in_flight = state.total_in_flight.saturating_sub(1);
        let cur = self.concurrent_syncs.load(Ordering::Acquire);

        match kind {
            SyncTicketKind::Steady => {
                let obs = self.window_peak_syncs.swap(cur, Ordering::AcqRel).max(cur);
                match &mut state.phase {
                    Phase::Steady => {
                        if records > 0 {
                            state.prior_epoch_waves = state.prior_epoch_waves.saturating_add(1);
                        }
                        let w_ctrl = state.active_lanes;
                        if w_ctrl > 1 && obs <= 1 {
                            state.active_lanes = 1;
                            state.prior_epoch_waves = 0;
                            state.collapses = state.collapses.saturating_add(1);
                            state.transition_gen = state.transition_gen.wrapping_add(1);
                            routing_lanes.store(1, Ordering::Release);
                            self.probe_cv.notify_all();
                        } else if w_ctrl < self.max_lanes && obs > w_ctrl {
                            let w_cand = adaptive_next_step(w_ctrl, self.max_lanes);
                            let step = usize::try_from(w_ctrl.trailing_zeros()).unwrap_or(0);
                            let retry_index = state.up_rejections.get(step).copied().unwrap_or(0);
                            if let (Ok(w_arm), Some((horizon, required_pairs))) = (
                                u64::try_from(w_ctrl.max(w_cand)),
                                adaptive_up_horizon(self.max_lanes, retry_index),
                            ) {
                                if Self::funded_pairs(state.prior_epoch_waves, w_arm)
                                    >= required_pairs
                                {
                                    let spec = ProbeSpec {
                                        direction: ProbeDirection::Up,
                                        w_ctrl,
                                        w_cand,
                                        w_arm,
                                        horizon,
                                        retry_index,
                                    };
                                    self.begin_probe_or_drain(
                                        &mut state,
                                        spec,
                                        obs,
                                        cur,
                                        routing_lanes,
                                    );
                                }
                            }
                        } else if w_ctrl > 1 {
                            let w_cand = adaptive_prev_step(w_ctrl);
                            let n_min = adaptive_min_horizon(self.max_lanes);
                            if obs <= w_cand && n_min <= MAX_BINOMIAL_N {
                                if let Ok(w_arm) = u64::try_from(w_ctrl.max(w_cand)) {
                                    if Self::funded_pairs(state.prior_epoch_waves, w_arm)
                                        >= u64::from(n_min)
                                    {
                                        let spec = ProbeSpec {
                                            direction: ProbeDirection::Down,
                                            w_ctrl,
                                            w_cand,
                                            w_arm,
                                            horizon: n_min,
                                            retry_index: 0,
                                        };
                                        self.begin_probe_or_drain(
                                            &mut state,
                                            spec,
                                            obs,
                                            cur,
                                            routing_lanes,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    Phase::DrainingToProbe { last_obs, .. } => {
                        *last_obs = obs;
                        self.finish_drain_if_ready(&mut state, cur, routing_lanes);
                    }
                    Phase::Probing(_) => {}
                }
            }
            SyncTicketKind::ProbeArm { probe_id, arm_seq } => {
                let peak = self.window_peak_syncs.load(Ordering::Acquire).max(cur);
                enum ArmCloseAction {
                    None,
                    Abort,
                    ImmediateCollapseToOne,
                    AdvanceArm { next_width: usize },
                    Finish { spec: ProbeSpec, pos: u32, neg: u32 },
                }
                let coin_seed = state.coin_seed;
                let mut coin_counter = state.coin_counter;
                let action = match &mut state.phase {
                    Phase::Probing(probe)
                        if probe.probe_id == probe_id && probe.arm.arm_seq == arm_seq =>
                    {
                        probe.arm.in_flight = probe.arm.in_flight.saturating_sub(1);
                        probe.arm.done = probe.arm.done.saturating_add(1);
                        probe.arm.records = probe.arm.records.saturating_add(records);
                        probe.arm.peak_concurrency = probe.arm.peak_concurrency.max(peak);

                        if probe.arm.done == probe.spec.w_arm && probe.arm.in_flight == 0 {
                            let elapsed_nanos = probe
                                .arm
                                .start
                                .map_or(0, |start| start.elapsed_nanos(&self.clock));
                            let arm_peak = probe.arm.peak_concurrency;
                            match probe.spec.direction {
                                ProbeDirection::Up if arm_peak <= probe.spec.w_ctrl => {
                                    ArmCloseAction::Abort
                                }
                                ProbeDirection::Down if arm_peak <= 1 => {
                                    ArmCloseAction::ImmediateCollapseToOne
                                }
                                ProbeDirection::Down if arm_peak > probe.spec.w_cand => {
                                    ArmCloseAction::Abort
                                }
                                _ => {
                                    let metrics = ArmMetrics {
                                        records: probe.arm.records,
                                        nanos: elapsed_nanos,
                                    };
                                    if probe.first_arm.is_none() {
                                        probe.first_arm = Some((probe.arm.kind, metrics));
                                        let next_kind = match probe.arm.kind {
                                            ArmKind::Control => ArmKind::Candidate,
                                            ArmKind::Candidate => ArmKind::Control,
                                        };
                                        let next_width = match next_kind {
                                            ArmKind::Control => probe.spec.w_ctrl,
                                            ArmKind::Candidate => probe.spec.w_cand,
                                        };
                                        probe.arm = ActiveArm::new(
                                            next_kind,
                                            probe.arm.arm_seq.wrapping_add(1),
                                            cur,
                                        );
                                        ArmCloseAction::AdvanceArm { next_width }
                                    } else {
                                        if let Some((first_kind, first_metrics)) =
                                            probe.first_arm.take()
                                        {
                                            let (ctrl_m, cand_m) = match first_kind {
                                                ArmKind::Control => (first_metrics, metrics),
                                                ArmKind::Candidate => (metrics, first_metrics),
                                            };
                                            match compare_arm_rates(cand_m, ctrl_m) {
                                                std::cmp::Ordering::Greater => {
                                                    probe.pos = probe.pos.saturating_add(1);
                                                }
                                                std::cmp::Ordering::Less => {
                                                    probe.neg = probe.neg.saturating_add(1);
                                                }
                                                std::cmp::Ordering::Equal => {}
                                            }
                                        }
                                        probe.completed_pairs =
                                            probe.completed_pairs.saturating_add(1);
                                        if probe.completed_pairs < probe.spec.horizon {
                                            let ctrl_first = probe
                                                .next_pair_control_first
                                                .take()
                                                .unwrap_or_else(|| {
                                                    draw_fair_coin(coin_seed, &mut coin_counter)
                                                });
                                            let next_kind = if ctrl_first {
                                                ArmKind::Control
                                            } else {
                                                ArmKind::Candidate
                                            };
                                            let next_width = if ctrl_first {
                                                probe.spec.w_ctrl
                                            } else {
                                                probe.spec.w_cand
                                            };
                                            probe.arm = ActiveArm::new(
                                                next_kind,
                                                probe.arm.arm_seq.wrapping_add(1),
                                                cur,
                                            );
                                            ArmCloseAction::AdvanceArm { next_width }
                                        } else {
                                            ArmCloseAction::Finish {
                                                spec: probe.spec,
                                                pos: probe.pos,
                                                neg: probe.neg,
                                            }
                                        }
                                    }
                                }
                            }
                        } else {
                            ArmCloseAction::None
                        }
                    }
                    Phase::DrainingToProbe { .. } => {
                        self.finish_drain_if_ready(&mut state, cur, routing_lanes);
                        ArmCloseAction::None
                    }
                    _ => ArmCloseAction::None,
                };
                state.coin_counter = coin_counter;

                match action {
                    ArmCloseAction::None => {}
                    ArmCloseAction::Abort => {
                        state.probes_aborted = state.probes_aborted.saturating_add(1);
                        state.prior_epoch_waves = 0;
                        state.phase = Phase::Steady;
                        routing_lanes.store(state.active_lanes, Ordering::Release);
                        self.window_peak_syncs.store(cur, Ordering::Release);
                        state.transition_gen = state.transition_gen.wrapping_add(1);
                        self.probe_cv.notify_all();
                    }
                    ArmCloseAction::ImmediateCollapseToOne => {
                        state.probes_aborted = state.probes_aborted.saturating_add(1);
                        state.active_lanes = 1;
                        state.collapses = state.collapses.saturating_add(1);
                        state.prior_epoch_waves = 0;
                        state.phase = Phase::Steady;
                        routing_lanes.store(1, Ordering::Release);
                        self.window_peak_syncs.store(cur, Ordering::Release);
                        state.transition_gen = state.transition_gen.wrapping_add(1);
                        self.probe_cv.notify_all();
                    }
                    ArmCloseAction::AdvanceArm { next_width } => {
                        routing_lanes.store(next_width, Ordering::Release);
                        self.window_peak_syncs.store(cur, Ordering::Release);
                        state.transition_gen = state.transition_gen.wrapping_add(1);
                        self.probe_cv.notify_all();
                    }
                    ArmCloseAction::Finish { spec, pos, neg } => {
                        let n = pos.saturating_add(neg);
                        let mut promoted_up = false;
                        match spec.direction {
                            ProbeDirection::Up => {
                                let retry_shift = spec.retry_index.saturating_add(1);
                                if binomial_tail_le_alpha(n, pos, self.k_steps, retry_shift) {
                                    state.active_lanes = spec.w_cand;
                                    state.promotions = state.promotions.saturating_add(1);
                                    promoted_up = true;
                                } else {
                                    let step =
                                        usize::try_from(spec.w_ctrl.trailing_zeros()).unwrap_or(0);
                                    if let Some(rej) = state.up_rejections.get_mut(step) {
                                        *rej = rej.saturating_add(1);
                                    }
                                }
                            }
                            ProbeDirection::Down => {
                                if !binomial_tail_le_alpha(n, neg, self.k_steps, 0) {
                                    state.active_lanes = spec.w_cand;
                                    state.collapses = state.collapses.saturating_add(1);
                                }
                            }
                        }
                        state.probes_completed = state.probes_completed.saturating_add(1);
                        state.prior_epoch_waves = 0;
                        state.phase = Phase::Steady;
                        routing_lanes.store(state.active_lanes, Ordering::Release);
                        let seed_peak = if promoted_up {
                            cur.max(state.active_lanes)
                        } else {
                            cur
                        };
                        self.window_peak_syncs.store(seed_peak, Ordering::Release);
                        state.transition_gen = state.transition_gen.wrapping_add(1);
                        self.probe_cv.notify_all();
                    }
                }
            }
        }
    }

    fn on_ticket_failed(&self, kind: SyncTicketKind, routing_lanes: &AtomicUsize) {
        let mut state = self.probe.lock();
        state.total_in_flight = state.total_in_flight.saturating_sub(1);
        if let SyncTicketKind::ProbeArm { probe_id, arm_seq } = kind {
            if let Phase::Probing(probe) = &mut state.phase {
                if probe.probe_id == probe_id && probe.arm.arm_seq == arm_seq {
                    probe.arm.in_flight = probe.arm.in_flight.saturating_sub(1);
                }
            }
        }
        state.phase = Phase::Steady;
        routing_lanes.store(state.active_lanes, Ordering::Release);
        state.transition_gen = state.transition_gen.wrapping_add(1);
        self.probe_cv.notify_all();
    }
}

/// The turn a flush through `ceiling` drains next on a lane, `None` when neither holds a record:
/// the switched-from turn while it holds one at or below `ceiling`, else the active turn. A
/// switched-from turn holding only later records (a checkpoint refused after its switch) is
/// passed over, so a seal pass ends on the active turn instead of draining nothing forever.
fn turn_to_flush(lane: &Lane, current_turn: usize, ceiling: u64) -> Option<usize> {
    let stripes = lane.stripes.get()?;
    let other = 1usize.saturating_sub(current_turn);
    let flagged = |b: &ParityBucket, t: usize| {
        b.has_pending
            .get(t)
            .is_some_and(|f| f.load(Ordering::Acquire))
    };
    let buckets = || stripes.iter().flat_map(|s| s.buckets.iter());
    if !buckets().any(|b| flagged(b, other) || flagged(b, current_turn)) {
        return None;
    }
    let other_due = buckets().any(|b| {
        b.dirty_since_ts.load(Ordering::Acquire) <= ceiling
            && flagged(b, other)
            && b.pending.lock().holds_through(other, ceiling)
    });
    Some(if other_due { other } else { current_turn })
}

/// Per-lane on-disk offsets and reusable flush/merge buffers.
struct LaneEnds {
    offsets: [u64; 2],
    scratch: Vec<u8>,
    /// Reusable `(ts, stripe_idx, offset, len)` merge table sorting parallel stripe appends into
    /// strictly ascending `ts` order before one contiguous `pwrite + F_FULLFSYNC`.
    merge_entries: Vec<(u64, u16, u32, u32)>,
    /// Pool of pre-allocated empty [`StripeTurn`] buffers swapped back into stripes on drain so
    /// parallel stripe appends stay zero-reallocation after warmup.
    reusable_stripes: Vec<StripeTurn>,
    /// Highest `Op::EpochSeal` timestamp this lane has written: a seal at or below it is already on
    /// disk, so a second flush carrying the same reservation writes nothing more for it.
    sealed_through: u64,
}

/// A 128-byte-aligned redo lane with lazily initialized cache-line-sharded append stripes
/// (preventing false sharing across both lane atomics and concurrent writers without eager idle
/// memory allocation, `docs/design/engine.md §16.2, §16.4`).
#[repr(align(128))]
struct Lane {
    stripes: OnceLock<Box<[AppendStripe]>>,
    ends: Mutex<LaneEnds>,
    durable: AtomicU64,
    /// Held by [`Redo::cut`] across its truncation of the retired turn's file, taken after
    /// `ends` (lock order `ends` -> `cutting`): the truncation runs with `ends` released, so the
    /// lane's flushes to its active turn never wait on it.
    cutting: Mutex<()>,
    /// `owed_cut[turn]`: a cut has emptied `turn`'s offsets and is still truncating its file; a
    /// flush writes nothing to that turn until `cutting` is free ([`Redo::await_cut`]).
    owed_cut: [AtomicBool; 2],
    /// True while `File::Redo { lane, turn }` may hold non-zero bytes on disk (starts `true` on
    /// open until verified empty or truncated, set before every write, cleared after `truncate(0)`),
    /// eliminating per-checkpoint `disk.len()` `fstat` syscalls on unused lanes.
    disk_nonempty: [AtomicBool; 2],
}

impl Lane {
    #[inline]
    fn stripes(&self) -> &[AppendStripe] {
        self.stripes.get().map_or(&[], Box::as_ref)
    }

    #[inline]
    fn stripes_or_init(&self, stripe_count: usize) -> &[AppendStripe] {
        self.stripes
            .get_or_init(|| (0..stripe_count).map(|_| AppendStripe::new()).collect())
    }
}

/// Verified stack-framed `MAGIC_V2` append capability ([`Redo::ready_framed`],
/// [`Redo::push_framed`]): zero intermediate payload copy.
pub struct ReadyFrame<'a> {
    lane: LaneId,
    ts: u64,
    header: StampedHeader,
    payload: &'a [u8],
    suffix: &'a [u8],
    commit_sec: Option<u64>,
}

/// Sentinel value marking no active redo floor pins (`ts` is strictly `< TX`).
const PIN_EMPTY: u64 = u64::MAX;

/// Maximum representable `commit_sec` value (`u64::MAX` is reserved as the `None` sentinel in
/// [`super::version`] flat-combiner slots).
const COMMIT_SEC_MAX: u64 = u64::MAX - 1;

/// Parallel commit-second stamping state evaluated under `publish_gate.read()` (`no-implicit-states`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParallelCommitSec {
    /// `commit_sec` header stamping is disabled; emit `CommitMeta::default()`.
    Disabled,
    /// Stamp `Some(sec)` (strictly `> 0`) lock-free under `publish_gate.read()`.
    Stamp(u64),
    /// A concurrent clock or enable transition requires exclusive `publish_gate.write()` capture.
    NeedExclusive,
}

/// Wrapper enabling wait-free [`arc_swap::ArcSwapOption`] storage of an optional deterministic
/// standalone `commit_sec` wall clock hook.
struct CommitSecClock(Arc<dyn Fn() -> u64 + Send + Sync>);

/// SI nanoseconds per second (`10^9 ns/s`).
const NS_PER_SEC: u64 = 1_000_000_000;

/// RFC 5905 §7.2 / POSIX `adjtimex` maximum kernel NTP frequency slew (`500 ppm = 1 / 2000`),
/// added to the guardband when projecting a wall-second boundary from a raw unadjusted monotonic
/// clock (`tracks_wall_clock == false`).
const NTP_MAX_SLEW_DENOM: u64 = 2_000;

/// Hot read-mostly parallel `commit_sec` state packed into a single 128-byte cache line
/// (`CachePadded`) so concurrent `publish_gate.read()` committers touch one Shared L1 line
/// with zero false sharing against flusher locks or causal counters.
struct ParallelCommitSecState {
    /// Whether standalone causal `commit_sec` metadata is stamped into redo record headers.
    enabled: AtomicBool,
    /// Fast-path guard avoiding `ArcSwapOption` access when using the system wall clock.
    has_custom_clock: AtomicBool,
    /// Monotonic epoch second stamped by lock-free `publish_gate.read()` parallel commits.
    epoch_sec: AtomicU64,
    /// Guardbanded coarse-clock deadline (`io_ring::coarse_clock::now_ns`) strictly before the
    /// next wall-second boundary (`0` when inside the end-of-second guardband, disarmed, or when
    /// no coarse clock with a verified OS tick resolution is available).
    deadline_approx_ns: AtomicU64,
}

impl ParallelCommitSecState {
    fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            has_custom_clock: AtomicBool::new(false),
            epoch_sec: AtomicU64::new(0),
            deadline_approx_ns: AtomicU64::new(0),
        }
    }
}

#[inline]
fn system_unix_sec_and_subsec_ns() -> (u64, u64) {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or((0, 0), |d| (d.as_secs(), u64::from(d.subsec_nanos())))
}

#[inline]
fn system_unix_sec() -> u64 {
    system_unix_sec_and_subsec_ns().0
}

#[inline]
fn compute_epoch_deadline_ns(
    basis: super::io_ring::coarse_clock::CoarseDeadlineBasis,
    wall_sec: u64,
    subsec_ns: u64,
) -> u64 {
    if basis.coarse_now_ns == 0 || basis.lag_bound_ns == 0 {
        return 0;
    }
    let remaining_ns = NS_PER_SEC.saturating_sub(subsec_ns);
    let guardband_ns = if basis.tracks_wall_clock {
        basis.lag_bound_ns
    } else {
        basis
            .lag_bound_ns
            .saturating_add(remaining_ns.div_ceil(NTP_MAX_SLEW_DENOM))
    };
    if remaining_ns <= guardband_ns {
        return 0;
    }
    if basis.tracks_wall_clock {
        let Some(next_sec_ns) = wall_sec
            .checked_add(1)
            .and_then(|next| next.checked_mul(NS_PER_SEC))
        else {
            return 0;
        };
        let deadline = next_sec_ns.saturating_sub(guardband_ns);
        if basis.coarse_now_ns >= deadline {
            0
        } else {
            deadline
        }
    } else {
        let safe_remaining = remaining_ns.saturating_sub(guardband_ns);
        basis.coarse_now_ns.checked_add(safe_remaining).unwrap_or(0)
    }
}

/// Samples the system wall clock together with a guardbanded coarse-clock deadline strictly
/// before the next wall-second boundary. Reading the coarse clock before `SystemTime::now()`
/// ensures any OS preemption between the two calls can only shrink `remaining_ns` and pull a
/// monotonic deadline earlier, never past the wall-second rollover.
#[inline]
fn sample_wall_sec_and_deadline() -> (u64, u64) {
    let basis = super::io_ring::coarse_clock::sample_deadline_basis();
    let (sec, subsec_ns) = system_unix_sec_and_subsec_ns();
    let deadline = basis.map_or(0, |b| compute_epoch_deadline_ns(b, sec, subsec_ns));
    (sec, deadline)
}

/// Linearizable, zero-idle-RSS RAII handle pinning the minimum redo commit timestamp (and, when
/// acquired via [`super::switch::Storage`], retaining the owning generation directory) needed by
/// an online backup shipper (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
///
/// While held, [`Redo::cut`] never truncates or discards any redo turn that may hold commits with
/// `ts >= floor_ts`, and `Storage::install_snapshot` defers unlinking `gen-<old>/` until every
/// pin on that generation drops. Dropping this handle immediately releases the pin and recomputes
/// the exact cached minimum floor with zero leaks.
pub struct RedoFloorPin {
    redo: Arc<Redo>,
    id: u64,
    floor_ts: u64,
    gen_id: u64,
    _gen_keepalive: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl RedoFloorPin {
    /// Minimum commit timestamp currently pinned by this handle.
    #[inline]
    #[must_use]
    pub const fn floor_ts(&self) -> u64 {
        self.floor_ts
    }

    /// Generation ID owning the pinned redo segments (`0` for direct `VDatabase` pins or initial
    /// pre-swap generation).
    #[inline]
    #[must_use]
    pub const fn gen_id(&self) -> u64 {
        self.gen_id
    }

    pub(crate) fn with_generation(
        mut self,
        gen_id: u64,
        keepalive: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Self {
        self.gen_id = gen_id;
        self._gen_keepalive = Some(keepalive);
        self
    }

    /// Monotonically advances this pin's floor to `new_floor_ts` (no-op if
    /// `new_floor_ts <= self.floor_ts`), updating the wait-free cached minimum floor atomically.
    pub fn advance(&mut self, new_floor_ts: u64) {
        let clamped = new_floor_ts.min(PIN_EMPTY.saturating_sub(1));
        if clamped <= self.floor_ts {
            return;
        }
        self.floor_ts = clamped;
        let mut table = self.redo.pin_table.lock();
        if let Some(entry) = table.iter_mut().find(|(eid, _)| *eid == self.id) {
            entry.1 = clamped;
        }
        let min_floor = table.iter().map(|&(_, f)| f).min().unwrap_or(PIN_EMPTY);
        self.redo
            .cached_min_floor
            .store(min_floor, Ordering::Release);
    }
}

impl Drop for RedoFloorPin {
    fn drop(&mut self) {
        let mut table = self.redo.pin_table.lock();
        if let Some(pos) = table.iter().position(|(eid, _)| *eid == self.id) {
            table.swap_remove(pos);
        }
        if table.is_empty() {
            table.shrink_to_fit();
        }
        let min_floor = table.iter().map(|&(_, f)| f).min().unwrap_or(PIN_EMPTY);
        self.redo
            .cached_min_floor
            .store(min_floor, Ordering::Release);
        self.redo
            .active_floor_pins
            .store(table.len(), Ordering::Release);
    }
}

/// A writer's lane, as [`Redo::lane`] or [`Redo::route_lane`] assigns it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LaneId(usize);

impl LaneId {
    #[inline]
    pub(crate) const fn zero() -> Self {
        Self(0)
    }
}

impl LaneId {
    /// Zero-based lane index.
    pub fn index(self) -> usize {
        self.0
    }

    #[inline]
    pub(crate) const fn from_index(index: usize) -> Self {
        Self(index)
    }
}

struct SyncBatch {
    remaining: AtomicUsize,
    first_err: parking_lot::Mutex<Option<LimboError>>,
    done_lock: parking_lot::Mutex<()>,
    done_cv: parking_lot::Condvar,
}

impl SyncBatch {
    fn new(count: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(count),
            first_err: parking_lot::Mutex::new(None),
            done_lock: parking_lot::Mutex::new(()),
            done_cv: parking_lot::Condvar::new(),
        }
    }

    fn finish_one(&self, res: Result<()>) {
        if let Err(e) = res {
            let mut slot = self.first_err.lock();
            if slot.is_none() {
                *slot = Some(e);
            }
        }
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            let _guard = self.done_lock.lock();
            self.done_cv.notify_all();
        }
    }

    fn wait_and_take_err(&self) -> Option<LimboError> {
        let mut guard = self.done_lock.lock();
        while self.remaining.load(Ordering::Acquire) > 0 {
            self.done_cv.wait(&mut guard);
        }
        drop(guard);
        self.first_err.lock().take()
    }
}

struct InlineFlush {
    lane: usize,
    ts: u64,
    seal: Option<(u64, u64)>,
}

struct SyncTask {
    redo: Weak<Redo>,
    disk: Arc<dyn Disk>,
    lane: usize,
    ts: u64,
    strict_cap: bool,
    batch: Arc<SyncBatch>,
}

struct SyncPoolState {
    queue: VecDeque<SyncTask>,
    closed: bool,
}

struct SyncPoolInner {
    state: parking_lot::Mutex<SyncPoolState>,
    cv: parking_lot::Condvar,
}

/// Lazily-initialized reusable Condvar-driven worker pool for multi-lane parallel redo flushes,
/// eliminating per-flush OS thread creation (`event-driven`). Zero threads are spawned while only
/// one redo lane is active (`routing_lanes == 1`).
struct SyncPool {
    inner: Arc<SyncPoolInner>,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl SyncPool {
    fn start(worker_count: usize) -> Self {
        let inner = Arc::new(SyncPoolInner {
            state: parking_lot::Mutex::new(SyncPoolState {
                queue: VecDeque::new(),
                closed: false,
            }),
            cv: parking_lot::Condvar::new(),
        });
        let mut workers = Vec::with_capacity(worker_count);
        for idx in 0..worker_count {
            let shared = Arc::clone(&inner);
            let spawned = std::thread::Builder::new()
                .name(format!("amphora-redo-{idx}"))
                .spawn(move || {
                    struct TaskPanicGuard {
                        task: Option<SyncTask>,
                    }
                    impl Drop for TaskPanicGuard {
                        fn drop(&mut self) {
                            if let Some(task) = self.task.take() {
                                if let Some(redo) = task.redo.upgrade() {
                                    redo.poison(&failed());
                                }
                                task.batch.finish_one(Err(failed()));
                            }
                        }
                    }

                    loop {
                        let task = {
                            let mut state = shared.state.lock();
                            while state.queue.is_empty() && !state.closed {
                                shared.cv.wait(&mut state);
                            }
                            match state.queue.pop_front() {
                                Some(t) => t,
                                None if state.closed => return,
                                None => continue,
                            }
                        };
                        let mut guard = TaskPanicGuard { task: Some(task) };
                        let res = match guard.task.as_ref().and_then(|t| {
                            t.redo
                                .upgrade()
                                .map(|r| (r, t.disk.clone(), t.lane, t.ts, t.strict_cap))
                        }) {
                            Some((redo, disk, lane, ts, strict_cap)) => {
                                redo.flush_through_with_seal(&*disk, lane, ts, None, strict_cap)
                            }
                            None => Err(failed()),
                        };
                        if let Some(task) = guard.task.take() {
                            task.batch.finish_one(res);
                        }
                    }
                });
            if let Ok(handle) = spawned {
                workers.push(handle);
            }
        }
        Self {
            inner,
            workers: Mutex::new(workers),
        }
    }

    fn worker_count(&self) -> usize {
        self.workers.lock().len()
    }

    fn dispatch(&self, tasks: impl IntoIterator<Item = SyncTask>) {
        let mut state = self.inner.state.lock();
        if state.closed {
            return;
        }
        let mut pushed = 0usize;
        for task in tasks {
            state.queue.push_back(task);
            pushed = pushed.saturating_add(1);
        }
        if pushed == 1 {
            self.inner.cv.notify_one();
        } else if pushed > 1 {
            self.inner.cv.notify_all();
        }
    }
}

impl Drop for SyncPool {
    fn drop(&mut self) {
        {
            let mut state = self.inner.state.lock();
            state.closed = true;
            while let Some(task) = state.queue.pop_front() {
                if let Some(redo) = task.redo.upgrade() {
                    redo.poison(&failed());
                }
                task.batch.finish_one(Err(failed()));
            }
            self.inner.cv.notify_all();
        }
        let handles = std::mem::take(&mut *self.workers.lock());
        for handle in handles {
            if handle.thread().id() != std::thread::current().id() {
                if let Err(payload) = handle.join() {
                    tracing::error!(
                        target: "amphora.versioned",
                        event = "redo_sync_worker_panicked",
                        "redo sync pool worker thread panicked"
                    );
                    let _ = payload;
                }
            }
        }
    }
}

/// The redo log over a disk's lanes (`docs/design/engine.md §16.2`).
pub struct Redo {
    lanes: Vec<Lane>,
    stripe_count: usize,
    /// The turn appends go to; switched by a checkpoint, under the clock's publish lock as appends.
    turn: CachePadded<AtomicUsize>,
    /// Active double-buffer parity (`0` or `1`) flipped exclusively under `publish_gate.write()`
    /// when sealing an epoch for durable flush so new-epoch writers never contend on closing-epoch
    /// stripe buffers (`no-shared-writes`, `T-T1.3.1`).
    epoch_parity: CachePadded<AtomicUsize>,
    /// Per parity: the bounds and `below` half of the [`EpochMembers`] of the seal that closes it.
    halves: [ParityHalves; 2],
    /// Commit timestamp durably covered by `File::Data` checkpoints (`<= redo_durable`).
    checkpoint_durable: AtomicU64,
    /// The newest commit appended to any lane: set after its record is in its lane's pending bytes,
    /// so a flush that takes a lane's bytes takes every record of the lane up to it.
    appended: CachePadded<AtomicU64>,
    /// Active routing width for balanced `ts % routing_lanes` commit assignment (`1..=lanes.len()`).
    routing_lanes: CachePadded<AtomicUsize>,
    /// Optional online demand-driven lane-adaptation controller (`W4-C2b`, zero overhead when unset).
    adaptive: OnceLock<Adaptive>,
    /// Lazily-created reusable thread pool for multi-lane parallel flushes (never initialized while
    /// only one lane is dirty).
    sync_pool: OnceLock<SyncPool>,
    /// Lanes handed to fixed-lane writers so far, round the lanes.
    handed: AtomicUsize,
    flushes: AtomicU64,
    flushed: AtomicU64,
    /// Duration of the most recent completed redo disk sync in nanoseconds (`0` before any sync),
    /// feeding [`super::durable::DurableFlusher`]'s derived cold-start break-even hold.
    last_sync_ns: AtomicU64,
    /// The bytes of the records each turn's files hold, flushed or pending: those appended since
    /// a checkpoint last cut the turn ([`Redo::cut`]), with what they held as the log was
    /// recovered ([`Redo::logged`]).
    logged: [CachePadded<AtomicU64>; 2],
    /// Redo bytes appended since the last settled checkpoint (`checkpoint_as` subtracts what it
    /// settled), preventing checkpoint storms while a [`RedoFloorPin`] holds an older turn above
    /// `checkpoint_threshold`.
    logged_since_settled: CachePadded<AtomicU64>,
    /// Bucket-local logged bytes each stripe parity bucket holds back before folding them into
    /// `logged`: the checkpoint threshold split across every bucket ([`Redo::bound_logged_lag`]), so
    /// [`Redo::logged_fast`] trails the exact count by at most one threshold.
    fold_bytes: CachePadded<AtomicU64>,
    /// Set once, by the first flush to fail, of the log or a checkpoint: what it held may be lost,
    /// so nothing more is logged or made durable (as the store's flusher, store.md decision 9).
    failed: CachePadded<OnceLock<Failure>>,
    /// Per-slot in-flight commit timestamps for parallel off-`Clock::publish` redo appends
    /// (`T-T1.3.1` prefix fence).
    in_flight: Box<[InFlightSlot]>,
    in_flight_overflow: parking_lot::Mutex<SmallVec<[u64; 16]>>,
    in_flight_overflow_count: CachePadded<AtomicUsize>,
    /// Highest commit timestamp currently awaited in [`Redo::wait_in_flight_through`] (`0` when no
    /// flusher is waiting), so concurrent writers with `ts > target` skip `in_flight_wait_lock`.
    in_flight_wait_target: CachePadded<AtomicU64>,
    in_flight_waiters: AtomicUsize,
    in_flight_wait_lock: parking_lot::Mutex<()>,
    in_flight_cv: parking_lot::Condvar,
    /// Causal monotonic second floor (`max(prev_sec, wall_sec, observed_causal_sec)`): no future
    /// commit stamps below this value (`latest_commit_sec()`).
    causal_floor_sec: CachePadded<AtomicU64>,
    /// Maximum `commit_sec` actually written to a committed redo record or durable checkpoint
    /// (never poisoned by an uncommitted `observe_causal_sec`; written into `Journal::list_meta`).
    committed_commit_sec: CachePadded<AtomicU64>,
    /// Hot read-mostly parallel `commit_sec` state (isolated on one 128-byte cache line).
    commit_sec: CachePadded<ParallelCommitSecState>,
    /// Optional deterministic wall clock hook (`Fn() -> u64` Unix seconds) for skew/delayed-flush tests.
    commit_sec_clock: arc_swap::ArcSwapOption<CommitSecClock>,
    /// Linearizable, zero-idle-RSS table of active `(pin_id, floor_ts)` redo floor pins.
    pin_table: parking_lot::Mutex<Vec<(u64, u64)>>,
    next_pin_id: AtomicU64,
    /// Wait-free cached exact minimum pinned floor (`PIN_EMPTY` when no pins are active), updated
    /// strictly under `pin_table.lock()` for 100% linearizability under hand-over-hand pinning.
    cached_min_floor: CachePadded<AtomicU64>,
    /// Active count of held [`RedoFloorPin`] handles (0 fast-path skip in [`Redo::cut`]).
    active_floor_pins: CachePadded<AtomicUsize>,
    /// Frozen maximum commit timestamp held by each retired turn (`0` when empty or active).
    turn_sealed_max_ts: [AtomicU64; 2],
}

/// Why the log stopped ([`Redo::poison`]).
#[derive(Clone, Copy)]
enum Failure {
    /// The disk failed a write, sync or truncate: every later refusal is that I/O error, so a
    /// caller maps it as one (PostgreSQL's `58030`).
    Disk(crate::error::CompletionError),
    Other,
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
    /// to `turn`, `File::Data` checkpoint covering `checkpoint_durable`, and synced redo covering
    /// `redo_durable` (`checkpoint_durable <= redo_durable`, `docs/design/engine.md §16.2`).
    pub fn new(
        ends: Vec<[u64; 2]>,
        turn: usize,
        checkpoint_durable: u64,
        redo_durable: u64,
    ) -> Result<Self> {
        if ends.is_empty() {
            return Err(LimboError::InvalidArgument(
                "versioned storage: a redo log needs a lane".into(),
            ));
        }
        if turn >= 2 {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: invalid redo turn {turn}"
            )));
        }
        if checkpoint_durable > redo_durable {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: checkpoint durable watermark ({checkpoint_durable}) exceeds \
                 redo durable watermark ({redo_durable})"
            )));
        }
        let mut logged = [0u64; 2];
        for lane in &ends {
            for (sum, n) in logged.iter_mut().zip(lane) {
                *sum = sum.checked_add(*n).ok_or(LimboError::IntegerOverflow)?;
            }
        }
        let lane_count = ends.len();
        let stripe_count = contention_shard_count();
        let in_flight: Box<[InFlightSlot]> = (0..IN_FLIGHT_SLOTS)
            .map(|_| InFlightSlot(AtomicU64::new(0)))
            .collect();
        let initial_since_settled = if redo_durable > checkpoint_durable {
            logged
                .first()
                .copied()
                .unwrap_or(0)
                .saturating_add(logged.get(1).copied().unwrap_or(0))
        } else {
            0
        };
        let sealed_0 = if logged.first().copied().unwrap_or(0) > 0 && turn != 0 {
            redo_durable
        } else {
            0
        };
        let sealed_1 = if logged.get(1).copied().unwrap_or(0) > 0 && turn != 1 {
            redo_durable
        } else {
            0
        };
        Ok(Self {
            lanes: ends
                .into_iter()
                .map(|e| Lane {
                    stripes: OnceLock::new(),
                    ends: Mutex::new(LaneEnds {
                        offsets: e,
                        scratch: Vec::new(),
                        merge_entries: Vec::new(),
                        reusable_stripes: Vec::new(),
                        sealed_through: 0,
                    }),
                    durable: AtomicU64::new(redo_durable),
                    cutting: Mutex::new(()),
                    owed_cut: [AtomicBool::new(false), AtomicBool::new(false)],
                    disk_nonempty: [AtomicBool::new(true), AtomicBool::new(true)],
                })
                .collect(),
            stripe_count,
            turn: CachePadded(AtomicUsize::new(turn)),
            epoch_parity: CachePadded(AtomicUsize::new(0)),
            halves: [
                ParityHalves::new(redo_durable),
                ParityHalves::new(redo_durable),
            ],
            checkpoint_durable: AtomicU64::new(checkpoint_durable),
            appended: CachePadded(AtomicU64::new(redo_durable)),
            routing_lanes: CachePadded(AtomicUsize::new(lane_count)),
            adaptive: OnceLock::new(),
            sync_pool: OnceLock::new(),
            handed: AtomicUsize::new(0),
            flushes: AtomicU64::new(0),
            flushed: AtomicU64::new(0),
            last_sync_ns: AtomicU64::new(0),
            logged: logged.map(|v| CachePadded(AtomicU64::new(v))),
            logged_since_settled: CachePadded(AtomicU64::new(initial_since_settled)),
            fold_bytes: CachePadded(AtomicU64::new(1)),
            failed: CachePadded(OnceLock::new()),
            in_flight,
            in_flight_overflow: parking_lot::Mutex::new(SmallVec::new()),
            in_flight_overflow_count: CachePadded(AtomicUsize::new(0)),
            in_flight_wait_target: CachePadded(AtomicU64::new(0)),
            in_flight_waiters: AtomicUsize::new(0),
            in_flight_wait_lock: parking_lot::Mutex::new(()),
            in_flight_cv: parking_lot::Condvar::new(),
            causal_floor_sec: CachePadded(AtomicU64::new(0)),
            committed_commit_sec: CachePadded(AtomicU64::new(0)),
            commit_sec: CachePadded(ParallelCommitSecState::new()),
            commit_sec_clock: arc_swap::ArcSwapOption::empty(),
            pin_table: parking_lot::Mutex::new(Vec::new()),
            next_pin_id: AtomicU64::new(1),
            cached_min_floor: CachePadded(AtomicU64::new(PIN_EMPTY)),
            active_floor_pins: CachePadded(AtomicUsize::new(0)),
            turn_sealed_max_ts: [AtomicU64::new(sealed_0), AtomicU64::new(sealed_1)],
        })
    }

    /// Enables zero-constant online demand-driven lane adaptation starting at `active_lanes = 1`
    /// with zero open-time probes (`docs/design/engine.md §16.2`).
    pub fn enable_adaptive_lanes(&self) {
        self.enable_adaptive_inner(random_coin_seed(), ProbeClock::Real);
    }

    /// Deterministic seeded variant of [`Redo::enable_adaptive_lanes`] for repeatable testing.
    pub fn enable_adaptive_lanes_with_seed(&self, seed: u64) {
        self.enable_adaptive_inner(seed, ProbeClock::Real);
    }

    /// Deterministic seeded + virtual-clock variant of [`Redo::enable_adaptive_lanes`].
    pub fn enable_adaptive_lanes_with_clock(
        &self,
        seed: u64,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) {
        self.enable_adaptive_inner(seed, ProbeClock::Virtual(clock));
    }

    fn enable_adaptive_inner(&self, seed: u64, clock: ProbeClock) {
        self.routing_lanes.store(1, Ordering::Release);
        if self.lanes.len() > 1 {
            let _ = self
                .adaptive
                .set(Adaptive::new(self.lanes.len(), seed, clock));
        }
    }

    /// Current steady-state active lane width (`active_lanes` when adaptation is enabled, else
    /// [`Redo::routing_lanes`]).
    pub fn active_lanes(&self) -> usize {
        match self.adaptive.get() {
            Some(adaptive) => adaptive.active_lanes(),
            None => self.routing_lanes(),
        }
    }

    /// Snapshot of online lane-adaptation state and counters.
    pub fn adaptation_stats(&self) -> AdaptationStats {
        let routing = self.routing_lanes();
        match self.adaptive.get() {
            Some(adaptive) => adaptive.stats(routing),
            None => AdaptationStats {
                enabled: false,
                active_lanes: routing,
                routing_lanes: routing,
                prior_epoch_waves: 0,
                probes_completed: 0,
                probes_aborted: 0,
                promotions: 0,
                collapses: 0,
                up_rejections_at_current_step: 0,
                in_probe: false,
            },
        }
    }

    /// Total lane slot capacity allocated for this redo log.
    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    /// Number of lanes whose append-stripe arrays have been initialized by at least one write.
    #[cfg(test)]
    fn allocated_stripe_lanes(&self) -> usize {
        self.lanes
            .iter()
            .filter(|lane| lane.stripes.get().is_some())
            .count()
    }

    /// Current active routing width for commit-timestamp lane routing (`1..=lane_count()`).
    pub fn routing_lanes(&self) -> usize {
        self.routing_lanes.load(Ordering::Acquire)
    }

    /// Sets the active routing width for balanced `ts % routing_lanes` commit routing
    /// (`1..=lane_count()`).
    pub fn set_routing_lanes(&self, width: usize) -> Result<()> {
        if width == 0 || width > self.lanes.len() {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: routing_lanes ({width}) must be in 1..={}",
                self.lanes.len()
            )));
        }
        self.routing_lanes.store(width, Ordering::Release);
        Ok(())
    }

    /// Lock-free balanced lane assignment from commit timestamp (`ts % routing_lanes`,
    /// `docs/design/engine.md §16.2`).
    pub fn route_lane(&self, ts: u64) -> LaneId {
        let width = self
            .routing_lanes
            .load(Ordering::Acquire)
            .clamp(1, self.lanes.len());
        if width == 1 {
            return LaneId(0);
        }
        let width_u64 = u64::try_from(width).unwrap_or(1);
        let idx = ts
            .checked_rem(width_u64)
            .and_then(|r| usize::try_from(r).ok())
            .unwrap_or(0);
        LaneId(idx)
    }

    /// A lane for a fixed-lane writer: each in turn, round the lanes (one each while there are as
    /// many lanes as writers).
    pub fn lane(&self) -> LaneId {
        let n = self.handed.fetch_add(1, Ordering::Relaxed);
        LaneId(n.checked_rem(self.lanes.len()).unwrap_or(0))
    }

    fn get(&self, lane: usize) -> Result<&Lane> {
        self.lanes.get(lane).ok_or_else(missing)
    }

    /// Appends the record of commit `ts` to `lane` (test helper; production commits use
    /// [`Redo::ready_framed`] + [`Redo::push_framed`]).
    #[cfg(test)]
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

    /// Enables causal `commit_sec` stamping in redo record headers under caller-held
    /// `publish_gate.write()` (or private pre-publication init) (`S1c`).
    pub(crate) fn enable_commit_sec_clock_exclusive(&self) {
        self.commit_sec.enabled.store(true, Ordering::Release);
    }

    /// Installs a deterministic wall clock (`Fn() -> u64`, Unix seconds) and enables causal
    /// `commit_sec` stamping under caller-held `publish_gate.write()` (or private pre-publication
    /// init) (`S1c`).
    pub(crate) fn set_commit_sec_clock_exclusive(&self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) {
        self.commit_sec_clock
            .store(Some(Arc::new(CommitSecClock(clock))));
        self.commit_sec
            .deadline_approx_ns
            .store(0, Ordering::Release);
        self.commit_sec
            .has_custom_clock
            .store(true, Ordering::Release);
        self.commit_sec.enabled.store(true, Ordering::Release);
    }

    #[inline]
    pub(crate) fn has_custom_clock(&self) -> bool {
        self.commit_sec.has_custom_clock.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn commit_sec_enabled(&self) -> bool {
        self.commit_sec.enabled.load(Ordering::Acquire)
    }

    /// Seeds the committed `commit_sec` high-water mark during recovery or snapshot install without
    /// altering `causal_floor_sec` or forcing `commit_sec` header stamping on databases that did
    /// not enable it.
    pub(crate) fn seed_committed_commit_sec(&self, sec: u64) {
        let clamped = sec.min(COMMIT_SEC_MAX);
        if clamped == 0 {
            return;
        }
        if clamped > self.committed_commit_sec.load(Ordering::Acquire) {
            self.committed_commit_sec
                .fetch_max(clamped, Ordering::AcqRel);
        }
        if clamped > self.commit_sec.epoch_sec.load(Ordering::Acquire) {
            self.commit_sec
                .epoch_sec
                .fetch_max(clamped, Ordering::AcqRel);
            self.commit_sec
                .deadline_approx_ns
                .store(0, Ordering::Release);
        }
    }

    /// Seeds the uncommitted causal floor (`observe_causal_sec`) during recovery or private
    /// pre-swap generation initialization without poisoning `committed_commit_sec` or forcing
    /// `commit_sec` header stamping.
    pub(crate) fn seed_causal_floor_sec(&self, sec: u64) {
        let clamped = sec.min(COMMIT_SEC_MAX);
        if clamped == 0 {
            return;
        }
        if clamped > self.causal_floor_sec.load(Ordering::Acquire) {
            self.causal_floor_sec.fetch_max(clamped, Ordering::AcqRel);
        }
        if clamped > self.commit_sec.epoch_sec.load(Ordering::Acquire) {
            self.commit_sec
                .epoch_sec
                .fetch_max(clamped, Ordering::AcqRel);
            self.commit_sec
                .deadline_approx_ns
                .store(0, Ordering::Release);
        }
    }

    /// Raises `causal_floor_sec` and `parallel_epoch_sec` monotonically to at least `sec` and
    /// enables `commit_sec` stamping atomically under caller-held `publish_gate.write()`
    /// (without poisoning `committed_commit_sec`).
    pub(crate) fn observe_causal_sec_exclusive(&self, sec: u64) -> u64 {
        let clamped = sec.min(COMMIT_SEC_MAX);
        let prev_causal = self.causal_floor_sec.load(Ordering::Acquire);
        let next_causal = if clamped > prev_causal {
            self.causal_floor_sec
                .fetch_max(clamped, Ordering::AcqRel)
                .max(clamped)
        } else {
            prev_causal
        };
        let floor = next_causal.max(self.committed_commit_sec.load(Ordering::Acquire));
        let prev_epoch = self.commit_sec.epoch_sec.load(Ordering::Acquire);
        let effective_epoch = if floor > prev_epoch {
            self.commit_sec
                .epoch_sec
                .fetch_max(floor, Ordering::AcqRel)
                .max(floor)
        } else {
            prev_epoch
        };
        let next_deadline =
            if effective_epoch == 0 || self.commit_sec.has_custom_clock.load(Ordering::Acquire) {
                0
            } else {
                let (wall_sec, deadline) = sample_wall_sec_and_deadline();
                if effective_epoch >= wall_sec {
                    deadline
                } else {
                    0
                }
            };
        self.commit_sec
            .deadline_approx_ns
            .store(next_deadline, Ordering::Release);
        self.commit_sec.enabled.store(true, Ordering::Release);
        floor
    }

    /// Current uncommitted causal floor raised via `observe_causal_sec` (`0` if none).
    #[inline]
    pub(crate) fn causal_floor_sec(&self) -> u64 {
        self.causal_floor_sec.load(Ordering::Acquire)
    }

    /// Current parallel epoch `commit_sec` stamped by lock-free `publish_gate.read()` commits.
    #[inline]
    pub(crate) fn parallel_epoch_sec(&self) -> u64 {
        self.commit_sec.epoch_sec.load(Ordering::Acquire)
    }

    /// Evaluates the exact parallel `commit_sec` action under caller-held `publish_gate.read()`,
    /// guaranteeing `FusedParallelCommit` never stamps `Some(0)` or a stale `epoch_sec` across a
    /// wall-clock second boundary without invoking `SystemTime::now()` / `mach_absolute_time` on
    /// the steady-state parallel hot path. Inside the end-of-second guardband (or when disarmed),
    /// falls back to exact `system_unix_sec()` under `publish_gate.read()` so parallel throughput
    /// continues without premature exclusive contention until the exact rollover instant.
    #[inline]
    pub(crate) fn parallel_commit_sec_locked(&self) -> ParallelCommitSec {
        if !self.commit_sec.enabled.load(Ordering::Acquire) {
            return ParallelCommitSec::Disabled;
        }
        if self.commit_sec.has_custom_clock.load(Ordering::Acquire) {
            return ParallelCommitSec::NeedExclusive;
        }
        let epoch_sec = self.commit_sec.epoch_sec.load(Ordering::Acquire);
        if epoch_sec == 0 {
            return ParallelCommitSec::NeedExclusive;
        }
        let deadline = self.commit_sec.deadline_approx_ns.load(Ordering::Acquire);
        if deadline != 0 {
            let now = super::io_ring::coarse_clock::now_ns();
            if now != 0 && now < deadline {
                return ParallelCommitSec::Stamp(epoch_sec);
            }
        }
        if system_unix_sec() > epoch_sec {
            ParallelCommitSec::NeedExclusive
        } else {
            ParallelCommitSec::Stamp(epoch_sec)
        }
    }

    /// Current causal `commit_sec` high-water mark `max(committed_commit_sec, causal_floor_sec)`
    /// (`0` if none recorded yet).
    #[inline]
    #[must_use]
    pub fn latest_commit_sec(&self) -> u64 {
        self.causal_floor_sec
            .load(Ordering::Acquire)
            .max(self.committed_commit_sec.load(Ordering::Acquire))
    }

    /// Maximum `commit_sec` actually committed to a redo record or durable checkpoint (`0` if
    /// none), excluding uncommitted `observe_causal_sec` raises.
    #[inline]
    #[must_use]
    pub fn committed_commit_sec(&self) -> u64 {
        self.committed_commit_sec.load(Ordering::Acquire)
    }

    /// Exclusive causal `commit_sec = max(prev_committed, wall_sec, causal_floor_sec)` capture
    /// under caller-held `publish_gate.write()`, updating `parallel_epoch_sec` monotonically
    /// alongside `ts` assignment so `ts_a < ts_b => commit_sec(ts_a) <= commit_sec(ts_b)` holds by
    /// construction without polluting `causal_floor_sec`.
    #[inline]
    pub(crate) fn capture_commit_sec_exclusive(&self) -> Option<u64> {
        if !self.commit_sec.enabled.load(Ordering::Acquire) {
            return None;
        }
        let custom = self.commit_sec.has_custom_clock.load(Ordering::Acquire);
        let (wall_sec, next_deadline) = if custom {
            let guard = self.commit_sec_clock.load();
            (guard.as_ref().map_or_else(system_unix_sec, |c| (c.0)()), 0)
        } else {
            sample_wall_sec_and_deadline()
        };
        let prev_causal = self.causal_floor_sec.load(Ordering::Acquire);
        let prev_committed = self.committed_commit_sec.load(Ordering::Acquire);
        let prev_epoch = self.commit_sec.epoch_sec.load(Ordering::Acquire);
        let sec = wall_sec
            .max(prev_causal)
            .max(prev_committed)
            .max(prev_epoch)
            .min(COMMIT_SEC_MAX);
        if sec > prev_epoch {
            self.commit_sec.epoch_sec.fetch_max(sec, Ordering::AcqRel);
        }
        if !custom {
            let deadline = if sec > 0 { next_deadline } else { 0 };
            self.commit_sec
                .deadline_approx_ns
                .store(deadline, Ordering::Release);
        }
        Some(sec)
    }

    /// Refreshes `parallel_epoch_sec` from the system wall clock under caller-held
    /// `publish_gate.write()` (called once per `EpochSeal` flush, never per commit; skips custom
    /// test clock hooks and leaves `causal_floor_sec` / `committed_commit_sec` untouched).
    /// Always samples exact wall time so NTP forward steps and suspend/resume are observed
    /// immediately on flush.
    pub(crate) fn refresh_parallel_epoch_sec_wall_exclusive(&self) {
        if !self.commit_sec.enabled.load(Ordering::Acquire)
            || self.commit_sec.has_custom_clock.load(Ordering::Acquire)
        {
            return;
        }
        let (wall_sec, next_deadline) = sample_wall_sec_and_deadline();
        let prev_causal = self.causal_floor_sec.load(Ordering::Acquire);
        let prev_committed = self.committed_commit_sec.load(Ordering::Acquire);
        let prev_epoch = self.commit_sec.epoch_sec.load(Ordering::Acquire);
        let sec = wall_sec
            .max(prev_causal)
            .max(prev_committed)
            .max(prev_epoch)
            .min(COMMIT_SEC_MAX);
        if sec > prev_epoch {
            self.commit_sec.epoch_sec.fetch_max(sec, Ordering::AcqRel);
        }
        let deadline = if sec > 0 { next_deadline } else { 0 };
        if self.commit_sec.deadline_approx_ns.load(Ordering::Acquire) != deadline {
            self.commit_sec
                .deadline_approx_ns
                .store(deadline, Ordering::Release);
        }
    }

    /// Pins the redo log floor at `floor_ts` so [`Redo::cut`] never truncates or deletes any redo
    /// turn that may contain commits with `ts >= floor_ts` until the returned [`RedoFloorPin`]
    /// drops or advances past that turn (`S1c`).
    ///
    /// Strictly linearizable under arbitrary concurrent hand-over-hand pinning with zero idle heap
    /// allocation when unused and wait-free O(1) reads via [`Redo::min_pinned_redo_floor`].
    pub fn pin_redo_floor(self: &Arc<Self>, floor_ts: u64) -> RedoFloorPin {
        let clamped = floor_ts.min(PIN_EMPTY.saturating_sub(1));
        let id = self.next_pin_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut table = self.pin_table.lock();
            table.push((id, clamped));
            let min_floor = table.iter().map(|&(_, f)| f).min().unwrap_or(PIN_EMPTY);
            self.cached_min_floor.store(min_floor, Ordering::Release);
            self.active_floor_pins.store(table.len(), Ordering::Release);
        }
        RedoFloorPin {
            redo: Arc::clone(self),
            id,
            floor_ts: clamped,
            gen_id: 0,
            _gen_keepalive: None,
        }
    }

    /// Number of currently held [`RedoFloorPin`] handles.
    #[inline]
    #[must_use]
    pub fn active_redo_pins(&self) -> usize {
        self.active_floor_pins.load(Ordering::Acquire)
    }

    /// Minimum commit timestamp currently pinned across all held [`RedoFloorPin`] handles, or
    /// `None` if no pin is active (wait-free single `Acquire` load; strictly linearizable).
    #[inline]
    #[must_use]
    pub fn min_pinned_redo_floor(&self) -> Option<u64> {
        let min_floor = self.cached_min_floor.load(Ordering::Acquire);
        if min_floor == PIN_EMPTY {
            None
        } else {
            Some(min_floor)
        }
    }

    #[inline]
    fn is_turn_pinned(&self, frozen_max_ts: u64) -> bool {
        self.min_pinned_redo_floor()
            .is_some_and(|floor| floor <= frozen_max_ts)
    }

    /// Validates `lane` and log health, stamps `ts` (and standalone causal `commit_sec` when
    /// enabled) into a stack header, and computes the O(1) `header_hash` under `Clock::publish`
    /// without copying `payload`. Everything that can refuse an append fails here BEFORE pager
    /// header commit (`with()?`).
    pub fn ready_framed<'a>(
        &self,
        lane: LaneId,
        ts: u64,
        frame: &PreparedFrame,
        payload: &'a [u8],
    ) -> Result<ReadyFrame<'a>> {
        self.ready_framed_with_suffix_and_meta(lane, ts, frame, payload, &[], None)
    }

    /// [`Redo::ready_framed`] appending a second stack-backed slice (`suffix`, e.g. a synthesized
    /// `Op::Header`) directly after `payload` in the same `MAGIC_V2` record without heap copies.
    pub fn ready_framed_with_suffix<'a>(
        &self,
        lane: LaneId,
        ts: u64,
        frame: &PreparedFrame,
        payload: &'a [u8],
        suffix: &'a [u8],
    ) -> Result<ReadyFrame<'a>> {
        self.ready_framed_with_suffix_and_meta(lane, ts, frame, payload, suffix, None)
    }

    /// [`Redo::ready_framed`] with explicit [`CommitMeta`] (used by replicated `apply_resolved`,
    /// flat-combiner pre-captured `commit_sec`, and parallel epoch commits).
    pub(crate) fn ready_framed_with_meta<'a>(
        &self,
        lane: LaneId,
        ts: u64,
        frame: &PreparedFrame,
        payload: &'a [u8],
        explicit_meta: Option<CommitMeta>,
    ) -> Result<ReadyFrame<'a>> {
        self.ready_framed_with_suffix_and_meta(lane, ts, frame, payload, &[], explicit_meta)
    }

    /// [`Redo::ready_framed_with_suffix`] with explicit [`CommitMeta`].
    pub(crate) fn ready_framed_with_suffix_and_meta<'a>(
        &self,
        lane: LaneId,
        ts: u64,
        frame: &PreparedFrame,
        payload: &'a [u8],
        suffix: &'a [u8],
        explicit_meta: Option<CommitMeta>,
    ) -> Result<ReadyFrame<'a>> {
        self.usable()?;
        self.get(lane.0)?;
        let expected_body =
            usize::try_from(frame.body_len).map_err(|_| LimboError::IntegerOverflow)?;
        let actual_body = payload
            .len()
            .checked_add(suffix.len())
            .ok_or(LimboError::TooBig)?;
        if actual_body != expected_body {
            return Err(LimboError::InternalError(
                "versioned storage: redo payload length mismatch".into(),
            ));
        }
        let meta = match explicit_meta {
            Some(m) => m,
            None => CommitMeta {
                commit_sec: self.capture_commit_sec_exclusive(),
                raft_index: None,
            },
        };
        let header = frame.stamp_with_meta(ts, meta);
        let total = header
            .len()
            .checked_add(actual_body)
            .ok_or(LimboError::TooBig)?;
        let _ = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let turn = self.turn.load(Ordering::Acquire);
        let _ = self.logged.get(turn).ok_or_else(missing)?;
        Ok(ReadyFrame {
            lane,
            ts,
            header,
            payload,
            suffix,
            commit_sec: meta.commit_sec,
        })
    }

    /// Active redo turn index (`0` or `1`).
    #[inline]
    pub(crate) fn current_turn(&self) -> usize {
        self.turn.load(Ordering::Acquire)
    }

    /// Records the highest published commit timestamp once per combiner batch.
    #[inline]
    pub(crate) fn note_published(&self, ts: u64) {
        self.appended.fetch_max(ts, Ordering::Release);
    }

    /// Stamps `ts` as in-flight before releasing `Clock::publish`, preventing any concurrent
    /// `sync` from advancing durability past `ts - 1` until `end_in_flight` runs (`T-T1.3.1`).
    #[inline]
    pub(crate) fn begin_in_flight(&self, slot_idx: Option<usize>, ts: u64) -> Option<usize> {
        if let Some(idx) = slot_idx {
            if let Some(slot) = self.in_flight.get(idx) {
                slot.0.store(ts, Ordering::Release);
                return Some(idx);
            }
        }
        let mut ov = self.in_flight_overflow.lock();
        ov.push(ts);
        self.in_flight_overflow_count
            .fetch_add(1, Ordering::Release);
        None
    }

    /// Clears the in-flight fence for `ts` once its bytes are appended (or the log is poisoned),
    /// waking any flusher waiting on `wait_in_flight_through`.
    #[inline]
    pub(crate) fn end_in_flight(&self, slot_idx: Option<usize>, ts: u64) {
        if let Some(idx) = slot_idx {
            if let Some(slot) = self.in_flight.get(idx) {
                slot.0.store(0, Ordering::Release);
            }
        } else {
            let mut ov = self.in_flight_overflow.lock();
            if let Some(pos) = ov.iter().position(|&v| v == ts) {
                ov.swap_remove(pos);
            }
            let _ = self.in_flight_overflow_count.try_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |n| Some(n.saturating_sub(1)),
            );
        }
        atomic::fence(Ordering::SeqCst);
        let wait_target = self.in_flight_wait_target.load(Ordering::Relaxed);
        if wait_target != 0 && ts <= wait_target {
            let _g = self.in_flight_wait_lock.lock();
            self.in_flight_cv.notify_all();
        }
    }

    fn min_in_flight(&self) -> u64 {
        let mut min_ts = u64::MAX;
        for slot in &self.in_flight {
            let v = slot.0.load(Ordering::Acquire);
            if v != 0 && v < min_ts {
                min_ts = v;
            }
        }
        if self.in_flight_overflow_count.load(Ordering::Acquire) > 0 {
            let ov = self.in_flight_overflow.lock();
            for &v in ov.iter() {
                if v != 0 && v < min_ts {
                    min_ts = v;
                }
            }
        }
        min_ts
    }

    /// Event-driven prefix fence: ensures every parallel off-lock commit with `commit_ts <= ts`
    /// has finished appending into its stripe before any lane is checked or flushed (`T-T1.3.1`).
    fn wait_in_flight_through(&self, ts: u64) -> Result<()> {
        for _ in 0..u32::BITS {
            self.usable()?;
            if self.min_in_flight() > ts {
                return Ok(());
            }
            std::hint::spin_loop();
        }
        struct InFlightWaitGuard<'a> {
            redo: &'a Redo,
        }
        impl Drop for InFlightWaitGuard<'_> {
            fn drop(&mut self) {
                let _lock = self.redo.in_flight_wait_lock.lock();
                let prev = self.redo.in_flight_waiters.fetch_sub(1, Ordering::AcqRel);
                if prev <= 1 {
                    self.redo.in_flight_wait_target.store(0, Ordering::Release);
                }
            }
        }
        {
            let _lock = self.in_flight_wait_lock.lock();
            self.in_flight_waiters.fetch_add(1, Ordering::AcqRel);
            self.in_flight_wait_target.fetch_max(ts, Ordering::SeqCst);
        }
        let _guard = InFlightWaitGuard { redo: self };
        let mut lock = self.in_flight_wait_lock.lock();
        loop {
            self.usable()?;
            if self.min_in_flight() > ts {
                return Ok(());
            }
            self.in_flight_cv.wait(&mut lock);
        }
    }

    /// Active double-buffer epoch parity (`0` or `1`) for stripe appends.
    #[inline]
    pub(crate) fn current_parity(&self) -> usize {
        self.epoch_parity.load(Ordering::Acquire) & 1
    }

    /// Flips the active double-buffer epoch parity (`0 <-> 1`) and returns the newly closed parity.
    /// Must be invoked exclusively under `Clock::publish_gate.write()` inside
    /// `seal_for_durable_flush` so all closing-epoch writers have exited before the flip and all
    /// subsequent writers target the opposite parity (`T-T1.3.1`, `no-shared-writes`).
    ///
    /// The parity it opens holds the records stamped past `opened_at`, the seal timestamp just
    /// reserved, and starts an empty [`EpochMembers`] tally: the seal that closed it last is
    /// durable, as no seal is reserved while an earlier one is unsettled.
    pub(crate) fn flip_epoch_parity(&self, opened_at: u64) -> usize {
        let opened = self.current_parity() ^ 1;
        self.parity_buckets(opened).for_each(|b| {
            b.take_members();
        });
        if let Some(halves) = self.halves.get(opened) {
            halves.open_at(opened_at);
        }
        self.epoch_parity.fetch_xor(1, Ordering::AcqRel) & 1
    }

    /// The parity holding commit `ts`, stamped while no flip ran: the open one, unless a flip
    /// since opened it past `ts`. At most one flip runs while a commit's append is in flight, as
    /// the seal it reserves is written only once no append at or below it is.
    fn parity_of(&self, ts: u64) -> usize {
        let open = self.current_parity();
        let opened_at = self
            .halves
            .get(open)
            .map_or(0, |h| h.opened_at.load(Ordering::Acquire));
        if ts > opened_at {
            open
        } else {
            open ^ 1
        }
    }

    fn parity_buckets(&self, parity: usize) -> impl Iterator<Item = &ParityBucket> {
        self.lanes
            .iter()
            .flat_map(|lane| lane.stripes().iter())
            .filter_map(move |stripe| stripe.buckets.get(parity & 1))
    }

    /// The [`EpochMembers`] of the closed parity, which the reserved seal in flight seals.
    fn sealed_members(&self) -> Result<EpochMembers> {
        let closed = self.current_parity() ^ 1;
        let halves = self.halves.get(closed).ok_or_else(missing)?;
        let mut above = Tally::default();
        for bucket in self.parity_buckets(closed) {
            above = above
                .join(Tally {
                    count: bucket.member_count.load(Ordering::Acquire),
                    digest: bucket.member_digest.load(Ordering::Acquire),
                })
                .ok_or(LimboError::IntegerOverflow)?;
        }
        Ok(EpochMembers {
            floor: halves.floor.load(Ordering::Acquire),
            split_ts: halves.split_ts.load(Ordering::Acquire),
            below: halves.below(),
            above,
        })
    }

    /// Advances the active parity's empty-epoch floor and split watermark past `ts` while the
    /// caller holds `Clock::publish_gate.write()` and `!Clock::has_pending_seal()`.
    #[inline]
    pub(crate) fn advance_serial_floor_locked(&self, ts: u64) {
        if let Some(halves) = self.halves.get(self.current_parity()) {
            halves.advance_serial_floor(ts);
        }
    }

    /// Appends a framed `MAGIC_V2` record into the caller's thread-local stripe on `lane`
    /// (called under `Clock::publish` for custom/DDL commits).
    pub fn push_framed(&self, ready: ReadyFrame<'_>) -> Result<()> {
        let turn = self.turn.load(Ordering::Acquire);
        let parity = self.current_parity();
        self.push_framed_inner(ready, turn, parity, true, EpochTally::Member)
    }

    /// Appends a commit under `Clock::publish_gate.write()`.
    /// When `in_open_epoch` is `false` (no parallel epoch currently unsealed on `current_parity()`),
    /// advances the open parity's floor past `ready.ts` without tallying it into the next
    /// `Op::EpochSeal`'s [`EpochMembers`]; callers must leave `FLAG_EPOCH_MEMBER` clear so the
    /// commit survives crash recovery standalone. When `in_open_epoch` is `true`, tallies the
    /// record into the open epoch's [`EpochMembers`].
    pub(crate) fn push_framed_serial(
        &self,
        ready: ReadyFrame<'_>,
        in_open_epoch: bool,
    ) -> Result<()> {
        let turn = self.turn.load(Ordering::Acquire);
        let parity = self.current_parity();
        let tally = if in_open_epoch {
            EpochTally::Member
        } else {
            EpochTally::SerialAdvanceFloor
        };
        self.push_framed_inner(ready, turn, parity, true, tally)
    }

    /// Parallel off-`Clock::publish` append for commits whose `ts` and `turn` were stamped under
    /// `Clock::publish` + `begin_in_flight` (`T-T1.3.1`).
    /// When `in_open_epoch` is `false` (flat-combiner serial commit outside any open parallel
    /// epoch), the caller already advanced the parity floor under `Clock::publish_gate.write()`
    /// via [`Redo::advance_serial_floor_locked`], so the append skips tallying into
    /// [`EpochMembers`].
    pub(crate) fn push_framed_parallel(
        &self,
        ready: ReadyFrame<'_>,
        turn: usize,
        in_open_epoch: bool,
    ) -> Result<()> {
        let parity = self.parity_of(ready.ts);
        let tally = if in_open_epoch {
            EpochTally::Member
        } else {
            EpochTally::SerialPreAdvanced
        };
        self.push_framed_inner(ready, turn, parity, false, tally)
    }

    /// Parallel append targeting an explicit double-buffer `parity` (`0` or `1`) captured under
    /// `Clock::publish_gate` (`no-shared-writes`, `T-T1.3.1`).
    pub(crate) fn push_framed_parallel_parity(
        &self,
        ready: ReadyFrame<'_>,
        turn: usize,
        parity: usize,
    ) -> Result<()> {
        self.push_framed_inner(ready, turn, parity, false, EpochTally::Member)
    }

    fn push_framed_inner(
        &self,
        ready: ReadyFrame<'_>,
        turn: usize,
        parity: usize,
        update_appended: bool,
        tally: EpochTally,
    ) -> Result<()> {
        let ReadyFrame {
            lane,
            ts,
            header,
            payload,
            suffix,
            commit_sec,
        } = ready;
        let total = header
            .len()
            .checked_add(payload.len())
            .and_then(|n| n.checked_add(suffix.len()))
            .ok_or(LimboError::IntegerOverflow)?;
        let total_u32 = u32::try_from(total).map_err(|_| LimboError::TooBig)?;
        let n = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        let logged = self.logged.get(turn).ok_or_else(missing)?;
        let target = self.get(lane.0)?;
        let stripes = target.stripes_or_init(self.stripe_count);
        let stripe_idx = {
            static NEXT_REDO_STRIPE: AtomicUsize = AtomicUsize::new(0);
            std::thread_local! {
                static LOCAL_REDO_STRIPE: std::cell::Cell<Option<usize>> =
                    const { std::cell::Cell::new(None) };
            }
            let dense = LOCAL_REDO_STRIPE.with(|cell| {
                if let Some(id) = cell.get() {
                    id
                } else {
                    let id = NEXT_REDO_STRIPE.fetch_add(1, Ordering::Relaxed);
                    cell.set(Some(id));
                    id
                }
            });
            let stripe_len = stripes.len();
            if stripe_len.is_power_of_two() {
                dense & stripe_len.saturating_sub(1)
            } else {
                dense.checked_rem(stripe_len).unwrap_or(0)
            }
        };
        let stripe = stripes.get(stripe_idx).ok_or_else(missing)?;
        let bucket = stripe.buckets.get(parity & 1).ok_or_else(missing)?;
        let fold_delta = {
            let mut p = bucket.pending.lock();
            let turn_buf = p.turns.get_mut(turn).ok_or_else(missing)?;
            let off_u32 = u32::try_from(turn_buf.bytes.len()).map_err(|_| LimboError::TooBig)?;
            turn_buf
                .bytes
                .try_reserve(total)
                .map_err(|_| LimboError::OutOfMemory)?;
            turn_buf
                .index
                .try_reserve(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            turn_buf.bytes.extend_from_slice(header.as_slice());
            turn_buf.bytes.extend_from_slice(payload);
            if !suffix.is_empty() {
                turn_buf.bytes.extend_from_slice(suffix);
            }
            let rec_epoch_member = (header.flags() & FLAG_EPOCH_MEMBER) != 0;
            if turn_buf.index.is_empty() {
                turn_buf.first_ts = ts;
                turn_buf.last_ts = ts;
                turn_buf.sorted = true;
                turn_buf.all_epoch_member = rec_epoch_member;
            } else {
                if !rec_epoch_member {
                    turn_buf.all_epoch_member = false;
                }
                if ts <= turn_buf.last_ts {
                    turn_buf.sorted = false;
                }
                if ts < turn_buf.first_ts {
                    turn_buf.first_ts = ts;
                }
                if ts > turn_buf.last_ts {
                    turn_buf.last_ts = ts;
                }
            }
            turn_buf.index.push((ts, off_u32, total_u32));
            match tally {
                EpochTally::Member => {
                    bucket.member_count.fetch_add(1, Ordering::Relaxed);
                    bucket
                        .member_digest
                        .fetch_xor(record_digest_bytes(header.as_slice()), Ordering::Relaxed);
                }
                EpochTally::SerialAdvanceFloor => {
                    if let Some(halves) = self.halves.get(parity & 1) {
                        halves.advance_serial_floor(ts);
                    }
                }
                EpochTally::SerialPreAdvanced => {}
            }
            if let Some(flag) = bucket.has_pending.get(turn) {
                if !flag.load(Ordering::Relaxed) {
                    flag.store(true, Ordering::Release);
                }
            }
            if ts < bucket.dirty_since_ts.load(Ordering::Relaxed) {
                bucket.dirty_since_ts.store(ts, Ordering::Release);
            }
            if let Some(unrep) = bucket.unreported_logged.get(turn) {
                let next = unrep.load(Ordering::Relaxed).saturating_add(n);
                if next >= self.fold_bytes.load(Ordering::Relaxed) {
                    unrep.store(0, Ordering::Release);
                    next
                } else {
                    unrep.store(next, Ordering::Release);
                    0
                }
            } else {
                n
            }
        };
        if fold_delta > 0 {
            logged.fetch_add(fold_delta, Ordering::AcqRel);
            self.logged_since_settled
                .fetch_add(fold_delta, Ordering::AcqRel);
        }
        if let Some(sec) = commit_sec {
            if sec > self.committed_commit_sec.load(Ordering::Relaxed) {
                self.committed_commit_sec.fetch_max(sec, Ordering::Release);
            }
        }
        if update_appended {
            self.appended.fetch_max(ts, Ordering::Release);
        }
        Ok(())
    }

    /// Folds any pending per-bucket `unreported_logged` deltas into `logged` and
    /// `logged_since_settled` (called under `publish_gate.write()` inside [`Redo::switch`] so the
    /// settled byte snapshot is exact when a checkpoint begins).
    fn fold_all_unreported(&self) {
        let mut turn_deltas = [0u64; 2];
        for lane in &self.lanes {
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    for (t, delta) in turn_deltas.iter_mut().enumerate() {
                        if let Some(unrep) = bucket.unreported_logged.get(t) {
                            let v = unrep.swap(0, Ordering::AcqRel);
                            *delta = delta.saturating_add(v);
                        }
                    }
                }
            }
        }
        let mut total = 0u64;
        for (t, &delta) in turn_deltas.iter().enumerate() {
            if delta > 0 {
                if let Some(logged) = self.logged.get(t) {
                    logged.fetch_add(delta, Ordering::AcqRel);
                }
                total = total.saturating_add(delta);
            }
        }
        if total > 0 {
            self.logged_since_settled.fetch_add(total, Ordering::AcqRel);
        }
    }

    /// The turn a checkpoint cuts once it is durable (call under the clock's publish lock, at the
    /// checkpoint's timestamp): it holds only commits up to now and takes no appends until a later
    /// switch. Appends switch to the other turn unless that one still holds records, left uncut by
    /// a checkpoint refused after its switch: they are all older than now, so that turn is the one
    /// cut and appends stay where they go.
    ///
    /// Once no append at or below `checkpoint_ts` is in flight, the open parity's
    /// [`EpochMembers::above`] moves into its `below` and `split_ts` becomes `checkpoint_ts`: until
    /// the checkpoint is durable ([`Redo::held_by_checkpoint`]) only the redo log holds those
    /// commits, so a seal reserved later still vouches for them.
    pub fn switch(&self, checkpoint_ts: u64) -> Result<usize> {
        self.wait_in_flight_through(checkpoint_ts)?;
        self.fold_all_unreported();
        let open = self.current_parity();
        let halves = self.halves.get(open).ok_or_else(missing)?;
        let mut below = halves.below();
        for bucket in self.parity_buckets(open) {
            below = below
                .join(bucket.take_members())
                .ok_or(LimboError::IntegerOverflow)?;
        }
        halves.set_below(below);
        halves.split_ts.store(checkpoint_ts, Ordering::Release);
        let from = self.turn.load(Ordering::Acquire);
        let other = 1usize.saturating_sub(from);
        if self.held(other) > 0 {
            if let Some(slot) = self.turn_sealed_max_ts.get(other) {
                let frozen = slot.load(Ordering::Acquire);
                let floor = halves.floor.load(Ordering::Acquire);
                if frozen == 0 || floor < frozen {
                    slot.store(checkpoint_ts, Ordering::Release);
                }
            }
            return Ok(other);
        }
        if let Some(slot) = self.turn_sealed_max_ts.get(from) {
            slot.store(checkpoint_ts, Ordering::Release);
        }
        self.turn.store(other, Ordering::Release);
        Ok(from)
    }

    /// True when [`Redo::held_by_checkpoint`] at `checkpoint_ts` would discard the open parity's
    /// pre-checkpoint `below` tally or raise `floor` past an active [`RedoFloorPin`] protecting
    /// `<= split_ts` (in which case the caller must settle the spanning epoch seal first).
    pub(crate) fn needs_pinned_seal_before_drop(&self, checkpoint_ts: u64) -> bool {
        let Some(halves) = self.halves.get(self.current_parity()) else {
            return false;
        };
        let split_ts = halves.split_ts.load(Ordering::Acquire);
        if split_ts > checkpoint_ts || !self.is_turn_pinned(split_ts) {
            return false;
        }
        halves.floor.load(Ordering::Acquire) < split_ts
            || halves.below_count.load(Ordering::Acquire) > 0
    }

    /// Checkpoint `checkpoint_ts` is durable (call while no commit publishes, before its cut): it
    /// holds the open parity's `below` if it was taken at or after that parity's `split_ts`, and a
    /// recovery starts at or after it, so a seal reserved later vouches only for what is above it.
    pub fn held_by_checkpoint(&self, checkpoint_ts: u64) {
        let Some(halves) = self.halves.get(self.current_parity()) else {
            return;
        };
        let split_ts = halves.split_ts.load(Ordering::Acquire);
        if split_ts <= checkpoint_ts {
            halves.set_below(Tally::default());
            halves.floor.store(split_ts, Ordering::Release);
        }
    }

    /// The bytes turn `turn`'s files hold, flushed or pending (exact across all stripes).
    fn held(&self, turn: usize) -> u64 {
        let mut total = self
            .logged
            .get(turn)
            .map_or(0, |n| n.load(Ordering::Acquire));
        for lane in &self.lanes {
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    if let Some(u) = bucket.unreported_logged.get(turn) {
                        total = total.saturating_add(u.load(Ordering::Acquire));
                    }
                }
            }
        }
        total
    }

    /// Lock-free clean-lane skip predicate (`docs/design/engine.md §16.2`): zero mutexes and zero
    /// atomic writes whenever `lane` holds no un-durable commit with timestamp `<= ts`.
    fn is_clean_for(&self, lane: &Lane, ts: u64) -> bool {
        if lane.durable.load(Ordering::Acquire) >= ts {
            return true;
        }
        lane.stripes().iter().all(|s| {
            s.buckets
                .iter()
                .all(|b| b.dirty_since_ts.load(Ordering::Acquire) > ts)
        })
    }

    /// Makes every commit through `ts` durable, skipping clean lanes lock-free and flushing all
    /// dirty lanes holding any commit `<= ts` in parallel (`own_lane` inline when dirty).
    pub fn sync(&self, disk: &dyn Disk, lane: LaneId, ts: u64) -> Result<()> {
        let _demand = self.adaptive.get().map(SyncDemandGuard::enter);
        self.sync_lanes(disk, Some(lane.0), ts)
    }

    /// Makes every commit through `ts` durable across all dirty lanes, skipping clean lanes
    /// lock-free and flushing multiple dirty lanes in parallel.
    pub fn sync_all(&self, disk: &dyn Disk, ts: u64) -> Result<()> {
        self.sync_lanes(disk, None, ts)
    }

    /// [`Redo::sync`] backed by a shared `Arc<Redo>` + `Arc<dyn Disk>`, dispatching multi-lane
    /// flushes to the lazily-initialized reusable [`SyncPool`] with zero per-flush OS thread
    /// spawns (and zero threads spawned while only one lane is dirty).
    pub fn sync_arc(self: &Arc<Self>, disk: &Arc<dyn Disk>, lane: LaneId, ts: u64) -> Result<()> {
        let _demand = self.adaptive.get().map(SyncDemandGuard::enter);
        self.sync_lanes_arc(disk, Some(lane.0), ts)
    }

    /// [`Redo::sync_all`] backed by a shared `Arc<Redo>` + `Arc<dyn Disk>` with zero per-flush OS
    /// thread spawns.
    pub fn sync_all_arc(self: &Arc<Self>, disk: &Arc<dyn Disk>, ts: u64) -> Result<()> {
        self.sync_lanes_arc(disk, None, ts)
    }

    /// Makes every commit through `ts` durable across all dirty lanes and, when `seal` is
    /// `Some((from_ts, seal_ts))`, atomically appends an [`Op::EpochSeal`] fence at `seal_ts`
    /// (`T-T1.3.1`). Single-lane and multi-lane epochs flush in ONE concurrent wave: lane 0
    /// writes its records `<= seal_ts - 1` plus the 110-byte `Op::EpochSeal` (carrying
    /// [`EpochMembers`]) in one barrier concurrently with every other dirty lane flushing
    /// `<= seal_ts - 1` (`strict_cap = true`). `note_published` advances strictly after every
    /// dirty lane and lane 0's seal succeed.
    pub(crate) fn sync_all_arc_with_seal(
        self: &Arc<Self>,
        disk: &Arc<dyn Disk>,
        ts: u64,
        seal: Option<(u64, u64)>,
    ) -> Result<()> {
        let Some((from_ts, seal_ts)) = seal else {
            return self.sync_lanes_arc(disk, None, ts);
        };
        self.usable()?;
        self.wait_in_flight_through(seal_ts)?;
        let data_ts = seal_ts.saturating_sub(1);
        let mut other_dirty: SmallVec<[usize; 16]> = SmallVec::new();
        for (i, lane) in self.lanes.iter().enumerate().skip(1) {
            if !self.is_clean_for(lane, data_ts) {
                other_dirty.push(i);
            }
        }
        if let Err(e) = self.run_wave_arc(
            disk,
            InlineFlush {
                lane: 0,
                ts: seal_ts,
                seal: Some((from_ts, seal_ts)),
            },
            other_dirty,
            data_ts,
            true,
        ) {
            self.poison(&e);
            return Err(e);
        }
        // The epoch's commits count as published only once every dirty lane and lane 0's seal are
        // durable on disk.
        self.note_published(ts.max(seal_ts));
        if ts > seal_ts {
            self.sync_lanes_arc(disk, None, ts)?;
        }
        Ok(())
    }

    fn sync_lanes_arc(
        self: &Arc<Self>,
        disk: &Arc<dyn Disk>,
        own_lane: Option<usize>,
        ts: u64,
    ) -> Result<()> {
        self.usable()?;
        if let Some(own) = own_lane {
            self.get(own)?;
        }
        self.note_published(ts);
        self.wait_in_flight_through(ts)?;
        let mut own_is_dirty = false;
        let mut first_dirty: Option<usize> = None;
        let mut extra_dirty: SmallVec<[usize; 16]> = SmallVec::new();
        for (i, lane) in self.lanes.iter().enumerate() {
            if self.is_clean_for(lane, ts) {
                continue;
            }
            if own_lane == Some(i) {
                own_is_dirty = true;
            } else if first_dirty.is_none() {
                first_dirty = Some(i);
            } else {
                extra_dirty.push(i);
            }
        }
        let (inline_lane, parallel_lanes): (usize, SmallVec<[usize; 16]>) =
            match (own_is_dirty, first_dirty, extra_dirty.is_empty()) {
                (false, None, true) => return Ok(()),
                (true, None, true) => {
                    let Some(own) = own_lane else {
                        return Ok(());
                    };
                    (own, SmallVec::new())
                }
                (false, Some(only), true) => (only, SmallVec::new()),
                _ if own_is_dirty => {
                    let mut others: SmallVec<[usize; 16]> = SmallVec::new();
                    if let Some(first) = first_dirty {
                        others.push(first);
                    }
                    others.extend(extra_dirty);
                    (own_lane.ok_or_else(missing)?, others)
                }
                _ => (first_dirty.ok_or_else(missing)?, extra_dirty),
            };
        self.run_wave_arc(
            disk,
            InlineFlush {
                lane: inline_lane,
                ts,
                seal: None,
            },
            parallel_lanes,
            ts,
            false,
        )
    }

    /// Executes one concurrent flush wave: flushes `inline` on the calling thread while
    /// dispatching `parallel_lanes` onto the reusable [`SyncPool`] through `parallel_ts`, joining
    /// every lane before returning.
    fn run_wave_arc(
        self: &Arc<Self>,
        disk: &Arc<dyn Disk>,
        inline: InlineFlush,
        parallel_lanes: SmallVec<[usize; 16]>,
        parallel_ts: u64,
        strict_cap: bool,
    ) -> Result<()> {
        if parallel_lanes.is_empty() {
            return self.flush_through_with_seal(
                &**disk,
                inline.lane,
                inline.ts,
                inline.seal,
                strict_cap,
            );
        }
        let max_workers = self.lanes.len().saturating_sub(1).max(1);
        let pool = self.sync_pool.get_or_init(|| SyncPool::start(max_workers));
        if pool.worker_count() == 0 {
            let mut first_err = self
                .flush_through_with_seal(&**disk, inline.lane, inline.ts, inline.seal, strict_cap)
                .err();
            for lane_idx in parallel_lanes {
                if let Err(e) =
                    self.flush_through_with_seal(&**disk, lane_idx, parallel_ts, None, strict_cap)
                {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
            return match first_err {
                Some(e) => Err(e),
                None => Ok(()),
            };
        }
        let batch = Arc::new(SyncBatch::new(parallel_lanes.len()));
        let weak = Arc::downgrade(self);
        pool.dispatch(parallel_lanes.into_iter().map(|lane_idx| SyncTask {
            redo: Weak::clone(&weak),
            disk: Arc::clone(disk),
            lane: lane_idx,
            ts: parallel_ts,
            strict_cap,
            batch: Arc::clone(&batch),
        }));
        let mut first_err = self
            .flush_through_with_seal(&**disk, inline.lane, inline.ts, inline.seal, strict_cap)
            .err();
        if let Some(worker_err) = batch.wait_and_take_err() {
            if first_err.is_none() {
                first_err = Some(worker_err);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn sync_lanes(&self, disk: &dyn Disk, own_lane: Option<usize>, ts: u64) -> Result<()> {
        self.usable()?;
        if let Some(own) = own_lane {
            self.get(own)?;
        }
        self.note_published(ts);
        self.wait_in_flight_through(ts)?;
        let mut own_is_dirty = false;
        let mut first_dirty: Option<usize> = None;
        let mut extra_dirty: SmallVec<[usize; 16]> = SmallVec::new();
        for (i, lane) in self.lanes.iter().enumerate() {
            if self.is_clean_for(lane, ts) {
                continue;
            }
            if own_lane == Some(i) {
                own_is_dirty = true;
            } else if first_dirty.is_none() {
                first_dirty = Some(i);
            } else {
                extra_dirty.push(i);
            }
        }
        match (own_is_dirty, first_dirty, extra_dirty.is_empty()) {
            (false, None, true) => Ok(()),
            (true, None, true) => {
                if let Some(own) = own_lane {
                    self.flush_through(disk, own, ts)
                } else {
                    Ok(())
                }
            }
            (false, Some(only), true) => self.flush_through(disk, only, ts),
            _ => {
                let (inline_lane, parallel_lanes): (usize, SmallVec<[usize; 16]>) = if own_is_dirty
                {
                    let mut others: SmallVec<[usize; 16]> = SmallVec::new();
                    if let Some(first) = first_dirty {
                        others.push(first);
                    }
                    others.extend(extra_dirty);
                    (own_lane.ok_or_else(missing)?, others)
                } else {
                    (first_dirty.ok_or_else(missing)?, extra_dirty)
                };
                std::thread::scope(|scope| {
                    let mut handles: SmallVec<[_; 16]> = SmallVec::new();
                    let mut fallback: SmallVec<[usize; 16]> = SmallVec::new();
                    for lane_idx in parallel_lanes {
                        match std::thread::Builder::new()
                            .spawn_scoped(scope, move || self.flush_through(disk, lane_idx, ts))
                        {
                            Ok(handle) => handles.push(handle),
                            Err(_) => fallback.push(lane_idx),
                        }
                    }
                    let mut first_err = self.flush_through(disk, inline_lane, ts).err();
                    for lane_idx in fallback {
                        if let Err(e) = self.flush_through(disk, lane_idx, ts) {
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                    }
                    for handle in handles {
                        let err = match handle.join() {
                            Ok(Ok(())) => None,
                            Ok(Err(e)) => Some(e),
                            Err(_) => {
                                self.poison(&failed());
                                Some(LimboError::InternalError(
                                    "versioned storage: a redo flush thread panicked".into(),
                                ))
                            }
                        };
                        if first_err.is_none() {
                            first_err = err;
                        }
                    }
                    match first_err {
                        Some(e) => Err(e),
                        None => Ok(()),
                    }
                })
            }
        }
    }

    /// Makes lane `i` durable through `ts`: nothing to do if a flush did already; else, under its
    /// flush lock, drains all non-empty append stripes for the oldest non-empty turn, merges them
    /// into strictly ascending `ts` order into the reusable scratch buffer, writes and syncs once,
    /// and updates `durable` and stripe `dirty_since_ts` (`docs/design/engine.md §16.2`, `T-T1.3.1`).
    fn flush_through(&self, disk: &dyn Disk, i: usize, ts: u64) -> Result<()> {
        self.flush_through_with_seal(disk, i, ts, None, false)
    }

    /// True when `[min_ts, max_ts]` spans any active checkpoint or epoch-split boundary `b > 0`
    /// (`min_ts <= b < max_ts`), so multi-stripe writes must sort by `ts` rather than using
    /// unsorted vectored `pwritev` (`T-T1.3.1`, `AC-T1.12.1`).
    fn straddles_boundary(&self, min_ts: u64, max_ts: u64) -> bool {
        let straddles = |b: u64| b > 0 && min_ts <= b && max_ts > b;
        if straddles(self.checkpoint_durable.load(Ordering::Acquire)) {
            return true;
        }
        for halves in &self.halves {
            if straddles(halves.split_ts.load(Ordering::Acquire))
                || straddles(halves.floor.load(Ordering::Acquire))
            {
                return true;
            }
        }
        for slot in &self.turn_sealed_max_ts {
            if straddles(slot.load(Ordering::Acquire)) {
                return true;
            }
        }
        false
    }

    fn flush_through_with_seal(
        &self,
        disk: &dyn Disk,
        i: usize,
        ts: u64,
        mut pending_seal: Option<(u64, u64)>,
        strict_cap: bool,
    ) -> Result<()> {
        let lane = self.get(i)?;
        loop {
            if pending_seal.is_none() && self.is_clean_for(lane, ts) {
                return Ok(());
            }
            let mut ends = lane.ends.lock();
            self.usable()?;
            if pending_seal.is_some_and(|(_, seal_ts)| seal_ts <= ends.sealed_through) {
                pending_seal = None;
            }
            if pending_seal.is_none() && self.is_clean_for(lane, ts) {
                return Ok(());
            }
            let current_turn = self.turn.load(Ordering::Acquire);
            // Advance the in-flight fence to cover commits already published up to `batch_ceiling`,
            // then strictly cap drained records at `safe_ceiling = batch_ceiling` so commits
            // published concurrently while scanning stripes (`ts > batch_ceiling`) are NEVER
            // written ahead of a peer commit still in flight (`T-T1.3.1`).
            // Sealed and strict-cap waves hold `self.appended` back until every lane in the wave
            // succeeds (`sync_all_arc_with_seal`), so a failed peer lane never advances
            // `Redo::durable()`.
            let batch_ceiling = if let Some((_, seal_ts)) = pending_seal {
                seal_ts
            } else if strict_cap {
                ts
            } else {
                let published = self.appended.fetch_max(ts, Ordering::AcqRel).max(ts);
                // Lane 0 carries the `Op::EpochSeal` fences, so a plain flush there stops at its
                // own target: a seal reserved below later commits must reach disk before them.
                if i == 0 {
                    ts
                } else {
                    published
                }
            };
            let Some(t) = turn_to_flush(lane, current_turn, batch_ceiling) else {
                if let Some((from_ts, seal_ts)) = pending_seal.take() {
                    self.await_cut(lane, current_turn)?;
                    let members = self.sealed_members().inspect_err(|e| self.poison(e))?;
                    let seal_bytes = encode_epoch_seal_record(from_ts, seal_ts, members);
                    let end = ends.offsets.get(current_turn).copied().unwrap_or(0);
                    let n = u64::try_from(seal_bytes.len()).map_err(|_| {
                        self.poison(&LimboError::IntegerOverflow);
                        LimboError::IntegerOverflow
                    })?;
                    let next_end = end.checked_add(n).ok_or_else(|| {
                        self.poison(&LimboError::IntegerOverflow);
                        LimboError::IntegerOverflow
                    })?;
                    let file = File::Redo {
                        lane: i,
                        turn: current_turn,
                    };
                    if let Some(flag) = lane.disk_nonempty.get(current_turn) {
                        flag.store(true, Ordering::Release);
                    }
                    let sync_t0 = std::time::Instant::now();
                    if let Err(e) = disk
                        .preallocate(file, next_end)
                        .and_then(|()| disk.write_sync(file, end, &seal_bytes))
                    {
                        self.poison(&e);
                        drop(ends);
                        return Err(e);
                    }
                    self.record_sync_duration(sync_t0.elapsed());
                    if let Some(e) = ends.offsets.get_mut(current_turn) {
                        *e = next_end;
                    }
                    ends.sealed_through = ends.sealed_through.max(seal_ts);
                    if let Some(logged) = self.logged.get(current_turn) {
                        logged.fetch_add(n, Ordering::AcqRel);
                    }
                    self.logged_since_settled.fetch_add(n, Ordering::AcqRel);
                    self.flushes.fetch_add(1, Ordering::Relaxed);
                    let d = lane.durable.load(Ordering::Acquire).max(seal_ts).max(ts);
                    lane.durable.fetch_max(d, Ordering::AcqRel);
                }
                let d = lane.durable.load(Ordering::Acquire);
                for stripe in lane.stripes() {
                    for bucket in &stripe.buckets {
                        if bucket.dirty_since_ts.load(Ordering::Acquire) <= d {
                            let p = bucket.pending.lock();
                            let next_dirty = p.earliest_undurable(d);
                            bucket.dirty_since_ts.store(next_dirty, Ordering::Release);
                        }
                    }
                }
                return Ok(());
            };
            self.await_cut(lane, t)?;

            let ticket = if let Some(adaptive) = self.adaptive.get() {
                match adaptive.try_acquire_ticket(&self.routing_lanes) {
                    TicketAttempt::Acquired(ticket) => Some(ticket),
                    TicketAttempt::Wait(wait_gen) => {
                        drop(ends);
                        adaptive.wait_transition(wait_gen, &self.failed);
                        continue;
                    }
                }
            } else {
                None
            };

            if let Err(e) = self.wait_in_flight_through(batch_ceiling) {
                drop(ends);
                drop(ticket);
                return Err(e);
            }
            let safe_ceiling = batch_ceiling;
            let other_t = 1usize.saturating_sub(t);
            let mut drained: SmallVec<[StripeTurn; 64]> = SmallVec::new();
            // A record at or below the ceiling left in the other turn: nothing past it is durable
            // after this pass, and no seal goes ahead of it.
            let mut other_below_ceiling = false;
            let mut records = 0u64;
            let mut drained_last = 0u64;
            let mut total_bytes = 0usize;
            let mut folded_logged = 0u64;
            // Every stripe's frozen opposite parity before any stripe's active one, so the closed
            // epoch's records precede the open one's on disk; any bucket whose
            // `dirty_since_ts > safe_ceiling` holds exclusively post-seal records and is skipped
            // lock-free without ever contending with concurrent new-epoch writers.
            let closed_parity = self.current_parity() ^ 1;
            let parity_order = [closed_parity, closed_parity ^ 1];
            let mut parity_spans = [ParityDrainSpan::empty(), ParityDrainSpan::empty()];

            for (part_idx, parity) in parity_order.into_iter().enumerate() {
                for stripe in lane.stripes() {
                    let Some(bucket) = stripe.buckets.get(parity) else {
                        continue;
                    };
                    // Every record a bucket holds, in either turn, is at or past its
                    // `dirty_since_ts`: past the ceiling, it holds nothing this pass drains or
                    // must keep ahead of a seal.
                    if bucket.dirty_since_ts.load(Ordering::Acquire) > safe_ceiling {
                        continue;
                    }
                    let has_t = bucket
                        .has_pending
                        .get(t)
                        .is_some_and(|f| f.load(Ordering::Acquire));
                    let has_other = bucket
                        .has_pending
                        .get(other_t)
                        .is_some_and(|f| f.load(Ordering::Acquire));
                    if !has_t {
                        if has_other && !other_below_ceiling {
                            other_below_ceiling =
                                bucket.pending.lock().holds_through(other_t, safe_ceiling);
                        }
                        continue;
                    }
                    let mut spare = ends.reusable_stripes.pop().unwrap_or_else(StripeTurn::new);
                    let taken_any = {
                        let mut p = bucket.pending.lock();
                        if let Some(unrep) = bucket.unreported_logged.get(t) {
                            folded_logged =
                                folded_logged.saturating_add(unrep.swap(0, Ordering::AcqRel));
                        }
                        let took = if let Some(turn_buf) = p.turns.get_mut(t) {
                            let took = turn_buf.take_through_reusing(safe_ceiling, &mut spare);
                            let still_has_t = !turn_buf.index.is_empty();
                            if let Some(flag) = bucket.has_pending.get(t) {
                                flag.store(still_has_t, Ordering::Release);
                            }
                            took
                        } else {
                            false
                        };
                        let rem_t_first = p
                            .turns
                            .get(t)
                            .filter(|tb| !tb.index.is_empty())
                            .map_or(u64::MAX, |tb| tb.first_ts);
                        let other_first = p
                            .turns
                            .get(other_t)
                            .filter(|ot| !ot.index.is_empty())
                            .map_or(u64::MAX, |ot| ot.first_ts);
                        other_below_ceiling |= other_first <= safe_ceiling;
                        // Records just drained stay un-durable until the write returns, so a drain
                        // never raises `dirty_since_ts` past them: `durable()` and `is_clean_for`
                        // read it, and the post-write pass below lifts it once the bytes are on
                        // disk.
                        if !took {
                            bucket
                                .dirty_since_ts
                                .store(rem_t_first.min(other_first), Ordering::Release);
                        }
                        took
                    };
                    if taken_any {
                        records = records
                            .saturating_add(u64::try_from(spare.index.len()).unwrap_or(u64::MAX));
                        drained_last = drained_last.max(spare.last_ts);
                        total_bytes = total_bytes.saturating_add(spare.bytes.len());
                        if let Some(span) = parity_spans.get_mut(part_idx) {
                            span.record(&spare);
                        }
                        drained.push(spare);
                    } else {
                        ends.reusable_stripes.push(spare);
                    }
                }
            }
            if folded_logged > 0 {
                if let Some(logged) = self.logged.get(t) {
                    logged.fetch_add(folded_logged, Ordering::AcqRel);
                }
            }

            let mut through_t = if other_below_ceiling {
                drained_last.min(safe_ceiling)
            } else {
                batch_ceiling.max(drained_last).min(safe_ceiling)
            };

            let mut seal_to_append: Option<(u64, u64)> = None;
            if !other_below_ceiling && t == current_turn {
                if let Some((from_ts, seal_ts)) = pending_seal.take() {
                    seal_to_append = Some((from_ts, seal_ts));
                    through_t = through_t.max(seal_ts);
                }
            }

            let seal_to_append = match seal_to_append {
                Some((from_ts, seal_ts)) => match self.sealed_members() {
                    Ok(members) => Some((from_ts, seal_ts, members)),
                    Err(e) => {
                        self.poison(&e);
                        drop(ends);
                        drop(ticket);
                        return Err(e);
                    }
                },
                None => None,
            };
            let wrote_seal = seal_to_append.is_some();
            // `drained` already holds all `closed_parity` slices strictly before `active_parity`
            // slices; checking `straddles_boundary` per parity partition plus the strict seam
            // bound (`closed_span.last_ts < active_span.first_ts`) keeps cross-parity flushes on
            // `write_vectored_sync` while still sorting any genuine intra-partition straddle.
            let [closed_span, active_span] = parity_spans;
            let seam_ordered = closed_span.is_empty()
                || active_span.is_empty()
                || closed_span.last_ts < active_span.first_ts;
            let vectored_epoch_fast = !drained.is_empty()
                && seam_ordered
                && closed_span.vectored_ok(self)
                && active_span.vectored_ok(self);
            if vectored_epoch_fast {
                let seal_buf = seal_to_append.map(|(from_ts, seal_ts, members)| {
                    encode_epoch_seal_record(from_ts, seal_ts, members)
                });
                let seal_len = seal_buf.as_ref().map_or(0, |b| b.len());
                let Some(write_len) = total_bytes.checked_add(seal_len) else {
                    self.poison(&LimboError::IntegerOverflow);
                    drop(ends);
                    drop(ticket);
                    return Err(LimboError::IntegerOverflow);
                };
                if write_len > 0 {
                    let end = ends.offsets.get(t).copied().unwrap_or(0);
                    let Ok(n) = u64::try_from(write_len) else {
                        self.poison(&LimboError::IntegerOverflow);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::IntegerOverflow);
                    };
                    let Some(next_end) = end.checked_add(n) else {
                        self.poison(&LimboError::IntegerOverflow);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::IntegerOverflow);
                    };
                    let mut slices: SmallVec<[&[u8]; 64]> = SmallVec::new();
                    for st in &drained {
                        if !st.bytes.is_empty() {
                            slices.push(st.bytes.as_slice());
                        }
                    }
                    if let Some(ref sb) = seal_buf {
                        slices.push(sb.as_slice());
                    }
                    let file = File::Redo { lane: i, turn: t };
                    if let Some(flag) = lane.disk_nonempty.get(t) {
                        flag.store(true, Ordering::Release);
                    }
                    let sync_t0 = std::time::Instant::now();
                    if let Err(e) = disk
                        .preallocate(file, next_end)
                        .and_then(|()| disk.write_vectored_sync(file, end, &slices))
                    {
                        self.poison(&e);
                        drop(ends);
                        drop(ticket);
                        return Err(e);
                    }
                    self.record_sync_duration(sync_t0.elapsed());
                    if let Some(e) = ends.offsets.get_mut(t) {
                        *e = next_end;
                    }
                    if let Some((_, seal_ts, _)) = seal_to_append {
                        ends.sealed_through = ends.sealed_through.max(seal_ts);
                    }
                    if seal_len > 0 {
                        let seal_u64 = u64::try_from(seal_len).unwrap_or(0);
                        if let Some(logged) = self.logged.get(t) {
                            logged.fetch_add(seal_u64, Ordering::AcqRel);
                        }
                        self.logged_since_settled
                            .fetch_add(seal_u64, Ordering::AcqRel);
                    }
                }
                for mut st in drained {
                    let used = st.bytes.len();
                    if st.bytes.capacity() > used.saturating_mul(4)
                        && st.bytes.capacity() > PAGE_SIZE
                    {
                        st.clear_reset();
                    } else {
                        st.clear_keep_cap();
                    }
                    if ends.reusable_stripes.len() < self.stripe_count {
                        ends.reusable_stripes.push(st);
                    }
                }
            } else {
                ends.scratch.clear();
                if drained.len() == 1 && drained.first().is_some_and(|s| s.sorted) {
                    if let Some(mut single) = drained.pop() {
                        std::mem::swap(&mut ends.scratch, &mut single.bytes);
                        single.clear_keep_cap();
                        ends.reusable_stripes.push(single);
                    }
                } else if !drained.is_empty() {
                    ends.merge_entries.clear();
                    let rec_usize = usize::try_from(records).unwrap_or(usize::MAX);
                    if ends.merge_entries.capacity() < rec_usize
                        && ends.merge_entries.try_reserve(rec_usize).is_err()
                    {
                        self.poison(&LimboError::OutOfMemory);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::OutOfMemory);
                    }
                    for (s_idx, st) in drained.iter().enumerate() {
                        let s_u16 = match u16::try_from(s_idx) {
                            Ok(v) => v,
                            Err(_) => {
                                self.poison(&LimboError::IntegerOverflow);
                                drop(ends);
                                drop(ticket);
                                return Err(LimboError::IntegerOverflow);
                            }
                        };
                        for &(rec_ts, off, len) in &st.index {
                            ends.merge_entries.push((rec_ts, s_u16, off, len));
                        }
                    }
                    ends.merge_entries.sort_unstable_by_key(|e| e.0);
                    if ends.scratch.capacity() < total_bytes
                        && ends.scratch.try_reserve(total_bytes).is_err()
                    {
                        self.poison(&LimboError::OutOfMemory);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::OutOfMemory);
                    }
                    let LaneEnds {
                        scratch,
                        merge_entries,
                        reusable_stripes,
                        ..
                    } = &mut *ends;
                    for &(_, s_u16, off, len) in merge_entries.iter() {
                        let s_idx = usize::from(s_u16);
                        let start = usize::try_from(off).unwrap_or(usize::MAX);
                        let end_off =
                            start.saturating_add(usize::try_from(len).unwrap_or(usize::MAX));
                        if let Some(slice) = drained
                            .get(s_idx)
                            .and_then(|st| st.bytes.get(start..end_off))
                        {
                            scratch.extend_from_slice(slice);
                        }
                    }
                    for mut st in drained {
                        st.clear_keep_cap();
                        reusable_stripes.push(st);
                    }
                }

                if let Some((from_ts, seal_ts, members)) = seal_to_append {
                    let seal_bytes = encode_epoch_seal_record(from_ts, seal_ts, members);
                    if ends.scratch.try_reserve(seal_bytes.len()).is_err() {
                        self.poison(&LimboError::OutOfMemory);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::OutOfMemory);
                    }
                    ends.scratch.extend_from_slice(&seal_bytes);
                    let seal_len = u64::try_from(seal_bytes.len()).unwrap_or(0);
                    if let Some(logged) = self.logged.get(t) {
                        logged.fetch_add(seal_len, Ordering::AcqRel);
                    }
                    self.logged_since_settled
                        .fetch_add(seal_len, Ordering::AcqRel);
                }

                let write_len = ends.scratch.len();
                if write_len > 0 {
                    let end = ends.offsets.get(t).copied().unwrap_or(0);
                    let Ok(n) = u64::try_from(write_len) else {
                        self.poison(&LimboError::IntegerOverflow);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::IntegerOverflow);
                    };
                    let Some(next_end) = end.checked_add(n) else {
                        self.poison(&LimboError::IntegerOverflow);
                        drop(ends);
                        drop(ticket);
                        return Err(LimboError::IntegerOverflow);
                    };
                    let file = File::Redo { lane: i, turn: t };
                    if let Some(flag) = lane.disk_nonempty.get(t) {
                        flag.store(true, Ordering::Release);
                    }
                    let sync_t0 = std::time::Instant::now();
                    if let Err(e) = disk
                        .preallocate(file, next_end)
                        .and_then(|()| disk.write_sync(file, end, &ends.scratch))
                    {
                        self.poison(&e);
                        drop(ends);
                        drop(ticket);
                        return Err(e);
                    }
                    self.record_sync_duration(sync_t0.elapsed());
                    if let Some(e) = ends.offsets.get_mut(t) {
                        *e = next_end;
                    }
                    if let Some((_, seal_ts, _)) = seal_to_append {
                        ends.sealed_through = ends.sealed_through.max(seal_ts);
                    }
                }
                if ends.scratch.capacity() > write_len.saturating_mul(4) {
                    ends.scratch = Vec::new();
                } else {
                    ends.scratch.clear();
                }
            }
            if records > 0 || wrote_seal {
                self.flushes.fetch_add(1, Ordering::Relaxed);
                if records > 0 {
                    self.flushed.fetch_add(records, Ordering::Relaxed);
                }
            }
            // Complete the adaptive ticket BEFORE publishing `lane.durable` (lock order `ends ->
            // probe`, matching `try_acquire_ticket`) so any concurrent sync caller that returns on
            // `is_clean_for` is happens-before guaranteed to observe the updated `active_lanes` and
            // `routing_lanes`, and still contributes to `concurrent_syncs` during arm close.
            if let Some(ticket) = ticket {
                ticket.complete(records);
            }
            let d = lane.durable.load(Ordering::Acquire).max(through_t);
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    if bucket.dirty_since_ts.load(Ordering::Acquire) <= d {
                        let p = bucket.pending.lock();
                        let next_dirty = p.earliest_undurable(d);
                        bucket.dirty_since_ts.store(next_dirty, Ordering::Release);
                    }
                }
            }
            lane.durable.fetch_max(d, Ordering::AcqRel);
            drop(ends);
        }
    }

    /// The flushes so far and the records they carried.
    pub fn counters(&self) -> Counters {
        Counters {
            flushes: self.flushes.load(Ordering::Relaxed),
            records: self.flushed.load(Ordering::Relaxed),
        }
    }

    #[inline]
    fn record_sync_duration(&self, elapsed: std::time::Duration) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.last_sync_ns.store(ns, Ordering::Relaxed);
    }

    /// Measured duration of the most recent completed redo disk sync (`Duration::ZERO` before any
    /// sync has completed on this log).
    #[inline]
    pub(crate) fn last_sync_duration(&self) -> std::time::Duration {
        std::time::Duration::from_nanos(self.last_sync_ns.load(Ordering::Relaxed))
    }

    /// The bytes of the records both turns hold, flushed or pending, that no checkpoint has cut:
    /// what the next recovery reads if no checkpoint comes first.
    pub fn logged(&self) -> u64 {
        self.held(0).saturating_add(self.held(1))
    }

    /// Bytes currently held in redo turns that are NOT protected from [`Redo::cut`] by an active
    /// [`RedoFloorPin`]. Equals [`Redo::logged`] whenever no redo floor pin is active.
    pub(crate) fn reclaimable_logged(&self) -> u64 {
        let Some(min_pin) = self.min_pinned_redo_floor() else {
            return self.logged();
        };
        let active = self.turn.load(Ordering::Acquire);
        let other = 1usize.saturating_sub(active);
        let mut total = 0u64;
        let other_held = self.held(other);
        if other_held > 0 {
            let frozen = self
                .turn_sealed_max_ts
                .get(other)
                .map_or(0, |a| a.load(Ordering::Acquire));
            if frozen > 0 && min_pin > frozen {
                total = total.saturating_add(other_held);
            }
        }
        let active_held = self.held(active);
        if active_held > 0 {
            let newest = self.appended.load(Ordering::Acquire);
            if min_pin > newest {
                total = total.saturating_add(active_held);
            }
        }
        total
    }

    /// Cuts any already-checkpointed redo turn whose bytes are no longer protected by a
    /// [`RedoFloorPin`] (called by [`super::durable::Database::checkpoint`] under `gate.write()`
    /// when no new commits arrived since `settled_ts` so dropping a pin immediately reclaims disk).
    pub(crate) fn cut_reclaimable(&self, disk: &dyn Disk, settled_ts: u64) -> Result<()> {
        let active = self.turn.load(Ordering::Acquire);
        let other = 1usize.saturating_sub(active);
        if self.held(other) > 0 {
            let frozen = self.turn_sealed_max_ts.get(other).map_or(settled_ts, |a| {
                let v = a.load(Ordering::Acquire);
                if v == 0 {
                    settled_ts
                } else {
                    v
                }
            });
            if frozen <= settled_ts && !self.is_turn_pinned(frozen) {
                self.cut(disk, other, settled_ts)?;
            }
        }
        if self.held(other) == 0
            && self.held(active) > 0
            && settled_ts >= self.appended.load(Ordering::Acquire)
            && !self.is_turn_pinned(settled_ts)
        {
            let from = self.switch(settled_ts)?;
            self.cut(disk, from, settled_ts)?;
        }
        Ok(())
    }

    /// Splits `checkpoint_threshold` redo bytes across every append stripe's parity buckets as the
    /// bytes each holds back before folding them into [`Redo::logged_fast`], which then trails the exact
    /// [`Redo::logged`] by less than one threshold: a due checkpoint is seen by twice it at most.
    pub(crate) fn bound_logged_lag(&self, checkpoint_threshold: u64) {
        // Each parity bucket of a stripe holds back its own bytes.
        let buckets = self
            .lanes
            .len()
            .saturating_mul(self.stripe_count)
            .saturating_mul(EPOCH_PARITIES)
            .max(1);
        let per_bucket = checkpoint_threshold
            .checked_div(u64::try_from(buckets).unwrap_or(u64::MAX))
            .unwrap_or(0);
        self.fold_bytes.store(per_bucket.max(1), Ordering::Relaxed);
    }

    /// Fast O(1) folded byte count for commit-path `checkpoint_when_due` checks (less than one
    /// checkpoint threshold below exact [`Redo::logged`], [`Redo::bound_logged_lag`]).
    #[inline]
    pub(crate) fn logged_fast(&self) -> u64 {
        self.logged
            .first()
            .map_or(0, |n| n.load(Ordering::Relaxed))
            .saturating_add(self.logged.get(1).map_or(0, |n| n.load(Ordering::Relaxed)))
    }

    /// Fast O(1) folded redo bytes appended since the last settled checkpoint.
    #[inline]
    pub(crate) fn logged_since_settled_fast(&self) -> u64 {
        self.logged_since_settled.load(Ordering::Acquire)
    }

    /// Exact redo bytes appended since the last settled checkpoint (including folded and unfolded
    /// per-bucket deltas on the active turn).
    pub(crate) fn logged_since_settled(&self) -> u64 {
        let mut total = self.logged_since_settled.load(Ordering::Acquire);
        for lane in &self.lanes {
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    for t in 0..2 {
                        if let Some(u) = bucket.unreported_logged.get(t) {
                            total = total.saturating_add(u.load(Ordering::Acquire));
                        }
                    }
                }
            }
        }
        total
    }

    /// Subtracts `settled` bytes from `logged_since_settled` once a checkpoint covering those
    /// bytes finishes durably (`checkpoint_as`), leaving any bytes logged concurrently after the
    /// checkpoint pause accurately counted.
    pub(crate) fn subtract_logged_since_settled(&self, settled: u64) {
        if settled == 0 {
            return;
        }
        let _ =
            self.logged_since_settled
                .0
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(settled))
                });
    }

    /// Resets in-memory redo bookkeeping after a recovery cut durably checkpoints at `covered_ts`
    /// and wipes + syncs every `File::Redo { lane, turn }` to 0 bytes (`open_recovering_through`).
    pub(crate) fn reset_after_cut_wipe(&self, next_turn: usize, covered_ts: u64) {
        for lane in &self.lanes {
            let mut ends = lane.ends.lock();
            ends.offsets = [0, 0];
            ends.scratch = Vec::new();
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    for t in 0..2 {
                        if let Some(u) = bucket.unreported_logged.get(t) {
                            u.store(0, Ordering::Release);
                        }
                        if let Some(f) = bucket.has_pending.get(t) {
                            f.store(false, Ordering::Release);
                        }
                    }
                    let mut p = bucket.pending.lock();
                    for tb in &mut p.turns {
                        tb.clear_reset();
                    }
                    let _ = bucket.take_members();
                    bucket.dirty_since_ts.store(u64::MAX, Ordering::Release);
                }
            }
            lane.durable.store(covered_ts, Ordering::Release);
        }
        for n in &self.logged {
            n.store(0, Ordering::Release);
        }
        self.logged_since_settled.store(0, Ordering::Release);
        for slot in &self.turn_sealed_max_ts {
            slot.store(0, Ordering::Release);
        }
        for halves in &self.halves {
            halves.open_at(covered_ts);
        }
        self.turn.store(next_turn & 1, Ordering::Release);
        self.checkpoint_durable.store(covered_ts, Ordering::Release);
        self.appended.store(covered_ts, Ordering::Release);
    }

    /// Commit timestamp durably covered by `File::Data` checkpoints.
    pub fn checkpoint_durable(&self) -> u64 {
        self.checkpoint_durable.load(Ordering::Acquire)
    }

    /// Exact gap-free durable commit prefix across untouched lanes, parallel in-flight appends,
    /// recovery, and retried checkpoints (`docs/design/engine.md §16.2`, `T-T1.3.1`).
    ///
    /// Callers using parallel epochs (`Op::EpochSeal`) must clamp this value with
    /// `Clock::seal_fence()` (as `Database::durable()` and `Clock::advance_durable()` do): when
    /// lane 0 has no pending data records and a concurrent post-seal serial commit raises
    /// `self.appended` while lane 0's `Op::EpochSeal` is still in flight or has failed,
    /// `Redo::durable()` alone reflects data-record durability and does not gate on the seal.
    pub fn durable(&self) -> u64 {
        let cp = self.checkpoint_durable.load(Ordering::Acquire);
        let min_inflight = self.min_in_flight();
        let mut prefix = self
            .appended
            .load(Ordering::Acquire)
            .min(min_inflight.saturating_sub(1));
        for lane in &self.lanes {
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    let ds = bucket.dirty_since_ts.load(Ordering::Acquire);
                    if ds <= prefix {
                        prefix = ds.saturating_sub(1);
                    }
                }
            }
        }
        prefix.max(cp)
    }

    /// Refused once a flush has failed.
    pub fn usable(&self) -> Result<()> {
        match self.failed.get() {
            None => Ok(()),
            Some(Failure::Disk(io)) => Err(LimboError::CompletionError(*io)),
            Some(Failure::Other) => Err(failed()),
        }
    }

    /// Stops logging and flushing until reopened: a flush something durable depends on failed
    /// with `cause`. The first cause is the one every later refusal reports.
    pub fn poison(&self, cause: &LimboError) {
        let _ = self.failed.set(match cause {
            LimboError::CompletionError(io) => Failure::Disk(*io),
            _ => Failure::Other,
        });
        if let Some(adaptive) = self.adaptive.get() {
            adaptive.notify_poisoned();
        }
        let _g = self.in_flight_wait_lock.lock();
        self.in_flight_cv.notify_all();
    }

    /// Waits, holding `lane.ends`, until a cut still truncating `turn`'s file has emptied it:
    /// nothing is written to a turn's file ahead of its cut ([`Redo::cut`]).
    fn await_cut(&self, lane: &Lane, turn: usize) -> Result<()> {
        if lane
            .owed_cut
            .get(turn)
            .is_some_and(|owed| owed.load(Ordering::Acquire))
        {
            drop(lane.cutting.lock());
            self.usable()?;
        }
        Ok(())
    }

    /// Cuts every lane's file of turn `turn` to nothing, with its records not yet flushed: a
    /// checkpoint durable on the data file holds its commits, every one up to `covered`. The cut
    /// takes no barrier: a power cut may undo it, bringing back records the checkpoint holds,
    /// which recovery skips ([`merge`]); the turn's next flush makes it durable with its records.
    ///
    /// A lane's `ends` is held only for the bookkeeping. The file's truncation runs after it is
    /// released, under `cutting`, on the retired turn's own channel ([`super::disk::Files`]):
    /// the lane's flushes to its active turn neither wait for the truncation nor share its file
    /// lock, and a flush to the retired turn waits for it ([`Redo::await_cut`]).
    pub fn cut(&self, disk: &dyn Disk, turn: usize, covered: u64) -> Result<()> {
        self.cut_with_max_spawn(disk, turn, covered, usize::MAX)
    }

    fn cut_with_max_spawn(
        &self,
        disk: &dyn Disk,
        turn: usize,
        covered: u64,
        max_spawned: usize,
    ) -> Result<()> {
        if turn >= 2 {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: invalid redo turn {turn}"
            )));
        }
        let frozen_max = self.turn_sealed_max_ts.get(turn).map_or(covered, |a| {
            let v = a.load(Ordering::Acquire);
            if v == 0 {
                covered
            } else {
                v
            }
        });
        if self.is_turn_pinned(frozen_max) {
            self.checkpoint_durable.fetch_max(covered, Ordering::AcqRel);
            return Ok(());
        }
        let other = 1usize.saturating_sub(turn);
        let other_covered = self
            .min_pinned_redo_floor()
            .map_or(covered, |pin| covered.min(pin.saturating_sub(1)));
        let cut_one_lane = |i: usize| -> Result<()> {
            let lane = self.get(i)?;
            let mut ends = lane.ends.lock();
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    if let Some(unrep) = bucket.unreported_logged.get(turn) {
                        unrep.store(0, Ordering::Release);
                    }
                    if bucket
                        .has_pending
                        .get(turn)
                        .is_some_and(|f| f.swap(false, Ordering::AcqRel))
                    {
                        let mut p = bucket.pending.lock();
                        if let Some(tb) = p.turns.get_mut(turn) {
                            tb.clear_reset();
                        }
                    }
                }
            }
            let file = File::Redo { lane: i, turn };
            let had_bytes = if ends.offsets.get(turn).copied().unwrap_or(0) > 0 {
                true
            } else if lane
                .disk_nonempty
                .get(turn)
                .is_some_and(|flag| !flag.load(Ordering::Acquire))
            {
                false
            } else {
                match disk.len(file) {
                    Ok(n) => {
                        if n == 0 {
                            if let Some(flag) = lane.disk_nonempty.get(turn) {
                                flag.store(false, Ordering::Release);
                            }
                            false
                        } else {
                            true
                        }
                    }
                    Err(e) => {
                        self.poison(&e);
                        return Err(e);
                    }
                }
            };
            if let Some(e) = ends.offsets.get_mut(turn) {
                *e = 0;
            }
            ends.scratch = Vec::new();
            let d = lane.durable.load(Ordering::Acquire).max(other_covered);
            for stripe in lane.stripes() {
                for bucket in &stripe.buckets {
                    let has_other = bucket
                        .has_pending
                        .get(other)
                        .is_some_and(|f| f.load(Ordering::Acquire));
                    if has_other || bucket.dirty_since_ts.load(Ordering::Acquire) <= d {
                        let mut p = bucket.pending.lock();
                        let dropped = if let Some(tb) = p.turns.get_mut(other) {
                            let dropped = tb.drop_through(d);
                            if let Some(flag) = bucket.has_pending.get(other) {
                                flag.store(!tb.index.is_empty(), Ordering::Release);
                            }
                            dropped
                        } else {
                            0
                        };
                        if dropped > 0 {
                            let mut rem = dropped;
                            if let Some(logged) = self.logged.get(other) {
                                let mut taken = 0u64;
                                if logged
                                    .0
                                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                                        let take = cur.min(rem);
                                        taken = take;
                                        (take > 0).then(|| cur.saturating_sub(take))
                                    })
                                    .is_ok()
                                {
                                    rem = rem.saturating_sub(taken);
                                }
                            }
                            if rem > 0 {
                                if let Some(unrep) = bucket.unreported_logged.get(other) {
                                    let _ = unrep.try_update(
                                        Ordering::AcqRel,
                                        Ordering::Acquire,
                                        |cur| {
                                            let take = cur.min(rem);
                                            (take > 0).then(|| cur.saturating_sub(take))
                                        },
                                    );
                                }
                            }
                        }
                        let next_dirty = p.earliest_undurable(d);
                        bucket.dirty_since_ts.store(next_dirty, Ordering::Release);
                    }
                }
            }
            lane.durable.fetch_max(d, Ordering::AcqRel);
            if !had_bytes {
                return Ok(());
            }
            let owed = lane.owed_cut.get(turn).ok_or_else(|| {
                LimboError::InternalError(format!("versioned storage: invalid redo turn {turn}"))
            })?;
            // `owed` is set and held continuously under `cutting` across `disk.truncate(file, 0)`,
            // with `ends` released so active-turn flushes never wait on the retired turn's cut.
            let cutting = lane.cutting.lock();
            self.usable()?;
            owed.store(true, Ordering::Release);
            drop(ends);
            if let Err(e) = disk.truncate(file, 0) {
                self.poison(&e);
                return Err(e);
            }
            if let Some(flag) = lane.disk_nonempty.get(turn) {
                flag.store(false, Ordering::Release);
            }
            owed.store(false, Ordering::Release);
            drop(cutting);
            Ok(())
        };
        let maybe_dirty = self
            .lanes
            .iter()
            .filter(|lane| {
                lane.disk_nonempty
                    .get(turn)
                    .is_none_or(|flag| flag.load(Ordering::Acquire))
            })
            .count();
        if self.lanes.len() <= 1 || maybe_dirty <= 1 {
            for i in 0..self.lanes.len() {
                cut_one_lane(i)?;
            }
        } else {
            // Execute multi-lane `ftruncate(fd, 0)` cuts in one parallel wave so filesystem
            // metadata transactions coalesce instead of serializing 18 sequential truncates
            // against `amphora-vflush`'s `F_FULLFSYNC`. Uses fallible `Builder::spawn_scoped`
            // so OS thread-creation refusal falls back inline without panicking.
            let next = AtomicUsize::new(0);
            let workers = std::thread::available_parallelism()
                .map_or(1, std::num::NonZero::get)
                .min(self.lanes.len());
            let _ = run_scoped_workers(
                workers,
                max_spawned,
                "versioned storage: redo cut worker ended",
                &|| -> Result<()> {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= self.lanes.len() {
                            return Ok(());
                        }
                        cut_one_lane(i)?;
                    }
                },
            )?;
        }
        if let Some(n) = self.logged.get(turn) {
            n.store(0, Ordering::Release);
        }
        if let Some(slot) = self.turn_sealed_max_ts.get(turn) {
            slot.store(0, Ordering::Release);
        }
        self.checkpoint_durable.fetch_max(covered, Ordering::AcqRel);
        Ok(())
    }
}

/// Runs shared work-stealing `work` across up to `workers` threads (the calling thread plus up to
/// `workers.saturating_sub(1)` background threads spawned via `Builder::spawn_scoped`). Any OS
/// thread-creation failure falls back cleanly onto the calling thread and already-spawned workers
/// without panicking, panics in either inline or background workers become
/// [`LimboError::InternalError`], and every spawned worker is joined before returning.
fn run_scoped_workers<T: Send>(
    workers: usize,
    max_spawned: usize,
    panic_msg: &'static str,
    work: &(impl Fn() -> Result<T> + Sync),
) -> Result<Vec<T>> {
    run_scoped_workers_indexed(workers, max_spawned, panic_msg, &|_| work())
}

fn run_scoped_workers_indexed<T: Send>(
    workers: usize,
    max_spawned: usize,
    panic_msg: &'static str,
    work: &(impl Fn(usize) -> Result<T> + Sync),
) -> Result<Vec<T>> {
    let target_bg = workers.saturating_sub(1);
    std::thread::scope(|scope| {
        let mut handles: SmallVec<[_; 16]> = SmallVec::new();
        for spawned in 0..target_bg {
            let worker_idx = spawned.saturating_add(1);
            let spawn_res = if spawned < max_spawned {
                std::thread::Builder::new().spawn_scoped(scope, move || work(worker_idx))
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "worker thread budget reached",
                ))
            };
            match spawn_res {
                Ok(handle) => handles.push(handle),
                Err(_) => break,
            }
        }
        let mut results = Vec::with_capacity(handles.len().saturating_add(1));
        let mut first_err = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work(0)))
        {
            Ok(Ok(val)) => {
                results.push(val);
                None
            }
            Ok(Err(e)) => Some(e),
            Err(_) => Some(LimboError::InternalError(panic_msg.into())),
        };
        for handle in handles {
            match handle.join() {
                Ok(Ok(val)) => results.push(val),
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(LimboError::InternalError(panic_msg.into()));
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(results),
        }
    })
}

/// A redo file's records as recovery read them, each with the offset its bytes end at and how it
/// counts toward a seal's [`EpochMembers`].
pub struct Found {
    pub lane: usize,
    pub turn: usize,
    records: Vec<(Record, u64, Tallied)>,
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
    read_with_max_spawn(disk, usize::MAX)
}

fn read_with_max_spawn(disk: &dyn Disk, max_spawned: usize) -> Result<Vec<Found>> {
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
        for (record, end, tallied) in decode_spans_flagged(&bytes)? {
            records.push((
                record,
                u64::try_from(end).map_err(|_| LimboError::IntegerOverflow)?,
                tallied,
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
    let chunks = run_scoped_workers(
        threads,
        max_spawned,
        "versioned storage: a recovery reader ended",
        &|| -> Result<Vec<Found>> {
            let mut mine = Vec::new();
            while let Some(&f) = files.get(next.fetch_add(1, Ordering::Relaxed)) {
                mine.push(one(f)?);
            }
            Ok(mine)
        },
    )?;
    let mut found = Vec::with_capacity(files.len());
    for mine in chunks {
        found.extend(mine);
    }
    Ok(found)
}

/// Explicit recovery stopping point for seal-aware PITR and replica restoration
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryCut {
    /// Recover the full durable sealed prefix (default reopen behavior).
    All,
    /// Recover the durable sealed prefix through commit timestamp `ts <= target`.
    CommitTs(u64),
    /// Recover the durable sealed prefix through standalone causal second `commit_sec <= target`.
    CommitSec(u64),
    /// Recover the durable sealed prefix through replicated Raft index `raft_index <= target`.
    RaftIndex(u64),
}

/// Read-only view of one committed redo record with its wire location, flags, and optional header
/// metadata (`S1c` / `S4a` backup shipper inspection).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedoRecordEntry {
    pub lane: usize,
    pub turn: usize,
    pub start_offset: u64,
    pub end_offset: u64,
    pub flags: u8,
    pub meta: CommitMeta,
    pub record: Record,
}

/// Read-only metadata summary of one redo turn file (`File::Redo { lane, turn }`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedoSegmentInfo {
    pub lane: usize,
    pub turn: usize,
    pub byte_len: u64,
    pub valid_bytes: u64,
    pub record_count: usize,
    pub min_ts: Option<u64>,
    pub max_ts: Option<u64>,
    pub min_commit_sec: Option<u64>,
    pub max_commit_sec: Option<u64>,
    pub min_raft_index: Option<u64>,
    pub max_raft_index: Option<u64>,
}

/// Reads the raw bytes of one redo turn file (`File::Redo { lane, turn }`) read-only (`S4a`).
pub fn read_raw_segment(disk: &dyn Disk, lane: usize, turn: usize) -> Result<Vec<u8>> {
    if lane >= disk.lanes() || turn >= 2 {
        return Err(LimboError::InvalidArgument(format!(
            "versioned storage: invalid redo segment lane={lane} turn={turn}"
        )));
    }
    let file = File::Redo { lane, turn };
    let len = usize::try_from(disk.len(file)?).map_err(|_| LimboError::IntegerOverflow)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .map_err(|_| LimboError::OutOfMemory)?;
    bytes.resize(len, 0);
    let n = disk.read_at(file, 0, &mut bytes)?;
    bytes.truncate(n);
    Ok(bytes)
}

/// Read-only metadata inspection of every `(lane, turn)` redo segment currently on `disk` (`S4a`).
pub fn inspect_segments(disk: &dyn Disk) -> Result<Vec<RedoSegmentInfo>> {
    let mut out = Vec::new();
    let lanes = disk.lanes();
    for lane in 0..lanes {
        for turn in 0..2 {
            let file = File::Redo { lane, turn };
            let byte_len = disk.len(file)?;
            if byte_len == 0 {
                out.push(RedoSegmentInfo {
                    lane,
                    turn,
                    byte_len: 0,
                    valid_bytes: 0,
                    record_count: 0,
                    min_ts: None,
                    max_ts: None,
                    min_commit_sec: None,
                    max_commit_sec: None,
                    min_raft_index: None,
                    max_raft_index: None,
                });
                continue;
            }
            let bytes = read_raw_segment(disk, lane, turn)?;
            let spans = decode_spans_flagged(&bytes)?;
            let valid_bytes = spans.last().map_or(Ok(0u64), |(_, end, _)| {
                u64::try_from(*end).map_err(|_| LimboError::IntegerOverflow)
            })?;
            let mut min_ts: Option<u64> = None;
            let mut max_ts: Option<u64> = None;
            let mut min_commit_sec: Option<u64> = None;
            let mut max_commit_sec: Option<u64> = None;
            let mut min_raft_index: Option<u64> = None;
            let mut max_raft_index: Option<u64> = None;
            let mut record_count = 0usize;
            for (record, _, tallied) in &spans {
                if extract_epoch_seal(record)?.is_some() {
                    continue;
                }
                record_count = record_count.saturating_add(1);
                min_ts = Some(min_ts.map_or(record.ts, |m| m.min(record.ts)));
                max_ts = Some(max_ts.map_or(record.ts, |m| m.max(record.ts)));
                if let Some(sec) = tallied.meta.commit_sec {
                    min_commit_sec = Some(min_commit_sec.map_or(sec, |m| m.min(sec)));
                    max_commit_sec = Some(max_commit_sec.map_or(sec, |m| m.max(sec)));
                }
                if let Some(idx) = tallied.meta.raft_index {
                    min_raft_index = Some(min_raft_index.map_or(idx, |m| m.min(idx)));
                    max_raft_index = Some(max_raft_index.map_or(idx, |m| m.max(idx)));
                }
            }
            out.push(RedoSegmentInfo {
                lane,
                turn,
                byte_len,
                valid_bytes,
                record_count,
                min_ts,
                max_ts,
                min_commit_sec,
                max_commit_sec,
                min_raft_index,
                max_raft_index,
            });
        }
    }
    Ok(out)
}

/// Read-only seal-validated iteration of committed non-seal redo records on `disk` with
/// `ts > after_ts` (and `<= through_ts` when specified), sorted in ascending `ts` order with each
/// record's `ts`, `commit_sec`, and `raft_index` (`S1c` / `S4a`).
///
/// Validates complete multi-lane [`Op::EpochSeal`] fences starting from the durable checkpoint
/// floor on `disk` BEFORE filtering `ts > after_ts` so unsealed or partially-sealed parallel
/// epochs are never returned and mid-epoch / post-seal cursors never stall. Returns a typed
/// [`LimboError::InvalidArgument`] gap error when `after_ts` precedes the durable checkpoint and
/// required pre-checkpoint redo turns were already truncated.
pub fn read_committed_records(
    disk: &dyn Disk,
    after_ts: u64,
    through_ts: Option<u64>,
) -> Result<Vec<RedoRecordEntry>> {
    let state = super::durable::durable_checkpoint_state(disk)?;
    if state.cut_pending {
        if through_ts.is_some_and(|limit| limit <= after_ts) || after_ts >= state.checkpoint_ts {
            return Ok(Vec::new());
        }
        return Err(LimboError::InvalidArgument(format!(
            "versioned storage: redo history before checkpoint ts {} already truncated \
             (requested after_ts={after_ts})",
            state.checkpoint_ts
        )));
    }
    read_committed_records_from_floor(disk, state.checkpoint_ts, after_ts, through_ts)
}

/// [`read_committed_records`] using a caller-known durable `checkpoint_ts` floor (O(1) on live
/// [`super::durable::Database`] without re-reading checkpoint journals).
pub(crate) fn read_committed_records_from_floor(
    disk: &dyn Disk,
    checkpoint_ts: u64,
    after_ts: u64,
    through_ts: Option<u64>,
) -> Result<Vec<RedoRecordEntry>> {
    if through_ts.is_some_and(|limit| limit <= after_ts) {
        return Ok(Vec::new());
    }
    let found = read(disk)?;
    let cut = match through_ts {
        Some(limit) => RecoveryCut::CommitTs(limit),
        None => RecoveryCut::All,
    };
    if after_ts >= checkpoint_ts {
        let (_, mut entries) =
            merge_through_entries(found, disk.lanes(), checkpoint_ts, cut, true)?;
        entries.retain(|e| e.record.ts > after_ts);
        return Ok(entries);
    }

    // `after_ts < checkpoint_ts`: validate from the earliest base floor `<= after_ts` needed to
    // verify any `Op::EpochSeal` spanning `after_ts`, and fail closed if pre-checkpoint history
    // covering `(after_ts..=checkpoint_ts]` was already truncated.
    let mut validate_from = after_ts;
    let mut max_ts_on_disk = 0u64;
    loop {
        let mut lowered = validate_from;
        for f in &found {
            for (record, _, _) in &f.records {
                max_ts_on_disk = max_ts_on_disk.max(record.ts);
                if let Some((from_ts, members)) = extract_epoch_seal(record)? {
                    if from_ts < lowered && record.ts > lowered {
                        let needed = if lowered >= members.split_ts {
                            from_ts.max(members.split_ts)
                        } else {
                            from_ts.max(members.floor)
                        };
                        if needed < lowered {
                            lowered = needed;
                        }
                    }
                }
            }
        }
        if lowered == validate_from {
            break;
        }
        validate_from = lowered;
    }
    let (replay, mut entries) =
        merge_through_entries(found, disk.lanes(), validate_from, cut, true)?;
    let required_ts = through_ts.map_or(checkpoint_ts, |limit| checkpoint_ts.min(limit));
    if replay.durable_newest < required_ts
        && (replay.durable_newest <= after_ts || max_ts_on_disk > replay.durable_newest)
    {
        return Err(LimboError::InvalidArgument(format!(
            "versioned storage: redo history before checkpoint ts {checkpoint_ts} already \
             truncated (requested after_ts={after_ts})"
        )));
    }
    entries.retain(|e| e.record.ts > after_ts);
    Ok(entries)
}

/// What recovery replays after a checkpoint, and where each redo file is cut.
pub struct Replay {
    /// The commits after the checkpoint, in timestamp order, with no gap.
    pub records: Vec<Record>,
    /// The last commit replayed (the checkpoint's, with none after it).
    pub newest: u64,
    /// Highest seal-validated durable timestamp found before applying `cut`.
    pub(crate) durable_newest: u64,
    /// `ends[lane][turn]`: where each file's records end once cut after the last it replayed.
    pub ends: Vec<[u64; 2]>,
    /// Richest [`HeaderFormat`] decoded across all kept replayed records.
    pub(super) header_format: Option<HeaderFormat>,
    /// Per-record optional [`CommitMeta`] aligned 1:1 with `records`.
    pub metas: Vec<CommitMeta>,
    /// Per-record on-disk encoded byte lengths aligned 1:1 with `records` (for recovery pacing).
    pub(super) record_bytes: Vec<u64>,
    /// True iff `cut` trimmed at least one validated durable commit or seal past the selected cut.
    pub cut_trimmed: bool,
    /// Highest `commit_sec` observed across all kept replayed records (`0` if none).
    pub max_commit_sec: u64,
    /// Last `(ts, raft_index)` observed across all kept replayed records.
    pub last_raft_index: Option<(u64, u64)>,
}

/// Per-file `(ts, end_offset)` spans captured during Phase 1 of [`merge_through_entries`] so
/// Phase 2 computes exact post-cut truncation offsets even when `FLAG_EPOCH_MEMBER` records appear
/// out of `ts` order within a lane file.
struct FileSpans {
    lane: usize,
    turn: usize,
    spans: Vec<(u64, u64)>,
}

/// Returns `Ok(Some((from_ts, members)))` if `record` is a valid standalone [`Op::EpochSeal`],
/// `Ok(None)` if it contains no seal ops, or `Err(Corrupt)` if a seal op is malformed or mixed
/// with data ops.
fn extract_epoch_seal(record: &Record) -> Result<Option<(u64, EpochMembers)>> {
    let mut found_seal: Option<(u64, EpochMembers)> = None;
    for op in &record.ops {
        if let Op::EpochSeal { from_ts, members } = *op {
            if found_seal.is_some() || record.ops.len() != 1 || from_ts >= record.ts {
                return Err(corrupt("malformed epoch seal redo record"));
            }
            found_seal = Some((from_ts, members));
        }
    }
    Ok(found_seal)
}

/// Whether the records recovery read after checkpoint `t` vouch for `seal` ([`EpochMembers`]):
/// those in `(t, seal_ts)` match `above` when `t >= split_ts`, and those in
/// `(max(floor, t), seal_ts)` match `below` and `above` together when `t < split_ts`. `read` is
/// every non-seal record's `(ts, digest)`, sorted by timestamp. Rejects malformed bounds
/// (`floor > split_ts` or `split_ts >= seal_ts`) and any unvouched prefix gap where
/// `max(from_ts, t) < floor`.
fn seal_holds(read: &[(u64, u64)], seal: (u64, u64, EpochMembers), t: u64) -> bool {
    let (from_ts, seal_ts, vouched) = seal;
    if vouched.floor > vouched.split_ts
        || vouched.split_ts >= seal_ts
        || from_ts.max(t) < vouched.floor
    {
        return false;
    }
    let (floor, want) = if t >= vouched.split_ts {
        (t, Some(vouched.above))
    } else {
        (vouched.floor.max(t), vouched.below.join(vouched.above))
    };
    let Some(want) = want else {
        return false;
    };
    let first = read.partition_point(|&(ts, _)| ts <= floor);
    let mut got = Tally::default();
    for &(_, digest) in read
        .get(first..)
        .unwrap_or_default()
        .iter()
        .take_while(|&&(ts, _)| ts < seal_ts)
    {
        if got.add(digest).is_err() {
            return false;
        }
    }
    got == want
}

/// Recovery classification of a decoded redo record in [`merge`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum MergeRecordKind {
    /// Legacy serial record (`!FLAG_EPOCH_MEMBER`): strict monotonic `ts > prev` per file and
    /// eligible for gap-free `newest + 1` advancement.
    Serial,
    /// Unsorted stripe-level parallel epoch commit (`FLAG_EPOCH_MEMBER`): never bridges
    /// `newest + 1`; committed atomically iff covered by a valid durable [`Op::EpochSeal`].
    EpochMember,
    /// Prefix-completeness [`Op::EpochSeal`] fence.
    Seal,
}

/// The commit-order merge: the lanes' records after checkpoint `t`, by timestamp, advancing across
/// both legacy gap-free commits (`ts == prev + 1`) and sealed parallel epochs (`Op::EpochSeal`),
/// and stopping cleanly at the first unsealed gap or torn tail epoch (`T-T1.3.1`).
///
/// A file's leading records at or below `t` are skipped: the durable checkpoint holds them. The
/// first record at or below `t` after one past `t` ends the file: a turn's appends after `t` are
/// contiguous, so it and everything after it are stale bytes of an older turn, there because a
/// power cut undid a [`Redo::cut`] (which takes no barrier) or dropped the sector a newer record
/// went to. Reading past it could admit an [`Op::EpochSeal`] whose members the dropped sector
/// held. Every record a cut removes is at or below a checkpoint that was durable before the cut,
/// and the durable checkpoint only moves forward.
///
/// Legacy `!FLAG_EPOCH_MEMBER` records must remain strictly ascending per file (`ts > floor`).
/// `FLAG_EPOCH_MEMBER` records may drop `ts` across thread-local stripe boundaries inside an
/// epoch as long as every member satisfies `ts > floor`, has no duplicate `ts`, and—when closed by
/// an [`Op::EpochSeal`] in the same file—lies strictly inside `(from_ts, seal_ts)`. Unsealed
/// `FLAG_EPOCH_MEMBER` tails are discarded atomically and truncated at `ends`.
pub fn merge(found: Vec<Found>, lanes: usize, t: u64) -> Result<Replay> {
    merge_through(found, lanes, t, RecoveryCut::All)
}

/// Seal-aware exact-cut recovery merge (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5):
/// validates complete multi-lane [`Op::EpochSeal`] fences across ALL lanes/turns BEFORE applying
/// `cut` (`CommitTs`, `CommitSec`, or `RaftIndex`), so an unsealed or partially-sealed cross-lane
/// epoch is NEVER admitted while an intact sealed epoch cuts cleanly at any prefix `<= cut`.
pub fn merge_through(found: Vec<Found>, lanes: usize, t: u64, cut: RecoveryCut) -> Result<Replay> {
    let (replay, _) = merge_through_entries(found, lanes, t, cut, false)?;
    Ok(replay)
}

fn merge_through_entries(
    found: Vec<Found>,
    lanes: usize,
    t: u64,
    cut: RecoveryCut,
    collect_entries: bool,
) -> Result<(Replay, Vec<RedoRecordEntry>)> {
    if let RecoveryCut::CommitTs(cut_ts) = cut {
        if cut_ts < t {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: recovery cut ts {cut_ts} precedes checkpoint ts {t}"
            )));
        }
    }
    let mut after: Vec<(u64, MergeRecordKind)> = Vec::new();
    let mut seals: Vec<(u64, u64, EpochMembers)> = Vec::new();
    let mut read: Vec<(u64, u64)> = Vec::new();
    for f in &found {
        let mut floor = 0u64;
        let mut pending_epoch: Vec<u64> = Vec::new();
        let mut pending_epoch_max = 0u64;
        let mut file_seen: FxHashSet<u64> = FxHashSet::default();
        let fresh = f
            .records
            .iter()
            .skip_while(|(r, _, _)| r.ts <= t)
            .take_while(|(r, _, _)| r.ts > t);
        for (record, _, tallied) in fresh {
            let seal_from = extract_epoch_seal(record)?;
            if seal_from.is_none() {
                read.push((record.ts, tallied.digest));
            }
            match (tallied.member, seal_from) {
                (true, Some(_)) => {
                    return Err(corrupt("epoch seal must not carry FLAG_EPOCH_MEMBER"));
                }
                (true, None) => {
                    if record.ts <= floor {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds epoch commit {} at or \
                             before floor {floor}",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    if !file_seen.insert(record.ts) {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds duplicate commit {}",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    pending_epoch_max = pending_epoch_max.max(record.ts);
                    pending_epoch.push(record.ts);
                }
                (false, Some((from_ts, vouched))) => {
                    if record.ts <= floor {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds epoch seal {} after \
                             {floor}",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    if !file_seen.insert(record.ts) {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds duplicate commit {}",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    for &member_ts in &pending_epoch {
                        if member_ts <= from_ts || member_ts >= record.ts {
                            return Err(LimboError::Corrupt(format!(
                                "versioned storage: redo lane {} turn {} holds epoch commit \
                                 {member_ts} outside EpochSeal({from_ts}, {})",
                                f.lane, f.turn, record.ts
                            )));
                        }
                    }
                    for member_ts in pending_epoch.drain(..) {
                        after.push((member_ts, MergeRecordKind::EpochMember));
                    }
                    pending_epoch_max = 0;
                    seals.push((from_ts, record.ts, vouched));
                    after.push((record.ts, MergeRecordKind::Seal));
                    floor = record.ts;
                }
                (false, None) => {
                    if record.ts <= floor {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds commit {} after {floor}",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    if record.ts <= pending_epoch_max {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds serial commit {} out \
                             of order with preceding epoch commits",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    if !file_seen.insert(record.ts) {
                        return Err(LimboError::Corrupt(format!(
                            "versioned storage: redo lane {} turn {} holds duplicate commit {}",
                            f.lane, f.turn, record.ts
                        )));
                    }
                    after.push((record.ts, MergeRecordKind::Serial));
                    floor = record.ts;
                }
            }
        }
        // Any remaining `FLAG_EPOCH_MEMBER` records in `pending_epoch` have no in-file seal: they
        // are recovered iff covered by an `Op::EpochSeal` on another lane/turn, and otherwise
        // discarded atomically (never eligible for legacy `newest + 1` bridging).
        for member_ts in pending_epoch.drain(..) {
            after.push((member_ts, MergeRecordKind::EpochMember));
        }
    }
    after.sort_unstable_by_key(|&(ts, _)| ts);
    // A seal whose members recovery did not read in full (a power cut dropped the sector one
    // went to) bridges nothing: `newest_durable` stops before the members it lost.
    read.sort_unstable_by_key(|&(ts, _)| ts);
    seals.retain(|&seal| seal_holds(&read, seal, t));
    seals.sort_unstable_by_key(|&(from_ts, seal_ts, _)| (from_ts, seal_ts));

    let mut newest_durable = t;
    let mut idx = 0usize;
    let mut admitted = 0usize;
    let mut furthest_seal = t;
    loop {
        let mut progressed = false;
        while let Some(&(from_ts, seal_ts, _)) = seals.get(admitted) {
            if from_ts > newest_durable {
                break;
            }
            furthest_seal = furthest_seal.max(seal_ts);
            admitted = admitted.saturating_add(1);
        }
        if furthest_seal > newest_durable {
            newest_durable = furthest_seal;
            progressed = true;
        }
        while let Some(&(ts, _)) = after.get(idx) {
            if ts > newest_durable {
                break;
            }
            if idx > 0 && after.get(idx.saturating_sub(1)).is_some_and(|p| p.0 == ts) {
                return Err(LimboError::Corrupt(format!(
                    "versioned storage: two redo records of commit {ts}"
                )));
            }
            idx = idx.saturating_add(1);
        }
        if let Some(&(ts, kind)) = after.get(idx) {
            if ts == newest_durable {
                return Err(LimboError::Corrupt(format!(
                    "versioned storage: two redo records of commit {ts}"
                )));
            }
            if kind == MergeRecordKind::Serial && Some(ts) == newest_durable.checked_add(1) {
                newest_durable = ts;
                idx = idx.saturating_add(1);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }

    // Collect the complete seal-validated durable prefix (and each file's record order for exact
    // post-cut `ends` computation) BEFORE applying `cut`.
    let mut durable_ends = vec![[0u64; 2]; lanes];
    let mut file_spans: Vec<FileSpans> = Vec::new();
    let mut durable_entries: Vec<(RedoRecordEntry, Option<HeaderFormat>)> = Vec::new();
    for f in found {
        let mut keep = 0u64;
        let mut saw_unsealed_tail = false;
        let mut spans_in_file: Vec<(u64, u64)> = Vec::new();
        let fresh = f
            .records
            .into_iter()
            .skip_while(|(r, _, _)| r.ts <= t)
            .take_while(|(r, _, _)| r.ts > t);
        for (record, end, tallied) in fresh {
            if record.ts > newest_durable {
                saw_unsealed_tail = true;
                continue;
            }
            if saw_unsealed_tail {
                return Err(LimboError::Corrupt(format!(
                    "versioned storage: redo lane {} turn {} holds commit {} after unsealed tail",
                    f.lane, f.turn, record.ts
                )));
            }
            keep = end;
            spans_in_file.push((record.ts, end));
            if extract_epoch_seal(&record)?.is_none() {
                durable_entries.push((
                    RedoRecordEntry {
                        lane: f.lane,
                        turn: f.turn,
                        start_offset: tallied.start_offset,
                        end_offset: end,
                        flags: tallied.flags,
                        meta: tallied.meta,
                        record,
                    },
                    tallied.header_format,
                ));
            }
        }
        if let Some(e) = durable_ends.get_mut(f.lane).and_then(|e| e.get_mut(f.turn)) {
            *e = keep;
        }
        file_spans.push(FileSpans {
            lane: f.lane,
            turn: f.turn,
            spans: spans_in_file,
        });
    }
    durable_entries.sort_unstable_by_key(|(entry, _)| entry.record.ts);

    // Phase 2: apply the logical cut strictly over the validated durable prefix.
    let mut keep_count = 0usize;
    let mut cut_trimmed = false;
    match cut {
        RecoveryCut::All => {
            keep_count = durable_entries.len();
        }
        RecoveryCut::CommitTs(cut_ts) => {
            for (entry, _) in &durable_entries {
                if entry.record.ts <= cut_ts {
                    keep_count = keep_count.saturating_add(1);
                } else {
                    cut_trimmed = true;
                    break;
                }
            }
            if newest_durable > cut_ts {
                cut_trimmed = true;
            }
        }
        RecoveryCut::CommitSec(target_sec) => {
            for (entry, _) in &durable_entries {
                let Some(sec) = entry.meta.commit_sec else {
                    return Err(LimboError::InvalidArgument(format!(
                        "versioned storage: redo commit {} lacks commit_sec metadata for CommitSec cut",
                        entry.record.ts
                    )));
                };
                if sec <= target_sec {
                    keep_count = keep_count.saturating_add(1);
                } else {
                    cut_trimmed = true;
                    break;
                }
            }
        }
        RecoveryCut::RaftIndex(target_idx) => {
            for (entry, _) in &durable_entries {
                let Some(raft_idx) = entry.meta.raft_index else {
                    return Err(LimboError::InvalidArgument(format!(
                        "versioned storage: redo commit {} lacks raft_index metadata for RaftIndex cut",
                        entry.record.ts
                    )));
                };
                if raft_idx <= target_idx {
                    keep_count = keep_count.saturating_add(1);
                } else {
                    cut_trimmed = true;
                    break;
                }
            }
        }
    }

    durable_entries.truncate(keep_count);
    let newest = if cut_trimmed {
        durable_entries
            .last()
            .map_or(t, |(entry, _)| entry.record.ts)
    } else {
        newest_durable
    };
    let ends = if cut_trimmed {
        let mut cut_ends = vec![[0u64; 2]; lanes];
        for fs in file_spans {
            let mut keep = 0u64;
            for (rec_ts, end) in fs.spans {
                if rec_ts <= newest {
                    keep = keep.max(end);
                }
            }
            if let Some(e) = cut_ends.get_mut(fs.lane).and_then(|e| e.get_mut(fs.turn)) {
                *e = keep;
            }
        }
        cut_ends
    } else {
        durable_ends
    };

    let mut records = if collect_entries {
        Vec::new()
    } else {
        Vec::with_capacity(durable_entries.len())
    };
    let mut metas = if collect_entries {
        Vec::new()
    } else {
        Vec::with_capacity(durable_entries.len())
    };
    let mut record_bytes = if collect_entries {
        Vec::new()
    } else {
        Vec::with_capacity(durable_entries.len())
    };
    let mut entries = if collect_entries {
        Vec::with_capacity(durable_entries.len())
    } else {
        Vec::new()
    };
    let mut header_format = None;
    let mut max_commit_sec = 0u64;
    let mut last_raft_index: Option<(u64, u64)> = None;
    for (entry, fmt) in durable_entries {
        header_format = merge_header_format(header_format, fmt);
        if let Some(sec) = entry.meta.commit_sec {
            max_commit_sec = max_commit_sec.max(sec);
        }
        if let Some(raft_idx) = entry.meta.raft_index {
            last_raft_index = Some((entry.record.ts, raft_idx));
        }
        if collect_entries {
            entries.push(entry);
        } else {
            let rec_len = entry.end_offset.saturating_sub(entry.start_offset).max(1);
            metas.push(entry.meta);
            record_bytes.push(rec_len);
            records.push(entry.record);
        }
    }

    Ok((
        Replay {
            records,
            newest,
            durable_newest: newest_durable,
            ends,
            header_format,
            metas,
            record_bytes,
            cut_trimmed,
            max_commit_sec,
            last_raft_index,
        },
        entries,
    ))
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

    /// A disk whose every sync fails with a typed I/O error.
    struct FailingSync(Simulated);

    const FAILED_SYNC: crate::error::CompletionError =
        crate::error::CompletionError::IOError(std::io::ErrorKind::StorageFull, "sync");

    impl Disk for FailingSync {
        fn lanes(&self) -> usize {
            self.0.lanes()
        }
        fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
            self.0.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            self.0.write_at(file, offset, data)
        }
        fn sync(&self, _file: File) -> Result<()> {
            Err(LimboError::CompletionError(FAILED_SYNC))
        }
        fn len(&self, file: File) -> Result<u64> {
            self.0.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> Result<()> {
            self.0.truncate(file, len)
        }
    }

    /// Do: append a commit and flush it on a disk whose sync fails with an I/O error, then ask
    /// again. Expect: the failed flush and every refusal after it are that I/O error, never an
    /// untyped internal one, so a caller maps a refusal after the poison as the I/O failure it is
    /// (PostgreSQL's `58030`, T-T1.3.1).
    #[test]
    fn every_refusal_after_a_disk_failure_is_that_io_error() {
        let disk = FailingSync(Simulated::new(7, 1).unwrap());
        let redo = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        let lane = redo.lane();
        redo.append(lane, 1, &ops(1)).unwrap();
        for refused in [
            redo.sync(&disk, lane, 1),
            redo.usable(),
            redo.sync(&disk, lane, 1),
        ] {
            match refused {
                Err(LimboError::CompletionError(io)) => assert_eq!(io, FAILED_SYNC),
                other => panic!("expected the disk's I/O error, got {other:?}"),
            }
        }
    }

    /// The timestamps lane `lane`'s file of turn `turn` holds.
    fn held(disk: &dyn Disk, lane: usize, turn: usize) -> Vec<u64> {
        read(disk)
            .unwrap()
            .into_iter()
            .find(|f| f.lane == lane && f.turn == turn)
            .map(|f| f.records.iter().map(|(r, _, _)| r.ts).collect())
            .unwrap_or_default()
    }

    /// Do: append ten commits to one lane, ask for the last durable, then for each of them.
    /// Expect: one flush for all ten, and none for the asks after it (group commit: a flush makes
    /// every commit appended before it durable).
    #[test]
    fn one_flush_makes_every_commit_appended_before_it_durable() {
        let disk = counting(1);
        let redo = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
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
        let redo = Redo::new(vec![[0, 0]; 3], 0, 0, 0).unwrap();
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
        let redo = crate::sync::Arc::new(Redo::new(vec![[0, 0]; 4], 0, 0, 0).unwrap());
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
        assert_eq!(redo.switch(400).unwrap(), 0);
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

    /// Lane 0's turn-0 file rewritten from offset 0 with commits `tss`, over what it held.
    fn overwrite(disk: &dyn Disk, tss: &[u64]) {
        let file = File::Redo { lane: 0, turn: 0 };
        let mut at = 0u64;
        for &ts in tss {
            let r = encode(ts, &ops(1)).unwrap();
            disk.write_sync(file, at, &r).unwrap();
            at += u64::try_from(r.len()).unwrap();
        }
    }

    /// Do: lane 0's turn 0 holds commits 1 to 5 (checkpointed: a power cut undid the cut that
    /// removed them), and the turn's next appends wrote 8 and 9 over its start, or 8 and 10
    /// with 9 lost; merge after checkpoint 7, trim, and merge again. Expect: 8 and 9 replayed (or
    /// 8 alone, 10 past the gap), the file cut after the last replayed, the leftover 3 to 5
    /// skipped and cut, and the same replay after the trim (T-T1.3.1).
    #[test]
    fn t3_records_a_power_cut_brought_back_under_newer_ones_are_skipped() {
        for (fresh, replayed) in [(&[8u64, 9][..], &[8u64, 9][..]), (&[8, 10][..], &[8][..])] {
            let disk = Simulated::new(43, 1).unwrap();
            write(&disk, 0, &[1, 2, 3, 4, 5]);
            overwrite(&disk, fresh);
            assert_eq!(held(&disk, 0, 0), [fresh, &[3, 4, 5]].concat());
            let first = merge(read(&disk).unwrap(), 1, 7).unwrap();
            let tss = |r: &Replay| r.records.iter().map(|r| r.ts).collect::<Vec<_>>();
            assert_eq!(tss(&first), replayed);
            assert_eq!(first.newest, *replayed.last().unwrap());
            let one = u64::try_from(encode(1, &ops(1)).unwrap().len()).unwrap();
            let kept = one * u64::try_from(replayed.len()).unwrap();
            assert_eq!(first.ends, vec![[kept, 0]]);
            trim(&disk, &first.ends).unwrap();
            assert_eq!(held(&disk, 0, 0), replayed);
            let again = merge(read(&disk).unwrap(), 1, 7).unwrap();
            assert_eq!(tss(&again), replayed);
            assert_eq!(again.ends, first.ends);
        }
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

    /// `docs/design/engine.md §16.2`: `Lane` is 128-byte aligned to eliminate false sharing on
    /// both `aarch64` and `x86_64`, and clean lanes skip both `ends` and `pending` mutexes under
    /// all three skip conditions (`durable >= ts`, `last_pushed_ts <= durable`, `dirty_since_ts > ts`).
    #[test]
    fn w4_c2a_lane_alignment_and_zero_mutex_clean_lane_skip() {
        assert_eq!(std::mem::align_of::<Lane>(), 128);
        assert_eq!(std::mem::size_of::<Lane>() % 128, 0);

        let disk = crate::sync::Arc::new(counting(8));
        let redo = crate::sync::Arc::new(Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap());

        // Condition 1 (`durable >= ts`): lane 1 flushed through ts = 1.
        redo.append(LaneId(1), 1, &ops(1)).unwrap();
        redo.sync(&*disk, LaneId(1), 1).unwrap();
        assert_eq!(disk.syncs.load(Ordering::Relaxed), 1);
        assert_eq!(redo.durable(), 1);

        // Push ts = 2 on lane 0, ts = 3 on lane 2 (dirty_since_ts = 3 > 2 -> Condition 3).
        // Lanes 3..8 are untouched (last_pushed_ts == 0 <= durable == 0 -> Condition 2).
        // Lane 1 has last_pushed_ts == 1 <= durable == 1 -> Condition 2, and durable == 1 < 2.
        redo.append(LaneId(0), 2, &ops(2)).unwrap();
        redo.append(LaneId(2), 3, &ops(3)).unwrap();
        assert_eq!(redo.durable(), 1);

        // Hold BOTH `ends` and every stripe `pending` lock on ALL clean lanes (1..8) while
        // another thread syncs ts = 2 on lane 0: any mutex acquisition on lanes 1..8 would deadlock.
        let held_locks: Vec<_> = (1..8)
            .map(|i| {
                let ends = redo.lanes[i].ends.lock();
                let stripes: Vec<_> = redo.lanes[i]
                    .stripes()
                    .iter()
                    .flat_map(|s| s.buckets.iter().map(|b| b.pending.lock()))
                    .collect();
                (ends, stripes)
            })
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let (disk_t, redo_t) = (disk.clone(), redo.clone());
        let handle = std::thread::spawn(move || {
            let res = redo_t.sync(&*disk_t, LaneId(0), 2);
            tx.send(res).unwrap();
        });
        let res = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("clean lanes must skip without acquiring ends or pending mutexes");
        res.unwrap();
        handle.join().unwrap();
        // Also verify zero-mutex skip for `sync_all(2)` and Condition 1 (`durable >= 1` on lane 1
        // and `durable >= 2` on lane 0).
        let (tx2, rx2) = std::sync::mpsc::channel();
        let (disk_t2, redo_t2) = (disk.clone(), redo.clone());
        let handle2 = std::thread::spawn(move || {
            let res = redo_t2.sync_all(&*disk_t2, 2);
            tx2.send(res).unwrap();
        });
        rx2.recv_timeout(std::time::Duration::from_secs(5))
            .expect("sync_all must skip all clean lanes lock-free")
            .unwrap();
        handle2.join().unwrap();
        drop(held_locks);

        // Only lane 0 flushed for ts = 2 (total syncs: 1 from ts=1 + 1 from ts=2 = 2).
        assert_eq!(disk.syncs.load(Ordering::Relaxed), 2);
        assert_eq!(redo.durable(), 2);
        // Condition 1 explicit check: lane 0 holds `durable >= 2` even after pushing ts = 4 to
        // lane 0, while `sync(lane 0, 2)` still skips lane 0 without locking `ends` or `pending`!
        redo.append(LaneId(0), 4, &ops(4)).unwrap();
        let _l0_ends = redo.lanes[0].ends.lock();
        let _l0_stripes: Vec<_> = redo.lanes[0]
            .stripes()
            .iter()
            .flat_map(|s| s.buckets.iter().map(|b| b.pending.lock()))
            .collect();
        let _l2_ends = redo.lanes[2].ends.lock();
        let _l2_stripes: Vec<_> = redo.lanes[2]
            .stripes()
            .iter()
            .flat_map(|s| s.buckets.iter().map(|b| b.pending.lock()))
            .collect();
        let (tx3, rx3) = std::sync::mpsc::channel();
        let (disk_t3, redo_t3) = (disk.clone(), redo.clone());
        let handle3 = std::thread::spawn(move || {
            let res = redo_t3.sync(&*disk_t3, LaneId(0), 2);
            tx3.send(res).unwrap();
        });
        rx3.recv_timeout(std::time::Duration::from_secs(5))
            .expect("Condition 1 (durable >= ts) must skip without mutexes")
            .unwrap();
        handle3.join().unwrap();
        assert_eq!(disk.syncs.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn w4_parallel_stripe_flush_preserves_monotonic_ts_across_boundaries() {
        let disk = Simulated::new(11, 1).unwrap();
        let redo = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        let lane = LaneId(0);
        // Simulate ts=3 arriving after ts=5 on parallel stripes while ts=2 is still in-flight:
        // flushing through ts=2 must NOT write ts=5 ahead of ts=3; then once ts=3 and ts=4
        // complete, the second flush writes [3, 4, 5] in strict ascending order on disk.
        let s2 = redo.begin_in_flight(Some(0), 2);
        let s3 = redo.begin_in_flight(Some(1), 3);
        let encode = |ts: u64| {
            let mut raw = Vec::new();
            let o = ops(u8::try_from(ts).unwrap());
            for op in &o {
                encode_op_into(&mut raw, op).unwrap();
            }
            let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap()).unwrap();
            (raw, frame)
        };
        let (r1, f1) = encode(1);
        redo.push_framed_parallel(redo.ready_framed(lane, 1, &f1, &r1).unwrap(), 0, false)
            .unwrap();
        let (r5, f5) = encode(5);
        redo.push_framed_parallel(redo.ready_framed(lane, 5, &f5, &r5).unwrap(), 0, false)
            .unwrap();
        let (r2, f2) = encode(2);
        redo.push_framed_parallel(redo.ready_framed(lane, 2, &f2, &r2).unwrap(), 0, false)
            .unwrap();
        redo.end_in_flight(s2, 2);
        redo.note_published(2);
        // Flush through ts=2 while ts=3 is still in-flight and ts=5 is already buffered.
        redo.sync_all(&disk, 2).unwrap();
        assert_eq!(redo.durable(), 2);
        assert_eq!(held(&disk, 0, 0), vec![1, 2]);

        let (r4, f4) = encode(4);
        redo.push_framed_parallel(redo.ready_framed(lane, 4, &f4, &r4).unwrap(), 0, false)
            .unwrap();
        let (r3, f3) = encode(3);
        redo.push_framed_parallel(redo.ready_framed(lane, 3, &f3, &r3).unwrap(), 0, false)
            .unwrap();
        redo.end_in_flight(s3, 3);
        redo.note_published(5);
        redo.sync_all(&disk, 5).unwrap();
        assert_eq!(redo.durable(), 5);

        assert_eq!(held(&disk, 0, 0), vec![1, 2, 3, 4, 5]);
        let replay = merge(read(&disk).unwrap(), 1, 0).unwrap();
        let got_ts: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
        assert_eq!(got_ts, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn multilane_sync_with_seal_strictly_caps_pre_seal_flush_below_seal_ts() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(19, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0], [0, 0]], 0, 0, 0).unwrap());
        let encode_epoch = |ts: u64| {
            let mut raw = Vec::new();
            let o = ops(u8::try_from(ts).unwrap());
            for op in &o {
                encode_op_into(&mut raw, op).unwrap();
            }
            let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap())
                .unwrap()
                .with_epoch_member();
            (raw, frame)
        };
        let (r2, f2) = encode_epoch(2);
        let (r3, f3) = encode_epoch(3);
        let (r5, f5) = encode_epoch(5);
        redo.push_framed_parallel(redo.ready_framed(LaneId(0), 2, &f2, &r2).unwrap(), 0, true)
            .unwrap();
        redo.push_framed_parallel(redo.ready_framed(LaneId(1), 3, &f3, &r3).unwrap(), 0, true)
            .unwrap();
        // `seal_for_durable_flush` reserves `EpochSeal(0, 4)` and flips the parity under
        // `publish_gate.write()`, before any commit past 4 is stamped.
        let _ = redo.flip_epoch_parity(4);
        // Commit 5 is already buffered on lane 0 past `seal_ts = 4` (and advertised in `appended`).
        redo.push_framed_parallel(redo.ready_framed(LaneId(0), 5, &f5, &r5).unwrap(), 0, true)
            .unwrap();
        redo.note_published(5);

        // Pre-seal multi-lane flush MUST NOT flush commit 5 onto lane 0 before `EpochSeal(0, 4)`.
        redo.sync_all_arc_with_seal(&disk, 4, Some((0, 4))).unwrap();
        assert_eq!(held(&*disk, 0, 0), vec![2, 4]);
        assert_eq!(held(&*disk, 1, 0), vec![3]);

        let replay = merge(read(&*disk).unwrap(), 2, 0).unwrap();
        assert_eq!(replay.newest, 4);
        let got_ts: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
        assert_eq!(got_ts, vec![2, 3]);
    }

    #[test]
    fn epoch_parity_double_buffer_flushes_closed_epoch_without_locking_active_parity() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(29, 1).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0]], 0, 0, 0).unwrap());
        let encode_epoch = |ts: u64| {
            let o = ops(u8::try_from(ts).unwrap());
            let mut raw = Vec::new();
            for op in &o {
                encode_op_into(&mut raw, op).unwrap();
            }
            let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap())
                .unwrap()
                .with_epoch_member();
            (raw, frame)
        };
        let p0 = redo.current_parity();
        let (r2, f2) = encode_epoch(2);
        let (r3, f3) = encode_epoch(3);
        redo.push_framed_parallel_parity(redo.ready_framed(LaneId(0), 2, &f2, &r2).unwrap(), 0, p0)
            .unwrap();
        redo.push_framed_parallel_parity(redo.ready_framed(LaneId(0), 3, &f3, &r3).unwrap(), 0, p0)
            .unwrap();

        // Simulate `seal_for_durable_flush` flipping parity before releasing `publish_gate.write()`.
        let closed = redo.flip_epoch_parity(4);
        assert_eq!(closed, p0);
        let p1 = redo.current_parity();
        assert_ne!(p0, p1);

        // Concurrent next-epoch writers append to `p1` with `ts > seal_ts (4)`.
        let (r6, f6) = encode_epoch(6);
        redo.push_framed_parallel_parity(redo.ready_framed(LaneId(0), 6, &f6, &r6).unwrap(), 0, p1)
            .unwrap();

        // Hold EVERY stripe mutex on the active parity `p1`: flushing the closed epoch + seal at
        // `ts = 4` MUST NEVER touch `p1`'s mutexes (zero writer contention / zero tail copy).
        let active_locks: Vec<_> = redo.lanes[0]
            .stripes()
            .iter()
            .map(|s| s.buckets[p1].pending.lock())
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let (disk_t, redo_t) = (disk.clone(), redo.clone());
        let handle = std::thread::spawn(move || {
            let res = redo_t.sync_all_arc_with_seal(&disk_t, 4, Some((0, 4)));
            tx.send(res).unwrap();
        });
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .expect("flushing closed parity must never lock active parity buckets")
            .unwrap();
        handle.join().unwrap();
        drop(active_locks);

        assert_eq!(held(&*disk, 0, 0), vec![2, 3, 4]);
        let replay = merge(read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay.newest, 4);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![2, 3]
        );

        // Subsequent flush drains `p1` cleanly and seals at `ts = 7`.
        let _ = redo.flip_epoch_parity(7);
        redo.sync_all_arc_with_seal(&disk, 7, Some((4, 7))).unwrap();
        assert_eq!(held(&*disk, 0, 0), vec![2, 3, 4, 6, 7]);
        let replay2 = merge(read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay2.newest, 7);
        assert_eq!(
            replay2.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![2, 3, 6]
        );
    }

    /// One `Put` of key `k` on tree 0 whose encoded record at `ts` is exactly `len` bytes.
    fn record_of_len(ts: u64, len: usize) -> (Vec<u8>, Vec<Op>) {
        let base = encode(
            ts,
            &[Op::Put {
                tree: 0,
                key: b"k".to_vec(),
                value: Vec::new(),
            }],
        )
        .unwrap()
        .len();
        let ops = vec![Op::Put {
            tree: 0,
            key: b"k".to_vec(),
            value: vec![b'n'; len - base],
        }];
        let bytes = encode(ts, &ops).unwrap();
        assert_eq!(bytes.len(), len);
        (bytes, ops)
    }

    /// Do: lane 0's turn 0 holds a stale record whose value spells `"RICARDO"`, and the turn's
    /// next append writes a record of exactly the length that ends where the stale `b"ARDO"`
    /// begins, without a truncate. Expect: `read` recovers the new record alone, never
    /// `Corrupt` (`T-T1.3.1`: stale bytes past a record are a torn tail, not the retired format).
    #[test]
    fn p1_stale_ardo_bytes_after_a_record_are_a_torn_tail() {
        let disk = Simulated::new(47, 1).unwrap();
        let file = File::Redo { lane: 0, turn: 0 };
        let stale = encode(
            3,
            &[Op::Put {
                tree: 0,
                key: b"k".to_vec(),
                value: [vec![b'x'; 100], b"RICARDO".to_vec()].concat(),
            }],
        )
        .unwrap();
        let k = stale.windows(4).position(|w| w == b"ARDO").unwrap();
        disk.write_sync(file, 0, &stale).unwrap();
        let (fresh, fresh_ops) = record_of_len(9, k);
        disk.write_sync(file, 0, &fresh).unwrap();
        let found = read(&disk).unwrap();
        let lane0 = found.iter().find(|f| f.lane == 0 && f.turn == 0).unwrap();
        let got: Vec<&Record> = lane0.records.iter().map(|(r, _, _)| r).collect();
        assert_eq!(
            got,
            vec![&Record {
                ts: 9,
                ops: fresh_ops
            }]
        );
    }

    /// Do: lane 0's turn 0 holds a stale `b'O'` at byte 512; the turn's next append writes a
    /// 509-byte record and a second one, and a power cut keeps only the first sector, so bytes
    /// 509..513 read `b"ARD"` + the stale `b'O'`. Expect: `read` recovers the first record alone,
    /// never `Corrupt`.
    #[test]
    fn p1_a_torn_magic_over_a_stale_o_is_a_torn_tail() {
        let disk = Simulated::new(53, 1).unwrap();
        let file = File::Redo { lane: 0, turn: 0 };
        let mut stale = vec![0u8; 1024];
        stale[512] = b'O';
        disk.write_sync(file, 0, &stale).unwrap();
        let (first, first_ops) = record_of_len(5, 509);
        let second = encode(6, &ops(6)).unwrap();
        let both = [first, second].concat();
        disk.write_sync(file, 0, &both[..512]).unwrap();
        let found = read(&disk).unwrap();
        let lane0 = found.iter().find(|f| f.lane == 0 && f.turn == 0).unwrap();
        let got: Vec<&Record> = lane0.records.iter().map(|(r, _, _)| r).collect();
        assert_eq!(
            got,
            vec![&Record {
                ts: 5,
                ops: first_ops
            }]
        );
    }

    /// Do: after checkpoint 7, lane 0's turn 0 holds epoch member 8 (bytes `0..512`), then a
    /// stale checkpointed commit 3 where member 9 was dropped (`512..1024`), then
    /// `EpochSeal(7, 11)` (`1024..1086`); merge after 7. Expect: the merge stops at the stale
    /// record, so the seal is never admitted: nothing replayed, `newest` stays 7 and the file is
    /// cut to nothing (`T-T1.3.1`).
    #[test]
    fn p1_a_stale_record_after_a_fresh_one_ends_the_file_before_a_seal() {
        let disk = Simulated::new(59, 1).unwrap();
        let file = File::Redo { lane: 0, turn: 0 };
        let (_, member8_ops) = record_of_len(8, 512);
        let member8 = encode_epoch_member(8, &member8_ops).unwrap();
        assert_eq!(member8.len(), 512);
        let member9 = encode_epoch_member(9, &ops(9)).unwrap();
        let (stale3, _) = record_of_len(3, 512);
        let members = EpochMembers {
            above: tally([member8.as_slice(), member9.as_slice()]).unwrap(),
            ..EpochMembers::default()
        };
        let seal = encode(
            11,
            &[Op::EpochSeal {
                from_ts: 7,
                members,
            }],
        )
        .unwrap();
        let bytes = [member8, stale3, seal].concat();
        disk.write_sync(file, 0, &bytes).unwrap();
        assert_eq!(held(&disk, 0, 0), vec![8, 3, 11]);
        let replay = merge(read(&disk).unwrap(), 1, 7).unwrap();
        assert_eq!(replay.newest, 7);
        assert!(replay.records.is_empty());
        assert_eq!(replay.ends, vec![[0, 0]]);
    }

    fn member(ts: u64) -> Vec<u8> {
        encode_epoch_member(ts, &ops(u8::try_from(ts).unwrap())).unwrap()
    }

    fn seal(from_ts: u64, seal_ts: u64, floor: u64, records: &[&Vec<u8>]) -> Vec<u8> {
        let members = EpochMembers {
            floor,
            split_ts: floor,
            below: Tally::default(),
            above: tally(records.iter().map(|m| m.as_slice())).unwrap(),
        };
        encode(seal_ts, &[Op::EpochSeal { from_ts, members }]).unwrap()
    }

    /// Do: after checkpoint 7, a power cut reorders sectors so lane 0's turn 0 holds a stale
    /// checkpointed commit 3 where member 9 went (bytes `0..512`), then member 10, then
    /// `EpochSeal(7, 11)` vouching for members 9 and 10; merge after 7. Expect: the seal is
    /// refused, as member 9 is missing: `newest` stays 7, nothing is replayed and the file is cut
    /// to nothing (`T-T1.3.1`).
    #[test]
    fn p1_a_seal_missing_a_member_at_offset_zero_bridges_nothing() {
        let disk = Simulated::new(61, 1).unwrap();
        let file = File::Redo { lane: 0, turn: 0 };
        let (stale3, _) = record_of_len(3, 512);
        let (m9, m10) = (member(9), member(10));
        let bytes = [stale3, m10.clone(), seal(7, 11, 0, &[&m9, &m10])].concat();
        disk.write_sync(file, 0, &bytes).unwrap();
        assert_eq!(held(&disk, 0, 0), vec![3, 10, 11]);
        let replay = merge(read(&disk).unwrap(), 1, 7).unwrap();
        assert_eq!(replay.newest, 7);
        assert!(replay.records.is_empty());
        assert_eq!(replay.ends, vec![[0, 0]]);
    }

    /// Do: a parallel epoch after checkpoint 7 striped over two lanes with timestamp gaps
    /// (lane 0: members 9 and 13; lane 1: member 12; no 10 or 11), sealed by `EpochSeal(7, 14)`
    /// on lane 0 vouching for all three, then serial commit 15; merge after 7. Expect: the seal
    /// holds: `newest` is 15 and members 9, 12, 13 and commit 15 replay (`T-T1.3.1`).
    #[test]
    fn p1_a_seal_over_striped_members_with_gaps_bridges_them() {
        let disk = Simulated::new(67, 2).unwrap();
        let (m9, m12, m13) = (member(9), member(12), member(13));
        let lane0 = [
            m9.clone(),
            m13.clone(),
            seal(7, 14, 0, &[&m9, &m12, &m13]),
            encode(15, &ops(15)).unwrap(),
        ]
        .concat();
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &lane0)
            .unwrap();
        disk.write_sync(File::Redo { lane: 1, turn: 0 }, 0, &m12)
            .unwrap();
        let replay = merge(read(&disk).unwrap(), 2, 7).unwrap();
        assert_eq!(replay.newest, 15);
        let got: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
        assert_eq!(got, vec![9, 12, 13, 15]);
    }

    /// Do: members 9 (lane 0) and 12 (lane 1) appended, a checkpoint at 12 switches turns, member
    /// 15 appended (lane 0), then the seal flushes as `EpochSeal(7, 16)`; merge after 12 and,
    /// as if that checkpoint never became durable, after 7. Expect: both admit the seal
    /// (`newest` 16). With member 12 or member 9 dropped by a power cut, merge after 7 refuses it
    /// (`newest` 7), as nothing durable holds them, while merge after 12 admits it: the checkpoint
    /// holds them. With a stale checkpointed record where member 15 went, merge after 12 refuses
    /// it (`newest` 12) (`T-T1.3.1`).
    #[test]
    fn p1_a_seal_vouches_only_for_members_past_a_checkpoint_inside_it() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(71, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0], [0, 0]], 0, 0, 0).unwrap());
        let push = |lane: usize, ts: u64, turn: usize| {
            let o = ops(u8::try_from(ts).unwrap());
            let mut raw = Vec::new();
            for op in &o {
                encode_op_into(&mut raw, op).unwrap();
            }
            let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap())
                .unwrap()
                .with_epoch_member();
            let ready = redo.ready_framed(LaneId(lane), ts, &frame, &raw).unwrap();
            redo.push_framed_parallel(ready, turn, true).unwrap();
        };
        push(0, 9, 0);
        push(1, 12, 0);
        redo.sync_all(&*disk, 12).unwrap();
        assert_eq!(redo.switch(12).unwrap(), 0);
        push(0, 15, 1);
        let _ = redo.flip_epoch_parity(16);
        redo.sync_all_arc_with_seal(&disk, 16, Some((7, 16)))
            .unwrap();
        assert_eq!(held(&*disk, 0, 1), vec![15, 16]);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 12).unwrap().newest, 16);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 7).unwrap().newest, 16);

        let lane1 = File::Redo { lane: 1, turn: 0 };
        let mut m12 = vec![0u8; usize::try_from(disk.len(lane1).unwrap()).unwrap()];
        disk.read_at(lane1, 0, &mut m12).unwrap();
        drop_first_record(&*disk, lane1, m12.len());
        assert_eq!(merge(read(&*disk).unwrap(), 2, 7).unwrap().newest, 7);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 12).unwrap().newest, 16);
        disk.write_sync(lane1, 0, &m12).unwrap();
        let lane0 = File::Redo { lane: 0, turn: 0 };
        let m9_len = usize::try_from(disk.len(lane0).unwrap()).unwrap();
        drop_first_record(&*disk, lane0, m9_len);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 7).unwrap().newest, 7);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 12).unwrap().newest, 16);

        let turn1 = File::Redo { lane: 0, turn: 1 };
        let m15_len = usize::try_from(disk.len(turn1).unwrap()).unwrap() - EPOCH_SEAL_RECORD_LEN;
        let (stale3, _) = record_of_len(3, m15_len);
        disk.write_sync(turn1, 0, &stale3).unwrap();
        assert_eq!(held(&*disk, 0, 1), vec![3, 16]);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 12).unwrap().newest, 12);
    }

    /// Do: a valid `MAGIC_V2` record, then a genuine retired v1 record (`b"ARDO"`, its body length
    /// and the XXH3 of its body, then the body) at offset > 0. Expect: decoding fails closed with
    /// `Corrupt`, as the file mixes formats rather than ending in a torn tail
    /// (`docs/design/engine.md` §16.1).
    #[test]
    fn p1_an_authenticated_retired_v1_record_past_a_record_is_corrupt() {
        let body = b"a retired v1 body".as_slice();
        let mut v1 = Vec::new();
        v1.extend_from_slice(&0x4f44_5241u32.to_le_bytes());
        v1.extend_from_slice(&u32::try_from(body.len()).unwrap().to_le_bytes());
        v1.extend_from_slice(&twox_hash::XxHash3_64::oneshot(body).to_le_bytes());
        v1.extend_from_slice(body);
        let bytes = [encode(5, &ops(5)).unwrap(), v1].concat();
        assert!(matches!(decode_spans(&bytes), Err(LimboError::Corrupt(_))));
    }

    fn parallel(redo: &Redo, lane: usize, ts: u64, turn: usize) {
        let o = ops(u8::try_from(ts).unwrap());
        let mut raw = Vec::new();
        for op in &o {
            encode_op_into(&mut raw, op).unwrap();
        }
        let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap())
            .unwrap()
            .with_epoch_member();
        let ready = redo.ready_framed(LaneId(lane), ts, &frame, &raw).unwrap();
        redo.push_framed_parallel(ready, turn, true).unwrap();
    }

    /// Overwrites the record at offset 0 of `file` with a stale checkpointed commit 1 of the same
    /// length: the sector the record went to was dropped by a power cut that reordered sectors.
    fn drop_first_record(disk: &dyn Disk, file: File, len: usize) {
        let (stale, _) = record_of_len(1, len);
        disk.write_sync(file, 0, &stale).unwrap();
    }

    /// Do: members 8 and 9 (lane 1), then serial commit 10 (lane 0, no `FLAG_EPOCH_MEMBER`)
    /// appended while the epoch from 7 is unsealed, then the seal flushes as `EpochSeal(7, 11)`;
    /// a power cut drops serial commit 10's sector (offset 0 of lane 0's file); merge after 7.
    /// Expect: the seal vouches for serial commit 10 too, so it is refused: `newest` stays 7 and
    /// nothing is replayed. Intact, the seal holds and 8, 9 and 10 replay (`T-T1.3.1`).
    #[test]
    fn p1_a_seal_refuses_a_lost_serial_commit_inside_it() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(73, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0], [0, 0]], 0, 0, 0).unwrap());
        parallel(&redo, 1, 8, 0);
        parallel(&redo, 1, 9, 0);
        redo.append(LaneId(0), 10, &ops(10)).unwrap();
        let _ = redo.flip_epoch_parity(11);
        redo.sync_all_arc_with_seal(&disk, 11, Some((7, 11)))
            .unwrap();
        assert_eq!(held(&*disk, 0, 0), vec![10, 11]);
        let intact = merge(read(&*disk).unwrap(), 2, 7).unwrap();
        assert_eq!(intact.newest, 11);
        let got: Vec<u64> = intact.records.iter().map(|r| r.ts).collect();
        assert_eq!(got, vec![8, 9, 10]);

        let lane0 = File::Redo { lane: 0, turn: 0 };
        let s10_len = usize::try_from(disk.len(lane0).unwrap()).unwrap() - EPOCH_SEAL_RECORD_LEN;
        drop_first_record(&*disk, lane0, s10_len);
        assert_eq!(held(&*disk, 0, 0), vec![1, 11]);
        let replay = merge(read(&*disk).unwrap(), 2, 7).unwrap();
        assert_eq!(replay.newest, 7);
        assert!(replay.records.is_empty());
    }

    /// Do: after checkpoint 1, serial commit 2 and member 3 (lane 1), member 4 (lane 0), then a
    /// checkpoint at 4 switches turns and is refused (never durable), then the seal flushes as
    /// `EpochSeal(2, 5)`; a power cut drops member 4's sector; merge after 1. Expect: the seal
    /// still vouches for member 4, as no checkpoint holds it: it is refused and `newest` is 2.
    /// Intact, it holds and `newest` is 5 (`T-T1.3.1`).
    #[test]
    fn p1_a_refused_checkpoint_leaves_its_members_vouched_for() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(79, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0], [0, 0]], 0, 0, 0).unwrap());
        redo.append(LaneId(1), 2, &ops(2)).unwrap();
        parallel(&redo, 1, 3, 0);
        parallel(&redo, 0, 4, 0);
        assert_eq!(redo.switch(4).unwrap(), 0);
        let _ = redo.flip_epoch_parity(5);
        redo.sync_all_arc_with_seal(&disk, 5, Some((2, 5))).unwrap();
        assert_eq!(held(&*disk, 0, 0), vec![4]);
        assert_eq!(held(&*disk, 0, 1), vec![5]);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 1).unwrap().newest, 5);

        let lane0 = File::Redo { lane: 0, turn: 0 };
        let m4_len = usize::try_from(disk.len(lane0).unwrap()).unwrap();
        drop_first_record(&*disk, lane0, m4_len);
        let replay = merge(read(&*disk).unwrap(), 2, 1).unwrap();
        assert_eq!(replay.newest, 2);
        let got: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
        assert_eq!(got, vec![2]);
    }

    /// Do: members 8 and 9 (lane 1), a checkpoint at 9 switches turns and becomes durable, member
    /// 10 (lane 0), a checkpoint at 11 switches back and is refused, member 12 (lane 1), then the
    /// seal flushes as `EpochSeal(7, 13)`; merge after 9 (the durable checkpoint). Expect: intact,
    /// the seal holds (`newest` 13); with member 10's sector dropped it is refused and `newest`
    /// stays 9 (`T-T1.3.1`).
    #[test]
    fn p1_a_refused_checkpoint_after_a_durable_one_leaves_its_members_vouched_for() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(83, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0], [0, 0]], 0, 0, 0).unwrap());
        parallel(&redo, 1, 8, 0);
        parallel(&redo, 1, 9, 0);
        assert_eq!(redo.switch(9).unwrap(), 0);
        redo.held_by_checkpoint(9);
        parallel(&redo, 0, 10, 1);
        assert_eq!(redo.switch(11).unwrap(), 0);
        parallel(&redo, 1, 12, 1);
        let _ = redo.flip_epoch_parity(13);
        redo.sync_all_arc_with_seal(&disk, 13, Some((7, 13)))
            .unwrap();
        assert_eq!(held(&*disk, 0, 1), vec![10, 13]);
        assert_eq!(merge(read(&*disk).unwrap(), 2, 9).unwrap().newest, 13);

        let lane0 = File::Redo { lane: 0, turn: 1 };
        let m10_len = usize::try_from(disk.len(lane0).unwrap()).unwrap() - EPOCH_SEAL_RECORD_LEN;
        drop_first_record(&*disk, lane0, m10_len);
        let replay = merge(read(&*disk).unwrap(), 2, 9).unwrap();
        assert_eq!(replay.newest, 9);
        assert!(replay.records.is_empty());
    }

    /// Do: open a fresh 8-lane `Redo` log and call `bound_logged_lag` before any write
    /// (`BUG-CP25-3a`).
    /// Expect: zero stripes and zero `reusable_stripes` capacity allocated on idle lanes, while
    /// `fold_bytes` still divides by the full configured bucket count (`lanes * stripes * 2`).
    #[test]
    fn cp25_3a_lazy_reusable_stripes_and_bound_logged_lag_before_init() {
        let redo = Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap();
        assert_eq!(redo.allocated_stripe_lanes(), 0);
        for lane in &redo.lanes {
            assert_eq!(
                lane.ends.lock().reusable_stripes.capacity(),
                0,
                "idle lane must not pre-allocate reusable_stripes capacity"
            );
        }
        let threshold = 1_000_000u64;
        redo.bound_logged_lag(threshold);
        assert_eq!(
            redo.allocated_stripe_lanes(),
            0,
            "bound_logged_lag must not allocate lane stripes"
        );
        let expected_buckets = (8 * contention_shard_count() * 2).max(1) as u64;
        assert_eq!(
            redo.fold_bytes.load(Ordering::Relaxed),
            (threshold / expected_buckets).max(1)
        );
    }

    /// Do: open a fresh 8-lane `Redo`, run idle durable/logged/sync_all/switch/cut, write one
    /// lane, then race 16 threads on a `Barrier` into a previously uninitialized lane and replay
    /// from disk (`BUG-CP25-3a`, `REV-CP25-FIX-2-CLAUDE` P5).
    /// Expect: zero stripe arrays allocated during idle ops, exactly 1 lane allocated after
    /// single-lane write or 16-thread concurrent first-write race, and all 16 commits replay.
    #[test]
    fn cp25_3a_lazy_stripes_zero_idle_allocation_and_concurrent_first_write_race() {
        {
            let disk = Simulated::new(41, 8).unwrap();
            let redo = Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap();
            assert_eq!(redo.allocated_stripe_lanes(), 0);
            assert_eq!(redo.durable(), 0);
            assert_eq!(redo.logged(), 0);
            redo.sync_all(&disk, 0).unwrap();
            let switched = redo.switch(0).unwrap();
            redo.cut(&disk, switched, 0).unwrap();
            assert_eq!(
                redo.allocated_stripe_lanes(),
                0,
                "idle durable/logged/sync/switch/cut must not allocate lane stripes"
            );

            let lanes: Vec<LaneId> = (0..8).map(|_| redo.lane()).collect();
            redo.append(lanes[3], 1, &ops(1)).unwrap();
            assert_eq!(
                redo.allocated_stripe_lanes(),
                1,
                "writing lane 3 must initialize only lane 3"
            );
            redo.sync(&disk, lanes[3], 1).unwrap();
            assert_eq!(redo.durable(), 1);
            assert_eq!(
                redo.allocated_stripe_lanes(),
                1,
                "flushing lane 3 must leave all other 7 idle lanes unallocated"
            );
        }

        {
            const THREADS: usize = 16;
            let disk = std::sync::Arc::new(Simulated::new(43, 8).unwrap());
            let redo = std::sync::Arc::new(Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap());
            assert_eq!(redo.allocated_stripe_lanes(), 0);

            let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
            let lanes: Vec<LaneId> = (0..8).map(|_| redo.lane()).collect();
            let target_lane = lanes[4];
            let handles: Vec<_> = (0..THREADS)
                .map(|i| {
                    let redo = redo.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        let ts = u64::try_from(i + 1).unwrap();
                        let tag = u8::try_from(i + 1).unwrap();
                        barrier.wait();
                        redo.append(target_lane, ts, &ops(tag)).unwrap();
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
            assert_eq!(
                redo.allocated_stripe_lanes(),
                1,
                "16 concurrent first writers to lane 4 must initialize only lane 4"
            );
            redo.sync_all(&*disk, u64::try_from(THREADS).unwrap())
                .unwrap();
            assert_eq!(redo.durable(), u64::try_from(THREADS).unwrap());
            assert_eq!(redo.allocated_stripe_lanes(), 1);

            let replay = merge(read(&*disk).unwrap(), 8, 0).unwrap();
            assert_eq!(replay.newest, u64::try_from(THREADS).unwrap());
            let got_ts: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
            let want_ts: Vec<u64> = (1..=u64::try_from(THREADS).unwrap()).collect();
            assert_eq!(got_ts, want_ts);
        }
    }

    /// Do: exercise `compute_epoch_deadline_ns`, `parallel_commit_sec_locked`,
    /// `seed_committed_commit_sec`, `observe_causal_sec_exclusive`,
    /// `set_commit_sec_clock_exclusive`, `capture_commit_sec_exclusive`, and
    /// `refresh_parallel_epoch_sec_wall_exclusive` across all transitions (`AC-T1.12.4`).
    /// Expect: guardband prevents arming past rollover (`deadline == 0` inside guardband or when
    /// OS tick resolution is unknown), expired/disarmed deadlines fall back to exact
    /// `system_unix_sec()` under `publish_gate.read()` without premature `NeedExclusive` storms,
    /// stale epochs force `NeedExclusive`, flushes always re-sample wall time without skipping,
    /// and custom clocks are never polluted with real wall time.
    #[test]
    fn parallel_commit_sec_coarse_deadline_transitions() {
        use super::super::io_ring::coarse_clock::{self, CoarseDeadlineBasis};

        // Pure guardband arithmetic + fail-closed checks for raw monotonic clocks (macOS).
        let mono = |coarse_now_ns, lag_bound_ns| CoarseDeadlineBasis {
            coarse_now_ns,
            lag_bound_ns,
            tracks_wall_clock: false,
        };
        assert_eq!(
            compute_epoch_deadline_ns(mono(0, 10_000_000), 1_700_000_000, 123),
            0
        );
        assert_eq!(
            compute_epoch_deadline_ns(mono(10_000, 0), 1_700_000_000, 0),
            0
        );
        // At subsec=0 with 10ms lag bound: RFC 5905 500 ppm slew adds 500_000 ns -> 10.5ms guard.
        assert_eq!(
            compute_epoch_deadline_ns(mono(10_000, 10_000_000), 1_700_000_000, 0),
            10_000 + NS_PER_SEC - 10_500_000
        );
        // Arming inside or at the end-of-second guardband must return 0 (exact check).
        assert_eq!(
            compute_epoch_deadline_ns(mono(10_000, 10_000_000), 1_700_000_000, NS_PER_SEC - 1),
            0
        );
        assert_eq!(
            compute_epoch_deadline_ns(
                mono(10_000, 10_000_000),
                1_700_000_000,
                NS_PER_SEC - 10_000_000
            ),
            0
        );
        assert_eq!(
            compute_epoch_deadline_ns(mono(10_000, 10_000_000), 1_700_000_000, NS_PER_SEC),
            0
        );
        assert_eq!(
            compute_epoch_deadline_ns(mono(u64::MAX, 10_000_000), 1_700_000_000, 0),
            0
        );

        // Pure guardband arithmetic + fail-closed checks for coarse wall clocks (Linux/Windows).
        let wall_sec = 1_700_000_000u64;
        let wall_ns = wall_sec * NS_PER_SEC;
        let wall = |coarse_now_ns, lag_bound_ns| CoarseDeadlineBasis {
            coarse_now_ns,
            lag_bound_ns,
            tracks_wall_clock: true,
        };
        assert_eq!(
            compute_epoch_deadline_ns(wall(wall_ns, 4_000_000), wall_sec, 0),
            (wall_sec + 1) * NS_PER_SEC - 4_000_000
        );
        // Inside wall guardband -> 0.
        assert_eq!(
            compute_epoch_deadline_ns(wall(wall_ns, 4_000_000), wall_sec, NS_PER_SEC - 4_000_000),
            0
        );
        assert_eq!(
            compute_epoch_deadline_ns(wall(wall_ns, 4_000_000), wall_sec, NS_PER_SEC - 1),
            0
        );
        // Coarse wall clock already at/past guardbanded deadline -> 0.
        assert_eq!(
            compute_epoch_deadline_ns(
                wall((wall_sec + 1) * NS_PER_SEC - 4_000_000, 4_000_000),
                wall_sec,
                0
            ),
            0
        );
        assert_eq!(
            compute_epoch_deadline_ns(wall(wall_ns, 4_000_000), u64::MAX, 0),
            0
        );

        // Ensure we are well outside the end-of-second guardband before asserting non-zero
        // armed deadlines on the live system clock (eliminates boundary-timing flakes).
        let wait_outside_guardband = || loop {
            let (_, subsec_ns) = system_unix_sec_and_subsec_ns();
            if subsec_ns < 800_000_000 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        };

        // Disabled -> enable (epoch == 0) -> past epoch forces NeedExclusive -> future epoch
        // stays parallel via exact fallback when disarmed, and arms deadline on capture/refresh.
        let r1 = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        assert_eq!(r1.parallel_commit_sec_locked(), ParallelCommitSec::Disabled);
        r1.enable_commit_sec_clock_exclusive();
        assert_eq!(
            r1.parallel_commit_sec_locked(),
            ParallelCommitSec::NeedExclusive
        );
        let wall_now = system_unix_sec();
        let past_sec = wall_now.saturating_sub(5).max(1);
        r1.seed_committed_commit_sec(past_sec);
        assert_eq!(
            r1.parallel_commit_sec_locked(),
            ParallelCommitSec::NeedExclusive,
            "stale seeded epoch (< wall_now) must force NeedExclusive"
        );

        let future_sec = wall_now.saturating_add(3_600);
        r1.seed_committed_commit_sec(future_sec);
        assert_eq!(
            r1.parallel_commit_sec_locked(),
            ParallelCommitSec::Stamp(future_sec),
            "fresh epoch (>= wall_now) with disarmed deadline must stay parallel via exact check"
        );

        wait_outside_guardband();
        assert_eq!(r1.capture_commit_sec_exclusive(), Some(future_sec));
        assert_eq!(r1.parallel_epoch_sec(), future_sec);
        let armed = r1.commit_sec.deadline_approx_ns.load(Ordering::Acquire);
        if coarse_clock::sample_deadline_basis().is_some() {
            assert!(armed > 0, "capture_commit_sec_exclusive must arm deadline");
            assert_eq!(
                r1.parallel_commit_sec_locked(),
                ParallelCommitSec::Stamp(future_sec)
            );
            // Expiring the coarse deadline falls back to exact check without NeedExclusive storm
            // while epoch_sec >= wall_now.
            r1.commit_sec.deadline_approx_ns.store(1, Ordering::Release);
            assert_eq!(
                r1.parallel_commit_sec_locked(),
                ParallelCommitSec::Stamp(future_sec)
            );
            wait_outside_guardband();
            r1.refresh_parallel_epoch_sec_wall_exclusive();
            let rearmed = r1.commit_sec.deadline_approx_ns.load(Ordering::Acquire);
            assert!(
                rearmed > 1,
                "refresh must re-arm expired deadline even when wall_sec < future_sec"
            );
            // Setting a far-future synthetic deadline proves refresh never fast-skips wall sampling.
            r1.commit_sec
                .deadline_approx_ns
                .store(u64::MAX, Ordering::Release);
            wait_outside_guardband();
            r1.refresh_parallel_epoch_sec_wall_exclusive();
            let refreshed = r1.commit_sec.deadline_approx_ns.load(Ordering::Acquire);
            assert!(
                refreshed > 0 && refreshed < u64::MAX,
                "refresh must always resample wall clock instead of skipping when now < prev_deadline"
            );
        }

        // Future causal raise arms deadline immediately; past causal raise never pollutes custom clock.
        let r2 = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        assert_eq!(r2.observe_causal_sec_exclusive(100), 100);
        assert_eq!(r2.parallel_epoch_sec(), 100);
        assert_eq!(r2.commit_sec.deadline_approx_ns.load(Ordering::Acquire), 0);
        assert_eq!(
            r2.parallel_commit_sec_locked(),
            ParallelCommitSec::NeedExclusive
        );
        r2.set_commit_sec_clock_exclusive(Arc::new(|| 200));
        assert_eq!(
            r2.parallel_commit_sec_locked(),
            ParallelCommitSec::NeedExclusive
        );
        assert_eq!(r2.capture_commit_sec_exclusive(), Some(200));
        assert_eq!(r2.commit_sec.deadline_approx_ns.load(Ordering::Acquire), 0);

        let r3 = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        wait_outside_guardband();
        assert_eq!(r3.observe_causal_sec_exclusive(future_sec), future_sec);
        if coarse_clock::sample_deadline_basis().is_some() {
            assert!(
                r3.commit_sec.deadline_approx_ns.load(Ordering::Acquire) > 0,
                "causal raise >= wall_sec outside guardband must arm coarse deadline immediately"
            );
        }
    }

    /// Counting/barrier/fault wrapper over `Simulated` for single-round multi-lane seal proofs.
    struct SealWaveDisk {
        inner: Simulated,
        lane_syncs: Vec<AtomicU64>,
        barrier: Option<std::sync::Barrier>,
        seal_first_done: AtomicBool,
        fail_lane_after_lane0: Option<usize>,
    }

    impl SealWaveDisk {
        fn new(seed: u64, lanes: usize) -> Self {
            Self {
                inner: Simulated::new(seed, lanes).unwrap(),
                lane_syncs: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
                barrier: None,
                seal_first_done: AtomicBool::new(false),
                fail_lane_after_lane0: None,
            }
        }

        fn with_barrier(mut self, count: usize) -> Self {
            self.barrier = Some(std::sync::Barrier::new(count));
            self
        }

        fn fail_after_lane0(mut self, lane: usize) -> Self {
            self.fail_lane_after_lane0 = Some(lane);
            self
        }

        fn lane_syncs(&self, lane: usize) -> u64 {
            self.lane_syncs[lane].load(Ordering::Acquire)
        }

        fn record_and_hook(&self, file: File) -> Result<()> {
            if let File::Redo { lane, .. } = file {
                self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
                if let Some(ref b) = self.barrier {
                    b.wait();
                }
                if self.fail_lane_after_lane0 == Some(lane) {
                    let start = std::time::Instant::now();
                    while !self.seal_first_done.load(Ordering::Acquire) {
                        assert!(
                            start.elapsed() < std::time::Duration::from_secs(10),
                            "lane 0 did not finish syncing its seal before faulted lane {lane}"
                        );
                        std::thread::yield_now();
                    }
                    return Err(LimboError::CompletionError(
                        crate::error::CompletionError::IOError(
                            std::io::ErrorKind::BrokenPipe,
                            "injected lane write_sync failure after lane 0 seal",
                        ),
                    ));
                }
            }
            Ok(())
        }
    }

    impl Disk for SealWaveDisk {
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
            if let File::Redo { lane, .. } = file {
                self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
            }
            self.inner.sync(file)
        }

        fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            self.record_and_hook(file)?;
            let res = self.inner.write_sync(file, offset, data);
            if matches!(file, File::Redo { lane: 0, .. }) {
                self.seal_first_done.store(true, Ordering::Release);
            }
            res
        }

        fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
            self.record_and_hook(file)?;
            let res = self.inner.write_vectored_sync(file, offset, slices);
            if matches!(file, File::Redo { lane: 0, .. }) {
                self.seal_first_done.store(true, Ordering::Release);
            }
            res
        }

        fn len(&self, file: File) -> Result<u64> {
            self.inner.len(file)
        }

        fn truncate(&self, file: File, len: u64) -> Result<()> {
            self.inner.truncate(file, len)
        }
    }

    /// Do: durable checkpoint at `ts = 3` raises an open epoch's `EpochMembers::floor` to `3`
    /// (`held_by_checkpoint(3)`) and truncates turn `0`, then commits `5, 6` flush with
    /// `EpochSeal(0, 7)` (`floor = 3, split_ts = 3`); inspect recovery from `t = 1 < floor`,
    /// `read_committed_records_from_floor(ckpt = 3, after_ts = 1)`, and malformed `EpochMembers`
    /// bounds (`T-T1.3.1`).
    /// Expect: `merge` from `t = 3` admits the seal (`newest = 7`, `[5, 6]`), `merge` from `t = 1`
    /// rejects the seal (never bridging unvouched `(1, 3]`), `read_committed_records_from_floor`
    /// returns `Err(InvalidArgument)`, and malformed `floor > split_ts` or `split_ts >= seal_ts`
    /// seals are rejected.
    #[test]
    fn w4_b1a_seal_holds_rejects_unvouched_floor_gap_and_malformed_bounds() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(101, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0], [0, 0]], 0, 0, 0).unwrap());
        parallel(&redo, 0, 2, 0);
        parallel(&redo, 1, 3, 0);
        redo.sync_all(&*disk, 3).unwrap();
        let old_turn = redo.switch(3).unwrap();
        assert_eq!(old_turn, 0);
        redo.held_by_checkpoint(3);
        redo.cut(&*disk, old_turn, 3).unwrap();
        parallel(&redo, 0, 5, 1);
        parallel(&redo, 1, 6, 1);
        let _ = redo.flip_epoch_parity(7);
        redo.sync_all_arc_with_seal(&disk, 7, Some((0, 7))).unwrap();

        let from_ckpt = merge(read(&*disk).unwrap(), 2, 3).unwrap();
        assert_eq!(from_ckpt.newest, 7);
        assert_eq!(
            from_ckpt.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![5, 6]
        );

        let from_stale = merge(read(&*disk).unwrap(), 2, 1).unwrap();
        assert_eq!(
            from_stale.newest, 1,
            "seal with floor=3 must never bridge unvouched (1, 3] when recovering from t=1"
        );
        assert!(from_stale.records.is_empty());

        let gap_err = read_committed_records_from_floor(&*disk, 3, 1, None);
        assert!(
            matches!(gap_err, Err(LimboError::InvalidArgument(_))),
            "truncated pre-checkpoint history must fail closed, got {gap_err:?}"
        );

        // Malformed EpochMembers bounds: `floor > split_ts` and `split_ts >= seal_ts`.
        let m9 = member(9);
        let bad_floor_disk = Simulated::new(103, 1).unwrap();
        let bad_floor_seal = encode(
            10,
            &[Op::EpochSeal {
                from_ts: 7,
                members: EpochMembers {
                    floor: 9,
                    split_ts: 8,
                    below: Tally::default(),
                    above: tally([m9.as_slice()]).unwrap(),
                },
            }],
        )
        .unwrap();
        bad_floor_disk
            .write_sync(
                File::Redo { lane: 0, turn: 0 },
                0,
                &[m9.clone(), bad_floor_seal].concat(),
            )
            .unwrap();
        assert_eq!(
            merge(read(&bad_floor_disk).unwrap(), 1, 7).unwrap().newest,
            7,
            "seal with floor > split_ts must be rejected"
        );

        let bad_split_disk = Simulated::new(107, 1).unwrap();
        let bad_split_seal = encode(
            10,
            &[Op::EpochSeal {
                from_ts: 7,
                members: EpochMembers {
                    floor: 7,
                    split_ts: 10,
                    below: tally([m9.as_slice()]).unwrap(),
                    above: Tally::default(),
                },
            }],
        )
        .unwrap();
        bad_split_disk
            .write_sync(
                File::Redo { lane: 0, turn: 0 },
                0,
                &[m9, bad_split_seal].concat(),
            )
            .unwrap();
        assert_eq!(
            merge(read(&bad_split_disk).unwrap(), 1, 7).unwrap().newest,
            7,
            "seal with split_ts >= seal_ts must be rejected"
        );
    }

    /// Do: flush a multi-lane parallel epoch across dirty lanes 0, 1, 2 (clean lane 3) with
    /// post-seal records buffered in parity 1, first on a counting disk, then on a 3-way
    /// `Barrier` disk, then with lane 0 clean (only lanes 1, 2 holding data) (`T-T1.3.1`).
    /// Expect: lane 0 issues exactly `1` sync (not `2`), each other dirty lane issues `1` sync,
    /// clean lane 3 issues `0` syncs, all dirty lanes + lane 0 seal execute concurrently in ONE
    /// wave, and no post-seal record `> seal_ts` lands ahead of `Op::EpochSeal`.
    #[test]
    fn w4_b1a_multilane_sealed_flush_single_round_barrier_count_and_concurrency() {
        // Part A: exact barrier counts and strict_cap isolation across all lanes.
        {
            let wave_disk = Arc::new(SealWaveDisk::new(109, 4));
            let disk: Arc<dyn Disk> = wave_disk.clone();
            let redo = Arc::new(Redo::new(vec![[0, 0]; 4], 0, 0, 0).unwrap());
            parallel(&redo, 0, 2, 0);
            parallel(&redo, 1, 3, 0);
            parallel(&redo, 2, 4, 0);
            let _ = redo.flip_epoch_parity(6);
            // Post-seal next-epoch commits buffered concurrently on lane 0 and lane 1.
            parallel(&redo, 0, 7, 0);
            parallel(&redo, 1, 8, 0);

            redo.sync_all_arc_with_seal(&disk, 6, Some((0, 6))).unwrap();
            assert_eq!(
                wave_disk.lane_syncs(0),
                1,
                "lane 0 must fuse its epoch data and Op::EpochSeal into 1 barrier (not 2)"
            );
            assert_eq!(wave_disk.lane_syncs(1), 1);
            assert_eq!(wave_disk.lane_syncs(2), 1);
            assert_eq!(
                wave_disk.lane_syncs(3),
                0,
                "clean lane 3 must issue 0 syncs"
            );
            assert_eq!(held(&*disk, 0, 0), vec![2, 6]);
            assert_eq!(held(&*disk, 1, 0), vec![3]);
            assert_eq!(held(&*disk, 2, 0), vec![4]);
            assert!(held(&*disk, 3, 0).is_empty());

            let replay = merge(read(&*disk).unwrap(), 4, 0).unwrap();
            assert_eq!(replay.newest, 6);
            assert_eq!(
                replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
                vec![2, 3, 4]
            );
        }

        // Part B: 3-way Barrier proves lane 0 (data + seal) runs CONCURRENTLY with lanes 1 and 2.
        {
            let wave_disk = Arc::new(SealWaveDisk::new(113, 4).with_barrier(3));
            let disk: Arc<dyn Disk> = wave_disk.clone();
            let redo = Arc::new(Redo::new(vec![[0, 0]; 4], 0, 0, 0).unwrap());
            parallel(&redo, 0, 2, 0);
            parallel(&redo, 1, 3, 0);
            parallel(&redo, 2, 4, 0);
            let _ = redo.flip_epoch_parity(6);

            let (tx, rx) = std::sync::mpsc::channel();
            let (d_t, r_t) = (disk, redo);
            let h = std::thread::spawn(move || {
                tx.send(r_t.sync_all_arc_with_seal(&d_t, 6, Some((0, 6))))
                    .unwrap();
            });
            rx.recv_timeout(std::time::Duration::from_secs(10))
                .expect("3-lane sealed flush must run lane 0 + lanes 1,2 concurrently in 1 wave")
                .unwrap();
            h.join().unwrap();

            assert_eq!(wave_disk.lane_syncs(0), 1);
            assert_eq!(wave_disk.lane_syncs(1), 1);
            assert_eq!(wave_disk.lane_syncs(2), 1);
            assert_eq!(wave_disk.lane_syncs(3), 0);
        }

        // Part C: lane 0 holds no data commits (seal only), lanes 1 & 2 hold data -> still 1 wave.
        {
            let wave_disk = Arc::new(SealWaveDisk::new(127, 4).with_barrier(3));
            let disk: Arc<dyn Disk> = wave_disk.clone();
            let redo = Arc::new(Redo::new(vec![[0, 0]; 4], 0, 0, 0).unwrap());
            parallel(&redo, 1, 3, 0);
            parallel(&redo, 2, 4, 0);
            let _ = redo.flip_epoch_parity(6);

            let (tx, rx) = std::sync::mpsc::channel();
            let (d_t, r_t) = (disk.clone(), redo);
            let h = std::thread::spawn(move || {
                tx.send(r_t.sync_all_arc_with_seal(&d_t, 6, Some((0, 6))))
                    .unwrap();
            });
            rx.recv_timeout(std::time::Duration::from_secs(10))
                .expect("seal-only lane 0 must run concurrently with dirty data lanes 1,2")
                .unwrap();
            h.join().unwrap();

            assert_eq!(wave_disk.lane_syncs(0), 1);
            assert_eq!(wave_disk.lane_syncs(1), 1);
            assert_eq!(wave_disk.lane_syncs(2), 1);
            assert_eq!(wave_disk.lane_syncs(3), 0);
            let replay = merge(read(&*disk).unwrap(), 4, 0).unwrap();
            assert_eq!(replay.newest, 6);
            assert_eq!(
                replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
                vec![3, 4]
            );
        }
    }

    /// Do: force lane 0 (carrying data + `Op::EpochSeal(0, 4)`) to finish syncing to disk BEFORE
    /// lane 1 fails its `write_vectored_sync`, then cut power and recover (`T-T1.3.1`).
    /// Expect: `sync_all_arc_with_seal` returns typed `CompletionError`, `redo` is poisoned,
    /// `redo.durable()` stays `0`, lane 0 holds the orphan seal on disk (non-vacuity), and
    /// recovery rejects the orphan seal with `newest == 0`.
    #[test]
    fn w4_b1a_seal_before_data_failure_poisons_never_advances_and_reopen_rejects_orphan_seal() {
        let wave_disk = Arc::new(SealWaveDisk::new(131, 2).fail_after_lane0(1));
        let disk: Arc<dyn Disk> = wave_disk.clone();
        let redo = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
        parallel(&redo, 0, 2, 0);
        parallel(&redo, 1, 3, 0);
        let _ = redo.flip_epoch_parity(4);

        let res = redo.sync_all_arc_with_seal(&disk, 4, Some((0, 4)));
        assert!(
            matches!(res, Err(LimboError::CompletionError(_))),
            "lane 1 failure must surface typed CompletionError, got {res:?}"
        );
        assert!(matches!(redo.usable(), Err(LimboError::CompletionError(_))));
        assert_eq!(
            redo.durable(),
            0,
            "redo.durable() must never advance past a failed multi-lane seal wave"
        );
        wave_disk.inner.power_cut().unwrap();
        assert_eq!(
            held(&*disk, 0, 0),
            vec![2, 4],
            "non-vacuity: lane 0's orphan Op::EpochSeal(0, 4) must be on disk"
        );
        assert!(
            held(&*disk, 1, 0).is_empty(),
            "non-vacuity: lane 1's member 3 was lost"
        );

        let replay = merge(read(&*disk).unwrap(), 2, 0).unwrap();
        assert_eq!(replay.newest, 0);
        assert!(replay.records.is_empty());
        assert_eq!(replay.ends, vec![[0, 0], [0, 0]]);
    }

    /// Do: write Wave 0 (serial commit 1), Wave 1 (`EpochSeal(1, 5)` over members 3 on lane 0 and
    /// 4 on lane 1), and Wave 2 (`EpochSeal(5, 9)` over members 7 on lane 0 and 8 on lane 1); then
    /// drop Wave 1's lane-1 member 4 OR drop Wave 1's seal while leaving Wave 2 100% intact
    /// (`T-T1.3.1`).
    /// Expect: intact recovery replays `[1, 3, 4, 7, 8]` (`newest == 9`); with either Wave 1 hole,
    /// recovery stops strictly at Wave 0 (`newest == 1`, `[1]`), never bridging into Wave 2.
    #[test]
    fn w4_b1a_wave_n_plus_1_before_wave_n_hole_never_bridges() {
        let make_waves = |seed: u64| -> Arc<Simulated> {
            let sim = Arc::new(Simulated::new(seed, 2).unwrap());
            let disk: Arc<dyn Disk> = sim.clone();
            let redo = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
            // Wave 0: acknowledged serial commit 1.
            let o1 = ops(1);
            let mut raw1 = Vec::new();
            for op in &o1 {
                encode_op_into(&mut raw1, op).unwrap();
            }
            let f1 = PreparedFrame::prepare_raw(&raw1, u32::try_from(o1.len()).unwrap()).unwrap();
            redo.push_framed_serial(redo.ready_framed(LaneId(0), 1, &f1, &raw1).unwrap(), false)
                .unwrap();
            redo.sync_all_arc(&disk, 1).unwrap();
            // Wave 1: parallel members 3 (lane 0), 4 (lane 1), sealed by EpochSeal(1, 5).
            parallel(&redo, 0, 3, 0);
            parallel(&redo, 1, 4, 0);
            let _ = redo.flip_epoch_parity(5);
            redo.sync_all_arc_with_seal(&disk, 5, Some((1, 5))).unwrap();
            // Wave 2: parallel members 7 (lane 0), 8 (lane 1), sealed by EpochSeal(5, 9).
            parallel(&redo, 0, 7, 0);
            parallel(&redo, 1, 8, 0);
            let _ = redo.flip_epoch_parity(9);
            redo.sync_all_arc_with_seal(&disk, 9, Some((5, 9))).unwrap();
            sim
        };

        // Intact control.
        let intact = make_waves(137);
        let r_intact = merge(read(&*intact).unwrap(), 2, 0).unwrap();
        assert_eq!(r_intact.newest, 9);
        assert_eq!(
            r_intact.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 3, 4, 7, 8]
        );

        // Case 1: Wave 1 member 4 missing on lane 1, Wave 2 intact (`[8]` on lane 1, `[1,3,5,7,9]` on lane 0).
        let hole_member = make_waves(139);
        let lane1 = File::Redo { lane: 1, turn: 0 };
        let l1_len = usize::try_from(hole_member.len(lane1).unwrap()).unwrap();
        let mut l1_bytes = vec![0u8; l1_len];
        hole_member.read_at(lane1, 0, &mut l1_bytes).unwrap();
        let spans = decode_spans(&l1_bytes).unwrap();
        assert_eq!(
            spans.iter().map(|(r, _)| r.ts).collect::<Vec<_>>(),
            vec![4, 8]
        );
        // Keep only Wave 2's commit 8 on lane 1 (simulating Wave 2 hitting disk while Wave 1 lost 4).
        let wave2_l1 = l1_bytes[spans[0].1..].to_vec();
        hole_member.truncate(lane1, 0).unwrap();
        hole_member.write_sync(lane1, 0, &wave2_l1).unwrap();
        assert_eq!(held(&*hole_member, 1, 0), vec![8]);

        let r_hole_member = merge(read(&*hole_member).unwrap(), 2, 0).unwrap();
        assert_eq!(
            r_hole_member.newest, 1,
            "Wave 2 must never bridge a missing Wave 1 member"
        );
        assert_eq!(
            r_hole_member
                .records
                .iter()
                .map(|r| r.ts)
                .collect::<Vec<_>>(),
            vec![1]
        );

        // Case 2a (same turn): Wave 1 EpochSeal(1, 5) missing on lane 0 while Wave 1 member 3
        // precedes Wave 2's EpochSeal(5, 9) in the same file -> fails closed with Corrupt.
        let hole_seal = make_waves(149);
        let lane0 = File::Redo { lane: 0, turn: 0 };
        let l0_len = usize::try_from(hole_seal.len(lane0).unwrap()).unwrap();
        let mut l0_bytes = vec![0u8; l0_len];
        hole_seal.read_at(lane0, 0, &mut l0_bytes).unwrap();
        let spans0 = decode_spans(&l0_bytes).unwrap();
        assert_eq!(
            spans0.iter().map(|(r, _)| r.ts).collect::<Vec<_>>(),
            vec![1, 3, 5, 7, 9]
        );
        let mut without_wave1_seal = Vec::new();
        without_wave1_seal.extend_from_slice(&l0_bytes[..spans0[1].1]);
        without_wave1_seal.extend_from_slice(&l0_bytes[spans0[2].1..]);
        hole_seal.truncate(lane0, 0).unwrap();
        hole_seal.write_sync(lane0, 0, &without_wave1_seal).unwrap();
        assert_eq!(held(&*hole_seal, 0, 0), vec![1, 3, 7, 9]);
        assert!(
            matches!(
                merge(read(&*hole_seal).unwrap(), 2, 0),
                Err(LimboError::Corrupt(_))
            ),
            "unsealed Wave 1 member preceding Wave 2 seal in same turn must fail closed Corrupt"
        );

        // Case 2b (cross turn): Wave 1 data `[1, 3]` in turn 0 without EpochSeal(1, 5), and Wave 2
        // `[7, 9]` intact in turn 1 -> stops strictly at Wave 0 (`newest == 1`, `[1]`).
        let cross_turn = make_waves(151);
        let l0_t0 = File::Redo { lane: 0, turn: 0 };
        let l0_t1 = File::Redo { lane: 0, turn: 1 };
        let len0 = usize::try_from(cross_turn.len(l0_t0).unwrap()).unwrap();
        let mut bytes0 = vec![0u8; len0];
        cross_turn.read_at(l0_t0, 0, &mut bytes0).unwrap();
        let sp = decode_spans(&bytes0).unwrap();
        let wave0_and_w1_data = bytes0[..sp[1].1].to_vec();
        let wave2_l0 = bytes0[sp[2].1..].to_vec();
        cross_turn.truncate(l0_t0, 0).unwrap();
        cross_turn.write_sync(l0_t0, 0, &wave0_and_w1_data).unwrap();
        cross_turn.write_sync(l0_t1, 0, &wave2_l0).unwrap();
        assert_eq!(held(&*cross_turn, 0, 0), vec![1, 3]);
        assert_eq!(held(&*cross_turn, 0, 1), vec![7, 9]);

        let r_cross_turn = merge(read(&*cross_turn).unwrap(), 2, 0).unwrap();
        assert_eq!(
            r_cross_turn.newest, 1,
            "Wave 2 in turn 1 must never bridge missing Wave 1 EpochSeal(1, 5) in turn 0"
        );
        assert_eq!(
            r_cross_turn
                .records
                .iter()
                .map(|r| r.ts)
                .collect::<Vec<_>>(),
            vec![1]
        );
    }

    /// Do: simulate a refused checkpoint switching turn `0 -> 1`, buffer un-flushed parallel
    /// commits `(20, 21)` in `turn 1`, complete a later checkpoint at `30` whose `Redo::cut` cuts
    /// `turn 0` while advancing `durable` through `30`, flip parity back, append post-cut commits
    /// `(50, 51)` in `turn 1`, and flush `turn 1` (`T-T1.3.1`).
    /// Expect: `Redo::cut` evicts the already-checkpointed `(20, 21)` records from `turn 1`'s
    /// stripe buffer so flushing `(50, 51)` writes ONLY `[40, 50, 51]` (never zombie `<= 30`
    /// records that would cause `merge` at checkpoint `30` to truncate `[50, 51]`).
    #[test]
    fn w4_b1a_cut_evicts_checkpointed_records_from_other_turn_preventing_zombie_tail_loss() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(171, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
        // Wave 0 in turn 0, parity 0 (held across a refused checkpoint switch `0 -> 1`).
        parallel(&redo, 0, 10, 0);
        let switched_refused = redo.switch(10).unwrap();
        assert_eq!(switched_refused, 0);
        assert_eq!(redo.current_turn(), 1);
        let _ = redo.flip_epoch_parity(11);
        redo.sync_all_arc_with_seal(&disk, 11, Some((0, 11)))
            .unwrap();

        // Wave 1 un-flushed commits `(20, 21)` land in turn 1, parity 1.
        parallel(&redo, 1, 20, 1);
        parallel(&redo, 1, 21, 1);

        // Live checkpoint at 30 switches onto old turn 0 (held > 0), then cuts turn 0 at 30.
        let cut_turn = redo.switch(30).unwrap();
        assert_eq!(cut_turn, 0);
        assert_eq!(redo.current_turn(), 1);
        redo.held_by_checkpoint(30);
        redo.cut(&*disk, cut_turn, 30).unwrap();
        let _ = redo.flip_epoch_parity(31);
        redo.sync_all_arc_with_seal(&disk, 31, Some((11, 31)))
            .unwrap();

        // Wave 2 on parity 0 flushes `40` into turn 1 (lane 1), then seals at `41`.
        parallel(&redo, 1, 40, 1);
        let _ = redo.flip_epoch_parity(41);
        redo.sync_all_arc_with_seal(&disk, 41, Some((31, 41)))
            .unwrap();

        // Wave 3 returns to parity 1 and appends `(50, 51)` into turn 1 (lane 1), then seals.
        parallel(&redo, 1, 50, 1);
        parallel(&redo, 1, 51, 1);
        let _ = redo.flip_epoch_parity(52);
        redo.sync_all_arc_with_seal(&disk, 52, Some((41, 52)))
            .unwrap();

        // Lane 1 turn 1 must hold ONLY post-checkpoint commits `[40, 50, 51]` (zero zombie
        // `20`/`21`), and recovery from checkpoint `30` must admit the full Wave 3 seal `52`.
        assert_eq!(held(&*disk, 1, 1), vec![40, 50, 51]);
        let replay = merge(read(&*disk).unwrap(), 2, 30).unwrap();
        assert_eq!(replay.newest, 52);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![40, 50, 51]
        );
    }

    /// Do: (1) pin `RedoFloorPin(2)` after a refused checkpoint freezes turn 0 at `1`, buffer
    /// un-flushed commit `2` in turn 1, run `cut(0, 2)`, then append and sync `3`; (2) repeat
    /// without a pin and check `held(other)` / `logged()` immediately after `cut(0, 2)`; (3) check
    /// `logged_since_settled()` increments symmetrically by `EPOCH_SEAL_RECORD_LEN` across both
    /// seal-only (`turn_to_flush == None`) and `vectored_epoch_fast` seal flush paths (`T-T1.3.1`,
    /// `AC-T1.12.1`).
    /// Expect: (1) pinned commit `2` survives `cut(0, 2)` and replays `[2, 3]`; (2) unpinned
    /// `cut(0, 2)` leaves zero phantom bytes (`held(0) == 0`, `held(1) == 0`, `logged() == 0`);
    /// (3) `logged_since_settled` includes exact `EPOCH_SEAL_RECORD_LEN` on both seal paths.
    #[test]
    fn w4_b1a_cut_preserves_pinned_other_turn_and_subtracts_dropped_logged_bytes() {
        let push_serial = |redo: &Redo, lane: LaneId, ts: u64| {
            let mut raw = Vec::new();
            encode_op_into(
                &mut raw,
                &Op::Put {
                    tree: 0,
                    key: format!("k{ts}").into_bytes(),
                    value: format!("v{ts}").into_bytes(),
                },
            )
            .unwrap();
            let frame = PreparedFrame::prepare_raw(&raw, 1).unwrap();
            let ready = redo.ready_framed(lane, ts, &frame, &raw).unwrap();
            redo.push_framed(ready).unwrap();
        };

        // Part 1: RedoFloorPin(2) preserves un-flushed commit 2 in active turn 1 across cut(0, 2).
        let disk_pinned: Arc<dyn Disk> = Arc::new(Simulated::new(181, 2).unwrap());
        let redo_pinned = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
        let l0 = redo_pinned.lane();
        push_serial(&redo_pinned, l0, 1);
        redo_pinned.sync(&*disk_pinned, l0, 1).unwrap();
        assert_eq!(redo_pinned.switch(1).unwrap(), 0);
        let _pin = redo_pinned.pin_redo_floor(2);
        push_serial(&redo_pinned, l0, 2);
        assert_eq!(redo_pinned.switch(2).unwrap(), 0);
        redo_pinned.cut(&*disk_pinned, 0, 2).unwrap();
        assert_eq!(redo_pinned.checkpoint_durable(), 2);
        assert!(
            redo_pinned.held(1) > 0,
            "pinned un-flushed commit 2 must remain accounted in turn 1"
        );
        push_serial(&redo_pinned, l0, 3);
        redo_pinned.sync(&*disk_pinned, l0, 3).unwrap();
        let replay = merge(read(&*disk_pinned).unwrap(), 2, 1).unwrap();
        assert_eq!(replay.newest, 3);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![2, 3]
        );

        // Part 2: Without a pin, cut(0, 2) evicts turn 1's pending commit 2 AND subtracts its
        // bytes from unreported_logged/logged so zero phantom bytes remain.
        let disk_unpinned: Arc<dyn Disk> = Arc::new(Simulated::new(182, 2).unwrap());
        let redo_unpinned = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
        let l0u = redo_unpinned.lane();
        push_serial(&redo_unpinned, l0u, 1);
        redo_unpinned.sync(&*disk_unpinned, l0u, 1).unwrap();
        assert_eq!(redo_unpinned.switch(1).unwrap(), 0);
        push_serial(&redo_unpinned, l0u, 2);
        assert!(redo_unpinned.held(1) > 0);
        assert_eq!(redo_unpinned.switch(2).unwrap(), 0);
        redo_unpinned.cut(&*disk_unpinned, 0, 2).unwrap();
        assert_eq!(redo_unpinned.held(0), 0);
        assert_eq!(
            redo_unpinned.held(1),
            0,
            "dropped opposite-turn bytes must not remain as phantom held(1)"
        );
        assert_eq!(
            redo_unpinned.logged(),
            0,
            "dropped opposite-turn bytes must not remain as phantom logged()"
        );

        // Part 3: Op::EpochSeal bytes increment logged_since_settled symmetrically on both
        // seal-only (`turn_to_flush == None`) and `vectored_epoch_fast` flush paths.
        let disk_seal: Arc<dyn Disk> = Arc::new(Simulated::new(183, 2).unwrap());
        let redo_seal = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
        let seal_bytes = u64::try_from(EPOCH_SEAL_RECORD_LEN).unwrap();

        // Seal-only path (lane 0 has zero pending records).
        let before_empty = redo_seal.logged_since_settled();
        let _ = redo_seal.flip_epoch_parity(2);
        redo_seal
            .sync_all_arc_with_seal(&disk_seal, 2, Some((0, 2)))
            .unwrap();
        assert_eq!(
            redo_seal.logged_since_settled() - before_empty,
            seal_bytes,
            "seal-only flush path must add EPOCH_SEAL_RECORD_LEN to logged_since_settled"
        );

        // Vectored epoch fast path (lane 0 has one FLAG_EPOCH_MEMBER record fused with seal).
        parallel(&redo_seal, 0, 3, 0);
        redo_seal.fold_all_unreported();
        let before_fast = redo_seal.logged_since_settled();
        let _ = redo_seal.flip_epoch_parity(4);
        redo_seal
            .sync_all_arc_with_seal(&disk_seal, 4, Some((2, 4)))
            .unwrap();
        assert_eq!(
            redo_seal.logged_since_settled() - before_fast,
            seal_bytes,
            "vectored_epoch_fast seal flush path must add EPOCH_SEAL_RECORD_LEN to logged_since_settled"
        );
    }

    /// Do: (1) pin turn 0 (`held(0) > 0`), append pre-checkpoint `FLAG_EPOCH_MEMBER` records `11`
    /// and `12` from two distinct writer threads (distinct `AppendStripe`s) on lane 0 turn 1, run
    /// `Redo::switch(12)` (setting `split_ts = 12` while keeping active turn 1), append
    /// post-checkpoint records `16` and `17` from the same two threads, and seal at `18`; (2) in a
    /// clean steady-state epoch `(18, 28)` with NO checkpoint inside it, append `[21, 26]` and
    /// `[22, 27]` from two distinct threads, seal at `28`, then seal `(28, 35)` with `30` and read
    /// with mid-epoch `after_ts = 22` both when `checkpoint_ts = 18` (`after_ts >= checkpoint_ts`)
    /// and when `checkpoint_ts = 35` (`after_ts < checkpoint_ts`) (`T-T1.3.1`, `AC-T1.12.1`).
    /// Expect: (1) multi-stripe straddling `split_ts = 12` falls back to sorted merge so on-disk
    /// order is strictly `[11, 12, 16, 17, 18]` and recovery from `t = 12` recovers `[16, 17]` with
    /// `newest == 18`; (2) steady-state multi-stripe epoch `(18, 28)` STILL uses zero-sort
    /// `vectored_epoch_fast` (unsorted on disk when `stripe_count >= 2`), and
    /// `read_committed_records_from_floor` at mid-epoch `after_ts = 22` lowers `validate_from` to
    /// `18` and returns exact `[26, 27]` / `[26, 27, 30]` with zero truncation.
    #[test]
    fn w4_b1a_vectored_fast_sorts_split_boundary_and_mid_epoch_after_ts_reads_intact() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(191, 1).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0]; 1], 0, 0, 0).unwrap());

        // Populate and freeze turn 0 so the next switch keeps turn 1 active.
        parallel(&redo, 0, 1, 0);
        let _ = redo.flip_epoch_parity(2);
        redo.sync_all_arc_with_seal(&disk, 2, Some((0, 2))).unwrap();
        assert_eq!(redo.switch(2).unwrap(), 0);
        assert_eq!(redo.current_turn(), 1);
        assert!(redo.held(0) > 0);

        let spawn_writer = |redo: Arc<Redo>| {
            let (tx, rx) = std::sync::mpsc::channel::<Option<(u64, usize)>>();
            let (tx_done, rx_done) = std::sync::mpsc::channel::<()>();
            let handle = std::thread::spawn(move || {
                while let Ok(Some((ts, turn))) = rx.recv() {
                    parallel(&redo, 0, ts, turn);
                    tx_done.send(()).unwrap();
                }
            });
            (tx, rx_done, handle)
        };
        let (tx_a, rx_a, th_a) = spawn_writer(Arc::clone(&redo));
        let (tx_b, rx_b, th_b) = spawn_writer(Arc::clone(&redo));

        // Part 1: two stripes straddling `split_ts = 12` in active turn 1.
        tx_a.send(Some((11, 1))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((12, 1))).unwrap();
        rx_b.recv().unwrap();
        assert_eq!(redo.switch(12).unwrap(), 0);
        assert_eq!(redo.current_turn(), 1);
        tx_a.send(Some((16, 1))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((17, 1))).unwrap();
        rx_b.recv().unwrap();

        let _ = redo.flip_epoch_parity(18);
        redo.sync_all_arc_with_seal(&disk, 18, Some((2, 18)))
            .unwrap();

        assert_eq!(
            held(&*disk, 0, 1),
            vec![11, 12, 16, 17, 18],
            "multi-stripe batch straddling split_ts=12 must be written sorted across boundary"
        );
        let replay = merge(read(&*disk).unwrap(), 1, 12).unwrap();
        assert_eq!(replay.newest, 18);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![16, 17]
        );

        // Part 2: steady-state epoch `(18, 28)` with NO checkpoint inside it keeps
        // `vectored_epoch_fast` active (unsorted across stripes on disk), and mid-epoch
        // `after_ts = 22` reads cleanly via `read_committed_records_from_floor`.
        redo.held_by_checkpoint(12);
        tx_a.send(Some((21, 1))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((22, 1))).unwrap();
        rx_b.recv().unwrap();
        tx_a.send(Some((26, 1))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((27, 1))).unwrap();
        rx_b.recv().unwrap();
        let _ = redo.flip_epoch_parity(28);
        redo.sync_all_arc_with_seal(&disk, 28, Some((18, 28)))
            .unwrap();

        tx_a.send(None).unwrap();
        tx_b.send(None).unwrap();
        th_a.join().unwrap();
        th_b.join().unwrap();

        let turn1_ts = held(&*disk, 0, 1);
        assert_eq!(turn1_ts.len(), 10);
        if redo.stripe_count >= 2 {
            let epoch2 = &turn1_ts[5..9];
            assert_ne!(
                epoch2,
                &[21, 22, 26, 27],
                "steady-state multi-stripe epoch with no split boundary must keep vectored_epoch_fast (unsorted stripes)"
            );
        }

        // Mid-epoch `after_ts = 22 >= checkpoint_ts = 18`:
        let mid_ge = read_committed_records_from_floor(&*disk, 18, 22, Some(28)).unwrap();
        assert_eq!(
            mid_ge.iter().map(|e| e.record.ts).collect::<Vec<_>>(),
            vec![26, 27]
        );

        // Seal a following epoch `(28, 35)` and test `after_ts = 22 < checkpoint_ts = 35`
        // (exercises `validate_from` lowering `22 -> 18` across unsorted `vectored_epoch_fast`).
        parallel(&redo, 0, 30, 1);
        let _ = redo.flip_epoch_parity(35);
        redo.sync_all_arc_with_seal(&disk, 35, Some((28, 35)))
            .unwrap();
        let mid_lt = read_committed_records_from_floor(&*disk, 35, 22, Some(35)).unwrap();
        assert_eq!(
            mid_lt.iter().map(|e| e.record.ts).collect::<Vec<_>>(),
            vec![26, 27, 30]
        );

        // Unsealed post-`through_ts` epoch member (`40`) written while a later checkpoint (`40`)
        // already updated `settled_ts` before its reserved `Op::EpochSeal` settles: reading up to
        // `through_ts = Some(35)` must succeed (zero truncation in `(30, 35]`), whereas asking
        // through `40` while `40` is still unsealed must still fail closed.
        parallel(&redo, 0, 40, 1);
        redo.sync_all_arc(&disk, 40).unwrap();
        let through_sealed = read_committed_records_from_floor(&*disk, 40, 30, Some(35)).unwrap();
        assert!(through_sealed.is_empty());
        let past_sealed = read_committed_records_from_floor(&*disk, 40, 30, Some(40));
        assert!(
            matches!(past_sealed, Err(LimboError::InvalidArgument(_))),
            "requesting through unsealed commit 40 must still fail closed, got {past_sealed:?}"
        );
    }

    /// Do: raise `fold_bytes` via `bound_logged_lag`, switch turn `0 -> 1` with turn 0 held, push
    /// pre-switch commit `2` into turn 1, call `Redo::switch(2)` (folding `2` into `logged[1]` and
    /// `settled_logged`), push post-switch commit `3` (`< fold_bytes`, remaining in
    /// `bucket.unreported_logged[1]`) into turn 1, then run `Redo::cut(0, 2)` and
    /// `subtract_logged_since_settled(settled_logged)` (`T-T1.3.1`).
    /// Expect: `Redo::cut` subtracts dropped pre-switch bytes from `logged[1]` first rather than
    /// stealing post-switch `unreported_logged[1]`, so BOTH `held(1)` AND `logged_since_settled()`
    /// equal the exact byte length of commit `3`.
    #[test]
    fn w4_b1a_cut_preserves_post_switch_logged_since_settled_and_held_other() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(193, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
        redo.bound_logged_lag(1024 * 1024);
        let l0 = redo.lane();

        let push_serial = |ts: u64| -> u64 {
            let mut raw = Vec::new();
            encode_op_into(
                &mut raw,
                &Op::Put {
                    tree: 0,
                    key: format!("k{ts}").into_bytes(),
                    value: format!("v{ts}").into_bytes(),
                },
            )
            .unwrap();
            let frame = PreparedFrame::prepare_raw(&raw, 1).unwrap();
            let len = u64::try_from(HEAD_V2 + raw.len()).unwrap();
            let ready = redo.ready_framed(l0, ts, &frame, &raw).unwrap();
            redo.push_framed(ready).unwrap();
            len
        };

        let _n1 = push_serial(1);
        redo.sync(&*disk, l0, 1).unwrap();
        assert_eq!(redo.switch(1).unwrap(), 0);

        let _n2 = push_serial(2);
        assert_eq!(redo.switch(2).unwrap(), 0);
        let settled_logged = redo.logged_since_settled_fast();
        assert!(settled_logged > 0);

        let n3 = push_serial(3);
        // Confirm non-vacuously that commit 3 sits in `bucket.unreported_logged[1]` (< fold_bytes).
        assert_eq!(
            redo.logged_since_settled_fast(),
            settled_logged,
            "post-switch commit 3 must remain unfolded in bucket.unreported_logged[1]"
        );
        assert_eq!(redo.logged_since_settled(), settled_logged + n3);

        redo.cut(&*disk, 0, 2).unwrap();
        redo.subtract_logged_since_settled(settled_logged);

        assert_eq!(redo.held(0), 0);
        assert_eq!(
            redo.held(1),
            n3,
            "held(1) must equal exact post-switch commit 3 bytes"
        );
        assert_eq!(
            redo.logged_since_settled(),
            n3,
            "logged_since_settled() must equal exact post-switch commit 3 bytes without double subtraction"
        );
    }

    /// Do: mimic flat-combiner serial commit `ts = 1` outside an open epoch
    /// (`advance_serial_floor_locked(1)` + `push_framed_parallel(..., in_open_epoch = false)`),
    /// followed by standalone serial commit `ts = 2` (`push_framed_serial(..., false)`), followed
    /// by parallel epoch commit `ts = 4` (`FLAG_EPOCH_MEMBER`), then `EpochSeal(2, 5)`.
    /// Expect: `sealed_members()` vouches strictly for `(2, 5)` (`floor == 2`, `above.count == 1`),
    /// leaving zero orphaned tally from `ts = 1`, and `merge()` recovers `[1, 2, 4]` with `newest == 5`.
    #[test]
    fn combiner_serial_pre_advanced_floor_keeps_subsequent_epoch_seal_valid() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(209, 2).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());

        let encode_serial = |ts: u64| {
            let mut raw = Vec::new();
            let o = ops(u8::try_from(ts).unwrap());
            for op in &o {
                encode_op_into(&mut raw, op).unwrap();
            }
            let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap()).unwrap();
            (raw, frame)
        };

        // 1. Flat-combiner serial commit `ts = 1` (`!has_pending_seal()`):
        //    `drain_combiner_slots` advances floor under `publish_gate.write()`, then the worker
        //    pushes the record off-lock with `in_open_epoch = false`.
        let slot = redo.begin_in_flight(Some(0), 1);
        redo.advance_serial_floor_locked(1);
        let (r1, f1) = encode_serial(1);
        redo.push_framed_parallel(redo.ready_framed(LaneId(0), 1, &f1, &r1).unwrap(), 0, false)
            .unwrap();
        redo.end_in_flight(slot, 1);

        // 2. Standalone serial commit `ts = 2` (DDL / EscrowAdd, `!has_pending_seal()`).
        let (r2, f2) = encode_serial(2);
        redo.push_framed_serial(redo.ready_framed(LaneId(1), 2, &f2, &r2).unwrap(), false)
            .unwrap();

        // 3. Parallel epoch commit `ts = 4` (`FLAG_EPOCH_MEMBER`, `from_ts = 2`), sealed at `5`.
        let parity = redo.current_parity();
        let o4 = ops(4);
        let mut r4 = Vec::new();
        for op in &o4 {
            encode_op_into(&mut r4, op).unwrap();
        }
        let f4 = PreparedFrame::prepare_raw(&r4, u32::try_from(o4.len()).unwrap())
            .unwrap()
            .with_epoch_member();
        redo.push_framed_parallel_parity(
            redo.ready_framed(LaneId(0), 4, &f4, &r4).unwrap(),
            0,
            parity,
        )
        .unwrap();

        let _ = redo.flip_epoch_parity(5);
        let members = redo.sealed_members().unwrap();
        assert_eq!(members.floor, 2, "serial floor must match ts=2");
        assert_eq!(members.split_ts, 2, "split_ts must match ts=2");
        assert_eq!(members.below.count, 0);
        assert_eq!(
            members.above.count, 1,
            "only ts=4 must be tallied above floor=2 (ts=1 must not be orphaned)"
        );

        redo.sync_all_arc_with_seal(&disk, 5, Some((2, 5))).unwrap();
        let replay = merge(read(&*disk).unwrap(), 2, 0).unwrap();
        assert_eq!(replay.newest, 5);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 4]
        );
    }

    /// REV-MAIN-L128-L130 P2: `Redo::cut` and `redo::read` fall back cleanly onto the calling
    /// thread when OS worker spawning is refused completely (`max_spawned = 0`) or partially
    /// (`max_spawned = 1`), and always join every spawned worker before returning an error.
    #[test]
    fn rev_l128_parallel_cut_and_read_fall_back_inline_on_spawn_refusal_and_join_all_workers() {
        for (round, max_spawned) in [0usize, 1usize, usize::MAX].into_iter().enumerate() {
            let lanes = 4usize;
            let disk: Arc<dyn Disk> = Arc::new(Simulated::new(271 + round as u64, lanes).unwrap());
            let redo = Redo::new(vec![[0, 0]; lanes], 0, 0, 0).unwrap();

            for lane in 0..lanes {
                let ts = (lane as u64) + 1;
                let mut raw = Vec::new();
                let o = ops(u8::try_from(ts).unwrap());
                for op in &o {
                    encode_op_into(&mut raw, op).unwrap();
                }
                let frame =
                    PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap()).unwrap();
                redo.push_framed_serial(
                    redo.ready_framed(LaneId(lane), ts, &frame, &raw).unwrap(),
                    false,
                )
                .unwrap();
            }
            redo.sync_all(&*disk, 4).unwrap();

            // Parallel recovery read must recover all 4 lanes even with 0 or 1 spawned bg workers.
            let found = read_with_max_spawn(&*disk, max_spawned).unwrap();
            assert_eq!(found.len(), lanes * 2);
            let replay = merge(found, lanes, 0).unwrap();
            assert_eq!(
                replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
                vec![1, 2, 3, 4],
                "max_spawned={max_spawned}: all 4 lane records must be recovered"
            );

            // Switch turn and cut retired turn 0 under the same spawn cap.
            let _ = redo.switch(4).unwrap();
            redo.cut_with_max_spawn(&*disk, 0, 4, max_spawned).unwrap();
            for lane in 0..lanes {
                assert_eq!(
                    disk.len(File::Redo { lane, turn: 0 }).unwrap(),
                    0,
                    "max_spawned={max_spawned}: lane {lane} turn 0 must be truncated to 0"
                );
            }
            assert_eq!(redo.logged[0].load(Ordering::Acquire), 0);
        }

        // Verify that when one worker fails, every actually-started sibling finishes and is
        // joined before `run_scoped_workers` returns the error — synchronizing on the caller's
        // failure signal rather than a fixed thread count so OS spawn refusal can never hang.
        let started_bg = AtomicUsize::new(0);
        let finished_bg = AtomicUsize::new(0);
        let gate = (std::sync::Mutex::new(false), std::sync::Condvar::new());
        let err =
            run_scoped_workers_indexed(3, 2, "test worker ended", &|worker_idx| -> Result<()> {
                if worker_idx == 0 {
                    let (lock, cvar) = &gate;
                    *lock.lock().unwrap() = true;
                    cvar.notify_all();
                    return Err(LimboError::InternalError("injected worker failure".into()));
                }
                started_bg.fetch_add(1, Ordering::AcqRel);
                let (lock, cvar) = &gate;
                let mut caller_failed = lock.lock().unwrap();
                while !*caller_failed {
                    caller_failed = cvar.wait(caller_failed).unwrap();
                }
                drop(caller_failed);
                finished_bg.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })
            .expect_err("injected worker error must be returned");
        assert!(
            matches!(err, LimboError::InternalError(ref msg) if msg == "injected worker failure"),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            finished_bg.load(Ordering::Acquire),
            started_bg.load(Ordering::Acquire),
            "every non-failing started background worker must finish and be joined before returning"
        );
    }

    /// REV-MAIN-L131-L133 P3 #4: a worker panic inside `run_scoped_workers` / `read_with_max_spawn`
    /// must return `LimboError::InternalError` identically whether the panicking work was claimed
    /// inline by the calling thread or by a scoped background worker, and still join all siblings.
    #[test]
    fn rev_l131_redo_scoped_workers_catch_inline_and_background_panics() {
        struct PanickingDisk {
            inner: Simulated,
            panic_lane: usize,
        }
        impl Disk for PanickingDisk {
            fn lanes(&self) -> usize {
                self.inner.lanes()
            }
            fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
                if matches!(file, File::Redo { lane, turn: 0 } if lane == self.panic_lane) {
                    panic!("injected disk panic on lane {}", self.panic_lane);
                }
                self.inner.read_at(file, offset, buf)
            }
            fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
                self.inner.write_at(file, offset, data)
            }
            fn sync(&self, file: File) -> Result<()> {
                self.inner.sync(file)
            }
            fn len(&self, file: File) -> Result<u64> {
                self.inner.len(file)
            }
            fn truncate(&self, file: File, len: u64) -> Result<()> {
                self.inner.truncate(file, len)
            }
        }

        // 1. Same failing test disk exercised inline (`max_spawned = 0`) and with bg workers.
        for max_spawned in [0usize, 1usize, 2usize] {
            let disk = PanickingDisk {
                inner: Simulated::new(313 + max_spawned as u64, 2).unwrap(),
                panic_lane: 1,
            };
            let err = read_with_max_spawn(&disk, max_spawned)
                .err()
                .unwrap_or_else(|| {
                    panic!("max_spawned={max_spawned}: panicking disk must return InternalError")
                });
            assert!(
                matches!(
                    err,
                    LimboError::InternalError(ref msg)
                        if msg == "versioned storage: a recovery reader ended"
                ),
                "max_spawned={max_spawned}: unexpected error {err:?}"
            );
        }

        // 2. Deterministic inline panic (`worker_idx == 0`) with live background sibling:
        //    must return InternalError AND join the background worker.
        let started_bg = AtomicUsize::new(0);
        let finished_bg = AtomicUsize::new(0);
        let gate = (std::sync::Mutex::new(false), std::sync::Condvar::new());
        let inline_err = run_scoped_workers_indexed(2, 1, "inline panic msg", &|worker_idx| {
            if worker_idx == 0 {
                let (lock, cvar) = &gate;
                *lock.lock().unwrap() = true;
                cvar.notify_all();
                panic!("deterministic inline worker panic");
            }
            started_bg.fetch_add(1, Ordering::AcqRel);
            let (lock, cvar) = &gate;
            let mut ready = lock.lock().unwrap();
            while !*ready {
                ready = cvar.wait(ready).unwrap();
            }
            drop(ready);
            finished_bg.fetch_add(1, Ordering::AcqRel);
            Ok(())
        })
        .expect_err("inline panic must return InternalError");
        assert!(
            matches!(inline_err, LimboError::InternalError(ref msg) if msg == "inline panic msg"),
            "unexpected inline panic error: {inline_err:?}"
        );
        assert_eq!(
            finished_bg.load(Ordering::Acquire),
            started_bg.load(Ordering::Acquire),
            "background worker must be joined even when inline worker panics"
        );

        // 3. Deterministic background panic (`worker_idx == 1`) while inline returns Ok(()).
        let bg_panicked = AtomicUsize::new(0);
        let bg_err = run_scoped_workers_indexed(2, 1, "bg panic msg", &|worker_idx| {
            if worker_idx == 1 {
                bg_panicked.fetch_add(1, Ordering::AcqRel);
                panic!("deterministic background worker panic");
            }
            Ok(())
        });
        if bg_panicked.load(Ordering::Acquire) > 0 {
            let err = bg_err.expect_err("background worker panic must return InternalError");
            assert!(
                matches!(err, LimboError::InternalError(ref msg) if msg == "bg panic msg"),
                "unexpected bg panic error: {err:?}"
            );
        }
    }

    /// Disk wrapper that counts `write_sync` vs `write_vectored_sync` calls on redo files
    /// separately so tests prove which flush path executed (`T-T1.3.1`).
    struct VectoredCountingDisk {
        inner: Simulated,
        redo_write_sync: AtomicU64,
        redo_write_vectored_sync: AtomicU64,
    }

    impl VectoredCountingDisk {
        fn new(seed: u64, lanes: usize) -> Self {
            Self {
                inner: Simulated::new(seed, lanes).unwrap(),
                redo_write_sync: AtomicU64::new(0),
                redo_write_vectored_sync: AtomicU64::new(0),
            }
        }

        fn reset_counts(&self) {
            self.redo_write_sync.store(0, Ordering::Release);
            self.redo_write_vectored_sync.store(0, Ordering::Release);
        }

        fn write_sync_count(&self) -> u64 {
            self.redo_write_sync.load(Ordering::Acquire)
        }

        fn write_vectored_sync_count(&self) -> u64 {
            self.redo_write_vectored_sync.load(Ordering::Acquire)
        }
    }

    impl Disk for VectoredCountingDisk {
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
            self.inner.sync(file)
        }

        fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            if matches!(file, File::Redo { .. }) {
                self.redo_write_sync.fetch_add(1, Ordering::AcqRel);
            }
            self.inner.write_sync(file, offset, data)
        }

        fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
            if matches!(file, File::Redo { .. }) {
                self.redo_write_vectored_sync.fetch_add(1, Ordering::AcqRel);
            }
            self.inner.write_vectored_sync(file, offset, slices)
        }

        fn len(&self, file: File) -> Result<u64> {
            self.inner.len(file)
        }

        fn truncate(&self, file: File, len: u64) -> Result<()> {
            self.inner.truncate(file, len)
        }
    }

    /// W50-3 (`T-T1.3.1`, `AC-T1.12.1`):
    /// 1. Parity-partitioned drain where `closed_parity` (`[11, 12]`) and `active_parity`
    ///    (`[16, 17]`) both hold multi-stripe `FLAG_EPOCH_MEMBER` records across
    ///    `turn_sealed_max_ts = 12` / `opened_at = 13` stays on `write_vectored_sync` (emitting
    ///    `closed_parity` strictly before `active_parity`, `write_sync == 0`) so crash recovery
    ///    `take_while(|r| r.ts > 12)` drops zero commits.
    /// 2. A multi-stripe batch that genuinely straddles `split_ts` or `checkpoint_durable` INSIDE
    ///    a single parity partition STILL sorts `<= b` before `> b` (`write_sync == 1`) so crash
    ///    recovery `take_while` drops zero commits.
    /// 3. Splitting a sorted stripe via `take_through_reusing` past an earlier `!FLAG_EPOCH_MEMBER`
    ///    serial record accurately restores `all_epoch_member = true` for the remaining
    ///    `FLAG_EPOCH_MEMBER` tail so the subsequent epoch stays on `write_vectored_sync`.
    #[test]
    fn w50_3_parity_partitioned_vectored_flush_and_intra_partition_boundary_sort() {
        let counting = Arc::new(VectoredCountingDisk::new(293, 1));
        let disk: Arc<dyn Disk> = counting.clone();
        let redo = Arc::new(Redo::new(vec![[0, 0]; 1], 0, 0, 0).unwrap());

        // Pin turn 0 (`held(0) > 0`) so active turn stays 1 across `switch(12)`.
        parallel(&redo, 0, 1, 0);
        let _ = redo.flip_epoch_parity(2);
        redo.sync_all_arc_with_seal(&disk, 2, Some((0, 2))).unwrap();
        assert_eq!(redo.switch(2).unwrap(), 0);
        assert_eq!(redo.current_turn(), 1);
        assert!(redo.held(0) > 0);

        let spawn_writer = |redo: Arc<Redo>| {
            let (tx, rx) = std::sync::mpsc::channel::<Option<(u64, usize, usize)>>();
            let (tx_done, rx_done) = std::sync::mpsc::channel::<()>();
            let handle = std::thread::spawn(move || {
                while let Ok(Some((ts, turn, parity))) = rx.recv() {
                    let o = ops(u8::try_from(ts).unwrap());
                    let mut raw = Vec::new();
                    for op in &o {
                        encode_op_into(&mut raw, op).unwrap();
                    }
                    let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap())
                        .unwrap()
                        .with_epoch_member();
                    let ready = redo.ready_framed(LaneId(0), ts, &frame, &raw).unwrap();
                    redo.push_framed_parallel_parity(ready, turn, parity)
                        .unwrap();
                    tx_done.send(()).unwrap();
                }
            });
            (tx, rx_done, handle)
        };
        let (tx_a, rx_a, th_a) = spawn_writer(Arc::clone(&redo));
        let (tx_b, rx_b, th_b) = spawn_writer(Arc::clone(&redo));

        // Part 1: `closed_parity` holds multi-stripe `[11, 12]`, `switch(12)` sets
        // `turn_sealed_max_ts[0] = 12` & `split_ts = 12`, `flip_epoch_parity(12)` opens
        // `active_parity` at `12`, and `active_parity` holds multi-stripe `[16, 17]`.
        let p_closed = redo.current_parity();
        tx_a.send(Some((11, 1, p_closed))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((12, 1, p_closed))).unwrap();
        rx_b.recv().unwrap();
        assert_eq!(redo.switch(12).unwrap(), 0);
        assert_eq!(redo.current_turn(), 1);
        let _ = redo.flip_epoch_parity(12);
        let p_active = redo.current_parity();
        assert_ne!(p_closed, p_active);
        tx_a.send(Some((16, 1, p_active))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((17, 1, p_active))).unwrap();
        rx_b.recv().unwrap();

        counting.reset_counts();
        redo.sync_all_arc(&disk, 17).unwrap();
        assert_eq!(
            counting.write_vectored_sync_count(),
            1,
            "parity-partitioned drain across turn_sealed_max_ts/opened_at seam must stay on write_vectored_sync"
        );
        assert_eq!(
            counting.write_sync_count(),
            0,
            "parity-partitioned drain must not fall back to write_sync"
        );

        let on_disk_p1 = held(&*disk, 0, 1);
        assert_eq!(on_disk_p1.len(), 4);
        assert!(
            on_disk_p1[..2].iter().all(|&ts| ts <= 12),
            "closed_parity records must be emitted strictly before active_parity: {on_disk_p1:?}"
        );
        assert!(
            on_disk_p1[2..].iter().all(|&ts| ts > 12),
            "active_parity records must follow closed_parity strictly: {on_disk_p1:?}"
        );

        // Seal `(12, 18)` (covering `[16, 17]` after durable checkpoint `12`) and verify recovery
        // from `t = 12` drops zero commits.
        redo.held_by_checkpoint(12);
        let _ = redo.flip_epoch_parity(18);
        redo.sync_all_arc_with_seal(&disk, 18, Some((12, 18)))
            .unwrap();
        let replay_p1 = merge(read(&*disk).unwrap(), 1, 12).unwrap();
        assert_eq!(replay_p1.newest, 18);
        assert_eq!(
            replay_p1.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![16, 17]
        );

        // Part 2a: Genuine intra-partition straddle across `split_ts = 22` INSIDE one parity
        // MUST fall back to sorted merge (`write_sync == 1`) so `<= 22` precedes `> 22`.
        let p_same = redo.current_parity();
        tx_a.send(Some((21, 1, p_same))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((22, 1, p_same))).unwrap();
        rx_b.recv().unwrap();
        assert_eq!(redo.switch(22).unwrap(), 0);
        tx_a.send(Some((26, 1, p_same))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((27, 1, p_same))).unwrap();
        rx_b.recv().unwrap();

        let _ = redo.flip_epoch_parity(28);
        counting.reset_counts();
        redo.sync_all_arc_with_seal(&disk, 28, Some((18, 28)))
            .unwrap();
        assert_eq!(
            counting.write_sync_count(),
            1,
            "intra-partition split_ts straddle across stripes must sort via write_sync"
        );
        assert_eq!(counting.write_vectored_sync_count(), 0);
        let on_disk_p2a = held(&*disk, 0, 1);
        assert_eq!(&on_disk_p2a[5..10], &[21, 22, 26, 27, 28]);
        let replay_p2a = merge(read(&*disk).unwrap(), 1, 22).unwrap();
        assert_eq!(replay_p2a.newest, 28);
        assert_eq!(
            replay_p2a.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![26, 27]
        );

        // Part 2b: Genuine intra-partition straddle across `checkpoint_durable = 32` ALONE
        // (`split_ts == 28`, `floor == 28`, `turn_sealed_max_ts <= 22`) INSIDE one parity MUST
        // fall back to sorted merge (`write_sync == 1`) so `<= 32` strictly precedes `> 32` and
        // `skip_while(<= 32).take_while(> 32)` drops zero commits.
        redo.held_by_checkpoint(22);
        let p_ckpt = redo.current_parity();
        tx_a.send(Some((31, 1, p_ckpt))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((32, 1, p_ckpt))).unwrap();
        rx_b.recv().unwrap();
        redo.checkpoint_durable.store(32, Ordering::Release);
        tx_a.send(Some((36, 1, p_ckpt))).unwrap();
        rx_a.recv().unwrap();
        tx_b.send(Some((37, 1, p_ckpt))).unwrap();
        rx_b.recv().unwrap();

        let _ = redo.flip_epoch_parity(38);
        counting.reset_counts();
        redo.sync_all_arc_with_seal(&disk, 38, Some((28, 38)))
            .unwrap();
        assert_eq!(
            counting.write_sync_count(),
            1,
            "intra-partition checkpoint_durable straddle must sort via write_sync"
        );
        assert_eq!(counting.write_vectored_sync_count(), 0);
        let on_disk_p2b = held(&*disk, 0, 1);
        assert_eq!(&on_disk_p2b[10..15], &[31, 32, 36, 37, 38]);
        let post_32: Vec<u64> = on_disk_p2b
            .iter()
            .copied()
            .skip_while(|&ts| ts <= 32)
            .take_while(|&ts| ts > 32)
            .collect();
        assert_eq!(post_32, vec![36, 37, 38]);
        let replay_p2b = merge(read(&*disk).unwrap(), 1, 28).unwrap();
        assert_eq!(replay_p2b.newest, 38);
        assert_eq!(
            replay_p2b.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![31, 32, 36, 37]
        );

        tx_a.send(None).unwrap();
        tx_b.send(None).unwrap();
        th_a.join().unwrap();
        th_b.join().unwrap();

        // Part 3: Sorted `take_through_reusing` past a `!FLAG_EPOCH_MEMBER` serial record clears
        // sticky `all_epoch_member = false` on the remaining `FLAG_EPOCH_MEMBER` tail.
        let c3 = Arc::new(VectoredCountingDisk::new(299, 1));
        let d3: Arc<dyn Disk> = c3.clone();
        let r3 = Arc::new(Redo::new(vec![[0, 0]; 1], 0, 0, 0).unwrap());
        let o1 = ops(1);
        let mut raw1 = Vec::new();
        for op in &o1 {
            encode_op_into(&mut raw1, op).unwrap();
        }
        let f1 = PreparedFrame::prepare_raw(&raw1, u32::try_from(o1.len()).unwrap()).unwrap();
        r3.push_framed_serial(r3.ready_framed(LaneId(0), 1, &f1, &raw1).unwrap(), false)
            .unwrap();
        // Same thread pushes `FLAG_EPOCH_MEMBER` ts=3 into the same sorted stripe.
        parallel(&r3, 0, 3, 0);
        // Flush strictly through `1`: splits `[1, 3]` keeping `[3]` in the stripe.
        r3.sync_all_arc(&d3, 1).unwrap();
        // Another thread pushes `FLAG_EPOCH_MEMBER` ts=4 onto a second stripe, then seal at 5.
        let r3_bg = Arc::clone(&r3);
        std::thread::spawn(move || parallel(&r3_bg, 0, 4, 0))
            .join()
            .unwrap();
        let _ = r3.flip_epoch_parity(5);
        c3.reset_counts();
        r3.sync_all_arc_with_seal(&d3, 5, Some((1, 5))).unwrap();
        assert_eq!(
            c3.write_vectored_sync_count(),
            1,
            "remaining FLAG_EPOCH_MEMBER tail after sorted split must stay on write_vectored_sync"
        );
        assert_eq!(c3.write_sync_count(), 0);
        let replay_p3 = merge(read(&*d3).unwrap(), 1, 0).unwrap();
        assert_eq!(replay_p3.newest, 5);
        assert_eq!(
            replay_p3.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 3, 4]
        );

        // Part 4: Overlapping/inverted parity seam (`closed_span.last_ts >= active_span.first_ts`)
        // MUST fail closed to sorted `write_sync` instead of emitting out-of-order records across
        // the parity seam.
        let c4 = Arc::new(VectoredCountingDisk::new(303, 1));
        let d4: Arc<dyn Disk> = c4.clone();
        let r4 = Arc::new(Redo::new(vec![[0, 0]; 1], 0, 0, 0).unwrap());
        let p_old = r4.current_parity();
        let _ = r4.flip_epoch_parity(0);
        let p_new = r4.current_parity();
        let push_parity = |ts: u64, parity: usize| {
            let o = ops(u8::try_from(ts).unwrap());
            let mut raw = Vec::new();
            for op in &o {
                encode_op_into(&mut raw, op).unwrap();
            }
            let frame = PreparedFrame::prepare_raw(&raw, u32::try_from(o.len()).unwrap())
                .unwrap()
                .with_epoch_member();
            let ready = r4.ready_framed(LaneId(0), ts, &frame, &raw).unwrap();
            r4.push_framed_parallel_parity(ready, 0, parity).unwrap();
        };
        push_parity(10, p_old);
        push_parity(8, p_new);
        c4.reset_counts();
        r4.sync_all_arc(&d4, 10).unwrap();
        assert_eq!(
            c4.write_sync_count(),
            1,
            "inverted parity seam (closed_last >= active_first) must fall back to sorted write_sync"
        );
        assert_eq!(c4.write_vectored_sync_count(), 0);
        assert_eq!(held(&*d4, 0, 0), vec![8, 10]);
    }
}
