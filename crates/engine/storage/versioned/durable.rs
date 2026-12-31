//! Amphora: a versioned database on disk (Amphora's `docs/design/engine.md`, decisions 6 to 8).
//!
//! The data file holds a header and the pages after it (page `n` at `n` pages in). A commit is
//! logged to its writer's lane of the redo log in timestamp order and made durable by flushes of
//! the lanes ([`Redo`]). A checkpoint pauses row changes (each holds the gate shared for its page
//! changes; the checkpoint holds it exclusive for the pause): it takes the last commit's timestamp
//! T, switches the redo log's turn at it, ends the pool's epoch of writes, and lists the rows whose
//! version in the pages isn't their version as of T: changes of transactions still open. After the
//! pause, while writers go on, it copies the pages written in that epoch as they were at the pause
//! (copy-on-update, [`Pool::copy_owed`]). The copies, the list and the new header go to the next
//! journal, flushed, then over the data file, flushed; then the redo turn switched from, which
//! holds only commits up to T, is cut. Making a database is checkpoint 0. A checkpoint that fails
//! leaves the database making nothing more durable until it is reopened: the pages it took as
//! copied may not have reached the file.
//!
//! Recovery takes the newest complete journal at or after the header's checkpoint and writes its
//! pages and header again (a power cut may keep a checkpoint's header and not every page it wrote),
//! loads the pages, merges the redo lanes by timestamp up to the first commit none holds (cutting
//! each lane after it), puts the rows of the journal's list back to their versions as of T and
//! replays the commits after T, side by side by row (SiloR), and clears the versions left on
//! cells: no snapshot outlives the process.
//!
//! Journal and header: `magic` (`u64`), the body's length (`u64`) and XXH3 (`u64`), then the body:
//! the checkpoint's sequence number (`u64`), T (`u64`), the pages handed out (`u64`), the tree count
//! (`u64`) and each tree's root (`u64`); a journal's body then holds its list's length (`u64`), its
//! list as one redo record at T, and each page's number (`u64`) and bytes to the end, written and
//! read a page at a time (G7 step 4). Journals take turns by
//! sequence number's parity, so a checkpoint never writes over the journal recovery may need.

use super::blink::{self, Comparator, Descender, TreeStructureStats};
use super::columns::Feed;
use super::coro_sched::CoreCoroScheduler;
use super::disk::{Disk, File};
use super::escrow_bamboo::{self, EscrowSlotId, IntDomain, RecordIntColumn};
use super::memory::{self, ReclaimGuard, Source};
use super::overflow;
use super::page::{self, PAGE_SIZE};
use super::pool::{Pool, Room};
use super::redo::{
    self, AdaptationStats, CommitMeta, LaneId, Op, OpIter, OpRef, PreparedFrame, RecoveryCut, Redo,
    RedoFloorPin, RedoRecordEntry, RedoSegmentInfo,
};
use super::txn_arena::{HeaderDelta, HeaderFormat, HeaderMetadata, HEADER_META_TREE};
use super::version::{
    column_tree_bit, contention_shard_count, thread_stripe_index, BatchInsertOutcome, Budget,
    Clock, DropReady, ExistingEscrow, FastCommitOpts, FastRedoPayload, FreshTreeSummary, HeldTree,
    Locked, PendingDdl, RedoBuf, Savepoint, ScratchRecycle, ShardedGate, Snapshot,
    StagedOverflowChunks, Ts, Txn, TxnScratch, VFreshTreeSession, VTree, Versioned,
};
use crate::error::LimboError;
use crate::sync::atomic::{
    self, AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use crate::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use crate::Result;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use std::collections::{HashMap, VecDeque};
use std::task::Waker;
use std::time::{Duration, Instant};

const HEADER_MAGIC: u64 = 0x4144_4548_4f52_5041;
const JOURNAL_MAGIC: u64 = 0x4c4e_524a_4f52_5041;
/// Sealed journal magic marking an exact-cut recovery checkpoint whose post-cut redo files have
/// not yet completed durable truncation + sync (`open_recovering_through`, `safe-to-rerun`).
const JOURNAL_CUT_PENDING_MAGIC: u64 = 0x434e_524a_4f52_5041;
/// Optional 16-byte checksummed trailer at the end of a sealed `Journal` body (`magic` +
/// `causal_floor_sec`), written strictly when uncommitted `observe_causal_sec` exceeds
/// `committed_commit_sec` so `Journal::list_meta.commit_sec` stays unpoisoned (`S1c`).
const JOURNAL_CAUSAL_TRAILER_MAGIC: u64 = 0x5343_524a_4f52_5041;
const JOURNAL_CAUSAL_TRAILER_LEN: u64 = 2 * size_of::<u64>() as u64;
/// An optional word after the stamp confirms its checkpoint's pages were flushed first
/// (AUDIT 7.5). Old headers and stamps that fill the page have no such word.
const PAGES_FLUSHED: u64 = 1;
/// Header flag bit (paired with `PAGES_FLUSHED`) indicating an exact-cut recovery checkpoint is
/// still draining/syncing post-cut redo truncations (`safe-to-rerun`).
const CUT_PENDING_FLAG: u64 = 2;
/// The seal's magic, body length and hash are each an encoded u64.
const SEAL_LEN: usize = size_of::<[u64; 3]>();
/// A header page holds the seal, the four fixed words in `Stamp::encode`, and one word per root.
pub(super) const HEADER_ROOT_SLOTS: usize =
    (PAGE_SIZE - SEAL_LEN - size_of::<[u64; 4]>()) / size_of::<u64>();

/// A checkpoint as a header or journal names it.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Stamp {
    seq: u64,
    ts: Ts,
    allocated: u64,
    roots: Vec<u64>,
}

/// The data file's header: its checkpoint, whether that checkpoint's pages were flushed before
/// the header was written (AUDIT 7.5), and whether an exact-cut recovery redo wipe is still
/// pending (`safe-to-rerun`).
struct Header {
    stamp: Stamp,
    pages_flushed: bool,
    cut_pending: bool,
}

impl Header {
    fn decode(body: &[u8]) -> Option<Self> {
        let mut at = 0;
        let stamp = Stamp::decode(body, &mut at)?;
        let flags = take_u64(body, &mut at).unwrap_or(0);
        let pages_flushed = (flags & PAGES_FLUSHED) != 0;
        let cut_pending = (flags & CUT_PENDING_FLAG) != 0;
        Some(Self {
            stamp,
            pages_flushed,
            cut_pending,
        })
    }
}

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("versioned storage: {what}"))
}

fn take_u64(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    let b: [u8; 8] = bytes.get(*at..end)?.try_into().ok()?;
    *at = end;
    Some(u64::from_le_bytes(b))
}

impl Stamp {
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        for v in [
            self.seq,
            self.ts,
            self.allocated,
            u64::try_from(self.roots.len()).map_err(|_| LimboError::IntegerOverflow)?,
        ] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        for r in &self.roots {
            out.extend_from_slice(&r.to_le_bytes());
        }
        Ok(())
    }

    fn decode(bytes: &[u8], at: &mut usize) -> Option<Self> {
        let seq = take_u64(bytes, at)?;
        let ts = take_u64(bytes, at)?;
        let allocated = take_u64(bytes, at)?;
        let n = usize::try_from(take_u64(bytes, at)?).ok()?;
        if n > bytes.len() / 8 {
            return None;
        }
        let mut roots = Vec::with_capacity(n);
        for _ in 0..n {
            roots.push(take_u64(bytes, at)?);
        }
        Some(Self {
            seq,
            ts,
            allocated,
            roots,
        })
    }
}

/// `magic`, the body's length and XXH3, the body.
fn seal(magic: u64, body: &[u8]) -> Result<Vec<u8>> {
    let len = u64::try_from(body.len()).map_err(|_| LimboError::IntegerOverflow)?;
    let mut out = Vec::with_capacity(body.len().saturating_add(SEAL_LEN));
    out.extend_from_slice(&magic.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&twox_hash::XxHash3_64::oneshot(body).to_le_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

/// The body sealed by `magic` at the front of `bytes`, if it checks out; the bytes after it (a
/// header page's padding) aren't its.
fn unseal(magic: u64, bytes: &[u8]) -> Option<&[u8]> {
    let mut at = 0;
    if take_u64(bytes, &mut at)? != magic {
        return None;
    }
    let len = usize::try_from(take_u64(bytes, &mut at)?).ok()?;
    let hash = take_u64(bytes, &mut at)?;
    let body = bytes.get(at..at.checked_add(len)?)?;
    if twox_hash::XxHash3_64::oneshot(body) == hash {
        Some(body)
    } else {
        None
    }
}

fn journal_file(seq: u64) -> File {
    if seq.is_multiple_of(2) {
        File::Journal
    } else {
        File::JournalNext
    }
}

/// The redo bytes that make a checkpoint due after one left `checkpointed` data bytes: as many as
/// the data file held, a page at least ([`Database::checkpoint_when_due`]).
fn checkpoint_threshold(checkpointed: u64) -> u64 {
    checkpointed.max(u64::try_from(PAGE_SIZE).unwrap_or(u64::MAX))
}

/// The bytes `pages` pages take in the data file.
fn data_bytes(pages: u64) -> Result<u64> {
    to_u64(PAGE_SIZE)?
        .checked_mul(pages)
        .ok_or(LimboError::IntegerOverflow)
}

fn page_offset(page: u64) -> Result<u64> {
    let size = u64::try_from(PAGE_SIZE).map_err(|_| LimboError::IntegerOverflow)?;
    page.checked_mul(size).ok_or(LimboError::IntegerOverflow)
}

/// The refusal of an escrow delta while column copies are kept: a copy is fed each commit's
/// whole rows, and a delta's row is not whole until its commit settles.
fn escrow_not_columnar() -> LimboError {
    LimboError::InvalidArgument(
        "versioned storage: escrow deltas do not reach column copies".into(),
    )
}

/// The partition of the replay a row's changes go to: one per thread recovery runs.
fn partition(op: &Op, parts: usize) -> usize {
    use std::hash::{Hash, Hasher};
    let mut h = rustc_hash::FxHasher::default();
    match op {
        Op::Put { tree, key, .. } | Op::Remove { tree, key } | Op::EscrowAdd { tree, key, .. } => {
            tree.hash(&mut h);
            key.hash(&mut h);
        }
        // Replayed alone, between the row changes ([`Database::apply`]).
        Op::Made { tree } | Op::Dropped { tree } | Op::Ordered { tree, .. } => tree.hash(&mut h),
        Op::Header(_) => HEADER_META_TREE.hash(&mut h),
        Op::EpochSeal { .. } => redo::EPOCH_SEAL_TREE.hash(&mut h),
    }
    usize::try_from(h.finish())
        .unwrap_or(usize::MAX)
        .checked_rem(parts)
        .unwrap_or(0)
}

/// A seal's own bytes ahead of its body: magic, length and hash (`seal`'s format).
const SEAL_BYTES: u64 = SEAL_LEN as u64;

/// A journal page: its number (`u64`) and its bytes (the journal's format).
const ENTRY_BYTES: usize = 8 + PAGE_SIZE;

/// Where a journal's pages lie: `count` of them, `ENTRY_BYTES` each, from `at` in `file`.
struct JournalPages {
    file: File,
    at: u64,
    count: u64,
}

/// A journal's stamp and list, and where its pages lie. Its body is the stamp, the list's length
/// (`u64`) and the list (one redo record), then its pages to the end, sealed like a header. It is
/// written and read a page at a time, so a checkpoint and recovery hold one page of it in memory
/// however many it copies (G7 step 4, `NS.4`: the pool's budget bounds what a checkpoint holds).
struct Journal {
    stamp: Stamp,
    list: Vec<Op>,
    list_header_format: Option<HeaderFormat>,
    list_meta: CommitMeta,
    causal_floor_sec: u64,
    cut_pending: bool,
    pages: JournalPages,
}

/// Durable checkpoint state read from `File::Data` and `File::Journal*` on disk using the exact
/// precedence of [`Database::open_recovering_through`].
pub(super) struct DurableCheckpointState {
    pub(super) checkpoint_ts: u64,
    pub(super) cut_pending: bool,
    pub(super) commit_sec: Option<u64>,
    pub(super) raft_index: Option<u64>,
}

/// Returns the durable checkpoint timestamp, `cut_pending` status, and committed `commit_sec` /
/// `raft_index` metadata recorded in `File::Data` / `File::Journal*` on `disk`. Used by
/// [`super::redo::read_committed_records`] and cold base export (`S4a`) so raw-disk seal
/// validation and checkpoint metadata lookups stay strictly off read/write hot paths.
pub(super) fn durable_checkpoint_state(disk: &dyn Disk) -> Result<DurableCheckpointState> {
    let mut first = vec![0u8; PAGE_SIZE];
    let n = disk.read_at(File::Data, 0, &mut first)?;
    let header = first
        .get(..n)
        .and_then(|h| unseal(HEADER_MAGIC, h))
        .and_then(Header::decode);
    let mut newest: Option<Journal> = None;
    for file in [File::Journal, File::JournalNext] {
        let Some(j) = Journal::read(disk, file)? else {
            continue;
        };
        let current = header.as_ref().is_none_or(|h| j.stamp.seq >= h.stamp.seq);
        if current && newest.as_ref().is_none_or(|o| j.stamp.seq > o.stamp.seq) {
            newest = Some(j);
        }
    }
    let Some(journal) = newest else {
        if header.is_some() || n > 0 {
            return Err(corrupt(
                "no complete checkpoint journal at or after the data file's header",
            ));
        }
        return Ok(DurableCheckpointState {
            checkpoint_ts: 0,
            cut_pending: false,
            commit_sec: None,
            raft_index: None,
        });
    };
    let finished = header
        .as_ref()
        .is_some_and(|h| h.pages_flushed && h.stamp == journal.stamp);
    let cut_pending = if finished {
        header.as_ref().is_some_and(|h| h.cut_pending)
    } else {
        journal.cut_pending
    };
    Ok(DurableCheckpointState {
        checkpoint_ts: journal.stamp.ts,
        cut_pending,
        commit_sec: journal.list_meta.commit_sec,
        raft_index: journal.list_meta.raft_index,
    })
}

/// `len` bytes of `file` at `offset`; None if the file ends first.
fn read_exact(disk: &dyn Disk, file: File, offset: u64, len: usize) -> Result<Option<Vec<u8>>> {
    let mut buf = vec![0u8; len];
    let n = disk.read_at(file, offset, &mut buf)?;
    Ok(if n == len { Some(buf) } else { None })
}

fn to_u64(n: usize) -> Result<u64> {
    u64::try_from(n).map_err(|_| LimboError::IntegerOverflow)
}

/// Host-derived streaming staging size for checkpoint journal read/write/apply I/O
/// (`MachineProfile` cache/slab topology, always at least `ENTRY_BYTES`).
fn journal_chunk_bytes() -> usize {
    super::disk::io_chunk_bytes(PAGE_SIZE).max(ENTRY_BYTES)
}

#[derive(Clone, Copy)]
struct JournalWriteOpts {
    v2_headers: bool,
    meta: CommitMeta,
    causal_floor_sec: u64,
    cut_pending: bool,
}

impl Journal {
    /// Writes a journal over `stamp`'s file, flushed: the stamp, `list`, and each page `copy`
    /// hands its callback, buffered in host-derived [`journal_chunk_bytes`] runs; the seal last,
    /// over the body's hash, so a journal cut short never checks out.
    fn write(
        disk: &dyn Disk,
        stamp: &Stamp,
        list: &[Op],
        v2_headers: bool,
        meta: CommitMeta,
        copy: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    ) -> Result<JournalPages> {
        Self::write_with_options(
            disk,
            stamp,
            list,
            JournalWriteOpts {
                v2_headers,
                meta,
                causal_floor_sec: 0,
                cut_pending: false,
            },
            copy,
        )
    }

    fn write_with_options(
        disk: &dyn Disk,
        stamp: &Stamp,
        list: &[Op],
        opts: JournalWriteOpts,
        copy: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    ) -> Result<JournalPages> {
        use std::hash::Hasher;
        let JournalWriteOpts {
            v2_headers,
            meta,
            causal_floor_sec,
            cut_pending,
        } = opts;
        let file = journal_file(stamp.seq);
        disk.truncate(file, 0)?;
        let mut head = Vec::new();
        stamp.encode(&mut head)?;
        let list = if v2_headers {
            redo::encode_with_v2_headers_and_meta(stamp.ts, list, meta)?
        } else {
            redo::encode_with_meta(stamp.ts, list, meta)?
        };
        head.extend_from_slice(&to_u64(list.len())?.to_le_bytes());
        head.extend_from_slice(&list);
        let mut hash = twox_hash::XxHash3_64::with_seed(0);
        hash.write(&head);
        disk.write_at(file, SEAL_BYTES, &head)?;
        let at = SEAL_BYTES
            .checked_add(to_u64(head.len())?)
            .ok_or(LimboError::IntegerOverflow)?;
        let entries_per_chunk = journal_chunk_bytes()
            .checked_div(ENTRY_BYTES)
            .unwrap_or(1)
            .max(1);
        let stage_cap = entries_per_chunk
            .checked_mul(ENTRY_BYTES)
            .unwrap_or(ENTRY_BYTES);
        let (mut end, mut count) = (at, 0u64);
        let mut stage = Vec::new();
        stage
            .try_reserve_exact(stage_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        copy(&mut |no, bytes| {
            if bytes.len() != PAGE_SIZE {
                return Err(LimboError::InternalError(
                    "versioned storage: a checkpoint's page of the wrong size".into(),
                ));
            }
            stage.extend_from_slice(&no.to_le_bytes());
            stage.extend_from_slice(bytes);
            count = count.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            if stage.len() >= stage_cap {
                hash.write(&stage);
                disk.write_at(file, end, &stage)?;
                end = end
                    .checked_add(to_u64(stage.len())?)
                    .ok_or(LimboError::IntegerOverflow)?;
                stage.clear();
            }
            Ok(())
        })?;
        if !stage.is_empty() {
            hash.write(&stage);
            disk.write_at(file, end, &stage)?;
            end = end
                .checked_add(to_u64(stage.len())?)
                .ok_or(LimboError::IntegerOverflow)?;
            stage.clear();
        }
        if causal_floor_sec > meta.commit_sec.unwrap_or(0) {
            let mut trailer = [0u8; 16];
            if let Some(dst) = trailer.get_mut(..8) {
                dst.copy_from_slice(&JOURNAL_CAUSAL_TRAILER_MAGIC.to_le_bytes());
            }
            if let Some(dst) = trailer.get_mut(8..16) {
                dst.copy_from_slice(&causal_floor_sec.to_le_bytes());
            }
            hash.write(&trailer);
            disk.write_at(file, end, &trailer)?;
            end = end
                .checked_add(JOURNAL_CAUSAL_TRAILER_LEN)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let len = end
            .checked_sub(SEAL_BYTES)
            .ok_or(LimboError::IntegerOverflow)?;
        let magic = if cut_pending {
            JOURNAL_CUT_PENDING_MAGIC
        } else {
            JOURNAL_MAGIC
        };
        let mut seal = Vec::with_capacity(24);
        for word in [magic, len, hash.finish()] {
            seal.extend_from_slice(&word.to_le_bytes());
        }
        disk.write_at(file, 0, &seal)?;
        disk.sync(file)?;
        Ok(JournalPages { file, at, count })
    }

    /// The journal in `file` if it is whole: its body hashed in host-derived streaming chunks,
    /// then its stamp and list read; its pages left in the file.
    fn read(disk: &dyn Disk, file: File) -> Result<Option<Self>> {
        use std::hash::Hasher;
        let size = disk.len(file)?;
        let Some(seal) = read_exact(disk, file, 0, 24)? else {
            return Ok(None);
        };
        let mut at = 0;
        let magic = take_u64(&seal, &mut at);
        let len = take_u64(&seal, &mut at);
        let sum = take_u64(&seal, &mut at);
        let cut_pending = match magic {
            Some(JOURNAL_MAGIC) => false,
            Some(JOURNAL_CUT_PENDING_MAGIC) => true,
            _ => return Ok(None),
        };
        let (Some(len), Some(sum)) = (len, sum) else {
            return Ok(None);
        };
        if SEAL_BYTES.checked_add(len).is_none_or(|end| end > size) {
            return Ok(None);
        }
        let mut hash = twox_hash::XxHash3_64::with_seed(0);
        let buf_cap = journal_chunk_bytes()
            .min(usize::try_from(len).unwrap_or(usize::MAX))
            .max(ENTRY_BYTES);
        let mut buf = Vec::new();
        buf.try_reserve_exact(buf_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        buf.resize(buf_cap, 0);
        let mut done = 0u64;
        while done < len {
            let n = usize::try_from(len.saturating_sub(done))
                .unwrap_or(usize::MAX)
                .min(buf.len());
            let Some(chunk) = buf.get_mut(..n) else {
                return Ok(None);
            };
            if disk.read_at(file, SEAL_BYTES.saturating_add(done), chunk)? != n {
                return Ok(None);
            }
            hash.write(chunk);
            done = done.saturating_add(to_u64(n)?);
        }
        if hash.finish() != sum {
            return Ok(None);
        }
        // The stamp's four words, the last its roots' count; then the roots and the list's length.
        let Some(words) = read_exact(disk, file, SEAL_BYTES, 32)? else {
            return Ok(None);
        };
        let mut at = 24;
        let Some(head_len) = take_u64(&words, &mut at)
            .and_then(|roots| roots.checked_mul(8))
            .and_then(|r| r.checked_add(40))
            .filter(|&h| h <= len)
        else {
            return Ok(None);
        };
        let head_len = usize::try_from(head_len).map_err(|_| LimboError::IntegerOverflow)?;
        let Some(head) = read_exact(disk, file, SEAL_BYTES, head_len)? else {
            return Ok(None);
        };
        let mut at = 0;
        let (Some(stamp), Some(list_len)) =
            (Stamp::decode(&head, &mut at), take_u64(&head, &mut at))
        else {
            return Ok(None);
        };
        let list_at = SEAL_BYTES.saturating_add(to_u64(at)?);
        let Some(pages_at) = list_at
            .checked_add(list_len)
            .filter(|&p| p <= SEAL_BYTES.saturating_add(len))
        else {
            return Ok(None);
        };
        let list_len = usize::try_from(list_len).map_err(|_| LimboError::IntegerOverflow)?;
        let Some(list) = read_exact(disk, file, list_at, list_len)? else {
            return Ok(None);
        };
        let (record, list_header_format, list_meta) =
            redo::decode_sealed_with_header_format_and_meta(&list)?;
        if record.ts != stamp.ts {
            return Err(corrupt(
                "sealed checkpoint journal redo record timestamp mismatch",
            ));
        }
        let list = record.ops;
        let rest = SEAL_BYTES.saturating_add(len).saturating_sub(pages_at);
        let entry_len = to_u64(ENTRY_BYTES)?;
        let rem = rest.checked_rem(entry_len).unwrap_or(entry_len);
        let (pages_bytes, causal_floor_sec) = if rem == 0 {
            (rest, 0u64)
        } else if rem == JOURNAL_CAUSAL_TRAILER_LEN {
            let trailer_len = usize::try_from(JOURNAL_CAUSAL_TRAILER_LEN)
                .map_err(|_| LimboError::IntegerOverflow)?;
            let trailer_at = SEAL_BYTES
                .saturating_add(len)
                .saturating_sub(JOURNAL_CAUSAL_TRAILER_LEN);
            let Some(trailer) = read_exact(disk, file, trailer_at, trailer_len)? else {
                return Ok(None);
            };
            let mut t_at = 0;
            if take_u64(&trailer, &mut t_at) != Some(JOURNAL_CAUSAL_TRAILER_MAGIC) {
                return Ok(None);
            }
            let Some(floor_sec) = take_u64(&trailer, &mut t_at) else {
                return Ok(None);
            };
            if floor_sec == 0 {
                return Err(corrupt(
                    "sealed checkpoint journal causal trailer floor_sec is zero",
                ));
            }
            (rest.saturating_sub(JOURNAL_CAUSAL_TRAILER_LEN), floor_sec)
        } else {
            return Ok(None);
        };
        let count = pages_bytes.checked_div(entry_len).unwrap_or(0);
        Ok(Some(Self {
            stamp,
            list,
            list_header_format,
            list_meta,
            causal_floor_sec,
            cut_pending,
            pages: JournalPages {
                file,
                at: pages_at,
                count,
            },
        }))
    }

    /// Writes a journal's pages over the data file in coalesced contiguous runs, flushed, then
    /// `stamp` as the header, flushed: a checkpoint's second half, and recovery's finishing of it.
    /// The pages are flushed before the header is written, so a header found on reopen says its
    /// pages are in the file (AUDIT 7.5).
    fn apply(disk: &dyn Disk, stamp: &Stamp, pages: &JournalPages) -> Result<()> {
        Self::apply_paced(disk, stamp, pages, false, None)
    }

    fn apply_paced(
        disk: &dyn Disk,
        stamp: &Stamp,
        pages: &JournalPages,
        cut_pending: bool,
        pace_hook: Option<&RecoveryPaceHook>,
    ) -> Result<()> {
        let entry_len = to_u64(ENTRY_BYTES)?;
        let max_entries = journal_chunk_bytes()
            .checked_div(ENTRY_BYTES)
            .unwrap_or(1)
            .max(1);
        let read_cap = max_entries.checked_mul(ENTRY_BYTES).unwrap_or(ENTRY_BYTES);
        let write_cap = max_entries.checked_mul(PAGE_SIZE).unwrap_or(PAGE_SIZE);
        let mut read_buf = Vec::new();
        read_buf
            .try_reserve_exact(read_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut run_buf = Vec::new();
        run_buf
            .try_reserve_exact(write_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut run_start: Option<u64> = None;
        let mut run_next: u64 = 0;

        let mut i = 0u64;
        while i < pages.count {
            let take = usize::try_from(pages.count.saturating_sub(i))
                .unwrap_or(max_entries)
                .min(max_entries);
            let want_bytes = take
                .checked_mul(ENTRY_BYTES)
                .ok_or(LimboError::IntegerOverflow)?;
            let at = i
                .checked_mul(entry_len)
                .and_then(|o| o.checked_add(pages.at))
                .ok_or(LimboError::IntegerOverflow)?;
            read_buf.resize(want_bytes, 0);
            if disk.read_at(pages.file, at, &mut read_buf)? != want_bytes {
                return Err(corrupt("a checkpoint journal's page past its file's end"));
            }
            for e in 0..take {
                let start = e
                    .checked_mul(ENTRY_BYTES)
                    .ok_or(LimboError::IntegerOverflow)?;
                let end = start
                    .checked_add(ENTRY_BYTES)
                    .ok_or(LimboError::IntegerOverflow)?;
                let entry = read_buf
                    .get(start..end)
                    .ok_or_else(|| corrupt("a checkpoint journal's page cut short"))?;
                let mut head = 0;
                let no = take_u64(entry, &mut head)
                    .filter(|no| (1..=stamp.allocated).contains(no))
                    .ok_or_else(|| {
                        corrupt("a checkpoint journal's page past the pages handed out")
                    })?;
                let page = entry
                    .get(head..)
                    .ok_or_else(|| corrupt("a checkpoint journal's page cut short"))?;
                let extends_run = run_start.is_some()
                    && no == run_next
                    && run_buf.len().saturating_add(PAGE_SIZE) <= write_cap;
                if !extends_run {
                    if let Some(first_no) = run_start.take() {
                        disk.write_at(File::Data, page_offset(first_no)?, &run_buf)?;
                        run_buf.clear();
                    }
                    run_start = Some(no);
                    run_next = no;
                }
                run_buf.extend_from_slice(page);
                run_next = run_next.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                if let Some(hook) = pace_hook {
                    hook(u64::try_from(PAGE_SIZE).unwrap_or(4096));
                }
            }
            i = i
                .checked_add(to_u64(take)?)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        if let Some(first_no) = run_start.take() {
            disk.write_at(File::Data, page_offset(first_no)?, &run_buf)?;
            run_buf.clear();
        }
        disk.sync(File::Data)?;
        // An older writer could publish an oversized journal, then fail to write its header.
        // Keep that durable journal as the recovery source. Checkpoint refuses this catalog
        // before switching redo turns or overwriting either journal (T-T1.3.1).
        if stamp.roots.len() > HEADER_ROOT_SLOTS {
            return Ok(());
        }
        Database::write_header_with_flags(disk, stamp, cut_pending)?;
        disk.sync(File::Data)
    }
}

/// Stack scratch for one parallel commit's compressed redo: LZ4's worst-case output for the
/// largest cell a page holds (`page::MAX_CELL`), so a point commit whose row fits a page
/// compresses without a lock or the credit budget.
const INLINE_LZ4_BYTES: usize = lz4_flex::block::get_maximum_output_size(super::page::MAX_CELL);

/// Backing budget for off-lock `MAGIC_V2` LZ4 compression scratch buffers
/// (`docs/design/engine.md §16.1`).
enum ScratchBudget {
    Shared(Arc<dyn Source>),
    Local,
}

struct CachedLz4Scratch {
    buf: Vec<u8>,
    buf_charged: u64,
    table_credit: u64,
}

/// Budget-charged, reclaim-registered reusable pool of LZ4 compression scratch buffers
/// (`docs/design/engine.md §16.1`, `CLAUDE.md §2`). Borrowed by lifetime on the hot commit path
/// (`Lz4ScratchGuard<'a>`): zero `Arc` refcount churn and zero steady-state reallocations.
struct Lz4ScratchInner {
    budget: ScratchBudget,
    max_cached: usize,
    charged: AtomicU64,
    cached: Mutex<Vec<CachedLz4Scratch>>,
    _reclaim: Option<ReclaimGuard>,
}

impl Lz4ScratchInner {
    fn new(source: Option<Arc<dyn Source>>, max_cached: usize) -> Arc<Self> {
        match source {
            Some(source) => Arc::new_cyclic(|weak: &Weak<Self>| {
                let weak = weak.clone();
                let guard = memory::register_reclaimer(Arc::new(move || {
                    weak.upgrade().map_or(0, |pool| pool.reclaim_idle())
                }));
                Self {
                    budget: ScratchBudget::Shared(source),
                    max_cached,
                    charged: AtomicU64::new(0),
                    cached: Mutex::new(Vec::new()),
                    _reclaim: Some(guard),
                }
            }),
            None => Arc::new(Self {
                budget: ScratchBudget::Local,
                max_cached,
                charged: AtomicU64::new(0),
                cached: Mutex::new(Vec::new()),
                _reclaim: None,
            }),
        }
    }

    fn charged_bytes(&self) -> u64 {
        self.charged.load(Ordering::Acquire)
    }

    fn try_reserve(&self, bytes: u64, local_budget: &Budget) -> bool {
        if bytes == 0 {
            return true;
        }
        match &self.budget {
            ScratchBudget::Shared(source) => {
                match source.take("a redo record's compression buffer", bytes) {
                    Ok(()) => {
                        self.charged.fetch_add(bytes, Ordering::AcqRel);
                        true
                    }
                    Err(LimboError::MemoryBudget(_)) => {
                        if !source.reclaims_on_refusal()
                            && memory::reclaim_idle_credits() > 0
                            && source
                                .take("a redo record's compression buffer", bytes)
                                .is_ok()
                        {
                            self.charged.fetch_add(bytes, Ordering::AcqRel);
                            return true;
                        }
                        false
                    }
                    Err(_) => false,
                }
            }
            ScratchBudget::Local => {
                let try_take = || {
                    let avail = local_budget.limit().saturating_sub(local_budget.held());
                    self.charged
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                            cur.checked_add(bytes).filter(|&after| after <= avail)
                        })
                        .is_ok()
                };
                if try_take() {
                    return true;
                }
                if self.reclaim_idle() > 0 {
                    return try_take();
                }
                false
            }
        }
    }

    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let _ = self
            .charged
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(bytes))
            });
        if let ScratchBudget::Shared(source) = &self.budget {
            source.give(bytes);
        }
    }

    /// Frees every cached idle buffer BEFORE refunding its exact capacity and retained table credit
    /// (`engine.md §16.4`).
    fn reclaim_idle(&self) -> u64 {
        let entries = std::mem::take(&mut *self.cached.lock());
        if entries.is_empty() {
            return 0;
        }
        let freed = entries.iter().fold(0u64, |acc, e| {
            acc.saturating_add(e.buf_charged)
                .saturating_add(e.table_credit)
        });
        drop(entries);
        self.release(freed);
        freed
    }

    fn return_or_drop(
        &self,
        mut buf: Vec<u8>,
        buf_charged: u64,
        table_credit: u64,
        needed_cap: usize,
    ) {
        buf.clear();
        let cap = buf.capacity();
        if cap > 0
            && cap <= needed_cap.saturating_mul(4)
            && !memory::has_waiters()
            && self.max_cached > 0
        {
            let mut cached = self.cached.lock();
            if cached.len() < self.max_cached {
                cached.push(CachedLz4Scratch {
                    buf,
                    buf_charged,
                    table_credit,
                });
                return;
            }
        }
        drop(buf);
        self.release(buf_charged.saturating_add(table_credit));
    }

    /// The parallel commit path's frame for a redo of any size, in the `FLAG_LZ4` / `FLAG_RAW`
    /// format [`Self::prepare_frame`] writes. LZ4 is skipped below one hardware cache line, where
    /// zeroing its 8 KiB hash table dominates. A payload whose LZ4 worst case fits `stack`
    /// compresses there without `self.cached`; a larger one compresses into budgeted heap scratch
    /// that `heap` holds until the commit has appended it. Either way LZ4's hash table, which
    /// `lz4_flex` allocates on every call, is charged to the budget while it lives, and a budget
    /// without room for it gets `FLAG_RAW`. `stack` is filled lazily, so a payload below a cache
    /// line pays no zero-fill.
    fn prepare_frame_fast<'b, 'g: 'b>(
        &'g self,
        raw: &[u8],
        op_count: u32,
        local_budget: &Budget,
        stack: &'b mut Option<[u8; INLINE_LZ4_BYTES]>,
        heap: &'b mut Option<Lz4ScratchGuard<'g>>,
    ) -> Result<(PreparedFrame, FastRedoPayload<'b>)> {
        let min_lz4_bytes = core::mem::size_of::<super::version::CachePadded<u8>>();
        if raw.len() < min_lz4_bytes || op_count == 0 {
            return Ok((
                PreparedFrame::prepare_raw(raw, op_count)?,
                FastRedoPayload::Raw,
            ));
        }
        let max_out = lz4_flex::block::get_maximum_output_size(raw.len());
        if max_out > INLINE_LZ4_BYTES {
            let (frame, compressed) = self.prepare_frame(raw, op_count, local_budget)?;
            return Ok(match compressed {
                Some(guard) => (frame, FastRedoPayload::Slice(heap.insert(guard).as_slice())),
                None => (frame, FastRedoPayload::Raw),
            });
        }
        let raw_frame = || -> Result<(PreparedFrame, FastRedoPayload<'b>)> {
            Ok((
                PreparedFrame::prepare_raw(raw, op_count)?,
                FastRedoPayload::Raw,
            ))
        };
        let Ok(table) = u64::try_from(redo::lz4_table_bytes(raw.len())) else {
            return raw_frame();
        };
        if !self.try_reserve(table, local_budget) {
            return raw_frame();
        }
        let stack_buf = stack.insert([0u8; INLINE_LZ4_BYTES]);
        let Some(dst) = stack_buf.get_mut(..max_out) else {
            self.release(table);
            return raw_frame();
        };
        let compressed = lz4_flex::block::compress_into(raw, dst);
        self.release(table);
        match compressed {
            Ok(n) if n > 0 && n < raw.len() => {
                if let Some(comp) = dst.get(..n) {
                    if let Ok(frame) = PreparedFrame::prepare_lz4(raw.len(), comp, op_count) {
                        return Ok((frame, FastRedoPayload::Slice(comp)));
                    }
                }
                raw_frame()
            }
            _ => raw_frame(),
        }
    }

    /// Compresses `raw` off-lock with `lz4_flex::block::compress_into` strictly inside the memory
    /// budget, emitting `FLAG_LZ4` iff `compressed_len < raw.len()`, and falling back cleanly to
    /// `FLAG_RAW` with zero commit refusal on `MemoryBudget` (`docs/design/engine.md §16.1`).
    fn prepare_frame<'a>(
        &'a self,
        raw: &[u8],
        op_count: u32,
        local_budget: &Budget,
    ) -> Result<(PreparedFrame, Option<Lz4ScratchGuard<'a>>)> {
        // LZ4 Block Format Specification §"Parsing restrictions" (MFLIMIT = 12): an input shorter
        // than 13 bytes (1 token + 4-byte match + 2-byte offset + 5-byte end literals) cannot
        // compress strictly smaller than `raw.len()`.
        const LZ4_MIN_COMPRESSIBLE_BYTES: usize = 13;
        if raw.len() < LZ4_MIN_COMPRESSIBLE_BYTES || op_count == 0 {
            return Ok((PreparedFrame::prepare_raw(raw, op_count)?, None));
        }
        let max_out = lz4_flex::block::get_maximum_output_size(raw.len());
        let table_bytes = redo::lz4_table_bytes(raw.len());
        let Ok(table_u64) = u64::try_from(table_bytes) else {
            return Ok((PreparedFrame::prepare_raw(raw, op_count)?, None));
        };

        let CachedLz4Scratch {
            mut buf,
            buf_charged: old_buf_charged,
            table_credit: cached_table,
        } = self.cached.lock().pop().unwrap_or(CachedLz4Scratch {
            buf: Vec::new(),
            buf_charged: 0,
            table_credit: 0,
        });
        let old_cap = buf.capacity();
        let grow_delta = max_out.saturating_sub(old_cap);
        let table_delta = table_u64.saturating_sub(cached_table);
        let Some(need) = u64::try_from(grow_delta)
            .ok()
            .and_then(|g| g.checked_add(table_delta))
        else {
            drop(buf);
            self.release(old_buf_charged.saturating_add(cached_table));
            return Ok((PreparedFrame::prepare_raw(raw, op_count)?, None));
        };

        if !self.try_reserve(need, local_budget) {
            drop(buf);
            self.release(old_buf_charged.saturating_add(cached_table));
            return Ok((PreparedFrame::prepare_raw(raw, op_count)?, None));
        }

        let held_table = cached_table.saturating_add(table_delta);
        let buf_charged = if max_out > old_cap {
            buf.clear();
            let expected_cap = old_cap.saturating_add(grow_delta);
            let expected_u64 = u64::try_from(expected_cap).unwrap_or(u64::MAX);
            if buf.try_reserve_exact(max_out).is_err() {
                drop(buf);
                self.release(expected_u64.saturating_add(held_table));
                return Ok((PreparedFrame::prepare_raw(raw, op_count)?, None));
            }
            let actual_cap = buf.capacity();
            if actual_cap > expected_cap {
                let surplus_u64 =
                    u64::try_from(actual_cap.saturating_sub(expected_cap)).unwrap_or(u64::MAX);
                if !self.try_reserve(surplus_u64, local_budget) {
                    drop(buf);
                    self.release(expected_u64.saturating_add(held_table));
                    return Ok((PreparedFrame::prepare_raw(raw, op_count)?, None));
                }
                u64::try_from(actual_cap).unwrap_or(u64::MAX)
            } else {
                expected_u64
            }
        } else {
            old_buf_charged
        };

        buf.resize(max_out, 0);
        let compressed = lz4_flex::block::compress_into(raw, &mut buf);

        match compressed {
            Ok(n) if n > 0 && n < raw.len() => {
                buf.truncate(n);
                match PreparedFrame::prepare_lz4(raw.len(), &buf, op_count) {
                    Ok(frame) => Ok((
                        frame,
                        Some(Lz4ScratchGuard {
                            pool: self,
                            buf,
                            buf_charged,
                            table_credit: held_table,
                            needed_cap: max_out,
                        }),
                    )),
                    Err(_) => {
                        self.return_or_drop(buf, buf_charged, held_table, max_out);
                        Ok((PreparedFrame::prepare_raw(raw, op_count)?, None))
                    }
                }
            }
            _ => {
                self.return_or_drop(buf, buf_charged, held_table, max_out);
                Ok((PreparedFrame::prepare_raw(raw, op_count)?, None))
            }
        }
    }
}

impl Drop for Lz4ScratchInner {
    fn drop(&mut self) {
        self.reclaim_idle();
    }
}

/// Lifetime-borrowed RAII guard owning one compressed `MAGIC_V2` payload buffer (`engine.md §16.1`).
/// Frees/returns `buf` BEFORE refunding its exact capacity on drop.
struct Lz4ScratchGuard<'a> {
    pool: &'a Lz4ScratchInner,
    buf: Vec<u8>,
    buf_charged: u64,
    table_credit: u64,
    needed_cap: usize,
}

impl Lz4ScratchGuard<'_> {
    fn as_slice(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for Lz4ScratchGuard<'_> {
    fn drop(&mut self) {
        let buf = std::mem::take(&mut self.buf);
        self.pool
            .return_or_drop(buf, self.buf_charged, self.table_credit, self.needed_cap);
    }
}

/// Process-wide lazy bounded background checkpointer pool (`AC-T1.14.8`, `no-picked-constants`,
/// `event-driven`): spawns `0` threads at startup and scales up to `available_parallelism()`
/// workers shared across all open `Versioned` databases so 256+ groups stay within `O(cores)` OS
/// threads instead of spawning one `amphora-vckpt` thread per database.
struct BgCkptPool {
    state: parking_lot::Mutex<BgCkptPoolState>,
    cv: parking_lot::Condvar,
    max_workers: usize,
}

struct BgCkptPoolState {
    queue: VecDeque<Arc<BgCkptState>>,
    spawned: usize,
    idle: usize,
}

impl BgCkptPool {
    fn global() -> &'static Self {
        static POOL: OnceLock<BgCkptPool> = OnceLock::new();
        POOL.get_or_init(|| {
            let max_workers = std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1);
            BgCkptPool {
                state: parking_lot::Mutex::new(BgCkptPoolState {
                    queue: VecDeque::new(),
                    spawned: 0,
                    idle: 0,
                }),
                cv: parking_lot::Condvar::new(),
                max_workers,
            }
        })
    }

    fn enqueue(&'static self, target: Arc<BgCkptState>) {
        let should_spawn = {
            let mut st = self.state.lock();
            st.queue.push_back(target);
            if st.queue.len() > st.idle && st.spawned < self.max_workers {
                st.spawned = st.spawned.saturating_add(1);
                true
            } else {
                false
            }
        };
        if should_spawn {
            let spawn_res = std::thread::Builder::new()
                .name("amphora-vckpt".into())
                .spawn(move || self.worker_loop());
            if spawn_res.is_err() {
                let mut st = self.state.lock();
                st.spawned = st.spawned.saturating_sub(1);
            }
        }
        self.cv.notify_one();
    }

    fn worker_loop(&'static self) {
        let mut bg_descender = Descender::new();
        loop {
            let target = {
                let mut st = self.state.lock();
                loop {
                    if let Some(item) = st.queue.pop_front() {
                        break item;
                    }
                    st.idle = st.idle.saturating_add(1);
                    self.cv.wait(&mut st);
                    st.idle = st.idle.saturating_sub(1);
                }
            };
            run_bg_ckpt_state(&target, &mut bg_descender);
        }
    }
}

fn run_bg_ckpt_state(worker_state: &Arc<BgCkptState>, bg_descender: &mut Descender) {
    loop {
        let run_collect = {
            let mut inner = worker_state.inner.lock();
            if inner.stop || (!inner.due && !inner.collect_due) {
                inner.in_flight = false;
                worker_state.queued.store(false, Ordering::Release);
                worker_state.done_cv.notify_all();
                return;
            }
            inner.in_flight = true;
            inner.due = false;
            let collect = std::mem::take(&mut inner.collect_due);
            worker_state.wake_pending.store(false, Ordering::Release);
            collect
        };
        let Some(db) = worker_state.weak.upgrade() else {
            let mut inner = worker_state.inner.lock();
            inner.in_flight = false;
            inner.stop = true;
            worker_state.queued.store(false, Ordering::Release);
            worker_state.done_cv.notify_all();
            return;
        };
        let mut ran_checkpoint = false;
        if db.is_checkpoint_due() {
            if let Some(mut last) = db.last.try_lock() {
                if db.is_checkpoint_due() {
                    if let Err(error) = db
                        .checkpoint_locked(&mut last)
                        .and_then(|_| db.v.pool.reclaim())
                    {
                        tracing::warn!(
                            target: "amphora.versioned",
                            event = "checkpoint_refused",
                            %error,
                            "a background checkpoint the redo log made due was refused"
                        );
                    } else {
                        worker_state.runs.fetch_add(1, Ordering::Relaxed);
                        ran_checkpoint = true;
                    }
                }
            }
        }
        if (run_collect || ran_checkpoint)
            && (db.v.versioned_rows() > 0
                || db.v.has_pending_drops()
                || db.v.sealed_undo_bytes() > 0)
        {
            db.collect_if_idle(bg_descender);
        }
        drop(db);
        {
            let mut inner = worker_state.inner.lock();
            inner.generation = inner.generation.wrapping_add(1);
            worker_state.done_cv.notify_all();
            if inner.stop || (!inner.due && !inner.collect_due) {
                inner.in_flight = false;
                worker_state.queued.store(false, Ordering::Release);
                worker_state.done_cv.notify_all();
                return;
            }
        }
    }
}

/// Event-driven background checkpointer state (`CLAUDE.md §2`, `event-driven`): writers enqueue
/// work onto [`BgCkptPool`] when `redo.logged() >= checkpointed` and apply bounded backpressure
/// only when redo reaches the CLRS §17.4 `2 * threshold` ceiling.
struct BgCkptState {
    weak: Weak<Database>,
    wake_pending: AtomicBool,
    queued: AtomicBool,
    runs: AtomicU64,
    inner: parking_lot::Mutex<BgCkptInner>,
    done_cv: parking_lot::Condvar,
}

struct BgCkptInner {
    due: bool,
    collect_due: bool,
    in_flight: bool,
    stop: bool,
    generation: u64,
}

struct BgCheckpointer {
    state: Arc<BgCkptState>,
}

impl BgCheckpointer {
    fn schedule(&self) {
        if !self.state.queued.swap(true, Ordering::AcqRel) {
            BgCkptPool::global().enqueue(Arc::clone(&self.state));
        }
    }

    fn wake(&self) {
        if !self.state.wake_pending.load(Ordering::Acquire)
            && !self.state.wake_pending.swap(true, Ordering::AcqRel)
        {
            let stopped = {
                let mut inner = self.state.inner.lock();
                if inner.stop {
                    true
                } else {
                    inner.due = true;
                    false
                }
            };
            if !stopped {
                self.schedule();
            }
        }
    }

    fn wake_collect(&self) {
        let should_schedule = {
            let mut inner = self.state.inner.lock();
            if inner.stop || inner.collect_due {
                false
            } else {
                inner.collect_due = true;
                true
            }
        };
        if should_schedule {
            self.schedule();
        }
    }

    fn wait_one_cycle(&self, still_above_ceiling: impl Fn() -> bool) {
        let mut inner = self.state.inner.lock();
        if inner.stop || !still_above_ceiling() {
            return;
        }
        inner.due = true;
        self.state.wake_pending.store(true, Ordering::Release);
        let needs_enqueue = !self.state.queued.swap(true, Ordering::AcqRel);
        let target_gen = inner.generation.wrapping_add(1);
        drop(inner);
        if needs_enqueue {
            BgCkptPool::global().enqueue(Arc::clone(&self.state));
        }
        let mut inner = self.state.inner.lock();
        while !inner.stop && inner.generation != target_gen && still_above_ceiling() {
            self.state.done_cv.wait(&mut inner);
        }
    }

    fn stop(&self) {
        let mut inner = self.state.inner.lock();
        inner.stop = true;
        self.state.done_cv.notify_all();
        while inner.in_flight {
            self.state.done_cv.wait(&mut inner);
        }
    }
}

#[repr(align(128))]
struct WakerShard {
    has_waiters: AtomicBool,
    wakers: parking_lot::Mutex<Vec<(Ts, Waker)>>,
}

impl WakerShard {
    fn new() -> Self {
        Self {
            has_waiters: AtomicBool::new(false),
            wakers: parking_lot::Mutex::new(Vec::new()),
        }
    }
}

/// Explicit sleep protocol states for [`DurableFlusher`] (`no-implicit-states`).
///
/// Dekker safety invariant: `run_loop` stores `FLUSHER_SLEEPING` (`SeqCst`) under `work.lock()`
/// before re-checking `owes_flush`/`has_waiters` and calling `work_cv.wait()`. Submitters publish
/// work (`SeqCst`), execute `fence(SeqCst)`, and at most one submitter transitions
/// `FLUSHER_SLEEPING -> FLUSHER_WAKING` (`SeqCst`) to acquire `work.lock()`, set `work.kicked`,
/// and call `work_cv.notify_one()`, eliminating the N-way mutex convoy with zero lost wakeups.
const FLUSHER_AWAKE: u8 = 0;
const FLUSHER_SLEEPING: u8 = 1;
const FLUSHER_WAKING: u8 = 2;

#[derive(Default)]
struct FlusherWork {
    stop: bool,
    kicked: bool,
    running: bool,
    enqueued: bool,
    runner_thread: Option<std::thread::ThreadId>,
    /// Tests hold the flusher at the top of its loop while this is set.
    #[cfg(test)]
    held: bool,
    /// The flusher is parked by `held`.
    #[cfg(test)]
    parked: bool,
}

/// Process-wide lazy bounded durable group-commit flusher pool (`AC-T1.14.8`,
/// `no-picked-constants`, `event-driven`): spawns `0` threads at startup and scales up to
/// `available_parallelism()` `amphora-vflush` workers shared across all open `Versioned`
/// databases so 256+ active groups stay within `O(cores)` OS threads instead of spawning one
/// `amphora-vflush` thread per database.
struct DurableFlushPool {
    state: parking_lot::Mutex<DurableFlushPoolState>,
    cv: parking_lot::Condvar,
    queued: AtomicUsize,
    max_workers: usize,
}

struct DurableFlushPoolState {
    queue: VecDeque<Arc<DurableFlusher>>,
    spawned: usize,
    idle: usize,
}

impl DurableFlushPool {
    fn global() -> &'static Self {
        static POOL: OnceLock<DurableFlushPool> = OnceLock::new();
        POOL.get_or_init(|| {
            let max_workers = std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1);
            DurableFlushPool {
                state: parking_lot::Mutex::new(DurableFlushPoolState {
                    queue: VecDeque::new(),
                    spawned: 0,
                    idle: 0,
                }),
                cv: parking_lot::Condvar::new(),
                queued: AtomicUsize::new(0),
                max_workers,
            }
        })
    }

    #[inline]
    fn has_queued(&self) -> bool {
        self.queued.load(Ordering::Relaxed) > 0
    }

    fn enqueue(&'static self, target: Arc<DurableFlusher>) -> Result<()> {
        let target_ptr = Arc::as_ptr(&target);
        let should_spawn = {
            let mut st = self.state.lock();
            st.queue.push_back(target);
            self.queued.store(st.queue.len(), Ordering::Relaxed);
            if st.queue.len() > st.idle && st.spawned < self.max_workers {
                st.spawned = st.spawned.saturating_add(1);
                true
            } else {
                false
            }
        };
        if should_spawn {
            let spawn_res = std::thread::Builder::new()
                .name("amphora-vflush".into())
                .spawn(move || self.worker_loop());
            if let Err(error) = spawn_res {
                let mut st = self.state.lock();
                st.spawned = st.spawned.saturating_sub(1);
                if st.spawned == 0 {
                    if let Some(pos) = st
                        .queue
                        .iter()
                        .rposition(|item| Arc::as_ptr(item) == target_ptr)
                    {
                        let _ = st.queue.remove(pos);
                    }
                    self.queued.store(st.queue.len(), Ordering::Relaxed);
                    return Err(LimboError::from(crate::error::CompletionError::IOError(
                        error.kind(),
                        "versioned storage: starting the durable flusher thread",
                    )));
                }
            }
        }
        self.cv.notify_one();
        Ok(())
    }

    fn worker_loop(&'static self) {
        loop {
            let target = {
                let mut st = self.state.lock();
                loop {
                    if let Some(item) = st.queue.pop_front() {
                        self.queued.store(st.queue.len(), Ordering::Relaxed);
                        break item;
                    }
                    st.idle = st.idle.saturating_add(1);
                    self.cv.wait(&mut st);
                    st.idle = st.idle.saturating_sub(1);
                }
            };
            target.run_cycle(self);
        }
    }
}

/// How to take back one registration, should its re-check find it need not wait.
#[derive(Clone, Copy)]
enum Undo {
    /// It pushed the shard's last entry.
    Pop,
    /// It lowered the entry at `at`, a waker it shares, from `ts`.
    Restore { at: usize, ts: Ts },
}

/// The built-in group-commit flusher's counters ([`Database::durable_flusher_stats`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DurableFlusherStats {
    /// Durable flushes the flusher ran.
    pub flushes: u64,
    /// Microseconds those flushes took, in all.
    pub flush_us: u64,
    /// Commit records the redo log made durable while those flushes ran.
    pub commits_flushed: u64,
}

/// Shared passive notification hub for [`DurableAdvanceSubscription`] observers.
struct DurableAdvanceHub {
    state: parking_lot::Mutex<DurableAdvanceState>,
    cv: parking_lot::Condvar,
}

struct DurableAdvanceState {
    durable_ts: Ts,
    error: Option<LimboError>,
    closed: bool,
    wakers: Vec<(u64, Waker)>,
    next_id: u64,
}

impl DurableAdvanceHub {
    fn new(initial_ts: Ts) -> Self {
        Self {
            state: parking_lot::Mutex::new(DurableAdvanceState {
                durable_ts: initial_ts,
                error: None,
                closed: false,
                wakers: Vec::new(),
                next_id: 1,
            }),
            cv: parking_lot::Condvar::new(),
        }
    }

    fn notify(&self, durable_ts: Ts, error: Option<&LimboError>, close: bool) {
        let woken: SmallVec<[Waker; 8]> = {
            let mut st = self.state.lock();
            let mut changed = false;
            if durable_ts > st.durable_ts {
                st.durable_ts = durable_ts;
                changed = true;
            }
            if let Some(err) = error {
                if st.error.is_none() {
                    st.error = Some(err.clone());
                    changed = true;
                }
            }
            if close && !st.closed {
                st.closed = true;
                changed = true;
            }
            if !changed {
                return;
            }
            self.cv.notify_all();
            st.wakers.drain(..).map(|(_, w)| w).collect()
        };
        for w in woken {
            w.wake();
        }
    }
}

/// Passive observer of [`Database::durable_published`] advances (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.3`).
///
/// Subscribing never requests a redo flush or bumps [`DurableFlusher::requested`]: it only observes
/// durable advances driven by commits, checkpoints, or explicit kicks.
pub struct DurableAdvanceSubscription {
    db: Weak<Database>,
    hub: Arc<DurableAdvanceHub>,
    seen: Ts,
    waker_id: Option<u64>,
}

impl DurableAdvanceSubscription {
    /// Current known durable watermark.
    #[inline]
    #[must_use]
    pub fn current(&self) -> Ts {
        let live = self.db.upgrade().map_or(0, |db| db.durable_published());
        let hub_ts = self.hub.state.lock().durable_ts;
        live.max(hub_ts)
    }

    /// Last watermark already returned by [`Self::try_advance`], [`Self::wait_next`],
    /// [`Self::wait_through`], or [`Self::poll_next`].
    #[inline]
    #[must_use]
    pub const fn seen(&self) -> Ts {
        self.seen
    }

    /// Returns `Ok(Some(ts))` immediately if durability has advanced past [`Self::seen`],
    /// `Ok(None)` if not yet, or `Err` if a durable flush failed.
    pub fn try_advance(&mut self) -> Result<Option<Ts>> {
        let mut st = self.hub.state.lock();
        if let Some(db) = self.db.upgrade() {
            let live = db.durable_published();
            if live > st.durable_ts {
                st.durable_ts = live;
            }
            if let Err(err) = db.durable_wait_error() {
                if st.error.is_none() {
                    st.error = Some(err);
                }
            }
        }
        if st.durable_ts > self.seen {
            self.seen = st.durable_ts;
            return Ok(Some(self.seen));
        }
        if let Some(err) = st.error.clone() {
            return Err(err);
        }
        Ok(None)
    }

    /// Blocks passively (zero polling, never triggers flushes) until durability advances strictly
    /// past [`Self::seen`] (`Ok(Some(ts))`), the database closes (`Ok(None)`), or a flush fails.
    pub fn wait_next(&mut self) -> Result<Option<Ts>> {
        let mut st = self.hub.state.lock();
        loop {
            if let Some(db) = self.db.upgrade() {
                let live = db.durable_published();
                if live > st.durable_ts {
                    st.durable_ts = live;
                }
                if let Err(err) = db.durable_wait_error() {
                    if st.error.is_none() {
                        st.error = Some(err);
                    }
                }
            }
            if st.durable_ts > self.seen {
                self.seen = st.durable_ts;
                return Ok(Some(self.seen));
            }
            if let Some(err) = st.error.clone() {
                return Err(err);
            }
            if st.closed {
                return Ok(None);
            }
            self.hub.cv.wait(&mut st);
        }
    }

    /// Blocks passively (zero polling, never triggers flushes) until durability reaches at least
    /// `target`, returning the observed durable watermark, or an error if flushing failed or the
    /// database closed before reaching `target`.
    pub fn wait_through(&mut self, target: Ts) -> Result<Ts> {
        let mut st = self.hub.state.lock();
        loop {
            if let Some(db) = self.db.upgrade() {
                let live = db.durable_published();
                if live > st.durable_ts {
                    st.durable_ts = live;
                }
                if let Err(err) = db.durable_wait_error() {
                    if st.error.is_none() {
                        st.error = Some(err);
                    }
                }
            }
            if st.durable_ts >= target {
                self.seen = self.seen.max(st.durable_ts);
                return Ok(st.durable_ts);
            }
            if let Some(err) = st.error.clone() {
                return Err(err);
            }
            if st.closed {
                return Err(LimboError::InternalError(
                    "versioned storage: database closed before durable advance reached target"
                        .into(),
                ));
            }
            self.hub.cv.wait(&mut st);
        }
    }

    /// Non-blocking async-friendly poll: returns `Ok(Some(ts))` if durability advanced past
    /// [`Self::seen`], `Err` on flush failure, or registers `waker` passively and returns `Ok(None)`.
    pub fn poll_next(&mut self, waker: &Waker) -> Result<Option<Ts>> {
        let mut st = self.hub.state.lock();
        if let Some(db) = self.db.upgrade() {
            let live = db.durable_published();
            if live > st.durable_ts {
                st.durable_ts = live;
            }
            if let Err(err) = db.durable_wait_error() {
                if st.error.is_none() {
                    st.error = Some(err);
                }
            }
        }
        if st.durable_ts > self.seen {
            self.seen = st.durable_ts;
            return Ok(Some(self.seen));
        }
        if let Some(err) = st.error.clone() {
            return Err(err);
        }
        if st.closed {
            return Ok(None);
        }
        let id = match self.waker_id {
            Some(id) => id,
            None => {
                let id = st.next_id;
                st.next_id = id.wrapping_add(1).max(1);
                self.waker_id = Some(id);
                id
            }
        };
        if let Some(slot) = st.wakers.iter_mut().find(|(existing, _)| *existing == id) {
            if !slot.1.will_wake(waker) {
                slot.1.clone_from(waker);
            }
        } else {
            st.wakers.push((id, waker.clone()));
        }
        Ok(None)
    }
}

impl Drop for DurableAdvanceSubscription {
    fn drop(&mut self) {
        if let Some(id) = self.waker_id {
            self.hub.state.lock().wakers.retain(|(wid, _)| *wid != id);
        }
        if let Some(db) = self.db.upgrade() {
            let _ =
                db.advance_subscribers_count
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                        Some(n.saturating_sub(1))
                    });
        }
    }
}

/// Observed return outcome for the commits released by a prior flush.
#[derive(Clone, Copy)]
enum ReturnSample {
    /// All `count` released commits returned within `dur` of that flush's end.
    Returned { dur: Duration, count: u64 },
    /// `count` released commits had not all returned before the following flush ended.
    Missed { count: u64 },
}

impl ReturnSample {
    #[inline]
    fn count(self) -> u64 {
        match self {
            Self::Returned { count, .. } | Self::Missed { count } => count,
        }
    }
}

/// Result of evaluating the single-wave break-even rule for `(waiting, missing)`.
enum SingleWaveHold {
    /// Holding until this deadline saves more returning client-time than waiting clients lose.
    Hold(Instant),
    /// All single-wave preconditions held (`expected_back < flush`), and holding was declined
    /// solely because `expected_back * waiting >= (flush - expected_back) * missing`.
    InequalityFailed { ended: Instant, flush: Duration },
    /// Preconditions were not met (no sample, `Missed`, `expected_back >= flush`, or `missing == 0`).
    NotEligible,
}

/// Per-probe baseline carried across coalescing and post-merge verification flushes.
#[derive(Clone, Copy)]
struct MergeProbe {
    base_commits: u64,
    base_ns: u64,
    prev_end: Instant,
    baseline_total: u64,
    next_cooldown_cap: u64,
    hold_timed_out: bool,
}

/// Explicit state machine for adaptive two-wave coalescing.
#[derive(Clone, Copy, Default)]
enum MergeProbeState {
    /// Normal single-wave operation with zero backoff (`cooldown_cap == 1`, `cooldown == 0`).
    #[default]
    Steady,
    /// Holding a stabilized two-wave split once (up to `ended + flush`) to coalesce both waves
    /// into one flush and verify Little's Law throughput against `(base_commits, base_ns)`.
    ProbingCoalesce(MergeProbe),
    /// First full wave released after a coalescing flush: holds up to `ended + flush` to measure
    /// `back_merged` and verify Little's Law before accepting, catching slow-merge
    /// (`back_merged >= flush`) on the first probe without oscillation.
    VerifyingMerged(MergeProbe),
    /// Exponentially backed off after a rejected probe or timeout without collecting `missing`
    /// (CLRS §17.4 doubling: `1, 2, 4, 8, ...`). Resets to [`Self::Steady`] when total wave
    /// concurrency shifts by `>= 2×` or `<= 0.5×` from `baseline_total`.
    BackedOff {
        cooldown: u64,
        cooldown_cap: u64,
        baseline_total: u64,
    },
}

/// What the last flushes say about holding the next one back for the clients just released.
///
/// Clients that commit, wait and commit again settle into two groups under plain group commit:
/// one returns while the other's flush runs, so every commit waits out two flushes. A flush held
/// until the released clients are back serves both groups at once, as PostgreSQL's `commit_delay`
/// does where an administrator sets it (REL_19_0 src/backend/access/transam/xlog.c `XLogFlush`);
/// here both the choice and the length of the hold are measured. Overlapping the two groups'
/// flushes on separate files is no substitute where the drive serves flushes in turn: on an Apple
/// M5 Max two `F_FULLFSYNC`s at once took 8.5 ms each, on two files or one, and one alone 4.3 ms.
#[derive(Default)]
struct Regroup {
    /// When the last flush ended, and how long it took.
    last: Option<(Instant, Duration)>,
    /// How long the flush before it took.
    before: Duration,
    /// Armed commit count for the active `regroup_at` window (`0` when unmeasured).
    released: u64,
    /// Return outcome of the flush before the last.
    back: Option<ReturnSample>,
    /// Return outcome of the flush before that: in a two-wave split (`A` vs `B`), `back` measures
    /// wave `B` while `prev_back` holds wave `A`'s most recent observation.
    prev_back: Option<ReturnSample>,
    /// Adaptive two-wave merger state machine.
    probe: MergeProbeState,
}

impl Regroup {
    /// Exact integer Little's Law cross-product: `merged_commits / merged_ns > base_commits / base_ns`.
    /// All inputs are `u64`, so widening to `u128` cannot overflow (`(2^64 - 1)^2 < 2^128 - 1`).
    #[inline]
    fn beats_baseline(
        merged_commits: u64,
        merged_ns: u64,
        base_commits: u64,
        base_ns: u64,
    ) -> bool {
        u128::from(merged_commits).saturating_mul(u128::from(base_ns))
            > u128::from(base_commits).saturating_mul(u128::from(merged_ns))
    }

    /// CLRS §17.4 exponential backoff transition (`cooldown = cap`, `next_cap = cap * 2`).
    #[inline]
    fn backoff_from(next_cooldown_cap: u64, baseline_total: u64) -> MergeProbeState {
        let cooldown = next_cooldown_cap.max(1);
        let cooldown_cap = cooldown.saturating_mul(2).max(1);
        MergeProbeState::BackedOff {
            cooldown,
            cooldown_cap,
            baseline_total,
        }
    }

    /// Whether total in-flight concurrency shifted by `>= 2×` or `<= 0.5×` from `baseline_total`.
    #[inline]
    fn concurrency_shifted(total: u64, baseline_total: u64) -> bool {
        total > 0
            && baseline_total > 0
            && (u128::from(total) >= u128::from(baseline_total).saturating_mul(2)
                || u128::from(total).saturating_mul(2) <= u128::from(baseline_total))
    }

    /// A flush took `took`, armed a return target for `released` commits (`0` when no clean
    /// target could be armed), and ended at `ended`; the clients the one before it released were
    /// all back `back` after that one ended (`None` if they had not all returned yet).
    fn flushed(&mut self, ended: Instant, took: Duration, released: u64, back: Option<Duration>) {
        let prev_released = self.released;
        self.before = self.last.map_or(Duration::ZERO, |(_, took)| took);
        self.last = Some((ended, took));
        self.released = released;
        self.prev_back = self.back;
        self.back = if prev_released > 0 {
            Some(match back {
                Some(dur) => ReturnSample::Returned {
                    dur,
                    count: prev_released,
                },
                None => ReturnSample::Missed {
                    count: prev_released,
                },
            })
        } else {
            None
        };
        self.probe = match self.probe {
            MergeProbeState::Steady => MergeProbeState::Steady,
            MergeProbeState::BackedOff {
                cooldown,
                cooldown_cap,
                baseline_total,
            } => MergeProbeState::BackedOff {
                cooldown,
                cooldown_cap,
                baseline_total,
            },
            MergeProbeState::ProbingCoalesce(p) => {
                let merged_ns =
                    u64::try_from(ended.saturating_duration_since(p.prev_end).as_nanos())
                        .unwrap_or(u64::MAX);
                if !p.hold_timed_out
                    && Self::beats_baseline(released, merged_ns, p.base_commits, p.base_ns)
                {
                    MergeProbeState::VerifyingMerged(MergeProbe {
                        prev_end: ended,
                        hold_timed_out: false,
                        ..p
                    })
                } else {
                    Self::backoff_from(p.next_cooldown_cap, p.baseline_total)
                }
            }
            MergeProbeState::VerifyingMerged(p) => {
                let merged_ns =
                    u64::try_from(ended.saturating_duration_since(p.prev_end).as_nanos())
                        .unwrap_or(u64::MAX);
                if !p.hold_timed_out
                    && Self::beats_baseline(released, merged_ns, p.base_commits, p.base_ns)
                {
                    MergeProbeState::Steady
                } else {
                    Self::backoff_from(p.next_cooldown_cap, p.baseline_total)
                }
            }
        };
    }

    /// Picks the recent return observation whose wave size best matches `missing`, breaking ties
    /// toward the newer `back` so workload changes take effect in one flush.
    fn select_sample(&self, missing: u64) -> Option<ReturnSample> {
        match (self.back, self.prev_back) {
            (Some(b), Some(p)) => {
                if p.count().abs_diff(missing) < b.count().abs_diff(missing) {
                    Some(p)
                } else {
                    Some(b)
                }
            }
            (Some(b), None) => Some(b),
            (None, Some(p)) => Some(p),
            (None, None) => None,
        }
    }

    /// Evaluates the single-wave break-even rule for `(waiting, missing)`: holds until at most
    /// `ended + flush * missing / (waiting + missing)` iff returning clients save more than waiting
    /// clients lose (`expected_back * waiting < (flush - expected_back) * missing`). Expected
    /// return time comes from [`Self::select_sample`], scaled up by `missing / back_count` when
    /// `missing > back_count` (never down below `back_dur`). Distinguishes precondition failures
    /// from declining solely on the break-even inequality so [`Self::plan_hold`] can evaluate the
    /// adaptive two-wave coalescer.
    fn evaluate_single_wave(&self, waiting: u64, missing: u64) -> SingleWaveHold {
        if missing == 0 {
            return SingleWaveHold::NotEligible;
        }
        let Some((ended, took)) = self.last else {
            return SingleWaveHold::NotEligible;
        };
        // One slow flush says little of the next: the shorter of the last two bounds the hold.
        let flush = took.min(self.before);
        let flush_ns = flush.as_nanos();
        let Some(ReturnSample::Returned {
            dur: back_dur,
            count: back_count,
        }) = self.select_sample(missing)
        else {
            return SingleWaveHold::NotEligible;
        };
        if back_count == 0 {
            return SingleWaveHold::NotEligible;
        }
        let back_ns = back_dur.as_nanos();
        let Some(scaled_ns) = back_ns
            .checked_mul(u128::from(missing))
            .and_then(|prod| prod.checked_div(u128::from(back_count)))
        else {
            return SingleWaveHold::NotEligible;
        };
        let expected_back_ns = back_ns.max(scaled_ns);
        if expected_back_ns >= flush_ns {
            return SingleWaveHold::NotEligible;
        }
        let Some(lost) = expected_back_ns.checked_mul(u128::from(waiting)) else {
            return SingleWaveHold::NotEligible;
        };
        let Some(saved) = flush_ns
            .saturating_sub(expected_back_ns)
            .checked_mul(u128::from(missing))
        else {
            return SingleWaveHold::NotEligible;
        };
        if lost >= saved {
            return SingleWaveHold::InequalityFailed { ended, flush };
        }
        let Some(until) = flush_ns
            .checked_mul(u128::from(missing))
            .and_then(|num| {
                u128::from(waiting)
                    .checked_add(u128::from(missing))
                    .and_then(|den| num.checked_div(den))
            })
            .and_then(|share| u64::try_from(share).ok())
            .and_then(|ns| ended.checked_add(Duration::from_nanos(ns)))
        else {
            return SingleWaveHold::NotEligible;
        };
        SingleWaveHold::Hold(until)
    }

    /// Single-wave break-even deadline alone (used by tests to assert single-wave behavior and
    /// compare the adaptive two-wave merger against the non-merging baseline).
    #[cfg(test)]
    fn hold_until(&self, waiting: u64, missing: u64) -> Option<Instant> {
        match self.evaluate_single_wave(waiting, missing) {
            SingleWaveHold::Hold(until) => Some(until),
            SingleWaveHold::InequalityFailed { .. } | SingleWaveHold::NotEligible => None,
        }
    }

    /// Plans a hold deadline for `(waiting, missing)` at `now`, combining single-wave break-even
    /// with the adaptive two-wave coalescing state machine.
    fn plan_hold(&mut self, waiting: u64, missing: u64, now: Instant) -> Option<Instant> {
        let total = waiting.saturating_add(missing);
        match self.probe {
            MergeProbeState::Steady => {}
            MergeProbeState::BackedOff { baseline_total, .. } => {
                if Self::concurrency_shifted(total, baseline_total) {
                    self.probe = MergeProbeState::Steady;
                }
            }
            MergeProbeState::ProbingCoalesce(p) | MergeProbeState::VerifyingMerged(p) => {
                if Self::concurrency_shifted(total, p.baseline_total) {
                    self.probe = MergeProbeState::Steady;
                }
            }
        }

        if missing == 0 {
            return None;
        }

        match &mut self.probe {
            MergeProbeState::ProbingCoalesce(p) | MergeProbeState::VerifyingMerged(p) => {
                if waiting == 0 {
                    return None;
                }
                let (ended, took) = self.last?;
                let flush = took.min(self.before);
                if flush.is_zero() {
                    return None;
                }
                let until = ended.checked_add(flush)?;
                if now >= until {
                    p.hold_timed_out = true;
                    return None;
                }
                return Some(until);
            }
            MergeProbeState::Steady | MergeProbeState::BackedOff { .. } => {}
        }

        match self.evaluate_single_wave(waiting, missing) {
            SingleWaveHold::Hold(until) => (now < until).then_some(until),
            SingleWaveHold::NotEligible => None,
            SingleWaveHold::InequalityFailed { ended, flush } => {
                // Pigeonhole: `waiting + missing == self.released` means only one wave is in
                // flight; a second wave exists iff `total > self.released`.
                if waiting == 0 || total <= self.released {
                    return None;
                }
                let (
                    Some(ReturnSample::Returned {
                        dur: back_dur,
                        count: r0,
                    }),
                    Some(ReturnSample::Returned {
                        dur: prev_back_dur, ..
                    }),
                ) = (self.back, self.prev_back)
                else {
                    return None;
                };
                if r0 == 0 || self.released == 0 || back_dur >= flush || prev_back_dur >= flush {
                    return None;
                }
                let until = ended.checked_add(flush)?;
                if now >= until {
                    return None;
                }
                let next_cooldown_cap = match &mut self.probe {
                    MergeProbeState::Steady => 1,
                    MergeProbeState::BackedOff {
                        cooldown,
                        cooldown_cap,
                        ..
                    } => {
                        if *cooldown > 0 {
                            *cooldown = cooldown.saturating_sub(1);
                            return None;
                        }
                        (*cooldown_cap).max(1)
                    }
                    MergeProbeState::ProbingCoalesce(_) | MergeProbeState::VerifyingMerged(_) => {
                        return None;
                    }
                };
                let (_, took1) = self.last?;
                let base_commits = r0.saturating_add(self.released);
                let base_ns =
                    u64::try_from(self.before.as_nanos().saturating_add(took1.as_nanos()))
                        .unwrap_or(u64::MAX);
                self.probe = MergeProbeState::ProbingCoalesce(MergeProbe {
                    base_commits,
                    base_ns,
                    prev_end: ended,
                    baseline_total: total,
                    next_cooldown_cap,
                    hold_timed_out: false,
                });
                Some(until)
            }
        }
    }

    /// Records whether an active hold collected all `missing` commits before its deadline.
    fn finish_hold(&mut self, collected_all: bool) {
        if collected_all {
            return;
        }
        match &mut self.probe {
            MergeProbeState::ProbingCoalesce(p) | MergeProbeState::VerifyingMerged(p) => {
                p.hold_timed_out = true;
            }
            MergeProbeState::Steady | MergeProbeState::BackedOff { .. } => {}
        }
    }
}

/// Bit layout of [`DurableFlusher::regrouped_us`]: high 16 bits hold the monotonic window
/// generation and low 48 bits hold either [`REGROUP_US_MASK`] (armed, waiting for `regroup_at`),
/// `0` when disarmed (`regroup_at == 0`), or the stamped elapsed microseconds in
/// `0..REGROUP_US_MASK` (~8.9 years before saturating to [`REGROUP_MAX_STAMP_US`]).
const REGROUP_GEN_SHIFT: u32 = 48;
const REGROUP_US_MASK: u64 = (1u64 << REGROUP_GEN_SHIFT).saturating_sub(1);
const REGROUP_GEN_MASK: u64 = (1u64 << (64u32.saturating_sub(REGROUP_GEN_SHIFT))).saturating_sub(1);
const REGROUP_MAX_STAMP_US: u64 = REGROUP_US_MASK.saturating_sub(1);

/// Built-in event-driven group-commit `F_FULLFSYNC` flusher shared by all synchronous
/// (`Statement::step`) and async (`Statement::step_with_waker`) SQL callers on a [`Database`]
/// (`T-T1.3.1`, `event-driven`, `no-shared-writes`).
///
/// Wakers are registered in cache-line-isolated shards deduplicated via [`Waker::will_wake`], so
/// 25,000+ concurrent in-flight statements sharing worker-thread wakers incur zero per-tx
/// allocations, zero `Waker::clone` refcount churn, and O(active threads) wakes per `F_FULLFSYNC`.
struct DurableFlusher {
    weak_db: Weak<Database>,
    waker_shards: Box<[WakerShard]>,
    flush_epoch: AtomicU64,
    flushes: AtomicU64,
    flush_us: AtomicU64,
    commits_flushed: AtomicU64,
    has_error: AtomicBool,
    /// Set `true` once a newer storage generation supersedes this `Database` (`install_snapshot`),
    /// immediately unblocking all waiting async/blocking durability callers.
    superseded: AtomicBool,
    error: parking_lot::Mutex<Option<LimboError>>,
    sleep_state: AtomicU8,
    sync_waiters: AtomicUsize,
    /// The newest commit a waiter or a kick asked to make durable. The flusher flushes only to
    /// meet it: a commit nobody waits on (`PRAGMA synchronous = OFF`, a deferred commit) stays
    /// buffered until a durable commit or read, a checkpoint or a close needs it (AC-NS.2.1).
    requested: AtomicU64,
    /// The commit by which as many are asked for as the last flush released ([`Regroup`]), `0`
    /// when disarmed; paired with `regrouped_us` (`(gen << 48) | us`, low 48 bits
    /// [`REGROUP_US_MASK`] while armed or `0` while disarmed) so stale `request()` calls cannot
    /// poison a newer window; and whether the flusher holds a flush back for it.
    regroup_at: AtomicU64,
    regrouped_us: AtomicU64,
    holding: AtomicBool,
    /// Commit target and active flag for a cold idle-to-active speculative hold (no waiter yet and
    /// no [`Regroup`] sample yet), kept separate from `regroup_at`/`regrouped_us` so [`Regroup`]'s
    /// return-time sampling is never disturbed.
    speculative_target: AtomicU64,
    holding_speculative: AtomicBool,
    started: Instant,
    regroup: parking_lot::Mutex<Regroup>,
    work: parking_lot::Mutex<FlusherWork>,
    work_cv: parking_lot::Condvar,
    done_cv: parking_lot::Condvar,
    /// Tests run this once inside [`DurableFlusher::register_waker`], between its first check
    /// and its push: the window in which a flush or a poison lands unseen by the first check.
    #[cfg(test)]
    before_push: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Tests run this once inside [`DurableFlusher::run_cycle`], between its idle wake and its
    /// sleep: the window in which a flush on another thread lands unseen by that wake.
    #[cfg(test)]
    after_idle_wake: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// [`DurableFlusher::wait_blocking`] callers parked on `done_cv`, for tests that must flush
    /// only once one is.
    #[cfg(test)]
    parked_sync_waiters: AtomicUsize,
}

impl DurableFlusher {
    fn start(db: &Arc<Database>) -> Arc<Self> {
        let shard_count = contention_shard_count();
        let waker_shards: Box<[WakerShard]> = (0..shard_count).map(|_| WakerShard::new()).collect();
        Arc::new(Self {
            weak_db: Arc::downgrade(db),
            waker_shards,
            flush_epoch: AtomicU64::new(0),
            flushes: AtomicU64::new(0),
            flush_us: AtomicU64::new(0),
            commits_flushed: AtomicU64::new(0),
            has_error: AtomicBool::new(false),
            superseded: AtomicBool::new(false),
            error: parking_lot::Mutex::new(None),
            sleep_state: AtomicU8::new(FLUSHER_SLEEPING),
            sync_waiters: AtomicUsize::new(0),
            requested: AtomicU64::new(0),
            regroup_at: AtomicU64::new(0),
            regrouped_us: AtomicU64::new(0),
            holding: AtomicBool::new(false),
            speculative_target: AtomicU64::new(0),
            holding_speculative: AtomicBool::new(false),
            started: Instant::now(),
            regroup: parking_lot::Mutex::new(Regroup::default()),
            work: parking_lot::Mutex::new(FlusherWork::default()),
            work_cv: parking_lot::Condvar::new(),
            done_cv: parking_lot::Condvar::new(),
            #[cfg(test)]
            before_push: parking_lot::Mutex::new(None),
            #[cfg(test)]
            after_idle_wake: parking_lot::Mutex::new(None),
            #[cfg(test)]
            parked_sync_waiters: AtomicUsize::new(0),
        })
    }

    #[inline]
    fn waker_shard_idx(&self, waker: &Waker) -> usize {
        let raw = u64::try_from(waker.data() as usize).unwrap_or(0);
        // Fibonacci hashing (Knuth, TAOCP vol. 3 §6.4): `2^64 / phi` rounded to odd, so the
        // multiply permutes the pointer's bits and spreads allocator-aligned wakers on every
        // pointer width.
        let mixed = raw.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 16;
        let len = u64::try_from(self.waker_shards.len()).unwrap_or(0);
        let idx = if len.is_power_of_two() {
            mixed & len.saturating_sub(1)
        } else {
            mixed.checked_rem(len).unwrap_or(0)
        };
        usize::try_from(idx).unwrap_or(0)
    }

    fn record_error(&self, err: &LimboError) {
        {
            let mut slot = self.error.lock();
            if slot.is_none() {
                *slot = Some(err.clone());
            }
        }
        self.has_error.store(true, Ordering::Release);
    }

    fn current_error(&self, redo: &Redo) -> Result<()> {
        redo.usable()?;
        if !self.has_error.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(self.error.lock().clone().unwrap_or_else(|| {
            LimboError::InternalError("versioned storage: durable flush failed".to_owned())
        }))
    }

    /// Whether a flush would make durable a commit someone asked for: one published past the
    /// durable watermark, or one a parallel epoch's unsettled seal still holds back.
    fn owes_flush(&self, db: &Database) -> bool {
        let durable = db.v.clock.durable_published();
        self.requested.load(Ordering::SeqCst) > durable
            && (db.v.clock.has_unsettled_seal() || db.v.clock.published() > durable)
    }

    /// Wakes every waiter `durable_ts` (or, with `force_all`, a failure) satisfies. Callers
    /// advance `durable_visible` or record the error first; the fence pairs with the one in
    /// [`DurableFlusher::register_waker`] (Dekker): a registration this scan misses sees the
    /// advance in its re-check.
    fn wake_ready(&self, durable_ts: Ts, force_all: bool) -> bool {
        atomic::fence(Ordering::SeqCst);
        let mut ready: SmallVec<[Waker; 32]> = SmallVec::new();
        for shard in &self.waker_shards {
            if !shard.has_waiters.load(Ordering::Acquire) {
                continue;
            }
            let mut list = shard.wakers.lock();
            let mut i = 0usize;
            while i < list.len() {
                let wake_now = force_all || list.get(i).is_some_and(|(ts, _)| *ts <= durable_ts);
                if wake_now {
                    let (_, w) = list.swap_remove(i);
                    ready.push(w);
                } else {
                    i = i.saturating_add(1);
                }
            }
            if list.is_empty() {
                shard.has_waiters.store(false, Ordering::Release);
            }
        }
        let woke_async = !ready.is_empty();
        // Advance `flush_epoch` AFTER draining coalesced wakers from all shards and BEFORE calling
        // `w.wake()` so any thread woken by this flush is guaranteed (happens-before) to observe a
        // newer `durable_flush_epoch()` and re-register sibling statements sharing the same waker.
        if woke_async {
            self.flush_epoch.fetch_add(1, Ordering::SeqCst);
        }
        for w in ready {
            w.wake();
        }
        if self.sync_waiters.load(Ordering::Acquire) > 0 {
            let _g = self.work.lock();
            self.done_cv.notify_all();
        }
        woke_async
    }

    /// Asks for a flush through `ts`. The request that brings cumulative write commits up to the
    /// last flush's `regroup_at` target records when those clients returned and wakes a flusher
    /// holding for them (using exact commit counts rather than strided parallel-epoch timestamps).
    #[inline]
    fn request(&self, db: &Database, ts: Ts) {
        if self.requested.load(Ordering::Acquire) < ts {
            self.requested.fetch_max(ts, Ordering::SeqCst);
        }
        let spec = self.speculative_target.load(Ordering::Acquire);
        if spec != 0 && db.v.clock.committed_commits() >= spec {
            self.wake_if_speculative_holding();
        }
        let raw = self.regrouped_us.load(Ordering::Acquire);
        if (raw & REGROUP_US_MASK) != REGROUP_US_MASK {
            return;
        }
        let at = self.regroup_at.load(Ordering::Acquire);
        if at == 0 || db.v.clock.committed_commits() < at {
            return;
        }
        let now_u48 = u64::try_from(self.started.elapsed().as_micros())
            .unwrap_or(REGROUP_MAX_STAMP_US)
            .min(REGROUP_MAX_STAMP_US);
        let stamped = (raw & !REGROUP_US_MASK) | now_u48;
        if self
            .regrouped_us
            .compare_exchange(raw, stamped, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
            && self.holding.load(Ordering::SeqCst)
        {
            let _g = self.work.lock();
            self.work_cv.notify_one();
        }
    }

    /// Holds a cold idle-to-active speculative flush of a single commit (with zero waiters yet and
    /// no [`Regroup`] return sample yet) event-driven for up to the [`Regroup`] break-even bound
    /// `last_sync / 2` (`waiting = 1`, `missing = 1`), waking immediately when a follow-up commit
    /// arrives (`request`) or any real waiter registers (`wake_if_speculative_holding`).
    fn hold_cold_speculative(&self, db: &Database) {
        let committed = db.v.clock.committed_commits();
        let waiting = committed.saturating_sub(db.v.clock.durable_commits());
        if waiting != 1 {
            return;
        }
        let Some(next_commit) = committed.checked_add(1) else {
            return;
        };
        let hold = db
            .redo
            .last_sync_duration()
            .checked_div(2)
            .unwrap_or(Duration::ZERO);
        if hold.is_zero() {
            std::thread::yield_now();
            return;
        }
        let Some(until) = Instant::now().checked_add(hold) else {
            return;
        };
        self.speculative_target.store(next_commit, Ordering::SeqCst);
        let mut work = self.work.lock();
        self.holding_speculative.store(true, Ordering::SeqCst);
        while db.v.clock.committed_commits() < next_commit
            && !self.has_waiters()
            && !work.stop
            && !self.has_error.load(Ordering::Acquire)
        {
            if self.work_cv.wait_until(&mut work, until).timed_out() {
                break;
            }
        }
        self.holding_speculative.store(false, Ordering::SeqCst);
        self.speculative_target.store(0, Ordering::SeqCst);
    }

    #[inline]
    fn wake_if_speculative_holding(&self) {
        if self.holding_speculative.load(Ordering::SeqCst) {
            let _g = self.work.lock();
            self.work_cv.notify_one();
        }
    }

    /// Holds the flush about to begin for the clients the last one released, while `regroup` says
    /// it pays: wakes early when all released commits return, and stops at `until` or stop.
    /// Returns `true` if `regroup` actively held this flush.
    fn hold_for_returning(&self, db: &Database, regroup: &mut Regroup) -> bool {
        let at = self.regroup_at.load(Ordering::Acquire);
        if at == 0 {
            return false;
        }
        let committed = db.v.clock.committed_commits();
        let missing = at.saturating_sub(committed);
        let waiting = committed.saturating_sub(db.v.clock.durable_commits());
        let Some(until) = regroup.plan_hold(waiting, missing, Instant::now()) else {
            return false;
        };
        let mut work = self.work.lock();
        self.holding.store(true, Ordering::SeqCst);
        while at.saturating_sub(db.v.clock.committed_commits()) > 0
            && !work.stop
            && !self.has_error.load(Ordering::Acquire)
        {
            if self.work_cv.wait_until(&mut work, until).timed_out() {
                break;
            }
        }
        self.holding.store(false, Ordering::SeqCst);
        drop(work);
        let collected_all = at.saturating_sub(db.v.clock.committed_commits()) == 0;
        regroup.finish_hold(collected_all);
        true
    }

    /// Tells `regroup` the flush that began at `began` ended with `released` commits durable, and
    /// counts its clients' return from `committed_commits() + released` unless still-in-flight
    /// clients from the prior flush already cover that window (`committed + released <= prev_at`).
    fn regroup_after(&self, db: &Database, regroup: &mut Regroup, began: Instant, released: u64) {
        let prev_at = self.regroup_at.load(Ordering::Acquire);
        let prev_raw = self.regrouped_us.load(Ordering::Acquire);
        let prev_us = prev_raw & REGROUP_US_MASK;
        let back = regroup
            .last
            .filter(|_| prev_at != 0 && prev_us != REGROUP_US_MASK)
            .map(|(ended, _)| {
                Duration::from_micros(prev_us)
                    .saturating_sub(ended.saturating_duration_since(self.started))
            });
        let committed = db.v.clock.committed_commits();
        let next_at = committed.saturating_add(released);
        let armed = if released == 0 || (prev_at != 0 && next_at <= prev_at) {
            0
        } else {
            released
        };
        regroup.flushed(Instant::now(), began.elapsed(), armed, back);
        let next_gen = (prev_raw >> REGROUP_GEN_SHIFT).wrapping_add(1) & REGROUP_GEN_MASK;
        let next_raw =
            (next_gen << REGROUP_GEN_SHIFT) | if armed > 0 { REGROUP_US_MASK } else { 0 };
        // Publish `regroup_at` strictly before the new generation in `regrouped_us`
        // (paired with `request()` loading `regrouped_us` Acquire before `regroup_at` Acquire).
        self.regroup_at
            .store(if armed > 0 { next_at } else { 0 }, Ordering::SeqCst);
        self.regrouped_us.store(next_raw, Ordering::SeqCst);
    }

    #[cfg(test)]
    #[inline]
    fn is_sleeping(&self) -> bool {
        self.sleep_state.load(Ordering::SeqCst) == FLUSHER_SLEEPING
    }

    fn enqueue_after_waking(self: &Arc<Self>) {
        let need_pool_push = {
            let mut work = self.work.lock();
            if work.stop {
                self.sleep_state.store(FLUSHER_SLEEPING, Ordering::SeqCst);
                self.done_cv.notify_all();
                return;
            }
            work.kicked = true;
            if work.running || work.enqueued {
                self.work_cv.notify_one();
                false
            } else {
                work.enqueued = true;
                true
            }
        };
        if need_pool_push {
            if let Err(err) = DurableFlushPool::global().enqueue(Arc::clone(self)) {
                {
                    let mut work = self.work.lock();
                    work.enqueued = false;
                    self.sleep_state.store(FLUSHER_SLEEPING, Ordering::SeqCst);
                }
                self.record_error(&err);
                self.wake_ready(Ts::MAX, true);
            }
        }
    }

    #[inline]
    fn kick_if_sleeping(self: &Arc<Self>) {
        atomic::fence(Ordering::SeqCst);
        if self.sleep_state.load(Ordering::Acquire) == FLUSHER_SLEEPING
            && self
                .sleep_state
                .compare_exchange(
                    FLUSHER_SLEEPING,
                    FLUSHER_WAKING,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            self.enqueue_after_waking();
        }
    }

    /// Registers `waker` to be woken once `ts` is durable or a flush fails. Only `Ok(false)`
    /// leaves it registered: a return of `Ok(true)` or `Err` takes back what this call added,
    /// so a caller that does not wait never pins a clone of its waker.
    fn register_waker(self: &Arc<Self>, db: &Database, ts: Ts, waker: &Waker) -> Result<bool> {
        if self.superseded.load(Ordering::Acquire) || db.v.clock.durable_published() >= ts {
            return Ok(true);
        }
        self.current_error(&db.redo)?;
        self.request(db, ts);
        #[cfg(test)]
        if let Some(hook) = self.before_push.lock().take() {
            hook();
        }
        let idx = self.waker_shard_idx(waker);
        let shard = self.waker_shards.get(idx).ok_or_else(|| {
            LimboError::InternalError(format!(
                "versioned storage: waker shard {idx} of {}",
                self.waker_shards.len()
            ))
        })?;
        let mut list = shard.wakers.lock();
        let shared = list
            .iter_mut()
            .enumerate()
            .find(|(_, (_, w))| w.will_wake(waker));
        let undo = match shared {
            Some((at, entry)) => {
                let before = entry.0;
                entry.0 = before.min(ts);
                Undo::Restore { at, ts: before }
            }
            None => {
                list.push((ts, waker.clone()));
                Undo::Pop
            }
        };
        shard.has_waiters.store(true, Ordering::SeqCst);
        atomic::fence(Ordering::SeqCst);
        // Dekker re-check, after the registration is visible: a flush that published `ts` before
        // it is seen here; one after it finds the entry. Under the shard lock, so taking the
        // entry back races no flusher drain.
        let settled =
            if self.superseded.load(Ordering::SeqCst) || db.v.clock.durable_published() >= ts {
                Ok(true)
            } else {
                self.current_error(&db.redo).map(|()| false)
            };
        if matches!(settled, Ok(false)) {
            drop(list);
            self.kick_if_sleeping();
            self.wake_if_speculative_holding();
            return settled;
        }
        match undo {
            Undo::Pop => {
                list.pop();
            }
            Undo::Restore { at, ts } => {
                if let Some(entry) = list.get_mut(at) {
                    entry.0 = ts;
                }
            }
        }
        if list.is_empty() {
            shard.has_waiters.store(false, Ordering::Release);
        }
        settled
    }

    /// Parks the flusher while a test holds it.
    #[cfg(test)]
    fn park_while_held(&self) {
        let mut work = self.work.lock();
        while work.held && !work.stop {
            work.parked = true;
            self.done_cv.notify_all();
            self.work_cv.wait(&mut work);
        }
        work.parked = false;
    }

    #[cfg(test)]
    fn hold_for_test(self: &Arc<Self>) {
        let need_push = {
            let mut work = self.work.lock();
            work.held = true;
            work.kicked = true;
            if work.running || work.enqueued {
                self.work_cv.notify_all();
                false
            } else {
                work.enqueued = true;
                self.sleep_state.store(FLUSHER_WAKING, Ordering::SeqCst);
                true
            }
        };
        if need_push {
            DurableFlushPool::global()
                .enqueue(Arc::clone(self))
                .expect("spawn durable flusher worker");
        }
        let mut work = self.work.lock();
        while !work.parked && !work.stop {
            self.done_cv.wait(&mut work);
        }
    }

    #[cfg(test)]
    fn wait_cycle_ended_for_test(&self) -> bool {
        let mut work = self.work.lock();
        while work.running || work.enqueued {
            self.done_cv.wait(&mut work);
        }
        work.stop
    }

    fn wait_blocking(self: &Arc<Self>, db: &Database, ts: Ts) -> Result<()> {
        if self.superseded.load(Ordering::Acquire) || db.v.clock.durable_published() >= ts {
            return Ok(());
        }
        self.current_error(&db.redo)?;
        self.request(db, ts);
        self.sync_waiters.fetch_add(1, Ordering::SeqCst);
        struct SyncWaitGuard<'a>(&'a AtomicUsize);
        impl Drop for SyncWaitGuard<'_> {
            fn drop(&mut self) {
                let _ = self.0.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                    Some(n.saturating_sub(1))
                });
            }
        }
        let _guard = SyncWaitGuard(&self.sync_waiters);
        self.kick_if_sleeping();
        self.wake_if_speculative_holding();
        let mut work = self.work.lock();
        loop {
            if self.superseded.load(Ordering::SeqCst) || db.v.clock.durable_published() >= ts {
                return Ok(());
            }
            self.current_error(&db.redo)?;
            if work.stop {
                // Database is tearing down: finish synchronously so no committed write returns
                // un-durable on shutdown.
                drop(work);
                let _ = db.flush_durable_through(ts)?;
                return Ok(());
            }
            if !work.running && !work.enqueued {
                work.kicked = true;
                work.enqueued = true;
                self.sleep_state.store(FLUSHER_WAKING, Ordering::SeqCst);
                drop(work);
                if let Err(err) = DurableFlushPool::global().enqueue(Arc::clone(self)) {
                    {
                        let mut w = self.work.lock();
                        w.enqueued = false;
                        self.sleep_state.store(FLUSHER_SLEEPING, Ordering::SeqCst);
                    }
                    self.record_error(&err);
                    self.wake_ready(Ts::MAX, true);
                    return Err(err);
                }
                work = self.work.lock();
                continue;
            }
            #[cfg(test)]
            self.parked_sync_waiters.fetch_add(1, Ordering::SeqCst);
            self.done_cv.wait(&mut work);
            #[cfg(test)]
            self.parked_sync_waiters.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Whether any waker or blocking waiter is waiting on a flush.
    fn has_waiters(&self) -> bool {
        self.sync_waiters.load(Ordering::SeqCst) > 0
            || self
                .waker_shards
                .iter()
                .any(|shard| shard.has_waiters.load(Ordering::SeqCst))
    }

    fn run_cycle(self: &Arc<Self>, pool: &'static DurableFlushPool) {
        struct RegroupGuard<'a> {
            slot: &'a parking_lot::Mutex<Regroup>,
            val: Option<Regroup>,
        }
        impl Drop for RegroupGuard<'_> {
            fn drop(&mut self) {
                if let Some(v) = self.val.take() {
                    *self.slot.lock() = v;
                }
            }
        }

        let mut woke_from_sleep = true;
        let mut regroup_guard = RegroupGuard {
            slot: &self.regroup,
            val: Some(std::mem::take(&mut *self.regroup.lock())),
        };
        {
            let mut work = self.work.lock();
            work.running = true;
            work.kicked = false;
            work.runner_thread = Some(std::thread::current().id());
            self.sleep_state.store(FLUSHER_AWAKE, Ordering::SeqCst);
        }
        loop {
            #[cfg(test)]
            self.park_while_held();
            let Some(db) = self.weak_db.upgrade() else {
                let mut work = self.work.lock();
                work.running = false;
                work.enqueued = false;
                work.runner_thread = None;
                self.sleep_state.store(FLUSHER_SLEEPING, Ordering::SeqCst);
                self.done_cv.notify_all();
                drop(work);
                self.wake_ready(Ts::MAX, true);
                return;
            };
            let errored = self.has_error.load(Ordering::Acquire);
            if !errored && self.owes_flush(&db) {
                if !pool.has_queued() {
                    let held_by_regroup = regroup_guard
                        .val
                        .as_mut()
                        .is_some_and(|r| self.hold_for_returning(&db, r));
                    if woke_from_sleep && !self.has_waiters() && !held_by_regroup {
                        self.hold_cold_speculative(&db);
                    }
                }
                woke_from_sleep = false;
                let durable_commits_before = db.v.clock.durable_commits();
                let target = db.v.clock.published();
                let t0 = Instant::now();
                let records_before = db.redo.counters().records;
                let res = db.flush_durable_through_waking(target, false);
                let us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                let records = db.redo.counters().records.saturating_sub(records_before);
                let flushed_commits =
                    db.v.clock
                        .durable_commits()
                        .saturating_sub(durable_commits_before);
                self.flushes.fetch_add(1, Ordering::Relaxed);
                self.flush_us.fetch_add(us, Ordering::Relaxed);
                self.commits_flushed.fetch_add(records, Ordering::Relaxed);
                if let Err(ref e) = res {
                    self.record_error(e);
                }
                if let Some(ref mut regroup) = regroup_guard.val {
                    self.regroup_after(&db, regroup, t0, flushed_commits);
                }
                let now_errored = self.has_error.load(Ordering::Acquire);
                let now_durable = db.v.clock.durable_published();
                db.notify_durable_advance(now_durable, res.as_ref().err());
                let woke_async = self.wake_ready(now_durable, now_errored);
                if res.is_ok() && (woke_async || db.v.clock.has_deferred_writers()) {
                    db.wake_background_collect_if_due();
                }
                drop(db);
                if !now_errored && pool.has_queued() {
                    let should_requeue = {
                        let mut work = self.work.lock();
                        if work.stop {
                            false
                        } else {
                            work.running = false;
                            work.enqueued = true;
                            work.runner_thread = None;
                            self.sleep_state.store(FLUSHER_WAKING, Ordering::SeqCst);
                            true
                        }
                    };
                    if should_requeue {
                        drop(regroup_guard);
                        if let Err(err) = pool.enqueue(Arc::clone(self)) {
                            {
                                let mut work = self.work.lock();
                                work.enqueued = false;
                                self.sleep_state.store(FLUSHER_SLEEPING, Ordering::SeqCst);
                                self.done_cv.notify_all();
                            }
                            self.record_error(&err);
                            self.wake_ready(Ts::MAX, true);
                        }
                        return;
                    }
                }
                continue;
            }
            let woken_through = db.v.clock.durable_published();
            let _ = self.wake_ready(woken_through, errored);
            #[cfg(test)]
            if let Some(hook) = self.after_idle_wake.lock().take() {
                hook();
            }
            let (done_cycle, stopped) = {
                let mut work = self.work.lock();
                if work.stop {
                    work.running = false;
                    work.enqueued = false;
                    work.runner_thread = None;
                    self.sleep_state.store(FLUSHER_AWAKE, Ordering::SeqCst);
                    self.done_cv.notify_all();
                    (true, true)
                } else {
                    work.kicked = false;
                    self.sleep_state.store(FLUSHER_SLEEPING, Ordering::SeqCst);
                    atomic::fence(Ordering::SeqCst);
                    let now_errored = self.has_error.load(Ordering::Acquire);
                    // A flush or a failure on another thread since the wake above leaves its
                    // waiters to this loop: wake them before sleeping, or none is left to.
                    let unwoken = self.has_waiters()
                        && (now_errored != errored
                            || db.v.clock.durable_published() > woken_through);
                    let more_work = unwoken || (!now_errored && self.owes_flush(&db));
                    // A hold set since the top of the loop parks there, or the test that set it
                    // waits on a sleeping flusher for good.
                    #[cfg(test)]
                    let more_work = more_work || work.held;
                    if more_work || work.kicked {
                        work.kicked = false;
                        self.sleep_state.store(FLUSHER_AWAKE, Ordering::SeqCst);
                        (false, false)
                    } else if let Some(last) = Arc::into_inner(db) {
                        // The last handle: the database's teardown stops this flusher, which sees
                        // `runner_thread == Some(current().id())` and returns without waiting on
                        // itself.
                        self.sleep_state.store(FLUSHER_AWAKE, Ordering::SeqCst);
                        drop(work);
                        drop(last);
                        let mut work = self.work.lock();
                        work.running = false;
                        work.enqueued = false;
                        work.runner_thread = None;
                        self.done_cv.notify_all();
                        drop(work);
                        self.wake_ready(Ts::MAX, true);
                        return;
                    } else {
                        // Truly idle: release worker back to pool while leaving `sleep_state` at
                        // `FLUSHER_SLEEPING` (or `FLUSHER_WAKING` if a concurrent submitter just
                        // won the CAS and is waiting on `self.work.lock()` to re-enqueue us).
                        work.running = false;
                        work.enqueued = false;
                        work.runner_thread = None;
                        self.done_cv.notify_all();
                        (true, false)
                    }
                }
            };
            if done_cycle {
                if stopped {
                    self.wake_ready(Ts::MAX, true);
                }
                return;
            }
        }
    }

    fn stop(self: &Arc<Self>) {
        let me = std::thread::current().id();
        {
            let mut work = self.work.lock();
            work.stop = true;
            self.work_cv.notify_all();
            self.done_cv.notify_all();
            if work.runner_thread == Some(me) {
                return;
            }
            while work.running || work.enqueued {
                self.done_cv.wait(&mut work);
            }
        }
        // Flush anything asked for while the flusher was asleep so clean close loses nothing.
        if let Some(db) = self.weak_db.upgrade() {
            if !self.has_error.load(Ordering::Acquire) && self.owes_flush(&db) {
                let target = db.v.clock.published();
                let res = db.flush_durable_through_waking(target, false);
                if let Err(ref e) = res {
                    self.record_error(e);
                }
                let now_durable = db.v.clock.durable_published();
                db.notify_durable_advance(now_durable, res.as_ref().err());
            }
        }
        self.wake_ready(Ts::MAX, true);
    }
}

/// A versioned database on a disk.
#[derive(Clone, Copy)]
struct HeaderVersion {
    ts: Ts,
    meta: HeaderMetadata,
}

struct HeaderOlder {
    entries: VecDeque<HeaderVersion>,
    charged: u64,
    pinned_for_commit: bool,
}

struct HeaderReserveGuard<'a> {
    history: &'a HeaderHistory,
    active: bool,
}

impl Drop for HeaderReserveGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.history.older.write().pinned_for_commit = false;
        }
    }
}

/// Lock-free MVCC committed database header store (`data-structures-first`, `no-shared-writes`).
///
/// The latest `(ts, HeaderMetadata)` lives inline in an all-atomic seqlock so `latest()` and
/// `at(read_ts)` with `read_ts >= latest_ts` execute with zero locks and zero allocations.
/// Superseded versions needed by older live snapshots live in `older` (strictly ascending by `ts`),
/// charged to `Versioned`'s memory budget and pruned against `Clock::low_watermark` / `gc_floor`.
struct HeaderHistory {
    seq: AtomicU64,
    latest_ts: AtomicU64,
    latest_words: [AtomicU64; 6],
    older: RwLock<HeaderOlder>,
}

impl HeaderHistory {
    fn new(initial: HeaderMetadata) -> Self {
        let [w0, w1, w2, w3, w4, w5] = initial.to_words();
        Self {
            seq: AtomicU64::new(0),
            latest_ts: AtomicU64::new(0),
            latest_words: [
                AtomicU64::new(w0),
                AtomicU64::new(w1),
                AtomicU64::new(w2),
                AtomicU64::new(w3),
                AtomicU64::new(w4),
                AtomicU64::new(w5),
            ],
            older: RwLock::new(HeaderOlder {
                entries: VecDeque::new(),
                charged: 0,
                pinned_for_commit: false,
            }),
        }
    }

    #[inline]
    fn spin_yield() {
        #[cfg(shuttle)]
        shuttle::thread::yield_now();
        #[cfg(not(shuttle))]
        std::hint::spin_loop();
    }

    #[inline]
    fn read_latest_seqlock(&self) -> (Ts, HeaderMetadata) {
        let [a0, a1, a2, a3, a4, a5] = &self.latest_words;
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                Self::spin_yield();
                continue;
            }
            let ts = self.latest_ts.load(Ordering::Acquire);
            let words = [
                a0.load(Ordering::Acquire),
                a1.load(Ordering::Acquire),
                a2.load(Ordering::Acquire),
                a3.load(Ordering::Acquire),
                a4.load(Ordering::Acquire),
                a5.load(Ordering::Acquire),
            ];
            atomic::fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Acquire);
            if s1 == s2 {
                return (ts, HeaderMetadata::from_words(words));
            }
        }
    }

    fn write_latest_seqlock(&self, ts: Ts, meta: HeaderMetadata) {
        let s = self.seq.load(Ordering::Relaxed);
        self.seq.store(s.wrapping_add(1), Ordering::Release);
        atomic::fence(Ordering::Release);
        self.latest_ts.store(ts, Ordering::Release);
        let [w0, w1, w2, w3, w4, w5] = meta.to_words();
        let [a0, a1, a2, a3, a4, a5] = &self.latest_words;
        a0.store(w0, Ordering::Release);
        a1.store(w1, Ordering::Release);
        a2.store(w2, Ordering::Release);
        a3.store(w3, Ordering::Release);
        a4.store(w4, Ordering::Release);
        a5.store(w5, Ordering::Release);
        self.seq.store(s.wrapping_add(2), Ordering::Release);
    }

    #[inline]
    fn latest(&self) -> HeaderMetadata {
        self.read_latest_seqlock().1
    }

    #[inline]
    fn at(&self, read_ts: Ts) -> HeaderMetadata {
        let (latest_ts, latest_meta) = self.read_latest_seqlock();
        if read_ts >= latest_ts {
            return latest_meta;
        }
        let older = self.older.read();
        let (cur_ts, cur_meta) = self.read_latest_seqlock();
        if read_ts >= cur_ts {
            return cur_meta;
        }
        let idx = older.entries.partition_point(|v| v.ts <= read_ts);
        if let Some(prev) = idx.checked_sub(1).and_then(|i| older.entries.get(i)) {
            prev.meta
        } else {
            older.entries.front().map_or(cur_meta, |v| v.meta)
        }
    }

    fn capacity_bytes(cap: usize) -> Result<u64> {
        let bytes = cap
            .checked_mul(size_of::<HeaderVersion>())
            .ok_or(LimboError::IntegerOverflow)?;
        u64::try_from(bytes).map_err(|_| LimboError::IntegerOverflow)
    }

    fn prune_entries(entries: &mut VecDeque<HeaderVersion>, latest_ts: Ts, lwm: Ts) {
        while entries.front().is_some() {
            let next_ts = entries.get(1).map_or(latest_ts, |v| v.ts);
            if next_ts <= lwm {
                let _ = entries.pop_front();
            } else {
                break;
            }
        }
    }

    fn shrink_if_empty(older: &mut HeaderOlder, budget: &Budget) {
        if !older.pinned_for_commit && older.entries.is_empty() && older.entries.capacity() > 0 {
            older.entries = VecDeque::new();
            let freed = std::mem::take(&mut older.charged);
            if freed > 0 {
                budget.credit_budget().give(freed);
            }
        }
    }

    /// Reserves space for one historical entry (charging `clock.budget()`) BEFORE redo logging so
    /// [`Self::publish`] after `redo.push_framed` is infallible.
    fn prepare_push(&self, clock: &Clock) -> Result<HeaderReserveGuard<'_>> {
        let lwm = clock.low_watermark();
        clock.advance_gc_floor(lwm);
        let lwm = clock.low_watermark().min(lwm);
        let budget = clock.budget();
        let mut older = self.older.write();
        let latest_ts = self.latest_ts.load(Ordering::Acquire);
        Self::prune_entries(&mut older.entries, latest_ts, lwm);
        // Enforce `older.charged == capacity_bytes(older.entries.capacity())` before reusing capacity.
        let current_actual = Self::capacity_bytes(older.entries.capacity())?;
        if current_actual > older.charged {
            let gap = current_actual.saturating_sub(older.charged);
            budget.credit_budget().take("header history", gap)?;
            older.charged = current_actual;
        } else if older.charged > current_actual {
            let surplus = older.charged.saturating_sub(current_actual);
            budget.credit_budget().give(surplus);
            older.charged = current_actual;
        }
        if older.entries.len() == older.entries.capacity() {
            let needed = older
                .entries
                .len()
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            let target_cap = older
                .entries
                .capacity()
                .checked_mul(2)
                .unwrap_or(needed)
                .max(needed)
                .checked_next_power_of_two()
                .unwrap_or(needed)
                .max(4);
            let want = Self::capacity_bytes(target_cap)?;
            let delta = want.saturating_sub(older.charged);
            if delta > 0 {
                budget.credit_budget().take("header history", delta)?;
            }
            if older.entries.try_reserve(1).is_err() {
                if delta > 0 {
                    budget.credit_budget().give(delta);
                }
                return Err(LimboError::OutOfMemory);
            }
            let actual = Self::capacity_bytes(older.entries.capacity())?;
            let now_charged = older.charged.saturating_add(delta);
            if actual > now_charged {
                let extra = actual.saturating_sub(now_charged);
                if let Err(err) = budget.credit_budget().take("header history", extra) {
                    if !older.pinned_for_commit && older.entries.is_empty() {
                        older.entries = VecDeque::new();
                    } else {
                        let min_cap = older
                            .entries
                            .len()
                            .saturating_add(usize::from(older.pinned_for_commit));
                        older.entries.shrink_to(min_cap);
                    }
                    let shrunk = Self::capacity_bytes(older.entries.capacity()).unwrap_or(0);
                    if now_charged > shrunk {
                        budget
                            .credit_budget()
                            .give(now_charged.saturating_sub(shrunk));
                        older.charged = shrunk;
                    } else {
                        older.charged = now_charged;
                    }
                    return Err(err);
                }
                older.charged = actual;
            } else {
                let surplus = now_charged.saturating_sub(actual);
                if surplus > 0 {
                    budget.credit_budget().give(surplus);
                }
                older.charged = actual;
            }
        }
        older.pinned_for_commit = true;
        Ok(HeaderReserveGuard {
            history: self,
            active: true,
        })
    }

    /// Publishes `(ts, meta)` as the newest committed header while archiving the superseded header
    /// for any live snapshot with `start < ts`.
    fn publish(
        &self,
        ts: Ts,
        meta: HeaderMetadata,
        clock: &Clock,
        mut guard: HeaderReserveGuard<'_>,
    ) {
        let lwm = clock.low_watermark();
        clock.advance_gc_floor(lwm);
        let lwm = clock.low_watermark().min(lwm);
        let mut older = self.older.write();
        let (prev_ts, prev_meta) = self.read_latest_seqlock();
        if ts > prev_ts && ts > lwm {
            older.entries.push_back(HeaderVersion {
                ts: prev_ts,
                meta: prev_meta,
            });
        }
        Self::prune_entries(&mut older.entries, ts, lwm);
        self.write_latest_seqlock(ts, meta);
        older.pinned_for_commit = false;
        guard.active = false;
        Self::shrink_if_empty(&mut older, clock.budget());
    }

    fn prune_with_lwm(&self, lwm: Ts, budget: &Budget) {
        if self.older.read().entries.is_empty() {
            return;
        }
        let mut older = self.older.write();
        let latest_ts = self.latest_ts.load(Ordering::Acquire);
        Self::prune_entries(&mut older.entries, latest_ts, lwm);
        Self::shrink_if_empty(&mut older, budget);
    }

    fn release_budget(&self, budget: &Budget) {
        let mut older = self.older.write();
        older.entries = VecDeque::new();
        let freed = std::mem::take(&mut older.charged);
        if freed > 0 {
            budget.credit_budget().give(freed);
        }
    }
}

/// Persisted completeness state of this database's `Op::Header` metadata (`no-implicit-states`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum HeaderAuthority {
    /// Pre-migration store with no `Op::Header` record in checkpoint or redo.
    Absent = 0,
    /// Pre-migration store with only compact 4-cookie v1 `Op::Header` records (missing the 8
    /// extended v2 cookies such as `page_size` that lived in the legacy pager header).
    V1Partial = 1,
    /// Authoritative full 12-field v2 `Op::Header` committed (fresh or migrated store).
    V2Complete = 2,
}

impl HeaderAuthority {
    #[inline]
    const fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::V1Partial,
            2 => Self::V2Complete,
            _ => Self::Absent,
        }
    }
}

/// Deferred Windows-safe directory removal executed strictly AFTER `Database`'s `disk`, `v`, and
/// `redo` fields have dropped and closed every OS file handle on `gen-<old>/` (`CLAUDE.md §12`).
pub(crate) struct RetiredGenCleanup {
    root_disk: Arc<dyn Disk>,
    dir_name: String,
}

impl Drop for RetiredGenCleanup {
    fn drop(&mut self) {
        let _ = self.root_disk.remove_dir_all(&self.dir_name);
        let _ = self.root_disk.sync_dir();
    }
}

/// Optional per-step byte-cost pacing callback invoked during [`Database::open_recovering_through`]
/// (`T-T1.12.C8`).
pub type RecoveryPaceHook = Arc<dyn Fn(u64) + Send + Sync>;

struct RaftIndexInner {
    latest: Option<(Ts, u64)>,
    older: VecDeque<(Ts, u64)>,
    charged: u64,
    pinned_for_commit: usize,
}

/// RAII reservation keeping pre-charged [`RaftIndexHistory`] capacity live across redo logging
/// so post-redo publication is infallible and refunds surplus credit on drop (`CLAUDE.md §2`).
pub(super) struct RaftIndexReserveGuard<'a> {
    history: &'a RaftIndexHistory,
    clock: &'a Clock,
}

impl Drop for RaftIndexReserveGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.history.inner.lock();
        inner.pinned_for_commit = inner.pinned_for_commit.saturating_sub(1);
        RaftIndexHistory::shrink_if_empty(&mut inner, self.clock.budget());
    }
}

/// Exact budget-charged MVCC-versioned `(ts -> raft_index)` history so
/// [`Database::export_consistent_base`] reports the exact `snap_raft_index` matching its pinned
/// `snap_ts` even under concurrent [`Database::apply_resolved`] commits, while keeping standalone
/// databases lock-free (`has_any`) and pruning obsolete entries via `clock.low_watermark()`
/// (`CLAUDE.md §2`).
pub(crate) struct RaftIndexHistory {
    has_any: AtomicBool,
    inner: Mutex<RaftIndexInner>,
}

impl RaftIndexHistory {
    fn new(initial: Option<(Ts, u64)>) -> Self {
        Self {
            has_any: AtomicBool::new(initial.is_some()),
            inner: Mutex::new(RaftIndexInner {
                latest: initial,
                older: VecDeque::new(),
                charged: 0,
                pinned_for_commit: 0,
            }),
        }
    }

    fn capacity_bytes(cap: usize) -> Result<u64> {
        let bytes = cap
            .checked_mul(size_of::<(Ts, u64)>())
            .ok_or(LimboError::IntegerOverflow)?;
        u64::try_from(bytes).map_err(|_| LimboError::IntegerOverflow)
    }

    fn prune_entries(older: &mut VecDeque<(Ts, u64)>, latest_ts: Ts, lwm: Ts) {
        while older.front().is_some() {
            let next_ts = older.get(1).map_or(latest_ts, |&(ts, _)| ts);
            if next_ts <= lwm {
                let _ = older.pop_front();
            } else {
                break;
            }
        }
    }

    fn shrink_if_empty(inner: &mut RaftIndexInner, budget: &Budget) {
        if inner.pinned_for_commit == 0 && inner.older.is_empty() && inner.older.capacity() > 0 {
            inner.older = VecDeque::new();
            let freed = std::mem::take(&mut inner.charged);
            if freed > 0 {
                budget.credit_budget().give(freed);
            }
        }
    }

    /// Reserves space for one historical `(ts, raft_index)` entry (charging `clock.budget()`)
    /// BEFORE redo logging so [`Self::record_reserved`] post-redo is infallible.
    pub(super) fn prepare_push<'a>(
        &'a self,
        clock: &'a Clock,
    ) -> Result<RaftIndexReserveGuard<'a>> {
        let lwm = clock.low_watermark();
        clock.advance_gc_floor(lwm);
        let lwm = clock.low_watermark().min(lwm);
        let budget = clock.budget();
        let mut inner = self.inner.lock();
        if let Some((latest_ts, _)) = inner.latest {
            Self::prune_entries(&mut inner.older, latest_ts, lwm);
        }
        // Enforce `inner.charged == capacity_bytes(inner.older.capacity())` before reusing capacity.
        let current_actual = Self::capacity_bytes(inner.older.capacity())?;
        if current_actual > inner.charged {
            let gap = current_actual.saturating_sub(inner.charged);
            budget.credit_budget().take("raft index history", gap)?;
            inner.charged = current_actual;
        } else if inner.charged > current_actual {
            let surplus = inner.charged.saturating_sub(current_actual);
            budget.credit_budget().give(surplus);
            inner.charged = current_actual;
        }
        let needed = inner
            .older
            .len()
            .checked_add(inner.pinned_for_commit)
            .and_then(|n| n.checked_add(1))
            .ok_or(LimboError::IntegerOverflow)?;
        if inner.older.capacity() < needed {
            let target_cap = inner
                .older
                .capacity()
                .checked_mul(2)
                .unwrap_or(needed)
                .max(needed)
                .checked_next_power_of_two()
                .unwrap_or(needed)
                .max(4);
            let want = Self::capacity_bytes(target_cap)?;
            let delta = want.saturating_sub(inner.charged);
            if delta > 0 {
                budget.credit_budget().take("raft index history", delta)?;
            }
            let additional = needed.saturating_sub(inner.older.len());
            if inner.older.try_reserve(additional).is_err() {
                if delta > 0 {
                    budget.credit_budget().give(delta);
                }
                return Err(LimboError::OutOfMemory);
            }
            let actual = Self::capacity_bytes(inner.older.capacity())?;
            let now_charged = inner.charged.saturating_add(delta);
            if actual > now_charged {
                let extra = actual.saturating_sub(now_charged);
                if let Err(err) = budget.credit_budget().take("raft index history", extra) {
                    if inner.pinned_for_commit == 0 && inner.older.is_empty() {
                        inner.older = VecDeque::new();
                    } else {
                        let min_cap = inner.older.len().saturating_add(inner.pinned_for_commit);
                        inner.older.shrink_to(min_cap);
                    }
                    let shrunk = Self::capacity_bytes(inner.older.capacity()).unwrap_or(0);
                    if now_charged > shrunk {
                        budget
                            .credit_budget()
                            .give(now_charged.saturating_sub(shrunk));
                        inner.charged = shrunk;
                    } else {
                        inner.charged = now_charged;
                    }
                    return Err(err);
                }
                inner.charged = actual;
            } else {
                let surplus = now_charged.saturating_sub(actual);
                if surplus > 0 {
                    budget.credit_budget().give(surplus);
                }
                inner.charged = actual;
            }
        }
        inner.pinned_for_commit = inner.pinned_for_commit.saturating_add(1);
        Ok(RaftIndexReserveGuard {
            history: self,
            clock,
        })
    }

    /// Infallible post-redo publication of `(ts, raft_index)` using capacity reserved by
    /// [`Self::prepare_push`], pruning superseded entries no open snapshot can observe.
    pub(super) fn record_reserved(&self, ts: Ts, raft_index: u64, clock: &Clock) {
        let lwm = clock.low_watermark();
        clock.advance_gc_floor(lwm);
        let lwm = clock.low_watermark().min(lwm);
        let mut inner = self.inner.lock();
        match inner.latest {
            None => {
                inner.latest = Some((ts, raft_index));
            }
            Some((prev_ts, _)) if ts == prev_ts => {
                inner.latest = Some((ts, raft_index));
            }
            Some((prev_ts, prev_idx)) if ts > prev_ts => {
                if ts > lwm {
                    inner.older.push_back((prev_ts, prev_idx));
                }
                inner.latest = Some((ts, raft_index));
                Self::prune_entries(&mut inner.older, ts, lwm);
            }
            Some((prev_ts, _)) => {
                if prev_ts > lwm {
                    let pos = inner.older.partition_point(|&(t, _)| t < ts);
                    if let Some(slot) = inner.older.get_mut(pos) {
                        if slot.0 == ts {
                            slot.1 = raft_index;
                        } else {
                            inner.older.insert(pos, (ts, raft_index));
                        }
                    } else {
                        inner.older.push_back((ts, raft_index));
                    }
                    Self::prune_entries(&mut inner.older, prev_ts, lwm);
                }
            }
        }
        self.has_any.store(true, Ordering::Release);
    }

    fn at(&self, read_ts: Ts) -> Option<u64> {
        if !self.has_any.load(Ordering::Acquire) {
            return None;
        }
        let inner = self.inner.lock();
        if let Some((latest_ts, latest_idx)) = inner.latest {
            if read_ts >= latest_ts {
                return Some(latest_idx);
            }
        }
        let pos = inner.older.partition_point(|&(ts, _)| ts <= read_ts);
        if pos == 0 {
            return None;
        }
        inner.older.get(pos.saturating_sub(1)).map(|&(_, idx)| idx)
    }

    fn latest(&self) -> Option<u64> {
        if !self.has_any.load(Ordering::Acquire) {
            return None;
        }
        self.inner.lock().latest.map(|(_, idx)| idx)
    }

    fn prune_with_lwm(&self, lwm: Ts, budget: &Budget) {
        if !self.has_any.load(Ordering::Acquire) {
            return;
        }
        let mut inner = self.inner.lock();
        if let Some((latest_ts, _)) = inner.latest {
            Self::prune_entries(&mut inner.older, latest_ts, lwm);
        }
        Self::shrink_if_empty(&mut inner, budget);
    }

    fn release_budget(&self, budget: &Budget) {
        let mut inner = self.inner.lock();
        inner.older = VecDeque::new();
        let freed = std::mem::take(&mut inner.charged);
        if freed > 0 {
            budget.credit_budget().give(freed);
        }
    }
}

pub struct Database {
    disk: Arc<dyn Disk>,
    pub v: Versioned,
    redo: Arc<Redo>,
    /// Budget-charged reusable LZ4 scratch pool (`docs/design/engine.md §16.1`).
    lz4_scratch: Arc<Lz4ScratchInner>,
    /// Cache-line-sharded gate: row changes and commits hold their thread-local shard shared;
    /// checkpoints and DDL hold all shards exclusive.
    gate: ShardedGate,
    /// The last checkpoint's sequence number; held by the checkpoint under way.
    last: Mutex<u64>,
    /// The column copies' feeds, one a tree, each handed every commit's record under the publish
    /// lock (G11 decision 1, part 2): added by [`Database::keep_columns`], taken away by
    /// [`Database::drop_columns`] (G11 step 5, CS.5: a SQL table's copy is made while the
    /// database runs).
    columns: RwLock<Vec<Arc<Feed>>>,
    /// Lock-free conservative bitmask of live column-fed trees (`column_tree_bit`: exact bit
    /// `0..63` for trees `< 63`, bit `63` overflow sentinel for any tree `>= 63`; `0` iff `columns`
    /// is empty). Keeps commits on non-columnar tables on the lock-free parallel path even when
    /// another table keeps a column copy (Card 4).
    column_tree_mask: AtomicU64,
    /// The tree that holds large values' chunks ([`overflow`], `AC-NS.2.4`): the one after the
    /// `trees` the database was made with, ordered by bytes.
    overflow: u64,
    /// Each tree's recorded order (G7 step 2, `AC-NS.2.1`), as its opener encoded it, by tree: one
    /// a tree ordered, gone when the tree is dropped. Each checkpoint's list names them all.
    orders: Mutex<HashMap<u64, Vec<u8>>>,
    /// MVCC versioned atomic database header metadata (`schema_cookie`, `user_version`,
    /// `application_id`, monotonic `pg_next_oid`, extended SQLite cookies) committed via
    /// [`Op::Header`] and persisted in checkpoint lists.
    header: HeaderHistory,
    /// Lock-free mirror of `header.pg_next_oid` updated under `header` lock for zero-lock
    /// steady-state commit/abort/end_unwritten checks.
    committed_pg_next_oid: AtomicU32,
    /// Lock-free mirror of `header.schema_cookie` updated under `header` lock.
    schema_cookie: AtomicU32,
    /// Optional observer invoked under `Clock::publish` right after `schema_cookie` updates so
    /// `Storage::read_hot.schema_cookie_packed` stays atomic with `db.schema_cookie()` even while
    /// `SchemaHeaderWriteGuard` holds an odd generation.
    schema_cookie_observer: OnceLock<(Weak<super::switch::Storage>, u64)>,
    /// Persisted [`HeaderAuthority`] state (`Absent`, `V1Partial`, or `V2Complete`).
    header_authority: AtomicU8,
    /// Commit timestamp of the latest explicit `Op::Header` updating non-OID fields
    /// (`schema_cookie`, `user_version`, `application_id`), used to detect concurrent header
    /// lost updates without false conflicts against OID-only advances.
    header_content_ts: AtomicU64,
    /// Per-field commit timestamps indexed by [`HeaderDelta`] bit positions (`0..12`) so
    /// independent concurrent cookie updates merge cleanly while same-cookie races conflict.
    header_field_ts: [AtomicU64; HeaderDelta::FIELD_COUNT],
    /// Commit timestamp of the latest commit that advanced `pg_next_oid` (stored with `Release`
    /// before `committed_pg_next_oid` so `advance_pg_next_oid` can verify durability).
    header_oid_ts: AtomicU64,
    /// Monotonic mutation counter for `header`, compared with `settled_header_epoch` at checkpoint.
    header_epoch: AtomicU64,
    /// `header_epoch` as of the last settled checkpoint.
    settled_header_epoch: AtomicU64,
    collection: Collection,
    /// The data file's pages, in bytes, as the last checkpoint wrote it: the redo log bytes that
    /// make the next one due ([`Database::checkpoint_when_due`]).
    checkpointed: AtomicU64,
    /// [`Versioned::catalog_epoch`] as of the last settled checkpoint's `roots` snapshot.
    settled_catalog: AtomicU64,
    /// Published commit timestamp as of the last settled checkpoint.
    settled_ts: AtomicU64,
    /// Optional event-driven background checkpointer enabled on SQL [`super::switch::Storage`]
    /// instances so commits never stall behind disk checkpoints.
    bg_checkpoint: OnceLock<BgCheckpointer>,
    /// Lazily-started built-in event-driven group-commit `F_FULLFSYNC` flusher.
    durable_flusher: OnceLock<Arc<DurableFlusher>>,
    /// Set `true` when [`super::switch::Storage::install_snapshot`] supersedes this generation,
    /// closing any race with lazy [`DurableFlusher`] startup.
    superseded: AtomicBool,
    /// Number of active passive [`DurableAdvanceSubscription`] handles (zero fast-path skip).
    advance_subscribers_count: AtomicUsize,
    /// Passive notification hub for [`DurableAdvanceSubscription`].
    advance_hub: Arc<DurableAdvanceHub>,
    /// Serializes parallel `Op::EpochSeal` flush/emission order across concurrent sync callers so
    /// lane 0 always receives strictly ascending seal timestamps (`T-T1.3.1`).
    seal_flush_lock: Mutex<()>,
    /// MVCC-versioned `(ts -> raft_index)` history populated by replicated [`Database::apply_resolved`].
    raft_index: Arc<RaftIndexHistory>,
    /// Deferred generation directory cleanup armed when superseded by `Storage::install_snapshot`.
    /// MUST remain the LAST field of `Database`: Rust drops fields in declaration order, so `disk`,
    /// `v`, `redo`, `bg_checkpoint`, and `durable_flusher` close every OS file handle before
    /// `RetiredGenCleanup::drop` executes `remove_dir_all` (prevents Windows
    /// `ERROR_SHARING_VIOLATION` even when a recycled `VersionedCursor` keeps `Arc<Database>`).
    retired_cleanup: Mutex<Option<RetiredGenCleanup>>,
}

fn column_feeds_mask(feeds: &[Arc<Feed>]) -> u64 {
    feeds
        .iter()
        .fold(0u64, |mask, feed| mask | column_tree_bit(feed.tree()))
}

impl Database {
    /// Arms deferred removal of `dir_name` under `root_disk` when the final `Arc<Database>` drops.
    pub(crate) fn arm_retire_unlink(&self, root_disk: Arc<dyn Disk>, dir_name: String) {
        *self.retired_cleanup.lock() = Some(RetiredGenCleanup {
            root_disk,
            dir_name,
        });
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        self.stop_durable_flusher();
        self.stop_background_checkpoint();
        self.header.release_budget(self.v.clock.budget());
        self.raft_index.release_budget(self.v.clock.budget());
        self.advance_hub
            .notify(self.v.clock.durable_published(), None, true);
    }
}

#[repr(align(128))]
struct PaddedOwed(AtomicU64);

/// When commits collect the versions no snapshot sees (decision 10). A collection visits every
/// tree's heads' shards and every row with versions, so a commit runs one once the row changes
/// committed since the last reach that last one's work left over (the shards and the rows it
/// kept): each one's work is then at most twice the changes it follows, a constant amount a
/// change, and the versions held between two at most those it kept plus the changes since (the
/// doubling argument for dynamic tables: Cormen et al., *Introduction to Algorithms*, 3rd ed.,
/// §17.4).
struct Collection {
    /// Cache-line-sharded owed change counters eliminating cross-core bouncing on commits.
    owed_shards: Box<[PaddedOwed]>,
    /// Shared overflow accumulator flushed when a stripe crosses its share.
    owed: AtomicU64,
    /// The heads' shards the last collection visited plus the rows with versions it kept.
    kept: AtomicU64,
    /// Next sealed-undo byte watermark at which background collection wakes (`0` = wake once
    /// sealed undo bytes reach active working-set undo segment bytes; updated via CLRS §17.4).
    sealed_undo_threshold: AtomicU64,
    /// A collection is under way: a commit owed one meanwhile leaves it to the next.
    running: AtomicBool,
    runs: AtomicU64,
    refused: AtomicU64,
}

impl Collection {
    fn new() -> Self {
        let owed_shards: Box<[PaddedOwed]> = (0..contention_shard_count())
            .map(|_| PaddedOwed(AtomicU64::new(0)))
            .collect();
        Self {
            owed_shards,
            owed: AtomicU64::new(0),
            kept: AtomicU64::new(0),
            sealed_undo_threshold: AtomicU64::new(0),
            running: AtomicBool::new(false),
            runs: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        }
    }

    #[inline]
    fn sealed_undo_due(&self, db: &Database) -> bool {
        let sealed = db.v.sealed_undo_bytes();
        if sealed == 0 {
            return false;
        }
        let threshold = self.sealed_undo_threshold.load(Ordering::Acquire);
        if threshold == 0 {
            sealed >= db.v.active_undo_bytes()
        } else {
            sealed >= threshold
        }
    }

    /// Updates the sealed-undo wake threshold strictly from live retained sealed bytes, active
    /// working-set segment bytes, and the live memory budget via CLRS §17.4 amortized doubling.
    fn update_sealed_undo_threshold(&self, db: &Database) {
        let retained = db.v.sealed_undo_bytes();
        let active = db.v.active_undo_bytes();
        let mut step = retained.max(active);
        let limit = db.v.clock.budget().limit();
        if limit < u64::MAX {
            let half_headroom = limit.saturating_sub(retained).checked_div(2).unwrap_or(0);
            if half_headroom > 0 {
                step = step.min(half_headroom);
            }
        }
        let next = if retained > 0 && step == 0 {
            retained.saturating_add(1)
        } else {
            retained.saturating_add(step)
        };
        self.sealed_undo_threshold.store(next, Ordering::Release);
    }

    fn drain_all_owed(&self) -> u64 {
        let mut total = self.owed.swap(0, Ordering::AcqRel);
        for s in &self.owed_shards {
            total = total.saturating_add(s.0.swap(0, Ordering::AcqRel));
        }
        total
    }

    fn peek_all_owed(&self) -> u64 {
        let mut total = self.owed.load(Ordering::Acquire);
        for s in &self.owed_shards {
            total = total.saturating_add(s.0.load(Ordering::Relaxed));
        }
        total
    }
}

/// What [`Database::collections`] counts: collections run, and refused (a refused one's changes
/// stay owed, so the next commit runs it again).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Collections {
    pub runs: u64,
    pub refused: u64,
}

/// Orders the overflow tree's keys: by bytes, whatever the database's comparison.
fn bytes_order() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

/// Explicit post-publish durability and amortized GC mode for a versioned commit (`no-implicit-states`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CommitDurability {
    /// Flush redo inline before returning and run synchronous amortized GC.
    SyncInline,
    /// Caller awaits built-in [`DurableFlusher`] (`wait_durable` or `register_durable_waker`)
    /// before exposing externally; never marks `unflushed_external` or wakes GC before durable.
    GroupFlusher,
    /// Internal `SyncMode::Deferred` group-commit mode; caller flushes via `sync_through`.
    Deferred,
    /// Exposed externally without a durability barrier (`PRAGMA synchronous = OFF` or raw
    /// `Database::commit(..., durable = false)`).
    Unflushed,
}

impl CommitDurability {
    #[inline]
    const fn from_durable_flag(durable: bool) -> Self {
        if durable {
            Self::SyncInline
        } else {
            Self::Unflushed
        }
    }
}

/// Per-commit routing, durability, scratch retention, monotonic OID floor, and optional Raft index.
#[derive(Clone, Copy)]
struct CommitOpts {
    fixed_lane: Option<LaneId>,
    durability: CommitDurability,
    recycle: ScratchRecycle,
    oid_floor: u32,
    raft_index: Option<u64>,
    defer_visible: bool,
}

/// Budget-charged contiguous byte buffer for staging commit redo payloads (`CLAUDE.md §2`).
/// Drops its heap allocation before refunding its exact charged capacity to [`Budget`].
struct BudgetedBulkBytes<'a> {
    budget: &'a Budget,
    bytes: Vec<u8>,
    charged: u64,
}

impl<'a> BudgetedBulkBytes<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self {
            budget,
            bytes: Vec::new(),
            charged: 0,
        }
    }

    fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    fn reserve_more(&mut self, add: usize) -> Result<()> {
        let needed = self
            .bytes
            .len()
            .checked_add(add)
            .ok_or(LimboError::TooBig)?;
        let _ = u32::try_from(needed).map_err(|_| LimboError::TooBig)?;
        if needed <= self.bytes.capacity() {
            return Ok(());
        }
        let target_cap = self
            .bytes
            .capacity()
            .checked_mul(2)
            .unwrap_or(needed)
            .max(needed);
        let want = u64::try_from(target_cap).map_err(|_| LimboError::IntegerOverflow)?;
        let delta = want.saturating_sub(self.charged);
        if delta > 0 {
            self.budget
                .credit_budget()
                .take("fresh tree commit redo", delta)?;
        }
        let extra = target_cap.saturating_sub(self.bytes.len());
        if self.bytes.try_reserve(extra).is_err() {
            if delta > 0 {
                self.budget.credit_budget().give(delta);
            }
            return Err(LimboError::OutOfMemory);
        }
        let actual =
            u64::try_from(self.bytes.capacity()).map_err(|_| LimboError::IntegerOverflow)?;
        let now_charged = self.charged.saturating_add(delta);
        if actual > now_charged {
            let extra_bytes = actual.saturating_sub(now_charged);
            if let Err(err) = self
                .budget
                .credit_budget()
                .take("fresh tree commit redo", extra_bytes)
            {
                self.charged = now_charged;
                return Err(err);
            }
            self.charged = actual;
        } else {
            let surplus = now_charged.saturating_sub(actual);
            if surplus > 0 {
                self.budget.credit_budget().give(surplus);
            }
            self.charged = actual;
        }
        Ok(())
    }
}

impl Drop for BudgetedBulkBytes<'_> {
    fn drop(&mut self) {
        self.bytes = Vec::new();
        let freed = std::mem::take(&mut self.charged);
        if freed > 0 {
            self.budget.credit_budget().give(freed);
        }
    }
}

/// Budget-charged sorted `(pool_page, rel_page)` lookup table for fresh-tree commit relocation
/// (`CLAUDE.md §2`: fallible allocation + exact capacity refund on drop).
struct BudgetedPageMap<'a> {
    budget: &'a Budget,
    entries: Vec<(u64, u64)>,
    charged: u64,
}

impl<'a> BudgetedPageMap<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self {
            budget,
            entries: Vec::new(),
            charged: 0,
        }
    }

    fn populate_sorted(&mut self, allocated_pages: &[u64]) -> Result<()> {
        self.entries.clear();
        let need = allocated_pages.len();
        if need > self.entries.capacity() {
            let want_bytes = u64::try_from(
                need.checked_mul(size_of::<(u64, u64)>())
                    .ok_or(LimboError::TooBig)?,
            )
            .map_err(|_| LimboError::IntegerOverflow)?;
            let delta = want_bytes.saturating_sub(self.charged);
            if delta > 0 {
                self.budget
                    .credit_budget()
                    .take("fresh tree page relocation map", delta)?;
            }
            if self.entries.try_reserve_exact(need).is_err() {
                if delta > 0 {
                    self.budget.credit_budget().give(delta);
                }
                return Err(LimboError::OutOfMemory);
            }
            let actual_bytes = u64::try_from(
                self.entries
                    .capacity()
                    .checked_mul(size_of::<(u64, u64)>())
                    .ok_or(LimboError::TooBig)?,
            )
            .map_err(|_| LimboError::IntegerOverflow)?;
            let now_charged = self.charged.saturating_add(delta);
            if actual_bytes > now_charged {
                let extra = actual_bytes.saturating_sub(now_charged);
                if let Err(err) = self
                    .budget
                    .credit_budget()
                    .take("fresh tree page relocation map", extra)
                {
                    self.charged = now_charged;
                    return Err(err);
                }
                self.charged = actual_bytes;
            } else {
                let surplus = now_charged.saturating_sub(actual_bytes);
                if surplus > 0 {
                    self.budget.credit_budget().give(surplus);
                }
                self.charged = actual_bytes;
            }
        }
        let mut sorted = true;
        let mut prev_page = 0u64;
        for (rel_idx, &pool_page) in allocated_pages.iter().enumerate() {
            let rel_u64 = u64::try_from(rel_idx).map_err(|_| LimboError::IntegerOverflow)?;
            if rel_idx > 0 && pool_page <= prev_page {
                sorted = false;
            }
            prev_page = pool_page;
            self.entries.push((pool_page, rel_u64));
        }
        if !sorted {
            self.entries
                .sort_unstable_by_key(|&(pool_page, _)| pool_page);
        }
        Ok(())
    }

    fn as_slice(&self) -> &[(u64, u64)] {
        &self.entries
    }
}

impl Drop for BudgetedPageMap<'_> {
    fn drop(&mut self) {
        self.entries = Vec::new();
        let freed = std::mem::take(&mut self.charged);
        if freed > 0 {
            self.budget.credit_budget().give(freed);
        }
    }
}

/// Budget-charged `Vec<Op>` buffer for column-feed reconstruction (`CLAUDE.md §2`: charges both
/// vector backing capacity and owned key/value/order heap allocations, refunding 100% on drop).
struct BudgetedColumnOps<'a> {
    budget: &'a Budget,
    ops: Vec<Op>,
    vec_charged: u64,
    payload_charged: u64,
}

impl<'a> BudgetedColumnOps<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self {
            budget,
            ops: Vec::new(),
            vec_charged: 0,
            payload_charged: 0,
        }
    }

    fn as_slice(&self) -> &[Op] {
        &self.ops
    }

    #[cfg(test)]
    fn into_ops(mut self) -> Vec<Op> {
        std::mem::take(&mut self.ops)
    }

    fn reserve_vec_more(&mut self, additional: usize) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        let need = self
            .ops
            .len()
            .checked_add(additional)
            .ok_or(LimboError::TooBig)?;
        if need <= self.ops.capacity() {
            return Ok(());
        }
        let doubled = self.ops.capacity().saturating_mul(2);
        let want_cap = need.max(doubled);
        let want_bytes = u64::try_from(
            want_cap
                .checked_mul(size_of::<Op>())
                .ok_or(LimboError::TooBig)?,
        )
        .map_err(|_| LimboError::IntegerOverflow)?;
        let delta = want_bytes.saturating_sub(self.vec_charged);
        if delta > 0 {
            self.budget.credit_budget().take("column feed ops", delta)?;
        }
        let reserve_add = want_cap.saturating_sub(self.ops.len());
        if self.ops.try_reserve(reserve_add).is_err() {
            if delta > 0 {
                self.budget.credit_budget().give(delta);
            }
            return Err(LimboError::OutOfMemory);
        }
        let actual_bytes = u64::try_from(
            self.ops
                .capacity()
                .checked_mul(size_of::<Op>())
                .ok_or(LimboError::TooBig)?,
        )
        .map_err(|_| LimboError::IntegerOverflow)?;
        let now_charged = self.vec_charged.saturating_add(delta);
        if actual_bytes > now_charged {
            let extra = actual_bytes.saturating_sub(now_charged);
            if let Err(err) = self.budget.credit_budget().take("column feed ops", extra) {
                self.vec_charged = now_charged;
                return Err(err);
            }
            self.vec_charged = actual_bytes;
        } else {
            let surplus = now_charged.saturating_sub(actual_bytes);
            if surplus > 0 {
                self.budget.credit_budget().give(surplus);
            }
            self.vec_charged = actual_bytes;
        }
        Ok(())
    }

    fn alloc_bytes(&mut self, src: &[u8]) -> Result<Vec<u8>> {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        let want = u64::try_from(src.len()).map_err(|_| LimboError::TooBig)?;
        self.budget.credit_budget().take("column feed ops", want)?;
        let mut buf = Vec::new();
        if buf.try_reserve_exact(src.len()).is_err() {
            self.budget.credit_budget().give(want);
            return Err(LimboError::OutOfMemory);
        }
        buf.extend_from_slice(src);
        let actual = u64::try_from(buf.capacity()).map_err(|_| LimboError::TooBig)?;
        if actual > want {
            let extra = actual.saturating_sub(want);
            if let Err(err) = self.budget.credit_budget().take("column feed ops", extra) {
                self.budget.credit_budget().give(want);
                return Err(err);
            }
        } else {
            let surplus = want.saturating_sub(actual);
            if surplus > 0 {
                self.budget.credit_budget().give(surplus);
            }
        }
        self.payload_charged = self.payload_charged.saturating_add(actual);
        Ok(buf)
    }

    fn push_put(&mut self, tree: u64, key: &[u8], value: &[u8]) -> Result<()> {
        self.reserve_vec_more(1)?;
        let key_buf = self.alloc_bytes(key)?;
        let val_buf = self.alloc_bytes(value)?;
        self.ops.push(Op::Put {
            tree,
            key: key_buf,
            value: val_buf,
        });
        Ok(())
    }

    fn push_remove(&mut self, tree: u64, key: &[u8]) -> Result<()> {
        self.reserve_vec_more(1)?;
        let key_buf = self.alloc_bytes(key)?;
        self.ops.push(Op::Remove { tree, key: key_buf });
        Ok(())
    }

    fn push_ordered(&mut self, tree: u64, order: &[u8]) -> Result<()> {
        self.reserve_vec_more(1)?;
        let order_buf = self.alloc_bytes(order)?;
        self.ops.push(Op::Ordered {
            tree,
            order: order_buf,
        });
        Ok(())
    }

    fn push_unit(&mut self, op: Op) -> Result<()> {
        self.reserve_vec_more(1)?;
        self.ops.push(op);
        Ok(())
    }

    fn extend_put_value(&mut self, idx: usize, extra: &[u8]) -> Result<()> {
        if extra.is_empty() {
            return Ok(());
        }
        let Some(Op::Put { value, .. }) = self.ops.get_mut(idx) else {
            return Ok(());
        };
        let old_cap = u64::try_from(value.capacity()).map_err(|_| LimboError::TooBig)?;
        let need = value
            .len()
            .checked_add(extra.len())
            .ok_or(LimboError::TooBig)?;
        if need > value.capacity() {
            let doubled = value.capacity().saturating_mul(2);
            let want_cap = need.max(doubled);
            let want_u64 = u64::try_from(want_cap).map_err(|_| LimboError::TooBig)?;
            let delta = want_u64.saturating_sub(old_cap);
            if delta > 0 {
                self.budget.credit_budget().take("column feed ops", delta)?;
            }
            let reserve_add = want_cap.saturating_sub(value.len());
            if value.try_reserve(reserve_add).is_err() {
                if delta > 0 {
                    self.budget.credit_budget().give(delta);
                }
                return Err(LimboError::OutOfMemory);
            }
            let actual = u64::try_from(value.capacity()).map_err(|_| LimboError::TooBig)?;
            let now_cap = old_cap.saturating_add(delta);
            if actual > now_cap {
                let extra_charge = actual.saturating_sub(now_cap);
                if let Err(err) = self
                    .budget
                    .credit_budget()
                    .take("column feed ops", extra_charge)
                {
                    self.payload_charged = self.payload_charged.saturating_add(delta);
                    return Err(err);
                }
                self.payload_charged = self
                    .payload_charged
                    .saturating_add(actual.saturating_sub(old_cap));
            } else {
                let surplus = now_cap.saturating_sub(actual);
                if surplus > 0 {
                    self.budget.credit_budget().give(surplus);
                }
                self.payload_charged = self
                    .payload_charged
                    .saturating_add(actual.saturating_sub(old_cap));
            }
        }
        value.extend_from_slice(extra);
        Ok(())
    }
}

impl Drop for BudgetedColumnOps<'_> {
    fn drop(&mut self) {
        self.ops = Vec::new();
        let freed = std::mem::take(&mut self.vec_charged)
            .saturating_add(std::mem::take(&mut self.payload_charged));
        if freed > 0 {
            self.budget.credit_budget().give(freed);
        }
    }
}

/// Active transactional bottom-up [`super::blink::FreshTreeBuilder`] session on [`Database`],
/// owning its built pages and budget-charged overflow chunks until [`Self::finish_and_stage`]
/// attaches both atomically to the transaction (`L4`).
pub struct FreshTreeSession<'a> {
    db: &'a Database,
    inner: Option<VFreshTreeSession<'a>>,
    overflow_chunks: Option<StagedOverflowChunks>,
    tree: u64,
    txn_id: u64,
}

impl FreshTreeSession<'_> {
    #[inline]
    #[must_use]
    pub fn tree(&self) -> u64 {
        self.tree
    }

    #[inline]
    #[must_use]
    pub fn key_count(&self) -> u64 {
        self.inner.as_ref().map_or(0, VFreshTreeSession::key_count)
    }

    #[inline]
    #[must_use]
    pub fn allocated_page_count(&self) -> usize {
        self.inner
            .as_ref()
            .map_or(0, VFreshTreeSession::allocated_page_count)
    }

    fn abort_owned(&mut self) {
        self.overflow_chunks = None;
        if let Some(inner) = self.inner.take() {
            inner.abort();
        }
    }

    /// Appends one strictly ascending `(key, value)` row into the fresh tree, staging overflow
    /// chunks inside this session (never mutating caller's live transaction state mid-session).
    /// On any error (duplicate key, out-of-order key, `TooBig`, `MemoryBudget`, `DatabaseFull`),
    /// immediately aborts the session, reclaims every allocated page, and drops all owned chunks.
    pub fn push(
        &mut self,
        _d: &mut Descender,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        if txn.id != self.txn_id {
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree push called with a different transaction".into(),
            ));
        }
        if self.inner.is_none() {
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree build session already ended".into(),
            ));
        }
        let (head, chunks) = match overflow::split(key, value) {
            Ok(split) => split,
            Err(err) => {
                self.abort_owned();
                return Err(err);
            }
        };
        let push_res = {
            let _changing = self.db.gate.read();
            match self.inner.as_mut() {
                Some(inner) => inner.push(key, head),
                None => Err(LimboError::InvalidArgument(
                    "versioned storage: fresh tree build session already ended".into(),
                )),
            }
        };
        if let Err(err) = push_res {
            self.abort_owned();
            return Err(err);
        }
        if !chunks.is_empty() {
            let overflow_tree = self.db.overflow;
            let tree = self.tree;
            let buf = self
                .overflow_chunks
                .get_or_insert_with(|| StagedOverflowChunks::new(self.db.v.clock.budget()));
            let stage_res: Result<()> = (|| {
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    let i = u32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
                    let ck = overflow::chunk_key(tree, key, i);
                    buf.push_chunk(overflow_tree, &ck, chunk)?;
                }
                Ok(())
            })();
            if let Err(err) = stage_res {
                self.abort_owned();
                return Err(err);
            }
        }
        Ok(())
    }

    /// Finalizes the fresh tree and stages both the tree and its owned overflow chunks atomically
    /// on `txn` for publication at commit time.
    pub fn finish_and_stage(mut self, txn: &mut Txn) -> Result<FreshTreeSummary> {
        if txn.id != self.txn_id {
            self.abort_owned();
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree staged onto a different transaction".into(),
            ));
        }
        let Some(inner) = self.inner.take() else {
            self.abort_owned();
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree build session already ended".into(),
            ));
        };
        let overflow_chunks = self.overflow_chunks.take();
        let _changing = self.db.gate.read();
        inner.finish_and_stage_with_overflow(txn, overflow_chunks)
    }

    /// Explicitly aborts this session, reclaiming every allocated page and dropping all owned
    /// overflow chunks without touching unrelated transaction writes.
    pub fn abort(mut self, _d: &mut Descender, _txn: &mut Txn) -> Result<()> {
        self.abort_owned();
        Ok(())
    }
}

impl Drop for FreshTreeSession<'_> {
    fn drop(&mut self) {
        self.abort_owned();
    }
}

/// What [`Database::lock`] took: the version its statement's snapshot saw, a later one (whole), or
/// a row a later commit removed.
pub enum RowLock {
    Held,
    Moved(Vec<u8>),
    Gone,
}

impl Database {
    /// The database `disk` holds, recovered (or made, with `trees` empty trees, if it holds
    /// none), in a pool of `frames` pages resident at most, the rest evicted to the file; its trees ordered by `cmp`, and after them the
    /// overflow tree (`AC-NS.2.4`). Reopened with the `trees` it was made with.
    pub fn open(
        disk: Arc<dyn Disk>,
        frames: usize,
        trees: usize,
        cmp: impl Fn() -> Comparator,
    ) -> Result<Self> {
        Self::open_ordered(disk, frames, trees, cmp, |_, _| {
            Err(corrupt(
                "a tree's recorded order, which this opener doesn't read",
            ))
        })
    }

    /// [`Database::open`], each tree whose order was recorded ([`Database::order_tree`]) ordered
    /// by `order` of its id and record, read ahead of the replay (G7 step 2, `AC-NS.2.1`); the others by
    /// `cmp`.
    pub fn open_ordered(
        disk: Arc<dyn Disk>,
        frames: usize,
        trees: usize,
        cmp: impl Fn() -> Comparator,
        order: impl Fn(u64, &[u8]) -> Result<Comparator>,
    ) -> Result<Self> {
        Self::open_in(disk, Room::Frames(frames), trees, cmp, order)
    }

    /// [`Database::open_ordered`], its pool's frames within `room`: a shared one's taken from its
    /// memory source as pages need them, its versions' bytes too (G7 step 2, `AC-NS.2.1`).
    pub fn open_in(
        disk: Arc<dyn Disk>,
        room: Room,
        trees: usize,
        cmp: impl Fn() -> Comparator,
        order: impl Fn(u64, &[u8]) -> Result<Comparator>,
    ) -> Result<Self> {
        Self::open_recovering_through(disk, room, trees, cmp, order, RecoveryCut::All, None)
    }

    /// Seal-aware exact-cut recovery open (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5):
    /// validates complete multi-lane [`Op::EpochSeal`] fences BEFORE selecting `cut`
    /// (`All`, `CommitTs`, `CommitSec`, or `RaftIndex`), invokes optional `pace_hook` with
    /// per-step byte work (`T-T1.12.C8`), and when `cut` trims post-cut records durably
    /// checkpoints the cut state BEFORE truncating redo turns so subsequent reopens never lose
    /// kept epoch members or resurrect trimmed records (`safe-to-rerun`).
    pub fn open_recovering_through(
        disk: Arc<dyn Disk>,
        room: Room,
        trees: usize,
        cmp: impl Fn() -> Comparator,
        order: impl Fn(u64, &[u8]) -> Result<Comparator>,
        cut: RecoveryCut,
        pace_hook: Option<RecoveryPaceHook>,
    ) -> Result<Self> {
        let mut first = vec![0u8; PAGE_SIZE];
        let n = disk.read_at(File::Data, 0, &mut first)?;
        let header = first
            .get(..n)
            .and_then(|h| unseal(HEADER_MAGIC, h))
            .and_then(Header::decode);
        // The header's checkpoint's journal, or the next one's if it was flushed before the power
        // went; with the header damaged, the newer of the two.
        let mut newest: Option<Journal> = None;
        for file in [File::Journal, File::JournalNext] {
            let Some(j) = Journal::read(&*disk, file)? else {
                continue;
            };
            let current = header.as_ref().is_none_or(|h| j.stamp.seq >= h.stamp.seq);
            if current && newest.as_ref().is_none_or(|o| j.stamp.seq > o.stamp.seq) {
                newest = Some(j);
            }
        }
        let Some(journal) = newest else {
            // Making a database flushes its journal before it writes the data file: with neither,
            // and no commit logged, it was never made.
            let logged = redo::read(&*disk)?;
            if header.is_none() && n == 0 && logged.iter().all(redo::Found::is_empty) {
                return Self::create(disk, room, trees, cmp);
            }
            return Err(corrupt(
                "no complete checkpoint journal at or after the data file's header",
            ));
        };
        // Reject cuts that strictly precede the durable checkpoint already folded into File::Data,
        // and fail closed when a non-empty checkpoint lacks metadata for CommitSec / RaftIndex.
        match cut {
            RecoveryCut::All => {}
            RecoveryCut::CommitTs(cut_ts) if cut_ts < journal.stamp.ts => {
                return Err(LimboError::InvalidArgument(format!(
                    "versioned storage: recovery cut ts {cut_ts} precedes checkpoint ts {}",
                    journal.stamp.ts
                )));
            }
            RecoveryCut::CommitSec(target_sec) => {
                if journal.stamp.ts > 0 {
                    let Some(ckpt_sec) = journal.list_meta.commit_sec else {
                        return Err(LimboError::InvalidArgument(format!(
                            "versioned storage: checkpoint ts {} lacks commit_sec metadata for \
                             CommitSec({target_sec}) cut",
                            journal.stamp.ts
                        )));
                    };
                    if ckpt_sec > target_sec {
                        return Err(LimboError::InvalidArgument(format!(
                            "versioned storage: recovery cut commit_sec {target_sec} precedes \
                             checkpoint commit_sec {ckpt_sec}"
                        )));
                    }
                } else if let Some(ckpt_sec) = journal.list_meta.commit_sec {
                    if ckpt_sec > target_sec {
                        return Err(LimboError::InvalidArgument(format!(
                            "versioned storage: recovery cut commit_sec {target_sec} precedes \
                             checkpoint commit_sec {ckpt_sec}"
                        )));
                    }
                }
            }
            RecoveryCut::RaftIndex(target_idx) => {
                if journal.stamp.ts > 0 {
                    let Some(ckpt_idx) = journal.list_meta.raft_index else {
                        return Err(LimboError::InvalidArgument(format!(
                            "versioned storage: checkpoint ts {} lacks raft_index metadata for \
                             RaftIndex({target_idx}) cut",
                            journal.stamp.ts
                        )));
                    };
                    if ckpt_idx > target_idx {
                        return Err(LimboError::InvalidArgument(format!(
                            "versioned storage: recovery cut raft_index {target_idx} precedes \
                             checkpoint raft_index {ckpt_idx}"
                        )));
                    }
                } else if let Some(ckpt_idx) = journal.list_meta.raft_index {
                    if ckpt_idx > target_idx {
                        return Err(LimboError::InvalidArgument(format!(
                            "versioned storage: recovery cut raft_index {target_idx} precedes \
                             checkpoint raft_index {ckpt_idx}"
                        )));
                    }
                }
            }
            RecoveryCut::CommitTs(_) => {}
        }
        // A previous process can leave a complete seal in the OS cache before its journal
        // sync. Older recovery could even have written the matching data header in that state.
        // Make the selected source durable before adopting it or changing the data file.
        disk.sync(journal.pages.file)?;
        // A header written after its pages were flushed, naming this journal's checkpoint: the
        // checkpoint finished, its pages in the file. Any other is finished from the journal.
        let finished = header
            .as_ref()
            .is_some_and(|h| h.pages_flushed && h.stamp == journal.stamp);
        if !finished {
            Journal::apply_paced(
                &*disk,
                &journal.stamp,
                &journal.pages,
                journal.cut_pending,
                pace_hook.as_ref(),
            )?;
        }
        let cut_pending = if finished {
            header.as_ref().is_some_and(|h| h.cut_pending)
        } else {
            journal.cut_pending
        };
        let Journal {
            mut stamp,
            list,
            list_header_format,
            list_meta,
            causal_floor_sec,
            ..
        } = journal;
        let (replay, needs_cut_checkpoint) = if cut_pending {
            // A prior exact-cut recovery durably persisted `[..=stamp.ts]` with `cut_pending`
            // before crashing prior to wiping all post-cut redo files. Never replay stale redo
            // records: finish Step 2 (wipe + sync every redo lane/turn) and Step 3 (persist a
            // clean `cut_pending = false` journal & header) idempotently (`safe-to-rerun`).
            Self::wipe_and_sync_all_redo(&*disk)?;
            let clean_seq = stamp
                .seq
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            let clean_stamp = Stamp {
                seq: clean_seq,
                ts: stamp.ts,
                allocated: stamp.allocated,
                roots: stamp.roots.clone(),
            };
            let v2_headers = list_header_format == Some(HeaderFormat::V2);
            let _ = Journal::write_with_options(
                &*disk,
                &clean_stamp,
                &list,
                JournalWriteOpts {
                    v2_headers,
                    meta: list_meta,
                    causal_floor_sec,
                    cut_pending: false,
                },
                |_| Ok(()),
            )?;
            Self::write_header_with_flags(&*disk, &clean_stamp, false)?;
            disk.sync(File::Data)?;
            stamp = clean_stamp;
            (
                redo::Replay {
                    records: Vec::new(),
                    newest: stamp.ts,
                    durable_newest: stamp.ts,
                    ends: vec![[0u64; 2]; disk.lanes()],
                    header_format: None,
                    metas: Vec::new(),
                    record_bytes: Vec::new(),
                    cut_trimmed: false,
                    max_commit_sec: 0,
                    last_raft_index: None,
                },
                false,
            )
        } else {
            // Validate complete multi-lane epoch seals BEFORE selecting the logical cut.
            let replay = redo::merge_through(redo::read(&*disk)?, disk.lanes(), stamp.ts, cut)?;
            let needs_cut_checkpoint = !matches!(cut, RecoveryCut::All) && replay.cut_trimmed;
            if !needs_cut_checkpoint {
                redo::trim(&*disk, &replay.ends)?;
            }
            (replay, needs_cut_checkpoint)
        };
        // Pages are read in as they are asked for, evicted past the frames (G7 step 4).
        let pool = Pool::backed_in(room, disk.clone(), stamp.allocated)?;
        if stamp.roots.len() <= trees {
            return Err(corrupt("fewer trees than the database was opened with"));
        }
        // Each tree's order and latest atomic database header, read ahead of the replay: the
        // checkpoint's list names the orders and header recorded before it, the records after it
        // the rest. `pg_next_oid` never regresses across replay.
        let mut orders: HashMap<u64, Vec<u8>> = HashMap::new();
        let mut replay_orders: HashMap<u64, Vec<u8>> = HashMap::new();
        let mut recovered_header = HeaderMetadata::default();
        let mut replayed_header_after_ckpt = false;
        for (idx, op) in list
            .iter()
            .chain(replay.records.iter().flat_map(|r| r.ops.iter()))
            .enumerate()
        {
            match op {
                Op::Ordered { tree, order } => {
                    orders.insert(*tree, order.clone());
                    replay_orders.insert(*tree, order.clone());
                }
                Op::Dropped { tree } => {
                    orders.remove(tree);
                }
                Op::Header(meta) => {
                    let floor = recovered_header.pg_next_oid.max(meta.pg_next_oid);
                    recovered_header = meta.with_monotonic_oid(floor);
                    if idx >= list.len() {
                        replayed_header_after_ckpt = true;
                    }
                }
                Op::Put { .. }
                | Op::Remove { .. }
                | Op::Made { .. }
                | Op::EpochSeal { .. }
                | Op::EscrowAdd { .. } => {}
            }
        }
        let header_authority = match (list_header_format, replay.header_format) {
            (Some(HeaderFormat::V2), _) | (_, Some(HeaderFormat::V2)) => {
                HeaderAuthority::V2Complete
            }
            (Some(HeaderFormat::V1), _) | (_, Some(HeaderFormat::V1)) => HeaderAuthority::V1Partial,
            (None, None) => HeaderAuthority::Absent,
        };
        let header_epoch = u64::from(replayed_header_after_ckpt);
        let mut ordered: HashMap<u64, Comparator> = HashMap::with_capacity(replay_orders.len());
        for (tree, bytes) in &replay_orders {
            ordered.insert(*tree, order(*tree, bytes)?);
        }
        let ordered = Mutex::new(ordered);
        let comparator = |tree: u64| ordered.lock().remove(&tree).unwrap_or_else(&cmp);
        let overflow = u64::try_from(trees).map_err(|_| LimboError::IntegerOverflow)?;
        let v = Versioned::open(pool, &stamp.roots, |i| {
            if i == trees {
                bytes_order()
            } else {
                comparator(u64::try_from(i).unwrap_or(overflow))
            }
        })?;
        // Sample before replaying redo records so replayed tree changes remain unsettled until the
        // next checkpoint persists the updated root table.
        let settled_catalog = v.catalog_epoch();
        if let Some(ref hook) = pace_hook {
            if !list.is_empty() {
                Self::apply(&v, list.iter(), &comparator)?;
            }
            for (rec, &rec_bytes) in replay.records.iter().zip(replay.record_bytes.iter()) {
                Self::apply(&v, rec.ops.iter(), &comparator)?;
                hook(rec_bytes.max(1));
            }
        } else {
            let changes = list
                .iter()
                .chain(replay.records.iter().flat_map(|r| r.ops.iter()));
            Self::apply(&v, changes, &comparator)?;
        }
        v.clear_versions(&mut Descender::new())?;
        v.clock.recovered(replay.newest);
        v.clock.enable_durable_snapshots(replay.newest);
        // Appends go to turn `seq % 2` after checkpoint `seq`, unless a checkpoint refused after
        // its switch moved them. Either turn may take them: the replay cut each file after the
        // last record it replayed, so every record either holds is older than the next commit,
        // and [`Redo::new`] counts what each holds, for the next checkpoints to cut
        // ([`Redo::switch`]).
        let turn = usize::from(!stamp.seq.is_multiple_of(2));
        let redo = Arc::new(Redo::new(replay.ends, turn, stamp.ts, replay.newest)?);
        redo.bound_logged_lag(checkpoint_threshold(data_bytes(stamp.allocated)?));
        let recovered_commit_sec = list_meta.commit_sec.unwrap_or(0).max(replay.max_commit_sec);
        redo.seed_committed_commit_sec(recovered_commit_sec);
        redo.seed_causal_floor_sec(causal_floor_sec);
        let initial_raft = replay
            .last_raft_index
            .or_else(|| list_meta.raft_index.map(|idx| (stamp.ts, idx)));
        let lz4_scratch = Lz4ScratchInner::new(
            v.pool.source().map(|_| v.clock.budget().credit_source()),
            redo.lane_count(),
        );
        let db = Self {
            disk,
            v,
            redo,
            lz4_scratch,
            gate: ShardedGate::new(),
            last: Mutex::new(stamp.seq),
            columns: RwLock::new(Vec::new()),
            column_tree_mask: AtomicU64::new(0),
            overflow,
            orders: Mutex::new(orders),
            header: HeaderHistory::new(recovered_header),
            committed_pg_next_oid: AtomicU32::new(recovered_header.pg_next_oid),
            schema_cookie: AtomicU32::new(recovered_header.schema_cookie),
            schema_cookie_observer: OnceLock::new(),
            header_authority: AtomicU8::new(header_authority as u8),
            header_content_ts: AtomicU64::new(0),
            header_field_ts: [const { AtomicU64::new(0) }; HeaderDelta::FIELD_COUNT],
            header_oid_ts: AtomicU64::new(0),
            header_epoch: AtomicU64::new(header_epoch),
            settled_header_epoch: AtomicU64::new(0),
            collection: Collection::new(),
            checkpointed: AtomicU64::new(data_bytes(stamp.allocated)?),
            settled_catalog: AtomicU64::new(settled_catalog),
            settled_ts: AtomicU64::new(stamp.ts),
            bg_checkpoint: OnceLock::new(),
            durable_flusher: OnceLock::new(),
            superseded: AtomicBool::new(false),
            advance_subscribers_count: AtomicUsize::new(0),
            advance_hub: Arc::new(DurableAdvanceHub::new(replay.newest)),
            seal_flush_lock: Mutex::new(()),
            raft_index: Arc::new(RaftIndexHistory::new(initial_raft)),
            retired_cleanup: Mutex::new(None),
        };
        if needs_cut_checkpoint {
            // Crash-safe 3-step exact-cut persistence (`safe-to-rerun`):
            // 1. Durably checkpoint `[..=replay.newest]` with `cut_pending = true` in both
            //    `Journal` and `File::Data` header (even if `replay.records` is empty).
            // 2. Truncate AND sync EVERY redo lane/turn to 0 bytes.
            // 3. Persist a clean `cut_pending = false` journal & header so normal reopens resume.
            db.finish_recovery_cut_checkpoint(replay.newest)?;
        }
        Ok(db)
    }

    fn wipe_and_sync_all_redo(disk: &dyn Disk) -> Result<()> {
        for lane in 0..disk.lanes() {
            for turn in 0..2 {
                let file = File::Redo { lane, turn };
                if disk.len(file)? > 0 {
                    disk.truncate(file, 0)?;
                }
                disk.sync(file)?;
            }
        }
        Ok(())
    }

    fn finish_recovery_cut_checkpoint(&self, cut_ts: Ts) -> Result<()> {
        self.redo.usable()?;
        if self.v.root_slots() > HEADER_ROOT_SLOTS {
            return Err(LimboError::TooBig);
        }
        let mut last = self.last.lock();
        let cut_seq = last.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        // Step 1: persist cut checkpoint durably with `cut_pending = true` in both Journal and
        // File::Data header (never skipped as Clean even when `cut_ts == settled_ts`).
        let (stamp, list, v2_headers, list_meta, causal_floor_sec, epoch, catalog, header_ep) = {
            let _alone = self.gate.write();
            let (roots, catalog) = self.v.roots_with_epoch();
            let mut list = self.v.corrections(cut_ts)?;
            {
                let mut orders = self.orders.lock();
                orders.retain(|&t, _| !self.v.tree_retired(t));
                list.extend(orders.iter().filter_map(|(&tree, order)| {
                    let live = usize::try_from(tree)
                        .ok()
                        .and_then(|idx| roots.get(idx))
                        .is_some_and(|&r| r != 0);
                    live.then(|| Op::Ordered {
                        tree,
                        order: order.clone(),
                    })
                }));
            }
            let header = self.header.latest();
            let authority = self.header_authority();
            let v2_headers = authority == HeaderAuthority::V2Complete;
            if authority != HeaderAuthority::Absent || header != HeaderMetadata::default() {
                list.push(Op::Header(header));
            }
            let ckpt_sec = self.redo.committed_commit_sec();
            let causal_floor_sec = self.redo.causal_floor_sec();
            let list_meta = CommitMeta {
                commit_sec: if ckpt_sec > 0 { Some(ckpt_sec) } else { None },
                raft_index: self.raft_index_at(cut_ts),
            };
            let stamp = Stamp {
                seq: cut_seq,
                ts: cut_ts,
                allocated: self.v.pool.allocated(),
                roots,
            };
            let epoch = self.v.pool.begin_copy()?;
            let header_ep = self.header_epoch.load(Ordering::Acquire);
            (
                stamp,
                list,
                v2_headers,
                list_meta,
                causal_floor_sec,
                epoch,
                catalog,
                header_ep,
            )
        };
        let pages = Journal::write_with_options(
            &*self.disk,
            &stamp,
            &list,
            JournalWriteOpts {
                v2_headers,
                meta: list_meta,
                causal_floor_sec,
                cut_pending: true,
            },
            |each| self.v.pool.copy_owed(epoch, stamp.allocated, each),
        )?;
        Journal::apply_paced(&*self.disk, &stamp, &pages, true, None)?;
        self.v
            .clock
            .at_publish(|_| self.redo.held_by_checkpoint(stamp.ts));
        self.v.pool.settle(epoch, stamp.allocated)?;
        let checkpointed = data_bytes(stamp.allocated)?;
        self.checkpointed.store(checkpointed, Ordering::Release);
        self.redo
            .bound_logged_lag(checkpoint_threshold(checkpointed));
        self.settled_catalog.store(catalog, Ordering::Release);
        self.settled_header_epoch
            .store(header_ep, Ordering::Release);
        self.settled_ts.store(stamp.ts, Ordering::Release);
        *last = cut_seq;

        // Step 2: durably truncate and sync EVERY redo lane/turn to 0 bytes.
        Self::wipe_and_sync_all_redo(&*self.disk)?;

        // Step 3: clear `cut_pending = false` durably in a fresh alternating 0-page Journal and
        // `File::Data` header so subsequent commits and reopens proceed normally.
        let clean_seq = cut_seq.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let clean_stamp = Stamp {
            seq: clean_seq,
            ..stamp
        };
        let _ = Journal::write_with_options(
            &*self.disk,
            &clean_stamp,
            &list,
            JournalWriteOpts {
                v2_headers,
                meta: list_meta,
                causal_floor_sec,
                cut_pending: false,
            },
            |_| Ok(()),
        )?;
        Self::write_header_with_flags(&*self.disk, &clean_stamp, false)?;
        self.disk.sync(File::Data)?;
        *last = clean_seq;
        let next_turn = usize::from(!clean_seq.is_multiple_of(2));
        self.redo.reset_after_cut_wipe(next_turn, cut_ts);
        self.advance_durable_and_wake(cut_ts);
        Ok(())
    }

    /// Makes `changes` directly, with no versions (recovery): the row changes between two trees
    /// made or dropped side by side ([`Database::apply_rows`]), each tree made or dropped
    /// (`AC-NS.2.5`) once every change before it is made, a made tree ordered by `cmp` of its id.
    /// Orders and header metadata were read ahead of the replay.
    fn apply<'a>(
        v: &Versioned,
        changes: impl Iterator<Item = &'a Op>,
        cmp: &dyn Fn(u64) -> Comparator,
    ) -> Result<()> {
        type PendingBulkPage<'b> = (u16, u16, &'b [u8]);
        let mut rows = Vec::new();
        let mut pending_bulk: FxHashMap<u64, FxHashMap<u64, PendingBulkPage<'a>>> =
            FxHashMap::default();
        for op in changes {
            match op {
                Op::Made { tree } => {
                    if !pending_bulk.is_empty() {
                        return Err(corrupt("incomplete bulk tree pages before tree creation"));
                    }
                    Self::apply_rows(v, std::mem::take(&mut rows))?;
                    v.remake_tree(*tree, cmp(*tree))?;
                }
                Op::Dropped { tree } => {
                    if !pending_bulk.is_empty() {
                        return Err(corrupt("incomplete bulk tree pages before tree drop"));
                    }
                    Self::apply_rows(v, std::mem::take(&mut rows))?;
                    v.drop_tree(*tree)?;
                }
                Op::Put { tree, key, value } if *tree == redo::BULK_PAGE_TREE => {
                    let bp = redo::decode_bulk_page(key, value)?;
                    let pages = pending_bulk.entry(bp.tree).or_default();
                    if pages
                        .insert(bp.rel_page, (bp.head_len, bp.tail_start, bp.data))
                        .is_some()
                    {
                        return Err(corrupt("duplicate bulk page index in redo"));
                    }
                }
                Op::Put { tree, key, value } if *tree == redo::PUBLISH_ROOT_TREE => {
                    Self::apply_rows(v, std::mem::take(&mut rows))?;
                    let publish = redo::decode_publish_root(key, value)?;
                    let pages = pending_bulk
                        .remove(&publish.tree)
                        .ok_or_else(|| corrupt("publish root without bulk pages"))?;
                    let expected_pages = usize::try_from(publish.page_count)
                        .map_err(|_| corrupt("publish root page_count overflow"))?;
                    if pages.len() != expected_pages {
                        return Err(corrupt("publish root page count mismatch"));
                    }
                    let mut rel_to_pool: Vec<u64> = Vec::new();
                    rel_to_pool
                        .try_reserve_exact(expected_pages)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    for _ in 0..expected_pages {
                        rel_to_pool.push(v.pool.allocate()?);
                    }
                    for rel_idx in 0..expected_pages {
                        let rel_u64 =
                            u64::try_from(rel_idx).map_err(|_| LimboError::IntegerOverflow)?;
                        let &(head_len, tail_start, data) = pages
                            .get(&rel_u64)
                            .ok_or_else(|| corrupt("missing bulk page index in redo"))?;
                        let pool_page = rel_to_pool
                            .get(rel_idx)
                            .copied()
                            .ok_or_else(|| corrupt("relocated pool page missing"))?;
                        let mut w = v.pool.write(pool_page)?;
                        blink::decode_and_relocate_fresh_page(
                            head_len,
                            tail_start,
                            data,
                            &rel_to_pool,
                            &mut w,
                        )?;
                    }
                    let root_idx = usize::try_from(publish.root_rel_page)
                        .map_err(|_| corrupt("publish root index overflow"))?;
                    let root_pool_page = rel_to_pool
                        .get(root_idx)
                        .copied()
                        .ok_or_else(|| corrupt("publish root index out of range"))?;
                    let expected_root_level = publish
                        .height
                        .checked_sub(1)
                        .ok_or_else(|| corrupt("publish root height is zero"))?;
                    {
                        let root_r = v.pool.read(root_pool_page)?;
                        if page::level(&root_r)? != expected_root_level {
                            return Err(corrupt("publish root page level does not match height"));
                        }
                    }
                    v.install_fresh_tree_plain(publish.tree, root_pool_page)?;
                }
                Op::Put { .. } | Op::Remove { .. } | Op::EscrowAdd { .. } => rows.push(op),
                Op::Ordered { .. } | Op::Header(_) | Op::EpochSeal { .. } => {}
            }
        }
        if !pending_bulk.is_empty() {
            return Err(corrupt("dangling bulk tree pages without publish root"));
        }
        Self::apply_rows(v, rows)
    }

    /// Makes row changes directly, with no versions (recovery), side by side: each row's changes in
    /// their order on one thread of as many as the machine runs (SiloR's parallel replay: Zheng,
    /// Tu, Liskov, Madden, OSDI 2014), so the rows end as one thread making them in order would
    /// leave them.
    fn apply_rows(v: &Versioned, changes: Vec<&Op>) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        // No more replayers than the pool's frames can hold latched at once (G7 step 4): past
        // that, a pool whose every frame is latched refuses.
        let parts = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .min(
                v.pool
                    .capacity()
                    .checked_div(super::blink::WRITER_LATCHES)
                    .unwrap_or(1),
            )
            .max(1);
        let mut by: Vec<Vec<&Op>> = vec![Vec::new(); parts];
        for op in changes {
            by.get_mut(partition(op, parts))
                .ok_or(LimboError::IntegerOverflow)?
                .push(op);
        }
        std::thread::scope(|scope| {
            let workers: Vec<_> = by
                .into_iter()
                .filter(|ops| !ops.is_empty())
                .map(|ops| {
                    scope.spawn(move || -> Result<()> {
                        let mut d = Descender::new();
                        for op in ops {
                            v.with_tree(Self::tree_of(op)?, |t| {
                                t.apply_plain(&v.pool, &mut d, op)
                            })?;
                        }
                        Ok(())
                    })
                })
                .collect();
            for w in workers {
                w.join().map_err(|_| {
                    LimboError::InternalError("versioned storage: a recovery replayer ended".into())
                })??;
            }
            Ok(())
        })
    }

    /// A new database of `trees` empty trees: checkpoint 0.
    fn create(
        disk: Arc<dyn Disk>,
        room: Room,
        trees: usize,
        cmp: impl Fn() -> Comparator,
    ) -> Result<Self> {
        let all = trees.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        if all > HEADER_ROOT_SLOTS {
            return Err(LimboError::TooBig);
        }
        let v = Versioned::new_in(Pool::backed_in(room, disk.clone(), 0)?, all, |i| {
            if i == trees {
                bytes_order()
            } else {
                cmp()
            }
        })?;
        let allocated = v.pool.allocated();
        let epoch = v.pool.begin_copy()?;
        let (roots, settled_catalog) = v.roots_with_epoch();
        let stamp = Stamp {
            seq: 0,
            ts: 0,
            allocated,
            roots,
        };
        // What the redo files hold is no record (the caller found none) of this database.
        let ends = vec![[0, 0]; disk.lanes()];
        redo::trim(&*disk, &ends)?;
        let initial_header = HeaderMetadata::default();
        let initial_list = [Op::Header(initial_header)];
        let pages = Journal::write(
            &*disk,
            &stamp,
            &initial_list,
            true,
            CommitMeta::default(),
            |each| v.pool.copy_owed(epoch, allocated, each),
        )?;
        Journal::apply(&*disk, &stamp, &pages)?;
        v.pool.settle(epoch, allocated)?;
        v.clock.enable_durable_snapshots(0);
        let redo = Arc::new(Redo::new(ends, 0, 0, 0)?);
        redo.bound_logged_lag(checkpoint_threshold(data_bytes(allocated)?));
        let lz4_scratch = Lz4ScratchInner::new(
            v.pool.source().map(|_| v.clock.budget().credit_source()),
            redo.lane_count(),
        );
        Ok(Self {
            disk,
            v,
            redo,
            lz4_scratch,
            gate: ShardedGate::new(),
            last: Mutex::new(0),
            columns: RwLock::new(Vec::new()),
            column_tree_mask: AtomicU64::new(0),
            overflow: u64::try_from(trees).map_err(|_| LimboError::IntegerOverflow)?,
            orders: Mutex::new(HashMap::new()),
            header: HeaderHistory::new(initial_header),
            committed_pg_next_oid: AtomicU32::new(initial_header.pg_next_oid),
            schema_cookie: AtomicU32::new(initial_header.schema_cookie),
            schema_cookie_observer: OnceLock::new(),
            header_authority: AtomicU8::new(HeaderAuthority::V2Complete as u8),
            header_content_ts: AtomicU64::new(0),
            header_field_ts: [const { AtomicU64::new(0) }; HeaderDelta::FIELD_COUNT],
            header_oid_ts: AtomicU64::new(0),
            header_epoch: AtomicU64::new(0),
            settled_header_epoch: AtomicU64::new(0),
            collection: Collection::new(),
            checkpointed: AtomicU64::new(data_bytes(allocated)?),
            settled_catalog: AtomicU64::new(settled_catalog),
            settled_ts: AtomicU64::new(0),
            bg_checkpoint: OnceLock::new(),
            durable_flusher: OnceLock::new(),
            superseded: AtomicBool::new(false),
            advance_subscribers_count: AtomicUsize::new(0),
            advance_hub: Arc::new(DurableAdvanceHub::new(0)),
            seal_flush_lock: Mutex::new(()),
            raft_index: Arc::new(RaftIndexHistory::new(None)),
            retired_cleanup: Mutex::new(None),
        })
    }

    /// The tree of a row change (a checkpoint's correction or a replayed one).
    fn tree_of(op: &Op) -> Result<u64> {
        match op {
            Op::Put { tree, .. } | Op::Remove { tree, .. } | Op::EscrowAdd { tree, .. } => {
                Ok(*tree)
            }
            Op::Made { .. }
            | Op::Dropped { .. }
            | Op::Ordered { .. }
            | Op::Header(_)
            | Op::EpochSeal { .. } => {
                Err(corrupt("a row change naming a tree DDL or header metadata"))
            }
        }
    }

    /// Makes an empty tree ordered by `cmp` (`AC-NS.2.5`), logged as a record of its own, durable
    /// before it returns: its id. Row changes and checkpoints wait for it. `cmp` must order as the
    /// comparison the database is opened with: recovery remakes the tree with that one, until the
    /// catalog names a comparison per tree (G7 step 2's `sqlite_schema`).
    pub fn make_tree(&self, d: &mut Descender, cmp: Comparator) -> Result<u64> {
        let _alone = self.gate.write();
        self.redo.usable()?;
        if self.v.root_slots() >= HEADER_ROOT_SLOTS {
            return Err(LimboError::TooBig);
        }
        let id = self.v.make_tree_bounded(cmp, HEADER_ROOT_SLOTS)?;
        let logged = self.log_alone(d, Op::Made { tree: id }, |_| Ok(()));
        if logged.is_err() {
            self.v.drop_tree(id)?;
        }
        logged.map(|_| id)
    }

    /// Allocates an uncommitted provisional tree owned by `txn` under `self.gate.read()` so a
    /// concurrent checkpoint cannot advance `pool.epoch` between `pool.allocate()` and
    /// `pool.write(root)`.
    pub(crate) fn make_provisional_tree(
        &self,
        txn: &mut Txn,
        cmp: Comparator,
        max_slots: usize,
    ) -> Result<u64> {
        let _changing = self.gate.read();
        self.v.make_provisional_tree(txn, cmp, max_slots)
    }

    /// Drops tree `tree` (`AC-NS.2.5`), logged as a record of its own, durable before it returns;
    /// refused (`Busy`) while a transaction still open has changed one of its rows or holds an
    /// escrow reservation on one; its escrow registrations are retired with it (§16.6). The tree is
    /// marked dropped as the record's timestamp publishes (`DropReady::mark`), so a snapshot
    /// started before it still reads the tree and none started at or past it does. Its pages
    /// stay in the file, unreferenced: the pool keeps no free list yet. Row changes and
    /// checkpoints wait for it.
    pub fn drop_tree(&self, d: &mut Descender, tree: u64) -> Result<()> {
        let tree = self.user_tree(tree)?;
        let _alone = self.gate.write();
        self.redo.usable()?;
        if self.v.open_changes(tree)? {
            return Err(LimboError::Busy);
        }
        let ready = self.v.ready_drop(tree)?;
        self.log_alone(d, Op::Dropped { tree }, |at| ready.mark(at))?;
        // The drop is durable: a dropped slot left unretired here is retired by the next
        // collection or drop, which retry it. Retain comparator bytes in `self.orders` until
        // physical tree retirement so any active pinned snapshot still exports the exact order.
        if let Err(error) = self.v.dropped(tree) {
            tracing::warn!(
                target: "amphora.versioned",
                event = "drop_retire_deferred",
                tree,
                %error,
                "a durable drop's slot was left for the next collection to retire"
            );
        }
        self.orders.lock().retain(|&t, _| !self.v.tree_retired(t));
        Ok(())
    }

    /// Records tree `tree`'s order, `order` as the opener encodes it (G7 step 2, `AC-NS.2.1`),
    /// logged as a record of its own, durable before it returns: given before any row of the tree
    /// is written, so recovery orders the tree by it (`open_ordered`'s `order`) before it replays
    /// one. Row changes and checkpoints wait for it.
    /// Refused for a tree already dropped: its order would outlive it in `orders` and the log.
    pub fn order_tree(&self, d: &mut Descender, tree: u64, order: Vec<u8>) -> Result<()> {
        let tree = self.user_tree(tree)?;
        let _alone = self.gate.write();
        self.redo.usable()?;
        self.v.with_tree(tree, |_| Ok(()))?;
        let op = Op::Ordered { tree, order };
        self.log_alone(d, op.clone(), |_| Ok(()))?;
        if let Op::Ordered { tree, order } = op {
            self.orders.lock().insert(tree, order);
        }
        Ok(())
    }

    /// Logs `op` alone at the next timestamp, durable, under the gate held exclusive: that
    /// timestamp. `logged` runs with it once the record is in the log, under the publish lock
    /// before the timestamp is published, so what it changes in memory is in every snapshot
    /// that has the record.
    fn log_alone(
        &self,
        d: &mut Descender,
        op: Op,
        logged: impl FnOnce(Ts) -> Result<()>,
    ) -> Result<Ts> {
        let mut ops_stream = Vec::new();
        let op_len = redo::op_encoded_len(&op)?;
        ops_stream
            .try_reserve_exact(op_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        redo::encode_op_into(&mut ops_stream, &op)?;
        let (frame, compressed) =
            self.lz4_scratch
                .prepare_frame(&ops_stream, 1, self.v.clock.budget())?;
        let payload = compressed
            .as_ref()
            .map_or(ops_stream.as_slice(), Lz4ScratchGuard::as_slice);
        self.settle_seals_gate_held()?;
        let txn = self.v.clock.begin()?;
        let mut lane = self.redo.route_lane(0);
        let ts = self.v.commit_logged(
            txn,
            d,
            |_| Ok(()),
            |ts, _, ()| {
                let routed = self.redo.route_lane(ts);
                lane = routed;
                let ready = self.redo.ready_framed(routed, ts, &frame, payload)?;
                self.redo
                    .push_framed_serial(ready, self.v.clock.has_pending_seal())?;
                // The record is in the log: memory left short of it would disagree with what
                // recovery replays, so the log takes no more records.
                logged(ts).inspect_err(|e| self.redo.poison(e))
            },
        )?;
        drop(compressed);
        self.redo.sync_arc(&self.disk, lane, ts)?;
        self.advance_durable_and_wake(ts);
        Ok(ts)
    }

    fn write_header(disk: &dyn Disk, stamp: &Stamp) -> Result<()> {
        Self::write_header_with_flags(disk, stamp, false)
    }

    fn write_header_with_flags(disk: &dyn Disk, stamp: &Stamp, cut_pending: bool) -> Result<()> {
        let mut body = Vec::new();
        stamp.encode(&mut body)?;
        let flags = if cut_pending {
            PAGES_FLUSHED | CUT_PENDING_FLAG
        } else {
            PAGES_FLUSHED
        };
        let marker = flags.to_le_bytes();
        // Preserve every root slot in the legacy page. A full page replays its journal on open.
        if body
            .len()
            .saturating_add(SEAL_LEN)
            .saturating_add(marker.len())
            <= PAGE_SIZE
        {
            body.extend_from_slice(&marker);
        }
        let mut page = seal(HEADER_MAGIC, &body)?;
        if page.len() > PAGE_SIZE {
            return Err(LimboError::TooBig);
        }
        page.resize(PAGE_SIZE, 0);
        disk.write_at(File::Data, 0, &page)
    }

    /// Current committed atomic database header metadata (all 11 SQLite/PG header cookies +
    /// `version_valid_for`), read lock-free.
    #[inline]
    pub fn header_metadata(&self) -> HeaderMetadata {
        self.header.latest()
    }

    /// MVCC-consistent committed database header metadata visible at snapshot timestamp `read_ts`
    /// (lock-free whenever `read_ts >= latest_header_ts`).
    #[inline]
    pub fn header_at(&self, read_ts: Ts) -> HeaderMetadata {
        self.header.at(read_ts)
    }

    /// Lock-free committed `schema_cookie` mirror.
    #[inline]
    #[must_use]
    pub fn schema_cookie(&self) -> u32 {
        self.schema_cookie.load(Ordering::SeqCst)
    }

    /// Attaches the owning [`super::switch::Storage`] generation so committed schema cookie
    /// updates publish directly into `Storage`'s packed lock-free cache under `Clock::publish`.
    pub(super) fn attach_schema_cookie_observer(
        &self,
        storage: Weak<super::switch::Storage>,
        gen_id: u64,
    ) {
        let _ = self.schema_cookie_observer.set((storage, gen_id));
    }

    /// Current persisted [`HeaderAuthority`] state (`Absent`, `V1Partial`, or `V2Complete`).
    #[inline]
    #[must_use]
    pub fn header_authority(&self) -> HeaderAuthority {
        HeaderAuthority::from_u8(self.header_authority.load(Ordering::Acquire))
    }

    /// Whether this database already holds a complete v2 `Op::Header` record in its checkpoint
    /// journal or redo stream (distinguishes newly created/migrated stores from legacy
    /// pre-migration `Absent` or partial 4-cookie `V1Partial` roots).
    #[inline]
    #[must_use]
    pub fn has_authoritative_header(&self) -> bool {
        self.header_authority() == HeaderAuthority::V2Complete
    }

    /// Whether tree `tree` already has a durable recorded order in `self.orders`.
    pub fn has_recorded_order(&self, tree: u64) -> bool {
        self.orders.lock().contains_key(&tree)
    }

    /// Atomically imports a legacy pager header into a pre-migration flat root (`Absent` or
    /// `V1Partial`, `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.2`), merging v1's core fields with
    /// the legacy pager's extended cookies and committing a full v2 `Op::Header`. Idempotent.
    pub fn import_legacy_header(
        &self,
        d: &mut Descender,
        meta: HeaderMetadata,
    ) -> Result<HeaderMetadata> {
        let merged = match self.header_authority() {
            HeaderAuthority::V2Complete => return Ok(self.header_metadata()),
            HeaderAuthority::Absent => meta,
            HeaderAuthority::V1Partial => {
                let v1 = self.header_metadata();
                HeaderMetadata {
                    schema_cookie: v1.schema_cookie.max(meta.schema_cookie),
                    user_version: if v1.user_version != 0 {
                        v1.user_version
                    } else {
                        meta.user_version
                    },
                    application_id: if v1.application_id != 0 {
                        v1.application_id
                    } else {
                        meta.application_id
                    },
                    pg_next_oid: v1.pg_next_oid.max(meta.pg_next_oid),
                    ..meta
                }
            }
        };
        let mut txn = self.begin()?;
        self.set_header_delta(&mut txn, HeaderDelta::from_full(merged))?;
        match self.commit_inner_with_header(txn, d, None, true, false, || Ok(())) {
            Ok((_, _, _, committed)) => Ok(committed.unwrap_or_else(|| self.header_metadata())),
            Err(LimboError::WriteWriteConflict) if self.has_authoritative_header() => {
                Ok(self.header_metadata())
            }
            Err(e) => Err(e),
        }
    }

    /// Buffers a per-field [`HeaderDelta`] update on `txn`, resolved against the latest committed
    /// header under `Clock::publish` so independent cookie updates merge without clobbering.
    pub fn set_header_delta(&self, txn: &mut Txn, mut delta: HeaderDelta) -> Result<()> {
        if (delta.mask & HeaderDelta::BIT_PG_NEXT_OID) != 0 {
            let floor = self.committed_pg_next_oid.load(Ordering::Acquire);
            delta.values.pg_next_oid = delta.values.pg_next_oid.max(floor);
        }
        txn.set_header_delta(delta);
        Ok(())
    }

    /// Buffers an atomic [`HeaderMetadata`] update on `txn` (`Op::Header`), enforcing the
    /// database's monotonic `pg_next_oid` floor so OIDs never regress.
    pub fn set_header(&self, txn: &mut Txn, meta: HeaderMetadata) -> Result<()> {
        let floor = self.committed_pg_next_oid.load(Ordering::Acquire);
        txn.set_header(meta.with_monotonic_oid(floor))
    }

    /// Durably commits a standalone [`Op::Header`] record updating database header metadata
    /// atomically in the versioned redo log, returning the effective committed header.
    pub fn commit_header(&self, d: &mut Descender, meta: HeaderMetadata) -> Result<HeaderMetadata> {
        let mut txn = self.begin()?;
        self.set_header(&mut txn, meta)?;
        let (_, _, _, committed) =
            self.commit_inner_with_header(txn, d, None, true, false, || Ok(()))?;
        Ok(committed.unwrap_or_else(|| self.header_metadata()))
    }

    /// Monotonically advances and durably persists `pg_next_oid` via [`Op::Header`] synthesized
    /// under `Clock::publish` without altering `schema_cookie`, `user_version`, or
    /// `application_id` (`S1.5.4`).
    pub fn advance_pg_next_oid(&self, d: &mut Descender, next_oid: u32) -> Result<u32> {
        let cur_oid = self.committed_pg_next_oid.load(Ordering::Acquire);
        if next_oid <= cur_oid {
            let oid_ts = self.header_oid_ts.load(Ordering::Acquire);
            if oid_ts > 0 && self.durable() < oid_ts {
                self.flush_durable_through(oid_ts)?;
            }
            return Ok(self.committed_pg_next_oid.load(Ordering::Acquire));
        }
        let mut txn = self.begin()?;
        let (_, _, committed) = self.commit_once(
            &mut txn,
            d,
            CommitOpts {
                fixed_lane: None,
                durability: CommitDurability::SyncInline,
                recycle: ScratchRecycle::Drop,
                oid_floor: next_oid,
                raft_index: None,
                defer_visible: false,
            },
            None,
            Option::<fn() -> Result<()>>::None,
        )?;
        Ok(committed.map_or_else(
            || self.committed_pg_next_oid.load(Ordering::Acquire),
            |h| h.pg_next_oid,
        ))
    }

    /// Extracts the latest [`Op::Header`] record encoded in `redo`, clamping `pg_next_oid`
    /// monotonically across multiple header updates in the same transaction.
    fn latest_header_in_redo(redo: &RedoBuf) -> Result<Option<HeaderMetadata>> {
        let mut latest: Option<HeaderMetadata> = None;
        for op in OpIter::new(redo.as_bytes()) {
            if let OpRef::Header(meta) = op? {
                latest = Some(match latest {
                    Some(prev) => meta.with_monotonic_oid(prev.pg_next_oid),
                    None => meta,
                });
            }
        }
        Ok(latest)
    }

    pub fn begin(&self) -> Result<Txn> {
        self.v.clock.begin()
    }

    /// Begins a transaction reusing a connection's warmed [`TxnScratch`] bundle.
    pub fn begin_with_scratch(&self, scratch: TxnScratch) -> Result<Txn> {
        self.v.clock.begin_with_scratch(scratch)
    }

    /// Begins an autocommit write transaction reusing `scratch` without sealing the active
    /// parallel commit epoch (read-your-writes seals lazily if the statement scans or hits an
    /// unsealed key).
    pub(crate) fn begin_with_scratch_unsealed(&self, scratch: TxnScratch) -> Result<Txn> {
        self.v.clock.begin_with_scratch_unsealed(scratch)
    }

    /// Begins a transaction anchored at durable published commits (`durable_visible`), reusing
    /// a connection's warmed [`TxnScratch`] bundle (`AC-NS.2.1`, `T-T1.3.1`).
    pub fn begin_durable_with_scratch(&self, scratch: TxnScratch) -> Result<Txn> {
        self.v.clock.begin_durable_with_scratch(scratch)
    }

    /// Re-begins an already-finalized warm [`Txn`] directly in place with zero struct moves.
    pub(crate) fn rebegin_in_place(
        &self,
        txn: &mut Txn,
        needs_latest: bool,
        unsealed: bool,
    ) -> Result<()> {
        self.v.clock.rebegin_in_place(txn, !needs_latest, unsealed)
    }

    /// Highest commit timestamp known to be both published and durable on disk.
    #[inline]
    #[must_use]
    pub fn durable_published(&self) -> Ts {
        self.v.clock.durable_published()
    }

    /// Highest commit timestamp exposed externally without a durability barrier (`PRAGMA synchronous = OFF`).
    #[inline]
    #[must_use]
    pub fn unflushed_external_ts(&self) -> Ts {
        self.v.clock.unflushed_external()
    }

    /// Records that commit timestamp `ts` was exposed externally without a durability barrier.
    #[inline]
    pub fn record_unflushed_external(&self, ts: Ts) {
        self.v.clock.record_unflushed_external(ts);
    }

    /// Timestamp of the newest committed database header content update (`Op::Header`).
    #[inline]
    #[must_use]
    pub fn header_content_ts(&self) -> Ts {
        self.header_content_ts.load(Ordering::Acquire)
    }

    /// Refuses once the redo log or a checkpoint has poisoned durability until reopen.
    pub fn usable(&self) -> Result<()> {
        self.redo.usable()
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        self.v.clock.snapshot()
    }

    pub fn close_snapshot(&self, snap: Snapshot) {
        self.v.clock.close(snap.start);
    }

    /// A tree the caller may name: any but the overflow tree or reserved redo system trees.
    fn user_tree(&self, tree: u64) -> Result<u64> {
        if tree == self.overflow {
            return Err(LimboError::InternalError(format!(
                "versioned storage: tree {tree} is the overflow tree"
            )));
        }
        if redo::is_system_tree(tree) {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: tree {tree} is a reserved system tree"
            )));
        }
        Ok(tree)
    }

    /// Marks user tree `tree` as lexicographical byte-ordered (e.g. a rowid table tree).
    pub fn mark_tree_byte_order(&self, tree: u64) -> Result<()> {
        let tree = self.user_tree(tree)?;
        self.v.mark_tree_byte_order(tree);
        Ok(())
    }

    /// Currently available reclaimed pool pages awaiting reuse by future fresh tree builds.
    #[inline]
    #[must_use]
    pub fn reclaimed_pages(&self) -> usize {
        self.v.reclaimed_pages()
    }

    /// Cumulative pool pages reclaimed back into the recycler across aborted/replaced builds.
    #[inline]
    #[must_use]
    pub fn total_reclaimed_pages(&self) -> u64 {
        self.v.total_reclaimed_pages()
    }

    /// Cumulative pool pages reused from the recycler by subsequent fresh tree builds.
    #[inline]
    #[must_use]
    pub fn total_reused_pages(&self) -> u64 {
        self.v.total_reused_pages()
    }

    /// Current live root page of user tree `tree`.
    pub fn tree_root(&self, tree: u64) -> Result<u64> {
        let tree = self.user_tree(tree)?;
        self.v.with_tree(tree, |t| Ok(t.root()))
    }

    /// Verifies every B-link structural invariant of live user tree `tree`.
    pub fn verify_tree_structure(&self, tree: u64) -> Result<TreeStructureStats> {
        let tree = self.user_tree(tree)?;
        self.v.verify_tree_structure(tree)
    }

    /// Begins a transactional bottom-up [`FreshTreeSession`] on empty user tree `tree`.
    pub fn begin_fresh_tree_build(&self, txn: &mut Txn, tree: u64) -> Result<FreshTreeSession<'_>> {
        let tree = self.user_tree(tree)?;
        self.redo.usable()?;
        let inner = {
            let _changing = self.gate.read();
            self.v.begin_fresh_tree_build(txn, tree)?
        };
        Ok(FreshTreeSession {
            db: self,
            inner: Some(inner),
            overflow_chunks: None,
            tree,
            txn_id: txn.id,
        })
    }

    /// Convenience one-shot bottom-up fresh tree build staging all strictly ascending `rows` onto
    /// `txn` (automatically aborting and reclaiming pages on any error).
    pub fn build_fresh_tree<'k, 'v>(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        rows: impl IntoIterator<Item = (&'k [u8], &'v [u8])>,
    ) -> Result<FreshTreeSummary> {
        let mut session = self.begin_fresh_tree_build(txn, tree)?;
        for (k, v) in rows {
            session.push(d, txn, k, v)?;
        }
        session.finish_and_stage(txn)
    }

    /// Encodes all staged fresh trees of `txn` into one budget-charged `ops_stream` suffix
    /// containing compact relocatable [`redo::BULK_PAGE_TREE`] images and commit-bound
    /// [`redo::PUBLISH_ROOT_TREE`] records.
    fn encode_staged_fresh_redo(&self, txn: &Txn) -> Result<(BudgetedBulkBytes<'_>, u32)> {
        let mut out = BudgetedBulkBytes::new(self.v.clock.budget());
        let mut op_count = 0u32;
        let mut page_to_rel = BudgetedPageMap::new(self.v.clock.budget());
        let mut compact_data: Vec<u8> = Vec::new();
        for staged in txn.staged_fresh_trees() {
            page_to_rel.populate_sorted(&staged.allocated_pages)?;
            for (rel_idx, &pool_page) in staged.allocated_pages.iter().enumerate() {
                let rel_u64 = u64::try_from(rel_idx).map_err(|_| LimboError::IntegerOverflow)?;
                let (head_len, tail_start) = {
                    let r = self.v.pool.read(pool_page)?;
                    blink::encode_fresh_page_compact(&r, page_to_rel.as_slice(), &mut compact_data)?
                };
                let encoded_len = redo::bulk_page_encoded_len(compact_data.len())?;
                out.reserve_more(encoded_len)?;
                redo::encode_bulk_page_into(
                    &mut out.bytes,
                    staged.tree,
                    rel_u64,
                    head_len,
                    tail_start,
                    &compact_data,
                )?;
                op_count = op_count.checked_add(1).ok_or(LimboError::TooBig)?;
            }
            let page_count = u64::try_from(staged.allocated_pages.len())
                .map_err(|_| LimboError::IntegerOverflow)?;
            let root_rel =
                u64::try_from(staged.root_index).map_err(|_| LimboError::IntegerOverflow)?;
            let pub_len = redo::publish_root_encoded_len();
            out.reserve_more(pub_len)?;
            redo::encode_publish_root_into(
                &mut out.bytes,
                redo::PublishRoot {
                    tree: staged.tree,
                    root_rel_page: root_rel,
                    page_count,
                    height: staged.height,
                    key_count: staged.key_count,
                },
            )?;
            op_count = op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        }
        Ok((out, op_count))
    }

    /// Materializes staged overflow chunks of all staged fresh trees into `self.overflow` inside
    /// `txn` at commit time, releasing each tree's chunk buffer immediately after materializing it.
    fn materialize_staged_fresh_overflow(&self, txn: &mut Txn, d: &mut Descender) -> Result<()> {
        if !txn.has_staged_fresh_overflow() {
            return Ok(());
        }
        let count = txn.staged_fresh_trees().len();
        for idx in 0..count {
            let Some(chunks) = txn.take_staged_fresh_overflow_at(idx) else {
                continue;
            };
            if chunks.is_empty() {
                continue;
            }
            self.v.with_tree(self.overflow, |store| {
                for op in OpIter::new(chunks.as_bytes()) {
                    if let OpRef::Put { key, value, .. } = op? {
                        let _ = store.put(&self.v.pool, d, &self.v.clock, txn, key, value)?;
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    /// Extracts leaf cells of staged fresh trees that have registered column feeds into a
    /// budget-charged [`BudgetedColumnOps`] buffer so column copies receive every row atomically
    /// on commit (`never-trade-functionality`, `CLAUDE.md §2`).
    fn extract_staged_fresh_column_ops(&self, txn: &Txn) -> Result<BudgetedColumnOps<'_>> {
        let feeds = self.columns.read();
        let mut out = BudgetedColumnOps::new(self.v.clock.budget());
        if feeds.is_empty() {
            return Ok(out);
        }
        for staged in txn.staged_fresh_trees() {
            if !feeds.iter().any(|f| f.tree() == staged.tree) {
                continue;
            }
            for &pool_page in &staged.allocated_pages {
                let r = self.v.pool.read(pool_page)?;
                if page::kind(&r)? != page::Kind::Leaf {
                    continue;
                }
                let count = page::count(&r)?;
                for i in 0..count {
                    out.push_put(staged.tree, page::key(&r, i)?, page::value(&r, i)?)?;
                }
            }
        }
        Ok(out)
    }

    /// The row under `key` in `tree` as `snap` sees it, its chunks put back after its cell's
    /// value (`AC-NS.2.4`).
    pub fn get(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let tree = self.user_tree(tree)?;
        let Some(mut value) = self.v.with_tree_at(tree, snap, |t| {
            t.get(&self.v.pool, d, &self.v.clock, snap, key)
        })?
        else {
            return Ok(None);
        };
        self.join(d, snap, tree, key, &mut value)?;
        Ok(Some(value))
    }

    /// [`Database::get`] of each key of `keys`, by its place in `keys`, the keys' descents
    /// interleaved on one core's `sched` ([`super::blink::Tree::read_many`], which takes
    /// `interrupted` and frees every slot however the batch ends). A cell with no older versions
    /// is the row every snapshot sees, read where the probe finds it; a key whose cell has older
    /// versions, or an absent key while a graveyard may hold a row for `snap`, is read as
    /// [`Database::get`] reads it. `interrupted` is also checked across snapshot resolution and
    /// overflow chunk reassembly.
    pub fn get_many(
        &self,
        d: &mut Descender,
        sched: &mut CoreCoroScheduler<usize>,
        snap: &Snapshot,
        tree: u64,
        keys: &[&[u8]],
        interrupted: &dyn Fn() -> bool,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let tree = self.user_tree(tree)?;
        let mut rows: Vec<Option<Vec<u8>>> = Vec::new();
        rows.try_reserve_exact(keys.len())?;
        rows.resize(keys.len(), None);
        let mut by_snapshot: Vec<usize> = Vec::new();
        let past = || corrupt("a probe of a key past its batch");
        self.v.with_tree_at(tree, snap, |t| {
            t.tree()
                .read_many(&self.v.pool, d, sched, keys, interrupted, |i, cell| {
                    match cell {
                        Some(c) if !c.flags.versioned => {
                            *rows.get_mut(i).ok_or_else(past)? = if c.flags.removed {
                                None
                            } else {
                                Some(c.value.to_vec())
                            };
                        }
                        Some(_) => {
                            by_snapshot.try_reserve(1)?;
                            by_snapshot.push(i);
                        }
                        None => {
                            if t.needs_graveyard(snap.start) {
                                by_snapshot.try_reserve(1)?;
                                by_snapshot.push(i);
                            }
                        }
                    }
                    Ok(())
                })?;
            for &i in &by_snapshot {
                if interrupted() {
                    return Err(LimboError::Interrupt);
                }
                let key = keys.get(i).ok_or_else(past)?;
                *rows.get_mut(i).ok_or_else(past)? =
                    t.get(&self.v.pool, d, &self.v.clock, snap, key)?;
            }
            Ok(())
        })?;
        for (row, key) in rows.iter_mut().zip(keys) {
            if interrupted() {
                return Err(LimboError::Interrupt);
            }
            if let Some(value) = row {
                self.join_until(d, snap, tree, key, value, interrupted)?;
            }
        }
        Ok(rows)
    }

    /// Appends to `value`, a cell's value of the row under `key` in `tree`, the chunks `snap`
    /// sees, if it continues in any (`AC-NS.2.4`): chunk 0 on, to the first absent.
    pub fn join(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        key: &[u8],
        value: &mut Vec<u8>,
    ) -> Result<()> {
        self.join_until(d, snap, tree, key, value, &|| false)
    }

    fn join_until(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        key: &[u8],
        value: &mut Vec<u8>,
        interrupted: &dyn Fn() -> bool,
    ) -> Result<()> {
        if !overflow::continues(key, value) {
            return Ok(());
        }
        self.v.with_tree(self.overflow, |chunks| {
            for i in 0..=overflow::max_chunks(key)? {
                if interrupted() {
                    return Err(LimboError::Interrupt);
                }
                let ck = overflow::chunk_key(tree, key, i);
                match chunks.get(&self.v.pool, d, &self.v.clock, snap, &ck)? {
                    Some(chunk) => {
                        value.try_reserve(chunk.len())?;
                        value.extend_from_slice(&chunk);
                    }
                    None => return Ok(()),
                }
            }
            Err(corrupt(
                "a row with more chunks than its longest value takes",
            ))
        })
    }

    /// Up to `most` rows of `tree` from `from` on as `snap` sees them, in key order, each with its
    /// chunks put back (`AC-NS.2.4`).
    pub fn scan(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        from: Option<&[u8]>,
        most: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let tree = self.user_tree(tree)?;
        let rows = self.v.with_tree_at(tree, snap, |t| {
            t.scan(&self.v.pool, d, &self.v.clock, snap, from, most)
        })?;
        self.joined(d, snap, tree, rows)
    }

    /// The rows of `tree` after `after` (from the least with none) as `snap` sees them, in key
    /// order, up to the first whose cells' bytes with the ones before reach `bytes`, each with its
    /// chunks put back (`AC-NS.2.4`): at least one row unless none is left.
    pub fn page(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        after: Option<&[u8]>,
        bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let tree = self.user_tree(tree)?;
        let rows = self.v.with_tree_at(tree, snap, |t| {
            t.page(&self.v.pool, d, &self.v.clock, snap, after, bytes)
        })?;
        self.joined(d, snap, tree, rows)
    }

    /// `rows` of `tree`, each with the chunks `snap` sees put back.
    fn joined(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        mut rows: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        for (key, value) in &mut rows {
            self.join(d, snap, tree, key, value)?;
        }
        Ok(rows)
    }

    /// Inserts a strictly ascending slice of fresh non-overflow `(key, value)` rows into `tree`
    /// under one shared gate acquisition and leaf-batched B-link writes. Any overflowing row
    /// interrupts the batch cleanly before it so the caller (or loop here) inserts it via
    /// [`Database::put`] with overflow chunking intact.
    pub fn put_sorted_fresh_rowid_batch(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        rows: &[(&[u8], &[u8])],
    ) -> Result<BatchInsertOutcome> {
        if rows.is_empty() {
            return Ok(BatchInsertOutcome::AllInserted);
        }
        let tree_id = self.user_tree(tree)?;
        let mut pos = 0usize;
        while pos < rows.len() {
            // Find the longest contiguous non-overflow run starting at `pos`.
            let mut end = pos;
            while let Some(&(key, value)) = rows.get(end) {
                let (head, chunks) = overflow::split(key, value)?;
                if !chunks.is_empty() || head.len() != value.len() {
                    break;
                }
                end = end.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            }
            if end > pos {
                let slice = rows.get(pos..end).unwrap_or(&[]);
                let _changing = self.gate.read();
                for &(key, _) in slice {
                    self.v.refuse_escrowed_write(tree_id, key)?;
                }
                self.v.attach_trees(txn);
                let outcome = self.v.with_tree_for_txn(tree_id, txn.id, |t| {
                    t.put_sorted_fresh_batch(&self.v.pool, d, &self.v.clock, txn, slice)
                })?;
                match outcome {
                    BatchInsertOutcome::AllInserted => {
                        pos = end;
                    }
                    BatchInsertOutcome::ConflictAt {
                        pos: rel,
                        inserted: rel_ins,
                    } => {
                        let abs_pos = pos.checked_add(rel).ok_or(LimboError::IntegerOverflow)?;
                        let abs_ins = pos
                            .checked_add(rel_ins)
                            .ok_or(LimboError::IntegerOverflow)?;
                        if let Some(&(conflict_key, _)) = rows.get(abs_pos) {
                            self.v.keep_point(txn, tree_id, conflict_key)?;
                        }
                        return Ok(BatchInsertOutcome::ConflictAt {
                            pos: abs_pos,
                            inserted: abs_ins,
                        });
                    }
                }
            }
            if let Some(&(key, value)) = rows.get(pos) {
                let visible = {
                    let mut scratch = Vec::new();
                    let _changing = self.gate.read();
                    self.v
                        .with_tree_for_txn(tree_id, txn.id, |t| t.check_writable_for(txn))?;
                    self.v.with_tree_at(tree_id, &txn.newest(), |t| {
                        t.get_into(
                            &self.v.pool,
                            d,
                            &self.v.clock,
                            &txn.newest(),
                            key,
                            &mut scratch,
                        )
                    })?
                };
                if visible {
                    self.v.keep_point(txn, tree_id, key)?;
                    return Ok(BatchInsertOutcome::ConflictAt { pos, inserted: pos });
                }
                let _ = self.put(d, txn, tree, key, value)?;
                txn.note_fww_subsumed();
                pos = pos.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            }
        }
        Ok(BatchInsertOutcome::AllInserted)
    }

    /// `txn` puts `value` under `key` in `tree`, its tail past a cell's room as chunks in the
    /// overflow tree (`AC-NS.2.4`), the previous row's chunks past the new one's removed: the row it
    /// saw there before, if any, whole.
    pub fn put(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let tree = self.user_tree(tree)?;
        let (head, chunks) = overflow::split(key, value)?;
        // Checked under the gate, which `register_escrow_column` takes exclusive: a registration
        // is wholly before the check or wholly after the install.
        let _changing = self.gate.read();
        self.v.refuse_escrowed_write(tree, key)?;
        let before = self.v.with_tree_for_txn(tree, txn.id, |t| {
            t.put(&self.v.pool, d, &self.v.clock, txn, key, head)
        })?;
        self.put_overflow_tail(d, txn, tree, key, before, chunks)
    }

    /// Like [`Database::put`] through a cursor's kept tree, `table_rowid` observed by the tree's
    /// rowid allocator first: the kept tree is used while it is current
    /// ([`HeldTree::current`]), read under the gate, so a drop, which takes the gate exclusive,
    /// is wholly before or wholly after the write; otherwise the tree as the catalog has it now,
    /// refused (`no tree`) once dropped (`AC-NS.2.5`).
    pub(super) fn put_on_vtree(
        &self,
        held: &HeldTree,
        d: &mut Descender,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
        table_rowid: Option<i64>,
    ) -> Result<Option<Vec<u8>>> {
        let tree = self.user_tree(held.id())?;
        let (head, chunks) = overflow::split(key, value)?;
        let _changing = self.gate.read();
        self.v.refuse_escrowed_write(tree, key)?;
        let txn_id = txn.id;
        let mut put = |vt: &VTree| {
            if let Some(rowid) = table_rowid {
                self.v.observe_rowid_on_vtree(txn, vt, rowid)?;
            }
            vt.put(&self.v.pool, d, &self.v.clock, txn, key, head)
        };
        let before = match held.current(&self.v, None) {
            Some(vt) => put(vt)?,
            None => self.v.with_tree_for_txn(tree, txn_id, put)?,
        };
        self.put_overflow_tail(d, txn, tree, key, before, chunks)
    }

    /// Single-descent `NotExists + Put` of an inline (non-overflow) table row under `rowid`,
    /// through a cursor's kept tree as [`Database::put_on_vtree`] uses it: whether it was put,
    /// the rowid then observed by the tree's rowid allocator.
    pub(super) fn put_if_absent_on_vtree(
        &self,
        held: &HeldTree,
        d: &mut Descender,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
        rowid: i64,
    ) -> Result<bool> {
        let tree = self.user_tree(held.id())?;
        let (head, chunks) = overflow::split(key, value)?;
        if !chunks.is_empty() {
            return Ok(false);
        }
        let _changing = self.gate.read();
        self.v.refuse_escrowed_write(tree, key)?;
        self.v.attach_trees(txn);
        let txn_id = txn.id;
        let mut put = |vt: &VTree| {
            let inserted = vt.put_if_absent(&self.v.pool, d, &self.v.clock, txn, key, head)?;
            if inserted {
                self.v.observe_rowid_on_vtree(txn, vt, rowid)?;
            }
            Ok(inserted)
        };
        match held.current(&self.v, None) {
            Some(vt) => put(vt),
            None => self.v.with_tree_for_txn(tree, txn_id, put),
        }
    }

    fn put_overflow_tail(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        mut before: Option<Vec<u8>>,
        chunks: Vec<&[u8]>,
    ) -> Result<Option<Vec<u8>>> {
        let had = before.as_ref().is_some_and(|b| overflow::continues(key, b));
        let mut i = 0u32;
        if !chunks.is_empty() {
            self.v.with_tree(self.overflow, |store| {
                for chunk in chunks {
                    let ck = overflow::chunk_key(tree, key, i);
                    let old = store.put(&self.v.pool, d, &self.v.clock, txn, &ck, chunk)?;
                    if let (true, Some(b), Some(old)) = (had, before.as_mut(), old) {
                        b.extend_from_slice(&old);
                    }
                    i = i.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                }
                Ok(())
            })?;
        }
        if had {
            self.remove_chunks(d, txn, tree, key, i, before.as_mut())?;
        }
        Ok(before)
    }

    /// `txn` removes the chunks of the row under `key` in `tree` from chunk `from` on, to the first
    /// absent; each removed appended to `into`.
    fn remove_chunks(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        from: u32,
        mut into: Option<&mut Vec<u8>>,
    ) -> Result<()> {
        self.v.with_tree(self.overflow, |store| {
            for i in from..=overflow::max_chunks(key)? {
                let ck = overflow::chunk_key(tree, key, i);
                match store.remove(&self.v.pool, d, &self.v.clock, txn, &ck)? {
                    Some(old) => {
                        if let Some(b) = into.as_deref_mut() {
                            b.extend_from_slice(&old);
                        }
                    }
                    None => return Ok(()),
                }
            }
            Err(corrupt(
                "a row with more chunks than its longest value takes",
            ))
        })
    }

    /// `txn` takes the row under `key` in `tree`, which its statement found at `seen`
    /// ([`super::version::VTree::lock`]), and its version if it is a later one: whole, none if
    /// removed.
    pub fn lock(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        seen: Ts,
    ) -> Result<RowLock> {
        let id = self.user_tree(tree)?;
        // A row lock takes the row as a write would: refused on an escrowed row, checked under
        // the gate `register_escrow_column` takes exclusive (§16.6).
        let _changing = self.gate.read();
        self.v.refuse_escrowed_write(id, key)?;
        let locked = self.v.with_tree_for_txn(id, txn.id, |t| {
            t.lock(&self.v.pool, d, &self.v.clock, txn, key, seen)
        })?;
        Ok(match locked {
            Locked::Held => RowLock::Held,
            Locked::Moved { removed: true } => RowLock::Gone,
            Locked::Moved { removed: false } => match self.get(d, &txn.newest(), tree, key)? {
                Some(value) => RowLock::Moved(value),
                None => RowLock::Gone,
            },
        })
    }

    /// `txn` removes the row under `key` in `tree` and its chunks (`AC-NS.2.4`): the row it saw
    /// there, if any, whole.
    pub fn remove(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let tree = self.user_tree(tree)?;
        let _changing = self.gate.read();
        self.v.refuse_escrowed_write(tree, key)?;
        let mut before = self.v.with_tree_for_txn(tree, txn.id, |t| {
            t.remove(&self.v.pool, d, &self.v.clock, txn, key)
        })?;
        if before.as_ref().is_some_and(|b| overflow::continues(key, b)) {
            self.remove_chunks(d, txn, tree, key, 0, before.as_mut())?;
        }
        Ok(before)
    }

    /// Durably verifies and registers integer column `col_idx` of committed row `(tree, key)` for
    /// commutative escrow deltas (`docs/design/engine.md §16.6`).
    ///
    /// Takes `self.gate.write()` exclusively over concurrent writers, commits, and checkpoints so
    /// reading the row at `visible` and seeding the slot's registration floor are atomic:
    /// - Already registered with the same `domain` -> returns `Ok(Some(existing_slot))` without
    ///   clobbering its live committed value; a conflicting `domain` -> `Err(InvalidArgument)`.
    /// - Absent (or deleted) row, or SQL `NULL` in `col_idx` -> returns `Ok(None)`.
    /// - Chunked/overflow row, inline row without headroom for full-width integer growth,
    ///   non-integer column (`REAL`/`TEXT`/`BLOB`), or out-of-range `col_idx` ->
    ///   `Err(InvalidArgument)`.
    /// - Stored integer outside `domain` -> `Err(IntegerOverflow)`.
    /// - Open uncommitted writer on `(tree, key)` -> `Err(WriteWriteConflict)`.
    /// - Malformed SQLite record bytes -> `Err(Corrupt)`.
    pub fn register_escrow_column(
        &self,
        d: &mut Descender,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        domain: IntDomain,
    ) -> Result<Option<EscrowSlotId>> {
        self.register_escrow_column_if(d, tree, key, col_idx, domain, || true)
    }

    /// Like [`Database::register_escrow_column`], gating registration on `allow`: an already
    /// registered column checks `allow` under `self.gate.write()` (publishing nothing new), while
    /// a new registration evaluates `allow` atomically under `EscrowState::keys.write()` before
    /// claiming a slot or publishing the row.
    pub(crate) fn register_escrow_column_if(
        &self,
        d: &mut Descender,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        domain: IntDomain,
        allow: impl FnOnce() -> bool,
    ) -> Result<Option<EscrowSlotId>> {
        let tree = self.user_tree(tree)?;
        let _alone = self.gate.write();
        if self.has_column_feed_locked(tree) {
            return Err(escrow_not_columnar());
        }
        let others = match self.v.inspect_escrow_column(tree, key, col_idx, domain)? {
            ExistingEscrow::Registered(existing) => {
                if !allow() {
                    return Ok(None);
                }
                return Ok(Some(existing));
            }
            ExistingEscrow::Unregistered(others) => others,
        };
        // The gate held exclusive keeps every commit out, so `visible` stays at `snap.start`
        // after the snapshot closes, and the slot is seeded at the commit its value was read at.
        let snap = self.snapshot()?;
        let snap_start = snap.start;
        let read_res = self.v.with_tree_at(tree, &snap, |t| {
            t.read_committed_for_escrow(&self.v.pool, d, &self.v.clock, &snap, key)
        });
        self.close_snapshot(snap);
        let Some(row) = read_res? else {
            return Ok(None);
        };
        let inline_limit = overflow::inline_len(key).ok_or_else(|| {
            LimboError::InvalidArgument(format!(
                "versioned storage: key in tree {tree} leaves no inline room for escrow"
            ))
        })?;
        if overflow::continues(key, &row) || row.len() >= inline_limit {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: chunked or overflow row of tree {tree} cannot be registered for escrow"
            )));
        }
        let RecordIntColumn::Int { value, width } =
            escrow_bamboo::decode_record_int_column(&row, col_idx)?
        else {
            return Ok(None);
        };
        let (least, greatest) = domain.range();
        if value < least || value > greatest {
            return Err(LimboError::IntegerOverflow);
        }
        let mut max_row_len = row
            .len()
            .checked_add(domain.max_serial_width().saturating_sub(width))
            .ok_or(LimboError::IntegerOverflow)?;
        for (other_col, other_domain) in others {
            if let RecordIntColumn::Int {
                width: other_width, ..
            } = escrow_bamboo::decode_record_int_column(&row, other_col)?
            {
                max_row_len = max_row_len
                    .checked_add(other_domain.max_serial_width().saturating_sub(other_width))
                    .ok_or(LimboError::IntegerOverflow)?;
            }
        }
        if max_row_len >= inline_limit {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: row of tree {tree} leaves insufficient inline room for escrow column {col_idx}"
            )));
        }
        self.v.register_escrow_column_at_if(
            super::version::EscrowColSpec {
                tree,
                key,
                col_idx,
                domain,
            },
            Some(value),
            snap_start,
            allow,
        )
    }

    /// Quiesces active escrow columns on row `(tree, key)` under `self.gate.write()`:
    /// refuses with retryable [`LimboError::WriteWriteConflict`] while any uncommitted transaction
    /// holds an escrow reservation on the row; otherwise folds committed deltas back into the
    /// B-link cell at the row's newest delta timestamp, retires its slots, unregisters it, and
    /// retains historical slot state for open pre-quiesce snapshots (`docs/design/engine.md §16.6`,
    /// `§16.8`). Returns `Ok(true)` if an active escrowed row was quiesced.
    pub fn quiesce_escrow_row(&self, d: &mut Descender, tree: u64, key: &[u8]) -> Result<bool> {
        let tree = self.user_tree(tree)?;
        if !self.v.row_has_active_escrow(tree, key) {
            return Ok(false);
        }
        let _alone = self.gate.write();
        self.settle_seals_gate_held()?;
        self.v.quiesce_escrow_row(d, tree, key)
    }

    /// Quiesces every active escrowed row of `tree` under `self.gate.write()` (called before
    /// general write cursors, DDL rewrites, or building a `COLUMNAR` copy on `tree`). Refuses with
    /// retryable [`LimboError::WriteWriteConflict`] if any row in `tree` currently has an in-flight
    /// escrow reservation. Returns the number of rows quiesced.
    pub fn quiesce_escrow_tree(&self, d: &mut Descender, tree: u64) -> Result<usize> {
        let tree = self.user_tree(tree)?;
        if !self.v.tree_has_active_escrow(tree) {
            return Ok(0);
        }
        let _alone = self.gate.write();
        self.quiesce_escrow_tree_gate_held(d, tree)
    }

    fn quiesce_escrow_tree_gate_held(&self, d: &mut Descender, tree: u64) -> Result<usize> {
        self.settle_seals_gate_held()?;
        self.v.quiesce_escrow_tree(d, tree)
    }

    /// Whether `tree` currently has a kept `COLUMNAR` feed registered via [`Database::keep_columns`].
    #[inline]
    #[must_use]
    pub fn has_column_feed(&self, tree: u64) -> bool {
        if (self.column_tree_mask.load(Ordering::Acquire) & column_tree_bit(tree)) == 0 {
            return false;
        }
        self.has_column_feed_locked(tree)
    }

    #[inline]
    fn has_column_feed_locked(&self, tree: u64) -> bool {
        self.columns
            .read()
            .iter()
            .any(|f| !f.is_abandoned() && f.tree() == tree)
    }

    /// A redo lane for a fixed-lane writer to commit on: its own while there are as many lanes as
    /// writers.
    pub fn lane(&self) -> LaneId {
        self.redo.lane()
    }

    /// Total redo lane slot capacity allocated for this database.
    pub fn lane_count(&self) -> usize {
        self.redo.lane_count()
    }

    /// Active routing width for balanced `ts % routing_lanes` commits (`docs/design/engine.md §16.2`).
    pub fn routing_lanes(&self) -> usize {
        self.redo.routing_lanes()
    }

    /// Sets the active routing width (`1..=lane_count()`) for balanced commit-timestamp routing.
    pub fn set_routing_lanes(&self, width: usize) -> Result<()> {
        self.redo.set_routing_lanes(width)
    }

    /// Enables zero-constant online demand-driven redo lane adaptation starting at
    /// `active_lanes = 1` with zero open-time probes (`docs/design/engine.md §16.2`).
    pub fn enable_adaptive_lanes(&self) {
        self.redo.enable_adaptive_lanes();
    }

    /// Deterministic seeded variant of [`Database::enable_adaptive_lanes`].
    pub fn enable_adaptive_lanes_with_seed(&self, seed: u64) {
        self.redo.enable_adaptive_lanes_with_seed(seed);
    }

    /// Deterministic seeded + virtual-clock variant of [`Database::enable_adaptive_lanes`].
    pub fn enable_adaptive_lanes_with_clock(
        &self,
        seed: u64,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) {
        self.redo.enable_adaptive_lanes_with_clock(seed, clock);
    }

    /// Current steady-state active lane width (`active_lanes` when adaptation is enabled, else
    /// [`Database::routing_lanes`]).
    pub fn active_lanes(&self) -> usize {
        self.redo.active_lanes()
    }

    /// Snapshot of online lane-adaptation state and counters.
    pub fn adaptation_stats(&self) -> AdaptationStats {
        self.redo.adaptation_stats()
    }

    /// Bytes currently charged for LZ4 compression scratch buffers.
    pub fn lz4_scratch_charged(&self) -> u64 {
        self.lz4_scratch.charged_bytes()
    }

    /// Exact gap-free durable commit prefix across data checkpoints and redo lanes, never past
    /// the clock's seal fence: a parallel epoch's commits are durable only once their
    /// `Op::EpochSeal` is, which the redo lanes alone cannot see (`T-T1.3.1`).
    pub fn durable(&self) -> u64 {
        self.redo.durable().min(self.v.clock.seal_fence())
    }

    /// Commit timestamp durably covered by `File::Data` checkpoints.
    pub fn checkpoint_durable(&self) -> u64 {
        self.redo.checkpoint_durable()
    }

    /// Commits `txn`, logged to `lane`; durable before it returns if `durable` (every commit up to
    /// it durable), else once a later [`Database::sync`] returns. Its timestamp.
    pub fn commit(&self, txn: Txn, d: &mut Descender, lane: LaneId, durable: bool) -> Result<Ts> {
        self.commit_inner_opt(
            txn,
            d,
            Some(lane),
            durable,
            false,
            Option::<fn() -> Result<()>>::None,
        )
        .map(|(ts, _, _)| ts)
    }

    /// Commits `txn`, routing its redo record lock-free by commit timestamp (`ts % routing_lanes`,
    /// `docs/design/engine.md §16.2`). Returns `(ts, own_lane)`.
    pub fn commit_routed(
        &self,
        txn: Txn,
        d: &mut Descender,
        durable: bool,
    ) -> Result<(Ts, LaneId)> {
        self.commit_inner_opt(
            txn,
            d,
            None,
            durable,
            false,
            Option::<fn() -> Result<()>>::None,
        )
        .map(|(ts, lane, _)| (ts, lane))
    }

    /// [`Database::commit`], with `with` run once the commit's verdict is in and before it is
    /// published, under the publish lock (lane g7s2-18, `AC-NS.2.1`): the commit was validated,
    /// its redo record made and checked, and nothing after `with` refuses it. A refusal before
    /// `with` never runs it; a failure of `with` rolls `txn` back. What else must commit with
    /// these rows (the pager's header, its schema cookie) commits in `with`, so both commit or
    /// neither does.
    pub fn commit_with(
        &self,
        txn: Txn,
        d: &mut Descender,
        lane: LaneId,
        durable: bool,
        with: impl FnOnce() -> Result<()>,
    ) -> Result<Ts> {
        self.commit_inner_opt(txn, d, Some(lane), durable, false, Some(with))
            .map(|(ts, _, _)| ts)
    }

    /// Commits `txn` with automatic lane routing and pre-publish hook `with`, returning the warmed
    /// [`TxnScratch`] bundle for connection-level reuse across transactions.
    pub fn commit_with_routed_returning_scratch(
        &self,
        txn: Txn,
        d: &mut Descender,
        durable: bool,
        with: impl FnOnce() -> Result<()>,
    ) -> Result<(Ts, LaneId, Option<TxnScratch>)> {
        self.commit_inner_opt(txn, d, None, durable, true, Some(with))
    }

    /// [`Database::commit_with_routed_returning_scratch`] with an optional pre-publish `with`
    /// hook: passing `None` lets normal row commits coalesce through the built-in flat combiner
    /// inside [`Versioned::commit_logged_inner`].
    pub(crate) fn commit_opt_with_routed_returning_scratch(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        durability: CommitDurability,
        with: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<(Ts, LaneId, Option<TxnScratch>)> {
        let mut scratch = None;
        let (ts, lane, _) = self.commit_inner_with_header_opt(
            &mut txn,
            d,
            CommitOpts {
                fixed_lane: None,
                durability,
                recycle: ScratchRecycle::Extract,
                oid_floor: 0,
                raft_index: None,
                defer_visible: matches!(
                    durability,
                    CommitDurability::GroupFlusher | CommitDurability::Deferred
                ),
            },
            Some(&mut scratch),
            with,
        )?;
        Ok((ts, lane, scratch))
    }

    /// Zero-move in-place commit operating directly on `&mut Txn`, resetting and retaining warm
    /// buffers on `txn` for immediate [`Database::rebegin_in_place`] reuse.
    pub(crate) fn commit_opt_with_routed_in_place(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        durability: CommitDurability,
        with: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<(Ts, LaneId)> {
        self.commit_inner_with_header_opt(
            txn,
            d,
            CommitOpts {
                fixed_lane: None,
                durability,
                recycle: ScratchRecycle::KeepInPlace,
                oid_floor: 0,
                raft_index: None,
                defer_visible: matches!(
                    durability,
                    CommitDurability::GroupFlusher | CommitDurability::Deferred
                ),
            },
            None,
            with,
        )
        .map(|(ts, lane, _)| (ts, lane))
    }

    fn commit_inner_opt(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        fixed_lane: Option<LaneId>,
        durable: bool,
        keep_scratch: bool,
        with: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<(Ts, LaneId, Option<TxnScratch>)> {
        let recycle = if keep_scratch {
            ScratchRecycle::Extract
        } else {
            ScratchRecycle::Drop
        };
        let mut scratch = None;
        let (ts, lane, _) = self.commit_inner_with_header_opt(
            &mut txn,
            d,
            CommitOpts {
                fixed_lane,
                durability: CommitDurability::from_durable_flag(durable),
                recycle,
                oid_floor: 0,
                raft_index: None,
                defer_visible: false,
            },
            if keep_scratch {
                Some(&mut scratch)
            } else {
                None
            },
            with,
        )?;
        Ok((ts, lane, scratch))
    }

    fn commit_inner_with_header(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        fixed_lane: Option<LaneId>,
        durable: bool,
        keep_scratch: bool,
        with: impl FnOnce() -> Result<()>,
    ) -> Result<(Ts, LaneId, Option<TxnScratch>, Option<HeaderMetadata>)> {
        let recycle = if keep_scratch {
            ScratchRecycle::Extract
        } else {
            ScratchRecycle::Drop
        };
        let mut scratch = None;
        let (ts, lane, header) = self.commit_inner_with_header_opt(
            &mut txn,
            d,
            CommitOpts {
                fixed_lane,
                durability: CommitDurability::from_durable_flag(durable),
                recycle,
                oid_floor: 0,
                raft_index: None,
                defer_visible: false,
            },
            if keep_scratch {
                Some(&mut scratch)
            } else {
                None
            },
            Some(with),
        )?;
        Ok((ts, lane, scratch, header))
    }

    fn commit_inner_with_header_opt(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        mut opts: CommitOpts,
        scratch_out: Option<&mut Option<TxnScratch>>,
        with: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<(Ts, LaneId, Option<HeaderMetadata>)> {
        let oid_hw = txn.pg_next_oid_high_water();
        opts.oid_floor = opts.oid_floor.max(oid_hw);
        match self.commit_once(txn, d, opts, scratch_out, with) {
            Ok(ok) => Ok(ok),
            Err(e) => {
                // S1.5.4: a failed commit that spent OIDs returns with its high-water mark durable,
                // past the committed header or at one another's unsynced commit raised it to, and
                // propagates any persistence failure (`CLAUDE.md §3`).
                if oid_hw > 0 {
                    let _ = self.advance_pg_next_oid(d, oid_hw)?;
                }
                Err(e)
            }
        }
    }

    fn commit_once(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        opts: CommitOpts,
        scratch_out: Option<&mut Option<TxnScratch>>,
        with: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<(Ts, LaneId, Option<HeaderMetadata>)> {
        // Shared for normal commits (a checkpoint's timestamp must not split them) and exclusive
        // when the transaction stages DDL (`Made`/`Ordered`/`Dropped`), so DDL publishes atomically
        // in one compound redo record without eager `log_alone()`.
        let header_base = txn.header_base();
        let txn_has_legacy_header = txn.latest_header().is_some();
        let txn_deltas: SmallVec<[(HeaderDelta, Ts); 4]> =
            txn.header_deltas().iter().copied().collect();
        let txn_has_header_deltas = !txn_deltas.is_empty();
        let txn_has_header = txn_has_legacy_header || txn_has_header_deltas;
        let txn_has_ddl = txn.has_ddl();
        let txn_id = txn.id;
        let oid_floor = opts.oid_floor.max(txn.pg_next_oid_high_water());
        let mut changes = 0usize;
        let mut chosen_lane = opts.fixed_lane.unwrap_or_else(LaneId::zero);
        let mut committed_header: Option<HeaderMetadata> = None;
        let mut dropped_trees_after_commit: SmallVec<[u64; 4]> = SmallVec::new();

        let _raft_reserve = match opts.raft_index {
            Some(_) => match self.raft_index.prepare_push(&self.v.clock) {
                Ok(guard) => Some(guard),
                Err(err) => {
                    let _ = self.v.abort_in_place(txn, d, ScratchRecycle::Drop);
                    return Err(err);
                }
            },
            None => None,
        };

        let mut any_abandoned_feed = false;
        let ts = {
            let _gate_exclusive = txn_has_ddl.then(|| self.gate.write());
            let _gate_shared = (!txn_has_ddl).then(|| self.gate.read());
            // Escrow deltas settle under the publish lock ([`Versioned::escrow_add`]).
            // Commits that touch no column-fed tree stay on the lock-free parallel path even while
            // another table maintains a column copy (`column_tree_mask`, Card 4).
            let col_mask = self.column_tree_mask.load(Ordering::Acquire);
            let touches_columns = col_mask != 0 && txn.touches_column_tree_mask(col_mask);
            let fast_eligible = with.is_none()
                && !txn.holds_escrow()
                && !txn.has_staged_fresh_trees()
                && !txn_has_header
                && !txn_has_ddl
                && oid_floor <= self.committed_pg_next_oid.load(Ordering::Acquire)
                && !touches_columns
                && !txn.has_buffered_writes();
            if fast_eligible {
                // When a `when_unwritten` waiter (e.g. skipping build) is parked waiting for open
                // writers to end, publish visibility synchronously before waking it so the woken
                // reader never takes a snapshot behind the commit it waited on.
                let defer_visible = opts.defer_visible && !self.v.clock.has_writing_idle_waiters();
                let mut lz4_stack: Option<[u8; INLINE_LZ4_BYTES]> = None;
                let mut lz4_heap: Option<Lz4ScratchGuard<'_>> = None;
                let (ts, lane) = self.v.commit_logged_fast_in_place(
                    txn,
                    d,
                    FastCommitOpts {
                        recycle: opts.recycle,
                        defer_visible,
                        fixed_lane: opts.fixed_lane,
                        raft_index: opts.raft_index,
                        raft_history: if opts.raft_index.is_some() {
                            Some(&self.raft_index)
                        } else {
                            None
                        },
                    },
                    scratch_out,
                    &self.redo,
                    |redo| {
                        changes = usize::try_from(redo.op_count()).unwrap_or(usize::MAX);
                        self.lz4_scratch.prepare_frame_fast(
                            redo.as_bytes(),
                            redo.op_count(),
                            self.v.clock.budget(),
                            &mut lz4_stack,
                            &mut lz4_heap,
                        )
                    },
                )?;
                chosen_lane = lane;
                ts
            } else {
                let mut pending_ddl: Vec<PendingDdl> = Vec::new();
                let mut provisional_made_ids: SmallVec<[u64; 4]> = SmallVec::new();
                let mut provisional_reordered_ids: SmallVec<[u64; 2]> = SmallVec::new();
                let mut ready_drops: Vec<(u64, DropReady)> = Vec::new();
                let mut same_txn_drop_ids: SmallVec<[u64; 4]> = SmallVec::new();
                let mut ddl_prefix_bytes: Vec<u8> = Vec::new();
                let mut ddl_prefix_ops = 0u32;
                let mut ddl_suffix_bytes: Vec<u8> = Vec::new();
                let mut ddl_suffix_ops = 0u32;

                if txn_has_ddl {
                    let ddl_prep: Result<()> = (|| {
                        self.settle_seals_gate_held()?;
                        pending_ddl.extend_from_slice(txn.pending_ddl());
                        provisional_made_ids.extend_from_slice(txn.provisional_made());
                        provisional_reordered_ids.extend_from_slice(txn.provisional_reordered());
                        self.v
                            .prepare_provisional_reordered(txn_id, &provisional_reordered_ids)?;
                        let mut required_slots = self.v.root_slots();
                        for &id in &provisional_made_ids {
                            let needed = usize::try_from(id)
                                .ok()
                                .and_then(|i| i.checked_add(1))
                                .ok_or(LimboError::TooBig)?;
                            required_slots = required_slots.max(needed);
                        }
                        if required_slots > HEADER_ROOT_SLOTS {
                            return Err(LimboError::TooBig);
                        }
                        for ddl in &pending_ddl {
                            match ddl {
                                PendingDdl::Made { tree } => {
                                    let _ = self.user_tree(*tree)?;
                                    let op = Op::Made { tree: *tree };
                                    redo::encode_op_into(&mut ddl_prefix_bytes, &op)?;
                                    ddl_prefix_ops =
                                        ddl_prefix_ops.checked_add(1).ok_or(LimboError::TooBig)?;
                                }
                                PendingDdl::Ordered { tree, order } => {
                                    let _ = self.user_tree(*tree)?;
                                    if !provisional_made_ids.contains(tree) {
                                        self.v.with_tree(*tree, |_| Ok(()))?;
                                    }
                                    let op = Op::Ordered {
                                        tree: *tree,
                                        order: order.clone(),
                                    };
                                    redo::encode_op_into(&mut ddl_prefix_bytes, &op)?;
                                    ddl_prefix_ops =
                                        ddl_prefix_ops.checked_add(1).ok_or(LimboError::TooBig)?;
                                }
                                PendingDdl::Dropped { tree } => {
                                    let _ = self.user_tree(*tree)?;
                                    if provisional_made_ids.contains(tree) {
                                        same_txn_drop_ids.push(*tree);
                                    } else {
                                        if self.v.open_changes_excluding(*tree, Some(txn_id))? {
                                            return Err(LimboError::Busy);
                                        }
                                        ready_drops.push((*tree, self.v.ready_drop(*tree)?));
                                    }
                                    dropped_trees_after_commit.push(*tree);
                                    let op = Op::Dropped { tree: *tree };
                                    redo::encode_op_into(&mut ddl_suffix_bytes, &op)?;
                                    ddl_suffix_ops =
                                        ddl_suffix_ops.checked_add(1).ok_or(LimboError::TooBig)?;
                                }
                            }
                        }
                        Ok(())
                    })();
                    if let Err(err) = ddl_prep {
                        let _ = self.v.abort_in_place(txn, d, ScratchRecycle::Drop);
                        return Err(err);
                    }
                }

                if txn.has_staged_fresh_overflow() {
                    if let Err(err) = self.materialize_staged_fresh_overflow(txn, d) {
                        let _ = self.v.abort_in_place(txn, d, ScratchRecycle::Drop);
                        return Err(err);
                    }
                }
                let staged_fresh_rows: usize =
                    txn.staged_fresh_trees().iter().fold(0usize, |acc, s| {
                        acc.saturating_add(usize::try_from(s.key_count).unwrap_or(usize::MAX))
                    });
                let bulk_redo = if txn.has_staged_fresh_trees() {
                    match self.encode_staged_fresh_redo(txn) {
                        Ok(encoded) => Some(encoded),
                        Err(err) => {
                            let _ = self.v.abort_in_place(txn, d, ScratchRecycle::Drop);
                            return Err(err);
                        }
                    }
                } else {
                    None
                };
                let (fresh_col_ops, fresh_col_oom) = if txn.has_staged_fresh_trees()
                    && self.column_tree_mask.load(Ordering::Acquire) != 0
                {
                    match self.extract_staged_fresh_column_ops(txn) {
                        Ok(ops) => (Some(ops), false),
                        Err(LimboError::MemoryBudget(_)) => (None, true),
                        Err(err) => {
                            drop(bulk_redo);
                            let _ = self.v.abort_in_place(txn, d, ScratchRecycle::Drop);
                            return Err(err);
                        }
                    }
                } else {
                    (None, false)
                };
                let prepare = |redo: &RedoBuf| {
                    let has_ddl_bytes =
                        !ddl_prefix_bytes.is_empty() || !ddl_suffix_bytes.is_empty();
                    let (combined_owned, total_op_count): (Option<BudgetedBulkBytes<'_>>, u32) =
                        match (&bulk_redo, has_ddl_bytes) {
                            (None, false) => (None, redo.op_count()),
                            (Some((bulk_bytes, bulk_ops)), false) => {
                                let ops = redo
                                    .op_count()
                                    .checked_add(*bulk_ops)
                                    .ok_or(LimboError::TooBig)?;
                                if redo.as_bytes().is_empty() {
                                    (None, ops)
                                } else {
                                    let mut merged = BudgetedBulkBytes::new(self.v.clock.budget());
                                    let total_len = redo
                                        .len()
                                        .checked_add(bulk_bytes.as_slice().len())
                                        .ok_or(LimboError::TooBig)?;
                                    merged.reserve_more(total_len)?;
                                    merged.bytes.extend_from_slice(redo.as_bytes());
                                    merged.bytes.extend_from_slice(bulk_bytes.as_slice());
                                    (Some(merged), ops)
                                }
                            }
                            (bulk_opt, true) => {
                                let bulk_slice =
                                    bulk_opt.as_ref().map_or(&[][..], |(b, _)| b.as_slice());
                                let bulk_ops = bulk_opt.as_ref().map_or(0u32, |(_, n)| *n);
                                let ops = ddl_prefix_ops
                                    .checked_add(redo.op_count())
                                    .and_then(|n| n.checked_add(bulk_ops))
                                    .and_then(|n| n.checked_add(ddl_suffix_ops))
                                    .ok_or(LimboError::TooBig)?;
                                let total_len = ddl_prefix_bytes
                                    .len()
                                    .checked_add(redo.len())
                                    .and_then(|n| n.checked_add(bulk_slice.len()))
                                    .and_then(|n| n.checked_add(ddl_suffix_bytes.len()))
                                    .ok_or(LimboError::TooBig)?;
                                let mut merged = BudgetedBulkBytes::new(self.v.clock.budget());
                                merged.reserve_more(total_len)?;
                                merged.bytes.extend_from_slice(&ddl_prefix_bytes);
                                merged.bytes.extend_from_slice(redo.as_bytes());
                                merged.bytes.extend_from_slice(bulk_slice);
                                merged.bytes.extend_from_slice(&ddl_suffix_bytes);
                                (Some(merged), ops)
                            }
                        };
                    let raw_slice: &[u8] = match (&combined_owned, &bulk_redo) {
                        (Some(merged), _) => merged.as_slice(),
                        (None, Some((bulk_bytes, _))) => bulk_bytes.as_slice(),
                        (None, None) => redo.as_bytes(),
                    };
                    let needs_raw_header_suffix = txn_has_header_deltas
                        || (!txn_has_legacy_header
                            && oid_floor > self.committed_pg_next_oid.load(Ordering::Acquire));
                    let (frame, compressed) = if needs_raw_header_suffix {
                        (PreparedFrame::prepare_raw(raw_slice, total_op_count)?, None)
                    } else {
                        self.lz4_scratch.prepare_frame(
                            raw_slice,
                            total_op_count,
                            self.v.clock.budget(),
                        )?
                    };
                    let (whole, whole_oom) = if self.column_tree_mask.load(Ordering::Acquire) == 0 {
                        drop(fresh_col_ops);
                        (None, false)
                    } else if fresh_col_oom {
                        drop(fresh_col_ops);
                        (None, true)
                    } else {
                        let kept_trees: SmallVec<[u64; 4]> = self
                            .columns
                            .read()
                            .iter()
                            .filter(|f| !f.is_abandoned())
                            .map(|f| f.tree())
                            .collect();
                        if kept_trees.is_empty() {
                            drop(fresh_col_ops);
                            (None, false)
                        } else {
                            let built: Result<BudgetedColumnOps<'_>> = (|| {
                                let mut ops = self.whole_from_redo_budgeted(
                                    redo,
                                    fresh_col_ops,
                                    &kept_trees,
                                )?;
                                for ddl in &pending_ddl {
                                    match ddl {
                                        PendingDdl::Made { tree } => {
                                            ops.push_unit(Op::Made { tree: *tree })?;
                                        }
                                        PendingDdl::Ordered { tree, order } => {
                                            ops.push_ordered(*tree, order)?;
                                        }
                                        PendingDdl::Dropped { tree } => {
                                            ops.push_unit(Op::Dropped { tree: *tree })?;
                                        }
                                    }
                                }
                                Ok(ops)
                            })(
                            );
                            match built {
                                Ok(ops) => (Some(ops), false),
                                Err(LimboError::MemoryBudget(_)) => (None, true),
                                Err(err) => return Err(err),
                            }
                        }
                    };
                    Ok((
                        frame,
                        compressed,
                        combined_owned,
                        total_op_count,
                        whole,
                        whole_oom,
                    ))
                };
                let log = |ts: Ts,
                           redo: &RedoBuf,
                           (
                    frame,
                    compressed,
                    combined_owned,
                    total_op_count,
                    whole,
                    mut whole_oom,
                ): (
                    redo::PreparedFrame,
                    Option<Lz4ScratchGuard<'_>>,
                    Option<BudgetedBulkBytes<'_>>,
                    u32,
                    Option<BudgetedColumnOps<'_>>,
                    bool,
                )| {
                    let lane = opts.fixed_lane.unwrap_or_else(|| self.redo.route_lane(ts));
                    chosen_lane = lane;

                    let latest_redo_header = if txn_has_legacy_header {
                        Self::latest_header_in_redo(redo)?
                    } else {
                        None
                    };
                    let (append_header, new_header): (
                        Option<HeaderMetadata>,
                        Option<(HeaderMetadata, u16)>,
                    ) = if let Some(meta) = latest_redo_header {
                        if self.header_content_ts.load(Ordering::Acquire) > header_base {
                            return Err(LimboError::WriteWriteConflict);
                        }
                        let cur = self.header.latest();
                        let mut effective = meta;
                        let mut updated_mask = HeaderDelta::ALL_CONTENT_MASK;
                        for &(delta, base_ts) in &txn_deltas {
                            let cmask = delta.content_mask();
                            for bit_idx in 0..HeaderDelta::FIELD_COUNT {
                                let bit = 1u16.wrapping_shl(u32::try_from(bit_idx).unwrap_or(0));
                                if (cmask & bit) != 0
                                    && self
                                        .header_field_ts
                                        .get(bit_idx)
                                        .is_some_and(|t| t.load(Ordering::Acquire) > base_ts)
                                {
                                    return Err(LimboError::WriteWriteConflict);
                                }
                            }
                            effective = delta.apply_to(effective);
                            updated_mask |= cmask;
                        }
                        let floor = cur.pg_next_oid.max(oid_floor).max(effective.pg_next_oid);
                        effective = effective.with_monotonic_oid(floor);
                        let append = if txn_has_header_deltas
                            || effective.pg_next_oid > meta.pg_next_oid
                            || self.header_authority() != HeaderAuthority::V2Complete
                        {
                            Some(effective)
                        } else {
                            None
                        };
                        (append, Some((effective, updated_mask)))
                    } else if txn_has_header_deltas {
                        let cur = self.header.latest();
                        let mut effective = cur;
                        let mut updated_mask = 0u16;
                        for &(delta, base_ts) in &txn_deltas {
                            let cmask = delta.content_mask();
                            for bit_idx in 0..HeaderDelta::FIELD_COUNT {
                                let bit = 1u16.wrapping_shl(u32::try_from(bit_idx).unwrap_or(0));
                                if (cmask & bit) != 0
                                    && self
                                        .header_field_ts
                                        .get(bit_idx)
                                        .is_some_and(|t| t.load(Ordering::Acquire) > base_ts)
                                {
                                    return Err(LimboError::WriteWriteConflict);
                                }
                            }
                            effective = delta.apply_to(effective);
                            updated_mask |= cmask;
                        }
                        let floor = cur.pg_next_oid.max(oid_floor).max(effective.pg_next_oid);
                        effective = effective.with_monotonic_oid(floor);
                        (Some(effective), Some((effective, updated_mask)))
                    } else if oid_floor > self.committed_pg_next_oid.load(Ordering::Acquire) {
                        let cur = self.header.latest();
                        if oid_floor > cur.pg_next_oid {
                            let effective = cur.with_monotonic_oid(oid_floor);
                            (Some(effective), Some((effective, 0)))
                        } else {
                            (None, None)
                        }
                    } else {
                        (None, None)
                    };
                    let header_reserve = if new_header.is_some() {
                        Some(self.header.prepare_push(&self.v.clock)?)
                    } else {
                        None
                    };

                    let raw_slice: &[u8] = match (&combined_owned, &bulk_redo) {
                        (Some(merged), _) => merged.as_slice(),
                        (None, Some((bulk_bytes, _))) => bulk_bytes.as_slice(),
                        (None, None) => redo.as_bytes(),
                    };
                    let hdr_op_buf = append_header
                        .map(redo::encode_header_full_bytes)
                        .transpose()?;
                    let explicit_meta = opts.raft_index.map(|raft_index| CommitMeta {
                        commit_sec: None,
                        raft_index: Some(raft_index),
                    });
                    let in_open_epoch = self.v.clock.has_pending_seal();
                    let ready = if let Some(ref suffix) = hdr_op_buf {
                        let op_count = total_op_count.checked_add(1).ok_or(LimboError::TooBig)?;
                        changes = usize::try_from(op_count)
                            .unwrap_or(usize::MAX)
                            .saturating_add(staged_fresh_rows);
                        let synth_frame = PreparedFrame::prepare_raw_parts(
                            raw_slice,
                            suffix.as_slice(),
                            op_count,
                        )?;
                        let synth_frame = if in_open_epoch {
                            synth_frame.with_epoch_member()
                        } else {
                            synth_frame
                        };
                        self.redo.ready_framed_with_suffix_and_meta(
                            lane,
                            ts,
                            &synth_frame,
                            raw_slice,
                            suffix.as_slice(),
                            explicit_meta,
                        )?
                    } else {
                        changes = usize::try_from(total_op_count)
                            .unwrap_or(usize::MAX)
                            .saturating_add(staged_fresh_rows);
                        let payload = compressed
                            .as_ref()
                            .map_or(raw_slice, Lz4ScratchGuard::as_slice);
                        let effective_frame = if in_open_epoch {
                            frame.with_epoch_member()
                        } else {
                            frame
                        };
                        self.redo.ready_framed_with_meta(
                            lane,
                            ts,
                            &effective_frame,
                            payload,
                            explicit_meta,
                        )?
                    };

                    let feeds = if self.column_tree_mask.load(Ordering::Acquire) != 0 {
                        Some(self.columns.read())
                    } else {
                        None
                    };
                    let whole = match feeds.as_ref() {
                        None => None,
                        Some(feeds) if feeds.is_empty() => None,
                        Some(_) if whole_oom => None,
                        Some(feeds) => match whole {
                            Some(whole) => Some(whole),
                            None => {
                                let kept_trees: SmallVec<[u64; 4]> = feeds
                                    .iter()
                                    .filter(|f| !f.is_abandoned())
                                    .map(|f| f.tree())
                                    .collect();
                                if kept_trees.is_empty() {
                                    None
                                } else {
                                    match self.whole_from_redo_budgeted(redo, None, &kept_trees) {
                                        Ok(ops) => Some(ops),
                                        Err(LimboError::MemoryBudget(_)) => {
                                            whole_oom = true;
                                            None
                                        }
                                        Err(err) => return Err(err),
                                    }
                                }
                            }
                        },
                    };
                    if let Some(with) = with {
                        with()?;
                    }
                    self.redo.push_framed_serial(ready, in_open_epoch)?;
                    if let Some(raft_idx) = opts.raft_index {
                        self.raft_index.record_reserved(ts, raft_idx, &self.v.clock);
                    }
                    if txn_has_ddl {
                        self.v
                            .promote_provisional_trees(txn_id, &provisional_made_ids)
                            .inspect_err(|e| self.redo.poison(e))?;
                        self.v
                            .promote_provisional_reordered_trees(
                                txn_id,
                                &provisional_reordered_ids,
                                ts,
                            )
                            .inspect_err(|e| self.redo.poison(e))?;
                        for (_, ready_drop) in std::mem::take(&mut ready_drops) {
                            ready_drop.mark(ts).inspect_err(|e| self.redo.poison(e))?;
                        }
                        for &same_drop in &same_txn_drop_ids {
                            let ready_drop = self
                                .v
                                .ready_drop(same_drop)
                                .inspect_err(|e| self.redo.poison(e))?;
                            ready_drop.mark(ts).inspect_err(|e| self.redo.poison(e))?;
                        }
                        let mut orders = self.orders.lock();
                        let mut any_dropped = false;
                        for ddl in &pending_ddl {
                            match ddl {
                                PendingDdl::Ordered { tree, order } => {
                                    orders.insert(*tree, order.clone());
                                }
                                PendingDdl::Dropped { .. } => {
                                    any_dropped = true;
                                }
                                PendingDdl::Made { .. } => {}
                            }
                        }
                        if any_dropped {
                            orders.retain(|&t, _| !self.v.tree_retired(t));
                        }
                    }
                    if let (Some((effective, updated_content_mask)), Some(hdr_guard)) =
                        (new_header, header_reserve)
                    {
                        let prev_oid = self.header.latest().pg_next_oid;
                        self.header.publish(ts, effective, &self.v.clock, hdr_guard);
                        if effective.pg_next_oid > prev_oid {
                            self.header_oid_ts.store(ts, Ordering::Release);
                        }
                        self.committed_pg_next_oid
                            .store(effective.pg_next_oid, Ordering::Release);
                        self.schema_cookie
                            .store(effective.schema_cookie, Ordering::SeqCst);
                        if let Some((storage_weak, gen_id)) = self.schema_cookie_observer.get() {
                            if let Some(storage) = storage_weak.upgrade() {
                                storage.publish_committed_schema_cookie(
                                    *gen_id,
                                    effective.schema_cookie,
                                );
                            }
                        }
                        self.header_authority
                            .store(HeaderAuthority::V2Complete as u8, Ordering::Release);
                        if updated_content_mask != 0 {
                            self.header_content_ts.store(ts, Ordering::Release);
                            for bit_idx in 0..HeaderDelta::FIELD_COUNT {
                                let bit = 1u16.wrapping_shl(u32::try_from(bit_idx).unwrap_or(0));
                                if (updated_content_mask & bit) != 0 {
                                    if let Some(slot) = self.header_field_ts.get(bit_idx) {
                                        slot.store(ts, Ordering::Release);
                                    }
                                }
                            }
                        }
                        self.header_epoch.fetch_add(1, Ordering::AcqRel);
                        committed_header = Some(effective);
                    }
                    drop(compressed);
                    drop(combined_owned);
                    if let Some(feeds) = feeds {
                        if let Some(whole) = whole {
                            for feed in feeds.iter() {
                                feed.offer(ts, whole.as_slice());
                            }
                        } else if whole_oom {
                            for feed in feeds.iter() {
                                feed.mark_lost(ts);
                            }
                        }
                        if feeds.iter().any(|f| f.is_abandoned()) {
                            any_abandoned_feed = true;
                        }
                    }
                    Ok(())
                };
                let commit_ts = self.v.commit_logged_in_place(
                    txn,
                    d,
                    opts.recycle,
                    scratch_out,
                    prepare,
                    log,
                )?;
                for tree in dropped_trees_after_commit {
                    if let Err(error) = self.v.dropped(tree) {
                        tracing::warn!(
                            target: "amphora.versioned",
                            event = "drop_retire_deferred",
                            tree,
                            %error,
                            "a durable drop's slot was left for the next collection to retire"
                        );
                    }
                }
                commit_ts
            }
        };
        if any_abandoned_feed {
            self.drop_abandoned_columns();
        }
        match opts.durability {
            CommitDurability::SyncInline => {
                if !self.v.clock.has_unsettled_seal() {
                    self.redo.sync_arc(&self.disk, chosen_lane, ts)?;
                    self.advance_durable_and_wake(ts);
                }
                if self.v.clock.durable_published() < ts {
                    let _ = self.flush_durable_through(ts)?;
                }
                self.owe(changes, d);
            }
            CommitDurability::GroupFlusher => {
                self.record_owed_only(changes);
            }
            CommitDurability::Deferred => {
                self.record_owed_only(changes);
                self.wake_bg_collect_if_sealed_undo_due();
            }
            CommitDurability::Unflushed => {
                if !self.v.clock.has_unsettled_seal() && self.redo.durable() >= ts {
                    self.advance_durable_and_wake(ts);
                } else {
                    self.v.clock.record_unflushed_external(ts);
                }
                self.owe(changes, d);
            }
        }
        self.checkpoint_when_due();
        Ok((ts, chosen_lane, committed_header))
    }

    /// Advances `durable_visible` to `ts` (clamped as `Clock::advance_durable` clamps it) and
    /// wakes the flusher's waiters it satisfies. Every advance outside the flusher's loop goes
    /// through here: one that did not would leave a waiter registered after the flusher's last
    /// wake parked with its commit already durable.
    fn advance_durable_and_wake(&self, ts: Ts) {
        self.v.clock.advance_durable(ts);
        let now_durable = self.v.clock.durable_published();
        self.notify_durable_advance(now_durable, None);
        if let Some(flusher) = self.durable_flusher.get() {
            let _ = flusher.wake_ready(now_durable, false);
        }
    }

    #[inline]
    fn notify_durable_advance(&self, durable_ts: Ts, error: Option<&LimboError>) {
        // Dekker fence pairing with `subscribe_durable_advance`'s `fetch_add(1, SeqCst)`.
        atomic::fence(Ordering::SeqCst);
        if self.advance_subscribers_count.load(Ordering::Acquire) == 0 {
            return;
        }
        self.advance_hub.notify(durable_ts, error, false);
    }

    /// Creates a passive [`DurableAdvanceSubscription`] that observes durable watermark advances
    /// without ever requesting a redo flush or waking [`DurableFlusher`].
    pub fn subscribe_durable_advance(self: &Arc<Self>) -> DurableAdvanceSubscription {
        self.advance_subscribers_count
            .fetch_add(1, Ordering::SeqCst);
        atomic::fence(Ordering::SeqCst);
        let current = self.v.clock.durable_published();
        {
            let mut st = self.advance_hub.state.lock();
            if current > st.durable_ts {
                st.durable_ts = current;
            }
        }
        DurableAdvanceSubscription {
            db: Arc::downgrade(self),
            hub: Arc::clone(&self.advance_hub),
            seen: current,
            waker_id: None,
        }
    }

    /// Lazily starts and returns the built-in event-driven group-commit `F_FULLFSYNC` flusher.
    fn durable_flusher(self: &Arc<Self>) -> &Arc<DurableFlusher> {
        self.durable_flusher
            .get_or_init(|| DurableFlusher::start(self))
    }

    /// Stops and joins the built-in group-commit flusher thread, if started.
    pub fn stop_durable_flusher(&self) {
        if let Some(flusher) = self.durable_flusher.get() {
            flusher.stop();
        }
    }

    /// Current monotonic flush-completion epoch of the built-in group-commit flusher.
    #[inline]
    #[must_use]
    pub fn durable_flush_epoch(&self) -> u64 {
        self.durable_flusher
            .get()
            .map_or(0, |f| f.flush_epoch.load(Ordering::Acquire))
    }

    /// Returns `Err` if a prior group-commit `F_FULLFSYNC` failed (1-cycle atomic load on happy path).
    #[inline]
    pub fn durable_wait_error(&self) -> Result<()> {
        match self.durable_flusher.get() {
            Some(f) => f.current_error(&self.redo),
            None => self.redo.usable(),
        }
    }

    /// Registers `waker` to be notified once `durable_published() >= ts` (or on flush error),
    /// waking the built-in group-commit flusher if idle. Returns `Ok(true)` if `ts` is ALREADY
    /// durable, `Ok(false)` if registered and pending `F_FULLFSYNC`, or `Err` on flush failure.
    pub fn register_durable_waker(self: &Arc<Self>, ts: Ts, waker: &Waker) -> Result<bool> {
        if self.superseded.load(Ordering::Acquire) || self.v.clock.durable_published() >= ts {
            return Ok(true);
        }
        let flusher = self.durable_flusher();
        if self.superseded.load(Ordering::SeqCst) {
            flusher.superseded.store(true, Ordering::SeqCst);
            return Ok(true);
        }
        flusher.register_waker(self, ts, waker)
    }

    /// Blocks cleanly (zero spin-loop) until the built-in group-commit flusher has made every
    /// commit through `ts` durable via `F_FULLFSYNC`, propagating any flush error.
    pub fn wait_durable(self: &Arc<Self>, ts: Ts) -> Result<()> {
        if self.superseded.load(Ordering::Acquire) || self.v.clock.durable_published() >= ts {
            return Ok(());
        }
        let flusher = self.durable_flusher();
        if self.superseded.load(Ordering::SeqCst) {
            flusher.superseded.store(true, Ordering::SeqCst);
            return Ok(());
        }
        flusher.wait_blocking(self, ts)
    }

    /// Lazily starts (if not yet started) the built-in event-driven group-commit `F_FULLFSYNC`
    /// flusher, asks it to make every commit made so far durable, and wakes it if it sleeps.
    #[inline]
    pub fn kick_durable_flusher(self: &Arc<Self>) {
        self.kick_durable_flusher_through(self.v.clock.newest_committed());
    }

    /// Compaction-driven flusher kick: lazily starts (if needed) the built-in group-commit flusher
    /// and asks it to advance durability through at least `target_ts` (`§1.3`).
    #[inline]
    pub fn kick_durable_flusher_through(self: &Arc<Self>, target_ts: Ts) {
        if target_ts <= self.v.clock.durable_published() {
            return;
        }
        let flusher = self.durable_flusher();
        flusher.request(self, target_ts);
        flusher.kick_if_sleeping();
    }

    /// Commit `ts` is acknowledged before it is durable (PostgreSQL's `synchronous_commit = off`):
    /// every later reader is shown it ([`Self::record_unflushed_external`]), and the flusher makes
    /// it durable behind it. Redo waiting for a flush is bounded as all of it is, by the twice the
    /// live data at which [`Self::checkpoint_when_due`] holds a commit back.
    #[cold]
    #[inline(never)]
    pub(crate) fn flush_behind(self: &Arc<Self>, ts: Ts) {
        self.record_unflushed_external(ts);
        self.wake_bg_collect_if_sealed_undo_due();
        self.kick_durable_flusher_through(ts);
    }

    /// The built-in group-commit flusher's counters; all zero before it starts.
    #[must_use]
    pub fn durable_flusher_stats(&self) -> DurableFlusherStats {
        self.durable_flusher
            .get()
            .map_or_else(DurableFlusherStats::default, |f| DurableFlusherStats {
                flushes: f.flushes.load(Ordering::Relaxed),
                flush_us: f.flush_us.load(Ordering::Relaxed),
                commits_flushed: f.commits_flushed.load(Ordering::Relaxed),
            })
    }

    /// Registers this database with the shared lazy bounded [`BgCkptPool`] so commits never stall
    /// behind disk checkpoints while recovery redo size stays bounded within the CLRS §17.4
    /// doubling envelope (`2 * checkpointed`) and idle databases spawn `0` threads (`AC-T1.14.8`).
    /// Safe to call more than once.
    pub fn enable_background_checkpoint(self: &Arc<Self>) {
        if self.bg_checkpoint.get().is_some() {
            return;
        }
        let state = Arc::new(BgCkptState {
            weak: Arc::downgrade(self),
            wake_pending: AtomicBool::new(false),
            queued: AtomicBool::new(false),
            runs: AtomicU64::new(0),
            inner: parking_lot::Mutex::new(BgCkptInner {
                due: false,
                collect_due: false,
                in_flight: false,
                stop: false,
                generation: 0,
            }),
            done_cv: parking_lot::Condvar::new(),
        });
        let bg = BgCheckpointer { state };
        if let Err(unused) = self.bg_checkpoint.set(bg) {
            unused.stop();
        }
    }

    /// Stops and joins the background checkpointer thread, if enabled.
    pub fn stop_background_checkpoint(&self) {
        if let Some(bg) = self.bg_checkpoint.get() {
            bg.stop();
        }
    }

    /// Number of background checkpoints completed since [`Database::enable_background_checkpoint`].
    #[must_use]
    pub fn background_checkpoints(&self) -> u64 {
        self.bg_checkpoint
            .get()
            .map_or(0, |bg| bg.state.runs.load(Ordering::Relaxed))
    }

    #[inline]
    fn checkpoint_threshold(&self) -> u64 {
        checkpoint_threshold(self.checkpointed.load(Ordering::Acquire))
    }

    #[inline]
    fn is_checkpoint_due(&self) -> bool {
        let threshold = self.checkpoint_threshold();
        if self.redo.active_redo_pins() == 0 {
            self.redo.logged() >= threshold
        } else {
            self.redo.reclaimable_logged() >= threshold
                || self.redo.logged_since_settled() >= threshold
        }
    }

    /// Checkpoints once the redo log a recovery would replay holds as many bytes as the data file
    /// held at the last checkpoint (a page at least): a checkpoint writes at most the pages handed
    /// out, twice (its journal, then the data file), so its work is at most twice the log bytes it
    /// follows, a constant amount a logged byte, and the log on disk and the replay of a recovery
    /// stay within the data file's size and a commit (the doubling argument for dynamic tables:
    /// Cormen et al., *Introduction to Algorithms*, 3rd ed., §17.4). The pages it copied are clean
    /// once it ends ([`Pool::settle`]), and one CLOCK pass ([`Pool::reclaim`]) lets go of the clean
    /// pages no one touched since the pass the last checkpoint ran. A commit finding a checkpoint
    /// under way leaves it to that one. The commit stands whatever the checkpoint does: a refused
    /// one is reported and the next commit due runs it again; a failed one leaves the database
    /// making nothing more durable until it is reopened, as [`Database::checkpoint`]'s does.
    fn checkpoint_when_due(&self) {
        let threshold = self.checkpoint_threshold();
        if self.redo.active_redo_pins() == 0 {
            let logged_fast = self.redo.logged_fast();
            if logged_fast < threshold {
                return;
            }
            if let Some(bg) = self.bg_checkpoint.get() {
                bg.wake();
                let live_data = self
                    .v
                    .pool
                    .allocated()
                    .saturating_mul(u64::try_from(PAGE_SIZE).unwrap_or(u64::MAX));
                let ceiling = threshold.max(live_data).saturating_mul(2);
                if logged_fast >= ceiling
                    && self.redo.logged() >= ceiling
                    && self.redo.usable().is_ok()
                {
                    bg.wait_one_cycle(|| {
                        let cur_live = self
                            .v
                            .pool
                            .allocated()
                            .saturating_mul(u64::try_from(PAGE_SIZE).unwrap_or(u64::MAX));
                        let cur_ceiling =
                            self.checkpoint_threshold().max(cur_live).saturating_mul(2);
                        self.redo.active_redo_pins() == 0
                            && self.redo.logged_fast() >= cur_ceiling
                            && self.redo.logged() >= cur_ceiling
                            && self.redo.usable().is_ok()
                    });
                }
                return;
            }
            if self.redo.logged() < threshold {
                return;
            }
        } else {
            if self.redo.logged_since_settled_fast() < threshold
                && self.redo.reclaimable_logged() < threshold
            {
                return;
            }
            if let Some(bg) = self.bg_checkpoint.get() {
                bg.wake();
                return;
            }
            if !self.is_checkpoint_due() {
                return;
            }
        }
        let Some(mut last) = self.last.try_lock() else {
            return;
        };
        // A checkpoint that ended since the look above made it due no more.
        if !self.is_checkpoint_due() {
            return;
        }
        if let Err(error) = self
            .checkpoint_locked(&mut last)
            .and_then(|_| self.v.pool.reclaim())
        {
            tracing::warn!(
                target: "amphora.versioned",
                event = "checkpoint_refused",
                %error,
                "a checkpoint the redo log made due was refused"
            );
        }
    }

    /// Sharded owed-change accounting for group-flushed/deferred commits: records owed changes on
    /// the caller's own cache line without waking background GC before durability completes.
    fn record_owed_only(&self, changes: usize) {
        if changes == 0 {
            return;
        }
        let c = &self.collection;
        let changes = u64::try_from(changes).unwrap_or(u64::MAX);
        let idx = thread_stripe_index(c.owed_shards.len());
        if let Some(s) = c.owed_shards.get(idx) {
            s.0.fetch_add(changes, Ordering::Relaxed);
        } else {
            c.owed.fetch_add(changes, Ordering::Relaxed);
        }
    }

    /// Runs amortized version collection after synchronous durability completes (`Switch::end`).
    pub(crate) fn owe_after_durable(&self, d: &mut Descender) {
        let c = &self.collection;
        let kept = c.kept.load(Ordering::Acquire);
        let idx = thread_stripe_index(c.owed_shards.len());
        let stripe = c
            .owed_shards
            .get(idx)
            .map_or(0, |s| s.0.load(Ordering::Relaxed));
        if stripe == 0 && c.owed.load(Ordering::Relaxed) < kept {
            return;
        }
        self.owe(0, d);
    }

    /// Counts a commit's `changes` and collects once they and those before reach the work the
    /// last collection left ([`Collection`]). The commit stands whatever the collection does, as
    /// PostgreSQL's cleanup after a commit can't undo it: a refused collection is reported and its
    /// changes stay owed, so the next commit runs it again.
    fn owe(&self, changes: usize, d: &mut Descender) {
        let c = &self.collection;
        let changes = u64::try_from(changes).unwrap_or(u64::MAX);
        let idx = thread_stripe_index(c.owed_shards.len());
        let stripe_owed = if let Some(slot) = c.owed_shards.get(idx) {
            slot.0
                .fetch_add(changes, Ordering::AcqRel)
                .saturating_add(changes)
        } else {
            c.owed
                .fetch_add(changes, Ordering::AcqRel)
                .saturating_add(changes)
        };
        let kept = c.kept.load(Ordering::Acquire);
        let sealed_due = c.sealed_undo_due(self);
        if !sealed_due && stripe_owed == 0 && c.owed.load(Ordering::Acquire) == 0 {
            return;
        }
        let shard_count = u64::try_from(c.owed_shards.len()).unwrap_or(1).max(1);
        let per_shard_threshold = kept.checked_div(shard_count).unwrap_or(0);
        if !sealed_due && stripe_owed < per_shard_threshold && c.owed.load(Ordering::Acquire) < kept
        {
            return;
        }
        if self.v.clock.has_deferred_writers() {
            if let Some(bg) = self.bg_checkpoint.get() {
                if !c.running.load(Ordering::Acquire) {
                    bg.wake_collect();
                }
                return;
            }
        }
        if c.running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let owed = c.drain_all_owed();
        if !sealed_due && (owed == 0 || owed < kept) {
            c.owed.fetch_add(owed, Ordering::AcqRel);
            c.running.store(false, Ordering::Release);
            return;
        }
        match self.collect(d) {
            Ok(_) => {
                let kept = self
                    .v
                    .versioned_rows()
                    .saturating_add(contention_shard_count());
                c.kept
                    .store(u64::try_from(kept).unwrap_or(u64::MAX), Ordering::Release);
                c.update_sealed_undo_threshold(self);
                c.runs.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                c.owed.fetch_add(owed, Ordering::AcqRel);
                c.refused.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "amphora.versioned",
                    event = "collect_refused",
                    %error,
                    "versions no snapshot sees were not collected; the next commit runs it again"
                );
            }
        }
        c.running.store(false, Ordering::Release);
    }

    /// The collections commits ran so far ([`Collection`]).
    pub fn collections(&self) -> Collections {
        Collections {
            runs: self.collection.runs.load(Ordering::Relaxed),
            refused: self.collection.refused.load(Ordering::Relaxed),
        }
    }

    /// Ends `txn` if it wrote nothing ([`Versioned::end_unwritten`], AUDIT 2.4, `AC-NS.2.1`).
    /// Its durable finish covers every writer published by that point, including a writer that
    /// committed after its snapshot began. Each writer appends its redo before publishing its
    /// timestamp. The reader needs no record or timestamp of its own.
    pub fn end_unwritten(&self, txn: Txn) -> Result<Option<Txn>> {
        let oid_hw = txn.pg_next_oid_high_water();
        if oid_hw > self.committed_pg_next_oid.load(Ordering::Acquire) {
            return Ok(Some(txn));
        }
        if let Some(txn) = self.v.end_unwritten(txn)? {
            return Ok(Some(txn));
        }
        let target = if oid_hw > 0 {
            self.v
                .clock
                .published()
                .max(self.header_oid_ts.load(Ordering::Acquire))
        } else {
            self.v.clock.published()
        };
        self.flush_durable_through(target)?;
        Ok(None)
    }

    /// [`Database::end_unwritten`], returning the warmed [`TxnScratch`] bundle when ended early.
    pub fn end_unwritten_returning_scratch(
        &self,
        txn: Txn,
    ) -> Result<(Option<Txn>, Option<TxnScratch>)> {
        self.end_unwritten_durable_if(txn, true)
    }

    /// [`Database::end_unwritten_returning_scratch`], its durable finish made only if `durable`;
    /// else what it saw is durable once a later durable commit or [`Database::sync`] returns, as
    /// a commit made with `durable` false is (`PRAGMA synchronous = OFF`).
    ///
    /// When `durable` is true and every commit visible to `txn` (plus any concurrent `pg_next_oid`
    /// advance when `txn` spent OIDs) is already covered by [`Database::durable_published`],
    /// returns immediately with zero redo flushes (`AC-NS.2.1`, `T-T1.3.1`).
    pub fn end_unwritten_durable_if(
        &self,
        txn: Txn,
        durable: bool,
    ) -> Result<(Option<Txn>, Option<TxnScratch>)> {
        let seen_ts = txn.max_seen_ts();
        let oid_hw = txn.pg_next_oid_high_water();
        if oid_hw > self.committed_pg_next_oid.load(Ordering::Acquire) {
            return Ok((Some(txn), None));
        }
        let (leftover, scratch) = self.v.end_unwritten_returning_scratch(txn)?;
        if let Some(txn) = leftover {
            return Ok((Some(txn), None));
        }
        if durable {
            let target = if oid_hw > 0 {
                seen_ts.max(self.header_oid_ts.load(Ordering::Acquire))
            } else {
                seen_ts
            };
            if target > self.v.clock.durable_published() {
                self.flush_durable_through(target)?;
            }
        }
        Ok((None, scratch))
    }

    /// Reconstructs whole row operations for column copies directly from `redo` via zero-copy
    /// [`OpIter`] (`AC-NS.2.4`), taking ownership of any budget-charged staged fresh-tree ops
    /// without cloning them, charging all appended/joined bytes to `MemoryBudget` (`CLAUDE.md §2`),
    /// and skipping [`OpRef::EscrowAdd`] on trees without a kept column copy.
    fn whole_from_redo_budgeted<'a>(
        &'a self,
        redo: &RedoBuf,
        prefix_ops: Option<BudgetedColumnOps<'a>>,
        kept_trees: &[u64],
    ) -> Result<BudgetedColumnOps<'a>> {
        self.whole_from_redo_budgeted_bytes(
            redo.as_bytes(),
            usize::try_from(redo.op_count()).unwrap_or(0),
            prefix_ops,
            kept_trees,
            true,
        )
    }

    fn whole_from_redo_budgeted_bytes<'a>(
        &'a self,
        bytes: &[u8],
        reserve_hint: usize,
        prefix_ops: Option<BudgetedColumnOps<'a>>,
        kept_trees: &[u64],
        filter_to_kept: bool,
    ) -> Result<BudgetedColumnOps<'a>> {
        let mut open: rustc_hash::FxHashMap<Vec<u8>, usize> = rustc_hash::FxHashMap::default();
        let mut out = prefix_ops.unwrap_or_else(|| BudgetedColumnOps::new(self.v.clock.budget()));
        if !filter_to_kept && reserve_hint > 0 {
            out.reserve_vec_more(reserve_hint)?;
        }
        for (idx, op) in out.as_slice().iter().enumerate() {
            if let Op::Put { tree, key, value } = op {
                if overflow::continues(key, value) {
                    let mut prefix = overflow::chunk_key(*tree, key, 0);
                    prefix.truncate(prefix.len().saturating_sub(4));
                    open.insert(prefix, idx);
                }
            }
        }
        for op in OpIter::new(bytes) {
            match op? {
                OpRef::Put { tree, key, value } if tree == self.overflow => {
                    let prefix = key.get(..key.len().saturating_sub(4)).unwrap_or_default();
                    if let Some(&at) = open.get(prefix) {
                        out.extend_put_value(at, value)?;
                    }
                }
                OpRef::Remove { tree, .. } if tree == self.overflow => {}
                OpRef::Put { tree, .. } if redo::is_system_tree(tree) => {}
                OpRef::Put { tree, key, value } => {
                    if filter_to_kept && !kept_trees.contains(&tree) {
                        continue;
                    }
                    let mut prefix = overflow::chunk_key(tree, key, 0);
                    prefix.truncate(prefix.len().saturating_sub(4));
                    if overflow::continues(key, value) {
                        open.insert(prefix, out.as_slice().len());
                    } else {
                        open.remove(&prefix);
                    }
                    out.push_put(tree, key, value)?;
                }
                OpRef::Remove { tree, key } => {
                    if filter_to_kept && !kept_trees.contains(&tree) {
                        continue;
                    }
                    let mut prefix = overflow::chunk_key(tree, key, 0);
                    prefix.truncate(prefix.len().saturating_sub(4));
                    open.remove(&prefix);
                    out.push_remove(tree, key)?;
                }
                OpRef::Made { tree } => {
                    if !filter_to_kept || kept_trees.contains(&tree) {
                        out.push_unit(Op::Made { tree })?;
                    }
                }
                OpRef::Dropped { tree } => {
                    if !filter_to_kept || kept_trees.contains(&tree) {
                        out.push_unit(Op::Dropped { tree })?;
                    }
                }
                OpRef::Ordered { tree, order } => {
                    if !filter_to_kept || kept_trees.contains(&tree) {
                        out.push_ordered(tree, order)?;
                    }
                }
                OpRef::EscrowAdd { tree, .. } => {
                    if kept_trees.contains(&tree) {
                        return Err(escrow_not_columnar());
                    }
                }
                OpRef::Header(_) | OpRef::EpochSeal { .. } => {}
            }
        }
        Ok(out)
    }

    #[cfg(test)]
    fn whole_from_redo_bytes(&self, bytes: &[u8], reserve_hint: usize) -> Result<Vec<Op>> {
        let kept_trees: SmallVec<[u64; 4]> = self.columns.read().iter().map(|f| f.tree()).collect();
        Ok(self
            .whole_from_redo_budgeted_bytes(bytes, reserve_hint, None, &kept_trees, false)?
            .into_ops())
    }

    /// Rolls `txn` back to `sp` ([`Versioned::rollback_to`]).
    pub fn rollback_to(&self, d: &mut Descender, txn: &mut Txn, sp: Savepoint) -> Result<()> {
        let _changing = self.gate.read();
        self.v.rollback_to(txn, sp, d)
    }

    /// From the next commit on, hands each commit's record to `feed` as it is appended to the redo
    /// log (G11 decision 1, part 2). One feed a database: a second is refused. Quiesces any active
    /// escrow slots on `feed.tree()` first so the column copy observes materialized values and no
    /// subsequent `Op::EscrowAdd` targets a tree with a kept copy.
    pub fn keep_columns(&self, feed: Arc<Feed>) -> Result<()> {
        // Hold `gate` exclusive so every in-flight fast-path commit finishes publishing BEFORE
        // `keep_columns` returns, and every commit entering `gate.read()` after observes
        // `has_columns == true` and feeds every post-registration row without dropping any.
        let _alone = self.gate.write();
        let tree = feed.tree();
        {
            let mut feeds = self.columns.write();
            feeds.retain(|f| !f.is_abandoned());
            self.column_tree_mask
                .store(column_feeds_mask(&feeds), Ordering::Release);
            if feeds.iter().any(|f| f.tree() == tree) {
                return Err(LimboError::InternalError(format!(
                    "versioned storage: tree {tree} already keeps a column copy"
                )));
            }
        }
        if self.v.tree_has_active_escrow(tree) {
            let mut d = Descender::new();
            let _ = self.quiesce_escrow_tree_gate_held(&mut d, tree)?;
        }
        let mut feeds = self.columns.write();
        if feeds.iter().any(|f| !f.is_abandoned() && f.tree() == tree) {
            return Err(LimboError::InternalError(format!(
                "versioned storage: tree {tree} already keeps a column copy"
            )));
        }
        feeds.push(feed);
        self.column_tree_mask
            .store(column_feeds_mask(&feeds), Ordering::Release);
        Ok(())
    }

    /// Stops feeding tree `tree`'s column copy (its table dropped, G11 step 5): whether it kept one.
    pub fn drop_columns(&self, tree: u64) -> bool {
        let _alone = self.gate.write();
        let mut feeds = self.columns.write();
        let before = feeds.len();
        feeds.retain(|f| !f.is_abandoned() && f.tree() != tree);
        self.column_tree_mask
            .store(column_feeds_mask(&feeds), Ordering::Release);
        feeds.len() != before
    }

    /// Prunes feeds already abandoned by write-pressure or memory-budget eviction.
    pub fn drop_abandoned_columns(&self) {
        let _alone = self.gate.write();
        let mut feeds = self.columns.write();
        feeds.retain(|f| !f.is_abandoned());
        self.column_tree_mask
            .store(column_feeds_mask(&feeds), Ordering::Release);
    }

    /// The newest commit published: what a column copy kept as a file must be current as of.
    pub fn newest(&self) -> Ts {
        self.v.clock.at_publish(|ts| ts)
    }

    /// Drops the versions no open snapshot can see ([`Versioned::collect`]): how many rows lost
    /// their heads. It changes pages (a removed row's cell goes), so it holds the gate shared
    /// around each L1-sized batch of page changes: a checkpoint's pause sees no page change under
    /// way and never blocks writers behind a full-table GC sweep.
    pub fn collect(&self, d: &mut Descender) -> Result<usize> {
        self.collect_with_mode(d, super::version::UndoCompaction::Full)
    }

    fn collect_with_mode(
        &self,
        d: &mut Descender,
        undo_mode: super::version::UndoCompaction,
    ) -> Result<usize> {
        let collected = self
            .v
            .collect_with_gate_mode(d, Some(&self.gate), undo_mode)?;
        let lwm = self.v.clock.low_watermark();
        self.v.clock.advance_gc_floor(lwm);
        let lwm = self.v.clock.low_watermark().min(lwm);
        self.header.prune_with_lwm(lwm, self.v.clock.budget());
        self.raft_index.prune_with_lwm(lwm, self.v.clock.budget());
        Ok(collected)
    }

    pub fn abort(&self, txn: Txn, d: &mut Descender) -> Result<()> {
        let oid_hw = txn.pg_next_oid_high_water();
        {
            let _changing = self.gate.read();
            self.v.abort(txn, d)?;
        }
        // S1.5.4: rolled-back DDL never regresses `pg_next_oid`; the abort returns with its
        // high-water mark durable, whether past the committed header or at one another's unsynced
        // commit raised it to.
        if oid_hw > 0 {
            let _ = self.advance_pg_next_oid(d, oid_hw)?;
        }
        Ok(())
    }

    /// [`Database::abort`], returning the warmed [`TxnScratch`] bundle for connection-level reuse.
    pub fn abort_returning_scratch(
        &self,
        txn: Txn,
        d: &mut Descender,
    ) -> Result<Option<TxnScratch>> {
        let oid_hw = txn.pg_next_oid_high_water();
        let scratch = {
            let _changing = self.gate.read();
            self.v.abort_returning_scratch(txn, d)?
        };
        if oid_hw > 0 {
            let _ = self.advance_pg_next_oid(d, oid_hw)?;
        }
        Ok(scratch)
    }

    /// [`Database::abort`] suppressing the local redo `advance_pg_next_oid` write so replicated
    /// callers (`S2b`) can replicate the monotonic OID ceiling to Raft quorum before reporting the
    /// abort error. Returns the transaction's spent `pg_next_oid` high-water mark (`0` if none).
    pub fn abort_suppressing_oid_redo(
        &self,
        txn: Txn,
        d: &mut Descender,
    ) -> Result<(u32, Option<TxnScratch>)> {
        let oid_hw = txn.pg_next_oid_high_water();
        let scratch = {
            let _changing = self.gate.read();
            self.v.abort_returning_scratch(txn, d)?
        };
        Ok((oid_hw, scratch))
    }

    /// The redo log's flushes so far and the records they carried.
    pub fn log_counters(&self) -> redo::Counters {
        self.redo.counters()
    }

    #[inline]
    fn wake_bg_collect_if_sealed_undo_due(&self) {
        if self.collection.sealed_undo_due(self) && !self.collection.running.load(Ordering::Acquire)
        {
            if let Some(bg) = self.bg_checkpoint.get() {
                bg.wake_collect();
            }
        }
    }

    /// Wakes the background checkpointer thread to collect ripe versions once owed changes reach
    /// the amortized threshold after durability completes, or when sealed undo segment bytes reach
    /// their budget-derived watermark. The atomic counters are read first: counting versioned rows
    /// walks every tree's head shards, so it runs only once a threshold is reached.
    pub(crate) fn wake_background_collect_if_due(&self) {
        let Some(bg) = self.bg_checkpoint.get() else {
            return;
        };
        let c = &self.collection;
        if c.running.load(Ordering::Acquire) {
            return;
        }
        let sealed_due = c.sealed_undo_due(self);
        let owed = c.peek_all_owed();
        let kept = c.kept.load(Ordering::Acquire);
        if !self.v.has_pending_drops()
            && !sealed_due
            && (owed == 0 || owed < kept || self.v.versioned_rows() == 0)
        {
            return;
        }
        bg.wake_collect();
    }

    fn collect_if_idle(&self, d: &mut Descender) {
        let c = &self.collection;
        if c.running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let owed = c.drain_all_owed();
        let kept = c.kept.load(Ordering::Acquire);
        let sealed_due = c.sealed_undo_due(self);
        if !sealed_due && (owed == 0 || owed < kept) {
            if owed > 0 {
                c.owed.fetch_add(owed, Ordering::AcqRel);
            }
            // A drop alone retires its slot without the sweep's write latch on every live
            // tree's heads (`AC-NS.2.5`).
            if self.v.has_pending_drops() {
                if let Err(error) = self.v.reclaim_dropped_trees() {
                    c.refused.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        target: "amphora.versioned",
                        event = "collect_refused",
                        %error,
                        "a dropped tree's slot was left for the next collection to retire"
                    );
                }
            }
            c.running.store(false, Ordering::Release);
            return;
        }
        match self.collect_with_mode(d, super::version::UndoCompaction::SealedOnly) {
            Ok(collected) => {
                if collected == 0
                    && !sealed_due
                    && (self.v.clock.has_unsettled_seal()
                        || self.v.clock.durable_published() < self.v.clock.published())
                {
                    // All remaining heads sit above `durable_visible`; keep `owed` and avoid
                    // inflating `kept` so GC sweeps them once durability catches up.
                    c.owed.fetch_add(owed, Ordering::AcqRel);
                } else {
                    let kept = self
                        .v
                        .versioned_rows()
                        .saturating_add(contention_shard_count());
                    c.kept
                        .store(u64::try_from(kept).unwrap_or(u64::MAX), Ordering::Release);
                }
                c.update_sealed_undo_threshold(self);
                c.runs.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                c.owed.fetch_add(owed, Ordering::AcqRel);
                c.refused.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "amphora.versioned",
                    event = "collect_refused",
                    %error,
                    "background version collection was refused; the next commit runs it again"
                );
            }
        }
        c.running.store(false, Ordering::Release);
    }

    /// Flushes all pending redo records through at least `requested_ts`, atomically sealing any
    /// active or pending parallel commit epoch with an [`Op::EpochSeal`] fence (`T-T1.3.1`), and
    /// advances `Clock::durable_visible`, waking the flusher's waiters it satisfies.
    fn flush_durable_through(&self, requested_ts: Ts) -> Result<Ts> {
        self.flush_durable_through_waking(requested_ts, true)
    }

    /// [`Database::flush_durable_through`]; with `wake_waiters` false it leaves the waiters it
    /// satisfies to the flusher's loop, whose one wake a batch then sees whether any waker
    /// waited (and so whether to wake the background collector).
    fn flush_durable_through_waking(&self, requested_ts: Ts, wake_waiters: bool) -> Result<Ts> {
        if !self.v.clock.has_unsettled_seal() {
            let mut synced_commits = None;
            if requested_ts > self.v.clock.durable_published() {
                let pre_commits = self.v.clock.committed_commits();
                self.redo.sync_all_arc(&self.disk, requested_ts)?;
                synced_commits = Some(pre_commits);
                self.advance_durable(requested_ts, wake_waiters);
            }
            // A seal another flush reserved after the check clamps `advance_durable`; that seal
            // is settled below rather than the commit acknowledged ahead of it.
            let durable = self.v.clock.durable_published();
            if durable >= requested_ts {
                if let Some(pre_commits) = synced_commits {
                    if !self.v.clock.has_unsettled_seal() {
                        self.v.clock.advance_durable_commits(pre_commits);
                    }
                }
                return Ok(durable);
            }
        }
        // Each pass makes one seal durable: first a seal another flush reserved and has not yet
        // written (written here, never waited on: lane 0 keeps whichever copy lands first), then
        // at most one fresh reservation, whose `seal_ts` passes every commit published so far.
        // A fresh seal is reserved only under `seal_flush_lock`: a pass that saw a reservation
        // and skipped the lock asks only for that reservation, rechecked under
        // `publish_gate.write()`, and comes back for the lock if it settled meanwhile.
        let mut target = requested_ts;
        let mut synced_through = self.v.clock.durable_published();
        while self.v.clock.has_unsettled_seal() {
            let seal_guard =
                (!self.v.clock.has_reserved_seal()).then(|| self.seal_flush_lock.lock());
            // Hold `gate.read()` strictly across the reservation (nanoseconds, never across disk
            // I/O) so `EpochSeal` timestamp allocation never races `checkpoint_as`'s exclusive
            // `gate.write()` pause.
            let (sealed_ts, seal) = {
                let _gate_shared = self.gate.read();
                if seal_guard.is_some() {
                    self.reserve_seal()?
                } else {
                    self.v.clock.reserved_seal_for_durable_flush()?
                }
            };
            target = target.max(sealed_ts);
            let Some((from_ts, seal_ts)) = seal else {
                if seal_guard.is_none() {
                    continue;
                }
                break;
            };
            self.write_seal(from_ts, seal_ts)?;
            synced_through = synced_through.max(seal_ts);
            if seal_ts >= requested_ts {
                break;
            }
        }
        self.sync_after_seals(target, synced_through, wake_waiters)
    }

    /// Makes every pending or reserved `Op::EpochSeal` durable for a caller already holding
    /// `gate.write()`, so a timestamp it allocates next lands on lane 0 behind them. No other
    /// thread can commit or reserve a seal meanwhile (both hold `gate.read()`), so this takes
    /// neither `seal_flush_lock` (ordered before `gate`) nor `gate.read()`, and ends after at
    /// most two seals: one another flush reserved before the gate was taken (written here too;
    /// lane 0 keeps whichever copy lands first), then one fresh.
    fn settle_seals_gate_held(&self) -> Result<()> {
        if !self.v.clock.has_unsettled_seal() {
            return Ok(());
        }
        let mut target = self.v.clock.published();
        let mut synced_through = self.v.clock.durable_published();
        while self.v.clock.has_unsettled_seal() {
            let (sealed_ts, seal) = self.reserve_seal()?;
            target = target.max(sealed_ts);
            let Some((from_ts, seal_ts)) = seal else {
                break;
            };
            self.write_seal(from_ts, seal_ts)?;
            synced_through = synced_through.max(seal_ts);
        }
        self.sync_after_seals(target, synced_through, true)
            .map(drop)
    }

    /// [`Clock::seal_for_durable_flush`], flipping the redo epoch parity with each fresh
    /// reservation while `publish_gate.write()` still holds every parallel writer out, so the
    /// sealed epoch's records stay in the parity the flusher drains and post-seal records go to
    /// the other one (`no-shared-writes`, `T-T1.3.1`).
    fn reserve_seal(&self) -> Result<(Ts, Option<(Ts, Ts)>)> {
        self.v.clock.seal_for_durable_flush(|seal_ts| {
            let _ = self.redo.flip_epoch_parity(seal_ts);
            self.redo.refresh_parallel_epoch_sec_wall_exclusive();
        })
    }

    /// Writes the reserved `Op::EpochSeal` `(from_ts, seal_ts)` behind every commit it seals and
    /// marks it durable.
    fn write_seal(&self, from_ts: Ts, seal_ts: Ts) -> Result<()> {
        self.redo
            .sync_all_arc_with_seal(&self.disk, seal_ts, Some((from_ts, seal_ts)))?;
        self.v.clock.settle_seal(seal_ts);
        Ok(())
    }

    /// Syncs any post-seal commits through `target` not already made durable by `synced_through`,
    /// then advances `durable_visible` to `target` ([`Database::advance_durable`]).
    fn sync_after_seals(&self, target: Ts, synced_through: Ts, wake_waiters: bool) -> Result<Ts> {
        let durable = self.v.clock.durable_published();
        let mut synced_commits = None;
        if target > synced_through.max(durable) {
            let pre_commits = self.v.clock.committed_commits();
            self.redo.sync_all_arc(&self.disk, target)?;
            synced_commits = Some(pre_commits);
        }
        if target > durable {
            self.advance_durable(target, wake_waiters);
        }
        if let Some(pre_commits) = synced_commits {
            if !self.v.clock.has_unsettled_seal() {
                self.v.clock.advance_durable_commits(pre_commits);
            }
        }
        Ok(target)
    }

    /// [`Database::advance_durable_and_wake`], or with `wake_waiters` false the advance alone,
    /// for the flusher's loop, which wakes the waiters after it.
    fn advance_durable(&self, ts: Ts, wake_waiters: bool) {
        if wake_waiters {
            self.advance_durable_and_wake(ts);
        } else {
            self.v.clock.advance_durable(ts);
        }
    }

    /// Makes every commit through `ts` durable across all dirty lanes and advances the durable
    /// published snapshot watermark.
    pub fn sync_through(&self, ts: Ts) -> Result<()> {
        let _ = self.flush_durable_through(ts)?;
        if (self.v.versioned_rows() > 0
            || self.v.has_pending_drops()
            || self.v.sealed_undo_bytes() > 0)
            && self.v.clock.durable_published() >= self.v.clock.published()
        {
            self.collection.kept.store(0, Ordering::Release);
            self.collection
                .sealed_undo_threshold
                .store(0, Ordering::Release);
            self.collection.owed.fetch_add(1, Ordering::AcqRel);
            let mut d = Descender::new();
            self.collect_if_idle(&mut d);
        } else {
            self.wake_background_collect_if_due();
        }
        Ok(())
    }

    /// Makes every commit so far durable: the newest durable commit.
    pub fn sync(&self) -> Result<Ts> {
        let ts = self.v.clock.at_publish(|ts| ts);
        self.sync_through(ts)?;
        Ok(ts)
    }

    /// Applies a quorum-committed batch of resolved [`Op`]s (including DDL `Made`/`Dropped`/
    /// `Ordered`, `tree=1`, `tree=2` overflow chunks, user/index `Put`/`Remove`, `Header`, and
    /// registration-independent `EscrowAdd`) in one atomic transaction.
    ///
    /// Pre-existing local [`EscrowSlot`]s on any touched `(tree, key)` (e.g. on a stepped-down
    /// former leader) are quiesced first so `EscrowAdd` and general writes reconcile cleanly with
    /// zero stale slot divergence (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2).
    pub fn apply_resolved(
        &self,
        d: &mut Descender,
        ops: &[Op],
        durability: CommitDurability,
        raft_index: Option<u64>,
        default_cmp: impl Fn() -> (Comparator, bool),
        decode_order: impl Fn(u64, &[u8]) -> Result<(Comparator, bool)>,
    ) -> Result<ApplyResolvedOutcome> {
        self.apply_resolved_for_trees(
            d,
            ops,
            durability,
            raft_index,
            |_| default_cmp(),
            decode_order,
        )
    }

    pub(crate) fn apply_resolved_for_trees(
        &self,
        d: &mut Descender,
        ops: &[Op],
        durability: CommitDurability,
        raft_index: Option<u64>,
        mut default_cmp: impl FnMut(u64) -> (Comparator, bool),
        decode_order: impl Fn(u64, &[u8]) -> Result<(Comparator, bool)>,
    ) -> Result<ApplyResolvedOutcome> {
        let mut affected_trees: SmallVec<[u64; 8]> = SmallVec::new();
        let mut applied_orders: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut dropped_trees: SmallVec<[u64; 4]> = SmallVec::new();
        let mut schema_or_header_changed = false;

        if ops.is_empty() && raft_index.is_none() {
            let ts = self.v.clock.published();
            return Ok(ApplyResolvedOutcome {
                ts,
                raft_index: None,
                schema_or_header_changed: false,
                affected_trees,
                applied_orders,
                dropped_trees,
            });
        }

        // 1. Pre-scan orders for newly created trees in this batch and reconcile/quiesce any
        //    pre-existing local EscrowSlots on touched user rows or dropped trees before opening
        //    `txn`. Overflow (`tree=2`), reserved system trees, and trees without active escrow
        //    slots are skipped so `user_tree()` is never invoked on non-user trees.
        let mut batch_orders: FxHashMap<u64, &[u8]> = FxHashMap::default();
        let mut made_trees: SmallVec<[u64; 4]> = SmallVec::new();
        let has_escrow = self.v.has_escrow();
        for op in ops {
            match op {
                Op::Made { tree } => {
                    if !made_trees.contains(tree) {
                        made_trees.push(*tree);
                    }
                }
                Op::Ordered { tree, order } => {
                    if let Some(prev) = batch_orders.insert(*tree, order.as_slice()) {
                        if prev != order.as_slice() {
                            return Err(LimboError::Conflict(format!(
                                "versioned storage: conflicting Op::Ordered for tree {tree}"
                            )));
                        }
                    }
                }
                Op::Dropped { tree }
                    if has_escrow
                        && *tree != self.overflow
                        && !redo::is_system_tree(*tree)
                        && self.v.tree_has_active_escrow(*tree) =>
                {
                    let _ = self.quiesce_escrow_tree(d, *tree)?;
                }
                Op::Put { tree, key, .. }
                | Op::Remove { tree, key }
                | Op::EscrowAdd { tree, key, .. }
                    if has_escrow
                        && *tree != self.overflow
                        && !redo::is_system_tree(*tree)
                        && self.v.tree_has_active_escrow(*tree) =>
                {
                    let _ = self.quiesce_escrow_row(d, *tree, key)?;
                }
                _ => {}
            }
        }

        // 2. Apply all resolved ops in one atomic MVCC transaction (raw cells including tree=2
        //    overflow chunks, transactional DDL, sparse/monotonic header merge, and registration-
        //    independent EscrowAdd).
        let mut txn = self.begin()?;
        let apply_res: Result<()> = (|| {
            // Rebind any already-existing empty tree receiving a late `Op::Ordered` (without
            // `Op::Made` in this batch) onto a transaction-private replacement `VTree` so same-
            // batch `Op::Put`s immediately use the real SQL comparator, concurrent snapshots stay
            // isolated, and any failure rolls back cleanly without poisoning live tree state.
            for (&tree, &order_bytes) in &batch_orders {
                if made_trees.contains(&tree) {
                    continue;
                }
                let (cmp, byte_order) = decode_order(tree, order_bytes)?;
                let recorded_match = {
                    let orders = self.orders.lock();
                    match orders.get(&tree) {
                        Some(existing) if existing.as_slice() == order_bytes => true,
                        Some(_) => {
                            return Err(LimboError::Conflict(format!(
                                "versioned storage: conflicting Op::Ordered on already-ordered tree {tree}"
                            )));
                        }
                        None => false,
                    }
                };
                if !recorded_match {
                    let _changing = self.gate.read();
                    self.v
                        .rebind_empty_tree_provisional(&mut txn, tree, cmp, byte_order)?;
                }
            }
            for op in ops {
                match op {
                    Op::Made { tree } => {
                        let (cmp, byte_order) = if let Some(order_bytes) = batch_orders.get(tree) {
                            decode_order(*tree, order_bytes)?
                        } else {
                            default_cmp(*tree)
                        };
                        let _changing = self.gate.read();
                        self.v
                            .make_provisional_tree_at(&mut txn, *tree, cmp, HEADER_ROOT_SLOTS)?;
                        if byte_order {
                            self.v.mark_provisional_tree_byte_order(*tree, txn.id);
                        }
                        if !affected_trees.contains(tree) {
                            affected_trees.push(*tree);
                        }
                        if *tree == 1 {
                            schema_or_header_changed = true;
                        }
                    }
                    Op::Ordered { tree, order } => {
                        txn.stage_order_tree(*tree, order.clone());
                        applied_orders.push((*tree, order.clone()));
                    }
                    Op::Dropped { tree } => {
                        txn.stage_drop_tree(*tree);
                        if !dropped_trees.contains(tree) {
                            dropped_trees.push(*tree);
                        }
                        if !affected_trees.contains(tree) {
                            affected_trees.push(*tree);
                        }
                        if *tree == 1 {
                            schema_or_header_changed = true;
                        }
                    }
                    Op::Put { tree, key, value } if *tree == redo::HEADER_DELTA_TREE => {
                        let delta = redo::decode_header_delta_op(key, value)?;
                        self.set_header_delta(&mut txn, delta)?;
                        schema_or_header_changed = true;
                    }
                    Op::Put { tree, key, value } => {
                        let _changing = self.gate.read();
                        self.v.refuse_escrowed_write(*tree, key)?;
                        self.v.with_tree_for_txn(*tree, txn.id, |t| {
                            t.set(&self.v.pool, d, &self.v.clock, &mut txn, key, value)
                        })?;
                        if !affected_trees.contains(tree) {
                            affected_trees.push(*tree);
                        }
                        if *tree == 1 {
                            schema_or_header_changed = true;
                        }
                    }
                    Op::Remove { tree, key } => {
                        let _changing = self.gate.read();
                        self.v.refuse_escrowed_write(*tree, key)?;
                        let _ = self.v.with_tree_for_txn(*tree, txn.id, |t| {
                            t.remove(&self.v.pool, d, &self.v.clock, &mut txn, key)
                        })?;
                        if !affected_trees.contains(tree) {
                            affected_trees.push(*tree);
                        }
                        if *tree == 1 {
                            schema_or_header_changed = true;
                        }
                    }
                    Op::EscrowAdd {
                        tree,
                        key,
                        col_idx,
                        delta,
                    } => {
                        let _changing = self.gate.read();
                        self.v.refuse_escrowed_write(*tree, key)?;
                        let current = self
                            .v
                            .with_tree_for_txn(*tree, txn.id, |t| {
                                t.get(&self.v.pool, d, &self.v.clock, &txn.newest(), key)
                            })?
                            .ok_or_else(|| {
                                LimboError::Corrupt(format!(
                                    "versioned storage: apply_resolved escrow delta on tree {tree} names no row"
                                ))
                            })?;
                        if overflow::continues(key, &current) {
                            return Err(LimboError::Corrupt(format!(
                                "versioned storage: apply_resolved escrow delta on tree {tree} names chunked row"
                            )));
                        }
                        let patched =
                            escrow_bamboo::patch_record_int_column(&current, *col_idx, |v| {
                                i128::from(v)
                                    .checked_add(i128::from(*delta))
                                    .and_then(|sum| i64::try_from(sum).ok())
                                    .ok_or(LimboError::IntegerOverflow)
                            })?;
                        if !overflow::inline_len(key).is_some_and(|limit| patched.len() < limit) {
                            return Err(LimboError::Corrupt(format!(
                                "versioned storage: apply_resolved escrow delta on tree {tree} exceeds inline width"
                            )));
                        }
                        self.v.with_tree_for_txn(*tree, txn.id, |t| {
                            t.set(&self.v.pool, d, &self.v.clock, &mut txn, key, &patched)
                        })?;
                        if !affected_trees.contains(tree) {
                            affected_trees.push(*tree);
                        }
                        if *tree == 1 {
                            schema_or_header_changed = true;
                        }
                    }
                    Op::Header(meta) => {
                        self.set_header(&mut txn, *meta)?;
                        schema_or_header_changed = true;
                    }
                    Op::EpochSeal { .. } => {}
                }
            }
            Ok(())
        })();

        if let Err(err) = apply_res {
            let _ = self.abort_suppressing_oid_redo(txn, d);
            return Err(err);
        }

        if !txn.wrote() && raft_index.is_none() {
            let _ = self.end_unwritten_durable_if(
                txn,
                matches!(durability, CommitDurability::GroupFlusher),
            )?;
            let ts = self.v.clock.published();
            return Ok(ApplyResolvedOutcome {
                ts,
                raft_index: None,
                schema_or_header_changed,
                affected_trees,
                applied_orders,
                dropped_trees,
            });
        }

        let mut scratch = None;
        let (ts, _, _) = self.commit_inner_with_header_opt(
            &mut txn,
            d,
            CommitOpts {
                fixed_lane: None,
                durability,
                recycle: ScratchRecycle::Extract,
                oid_floor: 0,
                raft_index,
                defer_visible: false,
            },
            Some(&mut scratch),
            None::<fn() -> Result<()>>,
        )?;
        Ok(ApplyResolvedOutcome {
            ts,
            raft_index,
            schema_or_header_changed,
            affected_trees,
            applied_orders,
            dropped_trees,
        })
    }

    /// Exports a 100% tear-free logical MVCC backup base (`amphora.snapshot.v2\0`) at a
    /// settled durable `snap_ts` pinned directly on `&self.durable_visible` (strictly clamped by
    /// `seal_fence()` so `snap_ts` can never land inside an unsealed parallel epoch, with ZERO
    /// `publish_gate.write()` acquisitions when durable), returning exact redo boundary metadata
    /// (`snap_ts`, `snap_raft_index`, `gen_id`, `header`, `summary`;
    /// `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
    pub fn export_consistent_base<W: std::io::Write>(
        &self,
        out: W,
    ) -> Result<ConsistentBaseExport> {
        struct ReadSlotGuard<'a>(&'a Clock, usize);
        impl Drop for ReadSlotGuard<'_> {
            fn drop(&mut self) {
                self.0.close_snapshot_slot(self.1);
            }
        }
        // Flush any already-settled serial commits not yet synced to disk (e.g., `Deferred`
        // `apply_resolved_with_raft_index`) without touching `publish_gate.write()`, then pin
        // strictly on `&self.durable_visible`.
        let published = self.v.clock.published();
        if published > self.v.clock.durable_published() && !self.v.clock.has_unsettled_seal() {
            let _ = self.flush_durable_through(published)?;
        }
        let max_attempts = self.v.clock.snap_workers().capacity().max(2);
        let (slot, snap) = 'pin: {
            for _ in 0..max_attempts {
                if let Some(pinned) = self.v.clock.pin_durable_read_snapshot_slot(None)? {
                    break 'pin pinned;
                }
                let want = self.v.clock.published();
                let _ = self.flush_durable_through(want)?;
            }
            return Err(LimboError::BusySnapshot);
        };
        let _guard = ReadSlotGuard(&self.v.clock, slot);
        let header = self.header_at(snap.start);
        let snap_raft_index = self.raft_index_at(snap.start);
        let summary = SnapshotWriter::write_database(self, &snap, out)?;
        Ok(ConsistentBaseExport {
            snap_ts: snap.start,
            snap_raft_index,
            gen_id: 0,
            header,
            summary,
        })
    }

    /// Enables lock-free standalone causal `commit_sec` capture in redo record headers (`S1c`),
    /// synchronized with `publish_gate.write()` so concurrent parallel writers never observe a
    /// half-initialized clock state.
    pub fn enable_commit_sec_clock(&self) {
        if self.redo.commit_sec_enabled() {
            return;
        }
        self.v.clock.at_publish(|_| {
            self.redo.enable_commit_sec_clock_exclusive();
        });
    }

    /// Installs a deterministic wall clock (`Fn() -> u64`, Unix seconds) for standalone causal
    /// `commit_sec` capture (`S1c`), synchronized with `publish_gate.write()`.
    pub fn set_commit_sec_clock(&self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) {
        self.v.clock.at_publish(|_| {
            self.redo.set_commit_sec_clock_exclusive(clock);
        });
    }

    /// Raises the standalone causal `commit_sec` floor to at least `sec`, enabling `commit_sec`
    /// stamping in subsequent redo record headers atomically under `publish_gate.write()` so
    /// concurrent parallel writers never stamp `Some(0)` or invert `ts_a < ts_b => sec_a <= sec_b`
    /// (`S1c`).
    pub fn observe_causal_sec(&self, sec: u64) -> u64 {
        if self.redo.commit_sec_enabled()
            && sec <= self.redo.causal_floor_sec()
            && sec <= self.redo.parallel_epoch_sec()
        {
            return self.redo.latest_commit_sec();
        }
        self.v
            .clock
            .at_publish(|_| self.redo.observe_causal_sec_exclusive(sec))
    }

    /// Current standalone causal `commit_sec` floor (`0` if none recorded yet).
    #[inline]
    #[must_use]
    pub fn latest_commit_sec(&self) -> u64 {
        self.redo.latest_commit_sec()
    }

    /// Maximum `commit_sec` actually committed to a redo record or durable checkpoint (`0` if
    /// none), excluding uncommitted `observe_causal_sec` raises.
    #[inline]
    #[must_use]
    pub fn committed_commit_sec(&self) -> u64 {
        self.redo.committed_commit_sec()
    }

    /// Private pre-publication clock installation on a fresh unpublished generation (avoids
    /// nesting `publish_gate.write()` inside `Storage::install_snapshot` swap locks).
    pub(crate) fn seed_commit_sec_clock_private(&self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) {
        self.redo.set_commit_sec_clock_exclusive(clock);
    }

    /// Private pre-publication causal floor seeding on a fresh unpublished generation before
    /// `current_gen.swap` (eliminates post-swap regression windows and nested locks).
    pub(crate) fn seed_causal_floor_private(&self, sec: u64) {
        self.redo.seed_causal_floor_sec(sec);
    }

    /// Latest deterministic `raft_index` applied through [`Database::apply_resolved`], if any.
    #[inline]
    #[must_use]
    pub fn latest_raft_index(&self) -> Option<u64> {
        self.raft_index.latest()
    }

    /// Exact `raft_index` committed at or before MVCC snapshot timestamp `ts`, if any.
    #[inline]
    #[must_use]
    pub fn raft_index_at(&self, ts: Ts) -> Option<u64> {
        self.raft_index.at(ts)
    }

    /// Pins the redo log floor at `floor_ts` so checkpoints (`Redo::cut`) never delete or truncate
    /// redo turns holding commits with `ts >= floor_ts` (`S1c`).
    pub fn pin_redo_floor(&self, floor_ts: Ts) -> RedoFloorPin {
        self.redo.pin_redo_floor(floor_ts)
    }

    /// Minimum commit timestamp currently pinned across all active [`RedoFloorPin`] handles.
    #[must_use]
    pub fn min_pinned_redo_floor(&self) -> Option<Ts> {
        self.redo.min_pinned_redo_floor()
    }

    /// Number of active [`RedoFloorPin`] handles currently protecting redo segments.
    #[inline]
    #[must_use]
    pub fn active_redo_pins(&self) -> usize {
        self.redo.active_redo_pins()
    }

    /// Read-only inspection of every `(lane, turn)` redo segment currently on disk (`S4a`).
    pub fn inspect_redo_segments(&self) -> Result<Vec<RedoSegmentInfo>> {
        redo::inspect_segments(&*self.disk)
    }

    /// Read-only seal-validated iteration of committed durable redo records with `ts > after_ts`
    /// (and `<= through_ts`, clamped to [`Database::durable_published`] when `through_ts` is
    /// `None`) sorted in ascending `ts` order with `commit_sec` and `raft_index` (`S4a`).
    pub fn read_committed_redo_records(
        &self,
        after_ts: Ts,
        through_ts: Option<Ts>,
    ) -> Result<Vec<RedoRecordEntry>> {
        let cap = through_ts.or_else(|| Some(self.durable_published()));
        redo::read_committed_records_from_floor(
            &*self.disk,
            self.settled_ts.load(Ordering::Acquire),
            after_ts,
            cap,
        )
    }

    /// Backing [`Disk`] handle of this database generation.
    #[must_use]
    pub fn disk(&self) -> Arc<dyn Disk> {
        Arc::clone(&self.disk)
    }

    /// Physical byte weight of one row cell (`key + inline val + 8B overhead`), plus all `tree=2`
    /// overflow chunk cells when the value continues in the overflow tree (`O(1)` skip for inline
    /// rows).
    fn row_physical_bytes(
        &self,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        key: &[u8],
        val: &[u8],
    ) -> Result<u64> {
        let mut total = u64::try_from(key.len().saturating_add(val.len()).saturating_add(8))
            .map_err(|_| LimboError::IntegerOverflow)?;
        if overflow::continues(key, val) {
            let max_chunks = overflow::max_chunks(key)?;
            for idx in 0..=max_chunks {
                let ck = overflow::chunk_key(tree, key, idx);
                let chunk = self.v.with_tree_at(self.overflow, snap, |chunks| {
                    chunks.get(&self.v.pool, d, &self.v.clock, snap, &ck)
                })?;
                match chunk {
                    Some(bytes) => {
                        let cb =
                            u64::try_from(ck.len().saturating_add(bytes.len()).saturating_add(8))
                                .map_err(|_| LimboError::IntegerOverflow)?;
                        total = total.checked_add(cb).ok_or(LimboError::IntegerOverflow)?;
                    }
                    None => break,
                }
            }
        }
        Ok(total)
    }

    /// Unconditional tree size measurement alongside an optional balanced split key
    /// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
    ///
    /// Uses a two-pass scan at one pinned snapshot (`O(single key)` RAM, zero full-tree key
    /// buffer), accounting for both inline cells and `tree=2` overflow chunks: empty trees return
    /// `{ used_bytes: 0, split: None }`, 1-key groups return `{ used_bytes > 0, split: None }`, and
    /// `>= 2`-key trees return the split key minimizing `|left_bytes - right_bytes|` with strictly
    /// positive weight on both sides.
    pub fn measure_and_split(&self, tree: u64) -> Result<GroupMeasure> {
        let snap = self.snapshot()?;
        let res = (|| -> Result<GroupMeasure> {
            let mut d = Descender::new();
            let mut ov_d = Descender::new();
            let mut total_rows: u64 = 0;
            let mut total_bytes: u64 = 0;
            self.v.for_each_row_at(&mut d, &snap, tree, |key, val| {
                let row_bytes = self.row_physical_bytes(&mut ov_d, &snap, tree, key, &val)?;
                total_rows = total_rows
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                total_bytes = total_bytes
                    .checked_add(row_bytes)
                    .ok_or(LimboError::IntegerOverflow)?;
                Ok(true)
            })?;
            if total_rows < 2 {
                return Ok(GroupMeasure {
                    used_bytes: total_bytes,
                    split: None,
                });
            }
            let mut left_bytes: u64 = 0;
            let mut left_rows: u64 = 0;
            let mut best: Option<(u64, WeightedSplit)> = None;
            self.v.for_each_row_at(&mut d, &snap, tree, |key, val| {
                let row_bytes = self.row_physical_bytes(&mut ov_d, &snap, tree, key, &val)?;
                if left_rows > 0 && left_bytes < total_bytes {
                    let right_bytes = total_bytes.saturating_sub(left_bytes);
                    let right_rows = total_rows.saturating_sub(left_rows);
                    let gap = left_bytes.abs_diff(right_bytes);
                    let better = best.as_ref().is_none_or(|(best_gap, _)| gap < *best_gap);
                    if better {
                        best = Some((
                            gap,
                            WeightedSplit {
                                split_key: key.to_vec(),
                                left_bytes,
                                right_bytes,
                                left_rows,
                                right_rows,
                            },
                        ));
                    }
                    // `left_bytes` is strictly increasing so `gap` is unimodal: once `left_bytes`
                    // crosses or equals `right_bytes`, no later key can reduce `gap`.
                    if left_bytes >= right_bytes {
                        return Ok(false);
                    }
                }
                left_bytes = left_bytes
                    .checked_add(row_bytes)
                    .ok_or(LimboError::IntegerOverflow)?;
                left_rows = left_rows
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                Ok(true)
            })?;
            Ok(GroupMeasure {
                used_bytes: total_bytes,
                split: best.map(|(_, s)| s),
            })
        })();
        self.close_snapshot(snap);
        res
    }

    /// Fast upper-bound byte estimate for a logical v2 snapshot of this database (`O(trees)` work,
    /// zero table scan; `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
    #[must_use]
    pub fn encoded_snapshot_bytes(&self) -> u64 {
        let pages = self.v.pool.allocated();
        let data = data_bytes(pages).unwrap_or(u64::MAX);
        // Include uncheckpointed MVCC delta chains (e.g. updates pinned behind an active snapshot
        // before checkpoint) and logged redo bytes so the bound never underestimates live rows
        // streamed by `SnapshotWriter::write_database`.
        let mvcc_bytes = self.v.clock.budget().held();
        let redo_bytes = self.redo.logged();
        let logical_bytes = data.saturating_add(mvcc_bytes.max(redo_bytes));
        let order_bytes: u64 = self.orders.lock().values().fold(0u64, |acc, v| {
            acc.saturating_add(
                u64::try_from(v.len())
                    .unwrap_or(u64::MAX)
                    .saturating_add(32),
            )
        });
        let tree_meta_bytes = u64::try_from(self.v.tree_slot_count())
            .unwrap_or(u64::MAX)
            .saturating_mul(u64::try_from(SNAP_FRAME_HEADER_LEN.saturating_add(16)).unwrap_or(32));
        let frame_headers = logical_bytes
            .div_ceil(u64::try_from(SNAP_WIRE_CHUNK_TARGET).unwrap_or(65_536))
            .saturating_mul(u64::try_from(SNAP_FRAME_HEADER_LEN.saturating_add(12)).unwrap_or(32));
        let header_overhead =
            u64::try_from(SNAP_STREAM_HEADER_LEN.saturating_add(SNAP_FRAME_HEADER_LEN + 24))
                .unwrap_or(256);
        logical_bytes
            .saturating_add(order_bytes)
            .saturating_add(tree_meta_bytes)
            .saturating_add(frame_headers)
            .saturating_add(header_overhead)
    }

    /// Wakes every blocking and async durable waiter registered on this database after a newer
    /// storage generation has durably superseded it (`Storage::install_snapshot`).
    pub(crate) fn wake_waiters_for_superseded_gen(&self) {
        self.superseded.store(true, Ordering::SeqCst);
        if let Some(flusher) = self.durable_flusher.get() {
            flusher.superseded.store(true, Ordering::SeqCst);
            let _ = flusher.wake_ready(Ts::MAX, true);
            let _work = flusher.work.lock();
            flusher.done_cv.notify_all();
        }
        self.notify_durable_advance(Ts::MAX, None);
    }

    /// A checkpoint (decision 7): the pages written since the last, the rows to correct, the
    /// redo log before its timestamp cut. Its timestamp. When nothing has been logged, dirtied,
    /// committed, or changed in the tree directory since the last settled checkpoint, returns the
    /// published timestamp without writing or advancing the sequence. One that fails leaves the
    /// database making nothing more durable until reopened. An oversized catalog recovered from an
    /// older journal is refused before the checkpoint changes anything.
    pub fn checkpoint(&self) -> Result<Ts> {
        self.checkpoint_locked(&mut self.last.lock())
    }

    /// [`Database::checkpoint`], its sequence number `last` held. A checkpoint refused before
    /// anything a recovery reads changed leaves the database as it was, its sequence number
    /// unused (the journal file it names still the next one's), and the next checkpoint copies
    /// what this one would have ([`Pool::copy_owed`]); one that failed past that point may have
    /// left the data file part written, so nothing more is made durable until reopened.
    fn checkpoint_locked(&self, last: &mut u64) -> Result<Ts> {
        self.redo.usable()?;
        if self.v.root_slots() > HEADER_ROOT_SLOTS {
            return Err(LimboError::TooBig);
        }
        let seq = last.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        match self.checkpoint_as(seq) {
            Ok(Checkpointed::Wrote(ts)) => {
                *last = seq;
                Ok(ts)
            }
            Ok(Checkpointed::Clean(ts)) => Ok(ts),
            Err(Unfinished::Refused(e)) => Err(e),
            Err(Unfinished::Failed(e)) => {
                self.redo.poison(&e);
                Err(e)
            }
        }
    }

    fn checkpoint_as(&self, seq: u64) -> std::result::Result<Checkpointed, Unfinished> {
        // The pause: no page changes and no commit publishes while it lasts. What it takes is
        // bounded by the rows with versions, not by the pages written. The corrections are asked
        // for before the redo log switches turns and the pool's epoch moves on; the copy after the
        // pause may still be refused for memory ([`Pool::copy_owed`]), which cuts no redo file and
        // leaves every byte of the log counted ([`Redo::logged`]), so the next commit finds the
        // checkpoint due still and runs it again, cutting the turn this one switched from.
        let (
            stamp,
            list,
            v2_headers,
            list_meta,
            causal_floor_sec,
            epoch,
            from,
            catalog,
            header_ep,
            settled_logged,
        ) = {
            let _alone = self.gate.write();
            self.v.drain_orphaned_provisional_trees();
            let ts = self.v.clock.at_publish(|ts| ts);
            let header_ep = self.header_epoch.load(Ordering::Acquire);
            if !self.v.pool.has_unsettled()
                && self.v.catalog_epoch() == self.settled_catalog.load(Ordering::Acquire)
                && header_ep == self.settled_header_epoch.load(Ordering::Acquire)
                && ts == self.settled_ts.load(Ordering::Acquire)
            {
                if self.redo.logged() == 0 || self.redo.reclaimable_logged() == 0 {
                    return Ok(Checkpointed::Clean(ts));
                }
                self.redo
                    .cut_reclaimable(&*self.disk, ts)
                    .map_err(Unfinished::Failed)?;
                return Ok(Checkpointed::Clean(ts));
            }
            // The trees' orders and atomic header metadata go in the list beside the corrections:
            // the redo records naming them are cut once the checkpoint is written. Emit only orders
            // for trees live in `roots` while retaining dropped-tree orders in `self.orders` until
            // physical retirement for concurrent pinned snapshot exports.
            let (roots, catalog) = self.v.roots_with_epoch();
            let mut list = self.v.corrections(ts).map_err(Unfinished::Refused)?;
            {
                let mut orders = self.orders.lock();
                orders.retain(|&t, _| !self.v.tree_retired(t));
                list.extend(orders.iter().filter_map(|(&tree, order)| {
                    let live = usize::try_from(tree)
                        .ok()
                        .and_then(|idx| roots.get(idx))
                        .is_some_and(|&r| r != 0);
                    live.then(|| Op::Ordered {
                        tree,
                        order: order.clone(),
                    })
                }));
            }
            let header = self.header.latest();
            let authority = self.header_authority();
            let v2_headers = authority == HeaderAuthority::V2Complete;
            if authority != HeaderAuthority::Absent || header != HeaderMetadata::default() {
                list.push(Op::Header(header));
            }
            let ckpt_sec = self.redo.committed_commit_sec();
            let causal_floor_sec = self.redo.causal_floor_sec();
            let list_meta = CommitMeta {
                commit_sec: if ckpt_sec > 0 { Some(ckpt_sec) } else { None },
                raft_index: self.raft_index_at(ts),
            };
            let stamp = Stamp {
                seq,
                ts,
                allocated: self.v.pool.allocated(),
                roots,
            };
            let epoch = self.v.pool.begin_copy().map_err(Unfinished::Refused)?;
            // Every commit publishes under the gate held shared, so none published since `ts`.
            let (now, from, settled_logged) = self.v.clock.at_publish(|now| {
                let switched = self.redo.switch(now);
                let snap = self.redo.logged_since_settled_fast();
                (now, switched, snap)
            });
            let from = from.map_err(Unfinished::Failed)?;
            if now != ts {
                return Err(Unfinished::Failed(LimboError::InternalError(format!(
                    "versioned storage: commit {now} published during checkpoint {seq}'s pause at \
                     {ts}"
                ))));
            }
            (
                stamp,
                list,
                v2_headers,
                list_meta,
                causal_floor_sec,
                epoch,
                from,
                catalog,
                header_ep,
                settled_logged,
            )
        };
        // Off the commit path: writers go on, each keeping a page's bytes at the pause before its
        // first change of it.
        // Copied a page at a time into the journal: what it holds is a page, not the pages written.
        // A refusal for memory comes before the journal is sealed and before the data file is
        // touched; a recovery reads neither part, and the redo log still holds every commit.
        let pages = Journal::write_with_options(
            &*self.disk,
            &stamp,
            &list,
            JournalWriteOpts {
                v2_headers,
                meta: list_meta,
                causal_floor_sec,
                cut_pending: false,
            },
            |each| self.v.pool.copy_owed(epoch, stamp.allocated, each),
        )
        .map_err(|e| match e {
            LimboError::MemoryBudget(_) => Unfinished::Refused(e),
            e => Unfinished::Failed(e),
        })?;
        let finish = || -> Result<Checkpointed> {
            Journal::apply(&*self.disk, &stamp, &pages)?;
            let need_pinned_seal = self.v.clock.at_publish(|_| {
                if self.v.clock.has_pending_seal()
                    && self.redo.needs_pinned_seal_before_drop(stamp.ts)
                {
                    true
                } else {
                    self.redo.held_by_checkpoint(stamp.ts);
                    false
                }
            });
            if need_pinned_seal {
                let _ = self.flush_durable_through(stamp.ts)?;
                self.v
                    .clock
                    .at_publish(|_| self.redo.held_by_checkpoint(stamp.ts));
            }
            self.v.pool.settle(epoch, stamp.allocated)?;
            self.settled_ts.store(stamp.ts, Ordering::Release);
            // Commits up to T are in the file now; the redo file switched from holds no others.
            self.redo.cut(&*self.disk, from, stamp.ts)?;
            self.redo.subtract_logged_since_settled(settled_logged);
            self.advance_durable_and_wake(stamp.ts);
            let checkpointed = data_bytes(stamp.allocated)?;
            self.checkpointed.store(checkpointed, Ordering::Release);
            self.redo
                .bound_logged_lag(checkpoint_threshold(checkpointed));
            self.settled_catalog.store(catalog, Ordering::Release);
            self.settled_header_epoch
                .store(header_ep, Ordering::Release);
            Ok(Checkpointed::Wrote(stamp.ts))
        };
        finish().map_err(Unfinished::Failed)
    }
}

/// Outcome returned by [`Database::apply_resolved`] so [`super::switch::Storage`] can refresh
/// `schema_cookie` ONLY when `sqlite_schema` (`tree=1`) or `Op::Header` changed and invalidate
/// column copies strictly per affected tree.
#[derive(Debug, Clone)]
pub struct ApplyResolvedOutcome {
    pub ts: Ts,
    pub raft_index: Option<u64>,
    pub schema_or_header_changed: bool,
    pub affected_trees: SmallVec<[u64; 8]>,
    pub applied_orders: Vec<(u64, Vec<u8>)>,
    pub dropped_trees: SmallVec<[u64; 4]>,
}

/// Tear-free online backup base metadata returned by [`Database::export_consistent_base`] and
/// [`super::switch::Storage::export_consistent_base`] alongside the `amphora.snapshot.v2\0`
/// logical snapshot summary (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsistentBaseExport {
    pub snap_ts: Ts,
    pub snap_raft_index: Option<u64>,
    pub gen_id: u64,
    pub header: HeaderMetadata,
    pub summary: SnapshotSummary,
}

/// Optional balanced split point returned by [`Database::measure_and_split`] for trees holding at
/// least two keys (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WeightedSplit {
    pub split_key: Vec<u8>,
    pub left_bytes: u64,
    pub right_bytes: u64,
    pub left_rows: u64,
    pub right_rows: u64,
}

/// Unconditional tree size measurement alongside optional balanced split point
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5). Even 1-key groups report `used_bytes > 0` with
/// `split: None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMeasure {
    pub used_bytes: u64,
    pub split: Option<WeightedSplit>,
}

/// Outer magic tag prefixing every logical v2 snapshot stream (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md`
/// §1.3). `.v1` and untagged payloads are refused with [`LimboError::Corrupt`] before mutation.
pub const SNAPSHOT_V2_MAGIC: &[u8; 20] = b"amphora.snapshot.v2\0";

const SNAP_FRAME_TREE_META: u8 = 1;
const SNAP_FRAME_TREE_ROWS: u8 = 2;
const SNAP_FRAME_END: u8 = 3;
const SNAP_COMP_RAW: u8 = 0;
const SNAP_COMP_LZ4: u8 = 1;
const SNAP_STREAM_HEADER_LEN: usize = 20 + 4 + 8 + 4 + HeaderMetadata::FULL_ENCODED_LEN + 8 + 4;
const SNAP_FRAME_HEADER_LEN: usize = 16;
/// Host-independent portable `amphora.snapshot.v2\0` chunk target derived strictly from the LZ4
/// block format's 16-bit match-offset window (`65_536` bytes = `16 * PAGE_SIZE`), independent of
/// local host `MachineProfile` so heterogeneous clusters never reject each other's valid frames.
const SNAP_WIRE_CHUNK_TARGET: usize = if (u16::MAX as usize + 1) > PAGE_SIZE {
    u16::MAX as usize + 1
} else {
    PAGE_SIZE
};
/// Portable maximum raw frame payload accepted by `SnapshotReader` (`SNAP_WIRE_CHUNK_TARGET` plus
/// one maximal B-link cell pair and frame metadata header).
const SNAP_WIRE_MAX_RAW_FRAME: usize = SNAP_WIRE_CHUNK_TARGET + page::MAX_CELL * 2 + 64;

/// Summary produced by [`SnapshotWriter::write_database`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotSummary {
    pub snap_ts: Ts,
    pub tree_slots: u64,
    pub total_trees: u64,
    pub total_rows: u64,
    pub bytes_written: u64,
}

/// Metadata returned after [`SnapshotReader::install_to_disk`] finishes streaming a logical v2
/// snapshot directly into a target generation's checkpoint file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredSnapshotMeta {
    pub snap_ts: Ts,
    pub header: HeaderMetadata,
    pub tree_slots: u64,
    pub allocated_pages: u64,
    pub total_rows: u64,
    pub pages_written: u64,
}

/// Chunk-framed LZ4 logical snapshot writer (`amphora.snapshot.v2\0`) covering `HeaderMetadata`,
/// `tree_slots` + recorded tree orders, `tree=1`, `tree=2`, and all live user/index trees with
/// escrow-resolved snapshot values at a pinned snapshot (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
pub struct SnapshotWriter<W: std::io::Write> {
    out: W,
    raw_chunk_target: usize,
    raw_buf: Vec<u8>,
    comp_buf: Vec<u8>,
    stream_hash: twox_hash::XxHash3_64,
    bytes_written: u64,
    total_trees: u64,
    total_rows: u64,
}

impl<W: std::io::Write> SnapshotWriter<W> {
    /// Streams a complete consistent logical snapshot of `db` at pinned snapshot `snap` into `out`.
    pub fn write_database(db: &Database, snap: &Snapshot, out: W) -> Result<SnapshotSummary> {
        let header = db.header_at(snap.start);
        let slots = db.v.tree_slots_at(snap);
        let tree_slots = u64::try_from(slots.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let orders_snapshot: HashMap<u64, Vec<u8>> = db.orders.lock().clone();
        let mut writer = Self::begin(out, snap.start, header, tree_slots)?;
        let mut d = Descender::new();
        for (tree_id, exists, is_byte_order) in slots {
            // Tree 0 is a reserved unused slot; never emit it as existing on the wire.
            let exists = exists && tree_id != 0;
            let is_byte_order = is_byte_order && exists;
            let order_bytes = if exists {
                orders_snapshot
                    .get(&tree_id)
                    .map(Vec::as_slice)
                    .unwrap_or(&[])
            } else {
                &[]
            };
            writer.write_tree_meta(tree_id, exists, is_byte_order, order_bytes)?;
            if !exists {
                continue;
            }
            let mut row_chunk: Vec<u8> = Vec::new();
            let mut chunk_rows: u32 = 0;
            row_chunk.extend_from_slice(&tree_id.to_le_bytes());
            row_chunk.extend_from_slice(&0u32.to_le_bytes());
            db.v.for_each_row_at(&mut d, snap, tree_id, |key, raw_val| {
                let resolved =
                    db.v.resolve_escrow_record_at(tree_id, key, snap.start, raw_val)?;
                let klen = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
                let vlen = u32::try_from(resolved.len()).map_err(|_| LimboError::TooBig)?;
                let entry_size = 8usize
                    .checked_add(key.len())
                    .and_then(|n| n.checked_add(resolved.len()))
                    .ok_or(LimboError::IntegerOverflow)?;
                if chunk_rows > 0
                    && row_chunk.len().saturating_add(entry_size) > writer.raw_chunk_target
                {
                    if let Some(slot) = row_chunk.get_mut(8..12) {
                        slot.copy_from_slice(&chunk_rows.to_le_bytes());
                    }
                    writer.write_frame(SNAP_FRAME_TREE_ROWS, &row_chunk)?;
                    row_chunk.clear();
                    row_chunk.extend_from_slice(&tree_id.to_le_bytes());
                    row_chunk.extend_from_slice(&0u32.to_le_bytes());
                    chunk_rows = 0;
                }
                row_chunk.extend_from_slice(&klen.to_le_bytes());
                row_chunk.extend_from_slice(key);
                row_chunk.extend_from_slice(&vlen.to_le_bytes());
                row_chunk.extend_from_slice(&resolved);
                chunk_rows = chunk_rows
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                writer.total_rows = writer
                    .total_rows
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                Ok(true)
            })?;
            if chunk_rows > 0 {
                if let Some(slot) = row_chunk.get_mut(8..12) {
                    slot.copy_from_slice(&chunk_rows.to_le_bytes());
                }
                writer.write_frame(SNAP_FRAME_TREE_ROWS, &row_chunk)?;
            }
        }
        writer.finish(snap.start, tree_slots)
    }

    fn begin(mut out: W, snap_ts: Ts, header: HeaderMetadata, tree_slots: u64) -> Result<Self> {
        let mut hdr = [0u8; SNAP_STREAM_HEADER_LEN];
        if let Some(slot) = hdr.get_mut(0..20) {
            slot.copy_from_slice(SNAPSHOT_V2_MAGIC);
        }
        if let Some(slot) = hdr.get_mut(20..24) {
            slot.copy_from_slice(&0u32.to_le_bytes());
        }
        if let Some(slot) = hdr.get_mut(24..32) {
            slot.copy_from_slice(&snap_ts.to_le_bytes());
        }
        let encoded_hdr = header.encode_full();
        let hdr_len = u32::try_from(encoded_hdr.len()).map_err(|_| LimboError::IntegerOverflow)?;
        if let Some(slot) = hdr.get_mut(32..36) {
            slot.copy_from_slice(&hdr_len.to_le_bytes());
        }
        const HDR_END: usize = 36 + HeaderMetadata::FULL_ENCODED_LEN;
        const SLOTS_END: usize = HDR_END + 8;
        const CRC_END: usize = SLOTS_END + 4;
        if let Some(slot) = hdr.get_mut(36..HDR_END) {
            slot.copy_from_slice(&encoded_hdr);
        }
        if let Some(slot) = hdr.get_mut(HDR_END..SLOTS_END) {
            slot.copy_from_slice(&tree_slots.to_le_bytes());
        }
        let crc = hdr.get(..SLOTS_END).map_or(0, crc32c::crc32c);
        if let Some(slot) = hdr.get_mut(SLOTS_END..CRC_END) {
            slot.copy_from_slice(&crc.to_le_bytes());
        }
        out.write_all(&hdr)
            .map_err(|e| crate::error::io_error(e, "writing snapshot v2 header"))?;
        let raw_chunk_target =
            super::disk::io_chunk_bytes(PAGE_SIZE).clamp(PAGE_SIZE, SNAP_WIRE_CHUNK_TARGET);
        let mut stream_hash = twox_hash::XxHash3_64::with_seed(0);
        std::hash::Hasher::write(&mut stream_hash, &hdr);
        Ok(Self {
            out,
            raw_chunk_target,
            raw_buf: Vec::new(),
            comp_buf: Vec::new(),
            stream_hash,
            bytes_written: u64::try_from(hdr.len()).map_err(|_| LimboError::IntegerOverflow)?,
            total_trees: 0,
            total_rows: 0,
        })
    }

    fn write_tree_meta(
        &mut self,
        tree_id: u64,
        exists: bool,
        is_byte_order: bool,
        order_bytes: &[u8],
    ) -> Result<()> {
        self.raw_buf.clear();
        self.raw_buf.extend_from_slice(&tree_id.to_le_bytes());
        self.raw_buf.push(u8::from(exists));
        self.raw_buf.push(u8::from(is_byte_order));
        let olen = u32::try_from(order_bytes.len()).map_err(|_| LimboError::TooBig)?;
        self.raw_buf.extend_from_slice(&olen.to_le_bytes());
        self.raw_buf.extend_from_slice(order_bytes);
        if exists {
            self.total_trees = self
                .total_trees
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let payload = std::mem::take(&mut self.raw_buf);
        let res = self.write_frame(SNAP_FRAME_TREE_META, &payload);
        self.raw_buf = payload;
        res
    }

    fn write_frame(&mut self, kind: u8, raw: &[u8]) -> Result<()> {
        std::hash::Hasher::write(&mut self.stream_hash, &[kind]);
        std::hash::Hasher::write(&mut self.stream_hash, raw);
        let raw_len = u32::try_from(raw.len()).map_err(|_| LimboError::TooBig)?;
        let (comp, body): (u8, &[u8]) = if raw.len() >= 32 {
            let max_out = lz4_flex::block::get_maximum_output_size(raw.len());
            self.comp_buf.resize(max_out, 0);
            match lz4_flex::block::compress_into(raw, &mut self.comp_buf) {
                Ok(n) if n < raw.len() => (SNAP_COMP_LZ4, self.comp_buf.get(..n).unwrap_or(raw)),
                _ => (SNAP_COMP_RAW, raw),
            }
        } else {
            (SNAP_COMP_RAW, raw)
        };
        let body_len = u32::try_from(body.len()).map_err(|_| LimboError::TooBig)?;
        let mut fhdr = [0u8; SNAP_FRAME_HEADER_LEN];
        if let Some(b) = fhdr.get_mut(0) {
            *b = kind;
        }
        if let Some(b) = fhdr.get_mut(1) {
            *b = comp;
        }
        if let Some(slot) = fhdr.get_mut(4..8) {
            slot.copy_from_slice(&raw_len.to_le_bytes());
        }
        if let Some(slot) = fhdr.get_mut(8..12) {
            slot.copy_from_slice(&body_len.to_le_bytes());
        }
        let mut crc = crc32c::crc32c(fhdr.get(..12).unwrap_or(&[]));
        crc = crc32c::crc32c_append(crc, body);
        if let Some(slot) = fhdr.get_mut(12..16) {
            slot.copy_from_slice(&crc.to_le_bytes());
        }
        self.out
            .write_all(&fhdr)
            .map_err(|e| crate::error::io_error(e, "writing snapshot v2 frame header"))?;
        self.out
            .write_all(body)
            .map_err(|e| crate::error::io_error(e, "writing snapshot v2 frame body"))?;
        let added = u64::try_from(fhdr.len().saturating_add(body.len()))
            .map_err(|_| LimboError::IntegerOverflow)?;
        self.bytes_written = self
            .bytes_written
            .checked_add(added)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(())
    }

    fn finish(mut self, snap_ts: Ts, tree_slots: u64) -> Result<SnapshotSummary> {
        let final_hash = std::hash::Hasher::finish(&self.stream_hash);
        let mut end = [0u8; 24];
        if let Some(slot) = end.get_mut(0..8) {
            slot.copy_from_slice(&self.total_trees.to_le_bytes());
        }
        if let Some(slot) = end.get_mut(8..16) {
            slot.copy_from_slice(&self.total_rows.to_le_bytes());
        }
        if let Some(slot) = end.get_mut(16..24) {
            slot.copy_from_slice(&final_hash.to_le_bytes());
        }
        self.write_frame(SNAP_FRAME_END, &end)?;
        self.out
            .flush()
            .map_err(|e| crate::error::io_error(e, "flushing snapshot v2 writer"))?;
        Ok(SnapshotSummary {
            snap_ts,
            tree_slots,
            total_trees: self.total_trees,
            total_rows: self.total_rows,
            bytes_written: self.bytes_written,
        })
    }
}

/// Direct-to-disk bottom-up B-link tree builder streaming finalized 4 KiB pages straight to
/// `File::Data` with bounded `O(MAX_LEVELS * PAGE_SIZE)` RAM (`1×` physical write amp, zero pool
/// or redo allocation; `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
struct DiskOpenLevel {
    page_no: u64,
    buf: Box<[u8; PAGE_SIZE]>,
    count: usize,
}

struct DiskFreshTreeBuilder<'a> {
    disk: &'a dyn Disk,
    next_page: &'a mut u64,
    pages_written: &'a mut u64,
    cmp: Comparator,
    last_key: Option<SmallVec<[u8; page::MAX_CELL]>>,
    levels: SmallVec<[DiskOpenLevel; blink::MAX_LEVELS]>,
}

fn alloc_disk_page_buf() -> Result<Box<[u8; PAGE_SIZE]>> {
    let mut v = Vec::new();
    v.try_reserve_exact(PAGE_SIZE)
        .map_err(|_| LimboError::OutOfMemory)?;
    v.resize(PAGE_SIZE, 0u8);
    Box::<[u8; PAGE_SIZE]>::try_from(v.into_boxed_slice())
        .map_err(|_| LimboError::InternalError("disk fresh tree page allocation size".into()))
}

fn disk_packed_free_bytes(p: &[u8; PAGE_SIZE], count: usize) -> Result<usize> {
    let content_bytes: [u8; 2] = p
        .get(4..6)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt("page header truncated"))?;
    let content = usize::from(u16::from_le_bytes(content_bytes));
    // Match `blink.rs`: 24-byte page header + 2 bytes per slot entry.
    let slot_end = count
        .checked_mul(2)
        .and_then(|n| n.checked_add(24))
        .ok_or(LimboError::IntegerOverflow)?;
    Ok(content.saturating_sub(slot_end))
}

impl<'a> DiskFreshTreeBuilder<'a> {
    fn new(
        disk: &'a dyn Disk,
        next_page: &'a mut u64,
        pages_written: &'a mut u64,
        cmp: Comparator,
    ) -> Result<Self> {
        let leaf_no = *next_page;
        *next_page = leaf_no.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let mut buf = alloc_disk_page_buf()?;
        page::init(&mut *buf, page::Kind::Leaf, 0)?;
        let mut levels = SmallVec::new();
        levels.push(DiskOpenLevel {
            page_no: leaf_no,
            buf,
            count: 0,
        });
        Ok(Self {
            disk,
            next_page,
            pages_written,
            cmp,
            last_key: None,
            levels,
        })
    }

    fn alloc_page(&mut self) -> Result<u64> {
        let no = *self.next_page;
        *self.next_page = no.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        Ok(no)
    }

    fn flush_page(&mut self, page_no: u64, buf: &[u8; PAGE_SIZE]) -> Result<()> {
        self.disk.write_at(File::Data, page_offset(page_no)?, buf)?;
        *self.pages_written = self
            .pages_written
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(())
    }

    fn push(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        blink::Tree::check_row(key, value)?;
        if let Some(prev) = self.last_key.as_deref() {
            if (self.cmp)(prev, key) != std::cmp::Ordering::Less {
                return Err(corrupt("snapshot v2 keys are not strictly ascending"));
            }
        }
        match self.last_key.as_mut() {
            Some(buf) => {
                buf.clear();
                buf.extend_from_slice(key);
            }
            None => self.last_key = Some(SmallVec::from_slice(key)),
        }
        let inserted = {
            let leaf = self
                .levels
                .first_mut()
                .ok_or_else(|| corrupt("disk fresh tree builder missing leaf"))?;
            if page::insert(&mut *leaf.buf, leaf.count, key, page::Tail::Value(value))? {
                leaf.count = leaf
                    .count
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                true
            } else {
                false
            }
        };
        if inserted {
            return Ok(());
        }

        let next_leaf_no = self.alloc_page()?;
        let bound_need = key
            .len()
            .checked_add(2)
            .ok_or(LimboError::IntegerOverflow)?;
        let (old_leaf_no, sep): (u64, SmallVec<[u8; page::MAX_CELL]>) = {
            let leaf = self
                .levels
                .first_mut()
                .ok_or_else(|| corrupt("disk fresh tree builder missing leaf"))?;
            let old_no = leaf.page_no;
            let free = disk_packed_free_bytes(&leaf.buf, leaf.count)?;
            if free >= bound_need {
                page::set_high(&mut *leaf.buf, Some(key))?;
                page::set_right(&mut *leaf.buf, Some(next_leaf_no))?;
                self.disk
                    .write_at(File::Data, page_offset(old_no)?, &*leaf.buf)?;
                *self.pages_written = self
                    .pages_written
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                page::init(&mut *leaf.buf, page::Kind::Leaf, 0)?;
                if !page::insert(&mut *leaf.buf, 0, key, page::Tail::Value(value))? {
                    return Err(corrupt("disk fresh leaf without room for first cell"));
                }
                leaf.page_no = next_leaf_no;
                leaf.count = 1;
                (old_no, SmallVec::from_slice(key))
            } else {
                let last_idx = leaf
                    .count
                    .checked_sub(1)
                    .filter(|&i| i >= 1)
                    .ok_or_else(|| corrupt("disk fresh leaf ejection with < 2 cells"))?;
                let last_key: SmallVec<[u8; page::MAX_CELL]> =
                    SmallVec::from_slice(page::key(&*leaf.buf, last_idx)?);
                let last_val: SmallVec<[u8; page::MAX_CELL]> =
                    SmallVec::from_slice(page::value(&*leaf.buf, last_idx)?);
                page::remove(&mut *leaf.buf, last_idx)?;
                page::set_high(&mut *leaf.buf, Some(&last_key))?;
                page::set_right(&mut *leaf.buf, Some(next_leaf_no))?;
                self.disk
                    .write_at(File::Data, page_offset(old_no)?, &*leaf.buf)?;
                *self.pages_written = self
                    .pages_written
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                page::init(&mut *leaf.buf, page::Kind::Leaf, 0)?;
                if !page::insert(&mut *leaf.buf, 0, &last_key, page::Tail::Value(&last_val))? {
                    return Err(corrupt("disk fresh leaf without room for ejected cell"));
                }
                if !page::insert(&mut *leaf.buf, 1, key, page::Tail::Value(value))? {
                    return Err(corrupt("disk fresh leaf without room for second cell"));
                }
                leaf.page_no = next_leaf_no;
                leaf.count = 2;
                (old_no, last_key)
            }
        };
        self.push_inner_iterative(1, old_leaf_no, &sep, next_leaf_no)
    }

    fn push_inner_iterative(
        &mut self,
        start_level: usize,
        left_child: u64,
        sep: &[u8],
        right_child: u64,
    ) -> Result<()> {
        let mut cur_left = left_child;
        let mut cur_right = right_child;
        let mut cur_sep: SmallVec<[u8; page::MAX_CELL]> = SmallVec::from_slice(sep);

        for lvl in start_level..blink::MAX_LEVELS {
            let lvl_u8 = u8::try_from(lvl).map_err(|_| LimboError::TooBig)?;
            if lvl == self.levels.len() {
                let inner_no = self.alloc_page()?;
                let mut buf = alloc_disk_page_buf()?;
                page::init(&mut *buf, page::Kind::Inner, cur_left)?;
                page::set_level(&mut *buf, lvl_u8)?;
                if !page::insert(&mut *buf, 0, &cur_sep, page::Tail::Child(cur_right))? {
                    return Err(corrupt("disk fresh inner root without room for first cell"));
                }
                self.levels.push(DiskOpenLevel {
                    page_no: inner_no,
                    buf,
                    count: 1,
                });
                return Ok(());
            }
            let fitted = {
                let inner = self
                    .levels
                    .get_mut(lvl)
                    .ok_or_else(|| corrupt("disk fresh inner level missing"))?;
                if page::insert(
                    &mut *inner.buf,
                    inner.count,
                    &cur_sep,
                    page::Tail::Child(cur_right),
                )? {
                    inner.count = inner
                        .count
                        .checked_add(1)
                        .ok_or(LimboError::IntegerOverflow)?;
                    true
                } else {
                    false
                }
            };
            if fitted {
                return Ok(());
            }
            let next_inner_no = self.alloc_page()?;
            let (old_inner_no, promoted_sep) = {
                let inner = self
                    .levels
                    .get_mut(lvl)
                    .ok_or_else(|| corrupt("disk fresh inner level missing"))?;
                let old_no = inner.page_no;
                let last_idx = inner
                    .count
                    .checked_sub(1)
                    .filter(|&i| i >= 1)
                    .ok_or_else(|| corrupt("disk fresh inner split with < 2 cells"))?;
                let last_key: SmallVec<[u8; page::MAX_CELL]> =
                    SmallVec::from_slice(page::key(&*inner.buf, last_idx)?);
                let last_child = page::child(&*inner.buf, last_idx)?;
                page::remove(&mut *inner.buf, last_idx)?;
                page::set_high(&mut *inner.buf, Some(&last_key))?;
                page::set_right(&mut *inner.buf, Some(next_inner_no))?;
                self.disk
                    .write_at(File::Data, page_offset(old_no)?, &*inner.buf)?;
                *self.pages_written = self
                    .pages_written
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                page::init(&mut *inner.buf, page::Kind::Inner, last_child)?;
                page::set_level(&mut *inner.buf, lvl_u8)?;
                if !page::insert(&mut *inner.buf, 0, &cur_sep, page::Tail::Child(cur_right))? {
                    return Err(corrupt("disk fresh inner sibling without room"));
                }
                inner.page_no = next_inner_no;
                inner.count = 1;
                (old_no, last_key)
            };
            cur_left = old_inner_no;
            cur_right = next_inner_no;
            cur_sep = promoted_sep;
        }
        Err(LimboError::TooBig)
    }

    fn finish(mut self) -> Result<u64> {
        let mut root = 0u64;
        for lvl in std::mem::take(&mut self.levels) {
            self.flush_page(lvl.page_no, &lvl.buf)?;
            root = lvl.page_no;
        }
        if root == 0 {
            return Err(corrupt("disk fresh tree builder finished with no root"));
        }
        Ok(root)
    }
}

/// Direct-to-disk logical v2 snapshot reader (`amphora.snapshot.v2\0`) streaming directly into a
/// target generation's `File::Data` checkpoint file with `O(page_size)` bounded RAM and `1×`
/// physical write amplification (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
pub struct SnapshotReader<R: std::io::Read> {
    input: R,
    snap_ts: Ts,
    header: HeaderMetadata,
    tree_slots: u64,
    stream_hash: twox_hash::XxHash3_64,
}

fn read_exact_checked<R: std::io::Read>(input: &mut R, buf: &mut [u8], what: &str) -> Result<()> {
    input.read_exact(buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            corrupt(&format!(
                "truncated snapshot v2 stream while reading {what}"
            ))
        } else {
            crate::error::io_error(e, "reading snapshot v2 stream")
        }
    })
}

fn take_u32_le(bytes: &[u8], at: &mut usize) -> Result<u32> {
    let end = at.checked_add(4).ok_or(LimboError::IntegerOverflow)?;
    let b: [u8; 4] = bytes
        .get(*at..end)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt("snapshot v2 u32 out of bounds"))?;
    *at = end;
    Ok(u32::from_le_bytes(b))
}

fn take_u64_le(bytes: &[u8], at: &mut usize) -> Result<u64> {
    let end = at.checked_add(8).ok_or(LimboError::IntegerOverflow)?;
    let b: [u8; 8] = bytes
        .get(*at..end)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt("snapshot v2 u64 out of bounds"))?;
    *at = end;
    Ok(u64::from_le_bytes(b))
}

impl<R: std::io::Read> SnapshotReader<R> {
    /// Parses and validates the outer `amphora.snapshot.v2\0` header BEFORE any disk or memory
    /// mutation (`check-your-boundaries`). Refuses `.v1`, untagged bytes, and corrupt headers with
    /// [`LimboError::Corrupt`].
    pub fn open(mut input: R) -> Result<Self> {
        let mut hdr = [0u8; SNAP_STREAM_HEADER_LEN];
        read_exact_checked(&mut input, &mut hdr, "header")?;
        let magic = hdr.get(0..20).unwrap_or(&[]);
        if magic != SNAPSHOT_V2_MAGIC {
            return Err(corrupt(
                "unsupported or untagged snapshot format (expected amphora.snapshot.v2)",
            ));
        }
        let crc_off = SNAP_STREAM_HEADER_LEN.saturating_sub(4);
        let expected_crc = hdr.get(..crc_off).map_or(0, crc32c::crc32c);
        let mut at = crc_off;
        let stored_crc = take_u32_le(&hdr, &mut at)?;
        if expected_crc != stored_crc {
            return Err(corrupt("snapshot v2 header CRC mismatch"));
        }
        let mut pos = 20usize;
        let flags = take_u32_le(&hdr, &mut pos)?;
        if flags != 0 {
            return Err(corrupt("unsupported snapshot v2 format flags"));
        }
        let snap_ts = take_u64_le(&hdr, &mut pos)?;
        let header_len = usize::try_from(take_u32_le(&hdr, &mut pos)?)
            .map_err(|_| LimboError::IntegerOverflow)?;
        if header_len != HeaderMetadata::FULL_ENCODED_LEN {
            return Err(corrupt("unexpected snapshot v2 header metadata length"));
        }
        let header_end = pos
            .checked_add(header_len)
            .ok_or(LimboError::IntegerOverflow)?;
        let header_slice = hdr
            .get(pos..header_end)
            .ok_or_else(|| corrupt("snapshot v2 header metadata truncated"))?;
        let header = HeaderMetadata::decode(header_slice)?;
        pos = header_end;
        let tree_slots = take_u64_le(&hdr, &mut pos)?;
        let slots_usize = usize::try_from(tree_slots).map_err(|_| LimboError::TooBig)?;
        if !(3..=HEADER_ROOT_SLOTS).contains(&slots_usize) {
            return Err(corrupt("snapshot v2 tree_slots out of valid bounds"));
        }
        let mut stream_hash = twox_hash::XxHash3_64::with_seed(0);
        std::hash::Hasher::write(&mut stream_hash, &hdr);
        Ok(Self {
            input,
            snap_ts,
            header,
            tree_slots,
            stream_hash,
        })
    }

    #[inline]
    #[must_use]
    pub const fn snap_ts(&self) -> Ts {
        self.snap_ts
    }

    #[inline]
    #[must_use]
    pub const fn header(&self) -> HeaderMetadata {
        self.header
    }

    /// Streams all trees directly into `target_disk`'s `File::Data` checkpoint file via
    /// [`DiskFreshTreeBuilder`], verifying strict ascending key order under byte order, writing
    /// `File::Journal` metadata + `Header` (`PAGES_FLUSHED = 1`), optionally writing
    /// `__amphora_replica`, and syncing checkpoint files + generation directory.
    pub fn install_to_disk(
        self,
        target_disk: &dyn Disk,
        replica_marker: Option<&[u8]>,
    ) -> Result<RestoredSnapshotMeta> {
        self.install_to_disk_with_order(target_disk, replica_marker, |_tree, _order| {
            Ok(Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
        })
    }

    /// Streams all trees directly into `target_disk`'s `File::Data` checkpoint file via
    /// [`DiskFreshTreeBuilder`], decoding each ordered tree's comparator via `decode_order` to
    /// validate strict ascending key monotonicity, enforcing required catalog/overflow trees,
    /// exact frame consumption, and strict EOF after `SNAP_FRAME_END`.
    pub fn install_to_disk_with_order(
        self,
        target_disk: &dyn Disk,
        replica_marker: Option<&[u8]>,
        decode_order: impl Fn(u64, &[u8]) -> Result<Comparator>,
    ) -> Result<RestoredSnapshotMeta> {
        self.install_to_disk_with_order_and_meta(
            target_disk,
            replica_marker,
            CommitMeta::default(),
            decode_order,
        )
    }

    /// [`SnapshotReader::install_to_disk_with_order`], durably recording `commit_meta`
    /// (`commit_sec` and `raft_index`) inside the installed generation's sealed `Journal` BEFORE
    /// `CURRENT` is published so restart/reopen preserves both (`S1c`, `safe-to-rerun`).
    pub fn install_to_disk_with_order_and_meta(
        self,
        target_disk: &dyn Disk,
        replica_marker: Option<&[u8]>,
        commit_meta: CommitMeta,
        decode_order: impl Fn(u64, &[u8]) -> Result<Comparator>,
    ) -> Result<RestoredSnapshotMeta> {
        self.install_to_disk_with_order_and_journal_meta(
            target_disk,
            replica_marker,
            commit_meta,
            0,
            decode_order,
        )
    }

    /// [`SnapshotReader::install_to_disk_with_order_and_meta`], also persisting an uncommitted
    /// `causal_floor_sec` in the journal's dedicated trailer without poisoning
    /// `Journal::list_meta.commit_sec`.
    pub(crate) fn install_to_disk_with_order_and_journal_meta(
        mut self,
        target_disk: &dyn Disk,
        replica_marker: Option<&[u8]>,
        commit_meta: CommitMeta,
        causal_floor_sec: u64,
        decode_order: impl Fn(u64, &[u8]) -> Result<Comparator>,
    ) -> Result<RestoredSnapshotMeta> {
        let slots_usize = usize::try_from(self.tree_slots).map_err(|_| LimboError::TooBig)?;
        let mut roots = vec![0u64; slots_usize];
        let mut seen_trees = vec![false; slots_usize];
        let mut orders: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut next_page: u64 = 1;
        let mut pages_written: u64 = 0;
        let mut total_trees: u64 = 0;
        let mut total_rows: u64 = 0;
        let mut active_tree: Option<(u64, DiskFreshTreeBuilder<'_>)> = None;

        // Reused frame scratch buffers strictly bounded by the host-independent wire frame ceiling
        // (`CLAUDE.md §2`: refuse hostile/corrupt oversized frames before allocating).
        let max_raw_frame = SNAP_WIRE_MAX_RAW_FRAME;
        let max_body_frame = lz4_flex::block::get_maximum_output_size(max_raw_frame);
        let mut body_buf: Vec<u8> = Vec::new();
        let mut raw_buf: Vec<u8> = Vec::new();

        // Ensure data file starts empty (page 0 reserved for Header).
        target_disk.truncate(File::Data, 0)?;

        loop {
            let mut fhdr = [0u8; SNAP_FRAME_HEADER_LEN];
            read_exact_checked(&mut self.input, &mut fhdr, "frame header")?;
            let kind = *fhdr.first().ok_or_else(|| corrupt("missing frame kind"))?;
            let comp = *fhdr.get(1).ok_or_else(|| corrupt("missing frame comp"))?;
            if fhdr.get(2..4) != Some(&[0u8, 0u8]) {
                return Err(corrupt(
                    "snapshot v2 frame has non-zero reserved header bytes",
                ));
            }
            let mut fpos = 4usize;
            let raw_len = usize::try_from(take_u32_le(&fhdr, &mut fpos)?)
                .map_err(|_| LimboError::IntegerOverflow)?;
            let body_len = usize::try_from(take_u32_le(&fhdr, &mut fpos)?)
                .map_err(|_| LimboError::IntegerOverflow)?;
            let stored_crc = take_u32_le(&fhdr, &mut fpos)?;
            if raw_len > max_raw_frame || body_len > max_body_frame {
                return Err(corrupt("snapshot v2 frame length exceeds chunk bound"));
            }
            body_buf.clear();
            body_buf
                .try_reserve(body_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            body_buf.resize(body_len, 0);
            read_exact_checked(&mut self.input, &mut body_buf, "frame body")?;
            let mut crc = crc32c::crc32c(fhdr.get(..12).unwrap_or(&[]));
            crc = crc32c::crc32c_append(crc, &body_buf);
            if crc != stored_crc {
                return Err(corrupt("snapshot v2 frame CRC mismatch"));
            }
            let payload: &[u8] = match comp {
                SNAP_COMP_RAW => {
                    if body_len != raw_len {
                        return Err(corrupt("snapshot v2 raw frame length mismatch"));
                    }
                    &body_buf
                }
                SNAP_COMP_LZ4 => {
                    raw_buf.clear();
                    raw_buf
                        .try_reserve(raw_len)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    raw_buf.resize(raw_len, 0);
                    let decoded = lz4_flex::block::decompress_into(&body_buf, &mut raw_buf)
                        .map_err(|_| corrupt("snapshot v2 LZ4 decompression failed"))?;
                    if decoded != raw_len {
                        return Err(corrupt("snapshot v2 LZ4 decoded length mismatch"));
                    }
                    &raw_buf
                }
                _ => return Err(corrupt("snapshot v2 unknown compression codec")),
            };

            match kind {
                SNAP_FRAME_TREE_META => {
                    std::hash::Hasher::write(&mut self.stream_hash, &[kind]);
                    std::hash::Hasher::write(&mut self.stream_hash, payload);
                    if let Some((prev_id, builder)) = active_tree.take() {
                        let root_page = builder.finish()?;
                        let idx = usize::try_from(prev_id).map_err(|_| LimboError::TooBig)?;
                        if let Some(slot) = roots.get_mut(idx) {
                            *slot = root_page;
                        }
                    }
                    let mut p = 0usize;
                    let tree_id = take_u64_le(payload, &mut p)?;
                    let exists_byte = *payload
                        .get(p)
                        .ok_or_else(|| corrupt("snapshot v2 tree_meta missing exists"))?;
                    let exists = match exists_byte {
                        0 => false,
                        1 => true,
                        _ => return Err(corrupt("snapshot v2 tree_meta invalid exists flag")),
                    };
                    p = p.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    let byte_order_flag = *payload
                        .get(p)
                        .ok_or_else(|| corrupt("snapshot v2 tree_meta missing order flag"))?;
                    let _is_byte_order = match byte_order_flag {
                        0 => false,
                        1 => true,
                        _ => return Err(corrupt("snapshot v2 tree_meta invalid order flag")),
                    };
                    p = p.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    let order_len = usize::try_from(take_u32_le(payload, &mut p)?)
                        .map_err(|_| LimboError::IntegerOverflow)?;
                    let order_end = p
                        .checked_add(order_len)
                        .ok_or(LimboError::IntegerOverflow)?;
                    let order_bytes = payload
                        .get(p..order_end)
                        .ok_or_else(|| corrupt("snapshot v2 tree_meta order truncated"))?;
                    if order_end != payload.len() {
                        return Err(corrupt("snapshot v2 tree_meta has trailing payload bytes"));
                    }
                    if tree_id == 0 && exists {
                        return Err(corrupt("snapshot v2 reserved tree_id 0 cannot exist"));
                    }
                    if !exists && !order_bytes.is_empty() {
                        return Err(corrupt(
                            "snapshot v2 nonexistent tree_meta cannot carry order bytes",
                        ));
                    }
                    if (tree_id == 1 || tree_id == 2) && !order_bytes.is_empty() {
                        return Err(corrupt(
                            "snapshot v2 system tree cannot carry custom order bytes",
                        ));
                    }
                    let tree_idx = usize::try_from(tree_id).map_err(|_| LimboError::TooBig)?;
                    let Some(seen_slot) = seen_trees.get_mut(tree_idx) else {
                        return Err(corrupt("snapshot v2 tree_id exceeds tree_slots"));
                    };
                    if *seen_slot {
                        return Err(corrupt("snapshot v2 duplicate tree_id frame"));
                    }
                    *seen_slot = true;
                    if exists {
                        total_trees = total_trees
                            .checked_add(1)
                            .ok_or(LimboError::IntegerOverflow)?;
                        let cmp: Comparator = if order_bytes.is_empty() {
                            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
                        } else {
                            let c = decode_order(tree_id, order_bytes)?;
                            orders.push((tree_id, order_bytes.to_vec()));
                            c
                        };
                        let builder = DiskFreshTreeBuilder::new(
                            target_disk,
                            &mut next_page,
                            &mut pages_written,
                            cmp,
                        )?;
                        active_tree = Some((tree_id, builder));
                    }
                }
                SNAP_FRAME_TREE_ROWS => {
                    std::hash::Hasher::write(&mut self.stream_hash, &[kind]);
                    std::hash::Hasher::write(&mut self.stream_hash, payload);
                    let mut p = 0usize;
                    let tree_id = take_u64_le(payload, &mut p)?;
                    let row_count = take_u32_le(payload, &mut p)?;
                    let Some((cur_id, ref mut builder)) = active_tree else {
                        return Err(corrupt("snapshot v2 rows received without active tree"));
                    };
                    if cur_id != tree_id {
                        return Err(corrupt("snapshot v2 rows tree_id mismatch"));
                    }
                    for _ in 0..row_count {
                        let klen = usize::try_from(take_u32_le(payload, &mut p)?)
                            .map_err(|_| LimboError::IntegerOverflow)?;
                        let kend = p.checked_add(klen).ok_or(LimboError::IntegerOverflow)?;
                        let key = payload
                            .get(p..kend)
                            .ok_or_else(|| corrupt("snapshot v2 row key truncated"))?;
                        p = kend;
                        let vlen = usize::try_from(take_u32_le(payload, &mut p)?)
                            .map_err(|_| LimboError::IntegerOverflow)?;
                        let vend = p.checked_add(vlen).ok_or(LimboError::IntegerOverflow)?;
                        let val = payload
                            .get(p..vend)
                            .ok_or_else(|| corrupt("snapshot v2 row value truncated"))?;
                        p = vend;
                        builder.push(key, val)?;
                        total_rows = total_rows
                            .checked_add(1)
                            .ok_or(LimboError::IntegerOverflow)?;
                    }
                    if p != payload.len() {
                        return Err(corrupt("snapshot v2 tree_rows has trailing payload bytes"));
                    }
                }
                SNAP_FRAME_END => {
                    if let Some((prev_id, builder)) = active_tree.take() {
                        let root_page = builder.finish()?;
                        let idx = usize::try_from(prev_id).map_err(|_| LimboError::TooBig)?;
                        if let Some(slot) = roots.get_mut(idx) {
                            *slot = root_page;
                        }
                    }
                    let mut p = 0usize;
                    let expected_trees = take_u64_le(payload, &mut p)?;
                    let expected_rows = take_u64_le(payload, &mut p)?;
                    let expected_hash = take_u64_le(payload, &mut p)?;
                    if p != payload.len() {
                        return Err(corrupt("snapshot v2 end frame has trailing payload bytes"));
                    }
                    let actual_hash = std::hash::Hasher::finish(&self.stream_hash);
                    if expected_trees != total_trees
                        || expected_rows != total_rows
                        || expected_hash != actual_hash
                    {
                        return Err(corrupt(
                            "snapshot v2 stream summary or XXH3 digest mismatch",
                        ));
                    }
                    if roots.get(1).copied().unwrap_or(0) == 0
                        || roots.get(2).copied().unwrap_or(0) == 0
                    {
                        return Err(corrupt(
                            "snapshot v2 missing required catalog (tree=1) or overflow (tree=2) tree",
                        ));
                    }
                    break;
                }
                _ => return Err(corrupt("snapshot v2 unknown frame kind")),
            }
        }

        // Verify strict EOF: reject trailing garbage bytes after `SNAP_FRAME_END`.
        let mut trailing = [0u8; 1];
        match self.input.read(&mut trailing) {
            Ok(0) => {}
            Ok(_) => {
                return Err(corrupt(
                    "snapshot v2 stream contains trailing bytes after END frame",
                ))
            }
            Err(e) => return Err(crate::error::io_error(e, "verifying snapshot v2 EOF")),
        }

        // Write checkpoint 0 metadata (`Journal` with 0 pages + `File::Data` Header with
        // `PAGES_FLUSHED = 1`), zero-length redo files, optional `__amphora_replica`, and sync.
        let allocated = next_page.saturating_sub(1);
        let stamp = Stamp {
            seq: 1,
            ts: self.snap_ts,
            allocated,
            roots,
        };
        let mut list: Vec<Op> = Vec::with_capacity(orders.len().saturating_add(1));
        for (tree, order) in orders {
            list.push(Op::Ordered { tree, order });
        }
        list.push(Op::Header(self.header));
        let ends = vec![[0u64, 0u64]; target_disk.lanes()];
        redo::trim(target_disk, &ends)?;
        // Write sealed Journal (0 pages because File::Data pages were already written directly 1x).
        let _ = Journal::write_with_options(
            target_disk,
            &stamp,
            &list,
            JournalWriteOpts {
                v2_headers: true,
                meta: commit_meta,
                causal_floor_sec,
                cut_pending: false,
            },
            |_| Ok(()),
        )?;
        target_disk.sync(File::Data)?;
        Database::write_header(target_disk, &stamp)?;
        target_disk.sync(File::Data)?;
        if let Some(marker) = replica_marker {
            target_disk.write_file("__amphora_replica", marker)?;
            target_disk.sync_file("__amphora_replica")?;
        }
        target_disk.sync_dir()?;

        Ok(RestoredSnapshotMeta {
            snap_ts: self.snap_ts,
            header: self.header,
            tree_slots: self.tree_slots,
            allocated_pages: allocated,
            total_rows,
            pages_written,
        })
    }
}

/// Outcome of a completed checkpoint attempt.
enum Checkpointed {
    /// No pending redo records, unsettled pages, catalog changes, or newer commits; disk and
    /// sequence left untouched.
    Clean(Ts),
    /// Persisted journal and data file and cut the switched redo turn.
    Wrote(Ts),
}

/// A checkpoint that didn't finish, by what it left.
enum Unfinished {
    /// Refused before its journal was sealed or the data file touched: the database goes on.
    Refused(LimboError),
    /// Failed with its pages perhaps part written, or a write to the disk failing.
    Failed(LimboError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::versioned::disk::Simulated;
    use std::collections::BTreeMap;

    /// The rows `sql` returns on `conn`.
    fn sql_rows(conn: &Arc<crate::Connection>, sql: &str) -> Vec<Vec<crate::Value>> {
        try_rows(conn, sql).unwrap()
    }

    /// The rows `sql` returns on `conn`, or its refusal.
    fn try_rows(conn: &Arc<crate::Connection>, sql: &str) -> Result<Vec<Vec<crate::Value>>> {
        let mut stmt = conn.prepare(sql)?;
        let mut out = Vec::new();
        stmt.run_with_row_callback(|row| {
            out.push(row.get_values().cloned().collect());
            Ok(())
        })?;
        Ok(out)
    }

    /// Table `table` made on `conn`, rows `ids` committed to it one statement each, each `wide`.
    fn fill_rows(
        conn: &Arc<crate::Connection>,
        table: &str,
        ids: std::ops::Range<i64>,
        wide: &str,
    ) {
        conn.execute(format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, s TEXT)"
        ))
        .unwrap();
        insert_rows(conn, table, ids, wide);
    }

    fn insert_rows(
        conn: &Arc<crate::Connection>,
        table: &str,
        ids: std::ops::Range<i64>,
        wide: &str,
    ) {
        for i in ids {
            conn.execute(format!("INSERT INTO {table} VALUES ({i}, '{wide}')"))
                .unwrap();
        }
    }

    /// The rows [`fill_rows`] and [`insert_rows`] commit for `ids`, as `SELECT id, length(s)`
    /// reads them.
    fn rows_of(ids: std::ops::Range<i64>, wide: &str) -> Vec<Vec<crate::Value>> {
        let width = i64::try_from(wide.len()).unwrap();
        ids.map(|i| vec![crate::Value::from_i64(i), crate::Value::from_i64(width)])
            .collect()
    }

    /// An in-memory database on the versioned storage, rows `0..n` of `wide` committed to `t`.
    fn versioned_rows(n: i64, wide: &str) -> (Arc<crate::Database>, Arc<crate::Connection>) {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.versioned_storage()
            .unwrap()
            .db()
            .stop_background_checkpoint();
        fill_rows(&conn, "t", 0..n, wide);
        (db, conn)
    }

    /// What a checkpoint of `storage` changes: its redo log's bytes and its page buffers'.
    fn unsettled(storage: &crate::storage::versioned::switch::Storage) -> (u64, u64) {
        let vdb = storage.db();
        (vdb.redo.logged(), vdb.v.pool.held().pages)
    }

    /// Every file of `<path>-versioned` and its bytes.
    fn versioned_files(path: &std::path::Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
        let dir = std::path::PathBuf::from(format!("{}-versioned", path.display()));
        std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| {
                let at = entry.unwrap().path();
                let bytes = std::fs::read(&at).unwrap();
                (at, bytes)
            })
            .collect()
    }

    /// A file database at `path` on the versioned storage, opened with `flags`.
    fn open_versioned_file(
        path: &std::path::Path,
        flags: crate::OpenFlags,
    ) -> (Arc<crate::Database>, Arc<crate::Connection>) {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::PlatformIO::new().unwrap());
        let db = crate::Database::open_file_with_flags(
            io,
            path.to_str().unwrap(),
            flags,
            crate::DatabaseOpts::new().with_attach(true),
            None,
            Arc::new(crate::SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        (db, conn)
    }

    /// W3C-2c (rev-w3c2c-agy P1), AC-NS.2.1, CLAUDE.md §3: rows committed on a versioned
    /// connection, a `SELECT` of them stepped to its first row and left under way, then
    /// `PRAGMA wal_checkpoint(TRUNCATE)` on the same connection. Expect: the pragma refused
    /// (`StatementsInProgress`), the redo log and the page buffers as they were (nothing
    /// checkpointed, nothing let go); with the `SELECT` dropped, the pragma checkpoints: not busy,
    /// the redo log cut to nothing and every page buffer let go.
    #[test]
    fn w3c2c_wal_checkpoint_beside_a_statement_under_way_is_refused_and_checkpoints_nothing() {
        let (_db, conn) = versioned_rows(64, &"x".repeat(PAGE_SIZE / 8));
        let storage = conn.versioned_storage().unwrap();
        let mut select = conn.prepare("SELECT id FROM t").unwrap();
        loop {
            match select.step().unwrap() {
                crate::StepResult::Row => break,
                crate::StepResult::IO => select.get_pager().io.step().unwrap(),
                other => panic!("{other:?}"),
            }
        }
        let before = unsettled(&storage);
        assert!(before.0 > 0 && before.1 > 0, "{before:?}");
        match try_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)") {
            Err(LimboError::StatementsInProgress(_)) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(unsettled(&storage), before);
        drop(select);
        let got = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(got[0][0], crate::Value::from_i64(0));
        assert_eq!(unsettled(&storage), (0, 0));
    }

    /// W3C-2c (rev-w3c2c-r2-agy P2), AC-NS.2.1, CLAUDE.md §3: a file database on the versioned
    /// storage with rows committed, a second connection holding the pager's WAL write lock
    /// (`BEGIN; PRAGMA application_id = 1;`), then `PRAGMA wal_checkpoint(TRUNCATE)` and
    /// [`crate::Connection::checkpoint`] on the first connection; then the second rolls back and
    /// the first runs `PRAGMA wal_checkpoint(TRUNCATE)` again. Expect: while the lock is held,
    /// the pragma answers busy (`1`) and the API returns `Busy`, and neither changes the storage's
    /// redo log or page buffers; once rolled back, the pragma answers not busy (`0`), cuts the
    /// redo log to nothing and lets every clean page buffer go, and every row reads back whole.
    #[test]
    fn w3c2c_busy_wal_checkpoint_leaves_versioned_storage_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("busy.db");
        let wide = "b".repeat(PAGE_SIZE / 8);
        let (db, conn1) = open_versioned_file(&path, crate::OpenFlags::default());
        fill_rows(&conn1, "t", 0..64, &wide);
        let conn2 = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn2.execute("BEGIN").unwrap();
        conn2.execute("PRAGMA application_id = 1").unwrap();
        let storage = conn1.versioned_storage().unwrap();
        let before = unsettled(&storage);
        assert!(before.0 > 0 && before.1 > 0, "{before:?}");

        let got = sql_rows(&conn1, "PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0][0], crate::Value::from_i64(1));
        assert_eq!(unsettled(&storage), before);

        match conn1.checkpoint(crate::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        }) {
            Err(LimboError::Busy) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(unsettled(&storage), before);

        conn2.execute("ROLLBACK").unwrap();
        let got = sql_rows(&conn1, "PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0][0], crate::Value::from_i64(0));
        assert_eq!(unsettled(&storage), (0, 0));
        assert_eq!(
            sql_rows(&conn1, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..64, &wide)
        );
    }

    /// W3C-2c (rev-w3c2c-r3-codex P2), AC-NS.2.1, CLAUDE.md §3: a file database on the versioned
    /// storage with experimental passive MVCC enabled and rows committed, a first
    /// `CheckpointStateMachine` owning `mvstore.checkpoint_in_progress`, then a second SQL
    /// `PRAGMA wal_checkpoint(TRUNCATE)` and Rust [`crate::Connection::checkpoint`] while the first
    /// owns the gate; then the first finishes and uncontended zero-frame SQL and API checkpoints
    /// run with pending versioned writes. Expect: both contended checkpoints skip without advancing
    /// the versioned sequence, changing the data file, cutting the redo log, or reclaiming pool
    /// frames; once uncontended, zero-frame MVCC checkpoints still flush pending versioned work and
    /// reclaim clean frames.
    #[test]
    fn w3c2c_contended_passive_mvcc_checkpoint_leaves_versioned_storage_untouched() {
        use crate::mvcc::database::CheckpointStateMachine;
        use crate::state_machine::{StateTransition, TransitionResult};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mvcc-contended.db");
        let wide = "m".repeat(PAGE_SIZE / 8);
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::PlatformIO::new().unwrap());
        let db = crate::Database::open_file_with_flags(
            io,
            path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
            None,
            Arc::new(crate::SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.db().stop_background_checkpoint();
        fill_rows(&conn, "t", 0..64, &wide);
        sql_rows(&conn, "PRAGMA journal_mode=mvcc");
        assert!(conn.mv_store().is_some());

        let before = unsettled(&storage);
        assert!(before.0 > 0 && before.1 > 0, "{before:?}");
        let seq_before = *storage.db().last.lock();
        let data_path = std::path::PathBuf::from(format!("{}-versioned/data", path.display()));
        let data_before = std::fs::read(&data_path).unwrap();

        let truncate = crate::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        };
        let leader = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let mut first = CheckpointStateMachine::new(
            leader.get_pager(),
            leader.mv_store().as_ref().unwrap().clone(),
            leader.clone(),
            true,
            leader.get_sync_mode(),
            crate::MAIN_DB_ID,
            truncate,
        );
        assert!(matches!(
            first.step(&()).unwrap(),
            TransitionResult::Continue
        ));

        let sql_res = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(
            sql_res,
            vec![vec![
                crate::Value::from_i64(0),
                crate::Value::from_i64(0),
                crate::Value::from_i64(0),
            ]]
        );
        assert_eq!(unsettled(&storage), before);
        assert_eq!(*storage.db().last.lock(), seq_before);
        assert_eq!(std::fs::read(&data_path).unwrap(), data_before);

        let sql_passive = sql_rows(&conn, "PRAGMA wal_checkpoint(PASSIVE)");
        assert_eq!(
            sql_passive,
            vec![vec![
                crate::Value::from_i64(0),
                crate::Value::from_i64(0),
                crate::Value::from_i64(0),
            ]]
        );
        assert_eq!(unsettled(&storage), before);
        assert_eq!(*storage.db().last.lock(), seq_before);
        assert_eq!(std::fs::read(&data_path).unwrap(), data_before);

        let api_res = conn.checkpoint(truncate).unwrap();
        assert_eq!(
            (api_res.wal_max_frame, api_res.wal_total_backfilled),
            (0, 0)
        );
        assert_eq!(unsettled(&storage), before);
        assert_eq!(*storage.db().last.lock(), seq_before);
        assert_eq!(std::fs::read(&data_path).unwrap(), data_before);

        let passive = crate::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        let api_passive = conn.checkpoint(passive).unwrap();
        assert_eq!(
            (api_passive.wal_max_frame, api_passive.wal_total_backfilled),
            (0, 0)
        );
        assert_eq!(unsettled(&storage), before);
        assert_eq!(*storage.db().last.lock(), seq_before);
        assert_eq!(std::fs::read(&data_path).unwrap(), data_before);

        let mut contended = CheckpointStateMachine::new(
            conn.get_pager(),
            conn.mv_store().as_ref().unwrap().clone(),
            conn.clone(),
            true,
            conn.get_sync_mode(),
            crate::MAIN_DB_ID,
            truncate,
        );
        assert!(matches!(
            contended.step(&()).unwrap(),
            TransitionResult::Done(_)
        ));
        assert!(contended.was_skipped());

        loop {
            match first.step(&()).unwrap() {
                TransitionResult::Continue => {}
                TransitionResult::Io(io) => io.wait(leader.get_pager().io.as_ref()).unwrap(),
                TransitionResult::Done(_) => break,
            }
        }
        assert!(!first.was_skipped());

        // Uncontended zero-frame MVCC SQL checkpoint must still checkpoint pending versioned work.
        let sql_uncontended = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(
            sql_uncontended,
            vec![vec![
                crate::Value::from_i64(0),
                crate::Value::from_i64(0),
                crate::Value::from_i64(0),
            ]]
        );
        assert_eq!(*storage.db().last.lock(), seq_before + 1);
        assert_eq!(unsettled(&storage), (0, 0));
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..64, &wide)
        );

        // Uncontended zero-frame MVCC API checkpoint must also checkpoint pending versioned work.
        insert_rows(&conn, "t", 64..80, &wide);
        let pending = unsettled(&storage);
        assert!(pending.0 > 0 && pending.1 > 0, "{pending:?}");
        let api_uncontended = conn.checkpoint(truncate).unwrap();
        assert_eq!(
            (
                api_uncontended.wal_max_frame,
                api_uncontended.wal_total_backfilled
            ),
            (0, 0)
        );
        assert_eq!(*storage.db().last.lock(), seq_before + 2);
        assert_eq!(unsettled(&storage), (0, 0));
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..80, &wide)
        );
    }

    /// W3C-2c (rev-w3c2c-r3-codex P3), AC-NS.2.1: after a settled `TRUNCATE`, three idle
    /// `PRAGMA wal_checkpoint(PASSIVE)` calls must neither advance the durable versioned sequence
    /// nor rewrite the data file; after reading rows back into the pool, an idle `TRUNCATE` must
    /// still reclaim every clean page buffer without advancing the sequence; a subsequent `INSERT`
    /// followed by `PASSIVE` must checkpoint and advance the sequence; an idle `RESTART` after
    /// `PASSIVE` must reclaim clean frames without advancing the sequence; every row survives reopen.
    #[test]
    fn w3c2c_idle_checkpoints_skip_sync_while_truncate_still_reclaims_clean_pages() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("idle.db");
        let wide = "i".repeat(PAGE_SIZE / 8);
        let data_path = std::path::PathBuf::from(format!("{}-versioned/data", path.display()));
        {
            let (_db, conn) = open_versioned_file(&path, crate::OpenFlags::default());
            fill_rows(&conn, "t", 0..64, &wide);
            let storage = conn.versioned_storage().unwrap();
            let settled = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
            assert_eq!(settled[0][0], crate::Value::from_i64(0));
            assert_eq!(unsettled(&storage), (0, 0));

            let seq_settled = *storage.db().last.lock();
            let data_settled = std::fs::read(&data_path).unwrap();
            for pass in 1..=3 {
                let row = sql_rows(&conn, "PRAGMA wal_checkpoint(PASSIVE)");
                assert_eq!(row[0][0], crate::Value::from_i64(0), "pass {pass}");
                assert_eq!(
                    *storage.db().last.lock(),
                    seq_settled,
                    "idle PASSIVE pass {pass} advanced versioned sequence"
                );
                assert_eq!(
                    std::fs::read(&data_path).unwrap(),
                    data_settled,
                    "idle PASSIVE pass {pass} modified data file"
                );
                assert_eq!(unsettled(&storage), (0, 0));
            }

            // Read rows back into the pool, then verify idle TRUNCATE still reclaims without sync.
            assert_eq!(
                sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
                rows_of(0..64, &wide)
            );
            assert_eq!(storage.db().redo.logged(), 0);
            assert!(storage.meter().pool_pages > 0);
            let trunc = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
            assert_eq!(trunc[0][0], crate::Value::from_i64(0));
            assert_eq!(
                *storage.db().last.lock(),
                seq_settled,
                "idle TRUNCATE after reads advanced versioned sequence"
            );
            assert_eq!(std::fs::read(&data_path).unwrap(), data_settled);
            assert_eq!(
                storage.meter().pool_pages,
                0,
                "idle TRUNCATE after reads failed to reclaim clean frames"
            );

            // A subsequent write + PASSIVE must still checkpoint and advance the sequence.
            insert_rows(&conn, "t", 64..65, &wide);
            assert!(storage.db().redo.logged() > 0);
            let after_write = sql_rows(&conn, "PRAGMA wal_checkpoint(PASSIVE)");
            assert_eq!(after_write[0][0], crate::Value::from_i64(0));
            assert_eq!(*storage.db().last.lock(), seq_settled + 1);
            let data_after_write = std::fs::read(&data_path).unwrap();
            assert_ne!(data_after_write, data_settled);
            assert_eq!(storage.db().redo.logged(), 0);
            assert!(storage.meter().pool_pages > 0);

            // An idle RESTART after PASSIVE reclaims clean frames without advancing sequence.
            let restart = sql_rows(&conn, "PRAGMA wal_checkpoint(RESTART)");
            assert_eq!(restart[0][0], crate::Value::from_i64(0));
            assert_eq!(*storage.db().last.lock(), seq_settled + 1);
            assert_eq!(std::fs::read(&data_path).unwrap(), data_after_write);
            assert_eq!(storage.meter().pool_pages, 0);
        }
        let (_db, conn) = open_versioned_file(&path, crate::OpenFlags::default());
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..65, &wide)
        );
        assert_eq!(
            sql_rows(&conn, "PRAGMA integrity_check"),
            vec![vec![crate::Value::build_text("ok")]]
        );
    }

    struct AllDiskCounts {
        inner: Arc<Simulated>,
        writes: std::sync::atomic::AtomicU64,
        syncs: std::sync::atomic::AtomicU64,
        truncates: std::sync::atomic::AtomicU64,
    }

    impl AllDiskCounts {
        fn new(inner: Arc<Simulated>) -> Self {
            Self {
                inner,
                writes: std::sync::atomic::AtomicU64::new(0),
                syncs: std::sync::atomic::AtomicU64::new(0),
                truncates: std::sync::atomic::AtomicU64::new(0),
            }
        }

        fn counted(&self) -> (u64, u64, u64) {
            use std::sync::atomic::Ordering::Relaxed;
            (
                self.writes.load(Relaxed),
                self.syncs.load(Relaxed),
                self.truncates.load(Relaxed),
            )
        }
    }

    impl Disk for AllDiskCounts {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn reads_runs(&self) -> bool {
            self.inner.reads_runs()
        }
        fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
            self.inner.read_run(file, offset, bufs)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            self.writes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
            self.truncates
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.truncate(file, len)
        }
    }

    /// W3C-2c (rev-w3c2c-r3-codex P3), AC-NS.2.1: direct [`Database::checkpoint`] performs zero
    /// writes, syncs, or truncates across ALL files (journal, data, redo, spill) when clean
    /// (including after a clean reopen), yet still checkpoints when dirty pages exist without redo
    /// bytes (an aborted transaction, including retry after a memory refusal) or when trees are
    /// made, ordered, or dropped, and every committed state survives a power cut.
    #[test]
    fn w3c2c_idle_checkpoint_writes_zero_disk_ops_but_flushes_dirty_pages_and_tree_changes() {
        let sim = Arc::new(Simulated::new(41, 1).unwrap());
        let disk = Arc::new(AllDiskCounts::new(sim.clone()));
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"k1", b"v1").unwrap();
        db.commit(t, &mut d, db.lane(), true).unwrap();
        db.checkpoint().unwrap();

        let seq_clean = *db.last.lock();
        let counts_clean = disk.counted();
        db.checkpoint().unwrap();
        db.checkpoint().unwrap();
        assert_eq!(*db.last.lock(), seq_clean);
        assert_eq!(disk.counted(), counts_clean);

        // An aborted write dirties pages while leaving redo.logged() == 0; even after a memory
        // refusal advances epoch without settling, the retry must still checkpoint and settle it.
        let mut aborted = db.begin().unwrap();
        db.put(&mut d, &mut aborted, 0, b"k2", b"aborted").unwrap();
        db.abort(aborted, &mut d).unwrap();
        assert_eq!(db.redo.logged(), 0);
        db.v.pool.refuse_next_copy();
        assert!(matches!(db.checkpoint(), Err(LimboError::MemoryBudget(_))));
        assert_eq!(*db.last.lock(), seq_clean);
        db.checkpoint().unwrap();
        assert_eq!(*db.last.lock(), seq_clean + 1);
        let after_abort = disk.counted();
        assert!(
            after_abort.0 > counts_clean.0
                && after_abort.1 > counts_clean.1
                && after_abort.2 > counts_clean.2
        );
        db.v.pool.reclaim().unwrap();
        db.v.pool.reclaim().unwrap();
        assert_eq!(db.v.pool.held().pages, 0);
        db.checkpoint().unwrap();
        assert_eq!(*db.last.lock(), seq_clean + 1);
        assert_eq!(disk.counted(), after_abort);

        // Tree creation, order recording, and drop must each trigger a checkpoint.
        let seq_before_tree = *db.last.lock();
        let extra = db.make_tree(&mut d, cmp()).unwrap();
        db.checkpoint().unwrap();
        assert_eq!(*db.last.lock(), seq_before_tree + 1);
        db.order_tree(&mut d, extra, b"asc".to_vec()).unwrap();
        assert!(!db.v.pool.has_unsettled());
        assert!(db.redo.logged() > 0);
        db.checkpoint().unwrap();
        assert_eq!(*db.last.lock(), seq_before_tree + 2);
        db.drop_tree(&mut d, extra).unwrap();
        assert!(!db.v.pool.has_unsettled());
        assert!(db.redo.logged() > 0);
        db.checkpoint().unwrap();
        assert_eq!(*db.last.lock(), seq_before_tree + 3);

        drop(db);
        sim.power_cut().unwrap();
        let reopened_disk = Arc::new(AllDiskCounts::new(sim));
        let reopened = Database::open(reopened_disk.clone(), 2_000, 1, cmp).unwrap();
        let want: BTreeMap<_, _> = [(b"k1".to_vec(), b"v1".to_vec())].into_iter().collect();
        assert_eq!(rows(&reopened), want);
        assert!(reopened.v.tree(extra).is_err());
        let reopened_seq = *reopened.last.lock();
        let reopened_counts = reopened_disk.counted();
        reopened.checkpoint().unwrap();
        assert_eq!(*reopened.last.lock(), reopened_seq);
        assert_eq!(reopened_disk.counted(), reopened_counts);
    }

    /// W3C-2c R6 (rev-w3c2c-r5-codex P2), AC-NS.2.1, AC-NS.2.5: direct [`Versioned`] catalog and
    /// commit mutations on `db.v` (`drop_tree`, `make_tree`, `remake_tree`, `commit` after an
    /// open-transaction checkpoint) must never be skipped by [`Database::checkpoint`], even when
    /// `redo.logged() == 0 && !pool.has_unsettled()`, and must retry after a `MemoryBudget`
    /// refusal; every persisted state survives a power cut while an immediately following idle
    /// checkpoint writes zero disk operations.
    #[test]
    fn w3c2c_direct_versioned_catalog_changes_are_persisted_across_refusal_and_power_cut() {
        let sim = Arc::new(Simulated::new(19, 1).unwrap());
        let disk = Arc::new(AllDiskCounts::new(sim.clone()));
        let mut d = Descender::new();

        // 1. Direct db.v.drop_tree(tree) after a settled checkpoint must persist across power cut,
        //    and a second idle checkpoint immediately afterward must perform zero disk ops.
        let dropped_a;
        {
            let db = Database::open(disk.clone(), 8, 1, cmp).unwrap();
            dropped_a = db.make_tree(&mut d, cmp()).unwrap();
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, dropped_a, b"key", b"row in dropped tree")
                .unwrap();
            db.commit(tx, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap();
            assert_eq!(db.redo.logged(), 0);
            assert!(!db.v.pool.has_unsettled());

            let seq_before = *db.last.lock();
            let counts_before = disk.counted();
            db.v.drop_tree(dropped_a).unwrap();
            assert!(db.v.tree(dropped_a).is_err());
            assert_eq!(db.redo.logged(), 0);
            assert!(!db.v.pool.has_unsettled());

            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before + 1);
            let counts_after = disk.counted();
            assert!(counts_after.0 > counts_before.0 && counts_after.1 > counts_before.1);

            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before + 1);
            assert_eq!(disk.counted(), counts_after);
        }
        sim.power_cut().unwrap();

        // 2. Reopen sees dropped_a gone; idle reopen checkpoint does 0 disk ops; then test
        //    db.v.drop_tree with a refused checkpoint (MemoryBudget) retrying cleanly, plus
        //    direct db.v.make_tree and db.v.remake_tree.
        let dropped_b;
        let direct_made;
        let direct_remade;
        {
            let disk = Arc::new(AllDiskCounts::new(sim.clone()));
            let db = Database::open(disk.clone(), 8, 1, cmp).unwrap();
            assert!(
                db.v.tree(dropped_a).is_err(),
                "checkpoint acknowledged a direct db.v.drop_tree that was lost on reopen"
            );
            let snap = db.snapshot().unwrap();
            assert!(db.get(&mut d, &snap, dropped_a, b"key").is_err());
            db.close_snapshot(snap);

            let reopen_seq = *db.last.lock();
            let reopen_counts = disk.counted();
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), reopen_seq);
            assert_eq!(disk.counted(), reopen_counts);

            dropped_b = db.make_tree(&mut d, cmp()).unwrap();
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, dropped_b, b"k", b"v").unwrap();
            db.commit(tx, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap();
            let seq_before_refusal = *db.last.lock();
            db.v.drop_tree(dropped_b).unwrap();
            assert_eq!(db.redo.logged(), 0);
            assert!(!db.v.pool.has_unsettled());

            db.v.pool.refuse_next_copy();
            assert!(matches!(db.checkpoint(), Err(LimboError::MemoryBudget(_))));
            assert_eq!(*db.last.lock(), seq_before_refusal);

            let counts_before_retry = disk.counted();
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before_refusal + 1);
            let counts_after_retry = disk.counted();
            assert!(
                counts_after_retry.0 > counts_before_retry.0
                    && counts_after_retry.1 > counts_before_retry.1
            );
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before_refusal + 1);
            assert_eq!(disk.counted(), counts_after_retry);

            direct_made = db.v.make_tree(cmp()).unwrap();
            direct_remade = direct_made + 2;
            db.v.remake_tree(direct_remade, cmp()).unwrap();
            let seq_before_make = *db.last.lock();
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before_make + 1);
            let counts_after_make = disk.counted();
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before_make + 1);
            assert_eq!(disk.counted(), counts_after_make);

            // 3. Open txn checkpointed (correction written) then committed directly via
            //    db.v.commit (no redo log, no page write): next checkpoint must persist it.
            let mut open_tx = db.begin().unwrap();
            db.put(&mut d, &mut open_tx, 0, b"direct-commit", b"kept")
                .unwrap();
            db.checkpoint().unwrap();
            assert_eq!(db.redo.logged(), 0);
            assert!(!db.v.pool.has_unsettled());
            let seq_before_commit = *db.last.lock();
            db.v.commit(open_tx, &mut d).unwrap();
            assert_eq!(db.redo.logged(), 0);
            assert!(!db.v.pool.has_unsettled());
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before_commit + 1);
            let counts_after_commit = disk.counted();
            db.checkpoint().unwrap();
            assert_eq!(*db.last.lock(), seq_before_commit + 1);
            assert_eq!(disk.counted(), counts_after_commit);
        }
        sim.power_cut().unwrap();

        let final_disk = Arc::new(AllDiskCounts::new(sim));
        let reopened = Database::open(final_disk.clone(), 8, 1, cmp).unwrap();
        assert!(reopened.v.tree(dropped_a).is_err());
        assert!(reopened.v.tree(dropped_b).is_err());
        assert!(reopened.v.tree(direct_made).is_ok());
        assert!(reopened.v.tree(direct_made + 1).is_err());
        assert!(reopened.v.tree(direct_remade).is_ok());
        let snap = reopened.snapshot().unwrap();
        assert_eq!(
            reopened.get(&mut d, &snap, 0, b"direct-commit").unwrap(),
            Some(b"kept".to_vec())
        );
        reopened.close_snapshot(snap);
        // Reopen leaves live-only pages clean (no tombstones to drop), so an immediate idle
        // checkpoint writes zero disk ops.
        assert!(!reopened.v.pool.has_unsettled());
        let final_seq = *reopened.last.lock();
        let settled_counts = final_disk.counted();
        reopened.checkpoint().unwrap();
        assert_eq!(*reopened.last.lock(), final_seq);
        assert_eq!(final_disk.counted(), settled_counts);
    }

    /// W3C-2c (rev-w3c2c-agy P3), AC-NS.2.1, CLAUDE.md §3: rows committed on a versioned
    /// connection, then `BEGIN` and `PRAGMA wal_checkpoint(TRUNCATE)` in the transaction. Expect:
    /// the pragma refused (`TableLocked`), the redo log and the page buffers as they were, the
    /// transaction still open.
    #[test]
    fn w3c2c_wal_checkpoint_inside_a_transaction_is_refused_and_checkpoints_nothing() {
        let (_db, conn) = versioned_rows(48, &"x".repeat(PAGE_SIZE / 8));
        let storage = conn.versioned_storage().unwrap();
        conn.execute("BEGIN").unwrap();
        let before = unsettled(&storage);
        assert!(before.0 > 0 && before.1 > 0, "{before:?}");
        match try_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)") {
            Err(LimboError::TableLocked) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(unsettled(&storage), before);
        assert!(!conn.get_auto_commit());
        conn.execute("ROLLBACK").unwrap();
    }

    /// W3C-2c (rev-w3c2c-agy P3), AC-NS.2.1: rows committed on a versioned connection, then
    /// `PRAGMA wal_checkpoint(FULL)`. Expect: not busy; the redo log cut to nothing and every page
    /// buffer kept (only a `RESTART` or `TRUNCATE` lets clean pages go); the rows as committed.
    #[test]
    fn w3c2c_wal_checkpoint_full_cuts_the_redo_log_and_keeps_the_pages() {
        let wide = "z".repeat(PAGE_SIZE / 8);
        let (_db, conn) = versioned_rows(64, &wide);
        let storage = conn.versioned_storage().unwrap();
        let (logged, held) = unsettled(&storage);
        assert!(logged > 0 && held > 0, "{logged} {held}");
        let got = sql_rows(&conn, "PRAGMA wal_checkpoint(FULL)");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0][0], crate::Value::from_i64(0));
        assert_eq!(unsettled(&storage), (0, held));
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..64, &wide)
        );
    }

    /// W3C-2c (rev-w3c2c-agy P3), AC-NS.2.1: a file database on the versioned storage with a file
    /// attached as `aux` (its trees on a versioned storage of its own) and a temporary table, rows
    /// committed in `main` and `aux`; then `PRAGMA temp.wal_checkpoint(TRUNCATE)`, then
    /// `PRAGMA aux.wal_checkpoint(TRUNCATE)`. Expect: the first leaves both storages' redo logs
    /// and page buffers as they were; the second cuts `aux`'s redo log to nothing and lets its
    /// pages go, `main`'s as they were; every row as committed.
    #[test]
    fn w3c2c_wal_checkpoint_of_temp_or_an_attached_database_checkpoints_only_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) =
            open_versioned_file(&dir.path().join("main.db"), crate::OpenFlags::default());
        let aux_path = dir.path().join("aux.db");
        conn.execute(format!("ATTACH '{}' AS aux", aux_path.to_str().unwrap()))
            .unwrap();
        let wide = "w".repeat(PAGE_SIZE / 8);
        fill_rows(&conn, "t", 0..48, &wide);
        fill_rows(&conn, "aux.u", 100..148, &wide);
        conn.execute("CREATE TEMP TABLE tt (x)").unwrap();
        conn.execute("INSERT INTO tt VALUES (1)").unwrap();
        let aux_index = sql_rows(&conn, "PRAGMA database_list")
            .into_iter()
            .find(|row| row[1] == crate::Value::build_text("aux"))
            .and_then(|row| row[0].as_int())
            .unwrap();
        let main = conn.versioned_storage().unwrap();
        let aux = conn
            .versioned_for(usize::try_from(aux_index).unwrap())
            .unwrap()
            .storage()
            .clone();
        let (main_before, aux_before) = (unsettled(&main), unsettled(&aux));
        assert!(main_before.0 > 0 && main_before.1 > 0, "{main_before:?}");
        assert!(aux_before.0 > 0 && aux_before.1 > 0, "{aux_before:?}");
        sql_rows(&conn, "PRAGMA temp.wal_checkpoint(TRUNCATE)");
        assert_eq!(unsettled(&main), main_before);
        assert_eq!(unsettled(&aux), aux_before);
        let got = sql_rows(&conn, "PRAGMA aux.wal_checkpoint(TRUNCATE)");
        assert_eq!(got[0][0], crate::Value::from_i64(0));
        assert_eq!(unsettled(&aux), (0, 0));
        assert_eq!(unsettled(&main), main_before);
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..48, &wide)
        );
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM aux.u ORDER BY id"),
            rows_of(100..148, &wide)
        );
    }

    /// W3C-2c (rev-w3c2c-agy P2), AC-NS.2.1, CLAUDE.md §3: a file database on the versioned
    /// storage with rows committed and its redo log not yet checkpointed, its files copied as a
    /// crash leaves them, the copy opened read-only on the versioned storage and its rows read;
    /// then `PRAGMA wal_checkpoint(TRUNCATE)` and [`crate::Connection::checkpoint`] on it.
    /// Expect: the pragma's row the pager's for a read-only database, busy (`1, -1, -1`); the
    /// API's checkpoint refused (`ReadOnly`); neither changes a byte of the storage's files, nor
    /// its redo log or page buffers; the rows as committed.
    #[test]
    fn w3c2c_a_read_only_database_checkpoints_nothing_of_its_versioned_storage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ro.db");
        let copy = dir.path().join("ro-copy.db");
        let wide = "r".repeat(PAGE_SIZE / 8);
        {
            let (_db, conn) = open_versioned_file(&path, crate::OpenFlags::default());
            conn.versioned_storage()
                .unwrap()
                .db()
                .stop_background_checkpoint();
            fill_rows(&conn, "t", 0..64, &wide);
            let (logged, _) = unsettled(&conn.versioned_storage().unwrap());
            assert!(logged > 0);
            std::fs::copy(&path, &copy).unwrap();
            let wal = std::path::PathBuf::from(format!("{}-wal", path.display()));
            if wal.exists() {
                std::fs::copy(&wal, format!("{}-wal", copy.display())).unwrap();
            }
            let to = std::path::PathBuf::from(format!("{}-versioned", copy.display()));
            std::fs::create_dir_all(&to).unwrap();
            for (from, _) in versioned_files(&path) {
                std::fs::copy(&from, to.join(from.file_name().unwrap())).unwrap();
            }
        }
        let (_db, conn) = open_versioned_file(&copy, crate::OpenFlags::ReadOnly);
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..64, &wide)
        );
        let storage = conn.versioned_storage().unwrap();
        let before = unsettled(&storage);
        assert!(before.0 > 0 && before.1 > 0, "{before:?}");
        let files = versioned_files(&copy);
        let busy = [1, -1, -1].map(crate::Value::from_i64).to_vec();
        assert_eq!(
            sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)"),
            vec![busy]
        );
        assert!(
            versioned_files(&copy) == files,
            "the pragma wrote the versioned files"
        );
        assert_eq!(unsettled(&storage), before);
        match conn.checkpoint(crate::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        }) {
            Err(LimboError::ReadOnly) => {}
            other => panic!("{other:?}"),
        }
        assert!(
            versioned_files(&copy) == files,
            "the API wrote the versioned files"
        );
        assert_eq!(unsettled(&storage), before);
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..64, &wide)
        );
    }

    /// W3C-2c (rev-w3c2c-agy P3), AC-NS.2.1, CLAUDE.md §3: a file database on the versioned
    /// storage, rows committed, `PRAGMA wal_checkpoint(TRUNCATE)`, more rows committed, the
    /// database closed and opened again. Expect: the pragma not busy, the redo log cut to nothing
    /// and the page buffers let go; after the reopen every row committed before and after the
    /// checkpoint as committed, and the database checks whole.
    #[test]
    fn w3c2c_rows_committed_around_a_truncating_checkpoint_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ckpt.db");
        let wide = "c".repeat(PAGE_SIZE / 8);
        {
            let (_db, conn) = open_versioned_file(&path, crate::OpenFlags::default());
            fill_rows(&conn, "t", 0..64, &wide);
            let got = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
            assert_eq!(got[0][0], crate::Value::from_i64(0));
            assert_eq!(unsettled(&conn.versioned_storage().unwrap()), (0, 0));
            insert_rows(&conn, "t", 64..80, &wide);
        }
        let (_db, conn) = open_versioned_file(&path, crate::OpenFlags::default());
        assert_eq!(
            sql_rows(&conn, "SELECT id, length(s) FROM t ORDER BY id"),
            rows_of(0..80, &wide)
        );
        assert_eq!(
            sql_rows(&conn, "PRAGMA integrity_check"),
            vec![vec![crate::Value::build_text("ok")]]
        );
    }

    /// W3C-2c, AC-NS.2.1, CLAUDE.md §2: rows committed on a connection whose B-trees are on the
    /// versioned storage, then `PRAGMA wal_checkpoint(TRUNCATE)`, as the bench's settle runs it.
    /// Expect: the pragma's one row, not busy; the redo log cut to nothing and no page left dirty;
    /// every page buffer let go (no statement latches one); then every row read back as committed,
    /// its pages read in again from the data file.
    #[test]
    fn w3c2c_wal_checkpoint_truncate_checkpoints_the_versioned_storage_and_lets_its_clean_pages_go()
    {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.versioned_storage()
            .unwrap()
            .db()
            .stop_background_checkpoint();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)")
            .unwrap();
        let wide = "x".repeat(PAGE_SIZE / 8);
        let n = 64i64;
        for i in 0..n {
            conn.execute(format!("INSERT INTO t VALUES ({i}, '{wide}')"))
                .unwrap();
        }
        let storage = conn.versioned_storage().unwrap();
        let vdb = storage.db();
        assert!(vdb.redo.logged() > 0);
        assert!(vdb.v.pool.held().pages > 0);
        let got = sql_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0][0], crate::Value::from_i64(0));
        assert_eq!(vdb.redo.logged(), 0);
        assert_eq!(vdb.v.pool.held().pages, 0);
        let count = sql_rows(&conn, "SELECT count(*), sum(length(s)) FROM t");
        let width = i64::try_from(wide.len()).unwrap();
        assert_eq!(
            count,
            vec![vec![
                crate::Value::from_i64(n),
                crate::Value::from_i64(n * width)
            ]]
        );
    }

    /// W3C-2c, AC-NS.2.1, CLAUDE.md §2: rows committed on a versioned connection, then the API's
    /// checkpoint ([`crate::Connection::checkpoint`]), `PASSIVE` and then `TRUNCATE`. Expect:
    /// after `PASSIVE` the redo log cut to nothing and the pages kept; after `TRUNCATE` every page
    /// buffer let go; then the rows read back as committed.
    #[test]
    fn w3c2c_connection_checkpoint_checkpoints_the_versioned_storage() {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.versioned_storage()
            .unwrap()
            .db()
            .stop_background_checkpoint();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)")
            .unwrap();
        let wide = "y".repeat(PAGE_SIZE / 8);
        let n = 64i64;
        for i in 0..n {
            conn.execute(format!("INSERT INTO t VALUES ({i}, '{wide}')"))
                .unwrap();
        }
        let storage = conn.versioned_storage().unwrap();
        let vdb = storage.db();
        assert!(vdb.redo.logged() > 0);
        let held = vdb.v.pool.held().pages;
        assert!(held > 0);
        conn.checkpoint(crate::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })
        .unwrap();
        assert_eq!(vdb.redo.logged(), 0);
        assert_eq!(vdb.v.pool.held().pages, held);
        conn.checkpoint(crate::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
        assert_eq!(vdb.v.pool.held().pages, 0);
        let width = i64::try_from(wide.len()).unwrap();
        assert_eq!(
            sql_rows(&conn, "SELECT count(*), sum(length(s)) FROM t"),
            vec![vec![
                crate::Value::from_i64(n),
                crate::Value::from_i64(n * width)
            ]]
        );
    }

    fn cmp() -> Comparator {
        Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
    }

    fn rows(db: &Database) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        let all = db.scan(&mut d, &snap, 0, None, usize::MAX).unwrap();
        db.close_snapshot(snap);
        all.into_iter().collect()
    }

    /// Do: commit rows durably, checkpoint, commit more, reopen on the same disk; then cut the
    /// power after unsynced commits and reopen. Expect: every durable commit's rows after each
    /// reopen; an unsynced commit's rows, if the power cut kept its record whole, else none of
    /// them (T-T1.3.1).
    #[test]
    fn durable_commits_survive_a_reopen_and_a_power_cut() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            for round in 0..3u8 {
                let mut t = db.begin().unwrap();
                for k in 0..50u8 {
                    db.put(&mut d, &mut t, 0, &[k], &[round]).unwrap();
                    want.insert(vec![k], vec![round]);
                }
                db.commit(t, &mut d, db.lane(), true).unwrap();
                if round == 1 {
                    db.checkpoint().unwrap();
                }
            }
        }
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"late", b"x").unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let got = rows(&db);
        let mut with_late = want.clone();
        with_late.insert(b"late".to_vec(), b"x".to_vec());
        assert!(got == want || got == with_late, "{} rows", got.len());
    }

    /// T-T1.3.1, AUDIT 2.4. Publish a buffered write on each of two lanes after a reader
    /// takes its snapshot. Neither row is visible to the reader. Its finish must make both durable.
    #[test]
    fn audit_review_unwritten_commit_flushes_the_prefix_at_finish() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let reader = db.begin().unwrap();
        let lanes = [db.lane(), db.lane()];
        assert_ne!(lanes[0], lanes[1]);
        let writes = [(b"a", b"first".as_slice()), (b"b", b"second".as_slice())];
        for ((key, value), lane) in writes.into_iter().zip(lanes) {
            let mut writer = db.begin().unwrap();
            db.put(&mut d, &mut writer, 0, key, value).unwrap();
            db.commit(writer, &mut d, lane, false).unwrap();
            assert_eq!(db.get(&mut d, &reader.snapshot(), 0, key).unwrap(), None);
        }
        assert_eq!(db.log_counters().records, 0);
        assert!(db.end_unwritten(reader).unwrap().is_none());
        let flushed = db.log_counters().records;
        drop(db);
        disk.power_cut().unwrap();
        let reopened = Database::open(disk, 2_000, 1, cmp).unwrap();
        let recovered = rows(&reopened);
        for (key, value) in writes {
            assert_eq!(
                recovered.get(key.as_slice()).map(Vec::as_slice),
                Some(value)
            );
        }
        assert_eq!(flushed, 2, "only the writers logged records");
    }

    fn row_key(i: usize) -> Vec<u8> {
        u32::try_from(i).unwrap().to_be_bytes().to_vec()
    }

    /// W3C-2a, `AC-NS.2.1`: do commit 2,000 rows, checkpoint, then reclaim twice (the first pass
    /// clears the bits the writes set). Expect: the pages the checkpoint wrote are clean, so the
    /// second pass lets every page buffer go; every row reads back, its pages read in again from
    /// the data file and checked; after a power cut the reopened database holds every row.
    #[test]
    fn w3c2a_a_checkpoint_leaves_its_pages_clean_for_reclaim_to_let_go() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut want = BTreeMap::new();
        let mut t = db.begin().unwrap();
        for i in 0..2_000 {
            db.put(&mut d, &mut t, 0, &row_key(i), &[7u8; 64]).unwrap();
            want.insert(row_key(i), vec![7u8; 64]);
        }
        db.commit(t, &mut d, db.lane(), true).unwrap();
        db.checkpoint().unwrap();
        let before = db.v.pool.held().pages;
        assert!(before > 0);
        db.v.pool.reclaim().unwrap();
        db.v.pool.reclaim().unwrap();
        assert_eq!(db.v.pool.held().pages, 0, "of {before} bytes of pages");
        let misses = db.v.pool.counts().misses;
        assert_eq!(rows(&db), want);
        assert!(db.v.pool.counts().misses > misses);
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// W3C-2a, CLAUDE.md §2: do commit 100 rows, then update them one a commit, durably, 30
    /// times over (3,000 commits, the data file's size unchanged), measuring the redo files on
    /// disk after each. Expect: the commits checkpoint by themselves, so the redo log never
    /// holds as many bytes as the data file; after a power cut every row reads as last updated.
    #[test]
    fn w3c2a_commits_checkpoint_before_the_redo_log_outgrows_the_data_file() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();
        let mut want = BTreeMap::new();
        let mut most_log = 0u64;
        for round in 0u8..=30 {
            for i in 0..100 {
                let mut t = db.begin().unwrap();
                db.put(&mut d, &mut t, 0, &row_key(i), &[round; 64])
                    .unwrap();
                db.commit(t, &mut d, lane, true).unwrap();
                want.insert(row_key(i), vec![round; 64]);
                let log: u64 = (0..2)
                    .map(|turn| disk.len(File::Redo { lane: 0, turn }).unwrap())
                    .sum();
                let data = disk.len(File::Data).unwrap();
                assert!(
                    log < data,
                    "round {round} row {i}: {log} log bytes, {data} data"
                );
                most_log = most_log.max(log);
            }
        }
        assert!(most_log > 0);
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// AC-G8.2.1, decision 10: commits collect the versions no snapshot sees. Do: with a reader's
    /// snapshot open, commit 200 rows; close the reader, then commit as many new rows as the
    /// rows with versions plus the heads' shards a collection visits. Expect: while the reader is
    /// open it sees none of the rows and all 200 keep their versions; after the last commit no
    /// row has versions, every row reads as committed, and the commits ran two collections, none
    /// refused.
    #[test]
    fn g8_2_commits_collect_the_versions_no_snapshot_sees() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut want = BTreeMap::new();
        let reader = db.snapshot().unwrap();
        let mut t = db.begin().unwrap();
        for i in 0..200 {
            db.put(&mut d, &mut t, 0, &row_key(i), b"first").unwrap();
            want.insert(row_key(i), b"first".to_vec());
        }
        db.commit(t, &mut d, db.lane(), true).unwrap();
        assert!(db
            .scan(&mut d, &reader, 0, None, usize::MAX)
            .unwrap()
            .is_empty());
        assert_eq!(db.v.versioned_rows(), 200);
        db.close_snapshot(reader);

        let more = db.v.versioned_rows() + db.v.head_shards();
        let mut t = db.begin().unwrap();
        for i in 200..200 + more {
            db.put(&mut d, &mut t, 0, &row_key(i), b"second").unwrap();
            want.insert(row_key(i), b"second".to_vec());
        }
        db.commit(t, &mut d, db.lane(), true).unwrap();
        assert_eq!(db.v.versioned_rows(), 0);
        assert_eq!(rows(&db), want);
        assert_eq!(
            db.collections(),
            Collections {
                runs: 2,
                refused: 0
            }
        );
    }

    /// The rows of tree `tree`, as a snapshot begun now sees them.
    fn tree_rows(db: &Database, tree: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        let all = db.scan(&mut d, &snap, tree, None, usize::MAX).unwrap();
        db.close_snapshot(snap);
        all.into_iter().collect()
    }

    /// AC-NS.2.1 (lane g7s2-18): what commits with a transaction's rows (the pager's header)
    /// commits in [`Database::commit_with`]'s callback, after the storage's verdict. Do: commit a
    /// writer begun before a change of the catalog (tree 1), so the storage refuses it
    /// (`SchemaConflict`); then commit one whose callback fails; then one whose callback succeeds.
    /// Expect: the refused one's callback never run and its row nowhere; the failed callback's
    /// transaction rolled back, its row nowhere and the next commit standing; the last one's
    /// callback run once and its row there.
    #[test]
    fn ac_ns_2_1_commit_with_runs_after_the_verdict_and_its_failure_rolls_back() {
        let disk = Arc::new(Simulated::new(11, 1).unwrap());
        let db = Database::open(disk, 2_000, 2, cmp).unwrap();
        db.v.keep_catalog(1);
        let mut d = Descender::new();
        let mut early = db.begin().unwrap();
        db.put(&mut d, &mut early, 0, b"early", b"1").unwrap();
        let mut schema = db.begin().unwrap();
        db.put(&mut d, &mut schema, 1, b"index", b"1").unwrap();
        db.commit(schema, &mut d, db.lane(), true).unwrap();
        let mut ran = 0;
        let refused = db.commit_with(early, &mut d, db.lane(), true, || {
            ran += 1;
            Ok(())
        });
        assert!(
            matches!(refused, Err(LimboError::SchemaConflict)),
            "the writer begun before the catalog's change: {refused:?}"
        );
        assert_eq!(ran, 0, "the callback ran for a refused commit");
        assert!(tree_rows(&db, 0).is_empty());

        let mut failing = db.begin().unwrap();
        db.put(&mut d, &mut failing, 0, b"failing", b"1").unwrap();
        let failed = db.commit_with(failing, &mut d, db.lane(), true, || {
            Err(LimboError::InternalError(
                "the pager's commit failed".into(),
            ))
        });
        assert!(
            failed.is_err(),
            "a commit whose callback failed: {failed:?}"
        );
        assert!(tree_rows(&db, 0).is_empty());

        let mut last = db.begin().unwrap();
        db.put(&mut d, &mut last, 0, b"failing", b"2").unwrap();
        db.commit_with(last, &mut d, db.lane(), true, || {
            ran += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(ran, 1);
        let want: BTreeMap<_, _> = [(b"failing".to_vec(), b"2".to_vec())].into_iter().collect();
        assert_eq!(tree_rows(&db, 0), want);
    }

    /// AC-NS.2.1 (lane g7s2-19): a writer's limit is the newest commit published as its pager's
    /// read began (`Txn::schema_seen_by`), not its snapshot's start. Do: read the newest commit,
    /// commit a change of the catalog (tree 1), then begin two writers of tree 0, after it: one
    /// limited to the commit read before the change, one not. Expect: the limited one refused
    /// (`SchemaConflict`), its row nowhere; the other's commit standing.
    #[test]
    fn ac_ns_2_1_a_writer_limited_before_a_catalog_change_is_refused_though_begun_after() {
        let disk = Arc::new(Simulated::new(12, 1).unwrap());
        let db = Database::open(disk, 2_000, 2, cmp).unwrap();
        db.v.keep_catalog(1);
        let mut d = Descender::new();
        let seen = db.v.clock.published();
        let mut schema = db.begin().unwrap();
        db.put(&mut d, &mut schema, 1, b"index", b"1").unwrap();
        db.commit(schema, &mut d, db.lane(), true).unwrap();
        let mut limited = db.begin().unwrap();
        limited.schema_seen_by(seen);
        db.put(&mut d, &mut limited, 0, b"limited", b"1").unwrap();
        let refused = db.commit(limited, &mut d, db.lane(), true);
        assert!(
            matches!(refused, Err(LimboError::SchemaConflict)),
            "the writer checked before the catalog's change: {refused:?}"
        );
        assert!(tree_rows(&db, 0).is_empty());
        let mut after = db.begin().unwrap();
        db.put(&mut d, &mut after, 0, b"after", b"1").unwrap();
        db.commit(after, &mut d, db.lane(), true).unwrap();
        let want: BTreeMap<_, _> = [(b"after".to_vec(), b"1".to_vec())].into_iter().collect();
        assert_eq!(tree_rows(&db, 0), want);
    }

    /// Do: a transaction left open across a checkpoint, then committed after it; another open
    /// across one and rolled back; reopen. Expect: the committed one's rows, not the rolled-back
    /// one's: the checkpoint's list put them back to their versions as of its timestamp and the
    /// redo log replayed the commit after it (T-T1.3.1).
    #[test]
    fn a_checkpoint_mid_transaction_keeps_only_what_commits() {
        let disk = Arc::new(Simulated::new(9, 1).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut base = db.begin().unwrap();
        db.put(&mut d, &mut base, 0, b"a", b"0").unwrap();
        db.put(&mut d, &mut base, 0, b"b", b"0").unwrap();
        db.commit(base, &mut d, db.lane(), true).unwrap();
        let mut kept = db.begin().unwrap();
        db.put(&mut d, &mut kept, 0, b"a", b"1").unwrap();
        let mut lost = db.begin().unwrap();
        db.put(&mut d, &mut lost, 0, b"b", b"9").unwrap();
        db.put(&mut d, &mut lost, 0, b"c", b"9").unwrap();
        db.checkpoint().unwrap();
        db.commit(kept, &mut d, db.lane(), true).unwrap();
        db.abort(lost, &mut d).unwrap();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let want: BTreeMap<_, _> = [
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"0".to_vec()),
        ]
        .into_iter()
        .collect();
        assert_eq!(rows(&db), want);
    }

    /// Do: commit rows and checkpoint, twice; write the header again as one written before AUDIT
    /// 7.5's order and zeros over the page the second checkpoint wrote, as a power cut under that
    /// order could leave the file (its header kept, its page not); reopen. Expect: the rows as last
    /// committed: recovery writes the newest journal's pages again (T-T1.3.1).
    #[test]
    fn a_checkpoint_whose_header_outlived_its_pages_is_finished_from_its_journal() {
        let disk = Arc::new(Simulated::new(11, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            for round in 0..2u8 {
                let mut t = db.begin().unwrap();
                for k in 0..40u8 {
                    db.put(&mut d, &mut t, 0, &[k], &[round]).unwrap();
                    want.insert(vec![k], vec![round]);
                }
                db.commit(t, &mut d, db.lane(), true).unwrap();
                db.checkpoint().unwrap();
            }
            assert_eq!(
                db.v.pool.allocated(),
                2,
                "the rows fit the root leaf; page 2 is the overflow tree's root"
            );
        }
        write_unordered_header(&*disk);
        disk.write_at(File::Data, page_offset(1).unwrap(), &[0u8; PAGE_SIZE])
            .unwrap();
        disk.sync(File::Data).unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// Writes `disk`'s header again as one written before AUDIT 7.5's order: its stamp alone.
    fn write_unordered_header(disk: &dyn Disk) {
        let mut first = vec![0u8; PAGE_SIZE];
        disk.read_at(File::Data, 0, &mut first).unwrap();
        let header = unseal(HEADER_MAGIC, &first)
            .and_then(Header::decode)
            .unwrap();
        assert!(header.pages_flushed);
        let mut body = Vec::new();
        header.stamp.encode(&mut body).unwrap();
        let mut page = seal(HEADER_MAGIC, &body).unwrap();
        page.resize(PAGE_SIZE, 0);
        disk.write_at(File::Data, 0, &page).unwrap();
        disk.sync(File::Data).unwrap();
    }

    /// T-T1.3.1, AUDIT 7.5. An old checkpoint can use the whole header page for its
    /// roots. Recover its committed row, checkpoint it again and recover after a power cut.
    #[test]
    fn review_a_full_legacy_header_can_reopen_and_checkpoint() {
        let disk = Arc::new(Simulated::new(11, 1).unwrap());
        let mut d = Descender::new();
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"row", b"kept").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        let mut first = vec![0; PAGE_SIZE];
        disk.read_at(File::Data, 0, &mut first).unwrap();
        let mut stamp = Header::decode(unseal(HEADER_MAGIC, &first).unwrap())
            .unwrap()
            .stamp;
        let mut body = Vec::new();
        stamp.encode(&mut body).unwrap();
        let room = PAGE_SIZE - seal(HEADER_MAGIC, &body).unwrap().len();
        for _ in 0..room / size_of::<u64>() {
            db.make_tree(&mut d, cmp()).unwrap();
        }
        stamp.seq += 1;
        stamp.ts = db.newest();
        stamp.roots = db.v.roots();
        stamp.allocated = db.v.pool.allocated();
        let epoch = db.v.pool.begin_copy().unwrap();
        Journal::write(
            &*disk,
            &stamp,
            &db.v.corrections(stamp.ts).unwrap(),
            false,
            CommitMeta::default(),
            |each| db.v.pool.copy_owed(epoch, stamp.allocated, each),
        )
        .unwrap();
        body.clear();
        stamp.encode(&mut body).unwrap();
        let legacy = seal(HEADER_MAGIC, &body).unwrap();
        assert_eq!(legacy.len(), PAGE_SIZE);
        // The old writer could persist the header before its checkpoint's journaled pages.
        disk.write_at(File::Data, 0, &legacy).unwrap();
        disk.sync(File::Data).unwrap();
        drop(db);
        disk.power_cut().unwrap();

        let want = [(b"row".to_vec(), b"kept".to_vec())].into_iter().collect();
        let db =
            Database::open(disk.clone(), 2_000, 1, cmp).expect("recover the full legacy header");
        assert_eq!(rows(&db), want);
        db.checkpoint().unwrap();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// AC-NS.2.5, T-T1.3.1. Fill the root directory, try to add one tree, then checkpoint.
    /// The extra tree must be refused while the last supported tree's data remains recoverable.
    #[test]
    fn review_tree_growth_is_refused_before_it_can_make_recovery_fail() {
        let disk = Arc::new(Simulated::new(9, 1).unwrap());
        let trees = HEADER_ROOT_SLOTS - 1; // The overflow tree occupies one slot.
        assert!(matches!(
            Database::open(disk.clone(), 2_000, HEADER_ROOT_SLOTS, cmp),
            Err(LimboError::TooBig)
        ));
        assert_eq!(disk.len(File::Journal).unwrap(), 0);
        let db = Database::open(disk.clone(), 2_000, trees, cmp).unwrap();
        let tree = u64::try_from(trees - 1).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, tree, b"k", b"last").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        let added = db.make_tree(&mut d, cmp());
        assert!(matches!(added, Err(LimboError::TooBig)), "{added:?}");
        db.checkpoint().unwrap();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, trees, cmp).unwrap();
        assert_eq!(tree_rows(&db, tree).get(b"k".as_slice()).unwrap(), b"last");
    }

    /// T-T1.3.1. Older writers could flush a journal whose roots did not fit the data header.
    /// Recover its row; a refused checkpoint must leave that journal and later redo usable.
    #[test]
    fn review_recovers_an_existing_oversized_checkpoint_journal() {
        let disk = Arc::new(Simulated::new(11, 1).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"k", b"old").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        for _ in db.v.root_slots()..=HEADER_ROOT_SLOTS {
            db.v.make_tree(cmp()).unwrap();
        }
        let stamp = Stamp {
            seq: 1,
            ts: db.newest(),
            allocated: db.v.pool.allocated(),
            roots: db.v.roots(),
        };
        let epoch = db.v.pool.begin_copy().unwrap();
        Journal::write(
            &*disk,
            &stamp,
            &db.v.corrections(stamp.ts).unwrap(),
            false,
            CommitMeta::default(),
            |each| db.v.pool.copy_owed(epoch, stamp.allocated, each),
        )
        .unwrap();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk.clone(), 2_000, 1, cmp).expect("recover the durable journal");
        assert_eq!(rows(&db).get(b"k".as_slice()).unwrap(), b"old");
        let before = disk.operations();
        assert!(matches!(db.checkpoint(), Err(LimboError::TooBig)));
        assert_eq!(
            before,
            disk.operations(),
            "the recovery journal must stay in place"
        );
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"k", b"later").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db).get(b"k".as_slice()).unwrap(), b"later");
    }

    /// A simulated disk that counts the data file's writes and flushes.
    struct DataCounts {
        inner: Arc<Simulated>,
        writes: std::sync::atomic::AtomicU64,
        syncs: std::sync::atomic::AtomicU64,
    }

    impl DataCounts {
        fn counted(&self) -> (u64, u64) {
            use std::sync::atomic::Ordering::Relaxed;
            (self.writes.load(Relaxed), self.syncs.load(Relaxed))
        }
    }

    impl Disk for DataCounts {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn reads_runs(&self) -> bool {
            self.inner.reads_runs()
        }
        fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
            self.inner.read_run(file, offset, bufs)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            if matches!(file, File::Data) {
                self.writes
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> Result<()> {
            if matches!(file, File::Data) {
                self.syncs
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> Result<()> {
            self.inner.truncate(file, len)
        }
    }

    /// AUDIT 7.5. Do: commit rows and checkpoint; reopen; write the header again as one written
    /// before AUDIT 7.5's order; reopen twice. Expect: the rows each time. The clean reopen writes
    /// and flushes nothing in the data file. The old header's reopen writes its checkpoint's pages
    /// again, flushing them before a header in the new order, so the reopen after it writes nothing.
    #[test]
    fn audit_7_5_a_clean_reopen_writes_no_checkpoint_again() {
        let sim = Arc::new(Simulated::new(17, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(sim.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut t = db.begin().unwrap();
            for k in 0..200u16 {
                db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &[7; 40])
                    .unwrap();
                want.insert(k.to_be_bytes().to_vec(), vec![7; 40]);
            }
            db.commit(t, &mut d, db.lane(), true).unwrap();
            // That commit's log passed the data file's size, so it checkpointed those pages
            // itself: a row after it gives the checkpoint below pages of its own to write.
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &200u16.to_be_bytes(), &[7; 40])
                .unwrap();
            want.insert(200u16.to_be_bytes().to_vec(), vec![7; 40]);
            db.commit(t, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap();
        }
        let reopen = || {
            let disk = Arc::new(DataCounts {
                inner: sim.clone(),
                writes: std::sync::atomic::AtomicU64::new(0),
                syncs: std::sync::atomic::AtomicU64::new(0),
            });
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            assert_eq!(rows(&db), want);
            disk.counted()
        };
        assert_eq!(
            reopen(),
            (0, 0),
            "a clean reopen's data file writes and flushes"
        );
        write_unordered_header(&*sim);
        let (writes, syncs) = reopen();
        assert!(
            writes > 1 && syncs == 2,
            "an old header's reopen wrote {writes} and flushed {syncs} times"
        );
        assert_eq!(reopen(), (0, 0), "the reopen after an old header's");
    }

    /// AUDIT 7.5, T-T1.3.1. Do: commit rows durably, checkpoint, commit more durably; checkpoint
    /// again on a disk that crashes after each of its operations in turn (its journal, its pages,
    /// their flush, the header, its flush), cut the power (by seed, each unflushed write kept
    /// whole, cut short or lost), reopen, and reopen again. Expect: every commit's rows at each
    /// reopen, and a database that checkpoints and reopens after.
    #[test]
    fn audit_7_5_a_crash_at_each_step_of_a_checkpoint_recovers_every_commit() {
        checkpoint_crash_sweep(false);
    }

    /// T-T1.3.1. A replacement process may see a complete checkpoint journal from the OS
    /// cache. After it recovers the acknowledged rows, cut power and recover them again.
    #[test]
    fn a_checkpoint_adopted_after_process_restart_survives_power_loss() {
        checkpoint_crash_sweep(true);
    }

    fn checkpoint_crash_sweep(restart_with_cache: bool) {
        fn workload(disk: &Arc<Simulated>) -> (Database, BTreeMap<Vec<u8>, Vec<u8>>) {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut want = BTreeMap::new();
            for round in 0..2u8 {
                let mut t = db.begin().unwrap();
                for k in (0..200u16).filter(|k| round == 0 || k % 3 == 0) {
                    db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &[round; 40])
                        .unwrap();
                    want.insert(k.to_be_bytes().to_vec(), vec![round; 40]);
                }
                db.commit(t, &mut d, db.lane(), true).unwrap();
                if round == 0 {
                    db.checkpoint().unwrap();
                }
            }
            (db, want)
        }
        let probe = Arc::new(Simulated::new(1, 1).unwrap());
        let (db, _) = workload(&probe);
        let before = probe.operations();
        db.checkpoint().unwrap();
        let steps = probe.operations() - before;
        drop(db);
        for crash in 0..=steps {
            for seed in [3, 5, 7, 11, 13] {
                let disk = Arc::new(Simulated::new(seed, 1).unwrap());
                let (db, want) = workload(&disk);
                disk.crash_after(crash);
                let finished = db.checkpoint().is_ok();
                drop(db);
                if restart_with_cache {
                    disk.restart_process();
                } else {
                    disk.power_cut().unwrap();
                }
                let at =
                    format!("crash after {crash} of {steps}, seed {seed}, finished {finished}");
                for reopen in 0..2 {
                    if restart_with_cache && reopen == 1 {
                        disk.power_cut().unwrap();
                    }
                    let db = Database::open(disk.clone(), 2_000, 1, cmp)
                        .unwrap_or_else(|e| panic!("{at}, reopen {reopen}: {e}"));
                    assert_eq!(rows(&db), want, "{at}, reopen {reopen}");
                }
                let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
                db.checkpoint().unwrap();
                drop(db);
                let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
                assert_eq!(rows(&db), want, "{at}, after a checkpoint");
            }
        }
    }

    /// Do: commit rows and checkpoint; damage the data file's header and reopen; then empty both
    /// journals, damage the header again and reopen. Expect: the rows, from the journal, the first
    /// time; a refusal (`Corrupt`) the second, never a new, empty database over the old one's file
    /// (T-T1.3.1).
    #[test]
    fn a_damaged_header_is_recovered_from_its_journal_and_never_made_anew() {
        let disk = Arc::new(Simulated::new(13, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut t = db.begin().unwrap();
            for k in 0..20u8 {
                db.put(&mut d, &mut t, 0, &[k], &[k]).unwrap();
                want.insert(vec![k], vec![k]);
            }
            db.commit(t, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap();
        }
        disk.write_at(File::Data, 20, &[0xff; 8]).unwrap();
        disk.sync(File::Data).unwrap();
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
        drop(db);
        for file in [File::Journal, File::JournalNext] {
            disk.truncate(file, 0).unwrap();
            disk.sync(file).unwrap();
        }
        disk.write_at(File::Data, 20, &[0xff; 8]).unwrap();
        disk.sync(File::Data).unwrap();
        assert!(matches!(
            Database::open(disk, 2_000, 1, cmp),
            Err(LimboError::Corrupt(_))
        ));
    }

    /// T-T1.3.1. Stop the writer between the redo write and its flush. A replacement process
    /// reads the row and returns two durable successes. A power cut must preserve their prefix.
    #[test]
    fn a_durable_finish_after_process_restart_covers_the_replayed_redo() {
        for seed in [3, 5, 7, 11, 13] {
            let disk = Arc::new(Simulated::new(seed, 2).unwrap());
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut writer = db.begin().unwrap();
            db.put(&mut d, &mut writer, 0, b"a", b"replayed").unwrap();
            disk.crash_after(1); // The redo write reaches the OS cache. Its sync is interrupted.
            assert!(db.commit(writer, &mut d, db.lane(), true).is_err());
            drop(db);
            disk.restart_process();

            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let reader = db.begin().unwrap();
            assert_eq!(
                db.get(&mut d, &reader.snapshot(), 0, b"a")
                    .unwrap()
                    .as_deref(),
                Some(b"replayed".as_slice())
            );
            assert!(db.end_unwritten(reader).unwrap().is_none());
            let first_lane = db.lane();
            let next_lane = db.lane();
            assert_ne!(first_lane, next_lane);
            let mut writer = db.begin().unwrap();
            db.put(&mut d, &mut writer, 0, b"b", b"acknowledged")
                .unwrap();
            db.commit(writer, &mut d, next_lane, true).unwrap();
            drop(db);

            disk.power_cut().unwrap();
            let db = Database::open(disk, 2_000, 1, cmp).unwrap();
            let expected = [
                (b"a".to_vec(), b"replayed".to_vec()),
                (b"b".to_vec(), b"acknowledged".to_vec()),
            ];
            assert_eq!(rows(&db), BTreeMap::from(expected), "seed {seed}");
        }
    }

    /// Do: a checkpoint on a disk that fails partway, then a commit, not asked to be durable.
    /// Expect: both refused and the commit rolled back, since the pages the checkpoint took as
    /// copied may not be on the disk; after a power cut, the rows committed before (T-T1.3.1).
    #[test]
    fn a_failed_checkpoint_refuses_commits_until_reopened() {
        let disk = Arc::new(Simulated::new(17, 1).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"a", b"1").unwrap();
        db.commit(t, &mut d, db.lane(), true).unwrap();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"b", b"1").unwrap();
        // The journal's cut, its head and its first pages: the next write fails.
        disk.crash_after(4);
        assert!(db.checkpoint().is_err());
        assert!(db.commit(t, &mut d, db.lane(), false).is_err());
        let snap = db.snapshot().unwrap();
        assert_eq!(db.get(&mut d, &snap, 0, b"b").unwrap(), None);
        db.close_snapshot(snap);
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let want: BTreeMap<_, _> = [(b"a".to_vec(), b"1".to_vec())].into_iter().collect();
        assert_eq!(rows(&db), want);
    }

    /// Do: commit a row durably; after its record, put what a torn flush may leave: bytes as many
    /// as the next commit's record, then a whole record from an earlier life of the file; reopen,
    /// commit that next record durably, reopen. Expect: the rows committed and not the old
    /// record's: recovery cut the file after its last whole record, so the next append didn't
    /// line the old record up behind it (T-T1.3.1).
    #[test]
    fn a_torn_redo_tail_is_cut_before_appends_reach_it() {
        let disk = Arc::new(Simulated::new(19, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"a", b"1").unwrap();
            db.commit(t, &mut d, db.lane(), true).unwrap();
        }
        let put = |key: &[u8], value: &[u8]| Op::Put {
            tree: 0,
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let next = redo::encode(2, &[put(b"b", b"2")]).unwrap();
        let old = redo::encode(3, &[put(b"a", b"old")]).unwrap();
        let mut tail = vec![0xee; next.len()];
        tail.extend_from_slice(&old);
        let redo = File::Redo { lane: 0, turn: 0 };
        let end = disk.len(redo).unwrap();
        disk.write_at(redo, end, &tail).unwrap();
        disk.sync(redo).unwrap();
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"b", b"2").unwrap();
            assert_eq!(
                db.commit(t, &mut d, db.lane(), true).unwrap(),
                2,
                "the record is `next`"
            );
        }
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let want: BTreeMap<_, _> = [
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
        ]
        .into_iter()
        .collect();
        assert_eq!(rows(&db), want);
    }

    /// Do: 8 threads commit to their own keys, every other commit durable, one of them
    /// checkpointing every 20 commits while the rest commit on (copying pages as they change them);
    /// one log, then a lane each; cut the power and reopen. Expect: the rows of every commit up to
    /// some timestamp, applied in timestamp order, at least up to the last commit acknowledged
    /// durable (T-T1.3.1).
    #[test]
    fn commits_racing_checkpoints_recover_a_prefix() {
        for lanes in [1, 8] {
            commits_racing_checkpoints(lanes);
        }
    }

    fn commits_racing_checkpoints(lanes: usize) {
        let disk = Arc::new(Simulated::new(23, lanes).unwrap());
        let db = Arc::new(Database::open(disk.clone(), 20_000, 1, cmp).unwrap());
        let writers: Vec<_> = (0..8u8)
            .map(|w| {
                let db = db.clone();
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let lane = db.lane();
                    let mut done = Vec::new();
                    for i in 0..200u32 {
                        let mut t = db.begin().unwrap();
                        let key = vec![w, u8::try_from(i % 16).unwrap()];
                        let value = i.to_be_bytes().to_vec();
                        db.put(&mut d, &mut t, 0, &key, &value).unwrap();
                        let durable = i.is_multiple_of(2);
                        let ts = db.commit(t, &mut d, lane, durable).unwrap();
                        done.push((ts, key, value, durable));
                        if w == 0 && i % 20 == 19 {
                            db.checkpoint().unwrap();
                        }
                    }
                    done
                })
            })
            .collect();
        let mut commits: Vec<_> = writers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect();
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 20_000, 1, cmp).unwrap();
        let got = rows(&db);
        commits.sort_by_key(|c| c.0);
        let acknowledged = commits.iter().filter(|c| c.3).map(|c| c.0).max().unwrap();
        let mut state = BTreeMap::new();
        let mut matched = if state == got { Some(0) } else { None };
        for (ts, key, value, _) in &commits {
            state.insert(key.clone(), value.clone());
            if state == got {
                matched = Some(*ts);
            }
        }
        let n = matched.expect("the rows match no prefix of the commits");
        assert!(
            n >= acknowledged,
            "{lanes} lanes: {n} recovered, {acknowledged} acknowledged"
        );
    }

    /// Do: for many crash points, run a workload of commits (durable, some not) and checkpoints on
    /// a disk that crashes after that many operations, then cut the power and reopen; on one log
    /// and on three lanes, commits taking the lanes in turn. Expect: the rows after reopening are
    /// exactly those of a prefix of the commits, at least as long as the last commit acknowledged
    /// durable (T-T1.3.1).
    #[test]
    fn a_crash_at_any_operation_recovers_a_prefix_of_commits() {
        crash_recovers_prefixes((5..400).step_by(7), |_| 30, 10);
    }

    /// Do: the crash workload above with values from a few bytes to several pages, so rows'
    /// chunks in the overflow tree are written, replaced and removed by the commits, crashing at
    /// each of many operations. Expect: each reopen's rows, chunks put back, exactly a prefix of
    /// the commits at least as long as the last acknowledged durable (AC-NS.2.4, T-T1.3.1).
    #[test]
    fn ns2_4_large_values_recover_a_prefix_at_any_crash() {
        let room = overflow::inline_len(&[0]).unwrap();
        crash_recovers_prefixes(
            (5..800).step_by(13),
            move |seed| match seed % 4 {
                0 => 30,
                1 => room,
                2 => room + 1 + usize::try_from(seed % 64).unwrap(),
                _ => 3 * PAGE_SIZE + usize::try_from(seed % 997).unwrap(),
            },
            10,
        );
    }

    /// Do: the crash workload with a checkpoint every third commit, so each lane's two redo turns
    /// are cut and reused ten times over, the power cut keeping or undoing each cut (none takes a
    /// barrier) and tearing unsynced writes at sector grain. Expect: each reopen's rows exactly a
    /// prefix of the commits at least as long as the last acknowledged (T-T1.3.1).
    #[test]
    fn t3_reused_redo_turns_recover_a_prefix_at_any_crash() {
        crash_recovers_prefixes((5..600).step_by(11), |_| 30, 3);
    }

    /// A disk that counts the truncates and barriers its redo files take.
    struct RedoCounting {
        inner: Simulated,
        truncates: std::sync::atomic::AtomicU64,
        barriers: std::sync::atomic::AtomicU64,
    }

    impl RedoCounting {
        fn note(&self, file: File, n: &std::sync::atomic::AtomicU64) {
            if matches!(file, File::Redo { .. }) {
                n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        fn counts(&self) -> (u64, u64) {
            (
                self.truncates.load(std::sync::atomic::Ordering::Relaxed),
                self.barriers.load(std::sync::atomic::Ordering::Relaxed),
            )
        }
    }

    impl Disk for RedoCounting {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            self.inner.write_at(file, offset, data)
        }
        fn reads_runs(&self) -> bool {
            self.inner.reads_runs()
        }
        fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
            self.inner.read_run(file, offset, bufs)
        }
        fn sync(&self, file: File) -> Result<()> {
            self.note(file, &self.barriers);
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> Result<()> {
            self.note(file, &self.truncates);
            self.inner.truncate(file, len)
        }
        fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
            self.note(file, &self.barriers);
            self.inner.write_sync(file, offset, data)
        }
        fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
            self.note(file, &self.barriers);
            self.inner.write_vectored_sync(file, offset, slices)
        }
        fn preallocate(&self, file: File, min_end: u64) -> Result<()> {
            self.inner.preallocate(file, min_end)
        }
    }

    /// Do: on two lanes, twelve rounds of durable commits each followed by a checkpoint, so each
    /// redo turn is cut six times holding records; then a power cut and a reopen. Expect: no
    /// checkpoint takes a barrier on a redo file (its cut needs none), each cuts the turn it
    /// switched from, and the reopened database holds every committed row (T-T1.3.1).
    #[test]
    fn t3_a_checkpoint_cuts_redo_turns_with_no_barrier() {
        let disk = Arc::new(RedoCounting {
            inner: Simulated::new(29, 2).unwrap(),
            truncates: std::sync::atomic::AtomicU64::new(0),
            barriers: std::sync::atomic::AtomicU64::new(0),
        });
        let mut want = BTreeMap::new();
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let lanes = [db.lane(), db.lane()];
            let mut d = Descender::new();
            for round in 0..12u8 {
                for (i, lane) in lanes.into_iter().enumerate() {
                    let mut t = db.begin().unwrap();
                    for k in 0..4u8 {
                        let key = [u8::try_from(i).unwrap(), k];
                        db.put(&mut d, &mut t, 0, &key, &[round]).unwrap();
                        want.insert(key.to_vec(), vec![round]);
                    }
                    db.commit(t, &mut d, lane, true).unwrap();
                }
                let (truncates, barriers) = disk.counts();
                db.checkpoint().unwrap();
                let (cut, synced) = disk.counts();
                assert_eq!(synced, barriers, "round {round}: barriers on redo files");
                assert!(cut > truncates, "round {round}: the turn left is cut");
            }
        }
        disk.inner.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// The crash workload: for each crash point, on one log and on three lanes, commits of puts
    /// (values of `len(seed)` bytes) and removals, some durable, and a checkpoint after every
    /// `every` commits, on a disk that crashes after that many operations; then a power cut and a
    /// reopen, whose rows must be a prefix of the commits at least as long as the last
    /// acknowledged.
    fn crash_recovers_prefixes(
        crashes: impl Iterator<Item = u64>,
        len: impl Fn(u64) -> usize,
        every: u64,
    ) {
        let mut checked = 0;
        for (crash, lanes) in crashes.flat_map(|c| [(c, 1), (c, 3)]) {
            let disk = Arc::new(Simulated::new(crash, lanes).unwrap());
            let mut commits: Vec<BTreeMap<Vec<u8>, Option<Vec<u8>>>> = Vec::new();
            let mut acknowledged = 0usize;
            {
                let db = Database::open(disk.clone(), 4_000, 1, cmp).unwrap();
                let taken: Vec<_> = (0..lanes).map(|_| db.lane()).collect();
                disk.crash_after(crash);
                let mut d = Descender::new();
                let mut seed = crash;
                'run: for i in 0..60u64 {
                    let mut t = db.begin().unwrap();
                    let mut changes = BTreeMap::new();
                    for _ in 0..5 {
                        seed = seed
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        let k = vec![u8::try_from((seed >> 33) % 40).unwrap()];
                        if (seed >> 60).is_multiple_of(4) {
                            if db.remove(&mut d, &mut t, 0, &k).is_err() {
                                break 'run;
                            }
                            changes.insert(k, None);
                        } else {
                            let v = vec![u8::try_from(i).unwrap(); len(seed >> 40)];
                            if db.put(&mut d, &mut t, 0, &k, &v).is_err() {
                                break 'run;
                            }
                            changes.insert(k, Some(v));
                        }
                    }
                    commits.push(changes);
                    let lane = taken[usize::try_from(i).unwrap() % lanes];
                    match db.commit(t, &mut d, lane, !i.is_multiple_of(3)) {
                        Ok(_) if !i.is_multiple_of(3) => acknowledged = commits.len(),
                        Ok(_) => {}
                        Err(_) => break 'run,
                    }
                    if i % every == every - 1 && db.checkpoint().is_err() {
                        break 'run;
                    }
                }
            }
            disk.power_cut().unwrap();
            let db = Database::open(disk.clone(), 4_000, 1, cmp)
                .unwrap_or_else(|e| panic!("crash {crash}, {lanes} lanes: reopen: {e}"));
            let got = rows(&db);
            let mut state: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut prefixes = vec![state.clone()];
            for c in &commits {
                for (k, v) in c {
                    match v {
                        Some(v) => state.insert(k.clone(), v.clone()),
                        None => state.remove(k),
                    };
                }
                prefixes.push(state.clone());
            }
            let n = prefixes.iter().position(|p| p == &got).unwrap_or_else(|| {
                panic!("crash {crash}, {lanes} lanes: rows match no prefix of the commits")
            });
            assert!(
                n >= acknowledged,
                "crash {crash}, {lanes} lanes: {n} commits recovered, {acknowledged} acknowledged"
            );
            checked += 1;
        }
        assert!(checked > 100);
    }

    /// Every tree's rows from id 2 on (after tree 0 and the overflow tree) up to `ids`: None for a
    /// tree that isn't there.
    fn made_trees(db: &Database, ids: u64) -> Vec<Option<BTreeMap<Vec<u8>, Vec<u8>>>> {
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        let out = (2..ids)
            .map(|t| {
                db.scan(&mut d, &snap, t, None, usize::MAX)
                    .ok()
                    .map(|rows| rows.into_iter().collect())
            })
            .collect();
        db.close_snapshot(snap);
        out
    }

    /// Do: make trees and write rows to them, drop some, checkpoint between, then reopen, and
    /// reopen again after a power cut. Expect: the trees made and not dropped with their rows, the
    /// dropped ones refused, a write to a dropped tree refused, the next tree made under the next
    /// id; a drop refused (`Busy`) while an open transaction has changed its rows (AC-NS.2.5).
    #[test]
    fn ns2_5_trees_made_and_dropped_survive_reopens() {
        let disk = Arc::new(Simulated::new(31, 1).unwrap());
        let want;
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let a = db.make_tree(&mut d, cmp()).unwrap();
            let b = db.make_tree(&mut d, cmp()).unwrap();
            assert_eq!((a, b), (2, 3));
            for (t, n) in [(a, 1u8), (b, 2)] {
                let mut txn = db.begin().unwrap();
                db.put(&mut d, &mut txn, t, b"k", &[n; 3]).unwrap();
                db.put(&mut d, &mut txn, t, b"long", &vec![n; 3 * PAGE_SIZE])
                    .unwrap();
                db.commit(txn, &mut d, db.lane(), true).unwrap();
            }
            let mut open = db.begin().unwrap();
            db.put(&mut d, &mut open, a, b"k", b"open").unwrap();
            assert!(matches!(db.drop_tree(&mut d, a), Err(LimboError::Busy)));
            db.abort(open, &mut d).unwrap();
            db.drop_tree(&mut d, a).unwrap();
            let mut txn = db.begin().unwrap();
            assert!(db.put(&mut d, &mut txn, a, b"k", b"x").is_err());
            db.abort(txn, &mut d).unwrap();
            db.checkpoint().unwrap();
            let c = db.make_tree(&mut d, cmp()).unwrap();
            assert_eq!(c, 4);
            let mut txn = db.begin().unwrap();
            db.put(&mut d, &mut txn, c, b"c", b"3").unwrap();
            db.commit(txn, &mut d, db.lane(), true).unwrap();
            db.drop_tree(&mut d, b).unwrap();
            want = made_trees(&db, 6);
            assert_eq!(want[0], None);
            assert_eq!(want[1], None);
            assert_eq!(want[2].as_ref().map(BTreeMap::len), Some(1));
            assert_eq!(want[3], None);
        }
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        assert_eq!(made_trees(&db, 6), want);
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(made_trees(&db, 6), want);
        let mut d = Descender::new();
        assert_eq!(db.make_tree(&mut d, cmp()).unwrap(), 5);
    }

    fn reversed() -> Comparator {
        Box::new(|a: &[u8], b: &[u8]| b.cmp(a))
    }

    /// The comparison of a recorded order: `rev` orders keys from the last to the first.
    fn recorded(_tree: u64, order: &[u8]) -> Result<Comparator> {
        if order == b"rev" {
            Ok(reversed())
        } else {
            Err(LimboError::Corrupt(
                "an order this test doesn't know".into(),
            ))
        }
    }

    fn keys(db: &Database, tree: u64) -> Vec<Vec<u8>> {
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        let all = db.scan(&mut d, &snap, tree, None, usize::MAX).unwrap();
        db.close_snapshot(snap);
        all.into_iter().map(|(k, _)| k).collect()
    }

    /// Do (`AC-NS.2.1`, G7 step 2): make two trees ordered from the last key to the first, record
    /// each one's order, one before a checkpoint (which cuts the record from the redo log) and one
    /// after; write rows to both; reopen, write a key between, and reopen after a power cut. Expect:
    /// each tree's keys read back in its recorded order after each reopen, the key written after a
    /// reopen in its place; an order the opener doesn't read refused (`Corrupt`), not taken as the
    /// default.
    #[test]
    fn ns2_1_a_trees_recorded_order_survives_checkpoints_and_reopens() {
        let disk = Arc::new(Simulated::new(37, 1).unwrap());
        let (a, b);
        {
            let db = Database::open_ordered(disk.clone(), 2_000, 1, cmp, recorded).unwrap();
            let mut d = Descender::new();
            a = db.make_tree(&mut d, reversed()).unwrap();
            db.order_tree(&mut d, a, b"rev".to_vec()).unwrap();
            let mut txn = db.begin().unwrap();
            for k in [b"k1", b"k5", b"k3"] {
                db.put(&mut d, &mut txn, a, k, b"v").unwrap();
            }
            db.commit(txn, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap();
            b = db.make_tree(&mut d, reversed()).unwrap();
            db.order_tree(&mut d, b, b"rev".to_vec()).unwrap();
            let mut txn = db.begin().unwrap();
            for (t, k) in [(a, b"k7"), (b, b"k2"), (b, b"k9"), (b, b"k4")] {
                db.put(&mut d, &mut txn, t, k, b"v").unwrap();
            }
            db.commit(txn, &mut d, db.lane(), true).unwrap();
        }
        let want_a: Vec<Vec<u8>> = [b"k7", b"k5", b"k3", b"k1"]
            .iter()
            .map(|k| k.to_vec())
            .collect();
        let db = Database::open_ordered(disk.clone(), 2_000, 1, cmp, recorded).unwrap();
        assert_eq!(keys(&db, a), want_a);
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, b, b"k6", b"v").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        let want_b: Vec<Vec<u8>> = [b"k9", b"k6", b"k4", b"k2"]
            .iter()
            .map(|k| k.to_vec())
            .collect();
        assert_eq!(keys(&db, b), want_b);
        drop(db);
        disk.power_cut().unwrap();
        let db = Database::open_ordered(disk.clone(), 2_000, 1, cmp, recorded).unwrap();
        assert_eq!(keys(&db, a), want_a);
        assert_eq!(keys(&db, b), want_b);
        db.checkpoint().unwrap();
        drop(db);
        assert!(matches!(
            Database::open(disk, 2_000, 1, cmp),
            Err(LimboError::Corrupt(_))
        ));
    }

    /// Do: write a row to trees `a` and `b`, open snapshot `old`, drop `a`, open snapshot `new`.
    /// Expect: `old` reads and scans `a`'s row; `new` and a write are refused `a`, and `a` is not
    /// retired. Do: checkpoint with `old` open, close both, collect. Expect: `a` retired. Do:
    /// reopen. Expect: `a` refused, `b`'s row there (AC-NS.2.5).
    #[test]
    fn ns2_5_drop_tree_leaves_the_tree_to_snapshots_older_than_the_drop() {
        let refused = |got: Result<Option<Vec<u8>>>, tree: u64| {
            matches!(got, Err(LimboError::InternalError(m))
                if m == format!("versioned storage: no tree {tree}"))
        };
        let disk = Arc::new(Simulated::new(37, 1).unwrap());
        let (a, b);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            a = db.make_tree(&mut d, cmp()).unwrap();
            b = db.make_tree(&mut d, cmp()).unwrap();
            for t in [a, b] {
                let mut txn = db.begin().unwrap();
                db.put(&mut d, &mut txn, t, b"k", b"v").unwrap();
                db.commit(txn, &mut d, db.lane(), true).unwrap();
            }
            let old = db.snapshot().unwrap();
            db.drop_tree(&mut d, a).unwrap();
            let new = db.snapshot().unwrap();
            assert_eq!(db.get(&mut d, &old, a, b"k").unwrap(), Some(b"v".to_vec()));
            assert_eq!(
                db.scan(&mut d, &old, a, None, 8).unwrap(),
                vec![(b"k".to_vec(), b"v".to_vec())]
            );
            assert!(refused(db.get(&mut d, &new, a, b"k"), a));
            let mut txn = db.begin().unwrap();
            assert!(db.put(&mut d, &mut txn, a, b"k", b"x").is_err());
            db.abort(txn, &mut d).unwrap();
            assert!(
                !db.v.tree_retired(a),
                "a snapshot older than the drop is open"
            );
            db.checkpoint().unwrap();
            assert_eq!(db.get(&mut d, &old, a, b"k").unwrap(), Some(b"v".to_vec()));
            db.close_snapshot(old);
            db.close_snapshot(new);
            db.collect(&mut d).unwrap();
            assert!(
                db.v.tree_retired(a),
                "no snapshot older than the drop is open"
            );
        }
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        assert!(refused(db.get(&mut d, &snap, a, b"k"), a));
        assert_eq!(db.get(&mut d, &snap, b, b"k").unwrap(), Some(b"v".to_vec()));
        db.close_snapshot(snap);
    }

    /// CP-T1.8 (AC-T1.8.3, AC-T1.8.5; replication.md, "Decision (W42A)"): a snapshot's stream holds
    /// no page while its output waits, so a thread that commits may be the one the output waits for,
    /// as a leader that streams itself to a follower is. Do: a tree of many leaves; a snapshot; every
    /// row written again, so that each leaf holds versions; then the snapshot written to an output
    /// that takes each write only once another thread has committed a change to every row. Expect:
    /// every one of those commits done while the output waited, and the stream's rows as the
    /// snapshot saw them.
    #[test]
    fn w42a_a_snapshots_stream_holds_no_page_while_its_output_waits() {
        /// An output that asks for a commit at each write, and takes the bytes once it is done.
        struct Waiting {
            bytes: Vec<u8>,
            ask: std::sync::mpsc::Sender<()>,
            done: std::sync::mpsc::Receiver<()>,
            commits: usize,
            stuck: bool,
        }
        impl std::io::Write for Waiting {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if !self.stuck {
                    self.ask.send(()).unwrap();
                    // A hang guard: the commit waits on this write, which then lets it go.
                    let guard = std::time::Duration::from_secs(10);
                    self.stuck = self.done.recv_timeout(guard).is_err();
                    self.commits += usize::from(!self.stuck);
                }
                self.bytes.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let db = Database::open(Arc::new(Simulated::new(47, 1).unwrap()), 2_000, 1, cmp).unwrap();
        // Rows enough that the stream writes several times inside the tree, not only after it.
        let keys: Vec<[u8; 4]> = (0..1_024u32).map(u32::to_be_bytes).collect();
        let mut d = Descender::new();
        let tree = db.make_tree(&mut d, cmp()).unwrap();
        let write_all = |d: &mut Descender, row: &[u8]| {
            let mut txn = db.begin().unwrap();
            for key in &keys {
                db.put(d, &mut txn, tree, key, row).unwrap();
            }
            db.commit(txn, d, db.lane(), false).unwrap();
        };
        write_all(&mut d, &[7; 400]);
        let snap = db.snapshot().unwrap();
        write_all(&mut d, &[8; 400]);
        let write_all = &write_all;
        let out = std::thread::scope(|s| {
            let (ask, asked) = std::sync::mpsc::channel();
            let (finished, done) = std::sync::mpsc::channel();
            s.spawn(move || {
                let mut d = Descender::new();
                while asked.recv().is_ok() {
                    write_all(&mut d, &[9; 400]);
                    if finished.send(()).is_err() {
                        return;
                    }
                }
            });
            let mut out = Waiting {
                bytes: Vec::new(),
                ask,
                done,
                commits: 0,
                stuck: false,
            };
            SnapshotWriter::write_database(&db, &snap, &mut out).unwrap();
            assert!(
                !out.stuck,
                "commit {} waited for the snapshot's output",
                out.commits
            );
            // Two writes a frame: more of them than the header's and the trees' own.
            assert!(out.commits > 16, "{} writes", out.commits);
            out.bytes
        });
        let restored = Arc::new(Simulated::new(48, 1).unwrap());
        SnapshotReader::open(&out[..])
            .unwrap()
            .install_to_disk(&*restored, None)
            .unwrap();
        let restored = Database::open(restored, 2_000, 1, cmp).unwrap();
        let held = restored.snapshot().unwrap();
        let got = restored.scan(&mut Descender::new(), &held, tree, None, usize::MAX);
        let want: Vec<_> = keys.iter().map(|k| (k.to_vec(), vec![7; 400])).collect();
        assert_eq!(got.unwrap(), want);
        restored.close_snapshot(held);
        db.close_snapshot(snap);
    }

    /// Whether `got` is tree `tree`'s refusal: `no tree`.
    fn no_tree_refusal<T>(got: &Result<T>, tree: u64) -> bool {
        matches!(got, Err(LimboError::InternalError(m))
            if *m == format!("versioned storage: no tree {tree}"))
    }

    /// Do: write a row of tree `a` in a transaction dropped unended (its version left in `a`),
    /// open snapshot `old`, drop `a`, checkpoint, close `old`, reopen. Expect: the reopen
    /// whole, `a` refused and `b`'s row there: the checkpoint wrote nothing of the dropped tree
    /// its roots leave out (AC-NS.2.5).
    #[test]
    fn ns2_5_a_checkpoint_beside_a_tree_older_snapshots_read_leaves_recovery_whole() {
        let disk = Arc::new(Simulated::new(43, 1).unwrap());
        let (a, b);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            a = db.make_tree(&mut d, cmp()).unwrap();
            b = db.make_tree(&mut d, cmp()).unwrap();
            let mut txn = db.begin().unwrap();
            db.put(&mut d, &mut txn, b, b"k", b"v").unwrap();
            db.commit(txn, &mut d, db.lane(), true).unwrap();
            let mut unended = db.begin().unwrap();
            db.put(&mut d, &mut unended, a, b"k", b"v").unwrap();
            drop(unended);
            let old = db.snapshot().unwrap();
            db.drop_tree(&mut d, a).unwrap();
            db.checkpoint().unwrap();
            db.close_snapshot(old);
        }
        let db = Database::open(disk, 2_000, 1, cmp).expect(
            "a checkpoint beside a dropped tree older snapshots read leaves recovery whole",
        );
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        assert!(no_tree_refusal(&db.get(&mut d, &snap, a, b"k"), a));
        assert_eq!(db.get(&mut d, &snap, b, b"k").unwrap(), Some(b"v".to_vec()));
        db.close_snapshot(snap);
    }

    /// Do: buffer a row of tree `a` in transaction `t`, drop `a`, commit `t`, reopen. Expect: the
    /// commit refused `no tree`, the reopen whole and `a` refused there: no change reaches a tree
    /// dropped before its commit (AC-NS.2.5).
    #[test]
    fn ns2_5_a_buffered_write_never_reaches_a_tree_dropped_before_its_commit() {
        let disk = Arc::new(Simulated::new(53, 1).unwrap());
        let a;
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            a = db.make_tree(&mut d, cmp()).unwrap();
            let mut t = db.begin().unwrap();
            t.put_buffered(a, b"k", b"v").unwrap();
            db.drop_tree(&mut d, a).unwrap();
            let committed = db.commit(t, &mut d, db.lane(), true);
            assert!(no_tree_refusal(&committed, a), "{committed:?}");
        }
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        assert!(no_tree_refusal(&db.get(&mut d, &snap, a, b"k"), a));
        db.close_snapshot(snap);
    }

    /// Do: for each count of disk operations a drop takes, drop tree `a` on a disk that fails
    /// every operation past that count, then open a snapshot. Expect: a snapshot started at or
    /// past the drop's timestamp never reads `a`, and some drop failed after publishing its
    /// timestamp (non-vacuity): a drop's timestamp is published with the drop (AC-NS.2.5).
    #[test]
    fn ns2_5_no_snapshot_at_or_past_a_drops_timestamp_reads_the_dropped_tree() {
        let ready = |disk: &Arc<Simulated>| {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let a = db.make_tree(&mut d, cmp()).unwrap();
            let mut txn = db.begin().unwrap();
            db.put(&mut d, &mut txn, a, b"k", b"v").unwrap();
            let before = db.commit(txn, &mut d, db.lane(), true).unwrap();
            (db, d, a, before)
        };
        let probe = Arc::new(Simulated::new(47, 1).unwrap());
        let (db, mut d, a, _) = ready(&probe);
        let start = probe.operations();
        db.drop_tree(&mut d, a).unwrap();
        let steps = probe.operations() - start;
        drop(db);
        let mut failed_after_publish = 0u64;
        for ops in 0..steps {
            let disk = Arc::new(Simulated::new(47, 1).unwrap());
            let (db, mut d, a, before) = ready(&disk);
            disk.crash_after(ops);
            let dropped = db.drop_tree(&mut d, a);
            let snap = db.snapshot().unwrap();
            if snap.start > before {
                let got = db.get(&mut d, &snap, a, b"k");
                assert!(
                    no_tree_refusal(&got, a),
                    "crash after {ops} of {steps}: {got:?}"
                );
                failed_after_publish += u64::from(dropped.is_err());
            }
            db.close_snapshot(snap);
        }
        assert!(failed_after_publish > 0, "no drop failed past its publish");
    }

    /// Do: for many crash points, a workload that makes trees, writes long and short rows to them
    /// durably, drops the oldest now and then, and checkpoints, on a disk that crashes after that
    /// many operations; cut the power and reopen. Expect: the trees and their rows exactly as
    /// after a prefix of the steps, at least as long as the last acknowledged (AC-NS.2.5: a crash at
    /// each write of a tree made or dropped).
    #[test]
    fn ns2_5_a_crash_at_each_write_of_trees_made_and_dropped() {
        let mut checked = 0;
        for crash in (3..600).step_by(11) {
            let disk = Arc::new(Simulated::new(crash, 1).unwrap());
            let mut states = vec![vec![None; 38]];
            let mut acknowledged = 1usize;
            {
                let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
                disk.crash_after(crash);
                let mut d = Descender::new();
                let mut live: Vec<u64> = Vec::new();
                let mut state: BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
                let snapshot = |state: &BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>>| {
                    (2..40u64)
                        .map(|t| state.get(&t).cloned())
                        .collect::<Vec<_>>()
                };
                'run: for i in 0..18u64 {
                    let Ok(t) = db.make_tree(&mut d, cmp()) else {
                        // Its record may have reached the disk: the tree, empty, under the next id.
                        let mut s = state.clone();
                        s.insert(i + 2, BTreeMap::new());
                        states.push(snapshot(&s));
                        break 'run;
                    };
                    assert_eq!(t, i + 2);
                    live.push(t);
                    state.insert(t, BTreeMap::new());
                    states.push(snapshot(&state));
                    acknowledged = states.len();
                    let mut txn = db.begin().unwrap();
                    let len = if i % 2 == 0 { 2 * PAGE_SIZE + 5 } else { 9 };
                    let v = vec![u8::try_from(i).unwrap(); len];
                    if db.put(&mut d, &mut txn, t, b"row", &v).is_err() {
                        break 'run;
                    }
                    if db.commit(txn, &mut d, db.lane(), true).is_err() {
                        states.push({
                            let mut s = state.clone();
                            s.entry(t).or_default().insert(b"row".to_vec(), v.clone());
                            snapshot(&s)
                        });
                        break 'run;
                    }
                    state.entry(t).or_default().insert(b"row".to_vec(), v);
                    states.push(snapshot(&state));
                    acknowledged = states.len();
                    if i % 3 == 2 {
                        let old = live.remove(0);
                        if db.drop_tree(&mut d, old).is_err() {
                            let mut s = state.clone();
                            s.remove(&old);
                            states.push(snapshot(&s));
                            break 'run;
                        }
                        state.remove(&old);
                        states.push(snapshot(&state));
                        acknowledged = states.len();
                    }
                    if i % 4 == 3 && db.checkpoint().is_err() {
                        break 'run;
                    }
                }
            }
            disk.power_cut().unwrap();
            let db = Database::open(disk.clone(), 2_000, 1, cmp)
                .unwrap_or_else(|e| panic!("crash {crash}: reopen: {e}"));
            let got = made_trees(&db, 40);
            let n = states
                .iter()
                .rposition(|s| s == &got)
                .unwrap_or_else(|| panic!("crash {crash}: trees match no prefix of the steps"));
            assert!(
                n + 1 >= acknowledged,
                "crash {crash}: step {n} recovered, {acknowledged} acknowledged"
            );
            checked += 1;
        }
        assert!(checked > 40);
    }

    /// Do: keep a column copy's feed of tree 0, then commit a value past a page, a short one over
    /// it, and a long one again. Expect: the feed queues each value whole, not its cell's part,
    /// and nothing of the overflow tree (AC-NS.2.4, G11 decision 1 part 2).
    #[test]
    fn ns2_4_a_column_feed_gets_large_values_whole() {
        let db = Database::open(Arc::new(Simulated::new(24, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let mut d = Descender::new();
        let key = b"k".to_vec();
        let mut queued = 0;
        for v in [
            vec![5u8; 3 * PAGE_SIZE],
            vec![6u8; 3],
            vec![7u8; 2 * PAGE_SIZE + 1],
        ] {
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &key, &v).unwrap();
            db.commit(t, &mut d, db.lane(), false).unwrap();
            queued += key.len() + v.len();
            assert_eq!(feed.queued_bytes(), queued);
        }
        let ops = vec![
            Op::Put {
                tree: 0,
                key: key.clone(),
                value: vec![1; overflow::inline_len(&key).unwrap()],
            },
            Op::Put {
                tree: db.overflow,
                key: overflow::chunk_key(0, &key, 0),
                value: vec![2; 9],
            },
            Op::Put {
                tree: db.overflow,
                key: overflow::chunk_key(0, &key, 1),
                value: vec![3; 4],
            },
            Op::Remove {
                tree: db.overflow,
                key: overflow::chunk_key(0, &key, 2),
            },
        ];
        let mut ops_stream = Vec::new();
        for op in &ops {
            redo::encode_op_into(&mut ops_stream, op).unwrap();
        }
        let whole = db.whole_from_redo_bytes(&ops_stream, ops.len()).unwrap();
        assert_eq!(whole.len(), 1);
        let Op::Put { value, .. } = &whole[0] else {
            panic!("a put")
        };
        assert_eq!(value.len(), overflow::inline_len(&key).unwrap() + 13);
    }

    /// The overflow tree's rows `snap` sees.
    fn chunk_rows(db: &Database, snap: &Snapshot) -> usize {
        let mut d = Descender::new();
        db.v.tree(db.overflow)
            .unwrap()
            .scan(&db.v.pool, &mut d, &db.v.clock, snap, None, usize::MAX)
            .unwrap()
            .len()
    }

    /// Values of every length that matters under `key`: short, one short of the cell's room, the
    /// room exactly, one past it, and several pages; each filled with `fill`.
    fn lengths(key: &[u8], fill: u8) -> Vec<Vec<u8>> {
        let room = overflow::inline_len(key).unwrap();
        let per = overflow::chunk_len(key).unwrap();
        [
            5,
            room - 1,
            room,
            room + 1,
            room + per,
            5 * PAGE_SIZE + 3,
            20_000,
        ]
        .into_iter()
        .map(|n| (0..n).map(|i| fill.wrapping_add(i as u8)).collect())
        .collect()
    }

    /// Do: commit a row's value at every length that matters, from a few bytes to several pages
    /// and back, keeping a snapshot open after each commit; read each snapshot by get and scan.
    /// Expect: each snapshot reads the whole value committed before it; once the row is short
    /// again and then removed, the newest snapshot sees no chunk rows (AC-NS.2.4).
    #[test]
    fn ns2_4_values_past_a_page_read_at_every_snapshot() {
        let db = Database::open(Arc::new(Simulated::new(21, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let key = b"big".to_vec();
        let mut values = lengths(&key, 1);
        values.extend(lengths(&key, 101).into_iter().rev());
        let mut seen = Vec::new();
        for v in &values {
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &key, v).unwrap();
            db.put(&mut d, &mut t, 0, b"next", b"n").unwrap();
            db.commit(t, &mut d, db.lane(), false).unwrap();
            seen.push((db.snapshot().unwrap(), v.clone()));
        }
        for (snap, v) in &seen {
            assert_eq!(db.get(&mut d, snap, 0, &key).unwrap().as_ref(), Some(v));
            let all = db.scan(&mut d, snap, 0, None, usize::MAX).unwrap();
            assert_eq!(all.len(), 2);
            assert_eq!((&all[0].0, &all[0].1), (&key, v));
        }
        let last = seen.last().unwrap();
        assert_eq!(
            chunk_rows(&db, &last.0),
            0,
            "a short value leaves no chunks"
        );
        let long = &seen[5];
        assert!(chunk_rows(&db, &long.0) > 2);
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, &key, &long.1).unwrap();
        assert_eq!(
            db.remove(&mut d, &mut t, 0, &key).unwrap(),
            Some(long.1.clone())
        );
        db.commit(t, &mut d, db.lane(), false).unwrap();
        let snap = db.snapshot().unwrap();
        assert_eq!(db.get(&mut d, &snap, 0, &key).unwrap(), None);
        assert_eq!(chunk_rows(&db, &snap), 0, "a removal removes its chunks");
        assert!(db.get(&mut d, &snap, db.overflow, b"x").is_err());
    }

    /// Do: commit a long value; in a transaction replace it with a longer one, take a savepoint,
    /// replace it with a short one and then a different long one, roll back to the savepoint;
    /// then replace it again and abort. Expect: the transaction reads the longer value after the
    /// rollback to its savepoint, and every snapshot after the abort the first long value, its
    /// chunks as many as before (AC-NS.2.4).
    #[test]
    fn ns2_4_rollback_and_savepoints_across_large_values() {
        let db = Database::open(Arc::new(Simulated::new(22, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let key = b"k".to_vec();
        let vals = lengths(&key, 7);
        let (first, longer, other) = (&vals[4], &vals[6], &vals[5]);
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, &key, first).unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap();
        let before = chunk_rows(&db, &db.snapshot().unwrap());
        let mut t = db.begin().unwrap();
        assert_eq!(
            db.put(&mut d, &mut t, 0, &key, longer).unwrap().as_ref(),
            Some(first)
        );
        let sp = t.savepoint();
        assert_eq!(
            db.put(&mut d, &mut t, 0, &key, b"tiny").unwrap().as_ref(),
            Some(longer)
        );
        assert_eq!(
            db.put(&mut d, &mut t, 0, &key, other).unwrap().as_deref(),
            Some(&b"tiny"[..])
        );
        db.rollback_to(&mut d, &mut t, sp).unwrap();
        let mine = t.snapshot();
        assert_eq!(
            db.get(&mut d, &mine, 0, &key).unwrap().as_ref(),
            Some(longer)
        );
        db.put(&mut d, &mut t, 0, &key, other).unwrap();
        db.abort(t, &mut d).unwrap();
        let snap = db.snapshot().unwrap();
        assert_eq!(
            db.get(&mut d, &snap, 0, &key).unwrap().as_ref(),
            Some(first)
        );
        assert_eq!(chunk_rows(&db, &snap), before);
    }

    /// Do: commit long values durably, checkpoint with a transaction open that replaced one with
    /// another long value, commit more long values durably, then cut the power and reopen.
    /// Expect: every committed value whole, the open transaction's absent (AC-NS.2.4, T-T1.3.1).
    #[test]
    fn ns2_4_large_values_survive_recovery() {
        let disk = Arc::new(Simulated::new(23, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            for (i, v) in lengths(b"a", 3).into_iter().enumerate() {
                let mut t = db.begin().unwrap();
                let k = vec![b'a', i as u8];
                db.put(&mut d, &mut t, 0, &k, &v).unwrap();
                db.commit(t, &mut d, db.lane(), true).unwrap();
                want.insert(k, v);
            }
            let mut open = db.begin().unwrap();
            db.put(&mut d, &mut open, 0, &[b'a', 5], &lengths(b"a", 9)[6])
                .unwrap();
            db.checkpoint().unwrap();
            for (i, v) in lengths(b"b", 4).into_iter().enumerate() {
                let mut t = db.begin().unwrap();
                let k = vec![b'b', i as u8];
                db.put(&mut d, &mut t, 0, &k, &v).unwrap();
                db.commit(t, &mut d, db.lane(), true).unwrap();
                want.insert(k, v);
            }
        }
        disk.power_cut().unwrap();
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// Deterministic incompressible 40-byte payload derived from `(k, fill)` so 200 rows exceed the
    /// `8,192 B` checkpoint threshold even under `MAGIC_V2` LZ4 compression.
    fn incompressible_row_val(k: u16, fill: u8) -> [u8; 40] {
        let mut val = [0u8; 40];
        for (i, chunk) in val.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            let mut seed = [0u8; 4];
            seed[0..2].copy_from_slice(&k.to_le_bytes());
            seed[2] = fill;
            seed[3] = u8::try_from(i).unwrap();
            let h = twox_hash::XxHash3_64::oneshot(&seed);
            *chunk = h.to_le_bytes();
        }
        val
    }

    /// W3C-2a r8, `AC-NS.2.1`, CLAUDE.md §3: a commit makes a checkpoint due whose copy of a page
    /// is refused for memory, as a pool churning past its tries refuses one. Expect: the commit
    /// acknowledged; the database still taking commits; a checkpoint after them copying what the
    /// refused one owed, so a reopen, its redo log cut, reads every row committed.
    #[test]
    fn w3c2a_a_checkpoint_refused_for_memory_leaves_the_database_taking_commits() {
        let sim = Arc::new(Simulated::new(23, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(sim.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            db.v.pool.refuse_next_copy();
            let mut t = db.begin().unwrap();
            for k in 0..200u16 {
                let val = incompressible_row_val(k, 7);
                db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &val).unwrap();
                want.insert(k.to_be_bytes().to_vec(), val.to_vec());
            }
            db.commit(t, &mut d, db.lane(), true).unwrap();
            assert!(!db.v.pool.copy_refusal_pending(), "its checkpoint ran");
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &200u16.to_be_bytes(), &[8; 40])
                .unwrap();
            want.insert(200u16.to_be_bytes().to_vec(), vec![8; 40]);
            db.commit(t, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap();
        }
        let db = Database::open(sim, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// Commits keys `keys` (big-endian), 40 incompressible bytes derived from `(k, fill)` each, in
    /// one durable commit, and records them in `want`.
    fn commit_rows(
        db: &Database,
        d: &mut Descender,
        want: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        keys: std::ops::Range<u16>,
        fill: u8,
    ) {
        let mut t = db.begin().unwrap();
        for k in keys {
            let val = incompressible_row_val(k, fill);
            db.put(d, &mut t, 0, &k.to_be_bytes(), &val).unwrap();
            want.insert(k.to_be_bytes().to_vec(), val.to_vec());
        }
        db.commit(t, d, db.lane(), true).unwrap();
    }

    /// The bytes lane 0's redo files hold on `sim`, by turn.
    fn redo_on_disk(sim: &Simulated) -> [u64; 2] {
        [0, 1].map(|turn| sim.len(File::Redo { lane: 0, turn }).unwrap())
    }

    /// W3C-2a r9, CLAUDE.md §2: a commit whose checkpoint is refused for memory after it switched
    /// the redo log's turns, then a checkpoint at once. Expect: the refused one leaves the log's
    /// bytes counted, still at least what makes a checkpoint due; the one after cuts both turns to
    /// nothing; a reopen reads every row.
    #[test]
    fn w3c2a_a_checkpoint_after_a_refused_one_cuts_every_turn_it_left() {
        let sim = Arc::new(Simulated::new(29, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(sim.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            db.v.pool.refuse_next_copy();
            commit_rows(&db, &mut d, &mut want, 0..200, 7);
            assert!(!db.v.pool.copy_refusal_pending(), "its checkpoint ran");
            let due = db.checkpointed.load(Ordering::Acquire);
            let logged = db.redo.logged();
            assert!(
                logged >= due,
                "{logged} bytes logged, {due} make a checkpoint due"
            );
            db.checkpoint().unwrap();
            assert_eq!(redo_on_disk(&sim), [0, 0]);
            assert_eq!(db.redo.logged(), 0);
        }
        let db = Database::open(sim, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// W3C-2a r9, CLAUDE.md §2: a commit whose checkpoint is refused for memory, then one more
    /// commit, no checkpoint asked for. Expect: that commit runs the checkpoint again (its
    /// sequence number taken), which cuts the turn holding the first commit's record, leaving at
    /// most the second's, fewer bytes than the data file; a checkpoint after it cuts both turns
    /// to nothing; a reopen reads every row.
    #[test]
    fn w3c2a_the_commit_after_a_refused_checkpoint_runs_it_again_and_cuts_what_it_left() {
        let sim = Arc::new(Simulated::new(31, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(sim.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            db.v.pool.refuse_next_copy();
            commit_rows(&db, &mut d, &mut want, 0..200, 7);
            assert!(!db.v.pool.copy_refusal_pending(), "its checkpoint ran");
            let left = redo_on_disk(&sim);
            let first = left.iter().position(|n| *n > 0).unwrap();
            let seq = *db.last.lock();
            commit_rows(&db, &mut d, &mut want, 200..201, 8);
            assert_eq!(
                *db.last.lock(),
                seq + 1,
                "the commit ran the checkpoint again"
            );
            let after = redo_on_disk(&sim);
            assert_eq!(after[first], 0, "{left:?} before, {after:?} after");
            let data = db.checkpointed.load(Ordering::Acquire);
            assert!(after.iter().sum::<u64>() < left[first].min(data));
            db.checkpoint().unwrap();
            assert_eq!(redo_on_disk(&sim), [0, 0]);
        }
        let db = Database::open(sim, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// W3C-2a r9, CLAUDE.md §2: three commits, each one's checkpoint refused for memory, then a
    /// reopen (no checkpoint ever finished, so recovery appends to turn `0 % 2` while the refused
    /// switches left appends going to the other), a commit and a checkpoint, then a power cut.
    /// Expect: each refused checkpoint leaves the log's bytes counted; after the reopen every row,
    /// the commit runs a checkpoint by itself, the checkpoint after it cuts both turns to nothing;
    /// after the power cut every row.
    #[test]
    fn w3c2a_refused_checkpoints_then_a_reopen_cut_both_turns_and_lose_no_row() {
        let sim = Arc::new(Simulated::new(37, 1).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Database::open(sim.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            for round in 0..3u8 {
                db.v.pool.refuse_next_copy();
                let from = u16::from(round) * 200;
                commit_rows(&db, &mut d, &mut want, from..from + 200, round);
                assert!(
                    !db.v.pool.copy_refusal_pending(),
                    "round {round}: its checkpoint ran"
                );
                let (logged, due) = (db.redo.logged(), db.checkpointed.load(Ordering::Acquire));
                assert!(logged >= due, "round {round}: {logged} logged, {due} due");
            }
            assert_eq!(*db.last.lock(), 0, "every checkpoint refused");
            assert!(redo_on_disk(&sim).iter().all(|n| *n > 0));
        }
        let db = Database::open(sim.clone(), 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
        let mut d = Descender::new();
        commit_rows(&db, &mut d, &mut want, 600..601, 9);
        assert_eq!(*db.last.lock(), 1, "the commit ran a checkpoint");
        db.checkpoint().unwrap();
        assert_eq!(redo_on_disk(&sim), [0, 0]);
        commit_rows(&db, &mut d, &mut want, 601..602, 10);
        drop(db);
        sim.power_cut().unwrap();
        let db = Database::open(sim, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&db), want);
    }

    /// W4-C2a (`docs/design/engine.md §16.2` lines 818, 832): checkpoint 1 switches turn `0 -> 1`
    /// and is refused (`MemoryBudget`), unsynced commit `ts = 2` lands in turn `1` (`pending =
    /// [[], [2]]`), retry checkpoint 2 covers `ts = 2` and cuts turn `0`. Expect:
    /// `checkpoint_durable() == 2`, `durable() == 2`, `db.sync()` performs zero disk syncs, and
    /// power-cut reopen recovers every row with exact watermarks.
    #[test]
    fn w4_c2a_refused_then_retried_checkpoint_keeps_exact_durable_and_skips_sync() {
        let sim = Arc::new(Simulated::new(41, 4).unwrap());
        let disk = Arc::new(AllDiskCounts::new(sim.clone()));
        let mut d = Descender::new();
        {
            let db = Database::open(disk.clone(), 128, 1, cmp).unwrap();
            let mut tx1 = db.begin().unwrap();
            db.put(&mut d, &mut tx1, 0, b"a", b"1").unwrap();
            assert_eq!(db.commit_routed(tx1, &mut d, true).unwrap().0, 1);
            assert_eq!(db.durable(), 1);
            assert_eq!(db.checkpoint_durable(), 0);

            // Checkpoint 1 switches turn 0 -> 1 then refuses with MemoryBudget.
            db.v.pool.refuse_next_copy();
            assert!(matches!(db.checkpoint(), Err(LimboError::MemoryBudget(_))));
            assert_eq!(db.checkpoint_durable(), 0);

            // Commit 2 lands in turn 1 unsynced (`pending = [[], [2]]`).
            let mut tx2 = db.begin().unwrap();
            db.put(&mut d, &mut tx2, 0, b"b", b"2").unwrap();
            assert_eq!(db.commit_routed(tx2, &mut d, false).unwrap().0, 2);
            assert_eq!(db.durable(), 1);

            // Retry checkpoint 2 covers ts = 2 and cuts turn 0 (leaving [2] in pending[1]).
            assert_eq!(db.checkpoint().unwrap(), 2);
            assert_eq!(db.checkpoint_durable(), 2);
            assert_eq!(db.durable(), 2);

            // `db.sync()` for ts = 2 must skip cleanly with zero disk operations.
            let counts_after_retry = disk.counted();
            assert_eq!(db.sync().unwrap(), 2);
            assert_eq!(disk.counted(), counts_after_retry);
        }

        sim.power_cut().unwrap();
        let reopened = Database::open(sim, 128, 1, cmp).unwrap();
        let want: BTreeMap<_, _> = [
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
        ]
        .into_iter()
        .collect();
        assert_eq!(rows(&reopened), want);
        assert_eq!(reopened.checkpoint_durable(), 2);
        assert_eq!(reopened.durable(), 2);
    }

    /// Counting memory source proving `Lz4ScratchInner` routes compression workspace charges
    /// through `HierarchicalBudget` with zero steady-state upstream `Source::take` round trips.
    struct CountingSource {
        inner: crate::storage::versioned::memory::Capped,
        takes: AtomicU64,
        lz4_takes: AtomicU64,
    }

    impl CountingSource {
        fn new(limit: u64) -> Self {
            Self {
                inner: crate::storage::versioned::memory::Capped::new(limit),
                takes: AtomicU64::new(0),
                lz4_takes: AtomicU64::new(0),
            }
        }
    }

    impl Source for CountingSource {
        fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
            self.takes.fetch_add(1, Ordering::Relaxed);
            if what == "a redo record's compression buffer" {
                self.lz4_takes.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.take(what, bytes)
        }

        fn give(&self, bytes: u64) {
            self.inner.give(bytes);
        }

        fn room(&self) -> Result<u64> {
            self.inner.room()
        }
    }

    /// P0-5 (`AC-MB.1.1`): steady-state commits with LZ4 redo compression must reuse
    /// `HierarchicalBudget` idle credit and cached LZ4 table credit instead of calling upstream
    /// `Source::take` on every commit.
    #[test]
    fn p0_lz4_scratch_reuses_credit_pool_with_zero_steady_state_upstream_takes() {
        let source = Arc::new(CountingSource::new(64 * 1024 * 1024));
        let disk = Arc::new(Simulated::new(83, 1).unwrap());
        let db = Database::open_in(
            disk,
            Room::Shared(source.clone()),
            1,
            cmp,
            |_, _| unreachable!(),
        )
        .unwrap();
        let mut d = Descender::new();
        let mut scratch = Some(TxnScratch::new(db.v.clock.budget()));
        // Warm up pool frames, version heads, redo log, commit history, and LZ4 scratch buffer +
        // table credit through one full write + overwrite + GC cycle.
        for pass in 0..2u8 {
            let fill = if pass == 0 { b'A' } else { b'B' };
            for i in 0..8u32 {
                let mut tx = db.begin_with_scratch(scratch.take().unwrap()).unwrap();
                db.put(&mut d, &mut tx, 0, &i.to_be_bytes(), &[fill; 512])
                    .unwrap();
                let (_, _, returned) = db
                    .commit_with_routed_returning_scratch(tx, &mut d, true, || Ok(()))
                    .unwrap();
                scratch = returned;
                let _ = db.collect(&mut d).unwrap();
            }
        }
        let lz4_before = source.lz4_takes.load(Ordering::Relaxed);
        let takes_before = source.takes.load(Ordering::Relaxed);
        // 64 steady-state compressible updates to existing keys must make ZERO upstream LZ4 takes
        // and ZERO upstream Source::take calls once GC recycles superseded versions.
        for round in 0..64u32 {
            let k = (round % 8).to_be_bytes();
            let mut tx = db.begin_with_scratch(scratch.take().unwrap()).unwrap();
            db.put(&mut d, &mut tx, 0, &k, &[b'B'; 512]).unwrap();
            let (_, _, returned) = db
                .commit_with_routed_returning_scratch(tx, &mut d, true, || Ok(()))
                .unwrap();
            scratch = returned;
            let _ = db.collect(&mut d).unwrap();
        }
        let lz4_after = source.lz4_takes.load(Ordering::Relaxed);
        let takes_after = source.takes.load(Ordering::Relaxed);
        assert_eq!(
            lz4_after,
            lz4_before,
            "steady-state commits hit upstream LZ4 Source::take {} times (expected 0)",
            lz4_after - lz4_before
        );
        assert_eq!(
            takes_after,
            takes_before,
            "steady-state commits hit upstream Source::take {} times (expected 0)",
            takes_after - takes_before
        );
    }

    /// P0-4 (`CLAUDE.md §2`, `T-T1.3.1`, `event-driven`): background checkpointer executes off the
    /// committing thread, keeps redo bounded, joins cleanly on stop/drop, and preserves every
    /// acknowledged commit across a power cut.
    #[test]
    fn p0_background_checkpoint_keeps_redo_bounded_and_joins_cleanly_across_power_cut() {
        let sim = Arc::new(Simulated::new(89, 2).unwrap());
        let mut want = BTreeMap::new();
        {
            let db = Arc::new(Database::open(sim.clone(), 2_000, 1, cmp).unwrap());
            db.enable_background_checkpoint();
            let mut d = Descender::new();
            for round in 0..8u16 {
                let start = round * 150;
                commit_rows(&db, &mut d, &mut want, start..start + 150, round as u8);
            }
            // Wait deterministically on the worker's condition variable until at least one
            // background checkpoint completes, then stop and join cleanly.
            if let Some(bg) = db.bg_checkpoint.get() {
                bg.wait_one_cycle(|| db.background_checkpoints() == 0);
            }
            db.stop_background_checkpoint();
            assert!(
                db.background_checkpoints() >= 1,
                "expected at least one background checkpoint to run under redo load"
            );
            assert!(
                db.redo.logged() <= db.checkpoint_threshold().saturating_mul(2),
                "redo log exceeded bounded 2x checkpoint threshold: logged={} threshold={}",
                db.redo.logged(),
                db.checkpoint_threshold()
            );
        }
        sim.power_cut().unwrap();
        let reopened = Database::open(sim, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&reopened), want);
    }

    /// AC-NS.2.1 & T-T1.3.1: Leaf-batched sorted fresh rowid inserts preserve exact duplicate
    /// conflict reporting, overflow payloads, savepoint rollback, and crash recovery across reopen.
    #[test]
    fn leaf_batched_rowid_insert_preserves_conflict_overflow_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch_ssi.db");
        let big = "Z".repeat(6_000);
        {
            let (_db, conn) = open_versioned_file(&path, crate::OpenFlags::default());
            conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
                .unwrap();

            // 1. Large sorted multi-row batch spanning multiple leaf splits + an overflow row.
            let mut sql = String::from("INSERT INTO kv(id, val) VALUES ");
            for i in 1..=300i64 {
                if i > 1 {
                    sql.push(',');
                }
                if i == 150 {
                    sql.push_str(&format!("({i}, '{big}')"));
                } else {
                    sql.push_str(&format!("({i}, 'v{i:04}')"));
                }
            }
            conn.execute(&sql).unwrap();

            // 2. Duplicate PK mid-batch fails with UNIQUE constraint and leaves table unchanged.
            let dup =
                conn.execute("INSERT INTO kv(id, val) VALUES (301, 'a'), (150, 'dup'), (302, 'b')");
            assert!(
                matches!(dup, Err(LimboError::Constraint(_))),
                "expected UNIQUE constraint error, got {dup:?}"
            );
            assert_eq!(
                sql_rows(&conn, "SELECT count(*) FROM kv"),
                vec![vec![crate::Value::from_i64(300)]]
            );

            // 3. Explicit BEGIN + SAVEPOINT + sorted multi-row insert + ROLLBACK TO sp + COMMIT.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO kv(id, val) VALUES (301, 'kept1'), (302, 'kept2')")
                .unwrap();
            conn.execute("SAVEPOINT sp1").unwrap();
            conn.execute("INSERT INTO kv(id, val) VALUES (303, 'rolled1'), (304, 'rolled2')")
                .unwrap();
            conn.execute("ROLLBACK TO sp1").unwrap();
            conn.execute("RELEASE sp1").unwrap();
            conn.execute("COMMIT").unwrap();

            assert_eq!(
                sql_rows(&conn, "SELECT count(*) FROM kv"),
                vec![vec![crate::Value::from_i64(302)]]
            );
            assert_eq!(
                sql_rows(&conn, "SELECT length(val) FROM kv WHERE id = 150"),
                vec![vec![crate::Value::from_i64(6_000)]]
            );
        }
        // 4. Reopen from disk verifies 100% durability (T-T1.3.1).
        let (_db, reopened) = open_versioned_file(&path, crate::OpenFlags::default());
        assert_eq!(
            sql_rows(&reopened, "SELECT count(*) FROM kv"),
            vec![vec![crate::Value::from_i64(302)]]
        );
        assert_eq!(
            sql_rows(&reopened, "SELECT val FROM kv WHERE id = 302"),
            vec![vec![crate::Value::build_text("kept2")]]
        );
        assert_eq!(
            sql_rows(&reopened, "SELECT length(val) FROM kv WHERE id = 150"),
            vec![vec![crate::Value::from_i64(6_000)]]
        );
        assert_eq!(
            sql_rows(&reopened, "PRAGMA integrity_check"),
            vec![vec![crate::Value::build_text("ok")]]
        );
    }

    /// AC-NS.2.1: Rolling back a leaf-batched multi-row `INSERT` (including overflow rows) to a
    /// `SAVEPOINT` must preserve point-read validation across all three serializable modes
    /// (`Precision`, `OCC`, and `SSI`) so a two-connection G2 write skew is always refused with
    /// `SerializationFailure`.
    #[test]
    fn leaf_batched_rowid_insert_savepoint_rollback_refuses_g2_write_skew_precision_occ_and_ssi() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        use super::super::version::{Rules, Validation};

        // Part 1: Two-connection SQL G2 write-skew check on default SQLite (`Validation::Precision`)
        // and PostgreSQL `SERIALIZABLE` (`Validation::Ssi`), covering both inline and overflow rows.
        let big = "W".repeat(6_000);
        for (label, postgres, batch_sql) in [
            (
                "sqlite-precision-inline",
                false,
                "INSERT INTO a VALUES (1, 'T1'), (2, 'T1')".to_string(),
            ),
            (
                "sqlite-precision-overflow",
                false,
                format!("INSERT INTO a VALUES (1, '{big}'), (2, 'T1')"),
            ),
            (
                "postgres-ssi-inline",
                true,
                "INSERT INTO a VALUES (1, 'T1'), (2, 'T1')".to_string(),
            ),
        ] {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let dialect: Arc<dyn crate::Dialect> = if postgres {
                Arc::new(crate::PostgresDialect::new())
            } else {
                Arc::new(crate::SqliteDialect)
            };
            let db = crate::Database::open_file(io, ":memory:", dialect).unwrap();
            let setup = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            setup
                .execute("CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            setup
                .execute("CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();

            let t1 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let t2 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();

            if postgres {
                t1.set_isolation(super::super::switch::Level::Serializable);
                t2.set_isolation(super::super::switch::Level::Serializable);
            }
            t1.execute("BEGIN").unwrap();
            assert_eq!(
                sql_rows(&t1, "SELECT count(*) FROM b WHERE id = 99"),
                vec![vec![crate::Value::from_i64(0)]]
            );
            t1.execute("SAVEPOINT s").unwrap();
            t1.execute(&batch_sql).unwrap();
            t1.execute("ROLLBACK TO s").unwrap();
            t1.execute("RELEASE s").unwrap();
            t1.execute("INSERT INTO b VALUES (1, 'T1 saw a.1 free')")
                .unwrap();

            t2.execute("BEGIN").unwrap();
            assert_eq!(
                sql_rows(&t2, "SELECT count(*) FROM b WHERE id = 1"),
                vec![vec![crate::Value::from_i64(0)]]
            );
            t2.execute("INSERT INTO a VALUES (1, 'T2')").unwrap();
            t2.execute("COMMIT").unwrap();

            let t1_commit = t1.execute("COMMIT");
            assert!(
                matches!(t1_commit, Err(LimboError::SerializationFailure)),
                "{label}: expected SerializationFailure on G2 write skew after ROLLBACK TO, got {t1_commit:?}"
            );
            assert_eq!(
                sql_rows(&setup, "SELECT id, v FROM a ORDER BY id"),
                vec![vec![
                    crate::Value::from_i64(1),
                    crate::Value::build_text("T2")
                ]],
                "{label}: final table a"
            );
            assert!(
                sql_rows(&setup, "SELECT id, v FROM b ORDER BY id").is_empty(),
                "{label}: final table b must stay empty"
            );
        }

        // Part 2: Direct `durable::Database` (per-txn `Rules`) AND `Versioned::with_validation`
        // (DB-default `Rules::default()`) two-transaction G2 checks across ALL THREE serializable
        // validation modes (`Precision`, `Occ`, `Ssi`).
        let key1 = 1i64.to_be_bytes();
        let key2 = 2i64.to_be_bytes();
        for validation in [Validation::Precision, Validation::Occ, Validation::Ssi] {
            // 2a. `durable::Database::put_sorted_fresh_rowid_batch` + `rollback_to` with per-txn rules.
            let disk = Arc::new(Simulated::new(7, 1).unwrap());
            let db = Database::open(disk, 2_000, 2, cmp).unwrap();
            db.v.mark_tree_byte_order(0);
            db.v.mark_tree_byte_order(1);

            let mut d1 = Descender::new();
            let mut d2 = Descender::new();
            let mut t1 = db.begin().unwrap();
            let mut t2 = db.begin().unwrap();
            t1.isolate(Rules {
                validation: Some(validation),
                waits: false,
                follows: false,
            });
            t2.isolate(Rules {
                validation: Some(validation),
                waits: false,
                follows: false,
            });

            let sp = t1.savepoint();
            let outcome = db
                .put_sorted_fresh_rowid_batch(
                    &mut d1,
                    &mut t1,
                    0,
                    &[(&key1, b"T1-1"), (&key2, b"T1-2")],
                )
                .unwrap();
            assert_eq!(
                outcome,
                super::super::version::BatchInsertOutcome::AllInserted,
                "{validation:?} (durable): batch insert outcome"
            );
            db.rollback_to(&mut d1, &mut t1, sp).unwrap();
            let _ = db.put(&mut d1, &mut t1, 1, &key1, b"T1-b1").unwrap();

            let seen_b1 = db.v.with_tree(1, |vt| {
                vt.read(&db.v.pool, &mut d2, &db.v.clock, &mut t2, &key1)
            });
            assert_eq!(
                seen_b1.unwrap(),
                None,
                "{validation:?} (durable): T2 sees b.1 absent"
            );
            let _ = db.put(&mut d2, &mut t2, 0, &key1, b"T2-a1").unwrap();
            db.commit(t2, &mut d2, db.lane(), false).unwrap();

            let res = db.commit(t1, &mut d1, db.lane(), false);
            assert!(
                matches!(res, Err(LimboError::SerializationFailure)),
                "{validation:?} (durable): expected SerializationFailure after batch SAVEPOINT rollback, got {res:?}"
            );

            // 2b. `Versioned::with_validation(validation)` DB-default (`Rules::default()`).
            let v = super::super::version::Versioned::new(128, 2, |_| cmp())
                .unwrap()
                .with_validation(validation);
            let (a, b) = (0u64, 1u64);
            v.mark_tree_byte_order(a);
            v.mark_tree_byte_order(b);
            let mut d1 = Descender::new();
            let mut d2 = Descender::new();
            let mut t1 = v.clock.begin().unwrap();
            let mut t2 = v.clock.begin().unwrap();
            let sp = t1.savepoint();
            let outcome = v
                .with_tree(a, |vt| {
                    vt.put_sorted_fresh_batch(
                        &v.pool,
                        &mut d1,
                        &v.clock,
                        &mut t1,
                        &[(&key1, b"T1-1"), (&key2, b"T1-2")],
                    )
                })
                .unwrap();
            assert_eq!(
                outcome,
                super::super::version::BatchInsertOutcome::AllInserted,
                "{validation:?} (db-default): batch insert outcome"
            );
            v.rollback_to(&mut t1, sp, &mut d1).unwrap();
            v.with_tree(b, |vt| {
                vt.set(&v.pool, &mut d1, &v.clock, &mut t1, &key1, b"T1-b1")
            })
            .unwrap();
            let seen_b1 = v
                .with_tree(b, |vt| vt.read(&v.pool, &mut d2, &v.clock, &mut t2, &key1))
                .unwrap();
            assert_eq!(
                seen_b1, None,
                "{validation:?} (db-default): T2 sees b.1 absent"
            );
            v.with_tree(a, |vt| {
                vt.set(&v.pool, &mut d2, &v.clock, &mut t2, &key1, b"T2-a1")
            })
            .unwrap();
            v.commit(t2, &mut d2).unwrap();
            let res = v.commit(t1, &mut d1);
            assert!(
                matches!(res, Err(LimboError::SerializationFailure)),
                "{validation:?} (db-default): expected SerializationFailure after batch SAVEPOINT rollback, got {res:?}"
            );
        }

        // Part 3: Budget refusal while preserving FWW-subsumed reads in `rollback_to` must leave
        // the transaction intact (not half-truncated) so rollback is atomic.
        {
            let v = super::super::version::Versioned::new(128, 1, |_| cmp())
                .unwrap()
                .with_budget(16 * 1024);
            let a = 0u64;
            v.mark_tree_byte_order(a);
            let mut d = Descender::new();
            let mut txn = v.clock.begin().unwrap();
            let sp = txn.savepoint();
            let mut keys = Vec::new();
            let mut rows = Vec::new();
            for i in 1i64..=32 {
                keys.push(i.to_be_bytes());
            }
            for k in &keys {
                rows.push((k.as_slice(), b"val".as_slice()));
            }
            let outcome = v
                .with_tree(a, |vt| {
                    vt.put_sorted_fresh_batch(&v.pool, &mut d, &v.clock, &mut txn, &rows)
                })
                .unwrap();
            assert_eq!(
                outcome,
                super::super::version::BatchInsertOutcome::AllInserted
            );
            // Exhaust remaining global budget so `rollback_to`'s read preservation cannot allocate.
            let mut drained = 0u64;
            for step in [4096u64, 512, 64, 16, 1] {
                while v
                    .clock
                    .budget()
                    .credit_budget()
                    .take("test-drain", step)
                    .is_ok()
                {
                    drained += step;
                }
            }
            let redo_before = txn.redo_bytes().len();
            let ops_before = txn.redo_op_count();
            let rb = v.rollback_to(&mut txn, sp, &mut d);
            assert!(
                matches!(rb, Err(LimboError::MemoryBudget(_))),
                "expected MemoryBudget refusal on exhausted budget, got {rb:?}"
            );
            // Transaction redo buffer must remain untouched (no half-applied rollback).
            assert_eq!(txn.redo_bytes().len(), redo_before);
            assert_eq!(txn.redo_op_count(), ops_before);
            // Release drained credit and verify rollback now succeeds cleanly.
            v.clock.budget().credit_budget().give(drained);
            v.rollback_to(&mut txn, sp, &mut d).unwrap();
            assert_eq!(txn.redo_bytes().len(), 0);
            assert_eq!(txn.redo_op_count(), 0);
            v.abort(txn, &mut d).unwrap();
        }

        // Part 4: Concurrent explicit rowid commits prevent a rolling-back writer from rewinding
        // `RowidAllocator` below a concurrently committed rowid (`AC-NS.2.1`), both when the
        // concurrent commit is above the rolled-back range and when it falls inside `(before, after]`.
        {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let c1 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let c2 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            c1.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, u INTEGER UNIQUE)")
                .unwrap();
            c1.execute("INSERT INTO r VALUES (1, 10)").unwrap();

            // c1 reserves rowids 2, 3, 4 in an uncommitted transaction, while c2 commits explicit
            // rowid 10. When c1 rolls back, `max_rowid` stays at 10 so the next auto rowid is 11.
            c1.execute("BEGIN").unwrap();
            c1.execute("INSERT INTO r(u) VALUES (20), (30), (40)")
                .unwrap();
            c2.execute("INSERT INTO r VALUES (10, 99)").unwrap();
            c1.execute("ROLLBACK").unwrap();
            c1.execute("INSERT INTO r(u) VALUES (50)").unwrap();
            assert_eq!(
                sql_rows(&c1, "SELECT id FROM r WHERE u = 50"),
                vec![vec![crate::Value::from_i64(11)]]
            );

            // Concurrent explicit-rowid commit landing strictly inside another transaction's
            // uncommitted range `(11, 1000]`: when `c1` rolls back alone afterwards, `max_rowid`
            // clamps at `c2`'s committed rowid `20` (never rewinding below `20`).
            c1.execute("BEGIN").unwrap();
            c1.execute("INSERT INTO r VALUES (1000, 1000)").unwrap();
            c2.execute("INSERT INTO r VALUES (20, 200)").unwrap();
            c1.execute("ROLLBACK").unwrap();
            c1.execute("INSERT INTO r(u) VALUES (210)").unwrap();
            assert_eq!(
                sql_rows(&c1, "SELECT id FROM r WHERE u = 210"),
                vec![vec![crate::Value::from_i64(21)]]
            );
            assert_eq!(
                sql_rows(&c1, "SELECT id, u FROM r WHERE id = 20"),
                vec![vec![
                    crate::Value::from_i64(20),
                    crate::Value::from_i64(200),
                ]]
            );
        }
    }

    /// AC-NS.2.1: exclusive sole-user `RowidAllocator` rewind prevents P1 self-overwrite of an
    /// acknowledged INSERT, prevents P2 plain-INSERT livelock across `ROLLBACK` and `ROLLBACK TO`,
    /// preserves nested savepoint floors, handles uninitialized negative-rowid tables, scales O(1)
    /// per touched tree across 10,000 explicit rowids, releases `active_users` on bare `Txn::drop`,
    /// and stays race-free under multi-threaded concurrent commits and rollbacks.
    #[test]
    fn rowid_allocator_exclusive_sole_user_rewind_prevents_overwrite_livelock_and_commit_races() {
        let sql_rows = |c: &Arc<crate::Connection>, sql: &str| -> Vec<Vec<crate::Value>> {
            let mut stmt = c.prepare(sql).unwrap();
            stmt.run_collect_rows().unwrap()
        };

        // 1. P1 regression: C1(1000) + C2(explicit 3) + C1 ROLLBACK + C2(auto) -> BOTH of C2's
        //    rows survive with distinct rowids (no silent self-overwrite).
        {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let setup = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            setup
                .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            setup.execute("INSERT INTO t VALUES (1, 'seed')").unwrap();
            setup
                .execute("INSERT INTO t(v) VALUES ('seed-auto')")
                .unwrap();

            let c1 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let c2 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            c1.execute("BEGIN").unwrap();
            c1.execute("INSERT INTO t VALUES (1000, 'c1 far')").unwrap();
            c2.execute("BEGIN").unwrap();
            c2.execute("INSERT INTO t VALUES (3, 'c2 explicit 3')")
                .unwrap();
            c1.execute("ROLLBACK").unwrap();
            c2.execute("INSERT INTO t(v) VALUES ('c2 auto')").unwrap();
            c2.execute("COMMIT").unwrap();

            let fin = sql_rows(&setup, "SELECT id, v FROM t ORDER BY id");
            assert_eq!(fin.len(), 4, "all 4 rows must survive: {fin:?}");
            assert_eq!(fin[2][0], crate::Value::from_i64(3));
            assert_eq!(fin[2][1], crate::Value::build_text("c2 explicit 3"));
            let auto_id = match fin[3][0] {
                crate::Value::Numeric(crate::Numeric::Integer(id)) => id,
                ref other => panic!("expected integer auto rowid, got {other:?}"),
            };
            assert!(auto_id > 3, "auto rowid must be > 3, got {auto_id}");
            assert_eq!(fin[3][1], crate::Value::build_text("c2 auto"));
        }

        // 2. P2 regression (both ROLLBACK and ROLLBACK TO): while C2 stays open holding explicit
        //    rowid 3, C1's rollback must not rewind below 3, and all subsequent single-row and
        //    multi-row auto-rowid INSERTs on C3/C4 must succeed cleanly.
        for use_savepoint in [false, true] {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let setup = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            setup
                .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            setup.execute("INSERT INTO t VALUES (1, 'seed')").unwrap();
            setup
                .execute("INSERT INTO t(v) VALUES ('seed-auto')")
                .unwrap();

            let c1 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let c2 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let c3 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let c4 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();

            c1.execute("BEGIN").unwrap();
            if use_savepoint {
                c1.execute("SAVEPOINT s").unwrap();
            }
            c1.execute("INSERT INTO t VALUES (1000, 'c1 far')").unwrap();
            c2.execute("BEGIN").unwrap();
            c2.execute("INSERT INTO t VALUES (3, 'c2 explicit 3')")
                .unwrap();
            if use_savepoint {
                c1.execute("ROLLBACK TO s").unwrap();
                c1.execute("RELEASE s").unwrap();
                c1.execute("COMMIT").unwrap();
            } else {
                c1.execute("ROLLBACK").unwrap();
            }

            c3.execute("BEGIN").unwrap();
            c3.execute("INSERT INTO t(v) VALUES ('c3 auto')").unwrap();
            c3.execute("COMMIT").unwrap();

            for i in 0..5 {
                c4.execute(format!("INSERT INTO t(v) VALUES ('c4 single {i}')"))
                    .unwrap();
            }
            c4.execute("INSERT INTO t(v) VALUES ('c4 multi a'), ('c4 multi b')")
                .unwrap();
            c2.execute("COMMIT").unwrap();

            let fin = sql_rows(&setup, "SELECT id, v FROM t ORDER BY id");
            assert_eq!(
                fin.len(),
                11,
                "use_savepoint={use_savepoint}: expected 11 surviving rows, got {fin:?}"
            );
            assert_eq!(fin[2][0], crate::Value::from_i64(3));
            assert_eq!(fin[2][1], crate::Value::build_text("c2 explicit 3"));
            for row in &fin[3..] {
                let id = match row[0] {
                    crate::Value::Numeric(crate::Numeric::Integer(id)) => id,
                    ref other => panic!("expected integer id, got {other:?}"),
                };
                assert!(id > 3, "auto-rowid must stay > 3, got {id}");
            }
        }

        // 3. Nested savepoints + repeated `ROLLBACK TO` + sole-user rewind preserves pre-savepoint
        //    rowids while reclaiming post-savepoint gaps.
        {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let c = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            c.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
                .unwrap();

            c.execute("BEGIN").unwrap();
            c.execute("INSERT INTO t VALUES (10, 'pre')").unwrap();
            c.execute("SAVEPOINT s").unwrap();
            c.execute("INSERT INTO t VALUES (1000, 'post')").unwrap();
            c.execute("ROLLBACK TO s").unwrap();
            c.execute("INSERT INTO t(v) VALUES ('auto1')").unwrap();
            assert_eq!(
                sql_rows(&c, "SELECT id FROM t WHERE v = 'auto1'"),
                vec![vec![crate::Value::from_i64(11)]]
            );
            // Second ROLLBACK TO the same savepoint `s` must stay valid and rewind 11 -> 10.
            c.execute("ROLLBACK TO s").unwrap();
            c.execute("INSERT INTO t(v) VALUES ('auto2')").unwrap();
            assert_eq!(
                sql_rows(&c, "SELECT id FROM t WHERE v = 'auto2'"),
                vec![vec![crate::Value::from_i64(11)]]
            );
            // Full ROLLBACK must rewind past 10 back to committed 2.
            c.execute("ROLLBACK").unwrap();
            c.execute("INSERT INTO t(v) VALUES ('after-rb')").unwrap();
            assert_eq!(
                sql_rows(&c, "SELECT id FROM t WHERE v = 'after-rb'"),
                vec![vec![crate::Value::from_i64(3)]]
            );
        }

        // 4. Negative-rowid uninitialized allocator safety: explicit negative rowid observed
        //    before lazy seeding must never collide with subsequent auto-rowid allocations.
        {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let c1 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let c2 = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            c1.execute("CREATE TABLE neg(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            c1.execute("INSERT INTO neg VALUES (-5, 'seed-neg')")
                .unwrap();
            c1.execute("BEGIN").unwrap();
            c1.execute("INSERT INTO neg VALUES (-3, 'c1-neg')").unwrap();
            c2.execute("INSERT INTO neg(v) VALUES ('c2-auto-a'), ('c2-auto-b')")
                .unwrap();
            c1.execute("INSERT INTO neg(v) VALUES ('c1-auto')").unwrap();
            c1.execute("COMMIT").unwrap();
            let fin = sql_rows(&c1, "SELECT id, v FROM neg ORDER BY id");
            assert_eq!(fin.len(), 5, "all 5 rows must survive: {fin:?}");
            assert_eq!(fin[1][0], crate::Value::from_i64(-3));
            assert_eq!(fin[1][1], crate::Value::build_text("c1-neg"));
        }

        // 5. O(1)-per-tree scaling & bare `Txn::drop` release: 10,000 explicit rowid observations
        //    on one table keep `txn.rowid_trees_len() == 1`, and dropping a `Txn` without calling
        //    `commit`/`abort` releases `active_users` so a subsequent lone rollback still rewinds.
        {
            let disk = Arc::new(Simulated::new(17, 1).unwrap());
            let vdb = Database::open(disk, 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();

            // Seed committed rowid 2 and keep allocator initialized.
            let mut seed_txn = vdb.begin().unwrap();
            let _ = vdb
                .v
                .init_and_next_rowid_block_for_txn(&mut seed_txn, 0, Some(2), 0)
                .unwrap();
            vdb.v.observe_rowid_for_txn(&mut seed_txn, 0, 2).unwrap();
            vdb.put(
                &mut d,
                &mut seed_txn,
                0,
                &super::super::cursor::rowid_key(2),
                b"s",
            )
            .unwrap();
            let lane = vdb.lane();
            vdb.commit(seed_txn, &mut d, lane, false).unwrap();

            // Hold a far bump in `holder` so all 10,000 inserts in `obs` stay below `max_rowid`.
            let mut holder = vdb.begin().unwrap();
            vdb.v
                .observe_rowid_for_txn(&mut holder, 0, 100_000)
                .unwrap();

            let mut obs = vdb.begin().unwrap();
            for r in 3..=10_002_i64 {
                vdb.v.observe_rowid_for_txn(&mut obs, 0, r).unwrap();
            }
            assert_eq!(
                obs.rowid_trees_len(),
                1,
                "10,000 explicit rowid observations on one tree must stay O(1) (1 tracked tree)"
            );
            // Bare drop of BOTH `obs` and `holder` (no commit/abort): must release active_users!
            drop(obs);
            drop(holder);

            // Verify active_users returned to 0: a fresh lone txn that allocates and aborts must
            // successfully rewind its own trailing allocation.
            let mut lone = vdb.begin().unwrap();
            let first = match vdb
                .v
                .try_next_rowid_after_for_txn(&mut lone, 0, None)
                .unwrap()
            {
                super::super::version::RowidTryAlloc::Ready(Some((id, _))) => id,
                other => panic!("expected Ready(Some(_)), got {other:?}"),
            };
            vdb.abort(lone, &mut d).unwrap();

            let mut after = vdb.begin().unwrap();
            let second = match vdb
                .v
                .try_next_rowid_after_for_txn(&mut after, 0, None)
                .unwrap()
            {
                super::super::version::RowidTryAlloc::Ready(Some((id, _))) => id,
                other => panic!("expected Ready(Some(_)), got {other:?}"),
            };
            vdb.abort(after, &mut d).unwrap();
            assert_eq!(
                second, first,
                "after bare Txn::drop, lone rollback must rewind trailing auto rowid"
            );
        }

        // 6. Multi-threaded concurrent explicit-rowid commits, auto-rowid inserts, and rollbacks:
        //    zero duplicate rowids, zero lost committed rows, and clean sole-user rewind afterward.
        {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let setup = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            setup
                .execute("CREATE TABLE mt(id INTEGER PRIMARY KEY, tag TEXT)")
                .unwrap();
            setup.execute("INSERT INTO mt VALUES (1, 'seed')").unwrap();

            let barrier = Arc::new(std::sync::Barrier::new(4));
            let mut handles = Vec::new();
            for tid in 0..4_i64 {
                let db_c = Arc::clone(&db);
                let b_c = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || -> Vec<String> {
                    let conn = db_c
                        .connect(crate::ConnectOpts::new().with_versioned_storage())
                        .unwrap();
                    let mut committed_tags = Vec::new();
                    b_c.wait();
                    for iter in 0..40_i64 {
                        match (tid + iter) % 3 {
                            0 => {
                                // Rollback a far explicit rowid to exercise exclusive rewind races.
                                conn.execute("BEGIN").unwrap();
                                let far = 10_000 + tid * 1_000 + iter;
                                if conn
                                    .execute(format!(
                                        "INSERT INTO mt VALUES ({far}, 'rb-{tid}-{iter}')"
                                    ))
                                    .is_ok()
                                {
                                    conn.execute("ROLLBACK").unwrap();
                                } else {
                                    let _ = conn.execute("ROLLBACK");
                                }
                            }
                            1 => {
                                // Explicit committed rowid inside the rolled-back range.
                                let explicit = 100 + tid * 200 + iter;
                                let tag = format!("exp-{tid}-{iter}");
                                if conn
                                    .execute(format!("INSERT INTO mt VALUES ({explicit}, '{tag}')"))
                                    .is_ok()
                                {
                                    committed_tags.push(tag);
                                }
                            }
                            _ => {
                                // Auto-rowid commit (must never collide or silently overwrite).
                                let tag = format!("auto-{tid}-{iter}");
                                if conn
                                    .execute(format!("INSERT INTO mt(tag) VALUES ('{tag}')"))
                                    .is_ok()
                                {
                                    committed_tags.push(tag);
                                }
                            }
                        }
                    }
                    committed_tags
                }));
            }

            let mut expected_tags: std::collections::BTreeSet<String> =
                std::collections::BTreeSet::new();
            expected_tags.insert("seed".to_string());
            for h in handles {
                for tag in h.join().unwrap() {
                    expected_tags.insert(tag);
                }
            }

            let fin = sql_rows(&setup, "SELECT id, tag FROM mt ORDER BY id");
            let actual_tags: std::collections::BTreeSet<String> = fin
                .iter()
                .map(|r| match &r[1] {
                    crate::Value::Text(t) => t.as_str().to_string(),
                    other => panic!("expected text tag, got {other:?}"),
                })
                .collect();
            assert_eq!(
                actual_tags, expected_tags,
                "every acknowledged committed insert must survive without loss or overwrite"
            );

            // All threads done -> active_users == 0: verify sole-user rewind still works!
            setup.execute("BEGIN").unwrap();
            setup
                .execute("INSERT INTO mt(tag) VALUES ('probe-rb')")
                .unwrap();
            let probe_id = match sql_rows(&setup, "SELECT id FROM mt WHERE tag = 'probe-rb'")[0][0]
            {
                crate::Value::Numeric(crate::Numeric::Integer(id)) => id,
                ref other => panic!("expected integer id, got {other:?}"),
            };
            setup.execute("ROLLBACK").unwrap();
            setup
                .execute("INSERT INTO mt(tag) VALUES ('probe-commit')")
                .unwrap();
            let commit_id =
                match sql_rows(&setup, "SELECT id FROM mt WHERE tag = 'probe-commit'")[0][0] {
                    crate::Value::Numeric(crate::Numeric::Integer(id)) => id,
                    ref other => panic!("expected integer id, got {other:?}"),
                };
            assert_eq!(
                commit_id, probe_id,
                "after concurrent workload finishes, lone rollback must still rewind cleanly"
            );
        }
    }

    /// AC-NS.2.1, T-T1.3.1: keep the group-commit flusher looping for a durable waiter it has
    /// already served (the waiter still counted, as one waking from its wait is) while ten
    /// commits that asked for no durability (`PRAGMA synchronous = OFF`) publish, then let the
    /// waiter go. Expect the flusher to park without flushing them, and to flush them once a
    /// waiter asks for the newest of them.
    #[test]
    fn flusher_looping_for_a_served_waiter_leaves_unrequested_commits_buffered() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let cmp = || -> Comparator { Box::new(|a: &[u8], b: &[u8]| a.cmp(b)) };
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"served", b"v").unwrap();
        let (served, _, _) = db
            .commit_opt_with_routed_returning_scratch(
                t,
                &mut d,
                CommitDurability::GroupFlusher,
                None::<fn() -> Result<()>>,
            )
            .unwrap();
        db.wait_durable(served).unwrap();
        let flusher = Arc::clone(db.durable_flusher.get().unwrap());

        flusher.sync_waiters.fetch_add(1, Ordering::SeqCst);
        flusher.kick_if_sleeping();
        let stats_before = db.durable_flusher_stats();
        let log_before = db.log_counters();
        let lane = db.lane();
        let mut newest_off = served;
        for k in 0..10u8 {
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &[b'o', k], b"off").unwrap();
            newest_off = db.commit(t, &mut d, lane, false).unwrap();
        }
        flusher.sync_waiters.fetch_sub(1, Ordering::SeqCst);
        loop {
            let parked = flusher.work.lock();
            if flusher.is_sleeping() {
                break;
            }
            drop(parked);
            std::thread::yield_now();
        }

        assert_eq!(
            db.durable_flusher_stats(),
            stats_before,
            "the flusher flushed commits nobody asked to make durable"
        );
        assert_eq!(db.log_counters(), log_before, "the redo log was flushed");
        assert!(db.v.clock.durable_published() < newest_off);

        db.wait_durable(newest_off).unwrap();
        assert_eq!(
            db.durable_flusher_stats().flushes,
            stats_before.flushes + 1,
            "a waiter for the newest OFF commit took one flush"
        );
        assert!(db.v.clock.durable_published() >= newest_off);
    }

    /// Counts its wakes and lets a test wait for the next one.
    #[derive(Default)]
    struct Signal {
        woken: parking_lot::Mutex<u32>,
        cv: parking_lot::Condvar,
    }

    impl std::task::Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            *self.woken.lock() += 1;
            self.cv.notify_all();
        }
    }

    impl Signal {
        fn woken(&self) -> u32 {
            *self.woken.lock()
        }

        fn wait_for(&self, wakes: u32) {
            let mut woken = self.woken.lock();
            while *woken < wakes {
                self.cv.wait(&mut woken);
            }
        }
    }

    /// The flusher, started and parked at the top of its loop: nothing flushes or wakes until
    /// [`release_flusher`].
    fn held_flusher(db: &Arc<Database>) -> Arc<DurableFlusher> {
        let flusher = Arc::clone(db.durable_flusher());
        flusher.hold_for_test();
        flusher
    }

    fn release_flusher(flusher: &DurableFlusher) {
        flusher.work.lock().held = false;
        flusher.work_cv.notify_all();
    }

    /// Wakers registered in every shard.
    fn registered_wakers(flusher: &DurableFlusher) -> usize {
        flusher
            .waker_shards
            .iter()
            .map(|shard| shard.wakers.lock().len())
            .sum()
    }

    /// One row committed to tree 0 without waiting for durability: its timestamp.
    fn commit_row(db: &Database, key: &[u8]) -> Ts {
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, key, b"v").unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap()
    }

    /// One row committed to tree 0 that nobody asked to make durable: its timestamp.
    fn undurable_commit(db: &Database, key: &[u8]) -> Ts {
        let ts = commit_row(db, key);
        assert!(db.v.clock.durable_published() < ts);
        ts
    }

    /// AC-T1.1.1, T-T1.3.1: with the flusher held, commit a row acknowledged before it is durable.
    /// Expect it owed to later readers and not durable; on release, durable with no waiter.
    #[test]
    fn a_commit_flushed_behind_becomes_durable_with_nobody_waiting() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = held_flusher(&db);
        let ts = commit_row(&db, b"behind");
        db.flush_behind(ts);
        assert_eq!(db.unflushed_external_ts(), ts);
        assert!(db.v.clock.durable_published() < ts);
        assert!(!flusher.has_waiters());
        let mut advances = db.subscribe_durable_advance();
        release_flusher(&flusher);
        assert!(advances.wait_through(ts).unwrap() >= ts);
    }

    /// AC-T1.1.1, T-T1.3.1: once the flusher sleeps, commit a row and ask for its flush without
    /// waking the flusher, as a stop that comes between the two finds it, then stop it. Expect the
    /// commit durable: a clean close loses nothing acknowledged before it was.
    #[test]
    fn a_stop_flushes_what_was_asked_for_while_the_flusher_slept() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = Arc::clone(db.durable_flusher());
        loop {
            let asleep = flusher.work.lock();
            if flusher.is_sleeping() {
                break;
            }
            drop(asleep);
            std::thread::yield_now();
        }
        let ts = undurable_commit(&db, b"late");
        flusher.request(&db, ts);
        assert!(db.v.clock.durable_published() < ts);
        db.stop_durable_flusher();
        assert!(db.v.clock.durable_published() >= ts);
    }

    /// T-T1.3.1: 32 threads each commit 16 rows without durability and wait for each with a
    /// waker of their own, racing one another's flushes and the running flusher. Expect every
    /// `Ok(false)` woken, every commit durable once its waiter goes on, and no waker left.
    #[test]
    fn racing_registrations_lose_no_wakeup_and_leave_no_waker() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = Arc::clone(db.durable_flusher());
        let threads: Vec<_> = (0..32u8)
            .map(|thread| {
                let db = Arc::clone(&db);
                std::thread::spawn(move || {
                    let mut waited = 0u32;
                    for round in 0..16u8 {
                        let ts = commit_row(&db, &[thread, round]);
                        let signal = Arc::new(Signal::default());
                        let waker = Waker::from(Arc::clone(&signal));
                        let registered = !db.register_durable_waker(ts, &waker).unwrap();
                        if registered {
                            signal.wait_for(1);
                            waited += 1;
                        }
                        assert!(db.v.clock.durable_published() >= ts);
                        assert_eq!(signal.woken(), u32::from(registered));
                    }
                    waited
                })
            })
            .collect();
        let waited: u32 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        assert!(
            waited > 0,
            "no registration ever waited: the race was not run"
        );
        assert_eq!(registered_wakers(&flusher), 0);
    }

    /// W18B / T-T1.3.1: 16 concurrent submitters repeatedly race `DurableFlusher`'s sleep/wake
    /// boundary (sleeping -> waking -> awake) across alternating idle-sleep and burst rounds using
    /// both async wakers and blocking waiters. Proves the 3-state Dekker `kick_if_sleeping`
    /// protocol loses zero wakeups and leaves zero dangling wakers.
    #[test]
    fn w18b_dekker_three_state_kick_loses_zero_wakeups_under_burst_sleep_races() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = Arc::clone(db.durable_flusher());
        let workers = 16usize;
        let rounds = 40u32;
        let barrier = Arc::new(std::sync::Barrier::new(workers + 1));
        let done = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..workers)
            .map(|tid| {
                let db = Arc::clone(&db);
                let barrier = Arc::clone(&barrier);
                let done = Arc::clone(&done);
                std::thread::spawn(move || {
                    for round in 0..rounds {
                        barrier.wait();
                        let key = [
                            u8::try_from(tid).unwrap(),
                            u8::try_from(round & 0xff).unwrap(),
                        ];
                        let ts = commit_row(&db, &key);
                        if (tid + round as usize).is_multiple_of(2) {
                            let signal = Arc::new(Signal::default());
                            let waker = Waker::from(Arc::clone(&signal));
                            if !db.register_durable_waker(ts, &waker).unwrap() {
                                signal.wait_for(1);
                            }
                        } else {
                            db.wait_durable(ts).unwrap();
                        }
                        assert!(db.v.clock.durable_published() >= ts);
                        done.fetch_add(1, Ordering::Relaxed);
                        barrier.wait();
                    }
                })
            })
            .collect();

        let mut slept_rounds = 0u32;
        for _ in 0..rounds {
            // Wait until the flusher actually enters SLEEPING before unleashing the next 16-way
            // thundering-herd burst so every round hammers the exact SLEEPING -> WAKING CAS race.
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                {
                    let _g = flusher.work.lock();
                    if flusher.is_sleeping() {
                        slept_rounds += 1;
                        break;
                    }
                }
                assert!(
                    Instant::now() < deadline,
                    "flusher failed to reach SLEEPING before burst"
                );
                std::thread::yield_now();
            }
            barrier.wait();
            barrier.wait();
        }
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(slept_rounds, rounds);
        assert_eq!(done.load(Ordering::Relaxed), workers * rounds as usize);
        assert_eq!(registered_wakers(&flusher), 0);
    }

    /// T-T1.3.1: hold the flusher, commit without durability, register a waker for it. Expect
    /// `Ok(false)` and the waker kept; on release, one wake, the commit durable and no waker left.
    #[test]
    fn a_waker_registered_while_the_flusher_is_held_is_woken_once_on_release() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = held_flusher(&db);
        let ts = undurable_commit(&db, b"k");
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));

        assert!(!db.register_durable_waker(ts, &waker).unwrap());
        assert_eq!(registered_wakers(&flusher), 1);
        assert_eq!(signal.woken(), 0, "woken while the flusher was held");

        release_flusher(&flusher);
        signal.wait_for(1);
        assert!(db.v.clock.durable_published() >= ts);
        assert_eq!(registered_wakers(&flusher), 0);
        assert!(db.register_durable_waker(ts, &waker).unwrap());
        assert_eq!(registered_wakers(&flusher), 0);
        assert_eq!(signal.woken(), 1);
    }

    /// The flusher, paused in its idle loop after its wake and before its sleep, the window a
    /// flush on another thread lands in unseen by that wake. Sending on the returned channel (or
    /// dropping it) lets the flusher go on.
    fn flusher_paused_after_idle_wake(
        db: &Arc<Database>,
    ) -> (Arc<DurableFlusher>, std::sync::mpsc::Sender<()>) {
        let flusher = held_flusher(db);
        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        *flusher.after_idle_wake.lock() = Some(Box::new(move || {
            paused_tx.send(()).unwrap();
            let _ = go_rx.recv();
        }));
        release_flusher(&flusher);
        paused_rx.recv().unwrap();
        (flusher, go_tx)
    }

    /// T-T1.3.1: pause the flusher between its idle wake and its sleep, register a waker for an
    /// undurable commit, then flush through it on this thread. Expect the waker woken by that
    /// flush before the flusher goes on, and no waker left.
    #[test]
    fn a_flush_while_the_flusher_is_between_wake_and_sleep_wakes_a_registered_waker() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let (flusher, go) = flusher_paused_after_idle_wake(&db);
        let ts = undurable_commit(&db, b"k");
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        assert!(!db.register_durable_waker(ts, &waker).unwrap());

        db.flush_durable_through(ts).unwrap();
        assert!(db.v.clock.durable_published() >= ts);
        assert_eq!(signal.woken(), 1, "the flush left its waker parked");
        assert_eq!(registered_wakers(&flusher), 0);
        go.send(()).unwrap();
    }

    /// T-T1.3.1: pause the flusher between its idle wake and its sleep, park a blocking waiter on
    /// an undurable commit, then flush through it on this thread. Expect the waiter to return
    /// `Ok` while the flusher is still paused.
    #[test]
    fn a_flush_while_the_flusher_is_between_wake_and_sleep_wakes_a_blocking_waiter() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let (flusher, go) = flusher_paused_after_idle_wake(&db);
        let ts = undurable_commit(&db, b"k");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let waiter = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let waited = db.wait_durable(ts);
                done_tx.send(()).unwrap();
                waited
            })
        };
        while flusher.parked_sync_waiters.load(Ordering::SeqCst) == 0 {
            std::thread::yield_now();
        }
        // The waiter holds `work` until `done_cv.wait` lets it go: once this lock is taken, it
        // is parked.
        drop(flusher.work.lock());

        db.flush_durable_through(ts).unwrap();
        done_rx.recv().unwrap();
        waiter.join().unwrap().unwrap();
        assert!(db.v.clock.durable_published() >= ts);
        go.send(()).unwrap();
    }

    /// T-T1.3.1: pause the flusher between its idle wake and its sleep, register a waker, then
    /// move `durable_visible` past it with no wake of its own. Expect the flusher, let go, to see
    /// the move before it sleeps and wake the waker.
    #[test]
    fn the_flusher_wakes_waiters_a_durable_advance_left_before_it_sleeps() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let (flusher, go) = flusher_paused_after_idle_wake(&db);
        let ts = undurable_commit(&db, b"k");
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        assert!(!db.register_durable_waker(ts, &waker).unwrap());
        db.redo.sync_all_arc(&db.disk, ts).unwrap();
        db.v.clock.advance_durable(ts);
        assert_eq!(signal.woken(), 0);

        go.send(()).unwrap();
        signal.wait_for(1);
        assert_eq!(registered_wakers(&flusher), 0);
    }

    /// T-T1.3.1: pause the flusher between its idle wake and its sleep, while it holds a handle
    /// on the database, and drop every other handle, so the flusher's is the last. Expect the
    /// flusher, let go, to tear the database down and end, not deadlock in that teardown's stop.
    #[test]
    fn a_flusher_holding_the_last_database_handle_ends_when_let_go() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let (flusher, go) = flusher_paused_after_idle_wake(&db);
        drop(db);

        go.send(()).unwrap();
        let (ended_tx, ended_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || ended_tx.send(flusher.wait_cycle_ended_for_test()));
        // A bound on a hang only: a deadlocked flusher never ends.
        assert_eq!(
            ended_rx.recv_timeout(std::time::Duration::from_secs(60)),
            Ok(true),
            "the flusher did not end"
        );
    }

    /// T-T1.3.1: a group-flusher commit, which collects nothing inline, awaited by a registered
    /// waker. Expect the flusher's flush to wake the waker and the background collector, whose
    /// next cycle collects.
    #[test]
    fn a_flush_that_wakes_a_waker_wakes_the_background_collector() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        db.enable_background_checkpoint();
        let bg = Arc::clone(&db.bg_checkpoint.get().unwrap().state);
        let mut d = Descender::new();
        let flusher = held_flusher(&db);
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"k", b"v").unwrap();
        let (ts, _, _) = db
            .commit_opt_with_routed_returning_scratch(
                t,
                &mut d,
                CommitDurability::GroupFlusher,
                None::<fn() -> Result<()>>,
            )
            .unwrap();
        let generation = bg.inner.lock().generation;
        let runs = db.collections().runs;
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));

        assert!(!db.register_durable_waker(ts, &waker).unwrap());
        release_flusher(&flusher);
        signal.wait_for(1);
        let mut inner = bg.inner.lock();
        // A bound on a hang only: a collector nothing woke never runs.
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        while inner.generation == generation {
            assert!(
                !bg.done_cv.wait_until(&mut inner, deadline).timed_out(),
                "the flush left the background collector asleep"
            );
        }
        drop(inner);
        assert!(db.collections().runs > runs);
    }

    /// W50-2a: sustained `SyncMode::Async` (`CommitDurability::Deferred` + `record_unflushed_external`)
    /// overwrites while the durable flusher is busy must wake background collection once sealed
    /// undo segment bytes grow relative to live active undo bytes, keeping steady-state undo
    /// memory strictly bounded and returning budget to 0 on drop.
    #[test]
    fn w50_2a_sync_async_wakes_bg_collect_and_bounds_undo_slab_memory() {
        let _global = super::super::memory::test_global_memory_lock();
        let disk = Arc::new(Simulated::new(256, 1).unwrap());
        let db = Arc::new(Database::open(disk, 64 << 20, 1, cmp).unwrap());
        db.enable_background_checkpoint();
        let bg = Arc::clone(&db.bg_checkpoint.get().unwrap().state);
        // Hold the durable flusher to simulate an in-flight slow F_FULLFSYNC while SyncMode::Async
        // writers continuously overwrite rows at high throughput.
        let flusher = held_flusher(&db);
        db.v.clock.enter_deferred_writer();

        let mut d = Descender::new();
        let payload_len = 512usize;
        let keys: Vec<Vec<u8>> = (0..16u32)
            .map(|i| format!("async_key_{i:04}").into_bytes())
            .collect();

        // Seed 16 rows first.
        for (i, k) in keys.iter().enumerate() {
            let mut t = db.begin().unwrap();
            let val = vec![u8::try_from(i & 0xFF).unwrap(); payload_len];
            db.put(&mut d, &mut t, 0, k, &val).unwrap();
            let (ts, _, _) = db
                .commit_opt_with_routed_returning_scratch(
                    t,
                    &mut d,
                    CommitDurability::Deferred,
                    None::<fn() -> Result<()>>,
                )
                .unwrap();
            db.record_unflushed_external(ts);
        }

        let runs_before = db.collections().runs;
        let ckpts_before = db.background_checkpoints();
        let gen_before = bg.inner.lock().generation;
        // Represent a live 64 MiB checkpointed dataset so checkpointing is NOT due during the
        // burst — background collection MUST be woken directly by SyncMode::Async sealed undo
        // growth rather than piggybacking on a redo checkpoint!
        db.checkpointed.store(64 << 20, Ordering::Release);

        // Run sustained overwrites creating many sealed undo segments (total undo bytes >> active
        // segment footprint) while the durable flusher stays held!
        let rounds = 128usize;
        for round in 0..rounds {
            for (i, k) in keys.iter().enumerate() {
                let mut t = db.begin().unwrap();
                let byte = u8::try_from((round + i) & 0xFF).unwrap();
                let val = vec![byte; payload_len];
                db.put(&mut d, &mut t, 0, k, &val).unwrap();
                let (ts, _, _) = db
                    .commit_opt_with_routed_returning_scratch(
                        t,
                        &mut d,
                        CommitDurability::Deferred,
                        None::<fn() -> Result<()>>,
                    )
                    .unwrap();
                db.record_unflushed_external(ts);
            }
        }

        // Wait on bg_checkpoint condvar for at least one background collection woken directly by
        // SyncMode::Async commits (not the held flusher or a checkpoint!).
        let mut inner = bg.inner.lock();
        let deadline = Instant::now() + std::time::Duration::from_secs(2);
        while inner.generation == gen_before {
            assert!(
                !bg.done_cv.wait_until(&mut inner, deadline).timed_out(),
                "SyncMode::Async overwrites failed to wake background collector while flusher held"
            );
        }
        drop(inner);

        assert_eq!(
            db.background_checkpoints(),
            ckpts_before,
            "collector must wake without waiting for a checkpoint"
        );
        assert!(
            db.collections().runs > runs_before,
            "background collector must run during SyncMode::Async overwrite burst"
        );

        let total_written_undo_bytes = u64::try_from(
            rounds * keys.len() * (super::super::undo_slab::RECORD_HEADER_BYTES + payload_len),
        )
        .unwrap();
        let held_after = db.v.clock.budget().held();
        assert!(
            held_after < total_written_undo_bytes / 2,
            "steady-state held budget ({held_after} B) must stay bounded well below total undo written ({total_written_undo_bytes} B)"
        );

        db.v.clock.leave_deferred_writer();
        release_flusher(&flusher);
        db.stop_background_checkpoint();
        let upstream = Arc::clone(db.v.clock.budget().credit_budget());
        drop(bg);
        drop(flusher);
        drop(db);
        assert_eq!(
            upstream.global_used(),
            0,
            "dropping Database must return exact 0 held budget bytes"
        );
    }

    /// T-T1.3.1: the commit becomes durable between the registration's first check and its push
    /// (the Dekker re-check's window), with the flusher held so nothing drains the shard. Expect
    /// `Ok(true)` and no waker left registered or woken.
    #[test]
    fn a_registration_whose_recheck_finds_its_commit_durable_leaves_no_waker() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = held_flusher(&db);
        let ts = undurable_commit(&db, b"k");
        let flushing = Arc::clone(&db);
        *flusher.before_push.lock() = Some(Box::new(move || {
            flushing.flush_durable_through(ts).unwrap();
        }));
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));

        assert!(db.register_durable_waker(ts, &waker).unwrap());
        assert_eq!(
            registered_wakers(&flusher),
            0,
            "a waker pinned past Ok(true)"
        );
        assert!(flusher
            .waker_shards
            .iter()
            .all(|shard| !shard.has_waiters.load(Ordering::SeqCst)));
        release_flusher(&flusher);
        assert_eq!(signal.woken(), 0);
    }

    /// T-T1.3.1: a waker shared with a statement already waiting for a later commit is lowered by
    /// a registration whose re-check then finds its own commit durable. Expect the shared entry
    /// back at the later commit, kept, and woken once that commit is durable.
    #[test]
    fn a_shared_waker_lowered_by_a_registration_that_need_not_wait_is_restored() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = held_flusher(&db);
        let early = undurable_commit(&db, b"a");
        let late = undurable_commit(&db, b"b");
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        assert!(!db.register_durable_waker(late, &waker).unwrap());
        let flushing = Arc::clone(&db);
        *flusher.before_push.lock() = Some(Box::new(move || {
            flushing.flush_durable_through(early).unwrap();
        }));

        assert!(db.register_durable_waker(early, &waker).unwrap());
        let kept: Vec<Ts> = flusher
            .waker_shards
            .iter()
            .flat_map(|shard| {
                shard
                    .wakers
                    .lock()
                    .iter()
                    .map(|(ts, _)| *ts)
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(kept, vec![late]);

        release_flusher(&flusher);
        signal.wait_for(1);
        assert!(db.v.clock.durable_published() >= late);
        assert_eq!(registered_wakers(&flusher), 0);
    }

    /// T-T1.3.1: the redo log is poisoned between the registration's first check and its push,
    /// with the flusher held. Expect the poison's typed I/O error and no waker left registered.
    #[test]
    fn a_registration_whose_recheck_finds_the_log_poisoned_leaves_no_waker() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = held_flusher(&db);
        let ts = undurable_commit(&db, b"k");
        let poisoning = Arc::clone(&db);
        *flusher.before_push.lock() = Some(Box::new(move || {
            poisoning.redo.poison(&LimboError::CompletionError(
                crate::error::CompletionError::IOError(std::io::ErrorKind::Other, "held flush"),
            ));
        }));
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));

        let got = db.register_durable_waker(ts, &waker);
        assert!(
            matches!(
                got,
                Err(LimboError::CompletionError(
                    crate::error::CompletionError::IOError(std::io::ErrorKind::Other, "held flush")
                ))
            ),
            "{got:?}"
        );
        assert_eq!(registered_wakers(&flusher), 0, "a waker pinned past Err");
        release_flusher(&flusher);
    }

    /// T-T1.3.1: a waker waits on a held flusher; the disk's sync barrier is armed to fail and
    /// the flusher released. Expect the waker woken once, none left registered, and the next
    /// registration refused with the disk's typed I/O error, leaving none registered.
    #[test]
    fn a_flush_failing_under_a_waiter_wakes_it_and_refuses_the_next_registration() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk.clone(), 2_000, 1, cmp).unwrap());
        let flusher = held_flusher(&db);
        let ts = undurable_commit(&db, b"k");
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        assert!(!db.register_durable_waker(ts, &waker).unwrap());

        disk.inject_fault_after(
            0,
            crate::storage::versioned::io_ring::FaultStage::SyncBarrier,
        );
        release_flusher(&flusher);
        signal.wait_for(1);
        assert!(db.v.clock.durable_published() < ts);
        assert_eq!(registered_wakers(&flusher), 0);

        let again = db.register_durable_waker(ts, &waker);
        assert!(
            matches!(again, Err(LimboError::CompletionError(_))),
            "{again:?}"
        );
        assert_eq!(registered_wakers(&flusher), 0);
        assert_eq!(signal.woken(), 1);
    }
}

/// A reserved `Op::EpochSeal` is unsettled until it is on disk: no commit past it is acknowledged
/// durable, and no flush writes lane 0 past it, before the seal itself (`T-T1.3.1`). Each test
/// reserves the seal the way the group flusher does and stops there, as a flusher still inside
/// its `write_sync` would, then cuts power.
#[cfg(test)]
mod seal_settlement_tests {
    use super::*;
    use crate::error::CompletionError;
    use crate::storage::versioned::disk::Simulated;
    use std::collections::BTreeMap;

    fn cmp() -> Comparator {
        Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
    }

    fn rows(db: &Database) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        let all = db.scan(&mut d, &snap, 0, None, usize::MAX).unwrap();
        db.close_snapshot(snap);
        all.into_iter().collect()
    }

    /// A group-flusher commit on the parallel epoch path, leaving `epoch_base + 1` empty in the log.
    fn parallel_commit(db: &Database, d: &mut Descender, key: &[u8]) -> Ts {
        let mut p = db.begin().unwrap();
        db.put(d, &mut p, 0, key, b"1").unwrap();
        let (ts, _, _) = db
            .commit_opt_with_routed_returning_scratch(
                p,
                d,
                CommitDurability::GroupFlusher,
                None::<fn() -> Result<()>>,
            )
            .unwrap();
        assert!(
            db.v.clock.has_unsealed_epoch(),
            "parallel epoch path not taken"
        );
        ts
    }

    fn reserve_seal(db: &Database) -> (Ts, (Ts, Ts)) {
        let (sealed_ts, seal) = {
            let _gate_shared = db.gate.read();
            db.reserve_seal().unwrap()
        };
        (
            sealed_ts,
            seal.expect("the flusher holds an unwritten seal"),
        )
    }

    fn non_zero_lane(db: &Database) -> LaneId {
        (0..64)
            .map(|_| db.lane())
            .find(|l| *l != LaneId::zero())
            .expect("a non-zero lane")
    }

    /// T-T1.3.1: a `SyncInline` commit acknowledged while another flush holds a reserved, unwritten
    /// seal survives a power cut: the commit writes the seal itself instead of skipping it.
    #[test]
    fn sync_inline_ack_during_reserved_seal_survives_power_cut() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let acked_ts;
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            parallel_commit(&db, &mut d, b"par");
            let seal_guard = db.seal_flush_lock.lock();
            let (sealed_ts, _) = reserve_seal(&db);
            assert!(db.v.clock.has_reserved_seal());
            let lane = non_zero_lane(&db);
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"acked", b"durable").unwrap();
            acked_ts = db.commit(t, &mut d, lane, true).unwrap();
            assert!(acked_ts > sealed_ts);
            assert!(db.v.clock.durable_published() >= acked_ts);
            disk.power_cut().unwrap();
            drop(seal_guard);
            std::mem::forget(db);
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"acked".as_slice()).map(Vec::as_slice),
            Some(b"durable".as_slice()),
            "acknowledged SyncInline commit {acked_ts} lost behind an unwritten seal"
        );
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice())
        );
    }

    /// T-T1.3.1, T-NS.2.4: a point commit takes the parallel epoch path whatever its row's size (a
    /// row LZ4 compresses on the stack, one it compresses in heap scratch, one it can't compress),
    /// and the row is recovered intact after a power cut and again after a clean reopen.
    #[test]
    fn point_commits_of_any_row_size_take_the_parallel_path_and_recover() {
        let noise = |len: usize| -> Vec<u8> {
            let mut x = 0x9e37_79b9_7f4a_7c15u64;
            (0..len)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x.to_le_bytes()[0]
                })
                .collect()
        };
        let cases: [(&[u8], Vec<u8>); 3] = [
            (b"stack", noise(600)),
            (b"heap-lz4", b"amphora ".repeat(512)),
            (b"heap-raw", noise(4096)),
        ];
        for (key, value) in cases {
            let disk = Arc::new(Simulated::new(5, 2).unwrap());
            {
                let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
                let mut d = Descender::new();
                let mut p = db.begin().unwrap();
                db.put(&mut d, &mut p, 0, key, &value).unwrap();
                db.commit_opt_with_routed_returning_scratch(
                    p,
                    &mut d,
                    CommitDurability::GroupFlusher,
                    None::<fn() -> Result<()>>,
                )
                .unwrap();
                assert!(
                    db.v.clock.has_unsealed_epoch(),
                    "a {}-byte row left the parallel epoch path",
                    value.len()
                );
                let lane = non_zero_lane(&db);
                let mut t = db.begin().unwrap();
                db.put(&mut d, &mut t, 0, b"sync", b"1").unwrap();
                db.commit(t, &mut d, lane, true).unwrap();
                disk.power_cut().unwrap();
                std::mem::forget(db);
            }
            for open in ["after the power cut", "after a clean reopen"] {
                let got = rows(&Database::open(disk.clone(), 2_000, 1, cmp).unwrap());
                assert_eq!(
                    got.get(key).map(Vec::as_slice),
                    Some(value.as_slice()),
                    "{}-byte row lost {open}",
                    value.len()
                );
            }
        }
    }

    /// T-T1.3.1: while a reserved `Op::EpochSeal` is not yet on disk, `Database::durable()` reports
    /// none of the epoch it seals durable, even with every redo lane holding the epoch's records
    /// and the seal's timestamp advertised (the window between the seal flush's data flush and its
    /// seal write); once the seal is on disk, the epoch is durable.
    #[test]
    fn durable_stays_below_an_epoch_until_its_seal_is_on_disk() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let pts = parallel_commit(&db, &mut d, b"par");
        let _seal_guard = db.seal_flush_lock.lock();
        let (sealed_ts, seal) = reserve_seal(&db);
        db.redo
            .sync_all_arc(&db.disk, sealed_ts.saturating_sub(1))
            .unwrap();
        db.redo.note_published(sealed_ts);
        assert!(
            db.durable() < pts,
            "commit {pts} reported durable before the seal {sealed_ts} sealing it is on disk"
        );
        db.redo
            .sync_all_arc_with_seal(&db.disk, sealed_ts, Some(seal))
            .unwrap();
        db.v.clock.settle_seal(sealed_ts);
        db.v.clock.advance_durable(sealed_ts);
        assert!(db.durable() >= pts);
    }

    /// §16.6, AC-NS.2.1: a cursor's put (`put_on_vtree`, SQL INSERT/UPDATE) and insert-if-absent
    /// (`put_if_absent_on_vtree`) of a row whose column 1 is escrowed. Expect each refused
    /// `InvalidArgument`, and the row to read back as committed.
    #[test]
    fn a_cursor_write_of_an_escrowed_row_is_refused() {
        let disk = Arc::new(Simulated::new(11, 1).unwrap());
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let values = [
            crate::types::Value::from_i64(1),
            crate::types::Value::from_i64(100),
        ];
        let row = crate::types::ImmutableRecord::from_values(values.iter(), values.len())
            .unwrap()
            .get_payload()
            .to_vec();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"K", &row).unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        db.v.enable_escrow(1).unwrap();
        db.register_escrow_column(&mut d, 0, b"K", 1, IntDomain::Int8)
            .unwrap()
            .unwrap();
        let tree = db.user_tree(0).unwrap();
        let mut txn = db.begin().unwrap();
        let held = db.v.tree_arc(tree, &txn.snapshot()).unwrap();
        assert!(matches!(
            db.put_on_vtree(&held, &mut d, &mut txn, b"K", b"other", None),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            db.put_if_absent_on_vtree(&held, &mut d, &mut txn, b"K", b"other", 0),
            Err(LimboError::InvalidArgument(_))
        ));
        db.abort(txn, &mut d).unwrap();
        let snap = db.snapshot().unwrap();
        assert_eq!(db.get(&mut d, &snap, 0, b"K").unwrap(), Some(row));
        db.close_snapshot(snap);
    }

    /// AC-NS.2.1: a transaction dropped without commit or abort after an inline insert leaves no
    /// trace a checkpoint trips on after its status slab has long retired, and the reopened
    /// database holds none of its rows.
    #[test]
    fn a_dropped_inline_insert_never_blocks_checkpoints_or_survives_reopen() {
        let disk = Arc::new(Simulated::new(7, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let tree = db.user_tree(0).unwrap();
            let mut dropped = db.begin().unwrap();
            let held = db.v.tree_arc(tree, &dropped.snapshot()).unwrap();
            let inserted = db
                .put_if_absent_on_vtree(&held, &mut d, &mut dropped, b"K", b"dropped", 0)
                .unwrap();
            assert!(inserted);
            drop(dropped);
            for i in 0..4_096u32 {
                let mut t = db.begin().unwrap();
                db.put(&mut d, &mut t, 0, &i.to_be_bytes(), b"v").unwrap();
                db.commit(t, &mut d, db.lane(), false).unwrap();
            }
            db.sync_through(db.v.clock.published()).unwrap();
            db.checkpoint().unwrap();
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(got.len(), 4_096);
        assert!(!got.contains_key(b"K".as_slice()));
    }

    /// AC-NS.2.1: a transaction dropped without commit or abort after an inline insert leaves a
    /// key that a live read finds absent after every status slab has recycled, that a new insert
    /// takes, and that the new insert keeps through a checkpoint and reopen.
    #[test]
    fn a_dropped_inline_insert_reads_absent_live_after_its_slab_recycles() {
        let disk = Arc::new(Simulated::new(7, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let tree = db.user_tree(0).unwrap();
            let mut dropped = db.begin().unwrap();
            let held = db.v.tree_arc(tree, &dropped.snapshot()).unwrap();
            let inserted = db
                .put_if_absent_on_vtree(&held, &mut d, &mut dropped, b"K", b"dropped", 0)
                .unwrap();
            assert!(inserted);
            drop(dropped);
            for i in 0..5_000u32 {
                let mut t = db.begin().unwrap();
                db.put(&mut d, &mut t, 0, &i.to_be_bytes(), b"v").unwrap();
                db.commit(t, &mut d, db.lane(), false).unwrap();
            }
            let reader = db.begin().unwrap();
            assert_eq!(db.get(&mut d, &reader.snapshot(), 0, b"K").unwrap(), None);
            drop(reader);
            let mut again = db.begin().unwrap();
            assert_eq!(db.put(&mut d, &mut again, 0, b"K", b"kept").unwrap(), None);
            db.commit(again, &mut d, db.lane(), false).unwrap();
            let reader = db.begin().unwrap();
            assert_eq!(
                db.get(&mut d, &reader.snapshot(), 0, b"K").unwrap(),
                Some(b"kept".to_vec())
            );
            drop(reader);
            db.sync_through(db.v.clock.published()).unwrap();
            db.checkpoint().unwrap();
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(got.len(), 5_001);
        assert_eq!(
            got.get(b"K".as_slice()).map(Vec::as_slice),
            Some(b"kept".as_slice())
        );
    }

    /// AC-NS.2.1: a transaction dropped without commit or abort after a put that gave a fresh key
    /// a version head (not an inline cell), then 5,000 commits that recycle status slabs, then
    /// collection. Expect: the key reads absent before and after collection, and a later put of
    /// it commits and reads back.
    #[test]
    fn a_dropped_writers_head_reads_absent_and_is_taken_after_its_slab_recycles() {
        let disk = Arc::new(Simulated::new(7, 1).unwrap());
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut dropped = db.begin().unwrap();
        assert_eq!(
            db.put(&mut d, &mut dropped, 0, b"ghost", b"aborted")
                .unwrap(),
            None
        );
        drop(dropped);
        for i in 0..5_000u32 {
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &i.to_be_bytes(), b"v").unwrap();
            db.commit(t, &mut d, db.lane(), false).unwrap();
        }
        let reader = db.begin().unwrap();
        assert_eq!(
            db.get(&mut d, &reader.snapshot(), 0, b"ghost").unwrap(),
            None
        );
        drop(reader);
        db.collect(&mut d).unwrap();
        let reader = db.begin().unwrap();
        assert_eq!(
            db.get(&mut d, &reader.snapshot(), 0, b"ghost").unwrap(),
            None
        );
        drop(reader);
        let mut live = db.begin().unwrap();
        assert_eq!(
            db.put(&mut d, &mut live, 0, b"ghost", b"live").unwrap(),
            None
        );
        db.commit(live, &mut d, db.lane(), false).unwrap();
        let reader = db.begin().unwrap();
        assert_eq!(
            db.get(&mut d, &reader.snapshot(), 0, b"ghost").unwrap(),
            Some(b"live".to_vec())
        );
    }

    /// AC-NS.2.1: a transaction dropped without commit or abort after a put that gave a fresh key
    /// a version head; with no collection in between, another transaction puts the key. Expect:
    /// the put finds the row absent and commits, and the key reads back its value.
    #[test]
    fn a_dropped_writers_head_on_a_fresh_key_is_taken_by_the_next_put() {
        let disk = Arc::new(Simulated::new(7, 1).unwrap());
        let db = Database::open(disk, 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut dropped = db.begin().unwrap();
        db.put(&mut d, &mut dropped, 0, b"ghost", b"aborted")
            .unwrap();
        drop(dropped);
        let mut live = db.begin().unwrap();
        assert_eq!(
            db.put(&mut d, &mut live, 0, b"ghost", b"live").unwrap(),
            None
        );
        db.commit(live, &mut d, db.lane(), false).unwrap();
        let reader = db.begin().unwrap();
        assert_eq!(
            db.get(&mut d, &reader.snapshot(), 0, b"ghost").unwrap(),
            Some(b"live".to_vec())
        );
    }

    /// T-T1.3.1: `sync_through` past a parallel commit whose seal another flush reserved returns only
    /// once that seal is durable, so the commit survives a power cut.
    #[test]
    fn sync_through_during_reserved_seal_survives_power_cut() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let pts;
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            pts = parallel_commit(&db, &mut d, b"par");
            let seal_guard = db.seal_flush_lock.lock();
            let _ = reserve_seal(&db);
            db.sync_through(pts).unwrap();
            assert!(db.v.clock.durable_published() >= pts);
            assert!(!db.v.clock.has_unsettled_seal());
            disk.power_cut().unwrap();
            drop(seal_guard);
            std::mem::forget(db);
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice()),
            "commit {pts} reported durable by sync_through was lost"
        );
    }

    /// T-T1.3.1 control: the flush that reserved the seal finishes writing it before the cut; a
    /// later `SyncInline` commit and the sealed parallel commit both survive.
    #[test]
    fn sync_inline_ack_after_written_seal_survives_power_cut() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            parallel_commit(&db, &mut d, b"par");
            {
                let _seal_guard = db.seal_flush_lock.lock();
                let (sealed_ts, seal) = reserve_seal(&db);
                db.redo
                    .sync_all_arc_with_seal(&db.disk, sealed_ts, Some(seal))
                    .unwrap();
                db.v.clock.settle_seal(sealed_ts);
                db.v.clock.advance_durable(sealed_ts);
                assert_eq!(db.v.clock.durable_published(), sealed_ts);
            }
            let lane = non_zero_lane(&db);
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"acked", b"durable").unwrap();
            let _ = db.commit(t, &mut d, lane, true).unwrap();
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"acked".as_slice()).map(Vec::as_slice),
            Some(b"durable".as_slice())
        );
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice())
        );
    }

    /// T-T1.3.1: `durable_visible` never passes a reserved seal before it is written, and a commit
    /// on lane 0 after the reservation reaches disk only behind the seal, so the log reopens with
    /// every row (a lane holding the seal after a later commit is refused as corrupt).
    #[test]
    fn lane_zero_commit_after_reserved_seal_lands_behind_it() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            parallel_commit(&db, &mut d, b"par");
            let (sealed_ts, (from_ts, _)) = reserve_seal(&db);
            db.v.clock.advance_durable(sealed_ts);
            assert!(db.v.clock.durable_published() <= from_ts);
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"later", b"2").unwrap();
            let later = db.commit(t, &mut d, LaneId::zero(), true).unwrap();
            assert!(later > sealed_ts);
            assert!(db.v.clock.durable_published() >= later);
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"later".as_slice()).map(Vec::as_slice),
            Some(b"2".as_slice())
        );
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice())
        );
    }

    /// Reopens after a power cut: the parallel commit `pts` is recovered, since the durable
    /// finish that ran before the cut claimed it (`claimed >= pts`).
    fn assert_durable_finish_kept(disk: Arc<Simulated>, pts: Ts, claimed: Ts, what: &str) {
        assert!(
            claimed >= pts,
            "{what}: the durable finish of a reader that saw {pts} returned at {claimed}"
        );
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice()),
            "{what}: commit {pts} counted durable (durable_published={claimed}) was lost"
        );
    }

    /// T-T1.3.1: a read-only transaction that began after a parallel commit (sealing its epoch
    /// into `visible`, the seal only pending) ends with its durable finish: the seal is written
    /// before the finish returns, so what the reader saw survives a power cut.
    #[test]
    fn reader_durable_finish_with_pending_seal_writes_it() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let (pts, claimed);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            pts = parallel_commit(&db, &mut d, b"par");
            let reader = db.begin().unwrap();
            assert!(db.v.clock.has_pending_seal(), "seal pending, not written");
            assert!(db.end_unwritten(reader).unwrap().is_none());
            claimed = db.durable_published();
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        assert_durable_finish_kept(disk, pts, claimed, "pending-seal reader finish");
    }

    /// T-T1.3.1: the group flusher reserved the seal and is inside its write (modeled by holding
    /// `seal_flush_lock` after the reservation); a reader's durable finish meanwhile writes the
    /// reserved seal itself rather than claim the epoch durable without it.
    #[test]
    fn reader_durable_finish_with_reserved_seal_writes_it() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let (pts, claimed);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            pts = parallel_commit(&db, &mut d, b"par");
            let seal_guard = db.seal_flush_lock.lock();
            let _ = reserve_seal(&db);
            assert!(
                db.v.clock.has_reserved_seal(),
                "the flusher holds an unwritten seal"
            );
            let reader = db.begin().unwrap();
            assert!(db.end_unwritten(reader).unwrap().is_none());
            claimed = db.durable_published();
            disk.power_cut().unwrap();
            drop(seal_guard);
            std::mem::forget(db);
        }
        assert_durable_finish_kept(disk, pts, claimed, "reserved-seal reader finish");
    }

    /// T-T1.3.1 control: the same parallel commit, then a `sync_through` before the cut.
    #[test]
    fn control_sync_through_writes_the_seal() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let (pts, claimed);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            pts = parallel_commit(&db, &mut d, b"par");
            db.sync_through(pts).unwrap();
            claimed = db.durable_published();
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        assert_durable_finish_kept(disk, pts, claimed, "control sync_through");
    }

    /// T-PG.10.1: when a flush is held for the clients the last one released
    /// ([`super::Regroup::hold_until`]), worked by hand for 4 ms flushes. Do: ask with 16 commits
    /// waiting and 16 clients not back, having returned in 1 ms last time; in 3 ms; never seen back;
    /// with 160 waiting on 16; after a single flush; after one flush of 100 ms. Expect: held until
    /// 2 ms past the last flush's end (half a flush for half the clients); never in the next four;
    /// and after the slow flush still 2 ms.
    #[test]
    fn a_flush_is_held_for_returning_clients_only_while_it_pays() {
        use std::time::{Duration, Instant};
        let ms = Duration::from_millis;
        let ended = Instant::now();
        let seen = |took: u64, prev_released: u64, back: Option<u64>| {
            let mut regroup = super::Regroup::default();
            regroup.flushed(ended, ms(4), prev_released, None);
            regroup.flushed(ended, ms(took), prev_released, back.map(ms));
            regroup
        };
        assert_eq!(seen(4, 16, Some(1)).hold_until(16, 16), Some(ended + ms(2)));
        assert_eq!(seen(4, 16, Some(3)).hold_until(16, 16), None);
        assert_eq!(seen(4, 16, None).hold_until(16, 16), None);
        assert_eq!(seen(4, 16, Some(1)).hold_until(160, 16), None);
        let mut first = super::Regroup::default();
        first.flushed(ended, ms(4), 16, Some(ms(1)));
        assert_eq!(first.hold_until(16, 16), None);
        assert_eq!(
            seen(100, 16, Some(1)).hold_until(16, 16),
            Some(ended + ms(2))
        );
        // Steady high-concurrency arrival stream: 30 commits returned in 1.7 ms (~17.6/ms), so
        // 90 missing commits take ~5.1 ms (> 4 ms flush) — never hold.
        let mut steady = super::Regroup::default();
        steady.flushed(ended, ms(4), 30, None);
        steady.flushed(ended, ms(4), 90, Some(Duration::from_micros(1_700)));
        assert_eq!(steady.hold_until(50, 90), None);
        // Never scale return time down below the observed duration when a large flush took longer
        // than a flush to return.
        let mut slow = super::Regroup::default();
        slow.flushed(ended, ms(4), 100, None);
        slow.flushed(ended, ms(4), 50, Some(ms(5)));
        assert_eq!(slow.hold_until(20, 50), None);
        // Two-wave merge into one wave (16 -> 31 returning quickly, 1 waiting) still holds, while
        // 31 waiting on 1 straggler never holds.
        let mut merged = super::Regroup::default();
        merged.flushed(ended, ms(4), 16, None);
        merged.flushed(ended, ms(4), 32, Some(Duration::from_micros(500)));
        assert!(merged.hold_until(1, 31).is_some());
        assert_eq!(merged.hold_until(31, 1), None);
    }

    /// AC-T1.1.1, T-PG.10.1: `Regroup` waiting count tracks committed-vs-durable write commits in
    /// the same unit even after header/OID-only redo records push `db.redo.counters().records`
    /// past `db.v.clock.committed_commits()`, and `regroup_after` disarms whenever still-in-flight
    /// clients from the prior flush cover the new release window (`committed + released <= prev_at`).
    #[test]
    fn regroup_waiting_stays_exact_when_redo_records_diverge_from_committed_commits() {
        use std::time::Instant;
        let disk = Arc::new(Simulated::new(43, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let mut d = Descender::new();
        // Empty-txn OID advances write redo records without incrementing `committed_commits()`,
        // mirroring `pgbench -i` DDL/COPY setup.
        for oid in [
            20_000u32, 20_001, 20_002, 20_003, 20_004, 20_005, 20_006, 20_007,
        ] {
            db.advance_pg_next_oid(&mut d, oid).unwrap();
        }
        assert!(
            db.redo.counters().records >= db.v.clock.committed_commits() + 8,
            "non-vacuity: redo record count ({}) must exceed committed_commits ({})",
            db.redo.counters().records,
            db.v.clock.committed_commits()
        );
        assert_eq!(db.v.clock.durable_commits(), db.v.clock.committed_commits());

        // Publish 3 parallel commits without flushing yet: `committed - durable_commits == 3` even
        // though `committed.saturating_sub(redo.counters().records) == 0`.
        let mut last_ts = 0;
        for i in 0..3u8 {
            last_ts = parallel_commit(&db, &mut d, &[b'p', i]);
        }
        let committed = db.v.clock.committed_commits();
        let waiting = committed.saturating_sub(db.v.clock.durable_commits());
        assert_eq!(waiting, 3);
        assert_eq!(
            committed.saturating_sub(db.redo.counters().records),
            0,
            "non-vacuity: mixing units under-counts waiting to 0"
        );

        let before_durable = db.v.clock.durable_commits();
        db.sync_through(last_ts).unwrap();
        let after_durable = db.v.clock.durable_commits();
        assert_eq!(after_durable.saturating_sub(before_durable), 3);
        assert_eq!(committed.saturating_sub(after_durable), 0);

        // Verify `regroup_after` pigeonhole guard: when 31 clients from the prior flush are still
        // outstanding (`prev_at = committed + 31`), releasing 1 commit must disarm `regroup_at`
        // rather than arm a bogus `committed + 1` window that already-in-flight clients trip.
        let flusher = db.durable_flusher();
        flusher.hold_for_test();
        let mut regroup = super::Regroup::default();
        let now = Instant::now();
        flusher.regroup_after(&db, &mut regroup, now, 31);
        let prev_at = flusher.regroup_at.load(Ordering::Acquire);
        assert_eq!(prev_at, db.v.clock.committed_commits() + 31);
        flusher.regroup_after(&db, &mut regroup, now, 1);
        assert_eq!(flusher.regroup_at.load(Ordering::Acquire), 0);
        {
            let mut work = flusher.work.lock();
            work.held = false;
            flusher.work_cv.notify_all();
        }
    }

    /// AC-T1.1.1, T-PG.10.1: `Regroup` merges an asymmetric 31+1 split back into a 32-client wave
    /// using the prior flush's matching-size sample, refuses bogus holds from tiny flushes beside
    /// slow/unfinished large waves, and `hold_for_returning` does not prematurely split a returning
    /// 32-client wave before its break-even deadline.
    #[test]
    fn regroup_merges_32_client_wave_without_premature_split_and_blocks_contaminated_holds() {
        use std::sync::atomic::AtomicBool;
        use std::time::{Duration, Instant};
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let ended = Instant::now();

        // Asymmetric 31 + 1 split: flush 1 released 31 (returned in 1.5 ms during flush 2), flush 2
        // released 1 (returned in 450 us during flush 3), flush 3 released 31. Before flush 4
        // (1 waiting, 31 missing), `Regroup` matches the 31-client sample (1.5 ms < 4 ms) instead
        // of scaling 450 us * 31 = 13.95 ms, so it holds and merges all 32 clients.
        let mut split32 = super::Regroup::default();
        split32.flushed(ended, ms(4), 31, None);
        split32.flushed(ended, ms(4), 1, Some(us(1_500)));
        split32.flushed(ended, ms(4), 31, Some(us(450)));
        let until = split32.hold_until(1, 31);
        assert!(
            until.is_some(),
            "31+1 split must hold using the prior 31-client return sample"
        );
        assert_eq!(split32.hold_until(31, 1), None);

        // High-concurrency steady stream: 136 clients took 4.8 ms (> 4 ms flush), followed by a
        // tiny 6-client flush whose window tripped in 70 us. Asking for 182 missing clients matches
        // the 136-client sample (4.8 ms >= 4 ms), never the 70 us 6-client sample.
        let mut high = super::Regroup::default();
        high.flushed(ended, ms(4), 136, None);
        high.flushed(ended, ms(4), 6, Some(us(4_800)));
        high.flushed(ended, ms(4), 182, Some(us(70)));
        assert_eq!(high.hold_until(74, 182), None);

        // A wave that missed returning (None -> Missed { 94 }) followed by an unmeasured flush
        // (armed = 0) still blocks holding for 79 missing clients.
        let mut missed = super::Regroup::default();
        missed.flushed(ended, ms(4), 94, None);
        missed.flushed(ended, ms(4), 0, None);
        missed.flushed(ended, ms(4), 79, None);
        assert_eq!(missed.hold_until(49, 79), None);

        // End-to-end `hold_for_returning` with 32 returning clients: 30 return immediately while
        // the 32nd client arrives past the prior `back` duration (2 ms) yet well inside `until`
        // (flush = 2,000 ms, so break-even for 1 waiting / 31 missing is ~1,937 ms). The hold must
        // not break out early when `missing` shrinks to 1; it wakes once all 32 have returned.
        let disk = Arc::new(Simulated::new(47, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = db.durable_flusher();
        // Hold the background flusher thread so only this test drives `hold_for_returning`.
        flusher.hold_for_test();
        let mut d = Descender::new();
        let base_commits = db.v.clock.committed_commits();
        let target_at = base_commits + 32;
        flusher.regroup_at.store(target_at, Ordering::SeqCst);
        flusher
            .regrouped_us
            .store(super::REGROUP_US_MASK, Ordering::SeqCst);
        // Client #1 arrives before `hold_for_returning` starts (`waiting = 1, missing = 31`).
        let ts1 = parallel_commit(&db, &mut d, b"c00");
        flusher.request(&db, ts1);

        let now = Instant::now();
        let mut regroup = super::Regroup::default();
        regroup.flushed(now, ms(2_000), 32, None);
        regroup.flushed(now, ms(2_000), 32, Some(ms(2)));
        assert!(regroup.hold_until(1, 31).is_some());

        let returned_all = Arc::new(AtomicBool::new(false));
        let returned_all_bg = Arc::clone(&returned_all);
        let db_bg = Arc::clone(&db);
        let flusher_bg = Arc::clone(flusher);
        let feeder = std::thread::spawn(move || {
            let mut bd = Descender::new();
            // Wait until `hold_for_returning` is actively holding.
            while !flusher_bg.holding.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
            // Clients #2..#31 arrive immediately (leaving `waiting = 31, missing = 1`).
            for i in 1..31u8 {
                let ts = parallel_commit(&db_bg, &mut bd, &[b'c', i]);
                flusher_bg.request(&db_bg, ts);
            }
            // Let the prior 2 ms `back` window elapse before client #32 arrives: an early
            // `expected_until` re-evaluation would snap out with `missing == 1` and split the wave.
            std::thread::sleep(ms(8));
            let ts32 = parallel_commit(&db_bg, &mut bd, b"c31");
            returned_all_bg.store(true, Ordering::SeqCst);
            flusher_bg.request(&db_bg, ts32);
        });

        flusher.hold_for_returning(&db, &mut regroup);
        let committed_at_exit = db.v.clock.committed_commits();
        let all_done_at_exit = returned_all.load(Ordering::SeqCst);
        feeder.join().unwrap();

        {
            let mut work = flusher.work.lock();
            work.held = false;
            flusher.work_cv.notify_all();
        }
        assert!(
            all_done_at_exit && committed_at_exit >= target_at,
            "hold_for_returning split 32-client wave early at committed={committed_at_exit} < target={target_at}"
        );
    }

    struct ClosedLoopWaveResult {
        commits_per_flush: Vec<u64>,
        held_per_flush: Vec<bool>,
        timed_out_per_flush: Vec<bool>,
        total_commits: u64,
        elapsed: Duration,
    }

    struct ClosedLoopSim {
        use_adaptive: bool,
        start: Instant,
        clients: Vec<Instant>,
        regroup_at: u64,
        prev_ended: Instant,
        flushes: usize,
    }

    /// Deterministic discrete-event closed-loop simulator mirroring `DurableFlusher`'s exact
    /// `regroup_at` / `hold_for_returning` / `regroup_after` lifecycle without wall-clock sleeps.
    fn simulate_closed_loop_waves(
        regroup: &mut super::Regroup,
        sim: ClosedLoopSim,
        flush_dur: impl Fn(u64) -> Duration,
        return_spread: impl Fn(u64) -> (Duration, Duration),
    ) -> ClosedLoopWaveResult {
        let ClosedLoopSim {
            use_adaptive,
            start,
            mut clients,
            mut regroup_at,
            mut prev_ended,
            flushes,
        } = sim;
        let mut now = start;
        let mut durable_commits = 0u64;
        let mut commits_per_flush = Vec::with_capacity(flushes);
        let mut held_per_flush = Vec::with_capacity(flushes);
        let mut timed_out_per_flush = Vec::with_capacity(flushes);

        for _ in 0..flushes {
            clients.sort_unstable();
            if clients[0] > now {
                now = clients[0];
            }
            let mut waiting = clients.iter().filter(|&&t| t <= now).count() as u64;
            let committed_now = durable_commits + waiting;
            let missing = if regroup_at == 0 {
                0
            } else {
                regroup_at.saturating_sub(committed_now)
            };

            let mut held = false;
            let mut timed_out = false;
            if regroup_at != 0 {
                let deadline = if use_adaptive {
                    regroup.plan_hold(waiting, missing, now)
                } else {
                    regroup.hold_until(waiting, missing).filter(|&u| now < u)
                };
                if let Some(until) = deadline {
                    held = true;
                    let target_idx = (waiting + missing - 1) as usize;
                    let collected_all = match clients.get(target_idx).copied() {
                        Some(t_hit) if t_hit <= until => {
                            if t_hit > now {
                                now = t_hit;
                            }
                            true
                        }
                        _ => {
                            now = until;
                            false
                        }
                    };
                    timed_out = !collected_all;
                    if use_adaptive {
                        regroup.finish_hold(collected_all);
                    }
                    waiting = clients.iter().filter(|&&t| t <= now).count() as u64;
                }
            }

            let released = waiting;
            let took = flush_dur(released);
            let ended = now + took;
            let back = if regroup_at != 0 && regroup_at > durable_commits {
                let hit_idx = (regroup_at - durable_commits - 1) as usize;
                clients.get(hit_idx).copied().and_then(|t_hit| {
                    (t_hit <= ended).then(|| t_hit.saturating_duration_since(prev_ended))
                })
            } else {
                None
            };
            let arrived_by_end = clients.iter().filter(|&&t| t <= ended).count() as u64;
            let committed_at_end = durable_commits + arrived_by_end;
            let next_at = committed_at_end + released;
            let armed = if released == 0 || (regroup_at != 0 && next_at <= regroup_at) {
                0
            } else {
                released
            };
            regroup.flushed(ended, took, armed, back);

            durable_commits += released;
            prev_ended = ended;
            regroup_at = if armed > 0 { next_at } else { 0 };

            let (first_ret, last_ret) = return_spread(released);
            let span_ns = last_ret.saturating_sub(first_ret).as_nanos();
            let released_usize = released as usize;
            for (i, slot) in clients.iter_mut().take(released_usize).enumerate() {
                let offset_ns = if released_usize <= 1 {
                    span_ns
                } else {
                    span_ns * (i as u128) / ((released_usize - 1) as u128)
                };
                *slot = ended + first_ret + Duration::from_nanos(offset_ns as u64);
            }

            commits_per_flush.push(released);
            held_per_flush.push(held);
            timed_out_per_flush.push(timed_out);
            now = ended;
        }

        ClosedLoopWaveResult {
            commits_per_flush,
            held_per_flush,
            timed_out_per_flush,
            total_commits: durable_commits,
            elapsed: now.saturating_duration_since(start),
        }
    }

    fn seed_two_wave_clients(
        start: Instant,
        half: usize,
        first_ret: Duration,
        last_ret: Duration,
    ) -> Vec<Instant> {
        let mut clients = Vec::with_capacity(half * 2);
        for _ in 0..half {
            clients.push(start);
        }
        let span_ns = last_ret.saturating_sub(first_ret).as_nanos();
        for i in 0..half {
            let offset_ns = if half <= 1 {
                span_ns
            } else {
                span_ns * (i as u128) / ((half - 1) as u128)
            };
            clients.push(start + first_ret + Duration::from_nanos(offset_ns as u64));
        }
        clients
    }

    /// AC-T1.1.1, T-PG.10.1: (a) a serial `c=1` client never triggers any `Regroup` hold.
    #[test]
    fn regroup_c1_serial_client_never_holds() {
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let start = Instant::now();
        let mut regroup = super::Regroup::default();
        let res = simulate_closed_loop_waves(
            &mut regroup,
            ClosedLoopSim {
                use_adaptive: true,
                start,
                clients: vec![start],
                regroup_at: 0,
                prev_ended: start,
                flushes: 64,
            },
            |_| ms(4),
            |_| (us(500), us(500)),
        );
        assert!(
            res.held_per_flush.iter().all(|&held| !held),
            "c=1 serial client must incur 0 holds across all flushes"
        );
        assert!(res.commits_per_flush.iter().all(|&c| c == 1));
        assert_eq!(regroup.hold_until(1, 0), None);
        assert_eq!(regroup.plan_hold(1, 0, start + ms(500)), None);
    }

    /// AC-T1.1.1, T-PG.10.1: (b) `c=8` and `c=32` 1-wave baselines produce identical zero-added-
    /// delay behavior under the adaptive two-wave merger as under standard `hold_until`, including
    /// when a single wave's tail has `waiting > missing` (`28 waiting, 4 missing`).
    #[test]
    fn regroup_c8_and_c32_one_wave_baselines_match_standard_hold_until() {
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let start = Instant::now();

        for (n, first_ret, last_ret) in [(8usize, us(200), us(600)), (32usize, us(300), us(1_200))]
        {
            let mut base = super::Regroup::default();
            let mut adaptive = super::Regroup::default();
            let initial = vec![start; n];
            let base_res = simulate_closed_loop_waves(
                &mut base,
                ClosedLoopSim {
                    use_adaptive: false,
                    start,
                    clients: initial.clone(),
                    regroup_at: 0,
                    prev_ended: start,
                    flushes: 40,
                },
                |_| ms(4),
                |_| (first_ret, last_ret),
            );
            let adaptive_res = simulate_closed_loop_waves(
                &mut adaptive,
                ClosedLoopSim {
                    use_adaptive: true,
                    start,
                    clients: initial,
                    regroup_at: 0,
                    prev_ended: start,
                    flushes: 40,
                },
                |_| ms(4),
                |_| (first_ret, last_ret),
            );
            assert_eq!(
                adaptive_res.commits_per_flush, base_res.commits_per_flush,
                "c={n} 1-wave commits/flush must match standard hold_until"
            );
            assert_eq!(
                adaptive_res.held_per_flush, base_res.held_per_flush,
                "c={n} 1-wave hold decisions must match standard hold_until"
            );
            assert_eq!(
                adaptive_res.elapsed, base_res.elapsed,
                "c={n} 1-wave total elapsed time must add zero delay"
            );
        }

        // Single-wave tail (`28 waiting, 4 missing`, total 32 == released 32): standard hold_until
        // refuses because holding 28 for 4 loses more than it saves, and adaptive must NOT treat a
        // single wave as a two-wave split.
        let mut wave32 = super::Regroup::default();
        wave32.flushed(start, ms(4), 32, None);
        wave32.flushed(start + ms(5), ms(4), 32, Some(ms(1)));
        wave32.flushed(start + ms(10), ms(4), 32, Some(ms(1)));
        assert_eq!(wave32.hold_until(28, 4), None);
        assert_eq!(wave32.plan_hold(28, 4, start + ms(10) + us(900)), None);
    }

    /// AC-T1.1.1, T-PG.10.1: (c) a stabilized 2-wave `c=128` (`64 + 64`) split where
    /// `expected_back >= flush / 2` and `back_merged < flush` fails to coalesce under standard
    /// `hold_until` alone, whereas the adaptive merger probes once, coalesces into one 128-client
    /// wave, verifies Little's Law (`merged_commits * base_ns > base_commits * merged_ns`), and
    /// measurably raises simulated TPS.
    #[test]
    fn regroup_two_wave_c128_coalesces_into_one_wave_and_raises_tps() {
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let start = Instant::now();
        let initial = seed_two_wave_clients(start, 64, ms(1), us(2_500));
        let spread = |released: u64| {
            if released <= 64 {
                (ms(1), us(2_500))
            } else {
                (ms(1), ms(3))
            }
        };

        let mut base = super::Regroup::default();
        let base_res = simulate_closed_loop_waves(
            &mut base,
            ClosedLoopSim {
                use_adaptive: false,
                start,
                clients: initial.clone(),
                regroup_at: 128,
                prev_ended: start,
                flushes: 40,
            },
            |_| ms(4),
            spread,
        );
        // Non-vacuity: standard `hold_until` stays trapped in 64+64 two-wave mode forever
        // (`16,000 TPS` = 64 commits / 4 ms).
        assert!(
            base_res.commits_per_flush.iter().all(|&c| c == 64),
            "baseline must remain trapped in 64+64 two-wave split: {:?}",
            base_res.commits_per_flush
        );
        assert!(base_res.held_per_flush.iter().all(|&h| !h));

        let mut adaptive = super::Regroup::default();
        let adaptive_res = simulate_closed_loop_waves(
            &mut adaptive,
            ClosedLoopSim {
                use_adaptive: true,
                start,
                clients: initial,
                regroup_at: 128,
                prev_ended: start,
                flushes: 40,
            },
            |_| ms(4),
            spread,
        );
        // Must coalesce into 128-client waves and stay stabilized in 1 wave for all subsequent
        // flushes without timeouts.
        let tail = &adaptive_res.commits_per_flush[6..];
        assert!(
            tail.iter().all(|&c| c == 128),
            "adaptive merger must stabilize c=128 into 128-commit single wave, got {:?}",
            adaptive_res.commits_per_flush
        );
        assert!(
            adaptive_res.timed_out_per_flush.iter().all(|&t| !t),
            "mergeable c=128 wave must wake event-driven before deadline without timeouts"
        );
        // Little's Law integer cross-product: adaptive TPS > base TPS (`128/7ms > 128/8ms`).
        let adaptive_commits = u128::from(adaptive_res.total_commits);
        let adaptive_ns = adaptive_res.elapsed.as_nanos();
        let base_commits = u128::from(base_res.total_commits);
        let base_ns = base_res.elapsed.as_nanos();
        assert!(
            adaptive_commits * base_ns > base_commits * adaptive_ns,
            "adaptive TPS must strictly exceed 2-wave baseline: adaptive={}/{}ns vs base={}/{}ns",
            adaptive_commits,
            adaptive_ns,
            base_commits,
            base_ns
        );
    }

    /// AC-T1.1.1, T-PG.10.1: (d) slow-merge (`back_merged >= flush` or slow merged flush failing
    /// Little's Law) is rejected on the first probe and backs off exponentially per CLRS §17.4
    /// (`1, 2, 4, 8, ...`) with zero oscillation.
    #[test]
    fn regroup_slow_merge_rejects_and_backs_off_exponentially() {
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let start = Instant::now();

        // Subcase 1: realistic closed-loop slow-merge where 64 clients return in 2.5 ms (< 4 ms)
        // but 128 merged clients contend and need 5.0 ms (>= 4 ms flush).
        let mut slow_loop = super::Regroup::default();
        let initial = seed_two_wave_clients(start, 64, ms(1), us(2_500));
        let loop_res = simulate_closed_loop_waves(
            &mut slow_loop,
            ClosedLoopSim {
                use_adaptive: true,
                start,
                clients: initial,
                regroup_at: 128,
                prev_ended: start,
                flushes: 80,
            },
            |_| ms(4),
            |released| {
                if released <= 64 {
                    (ms(1), us(2_500))
                } else {
                    (ms(1), ms(5))
                }
            },
        );
        let timed_out_count = loop_res.timed_out_per_flush.iter().filter(|&&t| t).count();
        assert!(
            (1..=6).contains(&timed_out_count),
            "exponential backoff must bound slow-merge probe timeouts to O(log N), saw {timed_out_count} across 80 flushes"
        );

        // Subcase 2: exact CLRS §17.4 exponential backoff spacing (`1, 2, 4, 8` skipped eligible
        // two-wave opportunities between probes) verified directly via observable `plan_hold`
        // outputs when a slow merged wave (`back_merged >= flush` or slow merged flush) fails.
        let mut regroup = super::Regroup::default();
        let mut t = start;
        regroup.flushed(t, ms(4), 64, None);
        t += ms(4);
        regroup.flushed(t, ms(4), 64, Some(us(2_500)));
        t += ms(4);
        regroup.flushed(t, ms(4), 64, Some(us(2_500)));

        let mut skipped_between_probes = Vec::new();
        let mut skipped = 0u64;
        for _ in 0..30 {
            if let Some(_until) = regroup.plan_hold(64, 64, t) {
                skipped_between_probes.push(skipped);
                skipped = 0;
                // M1 coalesces wave A (2.5 ms) + flushes 128 in 4 ms -> enters VerifyingMerged.
                regroup.finish_hold(true);
                t += us(6_500);
                regroup.flushed(t, ms(4), 128, Some(us(2_500)));
                // M2: merged 128-client return takes >= flush (times out without collecting).
                let m2_until = regroup.plan_hold(1, 127, t + ms(1));
                assert!(
                    m2_until.is_some(),
                    "VerifyingMerged must hold M2 to measure back_merged"
                );
                regroup.finish_hold(false);
                t += ms(8);
                regroup.flushed(t, ms(4), 96, None);
                // Re-establish two clean Returned 64-client waves.
                t += ms(4);
                regroup.flushed(t, ms(4), 64, Some(us(2_500)));
                t += ms(4);
                regroup.flushed(t, ms(4), 64, Some(us(2_500)));
            } else {
                skipped += 1;
                t += ms(4);
                regroup.flushed(t, ms(4), 64, Some(us(2_500)));
            }
        }
        assert_eq!(
            skipped_between_probes,
            vec![0, 1, 2, 4, 8],
            "CLRS §17.4 exponential backoff must skip exactly 1, 2, 4, 8 eligible probes"
        );

        // Subcase 3: M1 itself fails Little's Law (merged flush slows to 6 ms: 2.5 + 6.0 > 8.0 ms)
        // -> rejected immediately on M1 with exact `1, 2, 4` exponential backoff.
        let mut slow_m1 = super::Regroup::default();
        let mut t = start;
        slow_m1.flushed(t, ms(4), 64, None);
        t += ms(4);
        slow_m1.flushed(t, ms(4), 64, Some(us(2_500)));
        t += ms(4);
        slow_m1.flushed(t, ms(4), 64, Some(us(2_500)));

        let mut m1_skips = Vec::new();
        let mut s = 0u64;
        for _ in 0..14 {
            if slow_m1.plan_hold(64, 64, t).is_some() {
                m1_skips.push(s);
                s = 0;
                slow_m1.finish_hold(true);
                t += us(8_500);
                slow_m1.flushed(t, ms(6), 128, Some(us(2_500)));
                t += ms(4);
                slow_m1.flushed(t, ms(4), 64, Some(us(2_500)));
                t += ms(4);
                slow_m1.flushed(t, ms(4), 64, Some(us(2_500)));
            } else {
                s += 1;
                t += ms(4);
                slow_m1.flushed(t, ms(4), 64, Some(us(2_500)));
            }
        }
        assert_eq!(m1_skips, vec![0, 1, 2, 4]);
    }

    /// AC-T1.1.1, T-PG.10.1: (e) open-loop non-returning arrival traces (`ReturnSample::Missed`)
    /// trigger zero holds, and even a constant-rate open-loop stream whose new arrivals trip
    /// `regroup_at` fails strict Little's Law (`==`, not `>`) and backs off exponentially.
    #[test]
    fn regroup_open_loop_missed_and_constant_rate_traces_avoid_steady_holds() {
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let start = Instant::now();

        // Non-returning open-loop bursts (`back == None` -> `ReturnSample::Missed`): 0 holds ever.
        let mut missed = super::Regroup::default();
        let mut t = start;
        for i in 0..32u64 {
            let back = if i % 2 == 0 { None } else { Some(us(2_500)) };
            missed.flushed(t, ms(4), 64, back);
            assert_eq!(
                missed.plan_hold(64, 64, t),
                None,
                "any Missed sample in back/prev_back must prevent merge probes (step {i})"
            );
            t += ms(4);
        }

        // Constant-rate open-loop arrival stream (lambda = 16 commits/ms, flush = 4 ms): holding
        // 2.5 ms collects 40 newly arrived commits and flushes 104 commits in 6.5 ms — exact same
        // rate (104 / 6.5 ms == 128 / 8.0 ms == 16 / ms), NOT strictly greater, so Little's Law
        // rejects and backs off `1, 2, 4, 8`.
        let mut open_const = super::Regroup::default();
        let mut t = start;
        open_const.flushed(t, ms(4), 64, None);
        t += ms(4);
        open_const.flushed(t, ms(4), 64, Some(us(2_500)));
        t += ms(4);
        open_const.flushed(t, ms(4), 64, Some(us(2_500)));
        let mut skips = Vec::new();
        let mut s = 0u64;
        for _ in 0..20 {
            if open_const.plan_hold(64, 64, t).is_some() {
                skips.push(s);
                s = 0;
                open_const.finish_hold(true);
                t += us(6_500);
                // 16 commits/ms * 6.5 ms = 104 commits (equal rate, not strictly higher).
                open_const.flushed(t, ms(4), 104, Some(us(2_500)));
                t += ms(4);
                open_const.flushed(t, ms(4), 64, Some(us(2_500)));
                t += ms(4);
                open_const.flushed(t, ms(4), 64, Some(us(2_500)));
            } else {
                s += 1;
                t += ms(4);
                open_const.flushed(t, ms(4), 64, Some(us(2_500)));
            }
        }
        assert_eq!(skips, vec![0, 1, 2, 4, 8]);
    }

    /// AC-T1.1.1, T-PG.10.1: (f) shifting total wave concurrency by `>= 2×` or `<= 0.5×` after
    /// exponential backoff resets `cooldown_cap = 1, cooldown = 0` immediately and re-probes when a
    /// new mergeable 2-wave forms, while intermediate shifts inside `(0.5×, 2×)` preserve backoff.
    #[test]
    fn regroup_concurrency_shift_resets_backoff_and_reprobes() {
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        let start = Instant::now();

        let drive_to_deep_backoff = |t: &mut Instant| {
            let mut regroup = super::Regroup::default();
            regroup.flushed(*t, ms(4), 64, None);
            *t += ms(4);
            regroup.flushed(*t, ms(4), 64, Some(us(2_500)));
            *t += ms(4);
            regroup.flushed(*t, ms(4), 64, Some(us(2_500)));
            // Drive 4 failed probes -> cooldown = 8, cooldown_cap = 16, baseline_total = 128.
            let mut failed = 0usize;
            for _ in 0..32 {
                if failed == 4 {
                    break;
                }
                if regroup.plan_hold(64, 64, *t).is_some() {
                    regroup.finish_hold(false);
                    *t += ms(8);
                    regroup.flushed(*t, ms(4), 64, None);
                    *t += ms(4);
                    regroup.flushed(*t, ms(4), 64, Some(us(2_500)));
                    *t += ms(4);
                    regroup.flushed(*t, ms(4), 64, Some(us(2_500)));
                    failed += 1;
                } else {
                    *t += ms(4);
                    regroup.flushed(*t, ms(4), 64, Some(us(2_500)));
                }
            }
            assert_eq!(failed, 4, "expected 4 backoff probes within 32 steps");
            regroup
        };

        // Intermediate change inside `(0.5×, 2×)` (`total = 192` vs `128`) does NOT reset backoff.
        let mut t = start;
        let mut no_reset = drive_to_deep_backoff(&mut t);
        t += ms(4);
        no_reset.flushed(t, ms(4), 96, Some(us(2_500)));
        t += ms(4);
        no_reset.flushed(t, ms(4), 96, Some(us(2_500)));
        assert_eq!(
            no_reset.plan_hold(96, 96, t),
            None,
            "1.5× concurrency shift (192 vs 128) must NOT clear backoff"
        );

        // `>= 2×` concurrency shift (`128 -> 256`): resets cooldown immediately and probes!
        let mut t = start;
        let mut shift_up = drive_to_deep_backoff(&mut t);
        t += ms(4);
        shift_up.flushed(t, ms(4), 128, Some(us(2_500)));
        t += ms(4);
        shift_up.flushed(t, ms(4), 128, Some(us(2_500)));
        assert_eq!(
            shift_up.plan_hold(128, 128, t),
            Some(t + ms(4)),
            "2× shift (256 vs 128) must immediately reset backoff and re-probe"
        );
        // Complete a failing probe after reset and verify cooldown restarted at 1 (not 16).
        shift_up.finish_hold(false);
        t += ms(8);
        shift_up.flushed(t, ms(4), 128, None);
        t += ms(4);
        shift_up.flushed(t, ms(4), 128, Some(us(2_500)));
        t += ms(4);
        shift_up.flushed(t, ms(4), 128, Some(us(2_500)));
        assert_eq!(
            shift_up.plan_hold(128, 128, t),
            None,
            "first eligible opportunity after reset failure skips cooldown=1"
        );
        t += ms(4);
        shift_up.flushed(t, ms(4), 128, Some(us(2_500)));
        assert_eq!(
            shift_up.plan_hold(128, 128, t),
            Some(t + ms(4)),
            "second eligible opportunity re-probes (proving cooldown_cap reset to 1)"
        );

        // `<= 0.5×` concurrency shift (`128 -> 64`): resets cooldown immediately and merges!
        let mut t = start;
        let mut shift_down = drive_to_deep_backoff(&mut t);
        t += ms(4);
        shift_down.flushed(t, ms(4), 32, Some(us(2_500)));
        t += ms(4);
        shift_down.flushed(t, ms(4), 32, Some(us(2_500)));
        assert_eq!(
            shift_down.plan_hold(32, 32, t),
            Some(t + ms(4)),
            "0.5× shift (64 vs 128) must immediately reset backoff and re-probe"
        );
        // Verify full merge acceptance on the 64-client workload resets cleanly to steady state.
        shift_down.finish_hold(true);
        t += us(6_500);
        shift_down.flushed(t, ms(4), 64, Some(us(2_500)));
        assert_eq!(shift_down.plan_hold(1, 63, t + ms(1)), Some(t + ms(4)));
        shift_down.finish_hold(true);
        t += ms(7);
        shift_down.flushed(t, ms(4), 64, Some(ms(3)));
        // Now back in 1-wave steady state: standard hold_until holds automatically!
        assert!(shift_down.hold_until(1, 63).is_some());
    }

    /// AC-T1.1.1, T-PG.10.1: `DurableFlusher::hold_for_returning` wakes event-driven on
    /// `missing == 0` during an adaptive merge probe (never waiting out the deadline) and records
    /// a timeout with `missing > 0` so `Regroup::flushed` rejects and enters backoff.
    #[test]
    fn regroup_hold_for_returning_wakes_immediately_on_probe_and_records_timeout() {
        let ms = Duration::from_millis;
        let disk = Arc::new(Simulated::new(53, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = db.durable_flusher();
        flusher.hold_for_test();
        let mut d = Descender::new();

        // Part 1: event-driven early wake on `missing == 0` during a merge probe (`waiting = 4`,
        // `missing = 4`, `back = 1500 ms >= flush / 2 = 1000 ms` so standard `hold_until` returns
        // `None`, while adaptive probe holds up to `now + 2000 ms` and wakes immediately).
        for i in 0..4u8 {
            let ts = parallel_commit(&db, &mut d, &[b'w', i]);
            flusher.request(&db, ts);
        }
        let target_at = db.v.clock.committed_commits() + 4;
        flusher.regroup_at.store(target_at, Ordering::SeqCst);
        flusher
            .regrouped_us
            .store(super::REGROUP_US_MASK, Ordering::SeqCst);

        let now = Instant::now();
        let mut regroup = super::Regroup::default();
        regroup.flushed(now, ms(2_000), 4, None);
        regroup.flushed(now, ms(2_000), 4, Some(ms(1_500)));
        regroup.flushed(now, ms(2_000), 4, Some(ms(1_500)));
        assert_eq!(regroup.hold_until(4, 4), None);

        let db_bg = Arc::clone(&db);
        let flusher_bg = Arc::clone(flusher);
        let feeder = std::thread::spawn(move || {
            let mut bd = Descender::new();
            while !flusher_bg.holding.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
            for i in 0..4u8 {
                let ts = parallel_commit(&db_bg, &mut bd, &[b'm', i]);
                flusher_bg.request(&db_bg, ts);
            }
        });

        let held = flusher.hold_for_returning(&db, &mut regroup);
        let committed_after = db.v.clock.committed_commits();
        feeder.join().unwrap();
        assert!(held, "adaptive probe must actively hold 4+4 two-wave split");
        assert!(
            committed_after >= target_at,
            "hold_for_returning must wake on missing==0: committed={committed_after} < target={target_at}"
        );
        // Completing the coalesced flush with better-than-baseline duration advances to
        // `VerifyingMerged`, which holds the merged 8-client wave (`1 waiting, 7 missing`).
        let merged_end = now + ms(3_500);
        regroup.flushed(merged_end, ms(2_000), 8, Some(ms(1_500)));
        assert_eq!(regroup.hold_until(1, 7), None);
        assert_eq!(
            regroup.plan_hold(1, 7, merged_end + ms(100)),
            Some(merged_end + ms(2_000))
        );

        // Part 2: timeout with `missing > 0` records `collected_all = false`, forcing rejection
        // and backoff even if the subsequent `flushed()` timestamp alone looked fast.
        let target_miss = db.v.clock.committed_commits() + 4;
        flusher.regroup_at.store(target_miss, Ordering::SeqCst);
        flusher
            .regrouped_us
            .store(super::REGROUP_US_MASK, Ordering::SeqCst);
        let mut timeout_regroup = super::Regroup::default();
        let t0 = Instant::now();
        timeout_regroup.flushed(t0, ms(10), 4, None);
        timeout_regroup.flushed(t0, ms(10), 4, Some(ms(7)));
        timeout_regroup.flushed(t0, ms(10), 4, Some(ms(7)));
        let held_timeout = flusher.hold_for_returning(&db, &mut timeout_regroup);
        assert!(held_timeout);
        assert!(db.v.clock.committed_commits() < target_miss);
        // Even with an artificially short duration (15 ms < 20 ms baseline for 8 commits), the
        // recorded timeout MUST reject and engage cooldown=1 on the next eligible 2-wave trigger.
        let t1 = t0 + ms(15);
        timeout_regroup.flushed(t1, ms(10), 8, None);
        let t2 = t1 + ms(10);
        timeout_regroup.flushed(t2, ms(10), 4, Some(ms(7)));
        let t3 = t2 + ms(10);
        timeout_regroup.flushed(t3, ms(10), 4, Some(ms(7)));
        assert_eq!(
            timeout_regroup.plan_hold(8, 4, t3),
            None,
            "timeout without collecting missing must reject and engage cooldown=1"
        );
        let t4 = t3 + ms(10);
        timeout_regroup.flushed(t4, ms(10), 4, Some(ms(7)));
        assert_eq!(
            timeout_regroup.plan_hold(8, 4, t4),
            Some(t4 + ms(10)),
            "after skipping cooldown=1, next eligible two-wave opportunity re-probes"
        );

        {
            let mut work = flusher.work.lock();
            work.held = false;
            flusher.work_cv.notify_all();
        }
    }

    /// W50-FINAL-FIX P2 (`AC-T1.1.1`, `event-driven`, `no-shared-writes`): concurrent `request()`
    /// calls racing with `DurableFlusher::regroup_after` across a window transition must never
    /// poison the new window with a stale `prev_at` stamp (preventing both bogus `0 us`
    /// `ReturnSample::Returned` observations when `committed_commits() < next_at` and lost early
    /// `work_cv` wakeups in `hold_for_returning`).
    #[test]
    fn w50_final_p2_regroup_generation_prevents_stale_window_poisoning_and_lost_wakeup() {
        let ms = Duration::from_millis;
        let disk = Arc::new(Simulated::new(59, 2).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let flusher = db.durable_flusher();
        flusher.hold_for_test();
        let mut d = Descender::new();

        // Seed 4 committed commits so `committed_commits() >= 4`.
        let mut last_ts = 0u64;
        for i in 0..4u8 {
            last_ts = parallel_commit(&db, &mut d, &[b'p', i]);
            flusher.request(&db, last_ts);
        }
        let steady_committed = db.v.clock.committed_commits();

        // Phase 0: Deterministic sequential stale-window CAS proof — simulate a `request()` that
        // read `(raw_old, prev_at)` right before `regroup_after` arms `next_at` under `next_gen`.
        let mut det_regroup = super::Regroup::default();
        flusher.regroup_after(&db, &mut det_regroup, Instant::now(), 4);
        let raw_old = flusher.regrouped_us.load(Ordering::Acquire);
        assert_eq!(raw_old & super::REGROUP_US_MASK, super::REGROUP_US_MASK);
        // Transition to a fresh window with a higher generation.
        flusher.regroup_at.store(steady_committed, Ordering::SeqCst);
        flusher.regroup_after(&db, &mut det_regroup, Instant::now(), 8);
        let raw_new = flusher.regrouped_us.load(Ordering::Acquire);
        assert_ne!(
            raw_new >> super::REGROUP_GEN_SHIFT,
            raw_old >> super::REGROUP_GEN_SHIFT,
            "regroup_after must advance the window generation"
        );
        assert_eq!(raw_new & super::REGROUP_US_MASK, super::REGROUP_US_MASK);
        // Stale CAS from the prior generation MUST fail and leave `next_gen` armed.
        let stale_stamped = raw_old & !super::REGROUP_US_MASK;
        assert!(
            flusher
                .regrouped_us
                .compare_exchange(raw_old, stale_stamped, Ordering::SeqCst, Ordering::Relaxed)
                .is_err(),
            "stale CAS from previous generation must fail"
        );
        assert_eq!(
            flusher.regrouped_us.load(Ordering::Acquire),
            raw_new,
            "failed stale CAS must leave new generation armed"
        );

        // Phase 1: Race `regroup_after` (arming `next_at = steady_committed + 8 > steady_committed`)
        // against a concurrent thread repeatedly calling `request(&db, last_ts)` for an already-
        // reached stale `prev_at == steady_committed`. Because ZERO new commits occur during this
        // phase (`committed_commits()` stays strictly below `next_at`), a subsequent `regroup_after`
        // must NEVER observe a poisoned `ReturnSample::Returned`.
        let stop_racer = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop_racer);
        let db_bg = Arc::clone(&db);
        let flusher_bg = Arc::clone(flusher);
        let racer = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                flusher_bg.request(&db_bg, last_ts);
            }
        });

        let mut regroup = super::Regroup::default();
        let mut poisoned_samples = 0usize;
        for _ in 0..512 {
            // Re-arm a stale `prev_at == steady_committed` window that `racer` can satisfy, then
            // transition via `regroup_after` to `next_at = steady_committed + 8`.
            flusher.regroup_at.store(steady_committed, Ordering::SeqCst);
            let began = Instant::now();
            flusher.regroup_after(&db, &mut regroup, began, 8);
            assert_eq!(
                flusher.regroup_at.load(Ordering::Acquire),
                steady_committed + 8
            );
            // Let `racer` hammer `request()` while `committed == steady_committed < next_at`.
            std::thread::yield_now();
            // Advance to the next flush while `committed` is STILL `< next_at`: no client has
            // returned for `next_at`, so `regroup.back` MUST be `Missed`, NEVER `Returned`!
            let began2 = Instant::now();
            flusher.regroup_after(&db, &mut regroup, began2, 8);
            if matches!(regroup.back, Some(super::ReturnSample::Returned { .. })) {
                poisoned_samples += 1;
                break;
            }
        }
        stop_racer.store(true, Ordering::Relaxed);
        racer.join().unwrap();
        assert_eq!(
            poisoned_samples, 0,
            "stale request() raced regroup_after and poisoned new window with bogus ReturnSample::Returned"
        );

        // Phase 2: Prove early `hold_for_returning` wakeup works reliably right after
        // `regroup_after` transitions out of a reached `prev_at`, and records a genuine return
        // duration (not a stale pre-window timestamp).
        let mut arm_regroup = super::Regroup::default();
        flusher
            .regroup_at
            .store(db.v.clock.committed_commits(), Ordering::SeqCst);
        flusher.regroup_after(&db, &mut arm_regroup, Instant::now(), 4);
        let target_at = flusher.regroup_at.load(Ordering::Acquire);
        assert_eq!(target_at, db.v.clock.committed_commits() + 4);
        // Simulate a stale reader that observed the old `prev_at` calling `request()` BEFORE the
        // 4 new commits land — it must NOT disarm or stamp the new window!
        flusher.request(&db, last_ts);

        // Commit 1 of 4 so `missing = 3` enters `hold_for_returning`.
        let ts1 = parallel_commit(&db, &mut d, b"w0");
        flusher.request(&db, ts1);
        let committed_now = db.v.clock.committed_commits();
        let waiting_now = committed_now.saturating_sub(db.v.clock.durable_commits());
        let now = Instant::now();
        let mut wake_regroup = super::Regroup::default();
        wake_regroup.flushed(now, ms(2_000), 4, None);
        wake_regroup.flushed(now, ms(2_000), 4, Some(ms(5)));
        assert!(
            wake_regroup.hold_until(waiting_now, 3).is_some(),
            "test setup must satisfy single-wave break-even (waiting={waiting_now}, missing=3)"
        );

        let cancel_feeder = Arc::new(AtomicBool::new(false));
        let cancel_bg = Arc::clone(&cancel_feeder);
        let db_wake = Arc::clone(&db);
        let flusher_wake = Arc::clone(flusher);
        let feeder = std::thread::spawn(move || {
            let mut bd = Descender::new();
            while !flusher_wake.holding.load(Ordering::SeqCst) {
                if cancel_bg.load(Ordering::Relaxed) {
                    return;
                }
                std::thread::yield_now();
            }
            for i in 1..4u8 {
                let ts = parallel_commit(&db_wake, &mut bd, &[b'w', i]);
                flusher_wake.request(&db_wake, ts);
            }
        });

        let held = flusher.hold_for_returning(&db, &mut wake_regroup);
        cancel_feeder.store(true, Ordering::Relaxed);
        feeder.join().unwrap();
        assert!(held, "hold_for_returning must hold while missing=3");
        assert!(
            db.v.clock.committed_commits() >= target_at,
            "hold_for_returning must wake on missing==0"
        );
        flusher.regroup_after(&db, &mut wake_regroup, Instant::now(), 4);
        assert!(
            matches!(
                wake_regroup.back,
                Some(super::ReturnSample::Returned { count: 4, .. })
            ),
            "regroup_after must record genuine ReturnSample::Returned for count=4"
        );

        {
            let mut work = flusher.work.lock();
            work.held = false;
            flusher.work_cv.notify_all();
        }
    }

    /// AC-T1.1.1, T-PG.10.1: a held flush never waits on a client that doesn't come back. Do: make
    /// pairs of commits durable from two threads until the flusher has seen both return, then commit
    /// from one thread alone, over and over. Expect: every lone commit is made durable.
    #[test]
    fn a_held_flush_goes_on_without_a_client_that_never_returns() {
        let disk = Arc::new(Simulated::new(41, 1).unwrap());
        let cmp = || -> Comparator { Box::new(|a: &[u8], b: &[u8]| a.cmp(b)) };
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let commit = |key: &[u8]| {
            let mut d = Descender::new();
            let mut txn = db.begin().unwrap();
            db.put(&mut d, &mut txn, 0, key, b"v").unwrap();
            let (ts, _, _) = db
                .commit_opt_with_routed_returning_scratch(
                    txn,
                    &mut d,
                    CommitDurability::GroupFlusher,
                    None::<fn() -> Result<()>>,
                )
                .unwrap();
            db.wait_durable(ts).unwrap();
            assert!(db.durable_published() >= ts);
        };
        std::thread::scope(|scope| {
            for client in 0..2u8 {
                let commit = &commit;
                scope.spawn(move || {
                    for round in 0..64u8 {
                        commit(&[client, round]);
                    }
                });
            }
        });
        for round in 0..64u8 {
            commit(&[2, round]);
        }
    }

    /// T-T1.3.1: with seal S reserved and unwritten, a commit C > S lands on lane 0's stripe and a
    /// reader's durable finish flushes through C; the flusher then writes S as
    /// `flush_durable_through` does after its reservation. Lane 0 must hold S before C, so the
    /// log reopens with both rows (a lane holding S after C is refused as corrupt).
    #[test]
    fn reader_finish_keeps_a_later_lane0_commit_behind_a_reserved_seal() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            parallel_commit(&db, &mut d, b"par");
            let seal_guard = db.seal_flush_lock.lock();
            let (sealed_ts, seal) = reserve_seal(&db);
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"later", b"2").unwrap();
            let later = db.commit(t, &mut d, LaneId::zero(), false).unwrap();
            assert!(
                later > sealed_ts,
                "non-vacuity: C is past the reserved seal"
            );
            let reader = db.begin().unwrap();
            assert!(db.end_unwritten(reader).unwrap().is_none());
            db.redo
                .sync_all_arc_with_seal(&db.disk, sealed_ts, Some(seal))
                .unwrap();
            db.v.clock.settle_seal(sealed_ts);
            db.v.clock.advance_durable(sealed_ts);
            drop(seal_guard);
            std::mem::forget(db);
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice())
        );
        assert_eq!(
            got.get(b"later".as_slice()).map(Vec::as_slice),
            Some(b"2".as_slice())
        );
    }

    /// T-T1.3.1: the SQL reader finish (`end_unwritten_durable_if(txn, true)`, what `switch.rs`
    /// runs under `SyncMode::Full`) on a snapshot covering a parallel commit whose seal is pending.
    #[test]
    fn sql_reader_finish_end_unwritten_durable_if_writes_the_pending_seal() {
        let disk = Arc::new(Simulated::new(5, 2).unwrap());
        let (pts, claimed);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            pts = parallel_commit(&db, &mut d, b"par");
            let reader = db.begin().unwrap();
            assert!(
                reader.max_seen_ts() >= pts,
                "non-vacuity: the snapshot covers the commit"
            );
            assert!(
                db.v.clock.has_unsettled_seal(),
                "non-vacuity: seal not on disk"
            );
            let (left, _) = db.end_unwritten_durable_if(reader, true).unwrap();
            assert!(left.is_none());
            claimed = db.durable_published();
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        assert_durable_finish_kept(disk, pts, claimed, "end_unwritten_durable_if reader finish");
    }

    /// T-T1.3.1: a tree made (`log_alone`, durable before it returns) after a parallel commit
    /// whose seal is pending writes the seal first: the log reopens, the tree and the parallel
    /// commit both recovered.
    #[test]
    fn log_alone_after_a_pending_seal_writes_it_first() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let (pts, claimed, tree);
        {
            let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            pts = parallel_commit(&db, &mut d, b"par");
            assert!(
                db.v.clock.has_unsettled_seal(),
                "non-vacuity: seal not on disk"
            );
            tree = db.make_tree(&mut d, cmp()).unwrap();
            claimed = db.durable_published();
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, tree, b"k", b"v")
            .expect("the tree made before the cut is recovered");
        db.abort(t, &mut d).unwrap();
        drop(db);
        assert_durable_finish_kept(disk, pts, claimed, "log_alone after a pending seal");
    }

    /// T-T1.3.1 (rev3-v2-agy `repro_p0_has_unsettled_seal_race.sh`): one thread makes a parallel
    /// commit, seals it pending and reserves its marker while another reads `has_unsettled_seal`
    /// without pause from the commit on. The marker is written only after the reader stops, so
    /// expect every read between the commit and the reservation to be `true`: a `false` while the
    /// seal moves from pending to reserved lets `flush_durable_through` acknowledge the epoch with
    /// no marker on disk.
    #[test]
    fn a_seal_moving_from_pending_to_reserved_never_reads_as_settled() {
        const CYCLES: usize = 2_000;
        /// Tells the reader the writer has ended, so a writer's failure ends the reader too.
        struct Ended<'a>(&'a AtomicBool);
        impl Drop for Ended<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let db = Database::open(Arc::new(Simulated::new(5, 2).unwrap()), 2_000, 1, cmp).unwrap();
        let (committed, seen, reserved, checked) = (
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicUsize::new(0),
        );
        let ended = AtomicBool::new(false);
        let misses = std::thread::scope(|s| {
            let reader = s.spawn(|| {
                let mut misses = 0usize;
                for cycle in 1..=CYCLES {
                    while committed.load(Ordering::Acquire) < cycle {
                        if ended.load(Ordering::Acquire) {
                            return misses;
                        }
                        std::hint::spin_loop();
                    }
                    seen.store(cycle, Ordering::Release);
                    while reserved.load(Ordering::Acquire) < cycle {
                        if ended.load(Ordering::Acquire) {
                            return misses;
                        }
                        if !db.v.clock.has_unsettled_seal() {
                            misses += 1;
                        }
                    }
                    checked.store(cycle, Ordering::Release);
                }
                misses
            });
            {
                let _ended = Ended(&ended);
                let mut d = Descender::new();
                for cycle in 1..=CYCLES {
                    // A checkpoint this commit makes due may seal its epoch pending already.
                    let mut p = db.begin().unwrap();
                    db.put(&mut d, &mut p, 0, &cycle.to_le_bytes(), b"1")
                        .unwrap();
                    db.commit_opt_with_routed_returning_scratch(
                        p,
                        &mut d,
                        CommitDurability::GroupFlusher,
                        None::<fn() -> Result<()>>,
                    )
                    .unwrap();
                    committed.store(cycle, Ordering::Release);
                    while seen.load(Ordering::Acquire) < cycle {
                        std::hint::spin_loop();
                    }
                    let _ = db.v.clock.seal_if_dirty();
                    let (_, (from_ts, seal_ts)) = reserve_seal(&db);
                    reserved.store(cycle, Ordering::Release);
                    while checked.load(Ordering::Acquire) < cycle {
                        std::hint::spin_loop();
                    }
                    db.write_seal(from_ts, seal_ts).unwrap();
                }
            }
            reader.join().unwrap()
        });
        assert_eq!(
            misses, 0,
            "has_unsettled_seal read false {misses} times with a seal pending or reserved"
        );
    }

    /// T-T1.3.1 (v1-agy rung-4 trace): seal S reserved, a lane-0 commit C > S unflushed, then a
    /// checkpoint switches the redo turn and has its copy refused for memory, leaving C alone in
    /// the switched-from turn. Expect `sync_through(S)` to write S and return (not spin on a turn
    /// holding nothing it may drain), and both rows recovered after a power cut once C is flushed.
    #[test]
    fn a_seal_flush_after_a_refused_checkpoint_switch_ends() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        {
            let db = Arc::new(Database::open(disk.clone(), 2_000, 1, cmp).unwrap());
            let mut d = Descender::new();
            parallel_commit(&db, &mut d, b"par");
            let (sealed_ts, _) = reserve_seal(&db);
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, b"later", b"2").unwrap();
            let later = db.commit(t, &mut d, LaneId::zero(), false).unwrap();
            assert!(
                later > sealed_ts,
                "non-vacuity: C is past the reserved seal"
            );
            db.v.pool.refuse_next_copy();
            assert!(matches!(db.checkpoint(), Err(LimboError::MemoryBudget(_))));
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let flusher = Arc::clone(&db);
            std::thread::spawn(move || {
                let _ = done_tx.send(flusher.sync_through(sealed_ts));
            });
            // Hang guard only: a livelocked flush never answers.
            let synced = done_rx
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("sync_through of the reserved seal never returned");
            synced.unwrap();
            assert!(db.v.clock.durable_published() >= sealed_ts);
            assert!(!db.v.clock.has_unsettled_seal());
            db.sync_through(later).unwrap();
            disk.power_cut().unwrap();
            std::mem::forget(db);
        }
        let got = rows(&Database::open(disk, 2_000, 1, cmp).unwrap());
        assert_eq!(
            got.get(b"par".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice())
        );
        assert_eq!(
            got.get(b"later".as_slice()).map(Vec::as_slice),
            Some(b"2".as_slice())
        );
    }

    /// T-T1.3.1: verifies both reader-only lock-free publication (`seal_if_dirty` advances
    /// `visible` while leaving the epoch dirty and `seal_fence < pts`) and over 2,000 parallel
    /// epochs that a concurrent reader spinning on `seal_fence` never observes a fence `>= pts`
    /// while the writer drives the exclusive dirty->pending (`seal_locked`) or dirty->reserved
    /// (`seal_for_durable_flush`) seal transition.
    #[test]
    fn the_seal_fence_never_uncovers_an_epoch_being_sealed() {
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
        // Reader-only lock-free publication (`seal_if_dirty`) advances `visible` without clearing
        // `epoch_dirty` or uncovering `seal_fence`.
        {
            let disk = Arc::new(Simulated::new(5, 2).unwrap());
            let db = Database::open(disk, 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let pts = parallel_commit(&db, &mut d, b"par");
            let clock = &db.v.clock;
            assert!(clock.is_epoch_dirty_for_test());
            assert!(!clock.has_pending_seal_for_test());
            assert!(!clock.has_reserved_seal_for_test());
            let vis = clock.seal_if_dirty();
            assert!(vis >= pts, "seal_if_dirty must publish {pts}, got {vis}");
            assert!(
                clock.is_epoch_dirty_for_test(),
                "reader-only seal_if_dirty must leave epoch_dirty set"
            );
            assert!(
                clock.seal_fence() < pts,
                "reader-only seal_if_dirty must keep seal_fence below {pts}"
            );
        }

        for cycle in 0..2_000u32 {
            let disk = Arc::new(Simulated::new(5, 2).unwrap());
            let db = Database::open(disk, 2_000, 1, cmp).unwrap();
            let mut d = Descender::new();
            let pts = parallel_commit(&db, &mut d, b"par");
            let clock = &db.v.clock;
            assert!(
                clock.is_epoch_dirty_for_test(),
                "cycle {cycle}: parallel commit must start with dirty epoch"
            );
            assert!(
                clock.seal_fence() < pts,
                "cycle {cycle}: initial seal_fence must clamp below {pts}"
            );
            let reading = AtomicBool::new(false);
            let sealed = AtomicBool::new(false);
            let worst = std::thread::scope(|s| {
                let reader = s.spawn(|| {
                    let mut worst = 0;
                    loop {
                        let fence = clock.seal_fence();
                        reading.store(true, AtomicOrdering::Release);
                        // Read after the fence: a fence read once the transition finishes below is
                        // never counted.
                        if sealed.load(AtomicOrdering::Acquire) {
                            return worst;
                        }
                        worst = worst.max(fence);
                    }
                });
                while !reading.load(AtomicOrdering::Acquire) {
                    std::hint::spin_loop();
                }
                if cycle % 2 == 0 {
                    let vis = clock.seal_dirty_to_pending_for_test();
                    assert!(vis >= pts);
                    assert!(
                        !clock.is_epoch_dirty_for_test(),
                        "cycle {cycle}: exclusive seal_locked must clear epoch_dirty"
                    );
                    assert!(
                        clock.has_pending_seal_for_test(),
                        "cycle {cycle}: exclusive seal_locked must record pending_seal_from"
                    );
                } else {
                    let (_, reserved) = clock.seal_for_durable_flush(|_| {}).unwrap();
                    let (from_ts, seal_ts) = reserved.expect("dirty epoch must reserve a seal");
                    assert!(
                        from_ts < pts && seal_ts > pts,
                        "cycle {cycle}: reserved seal ({from_ts}, {seal_ts}) must bracket {pts}"
                    );
                    assert!(
                        !clock.is_epoch_dirty_for_test(),
                        "cycle {cycle}: seal_for_durable_flush must clear epoch_dirty"
                    );
                    assert!(
                        clock.has_reserved_seal_for_test(),
                        "cycle {cycle}: seal_for_durable_flush must set seal_in_flight"
                    );
                }
                sealed.store(true, AtomicOrdering::Release);
                reader.join().unwrap()
            });
            assert!(
                worst < pts,
                "cycle {cycle}: seal_fence {worst} uncovered parallel commit {pts}"
            );
            assert!(
                clock.seal_fence() < pts,
                "cycle {cycle}: post-transition unsettled seal_fence must stay below {pts}"
            );
        }
    }

    /// T-T1.3.1: the group flusher has flushed without error, then a flush outside it (a
    /// checkpoint's cut, a `SyncInline` commit) fails and poisons the redo log. Expect:
    /// `durable_wait_error` refuses with that failure, never `Ok(())`.
    #[test]
    fn durable_wait_error_reports_a_redo_poisoned_outside_the_flusher() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Arc::new(Database::open(disk, 2_000, 1, cmp).unwrap());
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"k", b"v").unwrap();
        let (ts, _, _) = db
            .commit_opt_with_routed_returning_scratch(
                t,
                &mut d,
                CommitDurability::GroupFlusher,
                None::<fn() -> Result<()>>,
            )
            .unwrap();
        db.wait_durable(ts).unwrap();
        db.durable_wait_error().unwrap();
        db.redo
            .poison(&LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::Other,
                "a checkpoint's cut",
            )));
        let got = db.durable_wait_error();
        assert!(
            matches!(
                got,
                Err(LimboError::CompletionError(CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    "a checkpoint's cut"
                )))
            ),
            "the poisoned redo log was reported usable: {got:?}"
        );
    }

    /// PG-W2 58030 (T-T1.3.1): the disk's sync barrier fails under a durable commit. Expect: the
    /// commit, the redo log after it, and `durable_wait_error` each refuse with the disk's typed
    /// I/O failure (`CompletionError`), not an untyped internal error.
    #[test]
    fn a_failed_sync_is_the_disks_io_error_everywhere() {
        let disk = Arc::new(Simulated::new(5, 1).unwrap());
        let db = Database::open(disk.clone(), 2_000, 1, cmp).unwrap();
        let mut d = Descender::new();
        disk.inject_fault_after(
            0,
            crate::storage::versioned::io_ring::FaultStage::SyncBarrier,
        );
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, b"k", b"v").unwrap();
        let committed = db.commit(t, &mut d, db.lane(), true);
        assert!(
            matches!(committed, Err(LimboError::CompletionError(_))),
            "{committed:?}"
        );
        let usable = db.redo.usable();
        assert!(
            matches!(usable, Err(LimboError::CompletionError(_))),
            "{usable:?}"
        );
        let waited = db.durable_wait_error();
        assert!(
            matches!(waited, Err(LimboError::CompletionError(_))),
            "{waited:?}"
        );
    }

    /// R2 Finding #1: `Database::collect()` prunes `HeaderHistory` strictly against the live
    /// reader watermark (`Clock::low_watermark`), never against `let_go_accum`'s `Txn`-only
    /// admission floor, preserving historical headers for open `Snapshot`s and active `Txn`s.
    #[test]
    fn collect_preserves_header_history_for_open_snapshot_and_txn() {
        let disk = Arc::new(Simulated::new(127, 2).unwrap());
        let db = Database::open(disk, 256, 2, cmp).unwrap();
        let mut d = Descender::new();
        let write = |d: &mut Descender, version: u8| {
            let mut t = db.begin().unwrap();
            db.put(d, &mut t, 1, b"k", &[version]).unwrap();
            db.set_header(&mut t, HeaderMetadata::new(0, i32::from(version), 0, 0))
                .unwrap();
            db.commit(t, d, db.lane(), true).unwrap();
        };

        write(&mut d, 11);
        let reader_snap = db.snapshot().unwrap();
        write(&mut d, 22);
        let reader_txn = db.begin().unwrap();
        write(&mut d, 33);

        assert_eq!(
            (
                db.get(&mut d, &reader_snap, 1, b"k").unwrap().unwrap(),
                db.header_at(reader_snap.start).user_version
            ),
            (vec![11], 11)
        );
        assert_eq!(db.header_at(reader_txn.start).user_version, 22);

        db.collect(&mut d).unwrap();
        assert_eq!(
            (
                db.get(&mut d, &reader_snap, 1, b"k").unwrap().unwrap(),
                db.header_at(reader_snap.start).user_version
            ),
            (vec![11], 11)
        );
        assert_eq!(db.header_at(reader_txn.start).user_version, 22);
        assert_eq!(db.header_metadata().user_version, 33);

        // Closing the older snapshot lets collect prune version 11 while still protecting txn@22.
        db.close_snapshot(reader_snap);
        db.collect(&mut d).unwrap();
        assert_eq!(db.header_at(reader_txn.start).user_version, 22);
        assert_eq!(db.header_metadata().user_version, 33);

        db.abort(reader_txn, &mut d).unwrap();
        db.collect(&mut d).unwrap();
        assert_eq!(db.header_metadata().user_version, 33);
    }

    /// R2 Finding #10: `HeaderAuthority` explicitly distinguishes `Absent`, `V1Partial`, and
    /// `V2Complete` across recovery and promotes `V1Partial` to `V2Complete` on legacy import.
    #[test]
    fn header_authority_distinguishes_absent_v1_partial_and_v2_complete() {
        let disk = Arc::new(Simulated::new(91, 2).unwrap());
        {
            let db = Database::open(disk.clone(), 256, 2, cmp).unwrap();
            assert_eq!(db.header_authority(), HeaderAuthority::V2Complete);
            assert!(db.has_authoritative_header());
        }
        // Overwrite redo lane 0 turn 0 with a compact v1 Op::Header after stripping journal 0's
        // header list to simulate a genuine pre-migration c07201ea v1 store.
        let j0_len = usize::try_from(disk.len(File::Journal).unwrap()).unwrap();
        let mut j0 = vec![0u8; j0_len];
        assert_eq!(disk.read_at(File::Journal, 0, &mut j0).unwrap(), j0_len);
        let body_len = usize::try_from(u64::from_le_bytes(j0[8..16].try_into().unwrap())).unwrap();
        let body = &j0[24..24 + body_len];
        let ts = u64::from_le_bytes(body[8..16].try_into().unwrap());
        let roots = usize::try_from(u64::from_le_bytes(body[24..32].try_into().unwrap())).unwrap();
        let list_len_at = 32 + roots * 8;
        let old_list_len = usize::try_from(u64::from_le_bytes(
            body[list_len_at..list_len_at + 8].try_into().unwrap(),
        ))
        .unwrap();
        let pages_tail = &body[list_len_at + 8 + old_list_len..];

        // 1. Absent: empty list, no redo header.
        let write_journal_ops = |ops: &[Op]| {
            let encoded_list = redo::encode(ts, ops).unwrap();
            let mut new_body = Vec::new();
            new_body.extend_from_slice(&body[..list_len_at]);
            new_body.extend_from_slice(&u64::try_from(encoded_list.len()).unwrap().to_le_bytes());
            new_body.extend_from_slice(&encoded_list);
            new_body.extend_from_slice(pages_tail);
            let sealed = seal(JOURNAL_MAGIC, &new_body).unwrap();
            disk.truncate(File::Journal, 0).unwrap();
            disk.write_sync(File::Journal, 0, &sealed).unwrap();
        };
        write_journal_ops(&[]);
        {
            let db = Database::open(disk.clone(), 256, 2, cmp).unwrap();
            assert_eq!(db.header_authority(), HeaderAuthority::Absent);
            assert!(!db.has_authoritative_header());
        }

        // 2. V1Partial: compact 28-byte v1 Op::Header (pg_next_oid = 25001, default extended fields).
        write_journal_ops(&[Op::Header(HeaderMetadata::new(0, 0, 0, 25_001))]);
        {
            let db = Database::open(disk.clone(), 256, 2, cmp).unwrap();
            assert_eq!(db.header_authority(), HeaderAuthority::V1Partial);
            assert!(!db.has_authoritative_header());
            assert_eq!(db.header_metadata().pg_next_oid, 25_001);

            let mut d = Descender::new();
            let legacy_pager = HeaderMetadata {
                schema_cookie: 2,
                user_version: 37,
                application_id: 919,
                pg_next_oid: 0,
                page_size: 8192,
                ..HeaderMetadata::default()
            };
            let merged = db.import_legacy_header(&mut d, legacy_pager).unwrap();
            assert_eq!(merged.pg_next_oid, 25_001);
            assert_eq!(merged.page_size, 8192);
            assert_eq!(merged.user_version, 37);
            assert_eq!(merged.application_id, 919);
            assert_eq!(merged.schema_cookie, 2);
            assert_eq!(db.header_authority(), HeaderAuthority::V2Complete);
            db.checkpoint().unwrap();
        }

        // 3. Reopen after checkpoint preserves V2Complete and all merged fields.
        {
            let db = Database::open(disk.clone(), 256, 2, cmp).unwrap();
            assert_eq!(db.header_authority(), HeaderAuthority::V2Complete);
            let meta = db.header_metadata();
            assert_eq!(
                (
                    meta.schema_cookie,
                    meta.user_version,
                    meta.application_id,
                    meta.pg_next_oid,
                    meta.page_size
                ),
                (2, 37, 919, 25_001, 8192)
            );
        }
    }

    /// Counting and fault-injecting `Disk` wrapper over `Simulated` for `W4-B1a` end-to-end
    /// `Database` single-round flush and seal-before-data crash proofs.
    struct DbSealWaveDisk {
        inner: Simulated,
        lane_syncs: Vec<AtomicU64>,
        fail_lane: AtomicUsize,
        lane0_synced: AtomicBool,
    }

    impl DbSealWaveDisk {
        const NO_FAIL: usize = usize::MAX;

        fn new(seed: u64, lanes: usize) -> Self {
            Self {
                inner: Simulated::new(seed, lanes).unwrap(),
                lane_syncs: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
                fail_lane: AtomicUsize::new(Self::NO_FAIL),
                lane0_synced: AtomicBool::new(false),
            }
        }

        fn lane_syncs(&self, lane: usize) -> u64 {
            self.lane_syncs[lane].load(Ordering::Acquire)
        }

        fn arm_fail_lane_after_lane0(&self, lane: usize) {
            self.lane0_synced.store(false, Ordering::Release);
            self.fail_lane.store(lane, Ordering::Release);
        }

        fn disarm(&self) {
            self.fail_lane.store(Self::NO_FAIL, Ordering::Release);
        }

        fn before_redo_write(&self, file: File) -> Result<()> {
            if let File::Redo { lane, .. } = file {
                self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
                if self.fail_lane.load(Ordering::Acquire) == lane {
                    let start = std::time::Instant::now();
                    while !self.lane0_synced.load(Ordering::Acquire) {
                        assert!(
                            start.elapsed() < std::time::Duration::from_secs(10),
                            "lane 0 seal did not finish before faulted lane {lane}"
                        );
                        std::thread::yield_now();
                    }
                    return Err(LimboError::CompletionError(CompletionError::IOError(
                        std::io::ErrorKind::BrokenPipe,
                        "injected lane failure after lane 0 seal",
                    )));
                }
            }
            Ok(())
        }
    }

    impl Disk for DbSealWaveDisk {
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
            self.before_redo_write(file)?;
            let res = self.inner.write_sync(file, offset, data);
            if matches!(file, File::Redo { lane: 0, .. }) {
                self.lane0_synced.store(true, Ordering::Release);
            }
            res
        }

        fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
            self.before_redo_write(file)?;
            let res = self.inner.write_vectored_sync(file, offset, slices);
            if matches!(file, File::Redo { lane: 0, .. }) {
                self.lane0_synced.store(true, Ordering::Release);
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

    /// Do: commit parallel `GroupFlusher` rows spanning lanes 0, 1, 2 (keeping lane 3 clean via
    /// `set_routing_lanes(3)`), flush one round via `flush_durable_through` and a second round via
    /// the live `DurableFlusher::run_loop` (`wait_durable`), then cut power and reopen
    /// (`T-T1.3.1`).
    /// Expect: each multi-lane sealed flush issues strictly `1` sync on lane 0 (not `2`), `1` sync
    /// on each other dirty lane, `0` syncs on clean lane 3, `0` redundant post-seal syncs, and
    /// recovers every acknowledged row.
    #[test]
    fn w4_b1a_multi_lane_durable_epoch_flushes_in_one_round_with_zero_redundant_post_seal_sync() {
        let wave_disk = Arc::new(DbSealWaveDisk::new(157, 4));
        let disk: Arc<dyn Disk> = wave_disk.clone();
        let mut expected = BTreeMap::new();
        {
            let db = Arc::new(Database::open(disk.clone(), 2_000, 1, cmp).unwrap());
            db.set_routing_lanes(3).unwrap();

            // Round 1 (direct `flush_durable_through`): populate lanes 0, 1, 2 into one parallel
            // epoch across 5 distinct OS threads synchronized at a barrier before committing so
            // `begin()` cannot seal between commits and `allocate_parallel_ts` lane indices cover
            // all 3 residues mod 3 deterministically across any power-of-2 stripe wrap.
            let mut hit_lanes = [false; 3];
            let mut max_ts = 0u64;
            let r1_barrier = Arc::new(std::sync::Barrier::new(5));
            let r1_handles: Vec<_> = (0..5u8)
                .map(|i| {
                    let db_t = Arc::clone(&db);
                    let barrier = Arc::clone(&r1_barrier);
                    let k = format!("r1-{i:02}").into_bytes();
                    let v = format!("v1-{i:02}").into_bytes();
                    std::thread::spawn(move || {
                        let mut d = Descender::new();
                        let mut p = db_t.begin().unwrap();
                        barrier.wait();
                        db_t.put(&mut d, &mut p, 0, &k, &v).unwrap();
                        let (ts, lane, _) = db_t
                            .commit_opt_with_routed_returning_scratch(
                                p,
                                &mut d,
                                CommitDurability::GroupFlusher,
                                None::<fn() -> Result<()>>,
                            )
                            .unwrap();
                        (k, v, ts, lane)
                    })
                })
                .collect();
            for h in r1_handles {
                let (k, v, ts, lane) = h.join().unwrap();
                hit_lanes[lane.index()] = true;
                max_ts = max_ts.max(ts);
                expected.insert(k, v);
            }
            assert!(
                hit_lanes.iter().all(|&h| h),
                "non-vacuity: epoch must dirty lanes 0, 1, 2"
            );

            let before: [u64; 4] = std::array::from_fn(|l| wave_disk.lane_syncs(l));
            let durable = db.flush_durable_through(max_ts).unwrap();
            assert!(durable >= max_ts);
            assert!(db.durable_published() >= max_ts);
            assert!(!db.v.clock.has_unsettled_seal());
            assert_eq!(
                wave_disk.lane_syncs(0) - before[0],
                1,
                "lane 0 must execute exactly 1 barrier per multi-lane sealed round (not 2)"
            );
            assert_eq!(wave_disk.lane_syncs(1) - before[1], 1);
            assert_eq!(wave_disk.lane_syncs(2) - before[2], 1);
            assert_eq!(
                wave_disk.lane_syncs(3) - before[3],
                0,
                "clean lane 3 must perform 0 syncs"
            );

            // Re-syncing already durable watermark performs 0 extra syncs.
            let after_r1: [u64; 4] = std::array::from_fn(|l| wave_disk.lane_syncs(l));
            db.sync_through(db.durable_published()).unwrap();
            for (l, &before_syncs) in after_r1.iter().enumerate() {
                assert_eq!(wave_disk.lane_syncs(l), before_syncs);
            }

            // Round 2 (through live `DurableFlusher::run_loop`): hold flusher while queuing all 3
            // lanes, release, and wait via `wait_durable`.
            let flusher = db.durable_flusher();
            flusher.hold_for_test();
            let mut hit_r2 = [false; 3];
            let mut max_r2 = 0u64;
            let r2_barrier = Arc::new(std::sync::Barrier::new(5));
            let r2_handles: Vec<_> = (0..5u8)
                .map(|i| {
                    let db_t = Arc::clone(&db);
                    let barrier = Arc::clone(&r2_barrier);
                    let k = format!("r2-{i:02}").into_bytes();
                    let v = format!("v2-{i:02}").into_bytes();
                    std::thread::spawn(move || {
                        let mut d = Descender::new();
                        let mut p = db_t.begin().unwrap();
                        barrier.wait();
                        db_t.put(&mut d, &mut p, 0, &k, &v).unwrap();
                        let (ts, lane, _) = db_t
                            .commit_opt_with_routed_returning_scratch(
                                p,
                                &mut d,
                                CommitDurability::GroupFlusher,
                                None::<fn() -> Result<()>>,
                            )
                            .unwrap();
                        (k, v, ts, lane)
                    })
                })
                .collect();
            for h in r2_handles {
                let (k, v, ts, lane) = h.join().unwrap();
                hit_r2[lane.index()] = true;
                max_r2 = max_r2.max(ts);
                expected.insert(k, v);
            }
            assert!(hit_r2.iter().all(|&h| h));
            let before_r2: [u64; 4] = std::array::from_fn(|l| wave_disk.lane_syncs(l));
            {
                let mut w = flusher.work.lock();
                w.held = false;
                flusher.work_cv.notify_all();
            }
            db.wait_durable(max_r2).unwrap();
            assert_eq!(
                wave_disk.lane_syncs(0) - before_r2[0],
                1,
                "DurableFlusher round must execute exactly 1 barrier on lane 0 (not 2)"
            );
            assert_eq!(wave_disk.lane_syncs(1) - before_r2[1], 1);
            assert_eq!(wave_disk.lane_syncs(2) - before_r2[2], 1);
            assert_eq!(wave_disk.lane_syncs(3) - before_r2[3], 0);

            wave_disk.inner.power_cut().unwrap();
            std::mem::forget(db);
        }

        let reopened = Database::open(disk, 2_000, 1, cmp).unwrap();
        assert_eq!(rows(&reopened), expected);
    }

    /// Do: commit an acknowledged baseline row, then buffer a 2-lane parallel epoch hitting lanes
    /// 0 and 1, force lane 0 (carrying `Op::EpochSeal`) to finish syncing FIRST while lane 1 fails
    /// with `CompletionError::IOError`, cut power, and reopen (`T-T1.3.1`).
    /// Expect: `flush_durable_through` fails with typed `CompletionError`, `durable_published()`
    /// and `durable()` never advance past the baseline commit, the raw disk genuinely holds lane
    /// 0's orphan seal (non-vacuity), and reopen recovers the exact baseline row with zero orphan
    /// epoch rows admitted.
    #[test]
    fn w4_b1a_database_seal_before_data_power_cut_never_advances_durable_published_and_reopens_clean(
    ) {
        let wave_disk = Arc::new(DbSealWaveDisk::new(163, 2));
        let disk: Arc<dyn Disk> = wave_disk.clone();
        let base_ts;
        {
            let db = Arc::new(Database::open(disk.clone(), 2_000, 1, cmp).unwrap());
            let mut d = Descender::new();
            let mut base = db.begin().unwrap();
            db.put(&mut d, &mut base, 0, b"base", b"acked").unwrap();
            base_ts = db.commit(base, &mut d, LaneId::zero(), true).unwrap();
            assert_eq!(db.durable_published(), base_ts);

            let mut saw = [false; 2];
            let mut max_ts = base_ts;
            for i in 0..8u8 {
                let db_t = Arc::clone(&db);
                let (ts, lane) = std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let k = format!("wave1-{i:02}").into_bytes();
                    let mut p = db_t.begin().unwrap();
                    db_t.put(&mut d, &mut p, 0, &k, b"unacked").unwrap();
                    let (ts, lane, _) = db_t
                        .commit_opt_with_routed_returning_scratch(
                            p,
                            &mut d,
                            CommitDurability::GroupFlusher,
                            None::<fn() -> Result<()>>,
                        )
                        .unwrap();
                    (ts, lane)
                })
                .join()
                .unwrap();
                saw[lane.index()] = true;
                max_ts = max_ts.max(ts);
                if saw[0] && saw[1] {
                    break;
                }
            }
            assert!(
                saw[0] && saw[1],
                "non-vacuity: wave 1 must dirty both lanes"
            );

            wave_disk.arm_fail_lane_after_lane0(1);
            let res = db.flush_durable_through(max_ts);
            assert!(
                matches!(res, Err(LimboError::CompletionError(_))),
                "failed lane 1 must surface typed CompletionError, got {res:?}"
            );
            assert_eq!(
                db.durable_published(),
                base_ts,
                "durable_published must never advance past a failed multi-lane seal wave"
            );
            assert_eq!(db.durable(), base_ts);
            assert!(db.v.clock.has_reserved_seal());

            // Non-vacuity: verify lane 0 genuinely persisted an orphan `Op::EpochSeal` past base_ts.
            let found = redo::read(&*disk).unwrap();
            let lane0_has_orphan_seal = found.iter().filter(|f| f.lane == 0).any(|f| !f.is_empty());
            assert!(lane0_has_orphan_seal);
            let l0_len =
                usize::try_from(disk.len(File::Redo { lane: 0, turn: 0 }).unwrap()).unwrap();
            let mut l0_buf = vec![0u8; l0_len];
            disk.read_at(File::Redo { lane: 0, turn: 0 }, 0, &mut l0_buf)
                .unwrap();
            let (l0_recs, _) = redo::decode_all(&l0_buf).unwrap();
            assert!(
                l0_recs.iter().any(|r| {
                    r.ts > base_ts
                        && r.ops
                            .iter()
                            .any(|op| matches!(op, redo::Op::EpochSeal { .. }))
                }),
                "non-vacuity: lane 0 must hold orphan Op::EpochSeal on disk before power cut"
            );

            wave_disk.disarm();
            wave_disk.inner.power_cut().unwrap();
            std::mem::forget(db);
        }

        let reopened = Database::open(disk, 2_000, 1, cmp).unwrap();
        let got = rows(&reopened);
        let mut want = BTreeMap::new();
        want.insert(b"base".to_vec(), b"acked".to_vec());
        assert_eq!(
            got, want,
            "reopen must reject orphan lane-0 seal and recover exact prior durable prefix"
        );
    }

    /// Do: run 120 deterministic seeds (`0..120`), each with `2..=4` redo lanes, 3 concurrent
    /// writer threads issuing `CommitDurability::GroupFlusher` parallel commits (`Op::EpochSeal`
    /// single-round multi-lane flushes), interleaved live and refused checkpoints (`ParityHalves`
    /// split turns), and mid-workload `Simulated::crash_after` + `Simulated::power_cut()` crashes,
    /// then reopen and verify exact causal prefix recovery (`T-T1.3.1`).
    /// Expect: 0 lost acknowledged commits, 0 partial/bridged epoch holes, 100% exact prefix
    /// recovery across all 120 seeds, with non-vacuity counters proving multi-lane seals,
    /// `ParityHalves` split checkpoints, and truncated unacknowledged tails were all exercised.
    #[test]
    fn w4_b1a_120_seed_multilane_epoch_seal_and_parity_halves_power_cut_proof() {
        struct SeedRng(u64);
        impl SeedRng {
            fn new(seed: u64) -> Self {
                Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
            }
            fn next(&mut self) -> u64 {
                self.0 ^= self.0 >> 12;
                self.0 ^= self.0 << 25;
                self.0 ^= self.0 >> 27;
                self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
            }
            fn below(&mut self, n: u64) -> u64 {
                self.next() % n.max(1)
            }
        }

        const SEEDS: u64 = 120;
        let total_recoveries = AtomicU64::new(0);
        let total_acked_checked = AtomicU64::new(0);
        let multi_lane_waves = AtomicU64::new(0);
        let split_checkpoints = AtomicU64::new(0);
        let short_prefixes = AtomicU64::new(0);

        type CommittedMap = BTreeMap<Ts, (Vec<u8>, Vec<u8>)>;
        let run_workload = |seed: u64,
                            disk: &Arc<Simulated>,
                            crash_at: Option<u64>,
                            multi_lane_waves: &AtomicU64,
                            split_checkpoints: &AtomicU64|
         -> (CommittedMap, Ts) {
            let mut rng = SeedRng::new(seed ^ 0xb1a0_5eed);
            let db = Arc::new(Database::open(disk.clone(), 512, 1, cmp).unwrap());
            if let Some(at) = crash_at {
                disk.crash_after(at);
            }
            let committed = Arc::new(Mutex::new(CommittedMap::new()));
            let mut acked_ts: Ts = 0;
            let waves = 3 + rng.below(3);
            for wave in 0..waves {
                let writers = 3usize;
                let ops_per_writer = 2 + usize::try_from(rng.below(3)).unwrap();
                let barrier = Arc::new(std::sync::Barrier::new(writers));
                let lane_mask = Arc::new(AtomicU64::new(0));
                let wave_max_ts = Arc::new(AtomicU64::new(0));
                let wave_failed = Arc::new(AtomicBool::new(false));
                std::thread::scope(|s| {
                    for w in 0..writers {
                        let db = Arc::clone(&db);
                        let barrier = Arc::clone(&barrier);
                        let committed = Arc::clone(&committed);
                        let lane_mask = Arc::clone(&lane_mask);
                        let wave_max_ts = Arc::clone(&wave_max_ts);
                        let wave_failed = Arc::clone(&wave_failed);
                        s.spawn(move || {
                            let mut d = Descender::new();
                            barrier.wait();
                            for step in 0..ops_per_writer {
                                let k = vec![
                                    u8::try_from(wave).unwrap(),
                                    u8::try_from(w).unwrap(),
                                    u8::try_from(step).unwrap(),
                                ];
                                let v = vec![
                                    u8::try_from((seed + wave * 7 + step as u64) & 0xff)
                                        .unwrap();
                                    16 + (w * 9 + step * 5)
                                ];
                                let Ok(mut p) = db.begin() else {
                                    wave_failed.store(true, Ordering::Release);
                                    return;
                                };
                                if db.put(&mut d, &mut p, 0, &k, &v).is_err() {
                                    wave_failed.store(true, Ordering::Release);
                                    return;
                                }
                                match db.commit_opt_with_routed_returning_scratch(
                                    p,
                                    &mut d,
                                    CommitDurability::GroupFlusher,
                                    None::<fn() -> Result<()>>,
                                ) {
                                    Ok((ts, lane, _)) => {
                                        lane_mask.fetch_or(1u64 << lane.index(), Ordering::AcqRel);
                                        wave_max_ts.fetch_max(ts, Ordering::AcqRel);
                                        committed.lock().insert(ts, (k, v));
                                    }
                                    Err(_) => {
                                        wave_failed.store(true, Ordering::Release);
                                        return;
                                    }
                                }
                            }
                        });
                    }
                });
                if lane_mask.load(Ordering::Acquire).count_ones() >= 2 {
                    multi_lane_waves.fetch_add(1, Ordering::Relaxed);
                }
                if wave_failed.load(Ordering::Acquire) {
                    break;
                }
                // Interleave a live or refused checkpoint INSIDE the open parallel epoch to
                // exercise `ParityHalves` (`below`/`above` split turns) before sealing.
                let ckpt_roll = rng.below(3);
                if ckpt_roll == 0 {
                    db.v.pool.refuse_next_copy();
                    let _ = db.checkpoint();
                    split_checkpoints.fetch_add(1, Ordering::Relaxed);
                } else if ckpt_roll == 1 {
                    if db.checkpoint().is_err() {
                        break;
                    }
                    split_checkpoints.fetch_add(1, Ordering::Relaxed);
                }
                // Flush the multi-lane epoch via either `wait_durable` (DurableFlusher) or
                // `flush_durable_through` (direct single-round sealed flush).
                let target = wave_max_ts.load(Ordering::Acquire);
                let sync_res = if rng.below(2) == 0 {
                    db.wait_durable(target)
                } else {
                    db.flush_durable_through(target).map(|_| ())
                };
                match sync_res {
                    Ok(()) => {
                        acked_ts = acked_ts.max(db.durable_published()).max(target);
                    }
                    Err(_) => break,
                }
            }
            let all = std::mem::take(&mut *committed.lock());
            drop(db);
            (all, acked_ts)
        };

        let next_seed = AtomicU64::new(0);
        let failures: Mutex<Vec<String>> = Mutex::new(Vec::new());
        let threads = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .min(8);
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| loop {
                    let seed = next_seed.fetch_add(1, Ordering::Relaxed);
                    if seed >= SEEDS {
                        return;
                    }
                    let mut rng = SeedRng::new(seed);
                    let lanes = 2 + usize::try_from(rng.below(3)).unwrap();
                    let dry = Arc::new(Simulated::new(seed + 1, lanes).unwrap());
                    let (_, _) = run_workload(
                        seed,
                        &dry,
                        None,
                        &multi_lane_waves,
                        &split_checkpoints,
                    );
                    let ops = dry.operations().max(1);
                    // Probe 3 deterministic mid-flight crash points per seed across all 120 seeds
                    // (360 power-cut recoveries total).
                    for probe in 0..3u64 {
                        let at = 1 + rng.below(ops);
                        let disk = Arc::new(
                            Simulated::new(
                                seed.wrapping_mul(17)
                                    .wrapping_add(probe.wrapping_mul(131))
                                    .wrapping_add(at),
                                lanes,
                            )
                            .unwrap(),
                        );
                        let (committed, acked_ts) = run_workload(
                            seed,
                            &disk,
                            Some(at),
                            &multi_lane_waves,
                            &split_checkpoints,
                        );
                        if let Err(e) = disk.power_cut() {
                            failures
                                .lock()
                                .push(format!("seed {seed} at {at}: power_cut failed: {e}"));
                            return;
                        }
                        let reopened = match Database::open(disk, 512, 1, cmp) {
                            Ok(db) => db,
                            Err(e) => {
                                failures.lock().push(format!(
                                    "seed {seed} at {at} ({lanes} lanes): reopen failed: {e}"
                                ));
                                return;
                            }
                        };
                        let got = rows(&reopened);
                        let mut max_recovered_ts: Ts = 0;
                        let mut present_ts = Vec::new();
                        for (&ts, (k, v)) in &committed {
                            match got.get(k) {
                                Some(got_v) if got_v == v => {
                                    max_recovered_ts = max_recovered_ts.max(ts);
                                    present_ts.push(ts);
                                }
                                Some(got_v) => {
                                    failures.lock().push(format!(
                                        "seed {seed} at {at}: corrupted value for ts {ts}: got {got_v:?} != {v:?}"
                                    ));
                                    return;
                                }
                                None => {}
                            }
                        }
                        // Exact prefix invariant: zero unknown keys, zero holes below
                        // `max_recovered_ts`, and every acknowledged commit (`ts <= acked_ts`)
                        // present.
                        if got.len() != present_ts.len() {
                            failures.lock().push(format!(
                                "seed {seed} at {at}: recovered {} keys, expected {}",
                                got.len(),
                                present_ts.len()
                            ));
                            return;
                        }
                        let expected_prefix: Vec<Ts> = committed
                            .keys()
                            .copied()
                            .filter(|&ts| ts <= max_recovered_ts)
                            .collect();
                        if present_ts != expected_prefix {
                            failures.lock().push(format!(
                                "seed {seed} at {at} ({lanes} lanes): bridged hole! present={present_ts:?} expected_prefix={expected_prefix:?}"
                            ));
                            return;
                        }
                        let acked_count =
                            committed.keys().filter(|&&ts| ts <= acked_ts).count();
                        if present_ts.len() < acked_count {
                            failures.lock().push(format!(
                                "seed {seed} at {at} ({lanes} lanes): lost acknowledged commits: recovered={} < acked={acked_count} (acked_ts={acked_ts}, max_recovered_ts={max_recovered_ts})",
                                present_ts.len()
                            ));
                            return;
                        }
                        total_recoveries.fetch_add(1, Ordering::Relaxed);
                        total_acked_checked.fetch_add(
                            u64::try_from(acked_count).unwrap_or(0),
                            Ordering::Relaxed,
                        );
                        if present_ts.len() < committed.len() {
                            short_prefixes.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });

        let fails = failures.into_inner();
        assert!(
            fails.is_empty(),
            "{} crash-proof failures; first: {}",
            fails.len(),
            fails[0]
        );
        assert_eq!(total_recoveries.load(Ordering::Relaxed), SEEDS * 3);
        assert!(
            multi_lane_waves.load(Ordering::Relaxed) > 0,
            "non-vacuity: multi-lane epochs must run"
        );
        assert!(
            split_checkpoints.load(Ordering::Relaxed) > 0,
            "non-vacuity: ParityHalves split checkpoints must run"
        );
        assert!(
            short_prefixes.load(Ordering::Relaxed) > 0,
            "non-vacuity: power cuts must drop unacknowledged tail epochs"
        );
        assert!(
            total_acked_checked.load(Ordering::Relaxed) > 0,
            "non-vacuity: acknowledged commits must be verified"
        );
    }

    /// Card 4 regression: keeping a column copy on one table (`tree < 63` or `tree >= 63`) must
    /// keep deferred writes on unrelated tables 100% on the lock-free parallel path (zero
    /// `publish_gate.write()` acquisitions) while still delivering every write to the columnar
    /// table's feed cleanly — including the conservative bit-63 overflow sentinel for `tree >= 63`.
    #[test]
    fn w15a_card4_column_tree_mask_keeps_unrelated_tables_lock_free_and_preserves_high_tree_feeds()
    {
        let db = Database::open(Arc::new(Simulated::new(64, 1).unwrap()), 4_000, 4, cmp).unwrap();
        let mut d = Descender::new();
        // Warm up commit_sec parallel stamp via one initial commit so the clock second is primed.
        let mut init = db.begin().unwrap();
        db.put(&mut d, &mut init, 2, b"seed", b"v0").unwrap();
        db.commit_opt_with_routed_in_place(
            &mut init,
            &mut d,
            CommitDurability::Deferred,
            None::<fn() -> Result<()>>,
        )
        .unwrap();

        // Register a column feed on tree 1 (modeling pgbench_branches auto-rent).
        let feed_low = Arc::new(Feed::new(
            1,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed_low.clone()).unwrap();
        assert!(db.has_column_feed(1));
        assert!(!db.has_column_feed(2));
        assert!(!db.has_column_feed(3));

        // Multi-tree deferred writes on trees 2 & 3 (modeling pgbench_accounts + pgbench_history)
        // must stay 100% off `publish_gate.write()` during commit.
        let mut commit_gate_writes = 0u64;
        for i in 0u64..16 {
            let mut txn = db.begin().unwrap();
            let k = i.to_be_bytes();
            db.put(&mut d, &mut txn, 2, &k, b"acct").unwrap();
            db.put(&mut d, &mut txn, 3, &k, b"hist").unwrap();
            let before = db.v.clock.publish_gate_writes();
            db.commit_opt_with_routed_in_place(
                &mut txn,
                &mut d,
                CommitDurability::Deferred,
                None::<fn() -> Result<()>>,
            )
            .unwrap();
            commit_gate_writes += db.v.clock.publish_gate_writes().saturating_sub(before);
        }
        assert_eq!(
            commit_gate_writes, 0,
            "deferred commits to non-columnar trees must not acquire publish_gate.write()"
        );
        assert_eq!(
            feed_low.queued_bytes(),
            0,
            "writes to trees 2/3 must not queue bytes onto tree 1's column feed"
        );

        // Writing to columnar tree 1 must still deliver every row to `feed_low` via the column
        // feed publish path (non-vacuity: proves `column_tree_mask` routes tree 1 off fast path).
        let mut col_txn = db.begin().unwrap();
        db.put(&mut d, &mut col_txn, 1, b"b1", b"branch-row")
            .unwrap();
        let before_col = db.v.clock.publish_gate_writes();
        db.commit_opt_with_routed_in_place(
            &mut col_txn,
            &mut d,
            CommitDurability::Deferred,
            None::<fn() -> Result<()>>,
        )
        .unwrap();
        assert!(
            db.v.clock.publish_gate_writes() > before_col,
            "non-vacuity: columnar tree commit routes through column-feed publish path"
        );
        assert_eq!(feed_low.queued_bytes(), b"b1".len() + b"branch-row".len());

        // Exercise conservative overflow sentinel bit 63 for `tree_id >= 63`.
        let mut high_tree = 0u64;
        while high_tree < 65 {
            high_tree = db.make_tree(&mut d, cmp()).unwrap();
        }
        assert!(high_tree >= 65);
        let feed_high = Arc::new(Feed::new(
            high_tree,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed_high.clone()).unwrap();
        assert!(db.has_column_feed(high_tree));
        assert!(!db.has_column_feed(2));

        // Writes to tree 2 (< 63) STILL take 0 `publish_gate.write()` during commit even with a >= 63 feed!
        let mut t_low = db.begin().unwrap();
        db.put(&mut d, &mut t_low, 2, b"low2", b"fast").unwrap();
        let writes_before_low = db.v.clock.publish_gate_writes();
        db.commit_opt_with_routed_in_place(
            &mut t_low,
            &mut d,
            CommitDurability::Deferred,
            None::<fn() -> Result<()>>,
        )
        .unwrap();
        assert_eq!(
            db.v.clock.publish_gate_writes(),
            writes_before_low,
            "tree < 63 must not alias with bit-63 overflow sentinel"
        );

        // Writes to `high_tree` (>= 63) must deliver every row to `feed_high` with zero loss.
        let mut t_high = db.begin().unwrap();
        db.put(&mut d, &mut t_high, high_tree, b"hi", b"payload-65")
            .unwrap();
        db.commit_opt_with_routed_in_place(
            &mut t_high,
            &mut d,
            CommitDurability::Deferred,
            None::<fn() -> Result<()>>,
        )
        .unwrap();
        assert_eq!(feed_high.queued_bytes(), b"hi".len() + b"payload-65".len());

        // Dropping both column feeds clears the mask back to 0 cleanly.
        assert!(db.drop_columns(1));
        assert!(db.drop_columns(high_tree));
        assert_eq!(db.column_tree_mask.load(Ordering::Acquire), 0);
    }

    /// W15B lock-free renewal regression: `Clock::renew_at_visible` advances a transaction's
    /// snapshot without taking `publish_gate.write()` while an active parallel epoch is dirty,
    /// whereas a write conflict sets `Txn::needs_seal_on_renew()` so the subsequent `Clock::renew`
    /// seals the dirty epoch, sees the conflicting commit, and clears the flag.
    #[test]
    fn w15b_renew_at_visible_stays_lock_free_and_conflict_forces_epoch_seal() {
        let db = Database::open(Arc::new(Simulated::new(65, 1).unwrap()), 4_000, 4, cmp).unwrap();
        let mut d = Descender::new();
        // Prime the clock second and create a baseline durable row.
        let mut init = db.begin().unwrap();
        db.put(&mut d, &mut init, 0, b"k0", b"v0").unwrap();
        db.commit_opt_with_routed_in_place(
            &mut init,
            &mut d,
            CommitDurability::Deferred,
            None::<fn() -> Result<()>>,
        )
        .unwrap();

        let mut reader = db.begin().unwrap();
        // Commit a concurrent deferred row into an unsealed parallel epoch (`epoch_dirty == true`).
        let mut writer = db.begin().unwrap();
        db.put(&mut d, &mut writer, 0, b"k1", b"v1").unwrap();
        let (ts1, _) = db
            .commit_opt_with_routed_in_place(
                &mut writer,
                &mut d,
                CommitDurability::Deferred,
                None::<fn() -> Result<()>>,
            )
            .unwrap();
        assert!(ts1 > db.v.clock.latest_sealed());

        // `renew_at_visible` takes 0 `publish_gate.write()` acquisitions even while dirty.
        let writes_before = db.v.clock.publish_gate_writes();
        db.v.clock.renew_at_visible(&mut reader).unwrap();
        assert_eq!(
            db.v.clock.publish_gate_writes(),
            writes_before,
            "renew_at_visible must stay lock-free off publish_gate.write()"
        );
        assert!(!reader.needs_seal_on_renew());

        // Attempting to overwrite the unsealed row hits WriteWriteConflict and marks
        // `needs_seal_on_renew()` so READ COMMITTED retry seals the dirty epoch.
        let conflict = db.put(&mut d, &mut reader, 0, b"k1", b"v2");
        assert!(matches!(conflict, Err(LimboError::WriteWriteConflict)));
        assert!(
            reader.needs_seal_on_renew(),
            "conflict must arm force_seal_on_renew for the next renewal"
        );

        db.v.clock.renew(&mut reader).unwrap();
        assert_eq!(
            db.v.clock.publish_gate_writes(),
            writes_before,
            "Clock::renew after conflict must advance visible lock-free without publish_gate.write()"
        );
        assert!(
            db.v.clock.latest_sealed() >= ts1,
            "Clock::renew after conflict must fold the dirty epoch into visible"
        );
        assert!(!reader.needs_seal_on_renew());
        assert!(reader.start >= ts1);
        db.put(&mut d, &mut reader, 0, b"k1", b"v2").unwrap();
        db.abort(reader, &mut d).unwrap();
    }

    /// W19B (AC-NS.2.1, T-T1.3.1): concurrent parallel writers committing into unsealed epochs
    /// paired with concurrent readers starting immediately after each commit returns `Ok(ts)`.
    /// Expect: 100% strict linearizable read-after-write visibility (`reader.start >= ts`, exact
    /// committed value observed) with ZERO `publish_gate.write()` acquisitions.
    #[test]
    fn w19b_lock_free_seal_strict_linearizable_read_after_write_zero_gate_writes() {
        let disk = Arc::new(Simulated::new(191, 4).unwrap());
        let db = Arc::new(Database::open(disk, 16 << 20, 4, cmp).unwrap());
        let mut d = Descender::new();
        {
            let mut init = db.begin().unwrap();
            for i in 0..64u32 {
                let pad = vec![b'p'; 4096];
                db.put(
                    &mut d,
                    &mut init,
                    0,
                    format!("seed-{i:03}").as_bytes(),
                    &pad,
                )
                .unwrap();
            }
            db.commit(init, &mut d, db.lane(), true).unwrap();
            let _ = db.checkpoint().unwrap();
        }

        let writes_before = db.v.clock.publish_gate_writes();
        let workers = 8usize;
        let ops_per_worker = 120u64;
        let verified = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|scope| {
            let mut rxs = Vec::with_capacity(workers);
            for w in 0..workers {
                let (tx, rx) = std::sync::mpsc::channel::<(Vec<u8>, Vec<u8>, Ts)>();
                rxs.push(rx);
                let db_w = Arc::clone(&db);
                scope.spawn(move || {
                    let mut wd = Descender::new();
                    for seq in 1..=ops_per_worker {
                        let key = format!("k-{w}-{seq}").into_bytes();
                        let val = format!("v-{w}-{seq}").into_bytes();
                        let mut txn = db_w.begin().unwrap();
                        db_w.put(&mut wd, &mut txn, 0, &key, &val).unwrap();
                        let (ts, _) = db_w
                            .commit_opt_with_routed_in_place(
                                &mut txn,
                                &mut wd,
                                CommitDurability::Deferred,
                                None::<fn() -> Result<()>>,
                            )
                            .unwrap();
                        tx.send((key, val, ts)).unwrap();
                    }
                });
            }
            for rx in rxs {
                let db_r = Arc::clone(&db);
                let verified_ref = &verified;
                scope.spawn(move || {
                    let mut rd = Descender::new();
                    while let Ok((key, expected, commit_ts)) = rx.recv() {
                        let txn = db_r.begin().unwrap();
                        assert!(
                            txn.start >= commit_ts,
                            "linearizable reader start {} fell behind completed parallel commit {}",
                            txn.start,
                            commit_ts
                        );
                        let got = db_r.get(&mut rd, &txn.snapshot(), 0, &key).unwrap();
                        assert_eq!(
                            got.as_deref(),
                            Some(expected.as_slice()),
                            "reader missed completed parallel commit at ts={commit_ts}"
                        );
                        db_r.abort(txn, &mut rd).unwrap();
                        verified_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                });
            }
        });
        assert_eq!(
            verified.load(std::sync::atomic::Ordering::Acquire),
            (workers as u64) * ops_per_worker
        );
        assert_eq!(
            db.v.clock.publish_gate_writes(),
            writes_before,
            "lock-free seal_if_dirty() must complete all linearizable reads with 0 publish_gate.write()"
        );
    }

    /// W19B (AC-NS.2.1): multi-row parallel writers updating paired keys `(a_w, b_w)` atomically
    /// beside concurrent readers taking lock-free snapshots. Expect: every snapshot sees `a_w == b_w`
    /// (zero torn half-transactions) and identical values on repeated reads within the same snapshot
    /// (zero future commits `ts > snap.start` leaking in), with zero `publish_gate.write()`.
    #[test]
    fn w19b_lock_free_seal_snapshot_isolation_zero_torn_multi_row_visibility() {
        let disk = Arc::new(Simulated::new(192, 4).unwrap());
        let db = Arc::new(Database::open(disk, 16 << 20, 4, cmp).unwrap());
        let mut d = Descender::new();
        let pairs = 6usize;
        {
            let mut init = db.begin().unwrap();
            for i in 0..64u32 {
                let pad = vec![b'p'; 4096];
                db.put(&mut d, &mut init, 0, format!("pad-{i:03}").as_bytes(), &pad)
                    .unwrap();
            }
            for p in 0..pairs {
                db.put(&mut d, &mut init, 0, format!("a-{p}").as_bytes(), b"0")
                    .unwrap();
                db.put(&mut d, &mut init, 0, format!("b-{p}").as_bytes(), b"0")
                    .unwrap();
            }
            db.commit(init, &mut d, db.lane(), true).unwrap();
            let _ = db.checkpoint().unwrap();
        }
        let writes_before = db.v.clock.publish_gate_writes();
        // Phase 1 (deterministic barrier proof): a reader holds its first snapshot across a known
        // concurrent multi-row parallel commit; the held snapshot must keep seeing both old values
        // while a fresh snapshot sees both new values, with zero `publish_gate.write()`.
        {
            let snap_taken = std::sync::Barrier::new(2);
            let committed = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let db_w = Arc::clone(&db);
                let snap_ref = &snap_taken;
                let comm_ref = &committed;
                let writer = scope.spawn(move || {
                    let mut wd = Descender::new();
                    snap_ref.wait();
                    let mut txn = db_w.begin().unwrap();
                    db_w.put(&mut wd, &mut txn, 0, b"a-0", b"sync").unwrap();
                    db_w.put(&mut wd, &mut txn, 0, b"b-0", b"sync").unwrap();
                    let _ = db_w
                        .commit_opt_with_routed_in_place(
                            &mut txn,
                            &mut wd,
                            CommitDurability::Deferred,
                            None::<fn() -> Result<()>>,
                        )
                        .unwrap();
                    comm_ref.wait();
                });

                let mut rd = Descender::new();
                let held = db.snapshot().unwrap();
                assert_eq!(db.get(&mut rd, &held, 0, b"a-0").unwrap().unwrap(), b"0");
                assert_eq!(db.get(&mut rd, &held, 0, b"b-0").unwrap().unwrap(), b"0");
                snap_taken.wait();
                committed.wait();
                assert_eq!(
                    db.get(&mut rd, &held, 0, b"a-0").unwrap().unwrap(),
                    b"0",
                    "held snapshot must keep old a-0 across concurrent parallel commit"
                );
                assert_eq!(
                    db.get(&mut rd, &held, 0, b"b-0").unwrap().unwrap(),
                    b"0",
                    "held snapshot must keep old b-0 across concurrent parallel commit"
                );
                let fresh = db.snapshot().unwrap();
                assert_eq!(
                    db.get(&mut rd, &fresh, 0, b"a-0").unwrap().unwrap(),
                    b"sync",
                    "fresh snapshot must see committed a-0"
                );
                assert_eq!(
                    db.get(&mut rd, &fresh, 0, b"b-0").unwrap().unwrap(),
                    b"sync",
                    "fresh snapshot must see committed b-0"
                );
                db.close_snapshot(fresh);
                db.close_snapshot(held);
                writer.join().unwrap();
            });
            assert_eq!(
                db.v.clock.publish_gate_writes(),
                writes_before,
                "deterministic snapshot phase must take 0 publish_gate.write()"
            );
        }

        // Phase 2 (concurrent stress loop): barrier-start writers and readers together and join
        // all handles cleanly so any reader panic propagates immediately without spinning.
        let readers = 6usize;
        let start_barrier = std::sync::Barrier::new(pairs + readers);
        let done = std::sync::atomic::AtomicBool::new(false);
        let checks = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|scope| {
            let writer_handles: Vec<_> = (0..pairs)
                .map(|p| {
                    let db_w = Arc::clone(&db);
                    let start_ref = &start_barrier;
                    scope.spawn(move || {
                        let mut wd = Descender::new();
                        let ka = format!("a-{p}").into_bytes();
                        let kb = format!("b-{p}").into_bytes();
                        start_ref.wait();
                        for step in 1..=150u64 {
                            let v = step.to_string().into_bytes();
                            let mut txn = db_w.begin().unwrap();
                            db_w.put(&mut wd, &mut txn, 0, &ka, &v).unwrap();
                            db_w.put(&mut wd, &mut txn, 0, &kb, &v).unwrap();
                            let _ = db_w
                                .commit_opt_with_routed_in_place(
                                    &mut txn,
                                    &mut wd,
                                    CommitDurability::Deferred,
                                    None::<fn() -> Result<()>>,
                                )
                                .unwrap();
                        }
                    })
                })
                .collect();
            let reader_handles: Vec<_> = (0..readers)
                .map(|_| {
                    let db_r = Arc::clone(&db);
                    let start_ref = &start_barrier;
                    let done_ref = &done;
                    let checks_ref = &checks;
                    scope.spawn(move || {
                        let mut rd = Descender::new();
                        let mut local = 0u64;
                        start_ref.wait();
                        while !done_ref.load(std::sync::atomic::Ordering::Acquire) || local < 50 {
                            let snap = db_r.snapshot().unwrap();
                            let mut first_pass = Vec::with_capacity(pairs);
                            for p in 0..pairs {
                                let va = db_r
                                    .get(&mut rd, &snap, 0, format!("a-{p}").as_bytes())
                                    .unwrap()
                                    .unwrap();
                                let vb = db_r
                                    .get(&mut rd, &snap, 0, format!("b-{p}").as_bytes())
                                    .unwrap()
                                    .unwrap();
                                assert_eq!(
                                    va, vb,
                                    "torn multi-row parallel commit visible at snap={}",
                                    snap.start
                                );
                                first_pass.push(va);
                            }
                            for (p, expected) in first_pass.iter().enumerate() {
                                let va2 = db_r
                                    .get(&mut rd, &snap, 0, format!("a-{p}").as_bytes())
                                    .unwrap()
                                    .unwrap();
                                let vb2 = db_r
                                    .get(&mut rd, &snap, 0, format!("b-{p}").as_bytes())
                                    .unwrap()
                                    .unwrap();
                                assert_eq!(
                                    &va2, expected,
                                    "non-repeatable read on a-{p} at snap={}",
                                    snap.start
                                );
                                assert_eq!(
                                    &vb2, expected,
                                    "non-repeatable read on b-{p} at snap={}",
                                    snap.start
                                );
                            }
                            db_r.close_snapshot(snap);
                            local += 1;
                            if local >= 400 {
                                break;
                            }
                        }
                        checks_ref.fetch_add(local, std::sync::atomic::Ordering::Relaxed);
                    })
                })
                .collect();
            for h in writer_handles {
                h.join().unwrap();
            }
            done.store(true, std::sync::atomic::Ordering::Release);
            for h in reader_handles {
                h.join().unwrap();
            }
        });
        assert!(checks.load(std::sync::atomic::Ordering::Acquire) >= 300);
        assert_eq!(
            db.v.clock.publish_gate_writes(),
            writes_before,
            "lock-free snapshots during multi-row parallel writes must take 0 publish_gate.write()"
        );
    }

    /// W19B (AC-NS.2.1): `Clock::reclaimed_floor` and `epoch_slots` GC never reclaim versions
    /// visible to an open snapshot or leased `snapshot_at` pin while lock-free `seal_if_dirty()`
    /// advances `visible` across parallel commits.
    #[test]
    fn w19b_lock_free_seal_reclaimed_floor_and_snapshot_at_pin_protect_versions() {
        let disk = Arc::new(Simulated::new(193, 2).unwrap());
        let db = Database::open(disk, 16 << 20, 2, cmp).unwrap();
        let mut d = Descender::new();
        {
            let mut t0 = db.begin().unwrap();
            db.put(&mut d, &mut t0, 0, b"hot", b"v0").unwrap();
            db.commit(t0, &mut d, db.lane(), true).unwrap();
        }
        let ts_v1 = {
            let mut t1 = db.begin().unwrap();
            db.put(&mut d, &mut t1, 0, b"hot", b"v1").unwrap();
            let (ts, _) = db
                .commit_opt_with_routed_in_place(
                    &mut t1,
                    &mut d,
                    CommitDurability::Deferred,
                    None::<fn() -> Result<()>>,
                )
                .unwrap();
            ts
        };
        // Lock-free seal brings `ts_v1` into `visible` without `publish_gate.write()`.
        let writes_before = db.v.clock.publish_gate_writes();
        let open_snap = db.snapshot().unwrap();
        assert!(open_snap.start >= ts_v1);
        let pin =
            db.v.clock
                .snapshot_at(open_snap.start)
                .unwrap()
                .expect("snapshot_at must pin newly visible parallel ts");
        let pin_snap = pin.snapshot();
        assert_eq!(db.v.clock.publish_gate_writes(), writes_before);

        // Overwrite `hot` 80 times in parallel commits interleaved with lock-free seals & GC.
        for i in 2..=81u64 {
            let mut tw = db.begin().unwrap();
            db.put(&mut d, &mut tw, 0, b"hot", format!("v{i}").as_bytes())
                .unwrap();
            let _ = db
                .commit_opt_with_routed_in_place(
                    &mut tw,
                    &mut d,
                    CommitDurability::Deferred,
                    None::<fn() -> Result<()>>,
                )
                .unwrap();
            let _ = db.v.clock.seal_if_dirty();
            let _ = db.v.collect(&mut d).unwrap();
        }
        assert_eq!(
            db.get(&mut d, &open_snap, 0, b"hot").unwrap().as_deref(),
            Some(b"v1".as_slice()),
            "open snapshot must never lose its version to GC"
        );
        assert_eq!(
            db.get(&mut d, &pin_snap, 0, b"hot").unwrap().as_deref(),
            Some(b"v1".as_slice()),
            "snapshot_at pin must never lose its version to GC"
        );

        // Drop `open_snap`, keep `pin_snap` active: `pin_snap` alone must still block GC.
        db.close_snapshot(open_snap);
        let _ = db.v.collect(&mut d).unwrap();
        assert_eq!(
            db.get(&mut d, &pin_snap, 0, b"hot").unwrap().as_deref(),
            Some(b"v1".as_slice()),
            "leased snapshot_at pin alone must hold reclaimed_floor back"
        );

        // Release `pin_snap`: now GC reclaims past `ts_v1`, and `snapshot_at(ts_v1)` returns None.
        let pinned_ts = pin_snap.start;
        drop(pin);
        db.flush_durable_through(db.v.clock.newest_committed())
            .unwrap();
        let _ = db.v.collect(&mut d).unwrap();
        assert!(
            db.v.clock.snapshot_at(pinned_ts).unwrap().is_none(),
            "after releasing both pins and collecting, reclaimed_floor must pass pinned_ts"
        );
        let latest = db.snapshot().unwrap();
        assert_eq!(
            db.get(&mut d, &latest, 0, b"hot").unwrap().as_deref(),
            Some(b"v81".as_slice())
        );
        db.close_snapshot(latest);
    }

    /// W19B (T-T1.3.1): lock-free `seal_if_dirty()` advances in-memory `visible` across parallel
    /// commits without dropping `epoch_dirty` or lowering `seal_fence()`. Expect: a power cut
    /// BEFORE `Op::EpochSeal` flush recovers strictly the pre-epoch durable prefix, while a power
    /// cut AFTER `Op::EpochSeal` flush recovers 100% of the parallel commits across all lanes.
    #[test]
    fn w19b_lock_free_seal_epoch_seal_crash_recovery_exact_prefix() {
        // Phase 1: crash BEFORE `Op::EpochSeal` flush — unsealed parallel commits must NOT replay
        // even after lock-free `seal_if_dirty()` made them visible in memory.
        {
            let disk = Arc::new(Simulated::new(194, 4).unwrap());
            let db = Arc::new(Database::open(disk.clone(), 16 << 20, 4, cmp).unwrap());
            let mut d = Descender::new();
            let base_ts = {
                let mut t = db.begin().unwrap();
                db.put(&mut d, &mut t, 0, b"base", b"durable").unwrap();
                db.commit(t, &mut d, db.lane(), true).unwrap()
            };
            let writes_before = db.v.clock.publish_gate_writes();
            let mut max_par_ts = 0u64;
            let par_results: Vec<(Vec<u8>, Vec<u8>, Ts)> = std::thread::scope(|s| {
                let hs: Vec<_> = (0..4usize)
                    .map(|w| {
                        let db_t = Arc::clone(&db);
                        s.spawn(move || {
                            let mut td = Descender::new();
                            let mut out = Vec::new();
                            for i in 0..8u32 {
                                let k = format!("unsealed-{w}-{i}").into_bytes();
                                let v = format!("val-{w}-{i}").into_bytes();
                                let mut tx = db_t.begin().unwrap();
                                db_t.put(&mut td, &mut tx, 0, &k, &v).unwrap();
                                let (ts, _) = db_t
                                    .commit_opt_with_routed_in_place(
                                        &mut tx,
                                        &mut td,
                                        CommitDurability::Deferred,
                                        None::<fn() -> Result<()>>,
                                    )
                                    .unwrap();
                                out.push((k, v, ts));
                            }
                            out
                        })
                    })
                    .collect();
                hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
            });
            for &(_, _, ts) in &par_results {
                max_par_ts = max_par_ts.max(ts);
            }
            let vis = db.v.clock.seal_if_dirty();
            assert!(vis >= max_par_ts);
            assert_eq!(db.v.clock.publish_gate_writes(), writes_before);
            assert!(
                db.v.clock.seal_fence() <= base_ts,
                "seal_fence {} must stay <= base_ts {} until Op::EpochSeal is durable",
                db.v.clock.seal_fence(),
                base_ts
            );
            assert_eq!(db.durable_published(), base_ts);
            drop(db);

            disk.power_cut().unwrap();
            let reopened = Database::open(disk, 16 << 20, 4, cmp).unwrap();
            let snap = reopened.snapshot().unwrap();
            assert_eq!(
                reopened.get(&mut d, &snap, 0, b"base").unwrap().as_deref(),
                Some(b"durable".as_slice())
            );
            for (k, _, _) in &par_results {
                assert_eq!(
                    reopened.get(&mut d, &snap, 0, k).unwrap(),
                    None,
                    "unsealed parallel commit must not survive power cut before Op::EpochSeal"
                );
            }
            reopened.close_snapshot(snap);
        }

        // Phase 2: crash AFTER `Op::EpochSeal` flush — 100% of parallel commits must recover.
        {
            let disk = Arc::new(Simulated::new(195, 4).unwrap());
            let db = Arc::new(Database::open(disk.clone(), 16 << 20, 4, cmp).unwrap());
            let mut d = Descender::new();
            {
                let mut t = db.begin().unwrap();
                db.put(&mut d, &mut t, 0, b"base", b"durable").unwrap();
                db.commit(t, &mut d, db.lane(), true).unwrap();
            }
            let par_results: Vec<(Vec<u8>, Vec<u8>, Ts)> = std::thread::scope(|s| {
                let hs: Vec<_> = (0..4usize)
                    .map(|w| {
                        let db_t = Arc::clone(&db);
                        s.spawn(move || {
                            let mut td = Descender::new();
                            let mut out = Vec::new();
                            for i in 0..8u32 {
                                let k = format!("sealed-{w}-{i}").into_bytes();
                                let v = format!("val-{w}-{i}").into_bytes();
                                let mut tx = db_t.begin().unwrap();
                                db_t.put(&mut td, &mut tx, 0, &k, &v).unwrap();
                                let (ts, _) = db_t
                                    .commit_opt_with_routed_in_place(
                                        &mut tx,
                                        &mut td,
                                        CommitDurability::Deferred,
                                        None::<fn() -> Result<()>>,
                                    )
                                    .unwrap();
                                // Interleave lock-free seals during the parallel epoch!
                                let _ = db_t.v.clock.seal_if_dirty();
                                out.push((k, v, ts));
                            }
                            out
                        })
                    })
                    .collect();
                hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
            });
            let max_par_ts = par_results.iter().map(|(_, _, ts)| *ts).max().unwrap_or(0);
            db.flush_durable_through(max_par_ts).unwrap();
            assert!(db.durable_published() >= max_par_ts);
            drop(db);

            disk.power_cut().unwrap();
            let reopened = Database::open(disk, 16 << 20, 4, cmp).unwrap();
            let snap = reopened.snapshot().unwrap();
            assert_eq!(
                reopened.get(&mut d, &snap, 0, b"base").unwrap().as_deref(),
                Some(b"durable".as_slice())
            );
            for (k, v, _) in &par_results {
                assert_eq!(
                    reopened.get(&mut d, &snap, 0, k).unwrap().as_deref(),
                    Some(v.as_slice()),
                    "sealed parallel commit must survive power cut after Op::EpochSeal"
                );
            }
            reopened.close_snapshot(snap);
        }
    }

    /// REV-L121-L124 P2 (AC-NS.2.1): after partitioned inserts and a global-band `COPY` allocation
    /// commit and the database cleanly reopens, subsequent partitioned inserts (both before and
    /// after a post-reopen global `COPY` allocation) stay inside their disjoint shard bands rather
    /// than falling back to global allocation, while preserving uniqueness for all rows and
    /// blocking any stale rollback rewind after partitioned activation.
    #[test]
    fn w22b_partitioned_rowid_survives_copy_and_reopen_in_shard_bands() {
        use crate::storage::versioned::version::{contention_shard_count, RowidTryAlloc};

        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(221, 2).unwrap());
        let enc_key = |r: i64| (r as u64 ^ (1u64 << 63)).to_be_bytes();
        let dec_key = |b: &[u8]| (u64::from_be_bytes(b.try_into().unwrap()) ^ (1u64 << 63)) as i64;
        let shards = contention_shard_count() as i64;
        let stride = i64::MAX / (shards + 1);
        let global_floor = shards * stride;

        // Phase 1: pre-reopen partitioned inserts + global-band COPY block.
        let (pre_part_keys, pre_copy_key) = {
            let db = Database::open(Arc::clone(&disk), 16 << 20, 2, cmp).unwrap();
            let mut d = Descender::new();
            let mut part_keys = Vec::new();
            for i in 0..4u32 {
                let mut tx = db.begin().unwrap();
                let r = match db.v.try_next_partitioned_rowid_for_txn(&tx, 0).unwrap() {
                    RowidTryAlloc::Ready(Some(r)) => r,
                    RowidTryAlloc::Uninitialized => {
                        db.v.init_and_next_partitioned_rowid_for_txn(&tx, 0, None, None)
                            .unwrap()
                            .expect("pre-reopen partitioned alloc")
                    }
                    other => panic!("unexpected pre-reopen alloc: {other:?}"),
                };
                assert!(
                    r > 0 && r <= global_floor,
                    "pre-reopen key {r} must be in shard band"
                );
                db.put(
                    &mut d,
                    &mut tx,
                    0,
                    &enc_key(r),
                    format!("pre-{i}").as_bytes(),
                )
                .unwrap();
                db.commit(tx, &mut d, db.lane(), true).unwrap();
                part_keys.push(r);
            }
            // Global-band COPY allocation strictly above all shard bands.
            let mut copy_tx = db.begin().unwrap();
            let base = match db
                .v
                .try_next_rowid_block_for_txn(&mut copy_tx, 0, 1)
                .unwrap()
            {
                RowidTryAlloc::Ready(Some(b)) => b,
                other => {
                    panic!("expected Ready global block after partitioned mode, got {other:?}")
                }
            };
            let copy_key = base + 1;
            assert!(
                copy_key > global_floor,
                "COPY key {copy_key} must land in global band above {global_floor}"
            );
            db.put(&mut d, &mut copy_tx, 0, &enc_key(copy_key), b"pre-copy")
                .unwrap();
            db.commit(copy_tx, &mut d, db.lane(), true).unwrap();
            (part_keys, copy_key)
        };

        // Phase 2: clean reopen -> partitioned insert first (cold unseeded allocator with
        // persisted global_seed == pre_copy_key > global_floor).
        let post_keys_a = {
            let db = Database::open(Arc::clone(&disk), 16 << 20, 2, cmp).unwrap();
            let mut d = Descender::new();
            let mut out = Vec::new();
            for i in 0..4u32 {
                let mut tx = db.begin().unwrap();
                let r = match db.v.try_next_partitioned_rowid_for_txn(&tx, 0).unwrap() {
                    RowidTryAlloc::Ready(Some(r)) => r,
                    RowidTryAlloc::Uninitialized => {
                        let (lo, hi) =
                            db.v.current_rowid_partition_range(tx.id, 0)
                                .unwrap()
                                .unwrap();
                        let mut shard_seed = None;
                        let mut global_seed = None;
                        for (k, _) in rows(&db) {
                            let rk = dec_key(&k);
                            if rk >= lo && rk <= hi {
                                shard_seed = Some(shard_seed.map_or(rk, |m: i64| m.max(rk)));
                            }
                            global_seed = Some(global_seed.map_or(rk, |m: i64| m.max(rk)));
                        }
                        assert_eq!(global_seed, Some(pre_copy_key));
                        db.v.init_and_next_partitioned_rowid_for_txn(
                            &tx,
                            0,
                            shard_seed,
                            global_seed,
                        )
                        .unwrap()
                        .expect("post-reopen partitioned alloc must stay in shard band")
                    }
                    RowidTryAlloc::Ready(None) => {
                        panic!("post-reopen shard band exhausted after pre-reopen COPY")
                    }
                };
                assert!(
                    r > 0 && r <= global_floor,
                    "post-reopen key {r} fell back to global band (> {global_floor})"
                );
                assert!(
                    !pre_part_keys.contains(&r),
                    "post-reopen key {r} collided with pre-reopen key"
                );
                db.put(
                    &mut d,
                    &mut tx,
                    0,
                    &enc_key(r),
                    format!("post-a-{i}").as_bytes(),
                )
                .unwrap();
                db.commit(tx, &mut d, db.lane(), true).unwrap();
                out.push(r);
            }
            out
        };

        // Phase 3: reopen again -> COPY runs FIRST (seeding global allocator above global_floor),
        // then partitioned insert runs next -> MUST STILL stay in shard bands!
        {
            let db = Database::open(Arc::clone(&disk), 16 << 20, 2, cmp).unwrap();
            let mut d = Descender::new();
            let mut copy_tx = db.begin().unwrap();
            let base =
                db.v.init_and_next_rowid_block_for_txn(&mut copy_tx, 0, Some(pre_copy_key), 1)
                    .unwrap()
                    .expect("post-reopen COPY block");
            let copy_key2 = base + 1;
            assert!(copy_key2 > pre_copy_key);
            db.put(&mut d, &mut copy_tx, 0, &enc_key(copy_key2), b"post-copy")
                .unwrap();
            db.commit(copy_tx, &mut d, db.lane(), true).unwrap();

            let mut tx = db.begin().unwrap();
            let (lo, hi) =
                db.v.current_rowid_partition_range(tx.id, 0)
                    .unwrap()
                    .unwrap();
            let mut shard_seed = None;
            for (k, _) in rows(&db) {
                let rk = dec_key(&k);
                if rk >= lo && rk <= hi {
                    shard_seed = Some(shard_seed.map_or(rk, |m: i64| m.max(rk)));
                }
            }
            let r =
                db.v.init_and_next_partitioned_rowid_for_txn(&tx, 0, shard_seed, Some(copy_key2))
                    .unwrap()
                    .expect("partitioned alloc after post-reopen COPY must stay in shard band");
            assert!(
                r > 0 && r <= global_floor,
                "post-COPY partitioned key {r} fell back to global band (> {global_floor})"
            );
            assert!(!pre_part_keys.contains(&r) && !post_keys_a.contains(&r));
            db.put(&mut d, &mut tx, 0, &enc_key(r), b"post-b-0")
                .unwrap();
            db.commit(tx, &mut d, db.lane(), true).unwrap();

            // Verify all 11 rows survived intact.
            let final_rows = rows(&db);
            assert_eq!(final_rows.len(), 11);
        }
    }

    /// Disk wrapper counting redo `write_sync` vs `write_vectored_sync` invocations while
    /// forwarding `power_cut()` cleanly (`T-T1.3.1`).
    struct W50VectoredCountingDisk {
        inner: Simulated,
        redo_write_sync: AtomicU64,
        redo_write_vectored_sync: AtomicU64,
    }

    impl W50VectoredCountingDisk {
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

        fn power_cut(&self) -> Result<()> {
            self.inner.power_cut()
        }
    }

    impl Disk for W50VectoredCountingDisk {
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

    fn read_all_redo_records_with_flags(disk: &dyn Disk) -> Vec<(redo::Record, u8)> {
        let mut out = Vec::new();
        for lane in 0..disk.lanes() {
            for turn in 0..2 {
                let file = File::Redo { lane, turn };
                let len = usize::try_from(disk.len(file).unwrap()).unwrap();
                if len == 0 {
                    continue;
                }
                let mut buf = vec![0u8; len];
                let n = disk.read_at(file, 0, &mut buf).unwrap();
                buf.truncate(n);
                for (rec, _, flags, _) in redo::decode_spans_with_meta(&buf).unwrap() {
                    out.push((rec, flags));
                }
            }
        }
        out
    }

    /// W50-3 (`T-T1.3.1`): `!in_open_epoch` serial commits on BOTH the flat combiner AND the
    /// `commit_logged_in_place` slow path NEVER receive `FLAG_EPOCH_MEMBER`, emit zero
    /// `Op::EpochSeal` markers, and survive crash recovery standalone.
    #[test]
    fn w50_3_non_open_epoch_serial_combiner_never_sets_epoch_member_and_recovers_without_seal() {
        let counting = Arc::new(W50VectoredCountingDisk::new(307, 1));
        let disk: Arc<dyn Disk> = counting.clone();
        let (ts_combiner, ts_slow);
        {
            let db = Database::open(Arc::clone(&disk), 4_096, 1, cmp).unwrap();
            let mut d = Descender::new();
            assert!(
                !db.v.clock.has_pending_seal(),
                "non-vacuity: no parallel epoch open initially"
            );

            // 1. Flat-combiner serial commit (`defer_visible = false`, `in_open_epoch = false`).
            let mut t1 = db.begin().unwrap();
            db.put(&mut d, &mut t1, 0, b"serial-comb", b"v-comb")
                .unwrap();
            ts_combiner = db.commit(t1, &mut d, LaneId::zero(), false).unwrap();

            // 2. Slow-path `commit_logged_in_place` serial commit (`with = Some(...)`,
            //    `in_open_epoch = false`).
            let mut t2 = db.begin().unwrap();
            db.put(&mut d, &mut t2, 0, b"serial-slow", b"v-slow")
                .unwrap();
            let (ts2, _, _) = db
                .commit_opt_with_routed_returning_scratch(
                    t2,
                    &mut d,
                    CommitDurability::Deferred,
                    Some(|| Ok(())),
                )
                .unwrap();
            ts_slow = ts2;
            assert!(
                !db.v.clock.has_pending_seal(),
                "non-vacuity: serial commits must not open a parallel epoch"
            );

            db.sync_through(ts_slow).unwrap();

            let mut saw_combiner = false;
            let mut saw_slow = false;
            for (rec, flags) in read_all_redo_records_with_flags(&*disk) {
                assert!(
                    !rec.ops
                        .iter()
                        .any(|op| matches!(op, redo::Op::EpochSeal { .. })),
                    "standalone !in_open_epoch serial commits must emit zero Op::EpochSeal records"
                );
                if rec.ts == ts_combiner {
                    saw_combiner = true;
                    assert_eq!(
                        flags & redo::FLAG_EPOCH_MEMBER,
                        0,
                        "!in_open_epoch flat combiner commit must NEVER carry FLAG_EPOCH_MEMBER"
                    );
                }
                if rec.ts == ts_slow {
                    saw_slow = true;
                    assert_eq!(
                        flags & redo::FLAG_EPOCH_MEMBER,
                        0,
                        "!in_open_epoch slow-path commit must NEVER carry FLAG_EPOCH_MEMBER"
                    );
                }
            }
            assert!(saw_combiner && saw_slow);

            counting.power_cut().unwrap();
            std::mem::forget(db);
        }

        let reopened = Database::open(disk, 4_096, 1, cmp).unwrap();
        let got = rows(&reopened);
        assert_eq!(
            got.get(b"serial-comb".as_slice()).map(Vec::as_slice),
            Some(b"v-comb".as_slice()),
            "!in_open_epoch flat combiner commit must survive crash without Op::EpochSeal"
        );
        assert_eq!(
            got.get(b"serial-slow".as_slice()).map(Vec::as_slice),
            Some(b"v-slow".as_slice()),
            "!in_open_epoch slow-path commit must survive crash without Op::EpochSeal"
        );
    }

    /// W50-3 (`T-T1.3.1`): when `in_open_epoch == true`, BOTH flat-combiner commits AND
    /// `commit_logged_in_place` slow-path commits carry `FLAG_EPOCH_MEMBER`, keep multi-stripe
    /// flushes on `vectored_epoch_fast` (`write_vectored_sync` increments, `write_sync` does not),
    /// recover atomically when sealed by `Op::EpochSeal`, and are cleanly discarded on crash when
    /// unsealed.
    #[test]
    fn w50_3_open_epoch_combiner_and_slow_commits_carry_epoch_member_vectored_fast_and_crash_atomically(
    ) {
        enum SecondCommitKind {
            FlatCombiner,
            SlowCustom,
            SlowHeader,
        }

        for (case_idx, (kind, seal_before_cut)) in [
            (SecondCommitKind::FlatCombiner, false),
            (SecondCommitKind::FlatCombiner, true),
            (SecondCommitKind::SlowCustom, false),
            (SecondCommitKind::SlowCustom, true),
            (SecondCommitKind::SlowHeader, false),
            (SecondCommitKind::SlowHeader, true),
        ]
        .into_iter()
        .enumerate()
        {
            let counting = Arc::new(W50VectoredCountingDisk::new(311 + case_idx as u64, 1));
            let disk: Arc<dyn Disk> = counting.clone();
            let (ts_par, ts_second);
            {
                let db = Arc::new(Database::open(Arc::clone(&disk), 4_096, 1, cmp).unwrap());

                // Thread 1 opens a parallel epoch (`FLAG_EPOCH_MEMBER`, `has_pending_seal() == true`)
                // on its own thread-local append stripe.
                let db_t1 = Arc::clone(&db);
                ts_par = std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let mut t = db_t1.begin().unwrap();
                    db_t1.put(&mut d, &mut t, 0, b"k-par", b"v-par").unwrap();
                    let (ts, _, _) = db_t1
                        .commit_opt_with_routed_returning_scratch(
                            t,
                            &mut d,
                            CommitDurability::GroupFlusher,
                            None::<fn() -> Result<()>>,
                        )
                        .unwrap();
                    ts
                })
                .join()
                .unwrap();
                assert!(
                    db.v.clock.has_pending_seal(),
                    "non-vacuity: thread 1 parallel commit must open an epoch"
                );

                // Thread 2 commits via flat combiner or `commit_logged_in_place` while
                // `in_open_epoch == true` onto a second thread-local append stripe.
                let db_t2 = Arc::clone(&db);
                ts_second = std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let mut t = db_t2.begin().unwrap();
                    db_t2
                        .put(&mut d, &mut t, 0, b"k-second", b"v-second")
                        .unwrap();
                    match kind {
                        SecondCommitKind::FlatCombiner => {
                            db_t2.commit(t, &mut d, LaneId::zero(), false).unwrap()
                        }
                        SecondCommitKind::SlowCustom => {
                            let (ts, _, _) = db_t2
                                .commit_opt_with_routed_returning_scratch(
                                    t,
                                    &mut d,
                                    CommitDurability::Deferred,
                                    Some(|| Ok(())),
                                )
                                .unwrap();
                            ts
                        }
                        SecondCommitKind::SlowHeader => {
                            let mut meta = db_t2.header_metadata();
                            meta.schema_cookie = meta.schema_cookie.wrapping_add(1);
                            db_t2
                                .set_header_delta(&mut t, HeaderDelta::from_full(meta))
                                .unwrap();
                            let (ts, _, _) = db_t2
                                .commit_opt_with_routed_returning_scratch(
                                    t,
                                    &mut d,
                                    CommitDurability::Deferred,
                                    None::<fn() -> Result<()>>,
                                )
                                .unwrap();
                            ts
                        }
                    }
                })
                .join()
                .unwrap();
                assert!(ts_second > ts_par);

                counting.reset_counts();
                if seal_before_cut {
                    let durable = db.flush_durable_through(ts_second).unwrap();
                    assert!(durable >= ts_second);
                } else {
                    // Flush redo bytes directly without emitting `Op::EpochSeal` to simulate a
                    // power cut after data stripe flush and before seal settlement.
                    db.redo.sync_all_arc(&db.disk, ts_second).unwrap();
                }

                assert_eq!(
                    counting.write_vectored_sync_count(),
                    1,
                    "case {case_idx}: open-epoch multi-stripe flush must use write_vectored_sync"
                );
                assert_eq!(
                    counting.write_sync_count(),
                    0,
                    "case {case_idx}: open-epoch multi-stripe flush must NOT fall back to write_sync"
                );

                let mut saw_par = false;
                let mut saw_second = false;
                let mut saw_seal = false;
                for (rec, flags) in read_all_redo_records_with_flags(&*disk) {
                    if rec
                        .ops
                        .iter()
                        .any(|op| matches!(op, redo::Op::EpochSeal { .. }))
                    {
                        saw_seal = true;
                    }
                    if rec.ts == ts_par {
                        saw_par = true;
                        assert_ne!(
                            flags & redo::FLAG_EPOCH_MEMBER,
                            0,
                            "case {case_idx}: parallel commit must carry FLAG_EPOCH_MEMBER"
                        );
                    }
                    if rec.ts == ts_second {
                        saw_second = true;
                        assert_ne!(
                            flags & redo::FLAG_EPOCH_MEMBER,
                            0,
                            "case {case_idx}: in_open_epoch commit must carry FLAG_EPOCH_MEMBER"
                        );
                    }
                }
                assert!(saw_par && saw_second);
                assert_eq!(saw_seal, seal_before_cut);

                counting.power_cut().unwrap();
                std::mem::forget(db);
            }

            let reopened = Database::open(disk, 4_096, 1, cmp).unwrap();
            let got = rows(&reopened);
            if seal_before_cut {
                assert_eq!(
                    got.get(b"k-par".as_slice()).map(Vec::as_slice),
                    Some(b"v-par".as_slice()),
                    "case {case_idx}: sealed parallel commit must survive crash"
                );
                assert_eq!(
                    got.get(b"k-second".as_slice()).map(Vec::as_slice),
                    Some(b"v-second".as_slice()),
                    "case {case_idx}: sealed in_open_epoch commit must survive crash atomically"
                );
            } else {
                assert_eq!(
                    got.get(b"k-par".as_slice()),
                    None,
                    "case {case_idx}: unsealed parallel commit must be discarded on crash"
                );
                assert_eq!(
                    got.get(b"k-second".as_slice()),
                    None,
                    "case {case_idx}: unsealed in_open_epoch commit must be discarded on crash"
                );
            }
        }
    }
}
