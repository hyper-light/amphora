//! Amphora: a table's columns, a copy derived from its rows (`docs/design/columnar.md`, decision 1;
//! G11 step 2, CS.2).
//!
//! The rows stay the record. A commit hands its redo record ([`Op`]s, as built) to the copy's
//! [`Feed`] under the publish lock, at the point it appends it to the redo log; the copy's own work
//! ([`Columns::catch_up`]) applies what is queued, in timestamp order, as much as is queued at a time,
//! with no timer. The copy is a generation of immutable blocks cut in key order, each current as of
//! the commit timestamp the generation was made at, and positional deltas: each change after it
//! filed by the block it falls in, its place in that block's key column, and its key, with every
//! version since (decision 1, parts 3 and 5). A scan at snapshot `S` reads a generation made at or
//! before `S`: each block's rows, overridden by the deltas' newest versions at or before `S`, and
//! for the keys the queue holds at or before `S`, the row B-tree's rows at `S`. It never waits for
//! the copy; a scan no generation can answer exactly reads the rows.
//!
//! Two prototypes behind one core, differing only in decision 1's part 4 ([`Format`]):
//! - A, [`Plain`]: blocks in memory only, uncompressed, never logged; rebuilt at open from a
//!   snapshot scan of the rows (SQLite3/HE, Oracle's dual format).
//! - B, [`Packed`]: blocks compressed (keys front-coded, lengths as LEB128) and kept, with their
//!   deltas, as a file outside the redo log ([`Shelf`]), reused at open when still current (Data
//!   Blocks, positional delta trees, Colibri).
//!
//! No size here is a number in the code (decision 1, part 6): a generation's block size is chosen
//! by [`Sizer`] from the cost per scanned row measured at each size tried, the sizes tried being
//! the table's row count halved; a rebuild is wanted once the scan time the deltas cost, as
//! measured, reaches the last rebuild's measured time; the queue's bound is the bytes of the
//! database's memory budget its caller gives it (CLAUDE.md §2).
//!
//! The copy orders keys bytewise: it serves trees whose comparator is bytewise.

use super::memory::Source;
use super::page::PAGE_SIZE;
use super::redo::Op;
use super::version::Ts;
use crate::error::LimboError;
use crate::storage::sqlite3_ondisk::{read_varint, varint_len, write_varint};
use crate::sync::{Arc, Mutex, RwLock};
use crate::types::SerialType;
use crate::Result;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub mod scan;

/// A row change the copy keeps: the key and the row after it (None: removed).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Change {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

struct Queued {
    ts: Ts,
    /// The caller's tick when it was offered: what the freshness lag is measured from.
    at: u64,
    changes: Vec<Change>,
}

#[derive(Default)]
struct Queue {
    records: VecDeque<Queued>,
    bytes: usize,
    /// The oldest and newest commits refused for a full queue since the last rebuild.
    lost: Option<(Ts, Ts)>,
}

/// What the feed has counted: offers taken, offers refused for a full queue.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct FeedCounts {
    pub offered: u64,
    pub lost: u64,
    /// The keys' and rows' bytes of every put offered, queued or not: how far the table grew by
    /// the commit stream (what a copy waiting for room re-estimates its size by, AC-CB.2.2).
    pub put_bytes: u64,
}

/// The copy's queue: the commits' records for one tree, handed over under the publish lock.
pub struct Feed {
    tree: u64,
    /// Where the queue's bytes are taken from as records join it, and given back to as they leave
    /// (CLAUDE.md §2): a record it refuses is not queued.
    room: Arc<dyn Source>,
    /// The caller's clock, read at each offer: what the freshness lag is measured from.
    tick: Box<dyn Fn() -> u64 + Send + Sync>,
    queue: Mutex<Queue>,
    counts: Mutex<FeedCounts>,
}

fn change_bytes(c: &Change) -> usize {
    c.key
        .len()
        .saturating_add(c.value.as_ref().map_or(0, Vec::len))
}

impl Feed {
    /// A feed for tree `tree` whose queue's keys and rows take what `room` grants; `tick` the
    /// caller's clock, in the unit [`Columns::catch_up`] is given.
    pub fn new(tree: u64, room: Arc<dyn Source>, tick: Box<dyn Fn() -> u64 + Send + Sync>) -> Self {
        Self {
            tree,
            room,
            tick,
            queue: Mutex::new(Queue::default()),
            counts: Mutex::new(FeedCounts::default()),
        }
    }

    /// The commit `ts`'s changes (call in timestamp order: under the publish lock). Never refuses the commit: a record its memory source refuses is not queued, and the
    /// copy is behind from it until a rebuild after it (counted in [`Feed::counts`]).
    pub fn offer(&self, ts: Ts, ops: &[Op]) {
        let mut changes = Vec::new();
        for op in ops {
            match op {
                Op::Put { tree, key, value } if *tree == self.tree => changes.push(Change {
                    key: key.clone(),
                    value: Some(value.clone()),
                }),
                Op::Remove { tree, key } if *tree == self.tree => changes.push(Change {
                    key: key.clone(),
                    value: None,
                }),
                _ => {}
            }
        }
        if changes.is_empty() {
            return;
        }
        let bytes = changes
            .iter()
            .fold(0usize, |n, c| n.saturating_add(change_bytes(c)));
        let puts = changes
            .iter()
            .filter(|c| c.value.is_some())
            .fold(0usize, |n, c| n.saturating_add(change_bytes(c)));
        let at = (self.tick)();
        let mut q = self.queue.lock();
        let fits = self.room.take(QUEUE, as_u64(bytes)).is_ok();
        let mut counts = self.counts.lock();
        counts.put_bytes = counts.put_bytes.saturating_add(as_u64(puts));
        if fits {
            q.bytes = q.bytes.saturating_add(bytes);
            q.records.push_back(Queued { ts, at, changes });
            counts.offered = counts.offered.saturating_add(1);
        } else {
            q.lost = Some(q.lost.map_or((ts, ts), |(first, _)| (first, ts)));
            counts.lost = counts.lost.saturating_add(1);
        }
    }

    pub fn counts(&self) -> FeedCounts {
        *self.counts.lock()
    }

    /// The tree whose commits it takes.
    pub fn tree(&self) -> u64 {
        self.tree
    }

    /// The bytes queued now.
    pub fn queued_bytes(&self) -> usize {
        self.queue.lock().bytes
    }

    /// `bytes` that left the queue, given back to its memory source.
    fn released(&self, bytes: usize) {
        if bytes > 0 {
            self.room.give(as_u64(bytes));
        }
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        let bytes = self.queue.lock().bytes;
        self.released(bytes);
    }
}

/// What a copy's queue takes its bytes from its memory source as.
pub const QUEUE: &str = "a column copy's queue";

/// What a copy's generations (blocks and deltas) take their bytes from its memory source as.
pub const BLOCKS: &str = "a column copy's blocks";

/// The bytes a memory source granted one generation, given back when the generation goes. Each
/// piece is taken before what it pays for is built or changed (lane colcopy-bound, AC-CB.1.1), so
/// a copy never holds a byte it wasn't granted; a build refused part way drops its grant with the
/// blocks it made, giving back what it took (AC-CB.1.2).
struct Grant {
    room: Arc<dyn Source>,
    bytes: usize,
}

impl Grant {
    fn new(room: Arc<dyn Source>) -> Self {
        Self { room, bytes: 0 }
    }

    /// `bytes` more, taken from the source before they're spent; its typed refusal
    /// ([`LimboError::MemoryBudget`]) when it has no room.
    fn take(&mut self, bytes: usize) -> Result<()> {
        if bytes > 0 {
            self.room.take(BLOCKS, as_u64(bytes))?;
            self.bytes = self.bytes.saturating_add(bytes);
        }
        Ok(())
    }

    /// Gives `bytes` back to the source (e.g. saved bytes after a block or staged column chunk
    /// compresses smaller than its uncompressed reservation).
    fn give(&mut self, bytes: usize) {
        let back = bytes.min(self.bytes);
        if back > 0 {
            self.bytes = self.bytes.saturating_sub(back);
            self.room.give(as_u64(back));
        }
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.room.give(as_u64(self.bytes));
        }
    }
}

/// A count of bytes as a memory source counts them.
pub(crate) fn as_u64(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Rows in key order: each key and its row.
pub type Rowset = Vec<(Vec<u8>, Vec<u8>)>;

/// What a block's rows are handed to: each row's position, key and row; false stops.
pub type RowVisit<'a> = dyn FnMut(usize, &[u8], &[u8]) -> Result<bool> + 'a;

/// What a block's keys are handed to: each row's position and key; false stops.
pub type KeyVisit<'a> = dyn FnMut(usize, &[u8]) -> Result<bool> + 'a;

/// One decoded value yielded by a projected column read on a [`Block`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ColumnValue<'a> {
    Null,
    Int(i64),
    Real(f64),
    Text(&'a [u8]),
    Blob(&'a [u8]),
}

/// What a projected column read hands each row's value to, in row order (`0..block.len()`).
pub type ColumnVisit<'a> = dyn FnMut(usize, ColumnValue<'_>) -> Result<()> + 'a;

/// What a read of rows hands each row to, in key order: its key and row.
pub type RowSink<'a> = dyn FnMut(&[u8], &[u8]) -> Result<()> + 'a;

/// A block made a row at a time, its rows pushed in key order.
pub trait Making<B>: Default {
    /// The bytes [`Making::push`] of `key` and `row` next adds to the block's resident bytes
    /// (exact for uncompressed formats; uncompressed upper bound before compression for
    /// compressed formats): what the row is granted before it's kept (AC-CB.1.1).
    fn adds(&self, key: &[u8], row: &[u8]) -> usize;
    fn push(&mut self, key: &[u8], row: &[u8]);
    /// Flushes any staging buffers that reached their format chunk boundary, returning the exact
    /// byte reduction to give back to the caller's [`Grant`].
    fn flush_full(&mut self) -> usize {
        0
    }
    /// Compresses in-flight staging buffers that strictly shrink, returning the exact byte
    /// reduction to give back to the caller's [`Grant`] when budget pressure hits mid-build.
    fn compact(&mut self) -> usize {
        0
    }
    /// The row counted as pushed, its bytes not kept: how a block not made is sized.
    fn pass(&mut self, key: &[u8], row: &[u8]);
    /// The bytes [`Making::done`] adds past its rows'.
    fn ends(&self) -> usize;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn done(self) -> Result<B>;
}

/// One block's rows as a format holds them, cut in key order.
pub trait Block: Send + Sync + Sized {
    type Making: Making<Self>;
    /// The block of `rows` (in key order, none empty of keys).
    fn make(rows: &[(Vec<u8>, Vec<u8>)]) -> Result<Self> {
        let mut making = Self::Making::default();
        for (key, row) in rows {
            making.push(key, row);
            making.flush_full();
        }
        making.done()
    }
    /// Upper bound on the bytes `make(rows)` keeps resident, from the format alone, before it's
    /// made (AC-CB.1.1). Equal to [`Block::resident`] for uncompressed blocks; compressed blocks
    /// return the exact saved bytes to their [`Grant`] on finalize.
    fn bytes(rows: &[(Vec<u8>, Vec<u8>)]) -> usize {
        let mut making = Self::Making::default();
        let mut n = 0usize;
        for (key, row) in rows {
            n = n.saturating_add(making.adds(key, row));
            making.pass(key, row);
        }
        n.saturating_add(making.ends())
    }
    /// Streams `rows` without keeping built chunks in memory, returning the bytes needed to hold
    /// (and pass any single row of) one block of `rows`, together with what it read.
    fn sized(rows: &dyn Rows) -> Result<(usize, Read)> {
        let mut making = Self::Making::default();
        let mut read = Read::default();
        let mut n = 0usize;
        rows.each(&mut |key, row| {
            read.add(key, row);
            n = n.saturating_add(making.adds(key, row));
            making.pass(key, row);
            Ok(())
        })?;
        Ok((n.saturating_add(making.ends()), read))
    }
    fn first(&self) -> &[u8];
    fn last(&self) -> &[u8];
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// How many of its keys sort before `key`: where `key` is, or would be, in the block.
    fn rank(&self, key: &[u8]) -> Result<usize>;
    /// Each row in order, with its position, while `f` returns true.
    fn rows(&self, f: &mut RowVisit<'_>) -> Result<()>;
    /// Number of columns if this block stores rows in column-major form (`Some(width)`), else
    /// `None` (row-major opaque rows, read via [`Block::rows`]).
    fn column_width(&self) -> Option<usize> {
        None
    }
    /// Whether every row in a column-major block has the full `column_width()` columns.
    fn uniform_arity(&self) -> bool {
        false
    }
    /// Visits every key of the block in order, without touching or decompressing any value column.
    fn visit_keys(&self, f: &mut KeyVisit<'_>) -> Result<()> {
        self.rows(&mut |i, k, _| f(i, k))
    }
    /// Decompresses and visits ONLY column `col`'s values in row order (`0..self.len()`).
    /// Returns `Ok(true)` if served in column-major form (visiting nothing when `col >= width`),
    /// or `Ok(false)` if this block is row-major and callers should fall back to [`Block::rows`].
    fn visit_column(&self, col: usize, f: &mut ColumnVisit<'_>) -> Result<bool> {
        let _ = (col, f);
        Ok(false)
    }
    /// Visits each row's column count (arity) for variable-arity column-major blocks. Returns
    /// `Ok(false)` for row-major blocks.
    fn visit_arities(&self, f: &mut dyn FnMut(usize, usize) -> Result<()>) -> Result<bool> {
        let _ = f;
        Ok(false)
    }
    /// The bytes it keeps resident.
    fn resident(&self) -> usize;
}

/// Prototype A's block: the key and row columns in memory, uncompressed.
#[derive(Default)]
pub struct Plain {
    keys: Vec<Vec<u8>>,
    values: Vec<Vec<u8>>,
}

/// What a `Vec<u8>`'s header takes beside its bytes: a format value (pointer, capacity, length).
const VEC_HEAD: usize = std::mem::size_of::<Vec<u8>>();

/// A [`Plain`] block made a row at a time.
#[derive(Default)]
pub struct PlainMaking {
    block: Plain,
    n: usize,
}

impl Making<Plain> for PlainMaking {
    fn adds(&self, key: &[u8], row: &[u8]) -> usize {
        key.len()
            .saturating_add(row.len())
            .saturating_add(VEC_HEAD.saturating_mul(2))
    }
    fn push(&mut self, key: &[u8], row: &[u8]) {
        self.block.keys.push(key.to_vec());
        self.block.values.push(row.to_vec());
        self.n = self.n.saturating_add(1);
    }
    fn pass(&mut self, _key: &[u8], _row: &[u8]) {
        self.n = self.n.saturating_add(1);
    }
    fn ends(&self) -> usize {
        0
    }
    fn len(&self) -> usize {
        self.n
    }
    fn done(self) -> Result<Plain> {
        Ok(self.block)
    }
}

impl Block for Plain {
    type Making = PlainMaking;
    fn first(&self) -> &[u8] {
        self.keys.first().map_or(&[], Vec::as_slice)
    }
    fn last(&self) -> &[u8] {
        self.keys.last().map_or(&[], Vec::as_slice)
    }
    fn len(&self) -> usize {
        self.keys.len()
    }
    fn rank(&self, key: &[u8]) -> Result<usize> {
        Ok(self.keys.partition_point(|k| k.as_slice() < key))
    }
    fn rows(&self, f: &mut RowVisit<'_>) -> Result<()> {
        for (i, (k, v)) in self.keys.iter().zip(&self.values).enumerate() {
            if !f(i, k, v)? {
                break;
            }
        }
        Ok(())
    }
    fn resident(&self) -> usize {
        self.keys.iter().chain(&self.values).fold(0usize, |n, c| {
            n.saturating_add(c.len()).saturating_add(VEC_HEAD)
        })
    }
}

fn push_leb(out: &mut Vec<u8>, mut v: usize) {
    loop {
        let low = u8::try_from(v & 0x7f).unwrap_or(0);
        v = v.checked_shr(7).unwrap_or(0);
        if v == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

/// The bytes [`push_leb`] writes for `v`.
fn leb_len(mut v: usize) -> usize {
    let mut n = 1usize;
    while v >= 0x80 {
        v = v.checked_shr(7).unwrap_or(0);
        n = n.saturating_add(1);
    }
    n
}

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("column copy: {what}"))
}

fn read_leb(bytes: &[u8], at: &mut usize) -> Result<usize> {
    let mut v = 0usize;
    let mut shift = 0u32;
    loop {
        let b = *bytes
            .get(*at)
            .ok_or_else(|| corrupt("a length past the end"))?;
        *at = at.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let part = usize::from(b & 0x7f)
            .checked_shl(shift)
            .ok_or_else(|| corrupt("a length too long"))?;
        v |= part;
        if b & 0x80 == 0 {
            return Ok(v);
        }
        shift = shift.checked_add(7).ok_or(LimboError::IntegerOverflow)?;
        if shift >= usize::BITS {
            return Err(corrupt("a length too long"));
        }
    }
}

fn take<'a>(bytes: &'a [u8], at: &mut usize, n: usize) -> Result<&'a [u8]> {
    let end = at.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
    let s = bytes
        .get(*at..end)
        .ok_or_else(|| corrupt("bytes past the end"))?;
    *at = end;
    Ok(s)
}

/// Prototype B's block: the key column front-coded (each key the length it shares with the one
/// before and the rest), and either column-major LZ4-compressed SQLite record columns (each
/// column independently chunked at [`LZ4_WINDOW`] and compressed iff smaller than raw) or an
/// opaque row-major payload for non-record rows; its first and last keys whole, for finding a
/// key's block.
///
/// A key whose entry starts a page or more past the last restart's is a restart: written whole
/// (sharing nothing) and its place kept, so [`Block::rank`] bisects the restarts and reads at most
/// a page of entries past the one it finds, as a B-tree's search reads one page ([`PAGE_SIZE`],
/// the engine's page, a format value). The restarts follow from the key column alone, so a block
/// read back finds the same ones; they cost 16 bytes a page of keys, as the pool's slots do.
pub struct Packed {
    keys: Vec<u8>,
    payload: Payload,
    n: usize,
    first: Vec<u8>,
    last: Vec<u8>,
    /// Each restart's entry: where it starts in the key column and its key's position.
    restarts: Vec<(usize, usize)>,
    #[cfg(test)]
    column_decompressions: Vec<std::sync::atomic::AtomicU64>,
}

/// Exact LZ4 Block Format Specification maximum match offset (`u16::MAX` = 65,535 bytes;
/// <https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md>). Flushing column staging at
/// this boundary keeps LZ4's full sliding window while bounding peak build memory.
const LZ4_WINDOW: usize = u16::MAX as usize;

/// Leading little-endian `u32` uncompressed byte length written by
/// `lz4_flex::block::compress_prepend_size`.
const LZ4_SIZE_PREFIX: usize = std::mem::size_of::<u32>();

/// LZ4 Block Format Specification constants (<https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md>):
/// 1-byte sequence token, 16-bit LE match offset, 4-bit nibble overflow sentinel (`15`),
/// minimum match length (`MINMATCH = 4`), maximum single length-extension byte (`255`),
/// mandatory trailing literals (`5`), minimum match-to-end distance (`MFLIMIT = 12`), and
/// minimum compressible independent block length (`MFLIMIT + 1 = 13`).
const LZ4_TOKEN_BYTES: usize = std::mem::size_of::<u8>();
const LZ4_MATCH_OFFSET_BYTES: usize = std::mem::size_of::<u16>();
const LZ4_NIBBLE_MAX: usize = 0x0f;
const LZ4_MIN_MATCH: usize = 4;
const LZ4_LEN_EXT_MAX: usize = u8::MAX as usize;
const LZ4_LAST_LITERALS: usize = 5;
/// `lz4_flex::block::END_OFFSET` (`LAST_LITERALS + 1 = 6`): matches stop 6 bytes before the end.
const LZ4_END_OFFSET: usize = LZ4_LAST_LITERALS.saturating_add(1);
const LZ4_MFLIMIT: usize = 12;
const LZ4_MIN_BLOCK: usize = LZ4_MFLIMIT.saturating_add(1);

/// 12-bit direct-mapped hash table geometry (`4096` entries), multiplicative hash constant, and
/// non-match step-acceleration shift (`INCREASE_STEPSIZE_BITSHIFT = 5`, `32` probes per step
/// increment) matching `lz4_flex::block::{hashtable, compress}`.
const LZ4_HASH_LOG: u32 = 12;
const LZ4_HASH_ENTRIES: usize = 1usize.wrapping_shl(LZ4_HASH_LOG);
const LZ4_HASH_PRIME: u32 = 2_654_435_761;
const LZ4_STEP_SHIFT: u32 = 5;
const LZ4_STEP_WINDOW: usize = 1usize.wrapping_shl(LZ4_STEP_SHIFT);

/// IETF FNV-1a 64-bit hash parameters (`draft-eastlake-fnv`): offset basis and prime.
const FNV1A_64_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_64_PRIME: u64 = 0x0100_0000_01b3;

/// Stack-resident direct-mapped recent-value tag table geometry for [`PackedSizer`]: exactly one
/// engine page ([`PAGE_SIZE`]), `0` heap bytes.
const RECENT_SLOTS: usize = PAGE_SIZE.wrapping_div(std::mem::size_of::<u64>());

/// Domain discriminators mixed into 64-bit recent-value tags so column values, serial types, and
/// variable arities never collide in the shared table.
const TAG_DOMAIN_VAL: u8 = 0;
const TAG_DOMAIN_ST: u8 = 1;
const TAG_DOMAIN_ARITY: u8 = 2;

/// Wire minimum bytes for one encoded [`Chunk`] (`tag(1) + leb(len>=1)(1) + payload(>=1)`) and
/// one column stream in a non-empty block (`leb(chunks>=1)(1) + MIN_CHUNK_WIRE_BYTES`).
const MIN_CHUNK_WIRE_BYTES: usize = 3;
const MIN_COLUMN_WIRE_BYTES: usize = 1 + MIN_CHUNK_WIRE_BYTES;

/// Wire tag distinguishing v2 columnar/LZ4 [`Packed`] blocks from legacy v1 blocks. `[0x80, 0x00]`
/// is a non-canonical LEB128 sequence that `push_leb` never emits, so it can never collide with
/// any v1 block's leading row count.
const PACKED_V2_TAG: [u8; 4] = [0x80, 0x00, b'P', 2];

/// One stored chunk of a column or arity stream: stored LZ4-compressed (with 4-byte LE
/// uncompressed length prepended) if and only if strictly smaller than its raw bytes.
#[derive(Clone, Debug)]
enum Chunk {
    Raw(Vec<u8>),
    Lz4(Vec<u8>),
}

/// Overhead of one [`Chunk`] slot inside a `Vec<Chunk>`.
const CHUNK_HEAD: usize = std::mem::size_of::<Chunk>();

impl Chunk {
    fn compress_to_fit(raw: &[u8], max_total: usize) -> Option<Vec<u8>> {
        if u32::try_from(raw.len()).is_err()
            || max_total <= LZ4_SIZE_PREFIX
            || raw.len() <= max_total
        {
            return None;
        }
        let mut compressed = lz4_flex::block::compress_prepend_size(raw);
        if compressed.len() <= max_total {
            compressed.shrink_to_fit();
            Some(compressed)
        } else {
            None
        }
    }

    fn compress(mut raw: Vec<u8>) -> Self {
        if let Some(max_total) = raw.len().checked_sub(1) {
            if let Some(compressed) = Self::compress_to_fit(&raw, max_total) {
                return Self::Lz4(compressed);
            }
        }
        raw.shrink_to_fit();
        Self::Raw(raw)
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Raw(b) | Self::Lz4(b) => b,
        }
    }

    fn resident(&self) -> usize {
        CHUNK_HEAD.saturating_add(self.as_bytes().len())
    }

    fn decompress_into(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Raw(b) => {
                out.clear();
                out.try_reserve(b.len())
                    .map_err(|_| LimboError::OutOfMemory)?;
                out.extend_from_slice(b);
                Ok(())
            }
            Self::Lz4(b) => {
                let raw_len = validate_lz4_chunk(b)?;
                let compressed = b
                    .get(LZ4_SIZE_PREFIX..)
                    .ok_or_else(|| corrupt("truncated lz4 payload"))?;
                out.clear();
                out.try_reserve(raw_len)
                    .map_err(|_| LimboError::OutOfMemory)?;
                out.resize(raw_len, 0);
                let n = lz4_flex::block::decompress_into(compressed, out)
                    .map_err(|_| corrupt("invalid lz4 block"))?;
                if n != raw_len {
                    return Err(corrupt("lz4 decoded length mismatch"));
                }
                Ok(())
            }
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Raw(b) => {
                out.push(0);
                push_leb(out, b.len());
                out.extend_from_slice(b);
            }
            Self::Lz4(b) => {
                out.push(1);
                push_leb(out, b.len());
                out.extend_from_slice(b);
            }
        }
    }

    fn parse<'a>(bytes: &'a [u8], at: &mut usize, is_column_chunk: bool) -> Result<(u8, &'a [u8])> {
        let tag = *take(bytes, at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing chunk encoding tag"))?;
        let len = read_leb(bytes, at)?;
        let data = take(bytes, at, len)?;
        match tag {
            0 => validate_raw_chunk(data, is_column_chunk)?,
            1 => {
                validate_lz4_chunk(data)?;
            }
            _ => return Err(corrupt("unknown chunk encoding tag")),
        }
        Ok((tag, data))
    }

    fn from_parsed(tag: u8, data: &[u8]) -> Result<Self> {
        match tag {
            0 => Ok(Self::Raw(data.to_vec())),
            1 => Ok(Self::Lz4(data.to_vec())),
            _ => Err(corrupt("unknown chunk encoding tag")),
        }
    }
}

fn validate_column_chunk_bytes(data: &[u8]) -> Result<()> {
    let mut p = 0usize;
    let st_len = read_leb(data, &mut p)?;
    if st_len == 0 {
        return Err(corrupt("empty column chunk serial types"));
    }
    let st_end = p
        .checked_add(st_len)
        .ok_or_else(|| corrupt("column chunk serial types overflow"))?;
    let mut hdr = data
        .get(p..st_end)
        .ok_or_else(|| corrupt("column chunk serial types past end"))?;
    let mut body = data
        .get(st_end..)
        .ok_or_else(|| corrupt("column chunk values past end"))?;
    while !hdr.is_empty() {
        let (st, len) = read_varint(hdr)?;
        if !SerialType::u64_is_valid_serial_type(st) {
            return Err(corrupt("reserved serial type in column chunk"));
        }
        let val_len =
            serial_type_size(st).ok_or_else(|| corrupt("invalid serial type in column chunk"))?;
        let val = body
            .get(..val_len)
            .ok_or_else(|| corrupt("column chunk value past end"))?;
        if st >= 13 && st & 1 == 1 && crate::types::validate_utf8(val).is_none() {
            return Err(corrupt("TEXT value contains invalid UTF-8"));
        }
        hdr = hdr
            .get(len..)
            .ok_or_else(|| corrupt("column chunk header past end"))?;
        body = body
            .get(val_len..)
            .ok_or_else(|| corrupt("column chunk value past end"))?;
    }
    if !body.is_empty() {
        return Err(corrupt("column chunk has trailing unconsumed value bytes"));
    }
    Ok(())
}

fn validate_raw_chunk(data: &[u8], is_column_chunk: bool) -> Result<()> {
    if data.is_empty() {
        return Err(corrupt("empty chunk payload"));
    }
    if is_column_chunk {
        validate_column_chunk_bytes(data)?;
    }
    Ok(())
}

fn read_lz4_ext_len(compressed: &[u8], at: &mut usize, base: usize, what: &str) -> Result<usize> {
    let mut len = base;
    loop {
        let &extra = compressed.get(*at).ok_or_else(|| corrupt(what))?;
        *at = at
            .checked_add(1)
            .ok_or_else(|| corrupt("lz4 offset overflow"))?;
        len = len
            .checked_add(usize::from(extra))
            .ok_or_else(|| corrupt("lz4 length overflow"))?;
        if extra != u8::MAX {
            return Ok(len);
        }
    }
}

/// Validates a size-prepended LZ4 block in `O(data.len())` with zero heap allocation, returning
/// its verified uncompressed length. Rejects truncated headers/payloads, bogus uncompressed
/// lengths, invalid back-reference offsets, dangling matches, and decoded-size mismatches before
/// any allocation.
fn validate_lz4_chunk(data: &[u8]) -> Result<usize> {
    let prefix = data
        .get(..LZ4_SIZE_PREFIX)
        .ok_or_else(|| corrupt("truncated lz4 size header"))?;
    let prefix_arr: [u8; 4] = prefix
        .try_into()
        .map_err(|_| corrupt("truncated lz4 size header"))?;
    let raw_len = usize::try_from(u32::from_le_bytes(prefix_arr))
        .map_err(|_| corrupt("lz4 uncompressed size exceeds address space"))?;
    let compressed = data
        .get(LZ4_SIZE_PREFIX..)
        .ok_or_else(|| corrupt("truncated lz4 payload"))?;
    if raw_len <= data.len() {
        return Err(corrupt("lz4 uncompressed size not larger than compressed"));
    }
    // LZ4 Block Format Specification: each extra match-length byte adds at most `u8::MAX` (255)
    // output bytes, so no valid LZ4 block can expand beyond `compressed.len() * u8::MAX`.
    let max_possible = compressed.len().saturating_mul(usize::from(u8::MAX));
    if raw_len > max_possible {
        return Err(corrupt("lz4 uncompressed size exceeds format bound"));
    }
    let mut at = 0usize;
    let mut out_pos = 0usize;
    let mut ended_on_literals = false;
    while let Some(&token) = compressed.get(at) {
        at = at
            .checked_add(1)
            .ok_or_else(|| corrupt("lz4 offset overflow"))?;
        let lit_nibble = usize::from(token.checked_shr(4).unwrap_or(0));
        let lit_len = if lit_nibble == LZ4_NIBBLE_MAX {
            read_lz4_ext_len(
                compressed,
                &mut at,
                lit_nibble,
                "truncated lz4 literal length",
            )?
        } else {
            lit_nibble
        };
        let lit_end = at
            .checked_add(lit_len)
            .ok_or_else(|| corrupt("lz4 literal range overflow"))?;
        if lit_end > compressed.len() {
            return Err(corrupt("truncated lz4 literals"));
        }
        at = lit_end;
        out_pos = out_pos
            .checked_add(lit_len)
            .ok_or_else(|| corrupt("lz4 output length overflow"))?;
        if out_pos > raw_len {
            return Err(corrupt("lz4 output exceeds declared size"));
        }
        if at == compressed.len() {
            ended_on_literals = true;
            break;
        }
        let off_end = at
            .checked_add(LZ4_MATCH_OFFSET_BYTES)
            .ok_or_else(|| corrupt("lz4 offset overflow"))?;
        let off_slice = compressed
            .get(at..off_end)
            .ok_or_else(|| corrupt("truncated lz4 match offset"))?;
        let off_arr: [u8; 2] = off_slice
            .try_into()
            .map_err(|_| corrupt("truncated lz4 match offset"))?;
        at = off_end;
        let offset = usize::from(u16::from_le_bytes(off_arr));
        if offset == 0 || offset > out_pos {
            return Err(corrupt("invalid lz4 match offset"));
        }
        let match_nibble = usize::from(token & 0x0f);
        let base_match = match_nibble
            .checked_add(LZ4_MIN_MATCH)
            .ok_or_else(|| corrupt("lz4 match length overflow"))?;
        let match_len = if match_nibble == LZ4_NIBBLE_MAX {
            read_lz4_ext_len(
                compressed,
                &mut at,
                base_match,
                "truncated lz4 match length",
            )?
        } else {
            base_match
        };
        out_pos = out_pos
            .checked_add(match_len)
            .ok_or_else(|| corrupt("lz4 output length overflow"))?;
        if out_pos > raw_len {
            return Err(corrupt("lz4 output exceeds declared size"));
        }
        if at >= compressed.len() {
            return Err(corrupt("lz4 block ended after match"));
        }
    }
    if !ended_on_literals || out_pos != raw_len {
        return Err(corrupt("lz4 decoded length mismatch"));
    }
    Ok(raw_len)
}

/// One column's compressed chunk sequence inside a column-major [`Packed`] block.
struct ColumnStream {
    chunks: Vec<Chunk>,
}

/// Overhead of one [`ColumnStream`] slot inside `Vec<ColumnStream>`.
const COLUMN_HEAD: usize = std::mem::size_of::<ColumnStream>();

impl ColumnStream {
    fn resident(&self) -> usize {
        self.chunks
            .iter()
            .fold(COLUMN_HEAD, |n, c| n.saturating_add(c.resident()))
    }
}

/// How a [`Packed`] block stores its row values.
enum Payload {
    /// Row-major LEB128 length-prefixed opaque payloads (legacy v1 blocks and non-record KV rows).
    Opaque(Vec<u8>),
    /// Column-major streams for canonical SQLite records: each column independently LZ4-compressed
    /// when smaller than raw, plus an optional arity stream when rows vary in column count.
    Columnar {
        columns: Vec<ColumnStream>,
        arities: Option<Vec<Chunk>>,
    },
}

/// Minimal SQLite record header size (`calc_header_size`) for `serial_types_bytes` of serial type
/// varints (SQLite File Format §2.1). Fixed-point converges in at most two steps because adding at
/// most one varint byte (<= 8) can cross at most one 7-bit SQLite varint length boundary.
fn calc_record_header_size(serial_types_bytes: usize) -> Result<usize> {
    let min_header = serial_types_bytes
        .checked_add(1)
        .ok_or(LimboError::IntegerOverflow)?;
    let first = serial_types_bytes
        .checked_add(varint_len(as_u64(min_header)))
        .ok_or(LimboError::IntegerOverflow)?;
    let header = serial_types_bytes
        .checked_add(varint_len(as_u64(first)))
        .ok_or(LimboError::IntegerOverflow)?;
    let check = serial_types_bytes
        .checked_add(varint_len(as_u64(header)))
        .ok_or(LimboError::IntegerOverflow)?;
    if check != header {
        return Err(corrupt("record header size did not converge"));
    }
    Ok(header)
}

/// Byte size of a SQLite record value for serial type `st`, or `None` for invalid/reserved types.
fn serial_type_size(st: u64) -> Option<usize> {
    match st {
        0 | 8 | 9 => Some(0),
        1 => Some(1),
        2 => Some(2),
        3 => Some(3),
        4 => Some(4),
        5 => Some(6),
        6 | 7 => Some(8),
        10 | 11 => None,
        n => {
            let payload = n.checked_sub(12)?.checked_div(2)?;
            usize::try_from(payload).ok()
        }
    }
}

fn push_sqlite_varint(out: &mut Vec<u8>, value: u64) {
    let mut buf = [0u8; 9];
    let n = write_varint(&mut buf, value);
    if let Some(slice) = buf.get(..n) {
        out.extend_from_slice(slice);
    }
}

/// Returns `Some(column_count)` iff `row` is a canonical SQLite binary record whose header size,
/// serial-type varints, value payload lengths, and UTF-8 `TEXT` payloads are valid and exact
/// (guaranteeing exact byte-for-byte reconstruction and matching [`scan::Records`] decoding).
fn validate_canonical_record(row: &[u8]) -> Option<usize> {
    let (header_u64, hv_len) = read_varint(row).ok()?;
    if hv_len != varint_len(header_u64) {
        return None;
    }
    let header_size = usize::try_from(header_u64).ok()?;
    if hv_len > header_size || header_size > row.len() {
        return None;
    }
    let st_bytes_len = header_size.checked_sub(hv_len)?;
    if calc_record_header_size(st_bytes_len).ok()? != header_size {
        return None;
    }
    let mut hdr = row.get(hv_len..header_size)?;
    let mut body = row.get(header_size..)?;
    let mut cols = 0usize;
    while !hdr.is_empty() {
        let (st, st_len) = read_varint(hdr).ok()?;
        if st_len != varint_len(st) || !SerialType::u64_is_valid_serial_type(st) {
            return None;
        }
        let val_len = serial_type_size(st)?;
        let val = body.get(..val_len)?;
        if st >= 13 && st & 1 == 1 && crate::types::validate_utf8(val).is_none() {
            return None;
        }
        body = body.get(val_len..)?;
        hdr = hdr.get(st_len..)?;
        cols = cols.checked_add(1)?;
    }
    if body.is_empty() {
        Some(cols)
    } else {
        None
    }
}

/// Walks every `(col_idx, serial_type, st_varint_len, value_bytes)` of a row already validated by
/// [`validate_canonical_record`].
fn for_each_canonical_field<'a>(row: &'a [u8], mut f: impl FnMut(usize, u64, usize, &'a [u8])) {
    let Ok((header_u64, hv_len)) = read_varint(row) else {
        return;
    };
    let Ok(header_size) = usize::try_from(header_u64) else {
        return;
    };
    let (Some(mut hdr), Some(mut body)) = (row.get(hv_len..header_size), row.get(header_size..))
    else {
        return;
    };
    let mut c = 0usize;
    while !hdr.is_empty() {
        let Ok((st, st_len)) = read_varint(hdr) else {
            return;
        };
        let Some(val_len) = serial_type_size(st) else {
            return;
        };
        let (Some(val), Some(next_body), Some(next_hdr)) =
            (body.get(..val_len), body.get(val_len..), hdr.get(st_len..))
        else {
            return;
        };
        f(c, st, st_len, val);
        hdr = next_hdr;
        body = next_body;
        c = c.saturating_add(1);
    }
}

fn decode_column_value<'a>(st: u64, raw: &'a [u8]) -> Result<ColumnValue<'a>> {
    match st {
        0 => Ok(ColumnValue::Null),
        8 => Ok(ColumnValue::Int(0)),
        9 => Ok(ColumnValue::Int(1)),
        1 => {
            let b = *raw.first().ok_or_else(|| corrupt("short i8 value"))?;
            Ok(ColumnValue::Int(i64::from(i8::from_be_bytes([b]))))
        }
        2 => {
            let arr: [u8; 2] = raw.try_into().map_err(|_| corrupt("short i16 value"))?;
            Ok(ColumnValue::Int(i64::from(i16::from_be_bytes(arr))))
        }
        3 => {
            let [b0, b1, b2]: [u8; 3] = raw.try_into().map_err(|_| corrupt("short i24 value"))?;
            let sign = if b0 & 0x80 != 0 { 0xff } else { 0x00 };
            Ok(ColumnValue::Int(i64::from(i32::from_be_bytes([
                sign, b0, b1, b2,
            ]))))
        }
        4 => {
            let arr: [u8; 4] = raw.try_into().map_err(|_| corrupt("short i32 value"))?;
            Ok(ColumnValue::Int(i64::from(i32::from_be_bytes(arr))))
        }
        5 => {
            let [b0, b1, b2, b3, b4, b5]: [u8; 6] =
                raw.try_into().map_err(|_| corrupt("short i48 value"))?;
            let sign = if b0 & 0x80 != 0 { 0xff } else { 0x00 };
            Ok(ColumnValue::Int(i64::from_be_bytes([
                sign, sign, b0, b1, b2, b3, b4, b5,
            ])))
        }
        6 => {
            let arr: [u8; 8] = raw.try_into().map_err(|_| corrupt("short i64 value"))?;
            Ok(ColumnValue::Int(i64::from_be_bytes(arr)))
        }
        7 => {
            let arr: [u8; 8] = raw.try_into().map_err(|_| corrupt("short f64 value"))?;
            let f = f64::from_be_bytes(arr);
            if f.is_nan() {
                Ok(ColumnValue::Null)
            } else {
                Ok(ColumnValue::Real(f))
            }
        }
        10 | 11 => Err(corrupt("reserved serial type")),
        n if n & 1 == 0 => Ok(ColumnValue::Blob(raw)),
        _ => {
            if crate::types::validate_utf8(raw).is_none() {
                return Err(corrupt("TEXT value contains invalid UTF-8"));
            }
            Ok(ColumnValue::Text(raw))
        }
    }
}

/// One restart's bytes in [`Packed::restarts`].
const RESTART: usize = std::mem::size_of::<(usize, usize)>();

/// Whether the key entry starting at `at` is a restart, the last one having started at `last`.
fn is_restart(last: Option<usize>, at: usize) -> bool {
    last.is_none_or(|r| at.saturating_sub(r) >= PAGE_SIZE)
}

/// The bytes the two leading keys share.
fn common(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// A key column's front-coding as its keys come, in order.
#[derive(Default)]
struct Coding {
    first: Vec<u8>,
    /// The key before the next, whole: the last once all are in.
    prev: Vec<u8>,
    /// The column's bytes so far: where the next entry starts.
    at: usize,
    /// Where the last restart's entry starts.
    last: Option<usize>,
    n: usize,
}

impl Coding {
    /// Key `k`'s entry next: the bytes it shares with the key before (none at a restart), the
    /// rest, and where the entry starts if it is a restart.
    fn entry<'a>(&self, k: &'a [u8]) -> (usize, &'a [u8], Option<usize>) {
        let restart = is_restart(self.last, self.at);
        let shared = if restart { 0 } else { common(&self.prev, k) };
        let rest = k.get(shared..).unwrap_or(&[]);
        (shared, rest, if restart { Some(self.at) } else { None })
    }

    /// The bytes key `k`'s entry takes: its lengths, its rest and its restart's slot if any.
    fn entry_bytes(&self, k: &[u8]) -> usize {
        let (shared, rest, restart) = self.entry(k);
        leb_len(shared)
            .saturating_add(leb_len(rest.len()))
            .saturating_add(rest.len())
            .saturating_add(if restart.is_some() { RESTART } else { 0 })
    }

    /// Key `k` written next.
    fn advance(&mut self, k: &[u8]) {
        let (shared, rest, restart) = self.entry(k);
        if restart.is_some() {
            self.last = Some(self.at);
        }
        self.at = self
            .at
            .saturating_add(leb_len(shared))
            .saturating_add(leb_len(rest.len()))
            .saturating_add(rest.len());
        if self.n == 0 {
            self.first = k.to_vec();
        }
        self.prev.clear();
        self.prev.extend_from_slice(k);
        self.n = self.n.saturating_add(1);
    }
}

/// Incremental builder for one column's chunked stream inside [`PackedMaking`].
#[derive(Default)]
struct ColumnBuilder {
    chunks: Vec<Chunk>,
    st_buf: Vec<u8>,
    val_buf: Vec<u8>,
    st_len: usize,
    val_len: usize,
    staged_rows: usize,
}

fn column_adds_row(st_len: usize, val_len: usize, st_add: usize, val_add: usize) -> usize {
    let prev = st_len.saturating_add(val_len);
    let new_st = st_len.saturating_add(st_add);
    let new_val = val_len.saturating_add(val_add);
    let flush_meta = if prev < LZ4_WINDOW && new_st.saturating_add(new_val) >= LZ4_WINDOW {
        CHUNK_HEAD.saturating_add(leb_len(new_st))
    } else {
        0
    };
    st_add.saturating_add(val_add).saturating_add(flush_meta)
}

fn column_adds_new(backfill_nulls: usize, st_add: usize, val_add: usize) -> usize {
    let new_st = backfill_nulls.saturating_add(st_add);
    let flush_meta = if new_st.saturating_add(val_add) >= LZ4_WINDOW {
        CHUNK_HEAD.saturating_add(leb_len(new_st))
    } else {
        0
    };
    COLUMN_HEAD
        .saturating_add(new_st)
        .saturating_add(val_add)
        .saturating_add(flush_meta)
}

fn arity_adds_bytes(staged_len: usize, add: usize) -> usize {
    let next = staged_len.saturating_add(add);
    let flush_meta = if staged_len < LZ4_WINDOW && next >= LZ4_WINDOW {
        CHUNK_HEAD
    } else {
        0
    };
    add.saturating_add(flush_meta)
}

/// Computes the exact payload byte delta for pushing a canonical SQLite record of `k` columns
/// into columnar state (shared by [`PackedMaking`] and [`PackedSizer`]).
fn columnar_adds<C>(
    n: usize,
    columns: &[C],
    lens: impl Fn(&C) -> (usize, usize),
    uniform_arity: Option<usize>,
    arity_staged: usize,
    row: &[u8],
    k: usize,
) -> usize {
    let mut add = 0usize;
    for_each_canonical_field(row, |c, _st, st_len, val| {
        let delta = match columns.get(c) {
            Some(col) => {
                let (cur_st, cur_val) = lens(col);
                column_adds_row(cur_st, cur_val, st_len, val.len())
            }
            None => column_adds_new(n, st_len, val.len()),
        };
        add = add.saturating_add(delta);
    });
    // Existing columns past `k` receive a 1-byte NULL serial type (`0x00`).
    for col in columns.get(k..).unwrap_or(&[]) {
        let (cur_st, cur_val) = lens(col);
        add = add.saturating_add(column_adds_row(cur_st, cur_val, 1, 0));
    }
    if n > 0 {
        match uniform_arity {
            Some(u) if u != k => {
                let arity_bytes = n.saturating_mul(leb_len(u)).saturating_add(leb_len(k));
                add = add
                    .saturating_add(VEC_HEAD)
                    .saturating_add(arity_adds_bytes(arity_staged, arity_bytes));
            }
            Some(_) => {}
            None => {
                add = add.saturating_add(arity_adds_bytes(arity_staged, leb_len(k)));
            }
        }
    }
    add
}

impl ColumnBuilder {
    fn window_lens(&self) -> (usize, usize) {
        (self.st_len, self.val_len)
    }

    fn push_value(&mut self, st: u64, st_len: usize, val: &[u8]) {
        let next_st = self.st_len.saturating_add(st_len);
        let next_val = self.val_len.saturating_add(val.len());
        if next_st.saturating_add(next_val) >= LZ4_WINDOW {
            self.st_buf.reserve_exact(st_len);
            self.val_buf.reserve_exact(val.len());
        }
        push_sqlite_varint(&mut self.st_buf, st);
        self.val_buf.extend_from_slice(val);
        self.st_len = next_st;
        self.val_len = next_val;
        self.staged_rows = self.staged_rows.saturating_add(1);
    }

    fn push_nulls(&mut self, count: usize) {
        if count > 0 {
            let next_st = self.st_len.saturating_add(count);
            if next_st.saturating_add(self.val_len) >= LZ4_WINDOW {
                self.st_buf.reserve_exact(count);
            }
            self.st_buf
                .resize(self.st_buf.len().saturating_add(count), 0);
            self.st_len = next_st;
            self.staged_rows = self.staged_rows.saturating_add(count);
        }
    }

    fn pass_row(&mut self, st_add: usize, val_add: usize) {
        self.st_len = self.st_len.saturating_add(st_add);
        self.val_len = self.val_len.saturating_add(val_add);
        self.staged_rows = self.staged_rows.saturating_add(1);
        if self.st_len.saturating_add(self.val_len) >= LZ4_WINDOW {
            self.st_len = 0;
            self.val_len = 0;
            self.staged_rows = 0;
        }
    }

    fn pass_new(backfill_nulls: usize, st_add: usize, val_add: usize) -> Self {
        let mut c = Self::default();
        let new_st = backfill_nulls.saturating_add(st_add);
        if new_st.saturating_add(val_add) < LZ4_WINDOW {
            c.st_len = new_st;
            c.val_len = val_add;
            c.staged_rows = backfill_nulls.saturating_add(1);
        }
        c
    }

    fn is_full(&self) -> bool {
        self.staged_rows > 0 && self.st_len.saturating_add(self.val_len) >= LZ4_WINDOW
    }

    /// Consumes both staging buffers into one contiguous `[leb(st_len), st_buf, val_buf]` chunk
    /// in place so flushing never retains uncharged staging capacity or allocates a duplicate copy.
    fn take_raw(&mut self) -> Vec<u8> {
        let mut st = std::mem::take(&mut self.st_buf);
        let mut val = std::mem::take(&mut self.val_buf);
        self.st_len = 0;
        self.val_len = 0;
        self.staged_rows = 0;
        let st_len = st.len();
        let leb = leb_len(st_len);
        if val.len() >= st_len {
            let prefix_len = leb.saturating_add(st_len);
            val.reserve_exact(prefix_len);
            push_leb(&mut val, st_len);
            val.extend_from_slice(&st);
            drop(st);
            val.rotate_right(prefix_len);
            val
        } else {
            st.reserve_exact(leb.saturating_add(val.len()));
            push_leb(&mut st, st_len);
            st.rotate_right(leb);
            st.extend_from_slice(&val);
            drop(val);
            st
        }
    }

    fn finish_chunk(&mut self) -> Chunk {
        Chunk::compress(self.take_raw())
    }

    fn restore_staging_from_raw(&mut self, mut raw: Vec<u8>, saved_rows: usize) {
        let mut at = 0usize;
        if let Ok(st_len) = read_leb(&raw, &mut at) {
            if let Some(val_start) = at.checked_add(st_len) {
                if val_start <= raw.len() {
                    let val = raw.split_off(val_start);
                    raw.drain(..at);
                    raw.shrink_to_fit();
                    self.st_len = raw.len();
                    self.val_len = val.len();
                    self.st_buf = raw;
                    self.val_buf = val;
                    self.staged_rows = saved_rows;
                }
            }
        }
    }

    fn flush_full(&mut self) -> usize {
        if !self.is_full() {
            return 0;
        }
        let staged_granted = self
            .st_len
            .saturating_add(self.val_len)
            .saturating_add(CHUNK_HEAD)
            .saturating_add(leb_len(self.st_len));
        let chunk = self.finish_chunk();
        let after = chunk.resident();
        self.chunks.push(chunk);
        staged_granted.saturating_sub(after)
    }

    fn compact(&mut self) -> usize {
        if self.staged_rows == 0 {
            return 0;
        }
        let staged_granted = self.st_len.saturating_add(self.val_len);
        let Some(max_chunk_bytes) = staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1)) else {
            return 0;
        };
        if max_chunk_bytes <= LZ4_SIZE_PREFIX {
            return 0;
        }
        let saved_rows = self.staged_rows;
        let raw = self.take_raw();
        let max_total = max_chunk_bytes.min(raw.len().saturating_sub(1));
        if let Some(compressed) = Chunk::compress_to_fit(&raw, max_total) {
            drop(raw);
            let chunk = Chunk::Lz4(compressed);
            let after = chunk.resident();
            self.chunks.push(chunk);
            return staged_granted.saturating_sub(after);
        }
        self.restore_staging_from_raw(raw, saved_rows);
        0
    }

    fn ends(&self) -> usize {
        if self.staged_rows > 0 {
            CHUNK_HEAD.saturating_add(leb_len(self.st_len))
        } else {
            0
        }
    }

    fn done(mut self) -> ColumnStream {
        if self.staged_rows > 0 {
            let chunk = self.finish_chunk();
            self.chunks.push(chunk);
        }
        self.chunks.shrink_to_fit();
        ColumnStream {
            chunks: self.chunks,
        }
    }

    #[cfg(test)]
    fn staging_capacity(&self) -> usize {
        self.st_buf
            .capacity()
            .saturating_add(self.val_buf.capacity())
    }
}

/// Incremental builder for the optional variable-arity LEB128 stream.
#[derive(Default)]
struct ArityBuilder {
    chunks: Vec<Chunk>,
    buf: Vec<u8>,
    staged_len: usize,
}

impl ArityBuilder {
    fn push_value(&mut self, arity: usize) {
        let len = leb_len(arity);
        let next = self.staged_len.saturating_add(len);
        if next >= LZ4_WINDOW {
            self.buf.reserve_exact(len);
        }
        push_leb(&mut self.buf, arity);
        self.staged_len = next;
    }

    fn pass_bytes(&mut self, add: usize) {
        self.staged_len = self.staged_len.saturating_add(add);
        if self.staged_len >= LZ4_WINDOW {
            self.staged_len = 0;
        }
    }

    fn is_full(&self) -> bool {
        self.staged_len >= LZ4_WINDOW
    }

    fn finish_chunk(&mut self) -> Chunk {
        let raw = std::mem::take(&mut self.buf);
        self.staged_len = 0;
        Chunk::compress(raw)
    }

    fn flush_full(&mut self) -> usize {
        if !self.is_full() {
            return 0;
        }
        let staged_granted = self.staged_len.saturating_add(CHUNK_HEAD);
        let chunk = self.finish_chunk();
        let after = chunk.resident();
        self.chunks.push(chunk);
        staged_granted.saturating_sub(after)
    }

    fn compact(&mut self) -> usize {
        if self.staged_len == 0 {
            return 0;
        }
        let staged_granted = self.staged_len;
        let Some(max_chunk_bytes) = staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1)) else {
            return 0;
        };
        let max_total = max_chunk_bytes.min(self.buf.len().saturating_sub(1));
        let Some(compressed) = Chunk::compress_to_fit(&self.buf, max_total) else {
            return 0;
        };
        self.buf = Vec::new();
        self.staged_len = 0;
        let chunk = Chunk::Lz4(compressed);
        let after = chunk.resident();
        self.chunks.push(chunk);
        staged_granted.saturating_sub(after)
    }

    fn ends(&self) -> usize {
        if self.staged_len > 0 {
            CHUNK_HEAD
        } else {
            0
        }
    }

    fn done(mut self) -> Vec<Chunk> {
        if self.staged_len > 0 {
            let chunk = self.finish_chunk();
            self.chunks.push(chunk);
        }
        self.chunks.shrink_to_fit();
        self.chunks
    }
}

/// Active build state for [`PackedMaking`]'s value payload.
enum MakingPayload {
    /// Column-major mode while every pushed row is a canonical SQLite record.
    Columnar {
        columns: Vec<ColumnBuilder>,
        /// Common arity of all rows pushed so far, or `None` once arity varied.
        uniform_arity: Option<usize>,
        arities: ArityBuilder,
        /// Equivalent row-major LEB128-prefixed byte length of rows pushed so far (used only if
        /// a subsequent non-canonical row forces a fallback to [`MakingPayload::Opaque`]).
        opaque_equiv: usize,
        /// Exact bytes currently granted for this columnar payload (excluding keys/restarts/ends).
        payload_granted: usize,
    },
    /// Row-major opaque mode (at least one pushed row was not a canonical SQLite record).
    Opaque { values: Vec<u8> },
}

impl Default for MakingPayload {
    fn default() -> Self {
        Self::Columnar {
            columns: Vec::new(),
            uniform_arity: None,
            arities: ArityBuilder::default(),
            opaque_equiv: 0,
            payload_granted: 0,
        }
    }
}

/// A [`Packed`] block made a row at a time.
#[derive(Default)]
pub struct PackedMaking {
    keys: Vec<u8>,
    payload: MakingPayload,
    restarts: Vec<(usize, usize)>,
    coding: Coding,
    /// Deferred error from an in-flight fallback transition, surfaced by [`Making::done`].
    error: Option<LimboError>,
}

impl PackedMaking {
    #[cfg(test)]
    fn staging_capacity(&self) -> usize {
        match &self.payload {
            MakingPayload::Columnar {
                columns, arities, ..
            } => columns.iter().fold(arities.buf.capacity(), |n, c| {
                n.saturating_add(c.staging_capacity())
            }),
            MakingPayload::Opaque { values } => values.capacity(),
        }
    }

    fn columnar_adds(
        n: usize,
        columns: &[ColumnBuilder],
        uniform_arity: Option<usize>,
        arities: &ArityBuilder,
        row: &[u8],
        k: usize,
    ) -> usize {
        columnar_adds(
            n,
            columns,
            ColumnBuilder::window_lens,
            uniform_arity,
            arities.staged_len,
            row,
            k,
        )
    }
}

impl Making<Packed> for PackedMaking {
    fn adds(&self, key: &[u8], row: &[u8]) -> usize {
        let key_bytes = self.coding.entry_bytes(key);
        let row_opaque = leb_len(row.len()).saturating_add(row.len());
        match &self.payload {
            MakingPayload::Opaque { .. } => key_bytes.saturating_add(row_opaque),
            MakingPayload::Columnar {
                columns,
                uniform_arity,
                arities,
                opaque_equiv,
                payload_granted,
            } => match validate_canonical_record(row) {
                Some(k) => key_bytes.saturating_add(Self::columnar_adds(
                    self.coding.n,
                    columns,
                    *uniform_arity,
                    arities,
                    row,
                    k,
                )),
                None => {
                    let target = opaque_equiv.saturating_add(row_opaque);
                    let extra = target.saturating_sub(*payload_granted);
                    key_bytes.saturating_add(extra)
                }
            },
        }
    }

    fn push(&mut self, key: &[u8], row: &[u8]) {
        let (shared, rest, restart) = self.coding.entry(key);
        if let Some(at) = restart {
            self.restarts.push((at, self.coding.n));
        }
        push_leb(&mut self.keys, shared);
        push_leb(&mut self.keys, rest.len());
        self.keys.extend_from_slice(rest);
        let n = self.coding.n;
        let row_opaque = leb_len(row.len()).saturating_add(row.len());
        let fallback_to_opaque = match &mut self.payload {
            MakingPayload::Opaque { values } => {
                push_leb(values, row.len());
                values.extend_from_slice(row);
                false
            }
            MakingPayload::Columnar {
                columns,
                uniform_arity,
                arities,
                opaque_equiv,
                payload_granted,
            } => match validate_canonical_record(row) {
                Some(k) => {
                    let add = Self::columnar_adds(n, columns, *uniform_arity, arities, row, k);
                    *payload_granted = payload_granted.saturating_add(add);
                    *opaque_equiv = opaque_equiv.saturating_add(row_opaque);
                    while columns.len() < k {
                        let mut col = ColumnBuilder::default();
                        col.push_nulls(n);
                        columns.push(col);
                    }
                    for_each_canonical_field(row, |c, st, st_len, val| {
                        if let Some(col) = columns.get_mut(c) {
                            col.push_value(st, st_len, val);
                        }
                    });
                    for col in columns.get_mut(k..).unwrap_or(&mut []) {
                        col.push_nulls(1);
                    }
                    if n == 0 {
                        *uniform_arity = Some(k);
                    } else {
                        match *uniform_arity {
                            Some(u) if u != k => {
                                *uniform_arity = None;
                                for _ in 0..n {
                                    arities.push_value(u);
                                }
                                arities.push_value(k);
                            }
                            Some(_) => {}
                            None => {
                                arities.push_value(k);
                            }
                        }
                    }
                    false
                }
                None => true,
            },
        };
        if fallback_to_opaque {
            let prev = std::mem::replace(
                &mut self.payload,
                MakingPayload::Opaque { values: Vec::new() },
            );
            let mut values = Vec::new();
            if let MakingPayload::Columnar {
                columns,
                uniform_arity,
                arities,
                opaque_equiv,
                ..
            } = prev
            {
                if n > 0 {
                    values.reserve(opaque_equiv.saturating_add(row_opaque));
                    let cols: Vec<ColumnStream> =
                        columns.into_iter().map(ColumnBuilder::done).collect();
                    let arity_chunks = uniform_arity.is_none().then(|| arities.done());
                    if let Err(err) = reconstruct_columnar_into_opaque(
                        n,
                        &cols,
                        arity_chunks.as_deref(),
                        &mut values,
                    ) {
                        self.error.get_or_insert(err);
                    }
                }
            }
            push_leb(&mut values, row.len());
            values.extend_from_slice(row);
            self.payload = MakingPayload::Opaque { values };
        }
        self.coding.advance(key);
    }

    fn flush_full(&mut self) -> usize {
        let MakingPayload::Columnar {
            columns,
            arities,
            payload_granted,
            ..
        } = &mut self.payload
        else {
            return 0;
        };
        let mut saved = 0usize;
        for col in columns {
            saved = saved.saturating_add(col.flush_full());
        }
        saved = saved.saturating_add(arities.flush_full());
        *payload_granted = payload_granted.saturating_sub(saved);
        saved
    }

    fn compact(&mut self) -> usize {
        let MakingPayload::Columnar {
            columns,
            arities,
            payload_granted,
            ..
        } = &mut self.payload
        else {
            return 0;
        };
        let mut saved = 0usize;
        for col in columns {
            saved = saved.saturating_add(col.compact());
        }
        saved = saved.saturating_add(arities.compact());
        *payload_granted = payload_granted.saturating_sub(saved);
        saved
    }

    fn pass(&mut self, key: &[u8], row: &[u8]) {
        let n = self.coding.n;
        let row_opaque = leb_len(row.len()).saturating_add(row.len());
        let to_opaque = match &mut self.payload {
            MakingPayload::Opaque { .. } => false,
            MakingPayload::Columnar {
                columns,
                uniform_arity,
                arities,
                opaque_equiv,
                payload_granted,
            } => match validate_canonical_record(row) {
                Some(k) => {
                    let add = Self::columnar_adds(n, columns, *uniform_arity, arities, row, k);
                    *payload_granted = payload_granted.saturating_add(add);
                    *opaque_equiv = opaque_equiv.saturating_add(row_opaque);
                    let had = columns.len();
                    for_each_canonical_field(row, |c, _st, st_len, val| {
                        if let Some(col) = columns.get_mut(c) {
                            col.pass_row(st_len, val.len());
                        } else {
                            columns.push(ColumnBuilder::pass_new(n, st_len, val.len()));
                        }
                    });
                    for col in columns.get_mut(k..had).unwrap_or(&mut []) {
                        col.pass_row(1, 0);
                    }
                    if n == 0 {
                        *uniform_arity = Some(k);
                    } else {
                        match *uniform_arity {
                            Some(u) if u != k => {
                                *uniform_arity = None;
                                let arity_bytes =
                                    n.saturating_mul(leb_len(u)).saturating_add(leb_len(k));
                                arities.pass_bytes(arity_bytes);
                            }
                            Some(_) => {}
                            None => arities.pass_bytes(leb_len(k)),
                        }
                    }
                    false
                }
                None => true,
            },
        };
        if to_opaque {
            self.payload = MakingPayload::Opaque { values: Vec::new() };
        }
        self.coding.advance(key);
    }

    fn ends(&self) -> usize {
        let base = self
            .coding
            .first
            .len()
            .saturating_add(self.coding.prev.len())
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS));
        match &self.payload {
            MakingPayload::Opaque { .. } => base,
            MakingPayload::Columnar {
                columns, arities, ..
            } => {
                let cols_end = columns
                    .iter()
                    .fold(0usize, |n, c| n.saturating_add(c.ends()));
                base.saturating_add(cols_end).saturating_add(arities.ends())
            }
        }
    }

    fn len(&self) -> usize {
        self.coding.n
    }

    fn done(self) -> Result<Packed> {
        let Self {
            mut keys,
            payload,
            mut restarts,
            coding,
            error,
        } = self;
        if let Some(err) = error {
            return Err(err);
        }
        keys.shrink_to_fit();
        restarts.shrink_to_fit();
        let payload = match payload {
            MakingPayload::Opaque { mut values } => {
                values.shrink_to_fit();
                Payload::Opaque(values)
            }
            MakingPayload::Columnar {
                columns,
                uniform_arity,
                arities,
                ..
            } => {
                let mut cols: Vec<ColumnStream> =
                    columns.into_iter().map(ColumnBuilder::done).collect();
                cols.shrink_to_fit();
                let arity_chunks = if coding.n > 0 && uniform_arity.is_none() {
                    Some(arities.done())
                } else {
                    None
                };
                Payload::Columnar {
                    columns: cols,
                    arities: arity_chunks,
                }
            }
        };
        Ok(Packed::from_parts(
            keys,
            payload,
            coding.n,
            coding.first,
            coding.prev,
            restarts,
        ))
    }
}

/// The top-level `Vec`s a [`Packed`] holds: its key column, payload/column vector, first and last
/// keys, and restarts.
const PACKED_VECS: usize = 5;

/// Streaming cursor decoding one column chunk at a time without inflating the whole column.
struct ColumnCursor<'a> {
    chunks: &'a [Chunk],
    next_chunk: usize,
    buf: Vec<u8>,
    st_pos: usize,
    st_end: usize,
    val_pos: usize,
    #[cfg(test)]
    counter: Option<&'a std::sync::atomic::AtomicU64>,
}

impl<'a> ColumnCursor<'a> {
    fn new(
        stream: &'a ColumnStream,
        #[cfg(test)] counter: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            chunks: &stream.chunks,
            next_chunk: 0,
            buf: Vec::new(),
            st_pos: 0,
            st_end: 0,
            val_pos: 0,
            #[cfg(test)]
            counter,
        }
    }

    fn load_next_chunk(&mut self) -> Result<bool> {
        if self.val_pos != self.buf.len() {
            return Err(corrupt("column chunk has trailing unconsumed value bytes"));
        }
        let Some(chunk) = self.chunks.get(self.next_chunk) else {
            return Ok(false);
        };
        self.next_chunk = self
            .next_chunk
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        chunk.decompress_into(&mut self.buf)?;
        #[cfg(test)]
        if let Some(c) = self.counter {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let mut at = 0usize;
        let st_len = read_leb(&self.buf, &mut at)?;
        if st_len == 0 {
            return Err(corrupt("empty column chunk serial types"));
        }
        let st_end = at
            .checked_add(st_len)
            .ok_or_else(|| corrupt("column chunk serial types overflow"))?;
        if st_end > self.buf.len() {
            return Err(corrupt("column chunk serial types past end"));
        }
        self.st_pos = at;
        self.st_end = st_end;
        self.val_pos = st_end;
        Ok(true)
    }

    fn next_field(&mut self) -> Result<Option<(u64, &[u8])>> {
        if self.st_pos == self.st_end && !self.load_next_chunk()? {
            return Ok(None);
        }
        let hdr = self
            .buf
            .get(self.st_pos..self.st_end)
            .ok_or_else(|| corrupt("column chunk header past end"))?;
        let (st, st_len) = read_varint(hdr)?;
        if !SerialType::u64_is_valid_serial_type(st) {
            return Err(corrupt("reserved serial type in column chunk"));
        }
        self.st_pos = self
            .st_pos
            .checked_add(st_len)
            .ok_or_else(|| corrupt("column chunk header overflow"))?;
        let val_len =
            serial_type_size(st).ok_or_else(|| corrupt("invalid serial type in column chunk"))?;
        let val_end = self
            .val_pos
            .checked_add(val_len)
            .ok_or_else(|| corrupt("column chunk value overflow"))?;
        let val = self
            .buf
            .get(self.val_pos..val_end)
            .ok_or_else(|| corrupt("column chunk value past end"))?;
        if st >= 13 && st & 1 == 1 && crate::types::validate_utf8(val).is_none() {
            return Err(corrupt("TEXT value contains invalid UTF-8"));
        }
        self.val_pos = val_end;
        Ok(Some((st, val)))
    }

    fn finish_eof(&mut self) -> Result<()> {
        if self.st_pos != self.st_end
            || self.val_pos != self.buf.len()
            || self.next_chunk != self.chunks.len()
        {
            return Err(corrupt("column stream length does not match row count"));
        }
        Ok(())
    }
}

/// Streaming cursor decoding LEB128 row arities one chunk at a time.
struct ArityCursor<'a> {
    chunks: &'a [Chunk],
    next_chunk: usize,
    buf: Vec<u8>,
    pos: usize,
}

impl<'a> ArityCursor<'a> {
    fn new(chunks: &'a [Chunk]) -> Self {
        Self {
            chunks,
            next_chunk: 0,
            buf: Vec::new(),
            pos: 0,
        }
    }

    fn next_arity(&mut self) -> Result<Option<usize>> {
        if self.pos == self.buf.len() {
            let Some(chunk) = self.chunks.get(self.next_chunk) else {
                return Ok(None);
            };
            self.next_chunk = self
                .next_chunk
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            chunk.decompress_into(&mut self.buf)?;
            self.pos = 0;
            if self.buf.is_empty() {
                return Err(corrupt("empty arity chunk"));
            }
        }
        Ok(Some(read_leb(&self.buf, &mut self.pos)?))
    }

    fn finish_eof(&self) -> Result<()> {
        if self.pos != self.buf.len() || self.next_chunk != self.chunks.len() {
            return Err(corrupt("arity stream length does not match row count"));
        }
        Ok(())
    }
}

/// Reconstructs one canonical SQLite record from per-column `(serial_type, raw_bytes)` into `out`.
fn assemble_canonical_record(fields: &[(u64, Vec<u8>)], out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    let st_bytes_len = fields
        .iter()
        .fold(0usize, |n, (st, _)| n.saturating_add(varint_len(*st)));
    let header_size = calc_record_header_size(st_bytes_len)?;
    let val_bytes_len = fields
        .iter()
        .fold(0usize, |n, (_, v)| n.saturating_add(v.len()));
    out.reserve(header_size.saturating_add(val_bytes_len));
    push_sqlite_varint(out, as_u64(header_size));
    for (st, _) in fields {
        push_sqlite_varint(out, *st);
    }
    for (_, v) in fields {
        out.extend_from_slice(v);
    }
    Ok(())
}

/// Reconstructs canonical SQLite records row-by-row from per-column chunk streams and optional
/// row arities, shared by [`reconstruct_columnar_into_opaque`] and [`Packed::rows`].
struct ColumnarRowReader<'a> {
    cursors: Vec<ColumnCursor<'a>>,
    arity_cursor: Option<ArityCursor<'a>>,
    width: usize,
    fields: Vec<(u64, Vec<u8>)>,
    row_buf: Vec<u8>,
}

impl<'a> ColumnarRowReader<'a> {
    fn new(
        columns: &'a [ColumnStream],
        arities: Option<&'a [Chunk]>,
        #[cfg(test)] counters: Option<&'a [std::sync::atomic::AtomicU64]>,
    ) -> Self {
        #[cfg(test)]
        let cursors = columns
            .iter()
            .enumerate()
            .map(|(c, s)| ColumnCursor::new(s, counters.and_then(|arr| arr.get(c))))
            .collect();
        #[cfg(not(test))]
        let cursors = columns.iter().map(ColumnCursor::new).collect();
        Self {
            cursors,
            arity_cursor: arities.map(ArityCursor::new),
            width: columns.len(),
            fields: Vec::with_capacity(columns.len()),
            row_buf: Vec::new(),
        }
    }

    fn next_row(&mut self) -> Result<&[u8]> {
        let arity = match &mut self.arity_cursor {
            Some(ac) => ac
                .next_arity()?
                .ok_or_else(|| corrupt("arity stream ended before row count"))?,
            None => self.width,
        };
        if arity > self.width {
            return Err(corrupt("row arity exceeds column count"));
        }
        self.fields.clear();
        for (c, cur) in self.cursors.iter_mut().enumerate() {
            let (st, val) = cur
                .next_field()?
                .ok_or_else(|| corrupt("column stream ended before row count"))?;
            if c < arity {
                self.fields.push((st, val.to_vec()));
            } else if st != 0 {
                return Err(corrupt("non-null value past row arity"));
            }
        }
        assemble_canonical_record(&self.fields, &mut self.row_buf)?;
        Ok(&self.row_buf)
    }

    fn finish_eof(mut self) -> Result<()> {
        for cur in &mut self.cursors {
            cur.finish_eof()?;
        }
        if let Some(ac) = self.arity_cursor {
            ac.finish_eof()?;
        }
        Ok(())
    }
}

/// Reconstructs all `n` rows from column streams into row-major LEB128-prefixed `out`.
fn reconstruct_columnar_into_opaque(
    n: usize,
    columns: &[ColumnStream],
    arities: Option<&[Chunk]>,
    out: &mut Vec<u8>,
) -> Result<()> {
    if n == 0 {
        return Ok(());
    }
    if columns.is_empty() {
        for _ in 0..n {
            push_leb(out, 1);
            out.push(1);
        }
        return Ok(());
    }
    let mut reader = ColumnarRowReader::new(
        columns,
        arities,
        #[cfg(test)]
        None,
    );
    for _ in 0..n {
        let row = reader.next_row()?;
        push_leb(out, row.len());
        out.extend_from_slice(row);
    }
    reader.finish_eof()
}

/// Returns the number of bytes consumed by reading `n` front-coded keys from `keys`, handing each
/// restart's byte offset and row index to `f`.
fn restarts_of_len(keys: &[u8], n: usize, mut f: impl FnMut(usize, usize)) -> Result<usize> {
    let mut at = 0usize;
    let mut last: Option<usize> = None;
    let mut prev = 0usize;
    for i in 0..n {
        let start = at;
        let shared = read_leb(keys, &mut at)?;
        let rest = read_leb(keys, &mut at)?;
        take(keys, &mut at, rest)?;
        prev = front_coded(shared, rest, prev)?;
        if shared == 0 && is_restart(last, start) {
            last = Some(start);
            f(start, i);
        }
    }
    Ok(at)
}

/// The restarts of the `n`-key front-coded column `keys`, each handed to `f` with its key's
/// position: every entry the rule of [`Coding`] makes one that shares nothing. A column written
/// before restarts were kept has none forced, and its entries that share nothing are restarts.
fn restarts_of(keys: &[u8], n: usize, f: impl FnMut(usize, usize)) -> Result<()> {
    restarts_of_len(keys, n, f)?;
    Ok(())
}

/// The length of a front-coded key that shares `shared` bytes with the key before it, `prev`
/// bytes long, and adds `rest`: refused as corrupt when it shares more than that key has (the
/// first key has none to share).
fn front_coded(shared: usize, rest: usize, prev: usize) -> Result<usize> {
    if shared > prev {
        return Err(corrupt(
            "a key sharing more bytes than the key before it has",
        ));
    }
    shared
        .checked_add(rest)
        .ok_or_else(|| corrupt("a key longer than memory"))
}

/// Header slices and validated resident size returned by [`Packed::parse_v2`].
struct V2Header<'a> {
    n: usize,
    keys: &'a [u8],
    first: &'a [u8],
    last: &'a [u8],
    resident: usize,
}

/// Events emitted by [`Packed::parse_v2`] so [`Packed::known_size_v2`] and [`Packed::decode_v2`]
/// share one zero-allocation boundary parser.
enum V2Event<'a> {
    Restart(usize, usize),
    Opaque(&'a [u8]),
    ColumnStart,
    ColumnChunk(u8, &'a [u8]),
    ArityChunk(u8, &'a [u8]),
}

impl Packed {
    fn from_parts(
        keys: Vec<u8>,
        payload: Payload,
        n: usize,
        first: Vec<u8>,
        last: Vec<u8>,
        restarts: Vec<(usize, usize)>,
    ) -> Self {
        #[cfg(test)]
        let column_decompressions = match &payload {
            Payload::Columnar { columns, .. } => (0..columns.len())
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect(),
            Payload::Opaque(_) => Vec::new(),
        };
        Self {
            keys,
            payload,
            n,
            first,
            last,
            restarts,
            #[cfg(test)]
            column_decompressions,
        }
    }

    #[cfg(test)]
    pub(crate) fn column_decompressions(&self, col: usize) -> u64 {
        self.column_decompressions
            .get(col)
            .map_or(0, |a| a.load(std::sync::atomic::Ordering::Relaxed))
    }

    #[cfg(test)]
    pub(crate) fn column_has_lz4(&self, col: usize) -> bool {
        match &self.payload {
            Payload::Columnar { columns, .. } => columns
                .get(col)
                .is_some_and(|s| s.chunks.iter().any(|c| matches!(c, Chunk::Lz4(_)))),
            Payload::Opaque(_) => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn column_all_raw(&self, col: usize) -> bool {
        match &self.payload {
            Payload::Columnar { columns, .. } => columns.get(col).is_some_and(|s| {
                !s.chunks.is_empty() && s.chunks.iter().all(|c| matches!(c, Chunk::Raw(_)))
            }),
            Payload::Opaque(_) => false,
        }
    }

    /// Each key in order, with its position, while `f` returns true.
    fn keys(&self, f: &mut KeyVisit<'_>) -> Result<()> {
        let mut at = 0usize;
        let mut key: Vec<u8> = Vec::new();
        for i in 0..self.n {
            let shared = read_leb(&self.keys, &mut at)?;
            let rest = read_leb(&self.keys, &mut at)?;
            front_coded(shared, rest, key.len())?;
            key.truncate(shared);
            key.extend_from_slice(take(&self.keys, &mut at, rest)?);
            if !f(i, &key)? {
                break;
            }
        }
        Ok(())
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&PACKED_V2_TAG);
        push_leb(out, self.n);
        push_leb(out, self.keys.len());
        out.extend_from_slice(&self.keys);
        push_leb(out, self.first.len());
        out.extend_from_slice(&self.first);
        push_leb(out, self.last.len());
        out.extend_from_slice(&self.last);
        match &self.payload {
            Payload::Opaque(values) => {
                out.push(0);
                push_leb(out, values.len());
                out.extend_from_slice(values);
            }
            Payload::Columnar { columns, arities } => {
                out.push(1);
                push_leb(out, columns.len());
                for col in columns {
                    push_leb(out, col.chunks.len());
                    for chunk in &col.chunks {
                        chunk.encode(out);
                    }
                }
                match arities {
                    None => out.push(0),
                    Some(chunks) => {
                        out.push(1);
                        push_leb(out, chunks.len());
                        for chunk in chunks {
                            chunk.encode(out);
                        }
                    }
                }
            }
        }
    }

    /// The bytes the block encoded at `at` keeps resident once decoded, read from its lengths and
    /// headers alone (validating every boundary and LZ4 chunk without inflating them): what it is
    /// granted before it's decoded (AC-CB.1.1). `at` is left where it was.
    fn known_size(bytes: &[u8], at: usize) -> Result<usize> {
        let end = at.checked_add(PACKED_V2_TAG.len());
        if end.and_then(|e| bytes.get(at..e)) == Some(&PACKED_V2_TAG) {
            return Self::known_size_v2(bytes, at);
        }
        Self::known_size_v1(bytes, at)
    }

    fn known_size_v1(bytes: &[u8], at: usize) -> Result<usize> {
        let mut at = at;
        let n = read_leb(bytes, &mut at)?;
        let values_at = read_leb(bytes, &mut at)?;
        let len = read_leb(bytes, &mut at)?;
        let body = take(bytes, &mut at, len)?;
        let fl = read_leb(bytes, &mut at)?;
        take(bytes, &mut at, fl)?;
        let ll = read_leb(bytes, &mut at)?;
        take(bytes, &mut at, ll)?;
        let keys = body
            .get(..values_at)
            .ok_or_else(|| corrupt("a row column past the block's end"))?;
        let mut restarts = 0usize;
        restarts_of(keys, n, |_, _| restarts = restarts.saturating_add(1))?;
        Ok(len
            .saturating_add(fl)
            .saturating_add(ll)
            .saturating_add(restarts.saturating_mul(RESTART))
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS)))
    }

    /// Zero-allocation boundary parser shared by [`Packed::known_size_v2`] and
    /// [`Packed::decode_v2`]. Validates every length, key restart, column/chunk count, and raw/LZ4
    /// chunk before handing events to `on_event`.
    fn parse_v2<'a>(
        bytes: &'a [u8],
        at: &mut usize,
        mut on_event: impl FnMut(V2Event<'a>) -> Result<()>,
    ) -> Result<V2Header<'a>> {
        if take(bytes, at, PACKED_V2_TAG.len())? != PACKED_V2_TAG {
            return Err(corrupt("invalid v2 block tag"));
        }
        let n = read_leb(bytes, at)?;
        let kl = read_leb(bytes, at)?;
        let keys = take(bytes, at, kl)?;
        let fl = read_leb(bytes, at)?;
        let first = take(bytes, at, fl)?;
        let ll = read_leb(bytes, at)?;
        let last = take(bytes, at, ll)?;
        let mut restarts = 0usize;
        let mut restart_err: Option<LimboError> = None;
        if restarts_of_len(keys, n, |pos, i| {
            restarts = restarts.saturating_add(1);
            if restart_err.is_none() {
                if let Err(err) = on_event(V2Event::Restart(pos, i)) {
                    restart_err = Some(err);
                }
            }
        })? != keys.len()
        {
            return Err(corrupt("trailing bytes in key column"));
        }
        if let Some(err) = restart_err {
            return Err(err);
        }
        let kind = *take(bytes, at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing block payload kind"))?;
        let payload_bytes = match kind {
            0 => {
                let vl = read_leb(bytes, at)?;
                if n == 0 && vl != 0 {
                    return Err(corrupt("empty opaque block with non-empty values"));
                }
                let values = take(bytes, at, vl)?;
                on_event(V2Event::Opaque(values))?;
                vl
            }
            1 => {
                let col_count = read_leb(bytes, at)?;
                if n == 0 && col_count != 0 {
                    return Err(corrupt("empty block with nonzero column count"));
                }
                let max_cols = bytes
                    .len()
                    .saturating_sub(*at)
                    .checked_div(MIN_COLUMN_WIRE_BYTES)
                    .unwrap_or(0);
                if col_count > max_cols {
                    return Err(corrupt("column count exceeds remaining bytes"));
                }
                let mut total = 0usize;
                for _ in 0..col_count {
                    let chunk_count = read_leb(bytes, at)?;
                    if chunk_count == 0 {
                        return Err(corrupt("column with zero chunks in non-empty block"));
                    }
                    let max_chunks = bytes
                        .len()
                        .saturating_sub(*at)
                        .checked_div(MIN_CHUNK_WIRE_BYTES)
                        .unwrap_or(0);
                    if chunk_count > max_chunks {
                        return Err(corrupt("chunk count exceeds remaining bytes"));
                    }
                    on_event(V2Event::ColumnStart)?;
                    total = total.saturating_add(COLUMN_HEAD);
                    for _ in 0..chunk_count {
                        let (tag, data) = Chunk::parse(bytes, at, true)?;
                        total = total.saturating_add(CHUNK_HEAD).saturating_add(data.len());
                        on_event(V2Event::ColumnChunk(tag, data))?;
                    }
                }
                let has_arities = *take(bytes, at, 1)?
                    .first()
                    .ok_or_else(|| corrupt("missing arities flag"))?;
                match has_arities {
                    0 => {}
                    1 => {
                        if n == 0 || col_count == 0 {
                            return Err(corrupt("arities present without columns"));
                        }
                        let chunk_count = read_leb(bytes, at)?;
                        if chunk_count == 0 {
                            return Err(corrupt("arities with zero chunks"));
                        }
                        let max_chunks = bytes
                            .len()
                            .saturating_sub(*at)
                            .checked_div(MIN_CHUNK_WIRE_BYTES)
                            .unwrap_or(0);
                        if chunk_count > max_chunks {
                            return Err(corrupt("arity chunk count exceeds remaining bytes"));
                        }
                        total = total.saturating_add(VEC_HEAD);
                        for _ in 0..chunk_count {
                            let (tag, data) = Chunk::parse(bytes, at, false)?;
                            total = total.saturating_add(CHUNK_HEAD).saturating_add(data.len());
                            on_event(V2Event::ArityChunk(tag, data))?;
                        }
                    }
                    _ => return Err(corrupt("invalid arities flag")),
                }
                total
            }
            _ => return Err(corrupt("unknown block payload kind")),
        };
        let resident = kl
            .saturating_add(payload_bytes)
            .saturating_add(fl)
            .saturating_add(ll)
            .saturating_add(restarts.saturating_mul(RESTART))
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS));
        Ok(V2Header {
            n,
            keys,
            first,
            last,
            resident,
        })
    }

    fn known_size_v2(bytes: &[u8], mut at: usize) -> Result<usize> {
        Ok(Self::parse_v2(bytes, &mut at, |_| Ok(()))?.resident)
    }

    fn decode(bytes: &[u8], at: &mut usize) -> Result<Self> {
        let end = at.checked_add(PACKED_V2_TAG.len());
        if end.and_then(|e| bytes.get(*at..e)) == Some(&PACKED_V2_TAG) {
            return Self::decode_v2(bytes, at);
        }
        Self::decode_v1(bytes, at)
    }

    fn decode_v1(bytes: &[u8], at: &mut usize) -> Result<Self> {
        let n = read_leb(bytes, at)?;
        let values_at = read_leb(bytes, at)?;
        let len = read_leb(bytes, at)?;
        let body = take(bytes, at, len)?;
        let fl = read_leb(bytes, at)?;
        let first = take(bytes, at, fl)?.to_vec();
        let ll = read_leb(bytes, at)?;
        let last = take(bytes, at, ll)?.to_vec();
        let (keys, values) = (body.get(..values_at), body.get(values_at..));
        let (Some(keys), Some(values)) = (keys, values) else {
            return Err(corrupt("a row column past the block's end"));
        };
        let mut restarts = Vec::new();
        restarts_of(keys, n, |at, i| restarts.push((at, i)))?;
        restarts.shrink_to_fit();
        Ok(Self::from_parts(
            keys.to_vec(),
            Payload::Opaque(values.to_vec()),
            n,
            first,
            last,
            restarts,
        ))
    }

    fn decode_v2(bytes: &[u8], at: &mut usize) -> Result<Self> {
        let mut restarts = Vec::new();
        let mut opaque: Option<Vec<u8>> = None;
        let mut columns: Vec<ColumnStream> = Vec::new();
        let mut arities: Option<Vec<Chunk>> = None;
        let hdr = Self::parse_v2(bytes, at, |ev| {
            match ev {
                V2Event::Restart(pos, i) => restarts.push((pos, i)),
                V2Event::Opaque(v) => opaque = Some(v.to_vec()),
                V2Event::ColumnStart => columns.push(ColumnStream { chunks: Vec::new() }),
                V2Event::ColumnChunk(tag, data) => {
                    if let Some(col) = columns.last_mut() {
                        col.chunks.push(Chunk::from_parsed(tag, data)?);
                    }
                }
                V2Event::ArityChunk(tag, data) => {
                    arities
                        .get_or_insert_with(Vec::new)
                        .push(Chunk::from_parsed(tag, data)?);
                }
            }
            Ok(())
        })?;
        restarts.shrink_to_fit();
        let payload = match opaque {
            Some(values) => Payload::Opaque(values),
            None => {
                for col in &mut columns {
                    col.chunks.shrink_to_fit();
                }
                columns.shrink_to_fit();
                if let Some(chunks) = &mut arities {
                    chunks.shrink_to_fit();
                }
                Payload::Columnar { columns, arities }
            }
        };
        Ok(Self::from_parts(
            hdr.keys.to_vec(),
            payload,
            hdr.n,
            hdr.first.to_vec(),
            hdr.last.to_vec(),
            restarts,
        ))
    }

    /// Restart `r`'s key, written whole.
    fn restart_key(&self, r: usize) -> Result<(&[u8], usize, usize)> {
        let &(start, i) = self
            .restarts
            .get(r)
            .ok_or_else(|| corrupt("a restart past the block's"))?;
        let mut at = start;
        if read_leb(&self.keys, &mut at)? != 0 {
            return Err(corrupt("a restart that shares bytes"));
        }
        let rest = read_leb(&self.keys, &mut at)?;
        let key = take(&self.keys, &mut at, rest)?;
        Ok((key, i, at))
    }
}

fn fnv1a64_feed(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV1A_64_PRIME);
    }
    hash
}

fn lz4_step(lit_run: usize) -> u8 {
    let mut step = 1usize;
    let mut covered = LZ4_STEP_WINDOW;
    while lit_run >= covered && step < usize::from(u8::MAX) {
        step = step.saturating_add(1);
        covered = covered.saturating_add(step.saturating_mul(LZ4_STEP_WINDOW));
    }
    u8::try_from(step).unwrap_or(u8::MAX)
}

fn lz4_match_guaranteed(s_insert: u8, s_probe: u8, len: usize) -> bool {
    let min_span = LZ4_MIN_MATCH.saturating_sub(1);
    if s_probe == 1 {
        len >= usize::from(s_insert).saturating_add(min_span)
    } else if s_insert == 1 {
        len.min(LZ4_STEP_WINDOW) >= usize::from(s_probe).saturating_add(min_span)
    } else {
        false
    }
}

/// 56-bit non-zero tag shifted into the upper 56 bits of a `u64`; the low 8 bits store the
/// non-zero `lz4_flex` insert step (`1..=255`) inside [`PackedSizer::recent`].
fn recent_tag(domain: u8, col_idx: usize, chunk_index: u32, payload: &[u8]) -> u64 {
    let mut hash = fnv1a64_feed(FNV1A_64_OFFSET_BASIS, &[domain]);
    hash = fnv1a64_feed(hash, &as_u64(col_idx).to_le_bytes());
    hash = fnv1a64_feed(hash, &chunk_index.to_le_bytes());
    hash = fnv1a64_feed(hash, &as_u64(payload.len()).to_le_bytes());
    hash = fnv1a64_feed(hash, payload);
    let upper = hash & !0xffu64;
    if upper == 0 {
        1u64.wrapping_shl(8)
    } else {
        upper
    }
}

/// Probes `recent` for `tag` (upper 56 bits) at current `lz4_flex` probe step `s_probe`. Returns
/// `true` only when a prior occurrence in the same chunk is guaranteed to be matched despite
/// `lz4_flex`'s non-match step acceleration; otherwise records/tightens the entry's insert step.
fn recent_probe(
    recent: &mut [u64; RECENT_SLOTS],
    tag: u64,
    len: usize,
    s_insert: u8,
    s_probe: u8,
) -> bool {
    let mixed = tag.wrapping_shr(8) ^ tag.wrapping_shr(36);
    let slot = usize::try_from(mixed.checked_rem(as_u64(RECENT_SLOTS)).unwrap_or(0)).unwrap_or(0);
    if let Some(entry) = recent.get_mut(slot) {
        let stored_tag = *entry & !0xffu64;
        let stored_step = u8::try_from(*entry & 0xffu64).unwrap_or(u8::MAX);
        if stored_tag == tag && stored_step > 0 {
            if lz4_match_guaranteed(stored_step, s_probe, len) {
                return true;
            }
            if s_insert < stored_step {
                *entry = tag | u64::from(s_insert);
            }
            return false;
        }
        *entry = tag | u64::from(s_insert);
    }
    false
}

fn encode_leb(mut v: usize, out: &mut [u8; 10]) -> usize {
    let mut n = 0usize;
    loop {
        let low = u8::try_from(v & 0x7f).unwrap_or(0);
        v = v.checked_shr(7).unwrap_or(0);
        if let Some(slot) = out.get_mut(n) {
            *slot = if v == 0 { low } else { low | 0x80 };
        }
        n = n.saturating_add(1);
        if v == 0 {
            return n;
        }
    }
}

fn lz4_ext_len_bytes(n: usize) -> usize {
    match n.checked_sub(LZ4_NIBBLE_MAX) {
        Some(rem) => 1usize.saturating_add(rem.checked_div(LZ4_LEN_EXT_MAX).unwrap_or(0)),
        None => 0,
    }
}

fn lz4_match_bytes(match_bytes: usize) -> usize {
    let Some(extra) = match_bytes.checked_sub(LZ4_MIN_MATCH) else {
        return match_bytes;
    };
    LZ4_TOKEN_BYTES
        .saturating_add(LZ4_MATCH_OFFSET_BYTES)
        .saturating_add(lz4_ext_len_bytes(extra))
}

fn read_u32_le(input: &[u8], pos: usize) -> Option<u32> {
    let end = pos.checked_add(LZ4_MIN_MATCH)?;
    let arr: [u8; LZ4_MIN_MATCH] = input.get(pos..end)?.try_into().ok()?;
    Some(u32::from_le_bytes(arr))
}

/// Estimates the raw LZ4 block size (excluding the 4-byte uncompressed-length prefix) for `input`
/// with zero heap allocation using a stack-resident 12-bit hash table matching `lz4_flex`.
fn lz4_block_size_est(input: &[u8]) -> usize {
    let len = input.len();
    if len < LZ4_MIN_BLOCK || u32::try_from(len).is_err() {
        return len;
    }
    let mflimit = len.saturating_sub(LZ4_MFLIMIT);
    let match_limit = len.saturating_sub(LZ4_END_OFFSET);
    let hash_shift = u32::BITS.saturating_sub(LZ4_HASH_LOG);
    let mut table = [0u16; LZ4_HASH_ENTRIES];
    let mut out = 0usize;
    let mut anchor = 0usize;
    let mut pos = 0usize;

    while pos <= mflimit {
        let Some(seq) = read_u32_le(input, pos) else {
            break;
        };
        let h = usize::try_from(
            seq.wrapping_mul(LZ4_HASH_PRIME)
                .checked_shr(hash_shift)
                .unwrap_or(0),
        )
        .unwrap_or(0);
        let prev_tag = table.get(h).copied().unwrap_or(0);
        let cur_tag = u16::try_from(pos & LZ4_WINDOW).unwrap_or(0);
        if let Some(slot) = table.get_mut(h) {
            *slot = cur_tag;
        }
        let delta = usize::from(cur_tag.wrapping_sub(prev_tag));
        let matched = if delta > 0 {
            pos.checked_sub(delta)
                .filter(|&cand| read_u32_le(input, cand) == Some(seq))
        } else {
            None
        };
        if let Some(cand) = matched {
            let lit_len = pos.saturating_sub(anchor);
            let extra = common(
                input
                    .get(cand.saturating_add(LZ4_MIN_MATCH)..match_limit)
                    .unwrap_or(&[]),
                input
                    .get(pos.saturating_add(LZ4_MIN_MATCH)..match_limit)
                    .unwrap_or(&[]),
            );
            let match_len = LZ4_MIN_MATCH.saturating_add(extra);
            out = out
                .saturating_add(LZ4_TOKEN_BYTES)
                .saturating_add(lz4_ext_len_bytes(lit_len))
                .saturating_add(lit_len)
                .saturating_add(LZ4_MATCH_OFFSET_BYTES)
                .saturating_add(lz4_ext_len_bytes(extra));
            pos = pos.saturating_add(match_len);
            anchor = pos;
        } else {
            pos = pos.saturating_add(1);
        }
    }
    let tail_lits = len.saturating_sub(anchor);
    out.saturating_add(LZ4_TOKEN_BYTES)
        .saturating_add(lz4_ext_len_bytes(tail_lits))
        .saturating_add(tail_lits)
}

/// Zero-row-retention streaming size estimator for short byte tokens (column serial types or
/// variable arities), folding adjacent 4-byte-word runs and probing `recent` for non-adjacent
/// repeats within the current `LZ4_WINDOW` chunk.
#[derive(Clone, Copy, Default)]
struct WordStreamSizer {
    est: u32,
    run_total: u32,
    lit_run: u32,
    prev_word: u32,
    chunk_index: u32,
    pending: [u8; LZ4_MIN_MATCH],
    pending_len: u8,
}

impl WordStreamSizer {
    fn flush_lit_run(&mut self) {
        if self.lit_run > 0 {
            let lits = usize::try_from(self.lit_run).unwrap_or(usize::MAX);
            let ext = u32::try_from(lz4_ext_len_bytes(lits)).unwrap_or(u32::MAX);
            self.est = self.est.saturating_add(ext);
            self.lit_run = 0;
        }
    }

    fn run_repeat_est(&self) -> usize {
        let repeat = usize::try_from(self.run_total)
            .unwrap_or(usize::MAX)
            .saturating_sub(LZ4_MIN_MATCH);
        if repeat > 0 {
            lz4_match_bytes(repeat)
        } else {
            0
        }
    }

    fn close_run(&mut self) {
        let extra = u32::try_from(self.run_repeat_est()).unwrap_or(u32::MAX);
        self.est = self.est.saturating_add(extra);
        self.run_total = 0;
    }

    fn push_word_repeated(
        &mut self,
        domain: u8,
        col_idx: usize,
        word: [u8; LZ4_MIN_MATCH],
        word_count: usize,
        recent: &mut [u64; RECENT_SLOTS],
    ) {
        if word_count == 0 {
            return;
        }
        let w = u32::from_le_bytes(word);
        let word_bytes = u32::try_from(LZ4_MIN_MATCH).unwrap_or(4);
        let lit_now = usize::try_from(self.lit_run).unwrap_or(usize::MAX);
        let s_probe = lz4_step(lit_now);
        let s_insert = lz4_step(lit_now.saturating_add(LZ4_MIN_MATCH.saturating_sub(1)));
        if self.run_total > 0
            && self.prev_word == w
            && (self.run_total > word_bytes || s_probe == 1 || word_count > 1)
        {
            if self.run_total == word_bytes {
                self.flush_lit_run();
            }
            let add = u32::try_from(word_count.saturating_mul(LZ4_MIN_MATCH)).unwrap_or(u32::MAX);
            self.run_total = self.run_total.saturating_add(add);
            return;
        }
        self.close_run();
        let tag = recent_tag(domain, col_idx, self.chunk_index, &word);
        if recent_probe(recent, tag, LZ4_MIN_MATCH, s_insert, s_probe) {
            self.flush_lit_run();
            let cost = u32::try_from(lz4_match_bytes(LZ4_MIN_MATCH)).unwrap_or(u32::MAX);
            self.est = self.est.saturating_add(cost);
        } else {
            self.est = self.est.saturating_add(word_bytes);
            self.lit_run = self.lit_run.saturating_add(word_bytes);
        }
        self.prev_word = w;
        self.run_total = word_bytes;
        if let Some(extra_words) = word_count.checked_sub(1).filter(|&n| n > 0) {
            self.flush_lit_run();
            let add = u32::try_from(extra_words.saturating_mul(LZ4_MIN_MATCH)).unwrap_or(u32::MAX);
            self.run_total = self.run_total.saturating_add(add);
        }
    }

    fn push_bytes(
        &mut self,
        domain: u8,
        col_idx: usize,
        bytes: &[u8],
        recent: &mut [u64; RECENT_SLOTS],
    ) {
        for &b in bytes {
            let idx = usize::from(self.pending_len);
            if let Some(slot) = self.pending.get_mut(idx) {
                *slot = b;
            }
            self.pending_len = self.pending_len.saturating_add(1);
            if usize::from(self.pending_len) == LZ4_MIN_MATCH {
                let word = self.pending;
                self.pending_len = 0;
                self.push_word_repeated(domain, col_idx, word, 1, recent);
            }
        }
    }

    fn push_repeated(
        &mut self,
        domain: u8,
        col_idx: usize,
        bytes: &[u8],
        count: usize,
        recent: &mut [u64; RECENT_SLOTS],
    ) {
        if bytes.is_empty() || count == 0 {
            return;
        }
        match bytes {
            [b] => {
                let mut rem = count;
                if self.pending_len > 0 {
                    let need = LZ4_MIN_MATCH.saturating_sub(usize::from(self.pending_len));
                    let take = need.min(rem);
                    for _ in 0..take {
                        self.push_bytes(domain, col_idx, &[*b], recent);
                    }
                    rem = rem.saturating_sub(take);
                }
                let full_words = rem.checked_div(LZ4_MIN_MATCH).unwrap_or(0);
                let tail = rem.checked_rem(LZ4_MIN_MATCH).unwrap_or(0);
                self.push_word_repeated(domain, col_idx, [*b; LZ4_MIN_MATCH], full_words, recent);
                for _ in 0..tail {
                    self.push_bytes(domain, col_idx, &[*b], recent);
                }
            }
            [b0, b1] => {
                let mut rem = count;
                if rem <= 2 {
                    for _ in 0..rem {
                        self.push_bytes(domain, col_idx, bytes, recent);
                    }
                    return;
                }
                if self.pending_len == 2 || self.pending_len == 3 {
                    self.push_bytes(domain, col_idx, bytes, recent);
                    rem = rem.saturating_sub(1);
                }
                if self.pending_len == 0 {
                    let full_words = rem.checked_div(2).unwrap_or(0);
                    let tail = rem.checked_rem(2).unwrap_or(0);
                    self.push_word_repeated(
                        domain,
                        col_idx,
                        [*b0, *b1, *b0, *b1],
                        full_words,
                        recent,
                    );
                    for _ in 0..tail {
                        self.push_bytes(domain, col_idx, bytes, recent);
                    }
                } else {
                    let pre = rem.min(2);
                    for _ in 0..pre {
                        self.push_bytes(domain, col_idx, bytes, recent);
                    }
                    rem = rem.saturating_sub(pre);
                    let full_words = rem.checked_div(2).unwrap_or(0);
                    let tail = rem.checked_rem(2).unwrap_or(0);
                    self.push_word_repeated(
                        domain,
                        col_idx,
                        [*b1, *b0, *b1, *b0],
                        full_words,
                        recent,
                    );
                    for _ in 0..tail {
                        self.push_bytes(domain, col_idx, bytes, recent);
                    }
                }
            }
            _ => {
                if count <= LZ4_MIN_MATCH {
                    for _ in 0..count {
                        self.push_bytes(domain, col_idx, bytes, recent);
                    }
                } else {
                    self.push_bytes(domain, col_idx, bytes, recent);
                    self.close_run();
                    if self.pending_len > 0 {
                        let p = u32::from(self.pending_len);
                        self.est = self.est.saturating_add(p);
                        self.lit_run = self.lit_run.saturating_add(p);
                        self.pending_len = 0;
                    }
                    self.flush_lit_run();
                    let repeat_bytes = count.saturating_sub(1).saturating_mul(bytes.len());
                    let cost = u32::try_from(lz4_match_bytes(repeat_bytes)).unwrap_or(u32::MAX);
                    self.est = self.est.saturating_add(cost);
                }
            }
        }
    }

    fn current_est(&self) -> usize {
        let pending_lits = usize::from(self.pending_len);
        let tail_lits = usize::try_from(self.lit_run)
            .unwrap_or(usize::MAX)
            .saturating_add(pending_lits);
        usize::try_from(self.est)
            .unwrap_or(usize::MAX)
            .saturating_add(self.run_repeat_est())
            .saturating_add(pending_lits)
            .saturating_add(lz4_ext_len_bytes(tail_lits))
    }

    fn reset_next_chunk(&mut self) {
        let next = self.chunk_index.wrapping_add(1);
        *self = Self {
            chunk_index: next,
            ..Self::default()
        };
    }
}

/// Zero-row-retention streaming size estimator for one column of a [`Packed`] block.
///
/// `Copy` guarantees at compile time that no per-column heap buffers are retained across rows.
#[derive(Clone, Copy, Default)]
struct ColumnSizer {
    st_len: usize,
    val_len: usize,
    staged_rows: usize,
    val_est: usize,
    prev_val_hash: u64,
    val_run_unit: usize,
    val_run_first_cost: usize,
    val_run_total: usize,
    st: WordStreamSizer,
    val_lit_run: u32,
}

impl ColumnSizer {
    fn window_lens(&self) -> (usize, usize) {
        (self.st_len, self.val_len)
    }

    fn add_val_lits(&mut self, lits: usize) {
        let total = usize::try_from(self.val_lit_run)
            .unwrap_or(usize::MAX)
            .saturating_add(lits);
        if let Ok(narrow) = u32::try_from(total) {
            self.val_lit_run = narrow;
        } else {
            self.val_est = self.val_est.saturating_add(lz4_ext_len_bytes(total));
            self.val_lit_run = 0;
        }
    }

    fn flush_val_lit_run(&mut self) {
        if self.val_lit_run > 0 {
            let lits = usize::try_from(self.val_lit_run).unwrap_or(usize::MAX);
            self.val_est = self.val_est.saturating_add(lz4_ext_len_bytes(lits));
            self.val_lit_run = 0;
        }
    }

    fn push_st_repeated(
        &mut self,
        col_idx: usize,
        st: u64,
        st_len: usize,
        count: usize,
        recent: &mut [u64; RECENT_SLOTS],
    ) {
        if count == 0 {
            return;
        }
        let mut buf = [0u8; 9];
        let n = write_varint(&mut buf, st);
        let bytes = buf.get(..n).unwrap_or(&[]);
        self.st
            .push_repeated(TAG_DOMAIN_ST, col_idx, bytes, count, recent);
        self.st_len = self.st_len.saturating_add(st_len.saturating_mul(count));
        self.staged_rows = self.staged_rows.saturating_add(count);
    }

    fn val_run_est(&self) -> usize {
        if self.val_run_total == 0 {
            return 0;
        }
        let repeat = self.val_run_total.saturating_sub(self.val_run_unit);
        let repeat_est = if self.val_run_unit <= LZ4_WINDOW {
            lz4_match_bytes(repeat)
        } else {
            repeat
        };
        self.val_run_first_cost.saturating_add(repeat_est)
    }

    fn close_val_run(&mut self) {
        self.val_est = self.val_est.saturating_add(self.val_run_est());
        self.val_run_unit = 0;
        self.val_run_first_cost = 0;
        self.val_run_total = 0;
    }

    fn push_value(
        &mut self,
        col_idx: usize,
        st: u64,
        st_len: usize,
        val: &[u8],
        recent: &mut [u64; RECENT_SLOTS],
    ) {
        self.push_st_repeated(col_idx, st, st_len, 1, recent);
        if val.is_empty() {
            return;
        }
        let tag = recent_tag(TAG_DOMAIN_VAL, col_idx, self.st.chunk_index, val);
        let lit_now = usize::try_from(self.val_lit_run).unwrap_or(usize::MAX);
        let s_probe = lz4_step(lit_now);
        let win_span = val.len().min(LZ4_STEP_WINDOW).saturating_sub(1);
        let s_insert = lz4_step(lit_now.saturating_add(win_span));
        let adjacent_match = self.val_run_total > 0
            && self.val_run_unit == val.len()
            && self.prev_val_hash == tag
            && (self.val_run_total > self.val_run_unit || {
                let lit_first = lit_now.saturating_sub(val.len());
                let s_first = lz4_step(lit_first.saturating_add(win_span));
                val.len() < LZ4_MIN_MATCH || lz4_match_guaranteed(s_first, s_probe, val.len())
            });
        if adjacent_match {
            let prev_repeat = self.val_run_total.saturating_sub(self.val_run_unit);
            let next_total = self.val_run_total.saturating_add(val.len());
            let next_repeat = next_total.saturating_sub(self.val_run_unit);
            if self.val_run_unit <= LZ4_WINDOW {
                if next_repeat >= LZ4_MIN_MATCH {
                    if prev_repeat < LZ4_MIN_MATCH {
                        self.flush_val_lit_run();
                    }
                } else {
                    self.add_val_lits(val.len());
                }
            } else {
                self.add_val_lits(val.len());
            }
            self.val_run_total = next_total;
        } else {
            self.close_val_run();
            let first_cost = if recent_probe(recent, tag, val.len(), s_insert, s_probe) {
                if val.len() >= LZ4_MIN_MATCH {
                    self.flush_val_lit_run();
                    lz4_match_bytes(val.len())
                } else {
                    self.add_val_lits(val.len());
                    val.len()
                }
            } else {
                let est = lz4_block_size_est(val);
                if est < val.len() {
                    self.flush_val_lit_run();
                    est
                } else {
                    self.add_val_lits(val.len());
                    val.len()
                }
            };
            self.prev_val_hash = tag;
            self.val_run_unit = val.len();
            self.val_run_first_cost = first_cost;
            self.val_run_total = val.len();
        }
        self.val_len = self.val_len.saturating_add(val.len());
    }

    fn push_nulls(&mut self, col_idx: usize, count: usize, recent: &mut [u64; RECENT_SLOTS]) {
        self.push_st_repeated(col_idx, 0, 1, count, recent);
    }

    fn current_chunk_resident(&self) -> usize {
        if self.staged_rows == 0 {
            return 0;
        }
        let leb = leb_len(self.st_len);
        let raw_len = leb.saturating_add(self.st_len).saturating_add(self.val_len);
        if u32::try_from(raw_len).is_err() {
            return CHUNK_HEAD.saturating_add(raw_len);
        }
        let est_st = self.st.current_est();
        let est_val = self
            .val_est
            .saturating_add(self.val_run_est())
            .saturating_add(lz4_ext_len_bytes(
                usize::try_from(self.val_lit_run).unwrap_or(usize::MAX),
            ));
        let tail = if self.val_len > 0 {
            if self.val_run_unit <= LZ4_WINDOW
                && self.val_run_total.saturating_sub(self.val_run_unit) >= LZ4_MFLIMIT
            {
                LZ4_END_OFFSET
            } else {
                LZ4_MFLIMIT
            }
        } else if usize::try_from(self.st.run_total).unwrap_or(0) > LZ4_MFLIMIT {
            LZ4_END_OFFSET
        } else {
            LZ4_MFLIMIT
        };
        let est_lz4 = LZ4_SIZE_PREFIX
            .saturating_add(leb)
            .saturating_add(est_st)
            .saturating_add(est_val)
            .saturating_add(LZ4_TOKEN_BYTES)
            .saturating_add(tail);
        CHUNK_HEAD.saturating_add(raw_len.min(est_lz4))
    }

    fn flush_if_full(&mut self) -> usize {
        if self.staged_rows == 0 || self.st_len.saturating_add(self.val_len) < LZ4_WINDOW {
            return 0;
        }
        let res = self.current_chunk_resident();
        let mut next = Self::default();
        next.st.chunk_index = self.st.chunk_index.wrapping_add(1);
        *self = next;
        res
    }
}

/// Zero-row-retention streaming size estimator for the optional variable-arity LEB128 stream.
#[derive(Clone, Copy, Default)]
struct AritySizer {
    staged_len: usize,
    stream: WordStreamSizer,
}

impl AritySizer {
    fn push_repeated(&mut self, arity: usize, count: usize, recent: &mut [u64; RECENT_SLOTS]) {
        if count == 0 {
            return;
        }
        let mut buf = [0u8; 10];
        let unit = encode_leb(arity, &mut buf);
        let bytes = buf.get(..unit).unwrap_or(&[]);
        self.stream
            .push_repeated(TAG_DOMAIN_ARITY, 0, bytes, count, recent);
        self.staged_len = self.staged_len.saturating_add(unit.saturating_mul(count));
    }

    fn current_chunk_resident(&self) -> usize {
        if self.staged_len == 0 {
            return 0;
        }
        if u32::try_from(self.staged_len).is_err() {
            return CHUNK_HEAD.saturating_add(self.staged_len);
        }
        let tail = if usize::try_from(self.stream.run_total).unwrap_or(0) > LZ4_MFLIMIT {
            LZ4_END_OFFSET
        } else {
            LZ4_MFLIMIT
        };
        let est_lz4 = LZ4_SIZE_PREFIX
            .saturating_add(self.stream.current_est())
            .saturating_add(LZ4_TOKEN_BYTES)
            .saturating_add(tail);
        CHUNK_HEAD.saturating_add(self.staged_len.min(est_lz4))
    }

    fn flush_if_full(&mut self) -> usize {
        if self.staged_len < LZ4_WINDOW {
            return 0;
        }
        let res = self.current_chunk_resident();
        self.staged_len = 0;
        self.stream.reset_next_chunk();
        res
    }
}

enum SizePayload {
    Columnar {
        columns: Vec<ColumnSizer>,
        col_chunks_resident: usize,
        uniform_arity: Option<usize>,
        arities: AritySizer,
        arity_chunks_resident: usize,
        opaque_equiv: usize,
    },
    Opaque {
        bytes: usize,
    },
}

struct PackedSizer {
    coding: Coding,
    restarts: usize,
    payload: SizePayload,
    peak_step: usize,
    recent: [u64; RECENT_SLOTS],
}

impl Default for PackedSizer {
    fn default() -> Self {
        Self {
            coding: Coding::default(),
            restarts: 0,
            payload: SizePayload::Columnar {
                columns: Vec::new(),
                col_chunks_resident: 0,
                uniform_arity: None,
                arities: AritySizer::default(),
                arity_chunks_resident: 0,
                opaque_equiv: 0,
            },
            peak_step: 0,
            recent: [0u64; RECENT_SLOTS],
        }
    }
}

impl PackedSizer {
    #[cfg(test)]
    fn retained_heap_bytes(&self) -> usize {
        let base = self
            .coding
            .first
            .capacity()
            .saturating_add(self.coding.prev.capacity());
        match &self.payload {
            SizePayload::Opaque { .. } => base,
            SizePayload::Columnar { columns, .. } => base.saturating_add(
                columns
                    .capacity()
                    .saturating_mul(std::mem::size_of::<ColumnSizer>()),
            ),
        }
    }

    fn push(&mut self, key: &[u8], row: &[u8]) {
        let n = self.coding.n;
        let key_bytes = self.coding.entry_bytes(key);
        let row_opaque = leb_len(row.len()).saturating_add(row.len());
        let switch_to_opaque = match &mut self.payload {
            SizePayload::Opaque { bytes } => {
                *bytes = bytes.saturating_add(row_opaque);
                None
            }
            SizePayload::Columnar {
                columns,
                col_chunks_resident,
                uniform_arity,
                arities,
                arity_chunks_resident,
                opaque_equiv,
            } => match validate_canonical_record(row) {
                Some(k) => {
                    let col_heads = columns.len().saturating_mul(COLUMN_HEAD);
                    let arity_fixed = if uniform_arity.is_none() && n > 0 {
                        VEC_HEAD.saturating_add(*arity_chunks_resident)
                    } else {
                        0
                    };
                    let committed = self
                        .coding
                        .at
                        .saturating_add(self.restarts.saturating_mul(RESTART))
                        .saturating_add(col_heads)
                        .saturating_add(*col_chunks_resident)
                        .saturating_add(arity_fixed);
                    let row_add = key_bytes.saturating_add(columnar_adds(
                        n,
                        columns,
                        ColumnSizer::window_lens,
                        *uniform_arity,
                        arities.staged_len,
                        row,
                        k,
                    ));
                    self.peak_step = self.peak_step.max(committed.saturating_add(row_add));
                    *opaque_equiv = opaque_equiv.saturating_add(row_opaque);

                    if columns.len() < k {
                        columns.reserve_exact(k.saturating_sub(columns.len()));
                        while columns.len() < k {
                            let col_idx = columns.len();
                            let mut col = ColumnSizer::default();
                            col.push_nulls(col_idx, n, &mut self.recent);
                            columns.push(col);
                        }
                    }
                    for_each_canonical_field(row, |c, st, st_len, val| {
                        if let Some(col) = columns.get_mut(c) {
                            col.push_value(c, st, st_len, val, &mut self.recent);
                        }
                    });
                    for (offset, col) in columns
                        .get_mut(k..)
                        .unwrap_or(&mut [])
                        .iter_mut()
                        .enumerate()
                    {
                        col.push_nulls(k.saturating_add(offset), 1, &mut self.recent);
                    }
                    if n == 0 {
                        *uniform_arity = Some(k);
                    } else {
                        match *uniform_arity {
                            Some(u) if u != k => {
                                *uniform_arity = None;
                                arities.push_repeated(u, n, &mut self.recent);
                                arities.push_repeated(k, 1, &mut self.recent);
                            }
                            Some(_) => {}
                            None => arities.push_repeated(k, 1, &mut self.recent),
                        }
                    }
                    for col in columns.iter_mut() {
                        *col_chunks_resident =
                            col_chunks_resident.saturating_add(col.flush_if_full());
                    }
                    *arity_chunks_resident =
                        arity_chunks_resident.saturating_add(arities.flush_if_full());
                    None
                }
                None => Some(opaque_equiv.saturating_add(row_opaque)),
            },
        };
        if let Some(bytes) = switch_to_opaque {
            self.payload = SizePayload::Opaque { bytes };
        }
        if self.coding.entry(key).2.is_some() {
            self.restarts = self.restarts.saturating_add(1);
        }
        self.coding.advance(key);
    }

    fn finish(self) -> usize {
        let base = self
            .coding
            .at
            .saturating_add(self.coding.first.len())
            .saturating_add(self.coding.prev.len())
            .saturating_add(self.restarts.saturating_mul(RESTART))
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS));
        let payload_resident = match self.payload {
            SizePayload::Opaque { bytes } => bytes,
            SizePayload::Columnar {
                columns,
                mut col_chunks_resident,
                uniform_arity,
                arities,
                mut arity_chunks_resident,
                ..
            } => {
                for col in &columns {
                    col_chunks_resident =
                        col_chunks_resident.saturating_add(col.current_chunk_resident());
                }
                let cols_total = columns
                    .len()
                    .saturating_mul(COLUMN_HEAD)
                    .saturating_add(col_chunks_resident);
                let arity_total = if self.coding.n > 0 && uniform_arity.is_none() {
                    arity_chunks_resident =
                        arity_chunks_resident.saturating_add(arities.current_chunk_resident());
                    VEC_HEAD.saturating_add(arity_chunks_resident)
                } else {
                    0
                };
                cols_total.saturating_add(arity_total)
            }
        };
        let final_resident = base.saturating_add(payload_resident);
        final_resident.max(self.peak_step)
    }
}

impl Block for Packed {
    type Making = PackedMaking;
    fn sized(rows: &dyn Rows) -> Result<(usize, Read)> {
        let mut sizer = PackedSizer::default();
        let mut read = Read::default();
        rows.each(&mut |key, row| {
            read.add(key, row);
            sizer.push(key, row);
            Ok(())
        })?;
        Ok((sizer.finish(), read))
    }
    fn first(&self) -> &[u8] {
        &self.first
    }
    fn last(&self) -> &[u8] {
        &self.last
    }
    fn len(&self) -> usize {
        self.n
    }
    /// The restarts bisected for the last whose key sorts before `key`, then the entries after
    /// it, up to the next restart, compared in place: each entry against `key` by the bytes the
    /// key before it matched, never a key rebuilt (no allocation; at most a page of entries).
    fn rank(&self, key: &[u8]) -> Result<usize> {
        let (mut lo, mut hi) = (0usize, self.restarts.len());
        while lo < hi {
            let mid = lo.saturating_add(hi.saturating_sub(lo).checked_shr(1).unwrap_or(0));
            if self.restart_key(mid)?.0 < key {
                lo = mid.saturating_add(1);
            } else {
                hi = mid;
            }
        }
        let Some(from) = lo.checked_sub(1) else {
            return Ok(0);
        };
        let end = self.restarts.get(lo).map_or(self.n, |&(_, i)| i);
        let (first, mut i, mut at) = self.restart_key(from)?;
        // `matched`: the bytes key `i` shares with `key`, which sorts after it.
        let mut matched = common(first, key);
        i = i.saturating_add(1);
        while i < end {
            let shared = read_leb(&self.keys, &mut at)?;
            let len = read_leb(&self.keys, &mut at)?;
            let rest = take(&self.keys, &mut at, len)?;
            // Keys ascend: one that leaves the key before it where that key still matched `key`
            // has the greater byte there; one that keeps more than matched has the lesser.
            if shared < matched {
                return Ok(i);
            }
            if shared == matched {
                let tail = key.get(matched..).unwrap_or(&[]);
                let c = common(rest, tail);
                match (rest.get(c), tail.get(c)) {
                    (None, Some(_)) => {}
                    (Some(a), Some(b)) if a < b => {}
                    _ => return Ok(i),
                }
                matched = matched.saturating_add(c);
            }
            i = i.saturating_add(1);
        }
        Ok(end)
    }

    fn rows(&self, f: &mut RowVisit<'_>) -> Result<()> {
        match &self.payload {
            Payload::Opaque(bytes) => {
                let mut vat = 0usize;
                self.keys(&mut |i, k| {
                    let len = read_leb(bytes, &mut vat)?;
                    let v = take(bytes, &mut vat, len)?;
                    f(i, k, v)
                })
            }
            Payload::Columnar { columns, arities } => {
                if self.n == 0 {
                    return Ok(());
                }
                if columns.is_empty() {
                    return self.keys(&mut |i, k| f(i, k, &[1]));
                }
                let mut reader = ColumnarRowReader::new(
                    columns,
                    arities.as_deref(),
                    #[cfg(test)]
                    Some(&self.column_decompressions),
                );
                let mut stopped = false;
                self.keys(&mut |i, k| {
                    let row = reader.next_row()?;
                    let keep_going = f(i, k, row)?;
                    if !keep_going {
                        stopped = true;
                    }
                    Ok(keep_going)
                })?;
                if !stopped {
                    reader.finish_eof()?;
                }
                Ok(())
            }
        }
    }

    fn column_width(&self) -> Option<usize> {
        match &self.payload {
            Payload::Columnar { columns, .. } => Some(columns.len()),
            Payload::Opaque(_) => None,
        }
    }

    fn uniform_arity(&self) -> bool {
        match &self.payload {
            Payload::Columnar { arities, .. } => arities.is_none(),
            Payload::Opaque(_) => false,
        }
    }

    fn visit_keys(&self, f: &mut KeyVisit<'_>) -> Result<()> {
        self.keys(f)
    }

    fn visit_column(&self, col: usize, f: &mut ColumnVisit<'_>) -> Result<bool> {
        let Payload::Columnar { columns, .. } = &self.payload else {
            return Ok(false);
        };
        let Some(stream) = columns.get(col) else {
            return Ok(true);
        };
        let mut cursor = ColumnCursor::new(
            stream,
            #[cfg(test)]
            self.column_decompressions.get(col),
        );
        for i in 0..self.n {
            let (st, raw) = cursor
                .next_field()?
                .ok_or_else(|| corrupt("column stream ended before row count"))?;
            let val = decode_column_value(st, raw)?;
            f(i, val)?;
        }
        cursor.finish_eof()?;
        Ok(true)
    }

    fn visit_arities(&self, f: &mut dyn FnMut(usize, usize) -> Result<()>) -> Result<bool> {
        let Payload::Columnar { columns, arities } = &self.payload else {
            return Ok(false);
        };
        match arities {
            None => {
                let width = columns.len();
                for i in 0..self.n {
                    f(i, width)?;
                }
            }
            Some(chunks) => {
                let mut cursor = ArityCursor::new(chunks);
                for i in 0..self.n {
                    let arity = cursor
                        .next_arity()?
                        .ok_or_else(|| corrupt("arity stream ended before row count"))?;
                    if arity > columns.len() {
                        return Err(corrupt("row arity exceeds column count"));
                    }
                    f(i, arity)?;
                }
                cursor.finish_eof()?;
            }
        }
        Ok(true)
    }

    fn resident(&self) -> usize {
        let payload_bytes = match &self.payload {
            Payload::Opaque(values) => values.len(),
            Payload::Columnar { columns, arities } => {
                let cols = columns
                    .iter()
                    .fold(0usize, |n, c| n.saturating_add(c.resident()));
                let arity = arities.as_ref().map_or(0, |chunks| {
                    chunks
                        .iter()
                        .fold(VEC_HEAD, |n, c| n.saturating_add(c.resident()))
                });
                cols.saturating_add(arity)
            }
        };
        self.keys
            .len()
            .saturating_add(payload_bytes)
            .saturating_add(self.first.len())
            .saturating_add(self.last.len())
            .saturating_add(self.restarts.len().saturating_mul(RESTART))
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS))
    }
}

/// A change's versions since its generation was made, oldest first (None: removed).
type Versions = Vec<(Ts, Option<Vec<u8>>)>;

/// The newest of `v`'s versions at or before `s`.
fn at(v: &Versions, s: Ts) -> Option<&Option<Vec<u8>>> {
    v.iter().rev().find(|(ts, _)| *ts <= s).map(|(_, r)| r)
}

fn usable<B>(g: &Option<Generation<B>>, s: Ts) -> Option<&Generation<B>> {
    g.as_ref().filter(|g| g.made <= s)
}

/// Immutable blocks as of commit `made`, and the positional deltas since: by block, place in the
/// block's key column, and key.
struct Generation<B> {
    /// Unique in the process: what a cache of its decoded blocks is keyed by.
    id: u64,
    made: Ts,
    blocks: Vec<B>,
    deltas: BTreeMap<(usize, usize, Vec<u8>), Versions>,
    delta_bytes: usize,
    /// The deltas' versions: what a rebuild folds.
    delta_versions: u64,
    /// The bytes its memory source granted its blocks and deltas, each taken before it was built
    /// or applied: never less than [`Generation::resident`].
    grant: Grant,
}

/// Generations made in this process so far: each one's id.
static GENERATIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn next_generation() -> u64 {
    GENERATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl<B: Block> Generation<B> {
    /// The generation of `rows` cut in blocks of `size`, read a row at a time: each row's bytes
    /// taken from `room` before it is kept (compressing staged column chunks as they fill or on
    /// budget pressure, and returning exact saved bytes when a block finishes), and each block's
    /// ends before it is made; refused, what it took goes back with the blocks made (AC-CB.1.2).
    /// With it, what it read.
    #[cfg(test)]
    fn new(made: Ts, rows: &dyn Rows, size: usize, room: &Arc<dyn Source>) -> Result<(Self, Read)> {
        Self::new_with_need(made, rows, size, room).map_err(|(err, _)| err)
    }

    /// Same as [`Self::new`], returning on refusal the exact bytes this build held plus the
    /// refused take so callers waiting for room never thrash below the failed build's grant.
    fn new_with_need(
        made: Ts,
        rows: &dyn Rows,
        size: usize,
        room: &Arc<dyn Source>,
    ) -> std::result::Result<(Self, Read), (LimboError, usize)> {
        // Declared before the blocks, so the blocks go first when a refusal returns early.
        let mut grant = Grant::new(room.clone());
        let mut blocks = Vec::new();
        let mut making = B::Making::default();
        let mut read = Read::default();
        let size = size.max(1);
        let mut block_granted = 0usize;
        let mut refused_need = 0usize;
        let finish_block = |mut making: B::Making,
                            grant: &mut Grant,
                            block_granted: &mut usize,
                            blocks: &mut Vec<B>,
                            refused_need: &mut usize|
         -> Result<()> {
            let mut end = making.ends();
            if let Err(err) = grant.take(end) {
                if matches!(err, LimboError::MemoryBudget(_)) {
                    // Compact staged chunks before giving up on the block's final overhead.
                    let saved = making.compact();
                    if saved > 0 {
                        grant.give(saved);
                        *block_granted = block_granted.saturating_sub(saved);
                        end = making.ends();
                        if let Err(retry_err) = grant.take(end) {
                            *refused_need = grant.bytes.saturating_add(end);
                            return Err(retry_err);
                        }
                    } else {
                        *refused_need = grant.bytes.saturating_add(end);
                        return Err(err);
                    }
                } else {
                    return Err(err);
                }
            }
            *block_granted = block_granted.saturating_add(end);
            let block = making.done()?;
            let actual = block.resident();
            if actual < *block_granted {
                grant.give(block_granted.saturating_sub(actual));
            } else if actual > *block_granted {
                let extra = actual.saturating_sub(*block_granted);
                if let Err(err) = grant.take(extra) {
                    *refused_need = grant.bytes.saturating_add(extra);
                    return Err(err);
                }
            }
            *block_granted = 0;
            blocks.push(block);
            Ok(())
        };
        if let Err(err) = rows.each(&mut |key, row| {
            read.add(key, row);
            let add = making.adds(key, row);
            if let Err(err) = grant.take(add) {
                if matches!(err, LimboError::MemoryBudget(_)) {
                    let saved = making.compact();
                    if saved > 0 {
                        grant.give(saved);
                        block_granted = block_granted.saturating_sub(saved);
                        let retry_add = making.adds(key, row);
                        if let Err(retry_err) = grant.take(retry_add) {
                            refused_need = grant.bytes.saturating_add(retry_add);
                            return Err(retry_err);
                        }
                        block_granted = block_granted.saturating_add(retry_add);
                    } else {
                        refused_need = grant.bytes.saturating_add(add);
                        return Err(err);
                    }
                } else {
                    return Err(err);
                }
            } else {
                block_granted = block_granted.saturating_add(add);
            }
            making.push(key, row);
            let saved = making.flush_full();
            if saved > 0 {
                grant.give(saved);
                block_granted = block_granted.saturating_sub(saved);
            }
            if making.len() >= size {
                let full = std::mem::take(&mut making);
                finish_block(
                    full,
                    &mut grant,
                    &mut block_granted,
                    &mut blocks,
                    &mut refused_need,
                )?;
            }
            Ok(())
        }) {
            return Err((err, refused_need));
        }
        // The rows past the last full block; an empty table's generation still has a block, for
        // its deltas to be filed under.
        if !making.is_empty() || blocks.is_empty() {
            if let Err(err) = finish_block(
                making,
                &mut grant,
                &mut block_granted,
                &mut blocks,
                &mut refused_need,
            ) {
                return Err((err, refused_need));
            }
        }
        let g = Self {
            grant,
            id: next_generation(),
            made,
            blocks,
            deltas: BTreeMap::new(),
            delta_bytes: 0,
            delta_versions: 0,
        };
        Ok((g, read))
    }

    /// Where `key` is filed: its block (the first whose last key is at or after it, else the last)
    /// and its place there.
    fn locate(&self, key: &[u8]) -> Result<(usize, usize)> {
        let at = self.blocks.partition_point(|b| b.last() < key);
        let j = at.min(self.blocks.len().saturating_sub(1));
        let pos = match self.blocks.get(j) {
            Some(b) => b.rank(key)?,
            None => 0,
        };
        Ok((j, pos))
    }

    /// Files change `c`, its bytes taken from the source first (AC-CB.1.1).
    fn apply(&mut self, ts: Ts, c: Change) -> Result<()> {
        self.grant.take(change_bytes(&c))?;
        let (j, pos) = self.locate(&c.key)?;
        self.delta_bytes = self.delta_bytes.saturating_add(change_bytes(&c));
        self.delta_versions = self.delta_versions.saturating_add(1);
        self.deltas
            .entry((j, pos, c.key))
            .or_default()
            .push((ts, c.value));
        Ok(())
    }

    fn resident(&self) -> usize {
        self.blocks
            .iter()
            .fold(self.delta_bytes, |n, b| n.saturating_add(b.resident()))
    }

    fn granted(&self) -> usize {
        self.grant.bytes
    }

    fn rows(&self) -> usize {
        self.blocks
            .iter()
            .fold(0usize, |n, b| n.saturating_add(b.len()))
    }

    /// The rows at `s` (made at or before it), but for the keys in `skip`, into `out`, in key
    /// order: how many delta versions the scan looked at.
    fn scan(&self, s: Ts, skip: &BTreeSet<Vec<u8>>, out: &mut Rowset) -> Result<u64> {
        let mut looked = 0u64;
        for j in 0..self.blocks.len() {
            looked = looked.saturating_add(self.scan_block(j, s, skip, out)?);
        }
        Ok(looked)
    }

    /// The deltas filed under block `j`.
    fn block_deltas(
        &self,
        j: usize,
    ) -> std::collections::btree_map::Range<'_, (usize, usize, Vec<u8>), Versions> {
        self.deltas
            .range((j, 0, Vec::new())..(j.saturating_add(1), 0, Vec::new()))
    }

    /// Block `j`'s rows at `s`, with its deltas, but for the keys in `skip`, into `out`, in key
    /// order: how many delta versions it looked at.
    fn scan_block(
        &self,
        j: usize,
        s: Ts,
        skip: &BTreeSet<Vec<u8>>,
        out: &mut Rowset,
    ) -> Result<u64> {
        let Some(block) = self.blocks.get(j) else {
            return Ok(0);
        };
        let mut looked = 0u64;
        let emit = |k: &[u8], v: &[u8], out: &mut Rowset| {
            if !skip.contains(k) {
                out.push((k.to_vec(), v.to_vec()));
            }
        };
        let mut deltas = self.block_deltas(j).peekable();
        block.rows(&mut |i, k, v| {
            // Inserted keys filed before this row's place, or at it with a smaller key.
            let mut own: Option<&Versions> = None;
            while let Some(((_, pos, dk), versions)) = deltas.peek() {
                if *pos > i || (*pos == i && dk.as_slice() > k) {
                    break;
                }
                looked = looked.saturating_add(1);
                if *pos == i && dk.as_slice() == k {
                    own = Some(*versions);
                } else if let Some(Some(row)) = at(versions, s) {
                    emit(dk, row, out);
                }
                deltas.next();
            }
            match own.and_then(|v| at(v, s)) {
                Some(Some(row)) => emit(k, row, out),
                Some(None) => {}
                None => emit(k, v, out),
            }
            Ok(true)
        })?;
        for ((_, _, dk), versions) in deltas {
            looked = looked.saturating_add(1);
            if let Some(Some(row)) = at(versions, s) {
                emit(dk, row, out);
            }
        }
        Ok(looked)
    }
}

/// The block size, chosen per table from the cost per scanned row measured at each size tried
/// (decision 1, part 6). The sizes tried are the table's row count halved again and again: the
/// first generation is one block, the next tries half the best size's, and each after takes the
/// size of least measured cost, trying its unmeasured half when it is the smallest measured.
#[derive(Default)]
pub struct Sizer {
    /// By size: nanoseconds and rows scanned at it.
    measured: BTreeMap<usize, (u128, u128)>,
    current: Option<usize>,
}

impl Sizer {
    fn cost(&self, size: usize) -> Option<(u128, u128)> {
        self.measured
            .get(&size)
            .copied()
            .filter(|(_, rows)| *rows > 0)
    }

    /// The size to cut a generation of `rows` rows at.
    pub fn size(&mut self, rows: usize) -> usize {
        let size = self.choose(rows);
        self.made(size, rows);
        size
    }

    /// A generation of `rows` rows was cut at `size`: one block of them when fewer, its size its
    /// rows, the size its scans are measured at.
    fn made(&mut self, size: usize, rows: usize) {
        self.current = Some(size.min(rows.max(1)));
    }

    /// The size to cut a generation of at most `rows` rows at: all of them, one block, while no
    /// size is measured.
    fn choose(&self, rows: usize) -> usize {
        let rows = rows.max(1);
        // Least measured cost per row: a*rb < b*ra compares a/ra with b/rb without division.
        let best = self
            .measured
            .iter()
            .filter(|(size, (_, r))| **size <= rows && *r > 0)
            .min_by(|(_, (a, ra)), (_, (b, rb))| a.saturating_mul(*rb).cmp(&b.saturating_mul(*ra)))
            .map(|(size, _)| *size);
        match best {
            None => rows,
            Some(best) => {
                let half = best.checked_shr(1).unwrap_or(0);
                if half > 0 && self.cost(half).is_none() {
                    half
                } else {
                    best
                }
            }
        }
    }

    /// A scan of `rows` rows took `nanos` at the current size.
    pub fn measure(&mut self, nanos: u128, rows: usize) {
        if let Some(size) = self.current {
            let e = self.measured.entry(size).or_insert((0, 0));
            e.0 = e.0.saturating_add(nanos);
            e.1 =
                e.1.saturating_add(u128::try_from(rows).unwrap_or(u128::MAX));
        }
    }

    /// The size generations are cut at now.
    pub fn current(&self) -> Option<usize> {
        self.current
    }
}

/// When a rebuild pays (decision 1, part 6): once the scan time the deltas cost since the last
/// rebuild, as measured, reaches that rebuild's measured time (a rebuild's cost against the cost
/// of not making it, both measured here; not a share of changed rows, not a timer).
#[derive(Default)]
struct Rebuilds {
    last_cost: u128,
    delta_cost: u128,
}

struct State<B> {
    current: Option<Generation<B>>,
    /// The generation before, for snapshots older than the current one (decision 1, part 3).
    previous: Option<Generation<B>>,
    /// Commits from the first to the last were refused by a full queue and no rebuild covers the
    /// last yet: scans of the current generation at or after the first read rows.
    behind: Option<(Ts, Ts)>,
    /// The same for the previous generation, as it stood when it was replaced: the commits it
    /// lacks are as much its own as they were when it was current.
    previous_behind: Option<(Ts, Ts)>,
    sizer: Sizer,
    rebuilds: Rebuilds,
    /// The freshness lag of each record applied, in the caller's ticks, since last taken.
    lags: Vec<u64>,
}

/// The rows a scan falls back to, at the scan's snapshot.
pub trait Rows {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn all(&self) -> Result<Rowset>;
    /// `f` on each row, in key order: what a rebuild reads. From [`Rows::all`] unless the rows
    /// are read a part at a time.
    fn each(&self, f: &mut RowSink<'_>) -> Result<()> {
        for (key, row) in self.all()? {
            f(&key, &row)?;
        }
        Ok(())
    }
}

/// Rows a caller already read, in key order (bytewise, as the copy orders them).
impl Rows for Rowset {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()
            .and_then(|i| <[_]>::get(self, i))
            .map(|(_, v)| v.clone()))
    }
    fn all(&self) -> Result<Rowset> {
        Ok(self.clone())
    }
    fn each(&self, f: &mut RowSink<'_>) -> Result<()> {
        for (key, row) in self {
            f(key, row)?;
        }
        Ok(())
    }
}

/// What a read of a table's rows read: how many, and their keys' and rows' bytes.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Read {
    pub rows: u64,
    pub bytes: u64,
}

impl Read {
    fn add(&mut self, key: &[u8], row: &[u8]) {
        self.rows = self.rows.saturating_add(1);
        self.bytes = self
            .bytes
            .saturating_add(as_u64(key.len()))
            .saturating_add(as_u64(row.len()));
    }
}

/// The bytes one block of `rows` would keep resident ([`Block::resident`]) — or the minimum
/// single-row grant peak if larger — read a row at a time without keeping built chunks in memory;
/// with what it read.
pub fn sized<B: Block>(rows: &dyn Rows) -> Result<(usize, Read)> {
    B::sized(rows)
}

/// Where a scan's rows came from.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct ScanCounts {
    /// Rows from the copy's blocks and deltas.
    pub copy: u64,
    /// Rows read from the row B-tree because the queue held a change to them.
    pub queued: u64,
    /// Scans answered from the rows: no generation answered them exactly.
    pub fallbacks: u64,
    /// Delta versions the scan looked at.
    pub deltas: u64,
}

/// A table's column copy in format `B`: the core both prototypes share.
pub struct Columns<B> {
    feed: Arc<Feed>,
    /// Where its generations' blocks and deltas take their bytes from, each piece before it is
    /// built or applied (AC-CB.1.1).
    room: Arc<dyn Source>,
    state: RwLock<State<B>>,
}

impl<B: Block> Columns<B> {
    /// A copy fed by `feed`, empty until [`Columns::rebuild`] makes its first generation.
    /// Its blocks and deltas take their bytes from `room`.
    pub fn new(feed: Arc<Feed>, room: Arc<dyn Source>) -> Self {
        Self {
            feed,
            room,
            state: RwLock::new(State {
                current: None,
                previous: None,
                behind: None,
                previous_behind: None,
                sizer: Sizer::default(),
                rebuilds: Rebuilds::default(),
                lags: Vec::new(),
            }),
        }
    }

    pub fn feed(&self) -> &Arc<Feed> {
        &self.feed
    }

    /// Applies every queued record to the current generation, in timestamp order, at tick `now`;
    /// how many (none before the first generation, which keeps them queued). The queue is drained under the copy's write lock, so a scan sees each record in
    /// the queue or in the copy.
    pub fn catch_up(&self, now: u64) -> Result<usize> {
        let mut st = self.state.write();
        // No generation yet: the queue is kept for the first, which applies what came after the
        // snapshot it is made from (CS.5: a copy made while commits run misses none of them).
        if st.current.is_none() {
            return Ok(0);
        }
        let mut q = self.feed.queue.lock();
        let records: Vec<Queued> = q.records.drain(..).collect();
        let freed = std::mem::take(&mut q.bytes);
        if let Some((first, last)) = q.lost.take() {
            st.behind = Some(
                st.behind
                    .map_or((first, last), |(f, l)| (f.min(first), l.max(last))),
            );
        }
        drop(q);
        self.feed.released(freed);
        let n = records.len();
        let st = &mut *st;
        // A change the source refuses room for isn't applied: the copy is behind from its commit
        // on (scans after it read the rows), and the refusal is the caller's (AC-CB.1.1).
        let mut refused = None;
        for r in records {
            st.lags.push(now.saturating_sub(r.at));
            if let Some(g) = st.current.as_mut() {
                if r.ts > g.made && refused.is_none() {
                    for c in r.changes {
                        if let Err(e) = g.apply(r.ts, c) {
                            refused = Some(e);
                            break;
                        }
                    }
                }
                if refused.is_some() && r.ts > g.made {
                    st.behind = Some(
                        st.behind
                            .map_or((r.ts, r.ts), |(f, l)| (f.min(r.ts), l.max(r.ts))),
                    );
                }
            }
        }
        match refused {
            Some(e) => Err(e),
            None => Ok(n),
        }
    }

    /// Whether a rebuild pays now (see [`Rebuilds`]); always, before the first generation or while
    /// the copy is behind.
    pub fn wants_rebuild(&self) -> bool {
        let st = self.state.read();
        st.current.is_none()
            || st.behind.is_some()
            || (st.rebuilds.delta_cost >= st.rebuilds.last_cost
                && st.current.as_ref().is_some_and(|g| g.delta_versions > 0))
    }

    /// Makes a new generation from `rows`, the tree's rows at snapshot `made`, read a row at a
    /// time as its blocks are made, outside the copy's lock; the time this takes is the caller's
    /// to give [`Columns::rebuilt`]. Changes after `made` already applied are carried over; the
    /// generation replaced is kept for older snapshots. What it read of `rows`.
    pub fn rebuild(&self, made: Ts, rows: &dyn Rows, now: u64) -> Result<Read> {
        self.rebuild_with_need(made, rows, now)
            .map_err(|(err, _)| err)
    }

    /// Same as [`Self::rebuild`], returning on refusal the exact bytes the failed generation held
    /// plus its refused take so [`super::columns_sql`] can wait for strictly more room.
    pub(crate) fn rebuild_with_need(
        &self,
        made: Ts,
        rows: &dyn Rows,
        now: u64,
    ) -> std::result::Result<Read, (LimboError, usize)> {
        // The rows are not counted until read: every size measured is a candidate.
        let size = self.state.read().sizer.choose(usize::MAX);
        let (mut g, read) = Generation::<B>::new_with_need(made, rows, size, &self.room)?;
        // Records committed up to now go to the old generation first, so it still answers every
        // snapshot before `made`.
        self.catch_up(now).map_err(|err| (err, 0))?;
        let mut st = self.state.write();
        // Its changes after `made` are carried over before anything is replaced: one refused
        // leaves the copy as it was (AC-CB.1.2).
        if let Some(old) = st.current.as_ref() {
            for ((_, _, key), versions) in &old.deltas {
                for (ts, value) in versions.iter().filter(|(ts, _)| *ts > made) {
                    let change = Change {
                        key: key.clone(),
                        value: value.clone(),
                    };
                    let add = change_bytes(&change);
                    if let Err(err) = g.apply(*ts, change) {
                        let need = g.granted().saturating_add(add);
                        return Err((err, need));
                    }
                }
            }
        }
        st.sizer.made(size, g.rows());
        if let Some(old) = st.current.take() {
            st.previous = Some(old);
            st.previous_behind = st.behind;
        }
        st.current = Some(g);
        // Records the generation already holds (queued before its first, at or before `made`)
        // leave the queue: only later ones are read from the rows or applied; commits the queue
        // lost at or before `made` are in it too.
        {
            let mut q = self.feed.queue.lock();
            q.records.retain(|r| r.ts > made);
            q.lost = q
                .lost
                .filter(|(_, last)| *last > made)
                .map(|(first, last)| (first.max(made.saturating_add(1)), last));
            let kept = q.records.iter().fold(0usize, |n, r| {
                r.changes
                    .iter()
                    .fold(n, |n, c| n.saturating_add(change_bytes(c)))
            });
            let freed = q.bytes.saturating_sub(kept);
            q.bytes = kept;
            drop(q);
            self.feed.released(freed);
        }
        // Commits lost after `made` are missing from the new generation too: it answers no
        // snapshot after `made` until the next rebuild.
        st.behind = st
            .behind
            .filter(|(_, last)| *last > made)
            .map(|(first, last)| (first.max(made.saturating_add(1)), last));
        st.rebuilds.delta_cost = 0;
        Ok(read)
    }

    /// The last rebuild took `nanos`, its read of the rows included.
    pub fn rebuilt(&self, nanos: u128) {
        self.state.write().rebuilds.last_cost = nanos;
    }

    /// The generation that answers snapshot `s` exactly, and the keys the queue holds at or
    /// before `s` (read from the rows instead); None when none does, and the scan reads rows.
    fn pick<'a>(&self, st: &'a State<B>, s: Ts) -> Option<(&'a Generation<B>, BTreeSet<Vec<u8>>)> {
        let queue = self.feed.queue.lock();
        let lost = queue.lost.is_some_and(|(first, _)| first <= s);
        // The current generation answers every snapshot from its making on; the previous one,
        // those before the current's making (it was caught up to it before it was replaced), each
        // but for the commits it lacks.
        let (g, behind) = match usable(&st.current, s) {
            Some(g) => (Some(g), st.behind),
            None => (usable(&st.previous, s), st.previous_behind),
        };
        let behind = behind.is_some_and(|(first, _)| first <= s);
        let g = g.filter(|_| !behind && !lost)?;
        let mut skip = BTreeSet::new();
        if st.current.as_ref().is_some_and(|c| c.made <= s) {
            for r in queue.records.iter().filter(|r| r.ts <= s) {
                for c in &r.changes {
                    skip.insert(c.key.clone());
                }
            }
        }
        Some((g, skip))
    }

    /// The rows at snapshot `s`, in key order; `rows` the row B-tree at `s`. Never waits for the
    /// copy: what it hasn't applied yet is read from the rows.
    pub fn scan(&self, s: Ts, rows: &dyn Rows) -> Result<(Rowset, ScanCounts)> {
        let st = self.state.read();
        let mut counts = ScanCounts::default();
        let Some((g, skip)) = self.pick(&st, s) else {
            counts.fallbacks = 1;
            return Ok((rows.all()?, counts));
        };
        let mut out = Vec::new();
        counts.deltas = g.scan(s, &skip, &mut out)?;
        counts.copy = u64::try_from(out.len()).unwrap_or(u64::MAX);
        if skip.is_empty() {
            return Ok((out, counts));
        }
        let mut fresh = Vec::new();
        for key in skip {
            if let Some(v) = rows.get(&key)? {
                fresh.push((key, v));
            }
        }
        counts.queued = u64::try_from(fresh.len()).unwrap_or(u64::MAX);
        let mut merged = Vec::with_capacity(out.len().saturating_add(fresh.len()));
        let mut a = out.into_iter().peekable();
        let mut b = fresh.into_iter().peekable();
        loop {
            let take_a = match (a.peek(), b.peek()) {
                (Some(x), Some(y)) => x.0 < y.0,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            let next = if take_a { a.next() } else { b.next() };
            if let Some(row) = next {
                merged.push(row);
            }
        }
        Ok((merged, counts))
    }

    /// A scan of the copy took `nanos` (the caller's clock): charged to the block size it was cut
    /// at and, by the share of what it looked at that were deltas, to the deltas.
    pub fn measured(&self, nanos: u128, c: &ScanCounts) {
        if c.fallbacks > 0 {
            return;
        }
        let mut st = self.state.write();
        let rows = usize::try_from(c.copy).unwrap_or(usize::MAX);
        st.sizer.measure(nanos, rows);
        let seen = u128::from(c.copy.saturating_add(c.deltas));
        if seen > 0 {
            let share = nanos
                .saturating_mul(u128::from(c.deltas))
                .checked_div(seen)
                .unwrap_or(0);
            st.rebuilds.delta_cost = st.rebuilds.delta_cost.saturating_add(share);
        }
    }

    /// A vectorized scan ([`scan::Plan`]) over a table of `rows` rows took `nanos`: charged to
    /// the block size it was cut at, per row of the table, so the granules its summaries skipped
    /// count for the size that let them be skipped (decision 1, part 6).
    pub fn measured_scan(&self, nanos: u128, rows: usize) {
        self.state.write().sizer.measure(nanos, rows);
    }

    /// The copy's resident bytes: its generations' blocks and deltas, and the queue.
    pub fn resident(&self) -> usize {
        self.blocks_resident()
            .saturating_add(self.feed.queued_bytes())
    }

    /// Its generations' resident bytes, blocks and deltas: what the copy holds beside its queue.
    pub fn blocks_resident(&self) -> usize {
        let st = self.state.read();
        let g = |g: &Option<Generation<B>>| g.as_ref().map_or(0, Generation::resident);
        g(&st.current).saturating_add(g(&st.previous))
    }

    /// The bytes its memory source granted its generations' blocks and deltas: never less than
    /// [`Columns::blocks_resident`] (AC-CB.1.1).
    pub fn granted(&self) -> usize {
        let st = self.state.read();
        let g = |g: &Option<Generation<B>>| g.as_ref().map_or(0, Generation::granted);
        g(&st.current).saturating_add(g(&st.previous))
    }

    /// The current generation's rows in blocks, its block size, and its block count.
    pub fn shape(&self) -> (usize, Option<usize>, usize) {
        let st = self.state.read();
        let rows = st.current.as_ref().map_or(0, Generation::rows);
        let blocks = st.current.as_ref().map_or(0, |g| g.blocks.len());
        (rows, st.sizer.current(), blocks)
    }

    /// The freshness lags of the records applied since last taken, in the caller's ticks.
    pub fn take_lags(&self) -> Vec<u64> {
        std::mem::take(&mut self.state.write().lags)
    }

    /// Drops the previous generation once no open snapshot is older than the current one's
    /// making (`oldest`: the clock's low watermark).
    pub fn release(&self, oldest: Ts) {
        let mut st = self.state.write();
        if st.current.as_ref().is_some_and(|g| g.made <= oldest) {
            st.previous = None;
            st.previous_behind = None;
        }
    }

    /// What the planner costs the copy by at snapshot `s` (G11 step 5,
    /// `translate::optimizer::column_path`): whether a generation answers `s` exactly, by the
    /// rule every scan of the copy reads by (`Columns::pick`); the rows that generation holds;
    /// the distinct keys the queue holds at or before `s`, read from the rows; and the copy's
    /// measured nanoseconds per row of the table at its current block size, as its scans charge
    /// it ([`Columns::measured`], [`Columns::measured_scan`]; None before a scan at that size).
    pub fn plan_view(&self, s: Ts) -> PlanView {
        let st = self.state.read();
        let picked = self.pick(&st, s);
        let nanos_per_row = st
            .sizer
            .current
            .and_then(|size| st.sizer.cost(size))
            .map(|(nanos, rows)| nanos as f64 / rows as f64);
        PlanView {
            exact: picked.is_some(),
            rows: picked.as_ref().map_or(0, |(g, _)| g.rows()),
            queued: picked.as_ref().map_or(0, |(_, skip)| skip.len()),
            nanos_per_row,
        }
    }
}

/// The copy at one snapshot, as the planner costs it ([`Columns::plan_view`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PlanView {
    pub exact: bool,
    pub rows: usize,
    pub queued: usize,
    pub nanos_per_row: Option<f64>,
}

/// Where prototype B keeps its file, outside the redo log.
pub trait Shelf: Send + Sync {
    /// Replaces the file's bytes, durably.
    fn put(&self, bytes: &[u8]) -> Result<()>;
    fn get(&self) -> Result<Option<Vec<u8>>>;
}

/// A shelf in memory, for tests.
#[derive(Default)]
pub struct MemShelf(Mutex<Option<Vec<u8>>>);

impl Shelf for MemShelf {
    fn put(&self, bytes: &[u8]) -> Result<()> {
        *self.0.lock() = Some(bytes.to_vec());
        Ok(())
    }
    fn get(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.0.lock().clone())
    }
}

/// A shelf in a file: written beside, flushed, then renamed over.
pub struct FileShelf {
    path: std::path::PathBuf,
}

impl FileShelf {
    pub fn new(path: std::path::PathBuf) -> Self {
        Self { path }
    }
}

fn io(what: &str, e: std::io::Error) -> LimboError {
    LimboError::InternalError(format!("column copy: {what}: {e}"))
}

impl Shelf for FileShelf {
    fn put(&self, bytes: &[u8]) -> Result<()> {
        use std::io::Write;
        let mut next = self.path.clone().into_os_string();
        next.push(".next");
        let next = std::path::PathBuf::from(next);
        let mut f = std::fs::File::create(&next).map_err(|e| io("create", e))?;
        f.write_all(bytes).map_err(|e| io("write", e))?;
        f.sync_all().map_err(|e| io("flush", e))?;
        std::fs::rename(&next, &self.path).map_err(|e| io("rename", e))
    }
    fn get(&self) -> Result<Option<Vec<u8>>> {
        match std::fs::read(&self.path) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io("read", e)),
        }
    }
}

const SHELF_MAGIC_V1: &[u8; 4] = b"ACC1";
const SHELF_MAGIC_V2: &[u8; 4] = b"ACC2";

impl Columns<Packed> {
    #[cfg(test)]
    pub(crate) fn total_column_decompressions(&self, col: usize) -> u64 {
        let st = self.state.read();
        let sum = |g: &Option<Generation<Packed>>| {
            g.as_ref().map_or(0u64, |gen| {
                gen.blocks
                    .iter()
                    .fold(0u64, |n, b| n.saturating_add(b.column_decompressions(col)))
            })
        };
        sum(&st.current).saturating_add(sum(&st.previous))
    }

    #[cfg(test)]
    pub(crate) fn current_column_has_lz4(&self, col: usize) -> bool {
        self.state
            .read()
            .current
            .as_ref()
            .is_some_and(|g| g.blocks.iter().any(|b| b.column_has_lz4(col)))
    }

    #[cfg(test)]
    pub(crate) fn current_column_all_raw(&self, col: usize) -> bool {
        self.state
            .read()
            .current
            .as_ref()
            .is_some_and(|g| !g.blocks.is_empty() && g.blocks.iter().all(|b| b.column_all_raw(col)))
    }

    /// Writes the current generation and its deltas, with every commit applied up to `ts` (call
    /// with the database's newest commit, none in flight: at a checkpoint or a close).
    pub fn persist(&self, ts: Ts, shelf: &dyn Shelf, now: u64) -> Result<()> {
        self.catch_up(now)?;
        let st = self.state.read();
        let Some(g) = st.current.as_ref() else {
            return Ok(());
        };
        if st.behind.is_some() {
            return Ok(());
        }
        let mut out = SHELF_MAGIC_V2.to_vec();
        out.extend_from_slice(&ts.to_le_bytes());
        out.extend_from_slice(&g.made.to_le_bytes());
        push_leb(&mut out, g.blocks.len());
        for b in &g.blocks {
            b.encode(&mut out);
        }
        let versions = g
            .deltas
            .values()
            .fold(0usize, |n, v| n.saturating_add(v.len()));
        push_leb(&mut out, versions);
        for ((_, _, key), vs) in &g.deltas {
            for (vts, value) in vs {
                out.extend_from_slice(&vts.to_le_bytes());
                push_leb(&mut out, key.len());
                out.extend_from_slice(key);
                match value {
                    Some(v) => {
                        out.push(1);
                        push_leb(&mut out, v.len());
                        out.extend_from_slice(v);
                    }
                    None => out.push(0),
                }
            }
        }
        shelf.put(&out)
    }

    /// The copy `shelf` holds, if it is current as of `newest` (the database's newest commit at
    /// open): every commit up to it applied. Else None: the caller rebuilds from the rows, as a
    /// checkpoint may have cut the redo that held the changes after it.
    /// Its blocks take their bytes from `room`, each before it is decoded.
    pub fn reopen(
        feed: Arc<Feed>,
        room: Arc<dyn Source>,
        shelf: &dyn Shelf,
        newest: Ts,
    ) -> Result<Option<Self>> {
        let Some(bytes) = shelf.get()? else {
            return Ok(None);
        };
        let mut at = 0usize;
        let magic = take(&bytes, &mut at, SHELF_MAGIC_V2.len())?;
        if magic != SHELF_MAGIC_V1 && magic != SHELF_MAGIC_V2 {
            return Err(corrupt("not a column copy's file"));
        }
        let u64_at = |at: &mut usize| -> Result<u64> {
            let b = take(&bytes, at, 8)?;
            let arr: [u8; 8] = b.try_into().map_err(|_| corrupt("a short timestamp"))?;
            Ok(u64::from_le_bytes(arr))
        };
        let ts = u64_at(&mut at)?;
        if ts != newest {
            return Ok(None);
        }
        let made = u64_at(&mut at)?;
        let n = read_leb(&bytes, &mut at)?;
        if n > bytes.len().saturating_sub(at) {
            return Err(corrupt("block count exceeds remaining bytes"));
        }
        let mut grant = Grant::new(room.clone());
        let mut blocks = Vec::new();
        for _ in 0..n {
            grant.take(Packed::known_size(&bytes, at)?)?;
            blocks.push(Packed::decode(&bytes, &mut at)?);
        }
        let mut g = Generation {
            grant,
            id: next_generation(),
            made,
            blocks,
            deltas: BTreeMap::new(),
            delta_bytes: 0,
            delta_versions: 0,
        };
        let versions = read_leb(&bytes, &mut at)?;
        if versions > bytes.len().saturating_sub(at) {
            return Err(corrupt("delta version count exceeds remaining bytes"));
        }
        for _ in 0..versions {
            let vts = u64_at(&mut at)?;
            let kl = read_leb(&bytes, &mut at)?;
            let key = take(&bytes, &mut at, kl)?.to_vec();
            let flag = take(&bytes, &mut at, 1)?;
            let value = match flag {
                [1] => {
                    let vl = read_leb(&bytes, &mut at)?;
                    Some(take(&bytes, &mut at, vl)?.to_vec())
                }
                [0] => None,
                _ => return Err(corrupt("invalid delta presence flag")),
            };
            g.apply(vts, Change { key, value })?;
        }
        if at != bytes.len() {
            return Err(corrupt("trailing bytes in column copy file"));
        }
        let copy = Self::new(feed, room);
        copy.state.write().current = Some(g);
        Ok(Some(copy))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::versioned::blink::{Comparator, Descender};
    use crate::storage::versioned::disk::Simulated;
    use crate::storage::versioned::durable::Database;
    use crate::storage::versioned::version::Snapshot;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Instant;

    fn cmp() -> Comparator {
        Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
    }

    struct At<'a> {
        db: &'a Database,
        snap: &'a Snapshot,
    }

    impl Rows for At<'_> {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            self.db.get(&mut Descender::new(), self.snap, 0, key)
        }
        fn all(&self) -> Result<Rowset> {
            self.db
                .scan(&mut Descender::new(), self.snap, 0, None, usize::MAX)
        }
    }

    fn rng(x: &mut u64) -> u64 {
        *x ^= *x << 13;
        *x ^= *x >> 7;
        *x ^= *x << 17;
        *x
    }

    fn rebuild<B: Block>(db: &Database, copy: &Columns<B>, tick: u64) {
        let t = Instant::now();
        let snap = db.snapshot().unwrap();
        let rows = At { db, snap: &snap }.all().unwrap();
        copy.rebuild(snap.start, &rows, tick).unwrap();
        db.close_snapshot(snap);
        copy.rebuilt(t.elapsed().as_nanos());
    }

    /// Runs `f` when dropped, so a thread that fails still lets the others end (a failed assert
    /// ends the test instead of leaving it waiting).
    struct OnDrop<F: FnMut()>(F);

    impl<F: FnMut()> Drop for OnDrop<F> {
        fn drop(&mut self) {
            (self.0)();
        }
    }

    /// What the scans counted across a run.
    #[derive(Default, Debug)]
    struct Seen {
        scans: u64,
        from_copy: u64,
        with_deltas: u64,
        with_queued: u64,
        fallbacks: u64,
        old_snapshots: u64,
    }

    /// T-CB.1.1, T-CB.1.2: a copy whose source has room for one generation and a half, built, fed
    /// and built again. Expect: each format's bytes before a block is made equal what the made
    /// block keeps resident; at every step the source holds exactly the bytes granted the
    /// generations and the queue, the generations never more than granted; a build refused part
    /// way gives back all it took and leaves the copy as it was; all given back when it goes.
    /// W3C-2a (CLAUDE.md §2, AC-CB.1.1): a table's rows whose reading takes their bytes from the
    /// copy's own memory source while they are held, the source's room the table's block and one
    /// row. Expect: the rebuild succeeds, granted exactly its block, every row given back; its
    /// scans give the rows. Holding the rows all at once beside the block would not fit.
    #[test]
    fn w3c2a_a_rebuild_holds_its_blocks_and_one_row_never_the_table() {
        use crate::storage::versioned::memory::Capped;
        struct Held<'a> {
            rows: &'a Rowset,
            room: &'a Capped,
            /// Bytes [`Rows::all`] took: held while its answer is, to the end.
            all: std::cell::Cell<u64>,
        }
        impl Rows for Held<'_> {
            fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
                self.rows.get(key)
            }
            fn all(&self) -> Result<Rowset> {
                let bytes = self
                    .rows
                    .iter()
                    .map(|(k, v)| as_u64(k.len() + v.len()))
                    .sum();
                self.room.take("rows", bytes)?;
                self.all.set(self.all.get() + bytes);
                Ok(self.rows.clone())
            }
            fn each(&self, f: &mut RowSink<'_>) -> Result<()> {
                for (k, v) in self.rows {
                    let bytes = as_u64(k.len() + v.len());
                    self.room.take("rows", bytes)?;
                    let done = f(k, v);
                    self.room.give(bytes);
                    done?;
                }
                Ok(())
            }
        }
        impl Drop for Held<'_> {
            fn drop(&mut self) {
                self.room.give(self.all.get());
            }
        }
        let rows: Rowset = (0u32..2_000)
            .map(|i| {
                (
                    i.to_be_bytes().to_vec(),
                    vec![3u8; 40 + usize::try_from(i % 50).unwrap()],
                )
            })
            .collect();
        let row_most = rows.iter().map(|(k, v)| k.len() + v.len()).max().unwrap();
        let table: usize = rows.iter().map(|(k, v)| k.len() + v.len()).sum();
        let block = Packed::bytes(&rows);
        let limit = as_u64(block + row_most);
        assert!(
            as_u64(table + block) > limit,
            "the rows at once must not fit"
        );
        let room = Arc::new(Capped::new(limit));
        let feed = Arc::new(Feed::new(7, room.clone(), Box::new(|| 0)));
        let copy = Columns::<Packed>::new(feed, room.clone());
        let held = Held {
            rows: &rows,
            room: &room,
            all: std::cell::Cell::new(0),
        };
        let read = copy.rebuild(1, &held, 0).unwrap();
        assert_eq!(read.rows, as_u64(rows.len()));
        assert_eq!(read.bytes, as_u64(table));
        assert_eq!(copy.granted(), block);
        assert_eq!(room.held(), as_u64(block));
        let (got, counts) = copy.scan(1, &held).unwrap();
        assert_eq!(counts.fallbacks, 0);
        assert_eq!(got, rows);
        drop(held);
        drop(copy);
        assert_eq!(room.held(), 0);
    }

    #[test]
    fn cb1_blocks_are_granted_before_they_are_built() {
        let rows: Rowset = (0u32..600)
            .map(|i| {
                (
                    i.to_be_bytes().to_vec(),
                    vec![7u8; usize::try_from(i % 37).unwrap()],
                )
            })
            .collect();
        let empty: &[(Vec<u8>, Vec<u8>)] = &[];
        for chunk in rows.chunks(64).chain([empty]) {
            assert_eq!(Plain::bytes(chunk), Plain::make(chunk).unwrap().resident());
            assert_eq!(
                Packed::bytes(chunk),
                Packed::make(chunk).unwrap().resident()
            );
        }
        let whole = as_u64(Plain::bytes(&rows));
        let room = Arc::new(crate::storage::versioned::memory::Capped::new(
            whole + whole / 2,
        ));
        let feed = Arc::new(Feed::new(7, room.clone(), Box::new(|| 0)));
        let copy = Columns::<Plain>::new(feed.clone(), room.clone());
        let check = |label: &str| {
            assert!(copy.blocks_resident() <= copy.granted(), "{label}");
            assert_eq!(
                room.held(),
                as_u64(copy.granted() + feed.queued_bytes()),
                "{label}"
            );
        };
        check("empty");
        copy.rebuild(1, &rows, 0).unwrap();
        check("built");
        assert_eq!(copy.granted(), copy.blocks_resident());
        feed.offer(
            2,
            &[Op::Put {
                tree: 7,
                key: vec![9; 5],
                value: vec![1; 40],
            }],
        );
        check("queued");
        copy.catch_up(0).unwrap();
        check("applied");
        let before = copy.granted();
        let refused = copy.rebuild(3, &rows, 0);
        assert!(
            matches!(&refused, Err(LimboError::MemoryBudget(full)) if full.what == BLOCKS),
            "{refused:?}"
        );
        check("refused");
        assert_eq!(copy.granted(), before);
        assert_eq!(copy.shape().0, rows.len());
        drop(copy);
        assert_eq!(room.held(), 0);
    }

    /// T-CS.5.10: a feed whose memory source has room for one record, offered two. Expect: the
    /// first record's bytes held by the source, the second lost, not queued; all given back when
    /// the feed goes.
    #[test]
    fn cs5_a_feeds_queue_takes_from_its_memory_source() {
        let room = Arc::new(crate::storage::versioned::memory::Capped::new(3));
        let feed = Feed::new(7, room.clone(), Box::new(|| 0));
        let put = |k: u8| Op::Put {
            tree: 7,
            key: vec![k],
            value: vec![k, k],
        };
        feed.offer(1, &[put(1)]);
        feed.offer(2, &[put(2)]);
        assert_eq!(room.held(), 3);
        assert_eq!(feed.queued_bytes(), 3);
        assert_eq!(
            feed.counts(),
            FeedCounts {
                offered: 1,
                lost: 1,
                put_bytes: 6,
            }
        );
        drop(feed);
        assert_eq!(room.held(), 0);
    }

    /// Writers commit puts and removes on one tree while the copy's worker applies the feed and
    /// rebuilds when it pays, and a reader scans the copy at fresh snapshots and at snapshots held
    /// across rebuilds: every scan equals the rows at its snapshot.
    fn scans_equal_rows<B: Block>(bound: usize, seed: u64) -> Seen {
        let db = Database::open(Arc::new(Simulated::new(seed, 1).unwrap()), 4_000, 1, cmp).unwrap();
        let ticks = Arc::new(AtomicU64::new(0));
        let t2 = ticks.clone();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::try_from(bound).unwrap_or(u64::MAX)),
            Box::new(move || t2.fetch_add(1, Ordering::Relaxed)),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<B>::new(feed, crate::storage::versioned::memory::machine());
        // Rows before the copy's first generation.
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..200u16 {
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &[1; 8])
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy, 0);
        let stop = AtomicBool::new(false);
        let writers_left = AtomicU64::new(4);
        let mut seen = Seen::default();
        std::thread::scope(|sc| {
            for w in 0..4u64 {
                let db = &db;
                let writers_left = &writers_left;
                sc.spawn(move || {
                    let _left = OnDrop(|| {
                        writers_left.fetch_sub(1, Ordering::AcqRel);
                    });
                    let mut x = seed.wrapping_mul(31).wrapping_add(w) | 1;
                    let mut d = Descender::new();
                    for _ in 0..300 {
                        let mut t = db.begin().unwrap();
                        let mut ok = true;
                        for _ in 0..1 + rng(&mut x) % 4 {
                            let k = u16::try_from(rng(&mut x) % 400).unwrap().to_be_bytes();
                            let r = if rng(&mut x).is_multiple_of(4) {
                                db.remove(&mut d, &mut t, 0, &k).map(|_| ())
                            } else {
                                let v = rng(&mut x).to_le_bytes();
                                db.put(&mut d, &mut t, 0, &k, &v).map(|_| ())
                            };
                            if r.is_err() {
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            db.commit(t, &mut d, db.lane(), false).unwrap();
                        } else {
                            db.abort(t, &mut d).unwrap();
                        }
                    }
                });
            }
            let (db, copy, stop, ticks) = (&db, &copy, &stop, &ticks);
            sc.spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let now = ticks.load(Ordering::Relaxed);
                    copy.catch_up(now).unwrap();
                    if copy.wants_rebuild() {
                        rebuild(db, copy, now);
                    }
                    copy.release(db.v.clock.low_watermark());
                    std::thread::yield_now();
                }
            });
            let _stop = OnDrop(|| stop.store(true, Ordering::Release));
            let mut held: Vec<Snapshot> = Vec::new();
            let mut x = seed | 1;
            loop {
                let done = writers_left.load(Ordering::Acquire) == 0;
                let snap = db.snapshot().unwrap();
                let mut check = |snap: &Snapshot, old: bool| {
                    let rows = At { db, snap };
                    let t = Instant::now();
                    let (got, c) = copy.scan(snap.start, &rows).unwrap();
                    copy.measured(t.elapsed().as_nanos(), &c);
                    assert_eq!(got, rows.all().unwrap(), "a scan at {}", snap.start);
                    seen.scans += 1;
                    seen.from_copy += u64::from(c.fallbacks == 0);
                    seen.with_deltas += u64::from(c.deltas > 0);
                    seen.with_queued += u64::from(c.queued > 0);
                    seen.fallbacks += c.fallbacks;
                    seen.old_snapshots += u64::from(old && c.fallbacks == 0);
                };
                check(&snap, false);
                if rng(&mut x).is_multiple_of(8) && held.len() < 4 {
                    held.push(snap);
                } else {
                    db.close_snapshot(snap);
                }
                if !held.is_empty() && rng(&mut x).is_multiple_of(3) {
                    let i = usize::try_from(rng(&mut x)).unwrap() % held.len();
                    let s = held.swap_remove(i);
                    check(&s, true);
                    db.close_snapshot(s);
                }
                if done {
                    break;
                }
            }
            for s in held {
                db.close_snapshot(s);
            }
        });
        seen
    }

    /// Do: under concurrent writes, scan prototype A's copy at each snapshot. Expect: each scan
    /// equals the rows at its snapshot, most answered by the copy, some with deltas and some with
    /// queued changes read from the rows (T-CS.2.1).
    #[test]
    fn cs2_scan_at_each_snapshot_equals_rows_plain() {
        let seen = scans_equal_rows::<Plain>(usize::MAX, 7);
        assert!(seen.from_copy > 0 && seen.with_deltas > 0, "{seen:?}");
    }

    /// Do: the same with prototype B's compressed blocks. Expect: the same (T-CS.2.1).
    #[test]
    fn cs2_scan_at_each_snapshot_equals_rows_packed() {
        let seen = scans_equal_rows::<Packed>(usize::MAX, 11);
        assert!(seen.from_copy > 0 && seen.with_deltas > 0, "{seen:?}");
    }

    /// Do: the same with a queue too small for most records (the full-queue nemesis). Expect:
    /// commits are never refused, the copy goes behind, scans read rows while it is, and every
    /// scan still equals the rows at its snapshot (T-CS.2.2).
    #[test]
    fn cs2_full_queue_falls_back_to_rows_and_stays_exact() {
        for seed in [3, 5] {
            let seen = scans_equal_rows::<Plain>(24, seed);
            assert!(seen.scans > 0, "{seen:?}");
            let seen = scans_equal_rows::<Packed>(24, seed);
            assert!(seen.scans > 0, "{seen:?}");
        }
    }

    /// Do: commit through a copy kept by B, persist it at the newest commit, reopen it from its
    /// shelf at that commit and at a later one. Expect: at the same commit it is reused and scans
    /// equal the rows; at a later one it is refused, for a rebuild (T-CS.2.3).
    #[test]
    fn cs2_packed_copy_reused_at_open_only_when_current() {
        let db = Database::open(Arc::new(Simulated::new(9, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<Packed>::new(feed, crate::storage::versioned::memory::machine());
        rebuild(&db, &copy, 0);
        let mut d = Descender::new();
        for round in 0..3u8 {
            let mut t = db.begin().unwrap();
            for k in 0..60u8 {
                if (k + round) % 5 == 0 {
                    db.remove(&mut d, &mut t, 0, &[k]).unwrap();
                } else {
                    db.put(&mut d, &mut t, 0, &[k], &[round, k]).unwrap();
                }
            }
            db.commit(t, &mut d, db.lane(), false).unwrap();
        }
        let shelf = MemShelf::default();
        copy.persist(db.newest(), &shelf, 0).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        let again = Columns::<Packed>::reopen(
            feed.clone(),
            crate::storage::versioned::memory::machine(),
            &shelf,
            db.newest(),
        )
        .unwrap()
        .expect("current");
        let snap = db.snapshot().unwrap();
        let rows = At {
            db: &db,
            snap: &snap,
        };
        let (got, c) = again.scan(snap.start, &rows).unwrap();
        assert_eq!(got, rows.all().unwrap());
        assert_eq!(c.fallbacks, 0);
        assert!(c.deltas > 0);
        db.close_snapshot(snap);
        let stale = Columns::<Packed>::reopen(
            feed,
            crate::storage::versioned::memory::machine(),
            &shelf,
            db.newest() + 1,
        )
        .unwrap();
        assert!(stale.is_none());
    }

    /// Do: decode a packed block's bytes cut short, and a shelf of foreign bytes. Expect: typed
    /// refusals, no panic (hostile input).
    #[test]
    fn cs2_packed_refuses_damaged_bytes() {
        let rows: Vec<_> = (0..20u8).map(|k| (vec![k, k], vec![k; 3])).collect();
        let b = Packed::make(&rows).unwrap();
        let mut bytes = Vec::new();
        b.encode(&mut bytes);
        for cut in 0..bytes.len() {
            assert!(Packed::decode(&bytes[..cut], &mut 0).is_err());
        }
        let shelf = MemShelf::default();
        shelf.put(b"nope").unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        assert!(Columns::<Packed>::reopen(
            feed,
            crate::storage::versioned::memory::machine(),
            &shelf,
            0
        )
        .is_err());
    }

    /// Do: give the sizer measurements where half the size costs less per row, then where it
    /// costs more. Expect: it moves to the cheaper half, then stays at the best measured size; no
    /// size it picks is other than the row count halved (CS.2, decision 1 part 6).
    #[test]
    fn cs2_block_size_follows_measured_cost() {
        let mut s = Sizer::default();
        assert_eq!(s.size(1_000), 1_000);
        s.measure(1_000_000, 1_000);
        assert_eq!(s.size(1_000), 500);
        s.measure(500_000, 1_000);
        assert_eq!(s.size(1_000), 250);
        s.measure(2_000_000, 1_000);
        assert_eq!(s.size(1_000), 500);
        assert_eq!(s.size(1_000), 500);
    }

    /// Two key sets whose key columns span many pages: a table's 8-byte rowid keys (sign bit
    /// flipped, so negatives sort first), and text keys of uneven length where each key is a
    /// prefix of the next of its triple.
    fn key_sets() -> [Vec<Vec<u8>>; 2] {
        let rowids = (-5_000i64..5_000)
            .map(|r| {
                let mut k = r.to_be_bytes();
                k[0] ^= 0x80;
                k.to_vec()
            })
            .collect();
        let texts = (0..9_000usize)
            .map(|i| format!("user/{:06}/{}", i / 3, "x".repeat(i % 3)).into_bytes())
            .collect();
        [rowids, texts]
    }

    fn rows_of(keys: &[Vec<u8>]) -> Rowset {
        keys.iter()
            .enumerate()
            .map(|(i, k)| (k.clone(), vec![u8::try_from(i % 251).unwrap(); i % 7]))
            .collect()
    }

    /// Every key, the keys just before and after each, the empty key and one past them all.
    fn probes(keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let mut out = vec![Vec::new(), vec![0xff; 16]];
        for k in keys {
            out.push(k.clone());
            let mut after = k.clone();
            after.push(0);
            out.push(after);
            out.push(k[..k.len() - 1].to_vec());
        }
        out
    }

    /// Do: make a prototype-B block of each key set (many pages of keys), rank every probe, read
    /// its rows, and write it out and back. Expect: several restarts; every rank the count of keys
    /// sorting before the probe, as Plain's and a bisection of the keys give it; the rows as given;
    /// the bytes granted before it was made the bytes it holds; read back, the same restarts,
    /// ranks and bytes (decision 1 part 4, AC-CB.1.1).
    #[test]
    fn packed_rank_equals_plain_across_restarts() {
        for keys in key_sets() {
            let rows = rows_of(&keys);
            let plain = Plain::make(&rows).unwrap();
            let packed = Packed::make(&rows).unwrap();
            assert!(packed.restarts.len() > 2, "{}", packed.restarts.len());
            assert_eq!(Packed::bytes(&rows), packed.resident());
            for p in probes(&keys) {
                let want = keys.partition_point(|k| k < &p);
                assert_eq!(packed.rank(&p).unwrap(), want, "{p:?}");
                assert_eq!(plain.rank(&p).unwrap(), want, "{p:?}");
            }
            let mut read = Vec::new();
            packed
                .rows(&mut |_, k, v| {
                    read.push((k.to_vec(), v.to_vec()));
                    Ok(true)
                })
                .unwrap();
            assert_eq!(read, rows);
            let mut out = Vec::new();
            packed.encode(&mut out);
            let known = Packed::known_size(&out, 0).unwrap();
            let mut at = 0;
            let back = Packed::decode(&out, &mut at).unwrap();
            assert_eq!(at, out.len());
            assert_eq!(back.restarts, packed.restarts);
            assert_eq!(known, back.resident());
            assert_eq!(back.resident(), packed.resident());
            for p in probes(&keys).iter().step_by(7) {
                assert_eq!(back.rank(p).unwrap(), packed.rank(p).unwrap());
            }
        }
    }

    /// Do: decode a block whose key column was written with no restarts forced (every key the
    /// bytes it shares with the one before, as blocks were written before restarts were kept),
    /// then rank every probe. Expect: fewer restarts than a block made now, each the key at its
    /// position, and every rank right.
    #[test]
    fn packed_reads_a_key_column_written_without_restarts() {
        let keys = &key_sets()[0];
        let rows = rows_of(keys);
        let mut body = Vec::new();
        let mut prev: &[u8] = &[];
        for (k, _) in &rows {
            let shared = common(prev, k);
            push_leb(&mut body, shared);
            push_leb(&mut body, k.len() - shared);
            body.extend_from_slice(&k[shared..]);
            prev = k;
        }
        let values_at = body.len();
        for (_, v) in &rows {
            push_leb(&mut body, v.len());
            body.extend_from_slice(v);
        }
        let mut out = Vec::new();
        push_leb(&mut out, rows.len());
        push_leb(&mut out, values_at);
        push_leb(&mut out, body.len());
        out.extend_from_slice(&body);
        for k in [&keys[0], &keys[keys.len() - 1]] {
            push_leb(&mut out, k.len());
            out.extend_from_slice(k);
        }
        let mut at = 0;
        let old = Packed::decode(&out, &mut at).unwrap();
        assert_eq!(old.restarts[0], (0, 0));
        assert!(old.restarts.len() < Packed::make(&rows).unwrap().restarts.len());
        for r in 0..old.restarts.len() {
            let (key, i, _) = old.restart_key(r).unwrap();
            assert_eq!(key, keys[i].as_slice());
        }
        assert_eq!(Packed::known_size(&out, 0).unwrap(), old.resident());
        for p in probes(keys).iter().step_by(5) {
            assert_eq!(old.rank(p).unwrap(), keys.partition_point(|k| k < p));
        }
    }

    /// Do: make a generation of each key set in prototype A's blocks and in B's, at a block of all
    /// the rows and at a few hundred, and apply the same puts (of keys there, keys between them,
    /// keys past the ends) and removes to both, each commit a timestamp. Expect: at every
    /// timestamp both scan to the rows a map applying the same changes holds (T-CS.2.1).
    #[test]
    fn packed_generation_applies_changes_as_plain_does() {
        let room = crate::storage::versioned::memory::capped(u64::MAX);
        for keys in key_sets() {
            let rows = rows_of(&keys);
            for size in [rows.len(), 300] {
                let mut plain = Generation::<Plain>::new(1, &rows, size, &room).unwrap().0;
                let mut packed = Generation::<Packed>::new(1, &rows, size, &room).unwrap().0;
                let mut model: BTreeMap<Vec<u8>, Vec<u8>> = rows.iter().cloned().collect();
                let mut states = vec![(1, model.clone())];
                let mut x = 0x9e37_79b9_7f4a_7c15u64;
                for ts in 2..200u64 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let i = usize::try_from(x % u64::try_from(keys.len()).unwrap()).unwrap();
                    let mut key = keys[i].clone();
                    if x % 5 == 1 {
                        key.push(1);
                    }
                    if x % 11 == 2 {
                        key = vec![0xff; 12];
                    }
                    let value = (!x.is_multiple_of(4)).then(|| x.to_le_bytes().to_vec());
                    match &value {
                        Some(v) => model.insert(key.clone(), v.clone()),
                        None => model.remove(&key),
                    };
                    let c = Change { key, value };
                    plain.apply(ts, c.clone()).unwrap();
                    packed.apply(ts, c).unwrap();
                    states.push((ts, model.clone()));
                }
                for (ts, want) in states.iter().step_by(13) {
                    let want: Rowset = want.clone().into_iter().collect();
                    let (mut a, mut b) = (Vec::new(), Vec::new());
                    plain.scan(*ts, &BTreeSet::new(), &mut a).unwrap();
                    packed.scan(*ts, &BTreeSet::new(), &mut b).unwrap();
                    assert_eq!(a, want, "plain at {ts}");
                    assert_eq!(b, want, "packed at {ts}");
                }
            }
        }
    }

    /// A memory source refusing, once `over` is lowered, any one take of more bytes than it.
    struct RefusesOver {
        inner: crate::storage::versioned::memory::Capped,
        over: AtomicU64,
    }

    impl Source for RefusesOver {
        fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
            let over = self.over.load(Ordering::Acquire);
            if bytes > over {
                return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                    what,
                    asked: bytes,
                    held: self.inner.held(),
                    limit: over,
                })));
            }
            self.inner.take(what, bytes)
        }
        fn give(&self, bytes: u64) {
            self.inner.give(bytes);
        }
        fn room(&self) -> Result<u64> {
            Ok(self.inner.room()?.min(self.over.load(Ordering::Acquire)))
        }
    }

    /// W3C-2a r8, AC-CB.1.2: a copy whose generation holds a change of 1,500 bytes committed after
    /// the snapshot it is rebuilt at, rebuilt while its memory source refuses that change's bytes.
    /// Expect: the rebuild refused typed; the copy keeping the generation it had, which answers a
    /// fresh snapshot as the rows do.
    #[test]
    fn w3c2a_a_rebuild_refused_carrying_a_change_over_leaves_the_copy_as_it_was() {
        let db = Database::open(Arc::new(Simulated::new(41, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let room = Arc::new(RefusesOver {
            inner: crate::storage::versioned::memory::Capped::new(u64::MAX),
            over: AtomicU64::new(u64::MAX),
        });
        let copy = Columns::<Packed>::new(feed, room.clone());
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..10u16 {
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &[1; 8])
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy, 0);
        let made = db.snapshot().unwrap();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, &3u16.to_be_bytes(), &[2; 1500])
            .unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap();
        copy.catch_up(1).unwrap();
        let before = copy.live();
        room.over.store(1000, Ordering::Release);
        let rows = At {
            db: &db,
            snap: &made,
        }
        .all()
        .unwrap();
        assert!(matches!(
            copy.rebuild(made.start, &rows, 2),
            Err(LimboError::MemoryBudget(_))
        ));
        db.close_snapshot(made);
        assert_eq!(copy.live(), before);
        let now = db.snapshot().unwrap();
        assert!(copy.pick(&copy.state.read(), now.start).is_some());
        db.close_snapshot(now);
    }

    /// W3C-2a r8: a copy with no generation yet whose feed has room for one commit's record,
    /// offered two, then rebuilt at a snapshot after both. Expect: the commit the queue lost is
    /// in the generation, so it answers a snapshot after it rather than leaving it to the rows.
    #[test]
    fn w3c2a_a_commit_the_queue_lost_before_a_rebuild_is_in_its_generation() {
        let db = Database::open(Arc::new(Simulated::new(43, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(10),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy =
            Columns::<Packed>::new(feed.clone(), crate::storage::versioned::memory::machine());
        let mut d = Descender::new();
        for k in 0..2u16 {
            let mut t = db.begin().unwrap();
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &[1; 8])
                .unwrap();
            db.commit(t, &mut d, db.lane(), false).unwrap();
        }
        assert_eq!(feed.counts().lost, 1);
        rebuild(&db, &copy, 0);
        let now = db.snapshot().unwrap();
        assert!(copy.pick(&copy.state.read(), now.start).is_some());
        db.close_snapshot(now);
    }

    /// W3C-2a r8, CLAUDE.md §6 (hostile input to every parser): key columns whose first key shares
    /// a byte, or whose second shares more bytes than the first has. Expect: each refused as
    /// corrupt, by the read of its restarts and by the walk of its keys alike.
    #[test]
    fn w3c2a_a_key_column_sharing_more_than_it_has_is_corrupt() {
        let first_shares = [1u8, 1, b'a'];
        let too_much = [0u8, 1, b'a', 3, 1, b'b'];
        for (keys, n) in [(&first_shares[..], 1usize), (&too_much[..], 2)] {
            assert!(matches!(
                restarts_of(keys, n, |_, _| {}),
                Err(LimboError::Corrupt(_))
            ));
            let block = Packed::from_parts(
                keys.to_vec(),
                Payload::Opaque(Vec::new()),
                n,
                Vec::new(),
                Vec::new(),
                Vec::new(),
            );
            assert!(matches!(
                block.keys(&mut |_, _| Ok(true)),
                Err(LimboError::Corrupt(_))
            ));
        }
    }

    /// W3C-2d (AC-CB.1.1, AC-CB.1.2, CLAUDE.md §2): a wide-row SQLite-record table (`body` 600B +
    /// JSON `doc` + ints/floats) packed into `Packed` blocks shrinks >= 3x vs uncompressed
    /// row-major bytes, returns exact saved bytes to `Grant` so `source.held() == resident()`,
    /// round-trips losslessly through `scan` and `persist`/`reopen`, leaks 0 bytes on drop, and
    /// leaks 0 bytes on mid-build `MemoryBudget` refusal.
    #[test]
    fn w3c2d_wide_rows_compress_columnar_and_return_exact_grant() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let n = 2_000i64;
        let rows: Rowset = (0..n)
            .map(|i| {
                let mut key = i.to_be_bytes();
                key[0] ^= 0x80;
                let body = format!(
                    "article-{:04}: {} {}",
                    i % 32,
                    "the quick brown fox jumps over the lazy dog; ".repeat(12),
                    i % 17
                );
                let doc = format!(
                    r#"{{"id":{},"grp":{},"status":"{}","tags":["alpha","beta","gamma"],"note":"{}"}}"#,
                    i,
                    i % 10,
                    if i % 3 == 0 { "active" } else { "pending" },
                    "payload-segment-".repeat(8),
                );
                let values = [
                    Value::Null,
                    Value::from_i64(i % 10),
                    Value::from_f64((i % 997) as f64 * 0.01 + 0.1),
                    Value::from_i64(i % 100),
                    Value::from_text(body),
                    Value::from_text(doc),
                ];
                let rec = ImmutableRecord::from_values(values.iter(), values.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (key.to_vec(), rec)
            })
            .collect();

        let uncompressed_values: usize = rows.iter().map(|(_, v)| leb_len(v.len()) + v.len()).sum();
        let block = Packed::make(&rows).unwrap();
        assert!(
            block.resident() * 3 <= uncompressed_values,
            "expected >= 3x compression on wide rows: resident={} uncompressed_values={}",
            block.resident(),
            uncompressed_values
        );

        let room = Arc::new(Capped::new(u64::MAX / 2));
        let feed = Arc::new(Feed::new(7, room.clone(), Box::new(|| 0)));
        let copy = Columns::<Packed>::new(feed, room.clone());
        copy.rebuild(1, &rows, 0).unwrap();
        assert_eq!(copy.blocks_resident(), block.resident());
        assert_eq!(copy.granted(), copy.blocks_resident());
        assert_eq!(room.held(), as_u64(copy.blocks_resident()));

        let (got, counts) = copy.scan(1, &rows).unwrap();
        assert_eq!(counts.fallbacks, 0);
        assert_eq!(got, rows);

        let shelf = MemShelf::default();
        copy.persist(1, &shelf, 0).unwrap();
        let room2 = Arc::new(Capped::new(u64::MAX / 2));
        let feed2 = Arc::new(Feed::new(7, room2.clone(), Box::new(|| 0)));
        let reopened = Columns::<Packed>::reopen(feed2, room2.clone(), &shelf, 1)
            .unwrap()
            .expect("reopen current");
        assert_eq!(reopened.blocks_resident(), copy.blocks_resident());
        assert_eq!(reopened.granted(), reopened.blocks_resident());
        assert_eq!(room2.held(), as_u64(reopened.blocks_resident()));
        let (got2, _) = reopened.scan(1, &rows).unwrap();
        assert_eq!(got2, rows);

        drop(reopened);
        assert_eq!(room2.held(), 0);
        drop(copy);
        assert_eq!(room.held(), 0);

        // Mid-build MemoryBudget refusals at multiple caps (pre-flush, post-flush, and near
        // compressed resident) must return Err(MemoryBudget) and leak 0 bytes.
        for cap in [
            as_u64(block.resident() / 4),
            as_u64(block.resident() / 2),
            as_u64(block.resident().saturating_sub(1)),
        ] {
            let tight = Arc::new(Capped::new(cap));
            let feed_tight = Arc::new(Feed::new(7, tight.clone(), Box::new(|| 0)));
            let copy_tight = Columns::<Packed>::new(feed_tight, tight.clone());
            let refused = copy_tight.rebuild(1, &rows, 0);
            assert!(
                matches!(refused, Err(LimboError::MemoryBudget(_))),
                "expected MemoryBudget refusal at cap={cap}, got {refused:?}"
            );
            assert_eq!(tight.held(), 0, "refused build leaked bytes at cap={cap}");
        }

        // A budget strictly smaller than uncompressed row-major size (and smaller than
        // Packed::bytes upper bound) still succeeds via flush_full/compact grant-return,
        // holding exact compressed resident bytes and returning 0 on drop.
        let half_uncompressed = as_u64(uncompressed_values / 2);
        assert!(half_uncompressed < as_u64(Packed::bytes(&rows)));
        let fitted = Arc::new(Capped::new(half_uncompressed));
        let feed_fitted = Arc::new(Feed::new(7, fitted.clone(), Box::new(|| 0)));
        let copy_fitted = Columns::<Packed>::new(feed_fitted, fitted.clone());
        copy_fitted.rebuild(1, &rows, 0).unwrap();
        assert_eq!(copy_fitted.granted(), copy_fitted.blocks_resident());
        assert_eq!(fitted.held(), as_u64(copy_fitted.blocks_resident()));
        assert_eq!(copy_fitted.scan(1, &rows).unwrap().0, rows);
        drop(copy_fitted);
        assert_eq!(fitted.held(), 0);
    }

    /// W3C-2d (CLAUDE.md §1, §6, `check-your-boundaries`): hostile/corrupt v2 wire headers,
    /// truncated payloads, bogus 4 GiB uncompressed lengths, invalid LZ4 back-references, and
    /// oversized column/chunk counts all return `Err(LimboError::Corrupt(_))` without panic or OOM.
    #[test]
    fn w3c2d_corrupt_lz4_headers_and_payloads_return_corrupt_without_oom() {
        use crate::types::{ImmutableRecord, Value};

        let rows: Rowset = (0..64i64)
            .map(|i| {
                let values = [
                    Value::from_i64(i),
                    Value::from_text(format!(
                        "compressible-body-segment-{:02}-{}",
                        i % 4,
                        "abc".repeat(40)
                    )),
                ];
                let rec = ImmutableRecord::from_values(values.iter(), values.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (i.to_be_bytes().to_vec(), rec)
            })
            .collect();
        let block = Packed::make(&rows).unwrap();
        assert!(
            block.column_has_lz4(1),
            "wide text column must be LZ4-compressed"
        );

        let mut encoded = Vec::new();
        block.encode(&mut encoded);
        assert_eq!(Packed::known_size(&encoded, 0).unwrap(), block.resident());
        let mut at = 0;
        let roundtrip = Packed::decode(&encoded, &mut at).unwrap();
        assert_eq!(at, encoded.len());
        assert_eq!(roundtrip.resident(), block.resident());

        // 1. Every truncation fails cleanly as Corrupt on both known_size and decode.
        for cut in 0..encoded.len() {
            assert!(
                matches!(
                    Packed::known_size(&encoded[..cut], 0),
                    Err(LimboError::Corrupt(_))
                ),
                "known_size accepted truncation at {cut}"
            );
            assert!(
                matches!(
                    Packed::decode(&encoded[..cut], &mut 0),
                    Err(LimboError::Corrupt(_))
                ),
                "decode accepted truncation at {cut}"
            );
        }

        // Helper building a minimal v2 block header with 1 row and custom payload bytes.
        let v2_prefix = || {
            let mut out = PACKED_V2_TAG.to_vec();
            push_leb(&mut out, 1); // n = 1
                                   // keys: 1 key [0x01] -> shared=0, rest_len=1, byte=1
            let keys = [0u8, 1, 1];
            push_leb(&mut out, keys.len());
            out.extend_from_slice(&keys);
            push_leb(&mut out, 1);
            out.push(1); // first
            push_leb(&mut out, 1);
            out.push(1); // last
            out
        };

        // 2. Hostile LZ4 chunk with u32::MAX (4 GiB) declared uncompressed size -> Corrupt, no OOM.
        {
            let mut bad = v2_prefix();
            bad.push(1); // kind = Columnar
            push_leb(&mut bad, 1); // col_count = 1
            push_leb(&mut bad, 1); // chunk_count = 1
            bad.push(1); // enc = Lz4
            let mut lz4_bomb = Vec::new();
            lz4_bomb.extend_from_slice(&u32::MAX.to_le_bytes());
            lz4_bomb.extend_from_slice(&[0x10, b'x']);
            push_leb(&mut bad, lz4_bomb.len());
            bad.extend_from_slice(&lz4_bomb);
            bad.push(0); // has_arities = 0
            assert!(matches!(
                Packed::known_size(&bad, 0),
                Err(LimboError::Corrupt(_))
            ));
            assert!(matches!(
                Packed::decode(&bad, &mut 0),
                Err(LimboError::Corrupt(_))
            ));
        }

        // 3. LZ4 chunk claiming raw_len <= data.len() -> Corrupt.
        {
            let mut bad = v2_prefix();
            bad.push(1);
            push_leb(&mut bad, 1);
            push_leb(&mut bad, 1);
            bad.push(1); // Lz4
            let mut small_raw = Vec::new();
            small_raw.extend_from_slice(&4u32.to_le_bytes());
            small_raw.extend_from_slice(&[0x40, 1, 2, 3, 4]);
            push_leb(&mut bad, small_raw.len());
            bad.extend_from_slice(&small_raw);
            bad.push(0);
            assert!(matches!(
                Packed::decode(&bad, &mut 0),
                Err(LimboError::Corrupt(_))
            ));
        }

        // 4. LZ4 chunk with zero match offset / out-of-bounds offset / wrong decoded len -> Corrupt.
        let bad_lz4_payloads: &[(&str, &[u8])] = &[
            // raw_len = 20, token 0x10 (1 lit, 4 match), lit 'a', offset=0 (invalid!)
            ("zero_offset", &[20, 0, 0, 0, 0x10, b'a', 0x00, 0x00]),
            // raw_len = 20, token 0x10, lit 'a', offset=5 > out_pos=1 (invalid!)
            ("oob_offset", &[20, 0, 0, 0, 0x10, b'a', 0x05, 0x00]),
            // raw_len = 20, token 0x50 (5 literals), only 2 bytes follow (truncated!)
            ("trunc_lit", &[20, 0, 0, 0, 0x50, b'a', b'b']),
            // raw_len = 12, valid 1 lit + match(off=1, len=4) = 5 bytes != 12 (mismatch!)
            ("len_mismatch", &[12, 0, 0, 0, 0x10, b'a', 0x01, 0x00]),
            // raw_len = 20, valid match ending block without trailing literals (invalid per LZ4 spec!)
            (
                "trailing_match",
                &[20, 0, 0, 0, 0x1f, b'a', 0x01, 0x00, 0x00],
            ),
            // truncated 4-byte size prefix
            ("short_prefix", &[1, 2, 3]),
        ];
        for (name, payload) in bad_lz4_payloads {
            let mut bad = v2_prefix();
            bad.push(1);
            push_leb(&mut bad, 1);
            push_leb(&mut bad, 1);
            bad.push(1); // Lz4
            push_leb(&mut bad, payload.len());
            bad.extend_from_slice(payload);
            bad.push(0);
            assert!(
                matches!(Packed::decode(&bad, &mut 0), Err(LimboError::Corrupt(_))),
                "bad lz4 case {name} must return Corrupt"
            );
            assert!(
                matches!(Packed::known_size(&bad, 0), Err(LimboError::Corrupt(_))),
                "known_size bad lz4 case {name} must return Corrupt"
            );
        }

        // 5. Bogus huge col_count / chunk_count / unknown kind / unknown enc_tag /
        // arities with zero columns / non-empty opaque payload on 0-row block -> Corrupt.
        {
            let mut bad_cols = v2_prefix();
            bad_cols.push(1);
            push_leb(&mut bad_cols, usize::MAX >> 2);
            assert!(matches!(
                Packed::decode(&bad_cols, &mut 0),
                Err(LimboError::Corrupt(_))
            ));

            let mut bad_chunks = v2_prefix();
            bad_chunks.push(1);
            push_leb(&mut bad_chunks, 1);
            push_leb(&mut bad_chunks, usize::MAX >> 2);
            assert!(matches!(
                Packed::decode(&bad_chunks, &mut 0),
                Err(LimboError::Corrupt(_))
            ));

            let mut bad_kind = v2_prefix();
            bad_kind.push(99);
            assert!(matches!(
                Packed::decode(&bad_kind, &mut 0),
                Err(LimboError::Corrupt(_))
            ));

            let mut bad_enc = v2_prefix();
            bad_enc.push(1);
            push_leb(&mut bad_enc, 1);
            push_leb(&mut bad_enc, 1);
            bad_enc.push(7); // unknown encoding
            push_leb(&mut bad_enc, 2);
            bad_enc.extend_from_slice(&[1, 0]);
            bad_enc.push(0);
            assert!(matches!(
                Packed::decode(&bad_enc, &mut 0),
                Err(LimboError::Corrupt(_))
            ));

            // col_count = 0 with has_arities = 1 must be rejected.
            let mut bad_zero_col_arities = v2_prefix();
            bad_zero_col_arities.push(1); // Columnar
            push_leb(&mut bad_zero_col_arities, 0); // col_count = 0
            bad_zero_col_arities.push(1); // has_arities = 1
            push_leb(&mut bad_zero_col_arities, 1); // 1 arity chunk
            bad_zero_col_arities.push(0); // Raw
            push_leb(&mut bad_zero_col_arities, 1);
            bad_zero_col_arities.push(0);
            assert!(matches!(
                Packed::known_size(&bad_zero_col_arities, 0),
                Err(LimboError::Corrupt(_))
            ));
            assert!(matches!(
                Packed::decode(&bad_zero_col_arities, &mut 0),
                Err(LimboError::Corrupt(_))
            ));

            // 0-row opaque block with non-empty values must be rejected.
            let mut bad_empty_opaque = PACKED_V2_TAG.to_vec();
            push_leb(&mut bad_empty_opaque, 0); // n = 0
            push_leb(&mut bad_empty_opaque, 0); // keys len = 0
            push_leb(&mut bad_empty_opaque, 0); // first len = 0
            push_leb(&mut bad_empty_opaque, 0); // last len = 0
            bad_empty_opaque.push(0); // Opaque
            push_leb(&mut bad_empty_opaque, 1);
            bad_empty_opaque.push(0xAA);
            assert!(matches!(
                Packed::known_size(&bad_empty_opaque, 0),
                Err(LimboError::Corrupt(_))
            ));
            assert!(matches!(
                Packed::decode(&bad_empty_opaque, &mut 0),
                Err(LimboError::Corrupt(_))
            ));
        }

        // 5b. Valid LZ4 wrapper around corrupt column internals (reserved serial type 10,
        // truncated i64 value, or wrong row count) returns Corrupt on read without panic.
        for (name, inner_raw) in [
            ("reserved_st", {
                let mut v = vec![64u8];
                v.extend(std::iter::repeat_n(10u8, 64));
                v
            }),
            ("truncated_i64", {
                let mut v = vec![32u8];
                v.extend(std::iter::repeat_n(6u8, 32));
                v.extend_from_slice(&[0u8; 4]);
                v
            }),
            ("extra_rows", {
                let mut v = vec![64u8];
                v.extend(std::iter::repeat_n(0u8, 64));
                v
            }),
            ("invalid_utf8_text", {
                // st_len = 2, serial type 141 (`[0x81, 0x0d]`) = TEXT of length 64, 64 x 0x80.
                let mut v = vec![2u8, 0x81, 0x0d];
                v.extend(std::iter::repeat_n(0x80u8, 64));
                v
            }),
        ] {
            let compressed = lz4_flex::block::compress_prepend_size(&inner_raw);
            assert!(compressed.len() < inner_raw.len(), "{name} must compress");
            let mut wire = v2_prefix();
            wire.push(1);
            push_leb(&mut wire, 1);
            push_leb(&mut wire, 1);
            wire.push(1); // Lz4
            push_leb(&mut wire, compressed.len());
            wire.extend_from_slice(&compressed);
            wire.push(0);
            let blk = Packed::decode(&wire, &mut 0).unwrap();
            assert!(
                matches!(
                    blk.visit_column(0, &mut |_, _| Ok(())),
                    Err(LimboError::Corrupt(_))
                ),
                "corrupt inner LZ4 case {name} must return Corrupt on visit_column"
            );
            assert!(
                matches!(
                    blk.rows(&mut |_, _, _| Ok(true)),
                    Err(LimboError::Corrupt(_))
                ),
                "corrupt inner LZ4 case {name} must return Corrupt on rows"
            );
        }

        // 5c. Raw v2 column chunk containing invalid UTF-8 TEXT is rejected at the wire boundary.
        {
            let mut wire = v2_prefix();
            wire.push(1); // Columnar
            push_leb(&mut wire, 1); // col_count = 1
            push_leb(&mut wire, 1); // chunk_count = 1
            wire.push(0); // Raw
            let raw_chunk = [1u8, 15, 0x80]; // st_len=1, st=15 (1-byte TEXT), val=[0x80]
            push_leb(&mut wire, raw_chunk.len());
            wire.extend_from_slice(&raw_chunk);
            wire.push(0); // has_arities = 0
            assert!(matches!(
                Packed::known_size(&wire, 0),
                Err(LimboError::Corrupt(_))
            ));
            assert!(matches!(
                Packed::decode(&wire, &mut 0),
                Err(LimboError::Corrupt(_))
            ));
        }

        // 6. Shelf with trailing junk bytes -> Corrupt.
        let shelf = MemShelf::default();
        let copy = Columns::<Packed>::new(
            Arc::new(Feed::new(
                0,
                crate::storage::versioned::memory::capped(u64::MAX),
                Box::new(|| 0),
            )),
            crate::storage::versioned::memory::machine(),
        );
        copy.rebuild(1, &rows, 0).unwrap();
        copy.persist(1, &shelf, 0).unwrap();
        let mut shelf_bytes = shelf.get().unwrap().unwrap();
        shelf_bytes.push(0xAA);
        shelf.put(&shelf_bytes).unwrap();
        let feed2 = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        assert!(matches!(
            Columns::<Packed>::reopen(
                feed2,
                crate::storage::versioned::memory::machine(),
                &shelf,
                1
            ),
            Err(LimboError::Corrupt(_))
        ));
    }

    /// W3C-2d: variable-arity canonical SQLite records (0-col, 2-col, 5-col, late column addition)
    /// and mid-block canonical-to-opaque transitions round-trip byte-for-byte with exact grant
    /// accounting.
    #[test]
    fn w3c2d_variable_arity_and_mixed_canonical_opaque_roundtrip_and_budget() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        // 1. Variable-arity SQLite records (0, 2, 4 columns mixed).
        let mut var_rows: Rowset = Vec::new();
        for i in 0..300i64 {
            let rec = match i % 3 {
                0 => vec![1u8], // 0-column canonical SQLite record
                1 => ImmutableRecord::from_values(
                    [Value::from_i64(i), Value::from_text(format!("s{i}"))].iter(),
                    2,
                )
                .unwrap()
                .get_payload()
                .to_vec(),
                _ => ImmutableRecord::from_values(
                    [
                        Value::from_i64(i),
                        Value::Null,
                        Value::from_f64(-0.0),
                        Value::from_blob(vec![u8::try_from(i % 251).unwrap(); 16]),
                    ]
                    .iter(),
                    4,
                )
                .unwrap()
                .get_payload()
                .to_vec(),
            };
            var_rows.push((i.to_be_bytes().to_vec(), rec));
        }

        let room = Arc::new(Capped::new(u64::MAX / 2));
        let feed = Arc::new(Feed::new(3, room.clone(), Box::new(|| 0)));
        let copy = Columns::<Packed>::new(feed, room.clone());
        copy.rebuild(1, &var_rows, 0).unwrap();
        assert_eq!(copy.granted(), copy.blocks_resident());
        assert_eq!(room.held(), as_u64(copy.blocks_resident()));
        let (got, _) = copy.scan(1, &var_rows).unwrap();
        assert_eq!(got, var_rows);

        let shelf = MemShelf::default();
        copy.persist(1, &shelf, 0).unwrap();
        let room2 = Arc::new(Capped::new(u64::MAX / 2));
        let reopened = Columns::<Packed>::reopen(
            Arc::new(Feed::new(3, room2.clone(), Box::new(|| 0))),
            room2.clone(),
            &shelf,
            1,
        )
        .unwrap()
        .unwrap();
        assert_eq!(reopened.scan(1, &var_rows).unwrap().0, var_rows);
        assert_eq!(room2.held(), as_u64(reopened.blocks_resident()));
        drop(reopened);
        assert_eq!(room2.held(), 0);
        drop(copy);
        assert_eq!(room.held(), 0);

        // 2. Canonical records followed by a non-canonical opaque row in the same block.
        let mut mixed_rows = var_rows[..20].to_vec();
        mixed_rows.push((999i64.to_be_bytes().to_vec(), vec![0xff, 0x00, 0x42, 0x99]));
        let room3 = Arc::new(Capped::new(u64::MAX / 2));
        let copy3 = Columns::<Packed>::new(
            Arc::new(Feed::new(4, room3.clone(), Box::new(|| 0))),
            room3.clone(),
        );
        copy3.rebuild(1, &mixed_rows, 0).unwrap();
        assert_eq!(copy3.granted(), copy3.blocks_resident());
        assert_eq!(room3.held(), as_u64(copy3.blocks_resident()));
        assert_eq!(copy3.scan(1, &mixed_rows).unwrap().0, mixed_rows);
        drop(copy3);
        assert_eq!(room3.held(), 0);
    }

    /// W3C-2d R3 (AC-CB.1.1, CLAUDE.md §2, `build_budget`): flushing a `<= LZ4_WINDOW` column
    /// chunk (`65,533 B` blobs in alternating columns under a `70 KiB` cap) must release its
    /// staging buffers completely after returning saved bytes to `Grant` (zero uncharged pinned
    /// staging capacity), keep `granted == resident`, round-trip losslessly, and return `0` on
    /// drop. Also verifies `sized::<Packed>` reports compressed resident / single-row need rather
    /// than uncompressed sum.
    #[test]
    fn w3c2d_flush_full_releases_staging_capacity_within_build_budget() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let cap = 70 * 1024u64;
        let rows: Rowset = (0..2usize)
            .map(|i| {
                let mut values = [Value::from_blob(vec![]), Value::from_blob(vec![])];
                values[i] = Value::from_blob(vec![b'a'; 65_533]);
                let bytes = ImmutableRecord::from_values(values.iter(), 2)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (vec![u8::try_from(i + 1).unwrap()], bytes)
            })
            .collect();

        // Direct PackedMaking check: after each row flushes its 65,533 B column, retained staging
        // capacity across all columns must stay tiny (well under the 70 KiB cap, never pinning
        // 65,533 B per column).
        let mut making = PackedMaking::default();
        for (k, v) in &rows {
            making.push(k, v);
            let saved = making.flush_full();
            assert!(
                saved > 60_000,
                "65,533 B repeating blob must compress and refund"
            );
            assert!(
                making.staging_capacity() <= 64,
                "flushed column leaked uncharged staging capacity: {} B",
                making.staging_capacity()
            );
        }
        let blk = making.done().unwrap();

        let source = Arc::new(Capped::new(cap));
        let feed = Arc::new(Feed::new(1, source.clone(), Box::new(|| 0)));
        let copy = Columns::<Packed>::new(feed, source.clone());
        copy.rebuild(1, &rows, 0).unwrap();
        assert_eq!(copy.blocks_resident(), blk.resident());
        assert_eq!(copy.granted(), copy.blocks_resident());
        assert_eq!(source.held(), as_u64(copy.blocks_resident()));
        assert_eq!(copy.scan(1, &rows).unwrap().0, rows);
        drop(copy);
        assert_eq!(source.held(), 0);

        // `sized::<Packed>` on the 2-row giant-blob table reflects the single-row peak needed to
        // build (~66 KB), NOT the 131 KB uncompressed total.
        let (giant_need, _) = sized::<Packed>(&rows).unwrap();
        assert!(
            giant_need <= usize::try_from(cap).unwrap() && giant_need >= 65_533,
            "expected single-row build need ~66 KB, got {giant_need}"
        );

        // `sized::<Packed>` on a 2,000-row compressible table equals compressed `resident()`
        // (~16 KB), NOT the ~2 MB uncompressed sum.
        let compressible: Rowset = (1..=2_000i64)
            .map(|id| {
                let mut key = id.to_be_bytes();
                key[0] ^= 0x80;
                let values = [Value::Null, Value::from_text("ab".repeat(500))];
                let rec = ImmutableRecord::from_values(values.iter(), 2)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (key.to_vec(), rec)
            })
            .collect();
        let expected_res = Packed::make(&compressible).unwrap().resident();
        let max_row = compressible
            .iter()
            .map(|(k, v)| k.len() + v.len() + CHUNK_HEAD + COLUMN_HEAD)
            .max()
            .unwrap();
        let (sized_need, read) = sized::<Packed>(&compressible).unwrap();
        assert_eq!(read.rows, 2_000);
        assert!(
            sized_need >= expected_res && sized_need <= expected_res + max_row,
            "sized::<Packed> must return compressed resident + single-row peak ({expected_res}..={}), not uncompressed ({sized_need})",
            expected_res + max_row
        );
    }

    /// W3C-2d R4 (AC-CB.1.1, AC-CB.2.1, CLAUDE.md §2, `staging size`): `sized::<Packed>` must
    /// keep ZERO row/value byte buffers across rows (`O(columns)` scalar state, `<= 2 KiB` live
    /// retained heap on an 8-column × 8,000 B table), while estimating compressed need on
    /// compressible tables, uncompressed raw size on incompressible random data, and zero retained
    /// buffers across variable-arity and `Columnar -> Opaque` fallback rows.
    #[test]
    fn w3c2d_sized_retains_zero_row_buffers_and_sizes_compressed_and_raw() {
        use crate::types::{ImmutableRecord, Value};

        // Compile-time proof that per-column and arity sizers cannot own heap buffers.
        fn assert_copy<T: Copy>() {}
        assert_copy::<ColumnSizer>();
        assert_copy::<AritySizer>();

        // 0. Empty table and 0-column canonical rows match `Packed::make().resident()` exactly.
        let empty: Rowset = Vec::new();
        assert_eq!(
            sized::<Packed>(&empty).unwrap().0,
            Packed::make(&empty).unwrap().resident()
        );
        let zero_col: Rowset = vec![(vec![1], vec![1]), (vec![2], vec![1])];
        assert_eq!(
            sized::<Packed>(&zero_col).unwrap().0,
            Packed::make(&zero_col).unwrap().resident()
        );

        // 1. Exact `staging.rs size` shape: 8 columns × 8,000 B blobs across 16 rows (crossing
        // row 9's first `LZ4_WINDOW` rollover). Retained heap across every row before and after
        // rollover must stay `O(columns)` (`<= 2 KiB`), never buffering 64–256 KiB of row data.
        let wide_values = vec![Value::from_blob(vec![42u8; 8_000]); 8];
        let wide_rec = ImmutableRecord::from_values(wide_values.iter(), wide_values.len())
            .unwrap()
            .get_payload()
            .to_vec();
        let wide_rows: Rowset = (1u8..=16).map(|i| (vec![i], wide_rec.clone())).collect();
        let mut sizer = PackedSizer::default();
        for (idx, (k, v)) in wide_rows.iter().enumerate() {
            sizer.push(k, v);
            let retained = sizer.retained_heap_bytes();
            assert!(
                retained <= 2_048,
                "row {idx}: Packed::sized retained {retained} B of heap (must be O(columns) <= 2048 B)"
            );
        }
        let wide_est = sizer.finish();
        let (wide_sized, wide_read) = sized::<Packed>(&wide_rows).unwrap();
        assert_eq!(wide_sized, wide_est);
        assert_eq!(wide_read.rows, 16);
        assert!(
            wide_sized >= 64_000,
            "single-row peak on 8×8000 B row must be >= 64,000 B, got {wide_sized}"
        );

        // 2. `retry`-like 2,000-row compressible table: `O(columns)` retained heap and accurate
        // compressed resident + single-row peak estimate (NOT ~2 MB uncompressed).
        let compressible: Rowset = (1..=2_000i64)
            .map(|id| {
                let mut key = id.to_be_bytes();
                key[0] ^= 0x80;
                let values = [Value::Null, Value::from_text("ab".repeat(500))];
                let rec = ImmutableRecord::from_values(values.iter(), 2)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (key.to_vec(), rec)
            })
            .collect();
        let mut comp_sizer = PackedSizer::default();
        for (k, v) in &compressible {
            comp_sizer.push(k, v);
            assert!(comp_sizer.retained_heap_bytes() <= 2_048);
        }
        let comp_est = comp_sizer.finish();
        let comp_actual = Packed::make(&compressible).unwrap().resident();
        let max_row = compressible
            .iter()
            .map(|(k, v)| k.len() + v.len() + CHUNK_HEAD + COLUMN_HEAD)
            .max()
            .unwrap();
        assert!(
            comp_est >= comp_actual && comp_est <= comp_actual + max_row,
            "compressible estimate {comp_est} outside [{comp_actual}, {}]",
            comp_actual + max_row
        );

        // 3. Incompressible deterministic random blobs: `sized::<Packed>` must estimate ~raw
        // resident size (never massively underestimating), with `<= 2 KiB` retained heap.
        let mut rng_state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_u64 = || {
            rng_state = rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = rng_state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let random_rows: Rowset = (1..=160i64)
            .map(|id| {
                let mut blob = Vec::with_capacity(512);
                for _ in 0..64 {
                    blob.extend_from_slice(&next_u64().to_le_bytes());
                }
                let values = [Value::from_i64(id), Value::from_blob(blob)];
                let rec = ImmutableRecord::from_values(values.iter(), 2)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (id.to_be_bytes().to_vec(), rec)
            })
            .collect();
        let mut rand_sizer = PackedSizer::default();
        for (k, v) in &random_rows {
            rand_sizer.push(k, v);
            assert!(rand_sizer.retained_heap_bytes() <= 2_048);
        }
        let rand_est = rand_sizer.finish();
        let rand_actual = Packed::make(&random_rows).unwrap().resident();
        let rand_floor = rand_actual * 95 / 100;
        let rand_ceil = rand_actual + 4_096;
        assert!(
            rand_est >= rand_floor && rand_est <= rand_ceil,
            "random incompressible estimate {rand_est} drifted from actual {rand_actual} (expected {rand_floor}..={rand_ceil})"
        );

        // 4. Variable arity + mixed `Columnar -> Opaque` fallback: zero row buffering, exact
        // opaque resident size once non-canonical row forces fallback.
        let mut mixed: Rowset = Vec::new();
        for i in 0..20i64 {
            let rec = if i % 2 == 0 {
                ImmutableRecord::from_values([Value::from_i64(i)].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec()
            } else {
                ImmutableRecord::from_values(
                    [
                        Value::from_i64(i),
                        Value::from_blob(vec![u8::try_from(i).unwrap(); 256]),
                        Value::from_text("varying-arity-payload".repeat(10)),
                    ]
                    .iter(),
                    3,
                )
                .unwrap()
                .get_payload()
                .to_vec()
            };
            mixed.push((i.to_be_bytes().to_vec(), rec));
        }
        mixed.push((99i64.to_be_bytes().to_vec(), vec![0xff, 0x00, 0xaa, 0x55]));
        let mut mixed_sizer = PackedSizer::default();
        for (k, v) in &mixed {
            mixed_sizer.push(k, v);
            assert!(mixed_sizer.retained_heap_bytes() <= 2_048);
        }
        let mixed_est = mixed_sizer.finish();
        let mixed_actual = Packed::make(&mixed).unwrap().resident();
        assert_eq!(mixed_est, mixed_actual);
    }

    /// W3C-2d R5 (AC-CB.2.2, T-CB.2.1, `shipping_rebuy`, alternating arities): non-adjacent
    /// cross-row repeats within an `LZ4_WINDOW` chunk must be recognized without retaining row
    /// buffers, so a refused copy on alternating shipping descriptions resumes within feasible
    /// room and alternating variable-arity streams do not inflate by an uncompressed chunk.
    #[test]
    fn w3c2d_r5_cross_row_repeats_resume_and_size_alternating_arities() {
        use crate::io::MemoryIO;
        use crate::storage::versioned::{
            columns_sql::Rebuy,
            memory::{Capped, Source},
        };
        use crate::types::{ImmutableRecord, Value};
        use crate::{ConnectOpts, Connection, Database, SqliteDialect};

        let run_sum = |c: &Arc<Connection>| {
            let mut rows = 0usize;
            let mut stmt = c.prepare("SELECT SUM(id) FROM t").unwrap();
            stmt.run_with_row_callback(|row| {
                let values: Vec<_> = row.get_values().cloned().collect();
                assert_eq!(values, vec![Value::from_i64(2_000 * 2_001 / 2)]);
                rows += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(rows, 1);
        };
        let setup_shipping = || {
            let budget = Arc::new(Capped::new(1 << 30));
            let db = Database::open_file(
                Arc::new(MemoryIO::new()),
                ":memory:",
                Arc::new(SqliteDialect),
            )
            .unwrap();
            let c = db
                .connect(
                    ConnectOpts::new()
                        .with_versioned_storage()
                        .with_memory(budget.clone()),
                )
                .unwrap();
            c.versioned_storage().unwrap().set_copy_rebuy(Rebuy::Room);
            c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT) COLUMNAR")
                .unwrap();
            c.execute(
                "INSERT INTO t SELECT value, CASE value % 2
                    WHEN 0 THEN 'Standard shipping order, dispatched from the central warehouse with tracking included and delivery confirmation by email.'
                    ELSE 'Express shipping order, dispatched from the regional warehouse with tracking included and delivery confirmation by email.'
                 END FROM generate_series(1, 2000)",
            )
            .unwrap();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            let now = budget.room().unwrap();
            if now > free {
                budget.take("other use", now - free).unwrap();
                *outstanding += now - free;
            } else {
                let refund = (*outstanding).min(free - now);
                budget.give(refund);
                *outstanding -= refund;
            }
        };

        // 1. SQL `shipping_rebuy`: refused copy resumes at 128 KiB free where fresh build succeeds.
        let (_cdb, control, cb) = setup_shipping();
        let (_tdb, test, tb) = setup_shipping();
        let sc = control.versioned_storage().unwrap();
        let st = test.versioned_storage().unwrap();
        let mut normal = 0u64;
        let mut tight = 0u64;
        run_sum(&control);
        run_sum(&test);
        limit_room(&tb, &mut tight, 1_000);
        run_sum(&test);
        let waiting = st.copy_waiting();
        assert_eq!(waiting.len(), 1);
        let room = 128 * 1024;
        limit_room(&cb, &mut normal, room);
        run_sum(&control);
        let built = sc.copy_held();
        assert!(built.0 > 0);
        assert!(
            waiting[0].bytes >= built.0 && waiting[0].bytes <= room,
            "alternating shipping waiting_bytes={} outside [built={}, room={room}]",
            waiting[0].bytes,
            built.0
        );
        limit_room(&tb, &mut tight, room);
        let rebuys_before = st.copy_counts().rebuys;
        for _ in 0..3 {
            run_sum(&test);
        }
        let resumed = st.copy_counts().rebuys - rebuys_before;
        assert!(
            resumed > 0 && st.copy_waiting().is_empty(),
            "refused copy failed to resume at {room} B free: resumed={resumed}, waiting={:?}",
            st.copy_waiting()
        );
        assert_eq!(st.copy_held(), built);

        // 2. Alternating 1-byte arities across `LZ4_WINDOW` (65,535 rows): bounded near resident.
        let r1 = ImmutableRecord::from_values([Value::from_i64(1)].iter(), 1)
            .unwrap()
            .get_payload()
            .to_vec();
        let r2 = ImmutableRecord::from_values([Value::from_i64(1), Value::from_i64(2)].iter(), 2)
            .unwrap()
            .get_payload()
            .to_vec();
        let alt_rows: Rowset = (0..LZ4_WINDOW)
            .map(|i| {
                let key = (i as u32).to_be_bytes().to_vec();
                let rec = if i % 2 == 0 { r1.clone() } else { r2.clone() };
                (key, rec)
            })
            .collect();
        let alt_actual = Packed::make(&alt_rows).unwrap().resident();
        let (alt_est, alt_read) = sized::<Packed>(&alt_rows).unwrap();
        assert_eq!(alt_read.rows, as_u64(LZ4_WINDOW));
        assert!(
            alt_est >= alt_actual && alt_est <= alt_actual + 4_096,
            "alternating-arity estimate {alt_est} drifted from actual {alt_actual}"
        );

        // 3. Period-8 distinct 120-byte strings across 2,000 rows: recognized as repeated matches.
        let pool: Vec<Vec<u8>> = (0..8u8)
            .map(|k| {
                let mut s = format!("carrier-route-{k:02}-");
                while s.len() < 120 {
                    s.push((b'a' + ((k + s.len() as u8) % 26)) as char);
                }
                s.truncate(120);
                ImmutableRecord::from_values([Value::from_text(s)].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec()
            })
            .collect();
        let p8_rows: Rowset = (0..2_000u32)
            .map(|i| (i.to_be_bytes().to_vec(), pool[(i as usize) % 8].clone()))
            .collect();
        let p8_actual = Packed::make(&p8_rows).unwrap().resident();
        let p8_est = sized::<Packed>(&p8_rows).unwrap().0;
        assert!(
            p8_est >= p8_actual && p8_est <= 64 * 1024,
            "period-8 estimate {p8_est} outside [actual={p8_actual}, 65536]"
        );
    }

    /// W3C-2d R5 (AC-CB.2.2, `sensor_room`, `resident_bound`): `sized::<Packed>` must never
    /// underestimate `Packed::make().resident()`, so `Rebuy::Room` spends zero scan rows when
    /// available room is 1 byte below the finished copy's resident size.
    #[test]
    fn w3c2d_r5_sized_never_underestimates_resident_or_wakes_early() {
        use crate::io::MemoryIO;
        use crate::storage::versioned::{
            columns_sql::Rebuy,
            memory::{Capped, Source},
        };
        use crate::types::{ImmutableRecord, Value};
        use crate::{ConnectOpts, Connection, Database, SqliteDialect};

        let make_sensor_packet = |state: &mut u64, n: u64| {
            let mut channel = Vec::with_capacity(64);
            for _ in 0..8 {
                *state ^= *state << 13;
                *state ^= *state >> 7;
                *state ^= *state << 17;
                channel.extend_from_slice(&state.to_le_bytes());
            }
            let mut packet = Vec::with_capacity(136);
            packet.extend_from_slice(&channel);
            packet.extend_from_slice(&channel);
            packet.extend_from_slice(&n.to_le_bytes());
            packet
        };

        // 1. Public `Block::sized` bound on the 2,000-row sensor fixture (`resident_bound`).
        let mut state = 17u64;
        let sensor_rows: Rowset = (0..2_000u64)
            .map(|n| {
                let packet = make_sensor_packet(&mut state, n);
                let rec = ImmutableRecord::from_values([Value::from_blob(packet)].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (n.to_be_bytes().to_vec(), rec)
            })
            .collect();
        let (sensor_est, sensor_read) = sized::<Packed>(&sensor_rows).unwrap();
        let sensor_actual = Packed::make(&sensor_rows).unwrap().resident();
        assert_eq!(sensor_read.rows, 2_000);
        assert!(
            sensor_est >= sensor_actual,
            "sensor_est {sensor_est} < sensor_actual {sensor_actual}"
        );

        // 2. Edge cases: short random 8-byte ints under compressible `st_buf` AND
        // `(8B random, 8B random, 100B repeated)` triples crossing LZ4's 15-byte literal nibble.
        let mut rng = 0x1234_5678_9abc_def1u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let short_ints: Rowset = (0..2_000u64)
            .map(|n| {
                let v = i64::from_le_bytes(next_u64().to_le_bytes());
                let rec = ImmutableRecord::from_values([Value::from_i64(v)].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (n.to_be_bytes().to_vec(), rec)
            })
            .collect();
        let short_est = sized::<Packed>(&short_ints).unwrap().0;
        let short_actual = Packed::make(&short_ints).unwrap().resident();
        assert!(
            short_est >= short_actual,
            "short random ints est {short_est} < actual {short_actual}"
        );

        let repeated_block = vec![b'Z'; 100];
        let triple_rows: Rowset = (0..1_500u64)
            .map(|n| {
                let payload = if n % 3 == 2 {
                    repeated_block.clone()
                } else {
                    next_u64().to_le_bytes().to_vec()
                };
                let rec = ImmutableRecord::from_values([Value::from_blob(payload)].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (n.to_be_bytes().to_vec(), rec)
            })
            .collect();
        let triple_est = sized::<Packed>(&triple_rows).unwrap().0;
        let triple_actual = Packed::make(&triple_rows).unwrap().resident();
        assert!(
            triple_est >= triple_actual,
            "mixed literal/match triple est {triple_est} < actual {triple_actual}"
        );

        // Reverse-order distinct random blobs where `lz4_flex`'s non-match step acceleration
        // misses late entries: estimator must not assume matches `lz4_flex` cannot guarantee.
        for &(k, len) in &[(10usize, 128usize), (400, 64)] {
            let pool: Vec<Vec<u8>> = (0..k)
                .map(|_| {
                    let mut b = Vec::with_capacity(len);
                    while b.len() < len {
                        b.extend_from_slice(&next_u64().to_le_bytes());
                    }
                    b.truncate(len);
                    ImmutableRecord::from_values([Value::from_blob(b)].iter(), 1)
                        .unwrap()
                        .get_payload()
                        .to_vec()
                })
                .collect();
            let rev_rows: Rowset = (0..k)
                .map(|i| ((i as u32).to_be_bytes().to_vec(), pool[i].clone()))
                .chain((0..k).map(|i| {
                    (
                        ((k + i) as u32).to_be_bytes().to_vec(),
                        pool[k - 1 - i].clone(),
                    )
                }))
                .collect();
            let rev_est = sized::<Packed>(&rev_rows).unwrap().0;
            let rev_actual = Packed::make(&rev_rows).unwrap().resident();
            assert!(
                rev_est >= rev_actual,
                "reverse-order (k={k}, len={len}) est {rev_est} < actual {rev_actual}"
            );
        }

        // 3. Full SQL `sensor_room`: at `room = control_final_bytes - 1`, zero resume & zero rows.
        let run_sum = |c: &Arc<Connection>| {
            let mut rows = 0usize;
            let mut stmt = c.prepare("SELECT SUM(id) FROM t").unwrap();
            stmt.run_with_row_callback(|row| {
                let values: Vec<_> = row.get_values().cloned().collect();
                assert_eq!(values, vec![Value::from_i64(2_000 * 2_001 / 2)]);
                rows += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(rows, 1);
        };
        let setup_sensor = || {
            let budget = Arc::new(Capped::new(1 << 30));
            let db = Database::open_file(
                Arc::new(MemoryIO::new()),
                ":memory:",
                Arc::new(SqliteDialect),
            )
            .unwrap();
            let c = db
                .connect(
                    ConnectOpts::new()
                        .with_versioned_storage()
                        .with_memory(budget.clone()),
                )
                .unwrap();
            c.versioned_storage().unwrap().set_copy_rebuy(Rebuy::Room);
            c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body BLOB) COLUMNAR")
                .unwrap();
            c.execute("BEGIN").unwrap();
            let mut st = 17u64;
            for n in 1..=2_000u64 {
                let packet = make_sensor_packet(&mut st, n);
                let mut insert = c.prepare("INSERT INTO t(id,body) VALUES (?1,?2)").unwrap();
                insert
                    .bind_at(
                        std::num::NonZeroUsize::new(1).unwrap(),
                        Value::from_i64(n as i64),
                    )
                    .unwrap();
                insert
                    .bind_at(
                        std::num::NonZeroUsize::new(2).unwrap(),
                        Value::from_blob(packet),
                    )
                    .unwrap();
                insert.run_with_row_callback(|_| Ok(())).unwrap();
            }
            c.execute("COMMIT").unwrap();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            let now = budget.room().unwrap();
            if now > free {
                budget.take("other use", now - free).unwrap();
                *outstanding += now - free;
            } else {
                let refund = (*outstanding).min(free - now);
                budget.give(refund);
                *outstanding -= refund;
            }
        };

        let (_cdb, control, _cb) = setup_sensor();
        let (_tdb, test, tb) = setup_sensor();
        let sc = control.versioned_storage().unwrap();
        let st = test.versioned_storage().unwrap();
        let mut tight = 0u64;
        run_sum(&control);
        run_sum(&test);
        limit_room(&tb, &mut tight, 1_000);
        run_sum(&test);
        assert_eq!(st.copy_waiting().len(), 1);
        run_sum(&control);
        let built = sc.copy_held();
        assert!(built.0 > 0);
        let room = built.0 - 1;
        limit_room(&tb, &mut tight, room);
        let before = st.copy_counts();
        run_sum(&test);
        let after = st.copy_counts();
        assert_eq!(
            after.resumed, before.resumed,
            "waiting copy woke prematurely at {room} B (1 B below control's {})",
            built.0
        );
        assert_eq!(
            after.rebuy_rows,
            before.rebuy_rows,
            "premature retry scanned {} rows at {room} B",
            after.rebuy_rows - before.rebuy_rows
        );
        limit_room(&tb, &mut tight, 1024 * 1024);
        run_sum(&test);
        assert!(st.copy_waiting().is_empty());
        assert_eq!(st.copy_held(), built);
    }
}
