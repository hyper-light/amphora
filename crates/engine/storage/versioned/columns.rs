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
use amphora_columnar::cascade::{
    Node as ColNode, Tree as ColTree, MAX_TREE_NODES as COL_MAX_TREE_NODES,
};
use amphora_columnar::fsst::{SymbolTable as FsstSymbolTable, MAX_SYMBOLS, MAX_SYMBOL_LEN};
use amphora_columnar::pack::{
    self as col_pack, FilterOp as ColFilterOp, Layout as ColLayout, Packed as ColPacked,
    RangeMatch as ColRangeMatch,
};
use amphora_columnar::{
    Codec as ColCodec, Column as ColColumn, Encoded as ColEncoded, Strings as ColStrings,
    Values as ColValues,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};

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

type AbandonCallback = Arc<dyn Fn(u64) + Send + Sync>;

/// The copy's queue: the commits' records for one tree, handed over under the publish lock.
pub struct Feed {
    tree: u64,
    /// Where the queue's bytes are taken from as records join it, and given back to as they leave
    /// (CLAUDE.md §2): a record it refuses is not queued.
    room: Arc<dyn Source>,
    /// The caller's clock, read at each offer: what the freshness lag is measured from.
    tick: Box<dyn Fn() -> u64 + Send + Sync>,
    /// Rebuild-cost byte cap on queued changes (`0` = uncapped raw feed). Once queued bytes pass
    /// this cap, draining and rebuilding on the next read is cheaper than continuing to queue.
    queue_byte_cap: AtomicU64,
    /// When set, overflowing `queue_byte_cap` or hitting memory refusal drops this auto-rented
    /// copy immediately instead of retaining an unused feed.
    on_abandon: Option<AbandonCallback>,
    abandoned: AtomicBool,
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
            queue_byte_cap: AtomicU64::new(0),
            on_abandon: None,
            abandoned: AtomicBool::new(false),
            queue: Mutex::new(Queue::default()),
            counts: Mutex::new(FeedCounts::default()),
        }
    }

    /// A feed for an auto-rented copy: invokes `on_abandon(tree)` outside all `Feed` locks if
    /// queued changes exceed the copy's rebuild byte cost or memory pressure refuses an offer.
    pub(crate) fn new_with_abandon(
        tree: u64,
        room: Arc<dyn Source>,
        tick: Box<dyn Fn() -> u64 + Send + Sync>,
        on_abandon: AbandonCallback,
    ) -> Self {
        Self {
            tree,
            room,
            tick,
            queue_byte_cap: AtomicU64::new(0),
            on_abandon: Some(on_abandon),
            abandoned: AtomicBool::new(false),
            queue: Mutex::new(Queue::default()),
            counts: Mutex::new(FeedCounts::default()),
        }
    }

    /// Sets the derived rebuild-cost byte bound on queued changes (`0` disables the cap).
    pub(crate) fn set_rebuild_cap(&self, bytes: u64) {
        self.queue_byte_cap.store(bytes, AtomicOrdering::Release);
    }

    /// Whether this feed has been abandoned and its copy evicted.
    #[inline]
    pub fn is_abandoned(&self) -> bool {
        self.abandoned.load(AtomicOrdering::Acquire)
    }

    /// Marks this feed abandoned, drops all queued records, and returns the exact bytes released
    /// back to its memory source. Never calls `on_abandon` (caller already owns eviction).
    pub(crate) fn abandon(&self) -> u64 {
        self.abandoned.store(true, AtomicOrdering::Release);
        let freed = {
            let mut q = self.queue.lock();
            q.records.clear();
            std::mem::take(&mut q.bytes)
        };
        self.released(freed);
        as_u64(freed)
    }

    /// Marks commit `ts` lost when memory pressure prevented decoding column ops for the commit.
    pub(crate) fn mark_lost(&self, ts: Ts) {
        if self.is_abandoned() {
            return;
        }
        let mut notify_abandon = false;
        let freed = {
            let mut q = self.queue.lock();
            q.lost = Some(q.lost.map_or((ts, ts), |(first, _)| (first, ts)));
            let mut counts = self.counts.lock();
            counts.lost = counts.lost.saturating_add(1);
            if self.on_abandon.is_some() {
                q.records.clear();
                self.abandoned.store(true, AtomicOrdering::Release);
                notify_abandon = true;
                std::mem::take(&mut q.bytes)
            } else {
                0
            }
        };
        self.released(freed);
        if notify_abandon {
            if let Some(cb) = &self.on_abandon {
                cb(self.tree);
            }
        }
    }

    /// The commit `ts`'s changes (call in timestamp order: under the publish lock). Never refuses
    /// the commit: a record its memory source refuses or that pushes queued bytes past the copy's
    /// rebuild byte cost is not queued, and the copy is behind (or evicted when auto-rented).
    pub fn offer(&self, ts: Ts, ops: &[Op]) {
        if self.is_abandoned() {
            return;
        }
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
        let cap = self.queue_byte_cap.load(AtomicOrdering::Acquire);
        // Reserve from `self.room` strictly OUTSIDE `self.queue` lock so any reclaimer callback
        // invoked by `Source::take` can call `self.abandon()` on this feed without self-deadlock.
        let within_cap = cap == 0 || as_u64(bytes) <= cap;
        let taken = within_cap && self.room.take(QUEUE, as_u64(bytes)).is_ok();
        let mut release_bytes = 0usize;
        let mut notify_abandon = false;
        {
            let mut q = self.queue.lock();
            let mut counts = self.counts.lock();
            counts.put_bytes = counts.put_bytes.saturating_add(as_u64(puts));
            if self.abandoned.load(AtomicOrdering::Acquire) {
                if taken {
                    release_bytes = bytes;
                }
            } else {
                let over_cap = cap > 0 && as_u64(q.bytes.saturating_add(bytes)) > cap;
                if taken && !over_cap {
                    q.bytes = q.bytes.saturating_add(bytes);
                    q.records.push_back(Queued { ts, at, changes });
                    counts.offered = counts.offered.saturating_add(1);
                } else {
                    if taken {
                        release_bytes = release_bytes.saturating_add(bytes);
                    }
                    q.lost = Some(q.lost.map_or((ts, ts), |(first, _)| (first, ts)));
                    counts.lost = counts.lost.saturating_add(1);
                    if over_cap || self.on_abandon.is_some() {
                        q.records.clear();
                        release_bytes = release_bytes.saturating_add(std::mem::take(&mut q.bytes));
                        if self.on_abandon.is_some() {
                            self.abandoned.store(true, AtomicOrdering::Release);
                            notify_abandon = true;
                        }
                    }
                }
            }
        }
        self.released(release_bytes);
        if notify_abandon {
            if let Some(cb) = &self.on_abandon {
                cb(self.tree);
            }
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

/// Integer comparison operator evaluated directly over compressed [`Chunk::Columnar`] streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntFilterOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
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
    /// Evaluates an integer comparison directly over compressed columnar chunks without full
    /// SQLite record or column-vector materialization when `col` is stored as homogeneous
    /// canonical integers. Returns `Ok(Some(mask))` with `mask.len() == self.len()`, or
    /// `Ok(None)` when callers should fall back to generic vector filtering.
    fn filter_int_column(
        &self,
        col: usize,
        op: IntFilterOp,
        target: i64,
    ) -> Result<Option<Vec<bool>>> {
        let _ = (col, op, target);
        Ok(None)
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
/// column independently chunked at [`CHUNK_TARGET`] and compressed iff smaller than raw) or an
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
    /// Fused compressed integer filter evaluations served directly on [`Chunk::Columnar`] chunks.
    fused_filter_hits: AtomicU64,
    #[cfg(test)]
    column_decompressions: Vec<AtomicU64>,
}

/// Column and arity chunk flush target: one engine page ([`PAGE_SIZE`], a canonical format value;
/// keeps LZ4 decompression L1-cache-resident and bounds peak build and sizing staging).
const CHUNK_TARGET: usize = PAGE_SIZE;

/// Leading little-endian `u32` uncompressed byte length written by
/// `lz4_flex::block::compress_prepend_size`.
const LZ4_SIZE_PREFIX: usize = std::mem::size_of::<u32>();

/// LZ4 Block Format Specification constants (<https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md>):
/// 16-bit LE match offset, 4-bit nibble overflow sentinel (`15`), and minimum match length
/// (`MINMATCH = 4`).
const LZ4_MATCH_OFFSET_BYTES: usize = std::mem::size_of::<u16>();
const LZ4_NIBBLE_MAX: usize = 0x0f;
const LZ4_MIN_MATCH: usize = 4;

/// Wire minimum bytes for one encoded [`Chunk`] (`tag(1) + leb(len>=1)(1) + payload(>=1)`) and
/// one column stream in a non-empty block (`leb(chunks>=1)(1) + MIN_CHUNK_WIRE_BYTES`).
const MIN_CHUNK_WIRE_BYTES: usize = 3;
const MIN_COLUMN_WIRE_BYTES: usize = 1 + MIN_CHUNK_WIRE_BYTES;

/// Wire tag distinguishing v2 columnar/LZ4 [`Packed`] blocks from legacy v1 blocks. `[0x80, 0x00]`
/// is a non-canonical LEB128 sequence that `push_leb` never emits, so it can never collide with
/// any v1 block's leading row count.
const PACKED_V2_TAG: [u8; 4] = [0x80, 0x00, b'P', 2];

/// One stored chunk of a column or arity stream: stored with `amphora-columnar`
/// (`FastLanes` / `BtrBlocks` FSST) or LZ4 (with 4-byte LE uncompressed length prepended)
/// choosing whichever representation is strictly smaller than raw bytes.
#[derive(Clone, Debug)]
enum Chunk {
    Raw(Vec<u8>),
    Lz4(Vec<u8>),
    Columnar(Vec<u8>),
}

/// Overhead of one [`Chunk`] slot inside a `Vec<Chunk>`.
const CHUNK_HEAD: usize = std::mem::size_of::<Chunk>();

/// Columnar chunk wire type tags (`Chunk::Columnar` header byte low 2 bits).
const COL_KIND_INT: u8 = 0;
const COL_KIND_REAL: u8 = 1;
const COL_KIND_TEXT: u8 = 2;
const COL_FLAG_FASTLANES: u8 = 0x04;
const COL_FLAG_HAS_VALID: u8 = 0x08;
const COL_RESERVED_MASK: u8 = 0xf0;

/// Columnar AST node tags (1:1 with `amphora_columnar::cascade::Node`).
const NODE_INT_RAW: u8 = 0;
const NODE_INT_ONE: u8 = 1;
const NODE_INT_PACKED: u8 = 2;
const NODE_INT_DELTA: u8 = 3;
const NODE_INT_RLE: u8 = 4;
const NODE_INT_DICT: u8 = 5;
const NODE_DBL_RAW: u8 = 6;
const NODE_DBL_ONE: u8 = 7;
const NODE_DBL_RLE: u8 = 8;
const NODE_DBL_DICT: u8 = 9;
const NODE_DBL_DECIMAL: u8 = 10;
const NODE_STR_RAW: u8 = 11;
const NODE_STR_ONE: u8 = 12;
const NODE_STR_DICT: u8 = 13;
const NODE_STR_FSST: u8 = 14;

/// Canonical minimal SQLite serial type for a signed 64-bit integer (SQLite File Format §2.1).
fn minimal_int_serial_type(v: i64) -> u64 {
    if v == 0 {
        8
    } else if v == 1 {
        9
    } else if i8::try_from(v).is_ok() {
        1
    } else if i16::try_from(v).is_ok() {
        2
    } else if (-8_388_608..=8_388_607).contains(&v) {
        3
    } else if i32::try_from(v).is_ok() {
        4
    } else if (-140_737_488_355_328..=140_737_488_355_327).contains(&v) {
        5
    } else {
        6
    }
}

/// Appends the canonical SQLite serial type and big-endian payload bytes of integer `v`.
fn push_minimal_int_field(v: i64, st_out: &mut Vec<u8>, val_out: &mut Vec<u8>) {
    let st = minimal_int_serial_type(v);
    push_sqlite_varint(st_out, st);
    let be = v.to_be_bytes();
    let slice = match st {
        8 | 9 => &[][..],
        1 => be.get(7..8).unwrap_or(&[]),
        2 => be.get(6..8).unwrap_or(&[]),
        3 => be.get(5..8).unwrap_or(&[]),
        4 => be.get(4..8).unwrap_or(&[]),
        5 => be.get(2..8).unwrap_or(&[]),
        _ => &be[..],
    };
    val_out.extend_from_slice(slice);
}

/// Parses a raw column chunk `[leb(st_len), st_buf, val_buf]` into an `amphora_columnar::Column`
/// iff it holds at least one non-null value and every non-null value has one canonical lossless
/// SQLite type (minimal-width `Int`, non-NaN `Real`, or valid UTF-8 `Text`).
fn try_parse_columnar_chunk(raw: &[u8]) -> Option<(u8, ColColumn)> {
    let mut at = 0usize;
    let st_len = read_leb(raw, &mut at).ok()?;
    if st_len == 0 {
        return None;
    }
    let st_end = at.checked_add(st_len)?;
    let mut hdr = raw.get(at..st_end)?;
    let mut body = raw.get(st_end..)?;

    // First pass: verify homogeneous canonical type and count rows.
    let mut kind: Option<u8> = None;
    let mut rows = 0usize;
    let mut has_null = false;
    let mut scan_hdr = hdr;
    let mut scan_body = body;
    while !scan_hdr.is_empty() {
        let (st, slen) = read_varint(scan_hdr).ok()?;
        let vlen = serial_type_size(st)?;
        let val = scan_body.get(..vlen)?;
        match st {
            0 => has_null = true,
            1..=6 | 8 | 9 => {
                let ColumnValue::Int(i) = decode_column_value(st, val).ok()? else {
                    return None;
                };
                if st != minimal_int_serial_type(i) {
                    return None;
                }
                if kind.is_some_and(|k| k != COL_KIND_INT) {
                    return None;
                }
                kind = Some(COL_KIND_INT);
            }
            7 => {
                let arr: [u8; 8] = val.try_into().ok()?;
                if f64::from_be_bytes(arr).is_nan() {
                    return None;
                }
                if kind.is_some_and(|k| k != COL_KIND_REAL) {
                    return None;
                }
                kind = Some(COL_KIND_REAL);
            }
            n if n >= 13 && n & 1 == 1 => {
                crate::types::validate_utf8(val)?;
                if kind.is_some_and(|k| k != COL_KIND_TEXT) {
                    return None;
                }
                kind = Some(COL_KIND_TEXT);
            }
            _ => return None,
        }
        scan_hdr = scan_hdr.get(slen..)?;
        scan_body = scan_body.get(vlen..)?;
        rows = rows.checked_add(1)?;
    }
    if !scan_body.is_empty() || rows == 0 {
        return None;
    }
    let kind = kind?;

    let mut valid = if has_null {
        Some(Vec::with_capacity(rows))
    } else {
        None
    };

    let values = match kind {
        COL_KIND_INT => {
            let mut ints = Vec::with_capacity(rows);
            while !hdr.is_empty() {
                let (st, slen) = read_varint(hdr).ok()?;
                let vlen = serial_type_size(st)?;
                let val = body.get(..vlen)?;
                if st == 0 {
                    ints.push(0);
                    if let Some(v) = &mut valid {
                        v.push(false);
                    }
                } else {
                    let ColumnValue::Int(i) = decode_column_value(st, val).ok()? else {
                        return None;
                    };
                    ints.push(i);
                    if let Some(v) = &mut valid {
                        v.push(true);
                    }
                }
                hdr = hdr.get(slen..)?;
                body = body.get(vlen..)?;
            }
            ColValues::Int(ints)
        }
        COL_KIND_REAL => {
            let mut dbls = Vec::with_capacity(rows);
            while !hdr.is_empty() {
                let (st, slen) = read_varint(hdr).ok()?;
                let vlen = serial_type_size(st)?;
                let val = body.get(..vlen)?;
                if st == 0 {
                    dbls.push(0.0);
                    if let Some(v) = &mut valid {
                        v.push(false);
                    }
                } else {
                    let arr: [u8; 8] = val.try_into().ok()?;
                    dbls.push(f64::from_be_bytes(arr));
                    if let Some(v) = &mut valid {
                        v.push(true);
                    }
                }
                hdr = hdr.get(slen..)?;
                body = body.get(vlen..)?;
            }
            ColValues::Double(dbls)
        }
        COL_KIND_TEXT => {
            let mut strs = ColStrings::new();
            while !hdr.is_empty() {
                let (st, slen) = read_varint(hdr).ok()?;
                let vlen = serial_type_size(st)?;
                let val = body.get(..vlen)?;
                if st == 0 {
                    strs.push(&[]);
                    if let Some(v) = &mut valid {
                        v.push(false);
                    }
                } else {
                    strs.push(val);
                    if let Some(v) = &mut valid {
                        v.push(true);
                    }
                }
                hdr = hdr.get(slen..)?;
                body = body.get(vlen..)?;
            }
            ColValues::Str(strs)
        }
        _ => return None,
    };

    Some((kind, ColColumn { values, valid }))
}

fn push_u64_le(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn read_u64_le(bytes: &[u8], at: &mut usize) -> Result<u64> {
    let slice = take(bytes, at, std::mem::size_of::<u64>())?;
    let arr: [u8; 8] = slice
        .try_into()
        .map_err(|_| corrupt("truncated u64 in columnar chunk"))?;
    Ok(u64::from_le_bytes(arr))
}

fn encode_packed_wire(p: &ColPacked, out: &mut Vec<u8>) -> Option<()> {
    let layout_byte = match p.layout {
        ColLayout::Horizontal => 0u8,
        ColLayout::Interleaved => 1u8,
    };
    let width_byte = u8::try_from(p.width).ok()?;
    out.push(layout_byte);
    out.push(width_byte);
    push_u64_le(out, p.base);
    push_leb(out, p.len);
    for &w in &p.words {
        push_u64_le(out, w);
    }
    Some(())
}

fn encode_columnar_wire(kind: u8, enc: &ColEncoded) -> Option<Vec<u8>> {
    if enc.len == 0 || enc.tree.nodes.is_empty() {
        return None;
    }
    let mut header = kind & 0x03;
    if enc.codec == ColCodec::FastLanes {
        header |= COL_FLAG_FASTLANES;
    }
    if enc.valid.is_some() {
        header |= COL_FLAG_HAS_VALID;
    }
    let mut out = Vec::with_capacity(enc.bytes().saturating_add(32));
    out.push(header);
    push_leb(&mut out, enc.len);
    if let Some(words) = &enc.valid {
        let need_words = enc.len.div_ceil(usize::try_from(u64::BITS).ok()?);
        if words.len() != need_words {
            return None;
        }
        for &w in words {
            push_u64_le(&mut out, w);
        }
    }
    push_leb(&mut out, enc.tree.nodes.len());
    for node in &enc.tree.nodes {
        match node {
            ColNode::IntRaw(v) => {
                out.push(NODE_INT_RAW);
                push_leb(&mut out, v.len());
                for &x in v {
                    push_u64_le(&mut out, x);
                }
            }
            ColNode::IntOne { value, len } => {
                out.push(NODE_INT_ONE);
                push_u64_le(&mut out, *value);
                push_leb(&mut out, *len);
            }
            ColNode::IntPacked(p) => {
                out.push(NODE_INT_PACKED);
                encode_packed_wire(p, &mut out)?;
            }
            ColNode::IntDelta { bases, deltas } => {
                out.push(NODE_INT_DELTA);
                encode_packed_wire(deltas, &mut out)?;
                if bases.len() != col_pack::delta_bases(deltas.len) {
                    return None;
                }
                for &b in bases {
                    push_u64_le(&mut out, b);
                }
            }
            ColNode::IntRle {
                len,
                values,
                lengths,
            } => {
                out.push(NODE_INT_RLE);
                push_leb(&mut out, *len);
                push_leb(&mut out, *values);
                push_leb(&mut out, *lengths);
            }
            ColNode::IntDict { dict, codes } => {
                out.push(NODE_INT_DICT);
                push_leb(&mut out, *dict);
                push_leb(&mut out, *codes);
            }
            ColNode::DblRaw(v) => {
                out.push(NODE_DBL_RAW);
                push_leb(&mut out, v.len());
                for &x in v {
                    push_u64_le(&mut out, x.to_bits());
                }
            }
            ColNode::DblOne { value, len } => {
                out.push(NODE_DBL_ONE);
                push_u64_le(&mut out, value.to_bits());
                push_leb(&mut out, *len);
            }
            ColNode::DblRle {
                len,
                values,
                lengths,
            } => {
                out.push(NODE_DBL_RLE);
                push_leb(&mut out, *len);
                push_leb(&mut out, *values);
                push_leb(&mut out, *lengths);
            }
            ColNode::DblDict { dict, codes } => {
                out.push(NODE_DBL_DICT);
                push_leb(&mut out, *dict);
                push_leb(&mut out, *codes);
            }
            ColNode::DblDecimal {
                digits,
                exponents,
                patches,
            } => {
                out.push(NODE_DBL_DECIMAL);
                push_leb(&mut out, *digits);
                push_leb(&mut out, *exponents);
                push_leb(&mut out, patches.len());
                for &(row_idx, val) in patches {
                    push_leb(&mut out, row_idx);
                    push_u64_le(&mut out, val.to_bits());
                }
            }
            ColNode::StrRaw { bytes, lengths } => {
                out.push(NODE_STR_RAW);
                push_leb(&mut out, bytes.len());
                out.extend_from_slice(bytes);
                push_leb(&mut out, *lengths);
            }
            ColNode::StrOne { value, len } => {
                out.push(NODE_STR_ONE);
                push_leb(&mut out, value.len());
                out.extend_from_slice(value);
                push_leb(&mut out, *len);
            }
            ColNode::StrDict { dict, codes } => {
                out.push(NODE_STR_DICT);
                push_leb(&mut out, *dict);
                push_leb(&mut out, *codes);
            }
            ColNode::StrFsst {
                table,
                bytes,
                lengths,
            } => {
                out.push(NODE_STR_FSST);
                let sym_count = u8::try_from(table.symbol_count()).ok()?;
                out.push(sym_count);
                for code in 0..sym_count {
                    let sym = table.symbol(code)?;
                    let sym_len = u8::try_from(sym.len()).ok()?;
                    out.push(sym_len);
                    out.extend_from_slice(sym);
                }
                push_leb(&mut out, bytes.len());
                out.extend_from_slice(bytes);
                push_leb(&mut out, *lengths);
            }
        }
    }
    Some(out)
}

fn columnar_chunk_kind(data: &[u8]) -> Option<u8> {
    let header = *data.first()?;
    if header & COL_RESERVED_MASK != 0 {
        return None;
    }
    let kind = header & 0x03;
    if kind <= COL_KIND_TEXT {
        Some(kind)
    } else {
        None
    }
}

fn check_child_node(
    at: usize,
    child: usize,
    node_count: usize,
    referenced: &mut u16,
) -> Result<()> {
    if child <= at || child >= node_count {
        return Err(corrupt("invalid child node index in columnar chunk"));
    }
    let shift = u32::try_from(child).map_err(|_| corrupt("child node index overflow"))?;
    let bit = 1u16
        .checked_shl(shift)
        .ok_or_else(|| corrupt("child node index exceeds cascade bound"))?;
    if *referenced & bit != 0 {
        return Err(corrupt("columnar child node referenced more than once"));
    }
    *referenced |= bit;
    Ok(())
}

fn root_tag_matches_kind(kind: u8, tag: u8) -> bool {
    match kind {
        COL_KIND_INT => matches!(
            tag,
            NODE_INT_RAW
                | NODE_INT_ONE
                | NODE_INT_PACKED
                | NODE_INT_DELTA
                | NODE_INT_RLE
                | NODE_INT_DICT
        ),
        COL_KIND_REAL => matches!(
            tag,
            NODE_DBL_RAW | NODE_DBL_ONE | NODE_DBL_RLE | NODE_DBL_DICT | NODE_DBL_DECIMAL
        ),
        COL_KIND_TEXT => matches!(
            tag,
            NODE_STR_RAW | NODE_STR_ONE | NODE_STR_DICT | NODE_STR_FSST
        ),
        _ => false,
    }
}

fn validate_packed_wire(bytes: &[u8], at: &mut usize, max_rows: usize) -> Result<usize> {
    let layout_byte = *take(bytes, at, 1)?
        .first()
        .ok_or_else(|| corrupt("missing packed layout"))?;
    let layout = match layout_byte {
        0 => ColLayout::Horizontal,
        1 => ColLayout::Interleaved,
        _ => return Err(corrupt("invalid packed layout")),
    };
    let width = u32::from(
        *take(bytes, at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing packed width"))?,
    );
    if width > u64::BITS {
        return Err(corrupt("packed bit width above 64"));
    }
    let _base = read_u64_le(bytes, at)?;
    let len = read_leb(bytes, at)?;
    if len > max_rows {
        return Err(corrupt("packed node length exceeds chunk row count"));
    }
    let max_alloc = usize::try_from(isize::MAX).unwrap_or(usize::MAX);
    let unit = match layout {
        ColLayout::Horizontal => col_pack::GROUP,
        ColLayout::Interleaved => col_pack::VECTOR,
    };
    let padded_len = len
        .div_ceil(unit)
        .checked_mul(unit)
        .ok_or_else(|| corrupt("packed length overflow"))?;
    if padded_len
        .checked_mul(std::mem::size_of::<u64>())
        .is_none_or(|b| b > max_alloc)
    {
        return Err(corrupt("packed allocation bound exceeded"));
    }
    let word_count = col_pack::padded_words(layout, width, len)
        .map_err(|_| corrupt("packed word count overflow"))?;
    let word_bytes = word_count
        .checked_mul(std::mem::size_of::<u64>())
        .ok_or_else(|| corrupt("packed word bytes overflow"))?;
    let _ = take(bytes, at, word_bytes)?;
    Ok(len)
}

/// Validates a [`Chunk::Columnar`] wire payload in `O(data.len())` with zero heap allocations
/// against `max_rows`, returning the verified chunk row count (`1..=max_rows`) before
/// `known_size`, `decode`, or fused filtering reserves any memory.
fn validate_columnar_wire(data: &[u8], max_rows: usize) -> Result<usize> {
    let mut at = 0usize;
    let header = *take(data, &mut at, 1)?
        .first()
        .ok_or_else(|| corrupt("empty columnar chunk"))?;
    if header & COL_RESERVED_MASK != 0 {
        return Err(corrupt("reserved flags set in columnar chunk"));
    }
    let kind = header & 0x03;
    if kind > COL_KIND_TEXT {
        return Err(corrupt("unknown columnar chunk kind"));
    }
    let len = read_leb(data, &mut at)?;
    if len == 0 || len > max_rows {
        return Err(corrupt("columnar chunk row count out of bounds"));
    }
    if header & COL_FLAG_HAS_VALID != 0 {
        let word_bits = usize::try_from(u64::BITS).unwrap_or(64);
        let words = len.div_ceil(word_bits);
        let word_bytes = words
            .checked_mul(std::mem::size_of::<u64>())
            .ok_or_else(|| corrupt("columnar valid bitmap overflow"))?;
        let _ = take(data, &mut at, word_bytes)?;
    }
    let node_count = read_leb(data, &mut at)?;
    if node_count == 0
        || node_count > COL_MAX_TREE_NODES
        || node_count > data.len().saturating_sub(at)
    {
        return Err(corrupt("invalid node count in columnar chunk"));
    }
    let word_size = std::mem::size_of::<u64>();
    let max_alloc = usize::try_from(isize::MAX).unwrap_or(usize::MAX);
    let max_total_rows = len
        .checked_mul(node_count)
        .ok_or_else(|| corrupt("columnar total node rows overflow"))?;
    let mut referenced: u16 = 1u16;
    let mut total_node_rows = 0usize;
    for idx in 0..node_count {
        let tag = *take(data, &mut at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing columnar node tag"))?;
        if idx == 0 && !root_tag_matches_kind(kind, tag) {
            return Err(corrupt("root columnar node tag mismatches column kind"));
        }
        let node_rows = match tag {
            NODE_INT_RAW | NODE_DBL_RAW => {
                let n = read_leb(data, &mut at)?;
                if n > len || (idx == 0 && n != len) {
                    return Err(corrupt("raw node length exceeds chunk row count"));
                }
                let byte_len = n
                    .checked_mul(word_size)
                    .ok_or_else(|| corrupt("raw node length overflow"))?;
                let _ = take(data, &mut at, byte_len)?;
                n
            }
            NODE_INT_ONE | NODE_DBL_ONE => {
                let _ = read_u64_le(data, &mut at)?;
                let n = read_leb(data, &mut at)?;
                if n > len || (idx == 0 && n != len) {
                    return Err(corrupt("constant node length exceeds chunk row count"));
                }
                n
            }
            NODE_INT_PACKED => {
                let plen = validate_packed_wire(data, &mut at, len)?;
                if idx == 0 && plen != len {
                    return Err(corrupt("root packed node length mismatch"));
                }
                plen
            }
            NODE_INT_DELTA => {
                let dlen = validate_packed_wire(data, &mut at, len)?;
                if idx == 0 && dlen != len {
                    return Err(corrupt("root delta node length mismatch"));
                }
                let base_count = col_pack::delta_bases(dlen);
                let base_bytes = base_count
                    .checked_mul(word_size)
                    .ok_or_else(|| corrupt("delta bases length overflow"))?;
                let _ = take(data, &mut at, base_bytes)?;
                dlen
            }
            NODE_INT_RLE | NODE_DBL_RLE => {
                let rle_len = read_leb(data, &mut at)?;
                if rle_len > len || (idx == 0 && rle_len != len) {
                    return Err(corrupt("rle node length exceeds chunk row count"));
                }
                let values = read_leb(data, &mut at)?;
                let lengths = read_leb(data, &mut at)?;
                check_child_node(idx, values, node_count, &mut referenced)?;
                check_child_node(idx, lengths, node_count, &mut referenced)?;
                rle_len
            }
            NODE_INT_DICT | NODE_DBL_DICT | NODE_STR_DICT => {
                let dict = read_leb(data, &mut at)?;
                let codes = read_leb(data, &mut at)?;
                check_child_node(idx, dict, node_count, &mut referenced)?;
                check_child_node(idx, codes, node_count, &mut referenced)?;
                len
            }
            NODE_DBL_DECIMAL => {
                let digits = read_leb(data, &mut at)?;
                let exponents = read_leb(data, &mut at)?;
                check_child_node(idx, digits, node_count, &mut referenced)?;
                check_child_node(idx, exponents, node_count, &mut referenced)?;
                let patch_count = read_leb(data, &mut at)?;
                let max_patches = data
                    .len()
                    .saturating_sub(at)
                    .checked_div(word_size.saturating_add(1))
                    .unwrap_or(0);
                if patch_count > len || patch_count > max_patches {
                    return Err(corrupt("decimal patch count exceeds bound"));
                }
                for _ in 0..patch_count {
                    let row_idx = read_leb(data, &mut at)?;
                    if row_idx >= len {
                        return Err(corrupt("decimal patch index exceeds chunk row count"));
                    }
                    let _ = read_u64_le(data, &mut at)?;
                }
                len
            }
            NODE_STR_RAW => {
                let blen = read_leb(data, &mut at)?;
                let _ = take(data, &mut at, blen)?;
                let lengths = read_leb(data, &mut at)?;
                check_child_node(idx, lengths, node_count, &mut referenced)?;
                len
            }
            NODE_STR_ONE => {
                let blen = read_leb(data, &mut at)?;
                let _ = take(data, &mut at, blen)?;
                let n = read_leb(data, &mut at)?;
                if n > len || (idx == 0 && n != len) {
                    return Err(corrupt(
                        "string constant node length exceeds chunk row count",
                    ));
                }
                if blen.checked_mul(n).is_none_or(|b| b > max_alloc) {
                    return Err(corrupt("string constant node byte length overflow"));
                }
                n
            }
            NODE_STR_FSST => {
                let sym_count = usize::from(
                    *take(data, &mut at, 1)?
                        .first()
                        .ok_or_else(|| corrupt("missing fsst symbol count"))?,
                );
                if sym_count > MAX_SYMBOLS {
                    return Err(corrupt("fsst symbol count exceeds 255"));
                }
                for _ in 0..sym_count {
                    let slen = usize::from(
                        *take(data, &mut at, 1)?
                            .first()
                            .ok_or_else(|| corrupt("missing fsst symbol length"))?,
                    );
                    if slen == 0 || slen > MAX_SYMBOL_LEN {
                        return Err(corrupt("invalid fsst symbol length"));
                    }
                    let _ = take(data, &mut at, slen)?;
                }
                let blen = read_leb(data, &mut at)?;
                let _ = take(data, &mut at, blen)?;
                let lengths = read_leb(data, &mut at)?;
                check_child_node(idx, lengths, node_count, &mut referenced)?;
                len
            }
            _ => return Err(corrupt("unknown columnar node tag")),
        };
        total_node_rows = total_node_rows
            .checked_add(node_rows)
            .ok_or_else(|| corrupt("columnar total node rows overflow"))?;
        if total_node_rows > max_total_rows {
            return Err(corrupt("columnar total node rows exceed bound"));
        }
    }
    let all_nodes = u32::try_from(node_count)
        .ok()
        .and_then(|s| 1u16.checked_shl(s))
        .and_then(|v| v.checked_sub(1))
        .ok_or_else(|| corrupt("columnar node mask overflow"))?;
    if referenced != all_nodes {
        return Err(corrupt("unreferenced node in columnar chunk"));
    }
    if at != data.len() {
        return Err(corrupt("trailing bytes in columnar chunk"));
    }
    Ok(len)
}

fn decode_packed_wire(bytes: &[u8], at: &mut usize) -> Result<ColPacked> {
    let layout_byte = *take(bytes, at, 1)?
        .first()
        .ok_or_else(|| corrupt("missing packed layout"))?;
    let layout = match layout_byte {
        0 => ColLayout::Horizontal,
        1 => ColLayout::Interleaved,
        _ => return Err(corrupt("invalid packed layout")),
    };
    let width = u32::from(
        *take(bytes, at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing packed width"))?,
    );
    if width > u64::BITS {
        return Err(corrupt("packed bit width above 64"));
    }
    let base = read_u64_le(bytes, at)?;
    let len = read_leb(bytes, at)?;
    let word_count = col_pack::padded_words(layout, width, len)
        .map_err(|_| corrupt("packed word count overflow"))?;
    let mut words = Vec::new();
    words
        .try_reserve_exact(word_count)
        .map_err(|_| LimboError::OutOfMemory)?;
    for _ in 0..word_count {
        words.push(read_u64_le(bytes, at)?);
    }
    Ok(ColPacked {
        layout,
        width,
        base,
        len,
        words,
    })
}

fn decode_columnar_wire(data: &[u8], max_rows: usize) -> Result<(u8, ColEncoded)> {
    let _ = validate_columnar_wire(data, max_rows)?;
    let mut at = 0usize;
    let header = *take(data, &mut at, 1)?
        .first()
        .ok_or_else(|| corrupt("empty columnar chunk"))?;
    let kind = header & 0x03;
    let codec = if header & COL_FLAG_FASTLANES != 0 {
        ColCodec::FastLanes
    } else {
        ColCodec::BtrBlocks
    };
    let len = read_leb(data, &mut at)?;
    let valid = if header & COL_FLAG_HAS_VALID != 0 {
        let word_bits = usize::try_from(u64::BITS).unwrap_or(64);
        let words = len.div_ceil(word_bits);
        let mut out = Vec::new();
        out.try_reserve_exact(words)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..words {
            out.push(read_u64_le(data, &mut at)?);
        }
        Some(out)
    } else {
        None
    };
    let node_count = read_leb(data, &mut at)?;
    let mut nodes = Vec::new();
    nodes
        .try_reserve_exact(node_count)
        .map_err(|_| LimboError::OutOfMemory)?;
    for _ in 0..node_count {
        let tag = *take(data, &mut at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing columnar node tag"))?;
        let node = match tag {
            NODE_INT_RAW => {
                let n = read_leb(data, &mut at)?;
                let mut v = Vec::new();
                v.try_reserve_exact(n)
                    .map_err(|_| LimboError::OutOfMemory)?;
                for _ in 0..n {
                    v.push(read_u64_le(data, &mut at)?);
                }
                ColNode::IntRaw(v)
            }
            NODE_INT_ONE => ColNode::IntOne {
                value: read_u64_le(data, &mut at)?,
                len: read_leb(data, &mut at)?,
            },
            NODE_INT_PACKED => ColNode::IntPacked(decode_packed_wire(data, &mut at)?),
            NODE_INT_DELTA => {
                let deltas = decode_packed_wire(data, &mut at)?;
                let base_count = col_pack::delta_bases(deltas.len);
                let mut bases = Vec::new();
                bases
                    .try_reserve_exact(base_count)
                    .map_err(|_| LimboError::OutOfMemory)?;
                for _ in 0..base_count {
                    bases.push(read_u64_le(data, &mut at)?);
                }
                ColNode::IntDelta { bases, deltas }
            }
            NODE_INT_RLE => ColNode::IntRle {
                len: read_leb(data, &mut at)?,
                values: read_leb(data, &mut at)?,
                lengths: read_leb(data, &mut at)?,
            },
            NODE_INT_DICT => ColNode::IntDict {
                dict: read_leb(data, &mut at)?,
                codes: read_leb(data, &mut at)?,
            },
            NODE_DBL_RAW => {
                let n = read_leb(data, &mut at)?;
                let mut v = Vec::new();
                v.try_reserve_exact(n)
                    .map_err(|_| LimboError::OutOfMemory)?;
                for _ in 0..n {
                    v.push(f64::from_bits(read_u64_le(data, &mut at)?));
                }
                ColNode::DblRaw(v)
            }
            NODE_DBL_ONE => ColNode::DblOne {
                value: f64::from_bits(read_u64_le(data, &mut at)?),
                len: read_leb(data, &mut at)?,
            },
            NODE_DBL_RLE => ColNode::DblRle {
                len: read_leb(data, &mut at)?,
                values: read_leb(data, &mut at)?,
                lengths: read_leb(data, &mut at)?,
            },
            NODE_DBL_DICT => ColNode::DblDict {
                dict: read_leb(data, &mut at)?,
                codes: read_leb(data, &mut at)?,
            },
            NODE_DBL_DECIMAL => {
                let digits = read_leb(data, &mut at)?;
                let exponents = read_leb(data, &mut at)?;
                let patch_count = read_leb(data, &mut at)?;
                let mut patches = Vec::new();
                patches
                    .try_reserve_exact(patch_count)
                    .map_err(|_| LimboError::OutOfMemory)?;
                for _ in 0..patch_count {
                    let row_idx = read_leb(data, &mut at)?;
                    let val = f64::from_bits(read_u64_le(data, &mut at)?);
                    patches.push((row_idx, val));
                }
                ColNode::DblDecimal {
                    digits,
                    exponents,
                    patches,
                }
            }
            NODE_STR_RAW => {
                let blen = read_leb(data, &mut at)?;
                let bytes = take(data, &mut at, blen)?.to_vec();
                let lengths = read_leb(data, &mut at)?;
                ColNode::StrRaw { bytes, lengths }
            }
            NODE_STR_ONE => {
                let blen = read_leb(data, &mut at)?;
                let value = take(data, &mut at, blen)?.to_vec();
                let len = read_leb(data, &mut at)?;
                ColNode::StrOne { value, len }
            }
            NODE_STR_DICT => ColNode::StrDict {
                dict: read_leb(data, &mut at)?,
                codes: read_leb(data, &mut at)?,
            },
            NODE_STR_FSST => {
                let sym_count = usize::from(
                    *take(data, &mut at, 1)?
                        .first()
                        .ok_or_else(|| corrupt("missing fsst symbol count"))?,
                );
                let mut syms: Vec<&[u8]> = Vec::new();
                syms.try_reserve_exact(sym_count)
                    .map_err(|_| LimboError::OutOfMemory)?;
                for _ in 0..sym_count {
                    let slen = usize::from(
                        *take(data, &mut at, 1)?
                            .first()
                            .ok_or_else(|| corrupt("missing fsst symbol length"))?,
                    );
                    syms.push(take(data, &mut at, slen)?);
                }
                let table = FsstSymbolTable::from_symbols(&syms)
                    .map_err(|_| corrupt("invalid fsst symbol table in columnar chunk"))?;
                let blen = read_leb(data, &mut at)?;
                let bytes = take(data, &mut at, blen)?.to_vec();
                let lengths = read_leb(data, &mut at)?;
                ColNode::StrFsst {
                    table: Box::new(table),
                    bytes,
                    lengths,
                }
            }
            _ => return Err(corrupt("unknown columnar node tag")),
        };
        nodes.push(node);
    }
    Ok((
        kind,
        ColEncoded {
            codec,
            len,
            valid,
            tree: ColTree { nodes },
        },
    ))
}

fn pack_valid_bitmap(valid: &[bool]) -> Vec<u64> {
    let word_bits = usize::try_from(u64::BITS).unwrap_or(64);
    let mut words = Vec::with_capacity(valid.len().div_ceil(word_bits));
    for chunk in valid.chunks(word_bits) {
        let mut word = 0u64;
        for (bit, &on) in chunk.iter().enumerate() {
            if on {
                let shift = u32::try_from(bit).unwrap_or(0);
                word |= 1u64.wrapping_shl(shift);
            }
        }
        words.push(word);
    }
    words
}

fn shift_col_node_children(node: ColNode, offset: usize) -> Option<ColNode> {
    Some(match node {
        ColNode::IntRaw(v) => ColNode::IntRaw(v),
        ColNode::IntOne { value, len } => ColNode::IntOne { value, len },
        ColNode::IntPacked(p) => ColNode::IntPacked(p),
        ColNode::IntDelta { bases, deltas } => ColNode::IntDelta { bases, deltas },
        ColNode::IntRle {
            len,
            values,
            lengths,
        } => ColNode::IntRle {
            len,
            values: values.checked_add(offset)?,
            lengths: lengths.checked_add(offset)?,
        },
        ColNode::IntDict { dict, codes } => ColNode::IntDict {
            dict: dict.checked_add(offset)?,
            codes: codes.checked_add(offset)?,
        },
        ColNode::DblRaw(v) => ColNode::DblRaw(v),
        ColNode::DblOne { value, len } => ColNode::DblOne { value, len },
        ColNode::DblRle {
            len,
            values,
            lengths,
        } => ColNode::DblRle {
            len,
            values: values.checked_add(offset)?,
            lengths: lengths.checked_add(offset)?,
        },
        ColNode::DblDict { dict, codes } => ColNode::DblDict {
            dict: dict.checked_add(offset)?,
            codes: codes.checked_add(offset)?,
        },
        ColNode::DblDecimal {
            digits,
            exponents,
            patches,
        } => ColNode::DblDecimal {
            digits: digits.checked_add(offset)?,
            exponents: exponents.checked_add(offset)?,
            patches,
        },
        ColNode::StrRaw { bytes, lengths } => ColNode::StrRaw {
            bytes,
            lengths: lengths.checked_add(offset)?,
        },
        ColNode::StrOne { value, len } => ColNode::StrOne { value, len },
        ColNode::StrDict { dict, codes } => ColNode::StrDict {
            dict: dict.checked_add(offset)?,
            codes: codes.checked_add(offset)?,
        },
        ColNode::StrFsst {
            table,
            bytes,
            lengths,
        } => ColNode::StrFsst {
            table,
            bytes,
            lengths: lengths.checked_add(offset)?,
        },
    })
}

/// Geometry-derived codec selection: `FastLanes` interleaved layout uses 1024-lane vectors
/// (`col_pack::VECTOR`), while `BtrBlocks` horizontal layout pads to 64-lane groups.
fn codec_for_chunk_len(len: usize) -> ColCodec {
    if len >= col_pack::VECTOR {
        ColCodec::FastLanes
    } else {
        ColCodec::BtrBlocks
    }
}

/// Single-pass zero-copy fast path for `COL_KIND_TEXT` chunks inside `try_compress_columnar_to_fit`:
/// detects constant (`StrOne`) or dictionary-compressible (`StrDict`) UTF-8 text chunks directly
/// over `raw` without copying into `ColStrings` or running per-chunk FSST training. Dictionary
/// eligibility is derived from `crates/columnar/src/cascade.rs`'s exact `Scheme::Dict` vs
/// `Scheme::Raw` bit-cost and 8-byte word-op decode model plus the exact wire-size lower bound
/// against `max_total` (which `compress_column_to_fit` tightens to LZ4's byte length when LZ4 fits).
fn try_compress_text_columnar_to_fit(raw: &[u8], max_total: usize) -> Option<Vec<u8>> {
    let mut at = 0usize;
    let st_len = read_leb(raw, &mut at).ok()?;
    if st_len == 0 {
        return None;
    }
    let st_end = at.checked_add(st_len)?;
    let mut hdr = raw.get(at..st_end)?;
    let mut body = raw.get(st_end..)?;

    // Quick peek at serial types: only take this fast path when the chunk is pure TEXT (+ NULLs).
    let mut peek_hdr = hdr;
    let mut peek_body = body;
    let mut rows = 0usize;
    let mut max_len = 0usize;
    let mut has_null = false;
    let mut saw_text = false;
    while !peek_hdr.is_empty() {
        let (st, slen) = read_varint(peek_hdr).ok()?;
        let vlen = serial_type_size(st)?;
        let _val = peek_body.get(..vlen)?;
        match st {
            0 => has_null = true,
            n if n >= 13 && n & 1 == 1 => {
                saw_text = true;
                max_len = max_len.max(vlen);
            }
            _ => return None,
        }
        peek_hdr = peek_hdr.get(slen..)?;
        peek_body = peek_body.get(vlen..)?;
        rows = rows.checked_add(1)?;
    }
    if !peek_body.is_empty() || rows == 0 || !saw_text {
        return None;
    }

    let valid_wire_bytes = if has_null {
        let bits_per_word = usize::try_from(u64::BITS).ok()?;
        rows.div_ceil(bits_per_word)
            .checked_mul(std::mem::size_of::<u64>())?
    } else {
        0
    };
    let max_len_bits = f64::from(col_pack::width_of(u64::try_from(max_len).ok()?));
    let rows_f = rows as f64;
    let total_bytes_f = body.len() as f64;
    let word_bytes = MAX_SYMBOL_LEN as f64;
    let raw_cost_bits = total_bytes_f * 8.0 + rows_f * max_len_bits;
    let raw_word_ops = (2.0 * (total_bytes_f / word_bytes) + 2.0 * rows_f).max(1.0);

    let mut map: rustc_hash::FxHashMap<&[u8], i64> = rustc_hash::FxHashMap::default();
    let mut dict_bytes = Vec::new();
    let mut dict_lens: Vec<i64> = Vec::new();
    let mut codes: Vec<i64> = Vec::with_capacity(rows);
    let mut valid = if has_null {
        Some(Vec::with_capacity(rows))
    } else {
        None
    };
    let mut last_valid: &[u8] = &[];

    while !hdr.is_empty() {
        let (st, slen) = read_varint(hdr).ok()?;
        let vlen = serial_type_size(st)?;
        let val = body.get(..vlen)?;
        let entry = if st == 0 {
            if let Some(v) = &mut valid {
                v.push(false);
            }
            last_valid
        } else {
            crate::types::validate_utf8(val)?;
            if let Some(v) = &mut valid {
                v.push(true);
            }
            last_valid = val;
            val
        };
        if let Some(&code) = map.get(entry) {
            codes.push(code);
        } else {
            let next_dn = dict_lens.len().checked_add(1)?;
            let next_bytes = dict_bytes.len().checked_add(entry.len())?;
            if next_bytes.checked_add(valid_wire_bytes)? >= max_total {
                return None;
            }
            if next_dn >= 2 {
                let dn_f = next_dn as f64;
                let dict_bytes_f = next_bytes as f64;
                let code_bits = f64::from(col_pack::width_of(
                    u64::try_from(next_dn.saturating_sub(1)).ok()?,
                ));
                let est_total_bits = dict_bytes_f * 8.0 + dn_f * max_len_bits + rows_f * code_bits;
                let dict_word_ops = 2.0 * (dict_bytes_f / word_bytes) + 2.0 * dn_f;
                let decode_cost = 1.0 + dict_word_ops / raw_word_ops;
                if est_total_bits * decode_cost >= raw_cost_bits {
                    return None;
                }
            }
            let code = i64::try_from(dict_lens.len()).ok()?;
            let entry_len = i64::try_from(entry.len()).ok()?;
            map.insert(entry, code);
            dict_bytes.extend_from_slice(entry);
            dict_lens.push(entry_len);
            codes.push(code);
        }
        hdr = hdr.get(slen..)?;
        body = body.get(vlen..)?;
    }

    let valid_words = valid.as_deref().map(pack_valid_bitmap);
    let codec = codec_for_chunk_len(rows);
    let enc = if dict_lens.len() == 1 {
        ColEncoded {
            codec,
            len: rows,
            valid: valid_words,
            tree: ColTree {
                nodes: vec![ColNode::StrOne {
                    value: dict_bytes,
                    len: rows,
                }],
            },
        }
    } else {
        let len_enc = amphora_columnar::encode(
            codec_for_chunk_len(dict_lens.len()),
            &ColColumn {
                values: ColValues::Int(dict_lens),
                valid: None,
            },
        )
        .ok()?;
        let code_enc = amphora_columnar::encode(
            codec,
            &ColColumn {
                values: ColValues::Int(codes),
                valid: None,
            },
        )
        .ok()?;
        let len_offset = 2usize;
        let codes_offset = len_offset.checked_add(len_enc.tree.nodes.len())?;
        let total_nodes = codes_offset.checked_add(code_enc.tree.nodes.len())?;
        if total_nodes > COL_MAX_TREE_NODES {
            return None;
        }
        let mut nodes = Vec::with_capacity(total_nodes);
        nodes.push(ColNode::StrDict {
            dict: 1,
            codes: codes_offset,
        });
        nodes.push(ColNode::StrRaw {
            bytes: dict_bytes,
            lengths: len_offset,
        });
        for node in len_enc.tree.nodes {
            nodes.push(shift_col_node_children(node, len_offset)?);
        }
        for node in code_enc.tree.nodes {
            nodes.push(shift_col_node_children(node, codes_offset)?);
        }
        ColEncoded {
            codec,
            len: rows,
            valid: valid_words,
            tree: ColTree { nodes },
        }
    };
    let mut wire = encode_columnar_wire(COL_KIND_TEXT, &enc)?;
    if wire.len() <= max_total {
        wire.shrink_to_fit();
        Some(wire)
    } else {
        None
    }
}

/// Peeks the first non-null serial type in a raw column chunk without allocating.
fn peek_first_non_null_serial_type(raw: &[u8]) -> Option<u64> {
    let mut at = 0usize;
    let st_len = read_leb(raw, &mut at).ok()?;
    if st_len == 0 {
        return None;
    }
    let st_end = at.checked_add(st_len)?;
    let mut hdr = raw.get(at..st_end)?;
    while !hdr.is_empty() {
        let (st, slen) = read_varint(hdr).ok()?;
        if st != 0 {
            return Some(st);
        }
        hdr = hdr.get(slen..)?;
    }
    None
}

fn try_compress_columnar_to_fit(raw: &[u8], max_total: usize) -> Option<Vec<u8>> {
    if max_total <= LZ4_SIZE_PREFIX || raw.len() <= max_total {
        return None;
    }
    let first_st = peek_first_non_null_serial_type(raw)?;
    if first_st >= 13 && first_st & 1 == 1 {
        return try_compress_text_columnar_to_fit(raw, max_total);
    }
    let (kind, col) = try_parse_columnar_chunk(raw)?;
    if kind == COL_KIND_TEXT {
        return None;
    }
    let mut best: Option<Vec<u8>> = None;
    for codec in [ColCodec::FastLanes, ColCodec::BtrBlocks] {
        let Ok(enc) = amphora_columnar::encode(codec, &col) else {
            continue;
        };
        let Some(wire) = encode_columnar_wire(kind, &enc) else {
            continue;
        };
        if wire.len() <= max_total && best.as_ref().is_none_or(|b| wire.len() < b.len()) {
            best = Some(wire);
        }
    }
    if let Some(mut b) = best {
        b.shrink_to_fit();
        Some(b)
    } else {
        None
    }
}

fn decompress_columnar_chunk_to_raw(data: &[u8], max_rows: usize, out: &mut Vec<u8>) -> Result<()> {
    let (kind, enc) = decode_columnar_wire(data, max_rows)?;
    let col = enc
        .decode()
        .map_err(|e| corrupt(&format!("columnar chunk decode failed: {e}")))?;
    let mut st_buf = Vec::new();
    let mut val_buf = Vec::new();
    let is_valid = |i: usize| {
        col.valid
            .as_ref()
            .is_none_or(|v| v.get(i).copied().unwrap_or(false))
    };
    match (kind, &col.values) {
        (COL_KIND_INT, ColValues::Int(vs)) => {
            for (i, &v) in vs.iter().enumerate() {
                if !is_valid(i) {
                    st_buf.push(0);
                } else {
                    push_minimal_int_field(v, &mut st_buf, &mut val_buf);
                }
            }
        }
        (COL_KIND_REAL, ColValues::Double(vs)) => {
            for (i, &f) in vs.iter().enumerate() {
                if !is_valid(i) {
                    st_buf.push(0);
                } else {
                    st_buf.push(7);
                    val_buf.extend_from_slice(&f.to_be_bytes());
                }
            }
        }
        (COL_KIND_TEXT, ColValues::Str(strs)) => {
            for i in 0..strs.len() {
                if !is_valid(i) {
                    st_buf.push(0);
                } else {
                    let s = strs
                        .get(i)
                        .ok_or_else(|| corrupt("missing text value in columnar chunk"))?;
                    if crate::types::validate_utf8(s).is_none() {
                        return Err(corrupt("TEXT value contains invalid UTF-8"));
                    }
                    let st = as_u64(s.len())
                        .checked_mul(2)
                        .and_then(|x| x.checked_add(13))
                        .ok_or(LimboError::IntegerOverflow)?;
                    push_sqlite_varint(&mut st_buf, st);
                    val_buf.extend_from_slice(s);
                }
            }
        }
        _ => return Err(corrupt("columnar chunk kind mismatches decoded values")),
    }
    out.clear();
    let total = leb_len(st_buf.len())
        .saturating_add(st_buf.len())
        .saturating_add(val_buf.len());
    out.try_reserve(total)
        .map_err(|_| LimboError::OutOfMemory)?;
    push_leb(out, st_buf.len());
    out.extend_from_slice(&st_buf);
    out.extend_from_slice(&val_buf);
    Ok(())
}

fn eval_i64_op(op: IntFilterOp, value: i64, target: i64) -> bool {
    match op {
        IntFilterOp::Eq => value == target,
        IntFilterOp::Ne => value != target,
        IntFilterOp::Lt => value < target,
        IntFilterOp::Le => value <= target,
        IntFilterOp::Gt => value > target,
        IntFilterOp::Ge => value >= target,
    }
}

fn valid_bitmap_bit(valid: Option<&[u64]>, i: usize) -> bool {
    let Some(words) = valid else {
        return true;
    };
    let word_bits = usize::try_from(u64::BITS).unwrap_or(64);
    let wi = i.checked_div(word_bits).unwrap_or(usize::MAX);
    let bi = u32::try_from(i.checked_rem(word_bits).unwrap_or(0)).unwrap_or(0);
    words
        .get(wi)
        .is_some_and(|w| w.checked_shr(bi).unwrap_or(0) & 1 != 0)
}

fn push_valid_mask_all(len: usize, valid: Option<&[u64]>, out: &mut Vec<bool>) -> Result<()> {
    out.try_reserve(len).map_err(|_| LimboError::OutOfMemory)?;
    match valid {
        None => out.resize(out.len().saturating_add(len), true),
        Some(words) => {
            for i in 0..len {
                out.push(valid_bitmap_bit(Some(words), i));
            }
        }
    }
    Ok(())
}

fn signed_distance_filter_op(op: IntFilterOp, d_target: u64) -> ColFilterOp {
    match op {
        IntFilterOp::Eq => ColFilterOp::Eq(d_target),
        IntFilterOp::Ne => ColFilterOp::Ne(d_target),
        IntFilterOp::Lt => ColFilterOp::Lt(d_target),
        IntFilterOp::Le => ColFilterOp::Le(d_target),
        IntFilterOp::Gt => ColFilterOp::Gt(d_target),
        IntFilterOp::Ge => ColFilterOp::Ge(d_target),
    }
}

/// Evaluates `op(value, target)` directly on a decoded [`ColEncoded`] integer chunk, using
/// FastLanes O(1) range pruning and SIMD compressed bitmask filtering whenever `IntPacked` is
/// interleaved, without ever round-tripping through SQLite serial-type byte records.
fn eval_encoded_int_filter(
    enc: &mut ColEncoded,
    max_rows: usize,
    op: IntFilterOp,
    target: i64,
    out_mask: &mut Vec<bool>,
    bitmask_buf: &mut Vec<u64>,
    unpack_buf: &mut Vec<u64>,
) -> Result<()> {
    let valid = enc.valid.as_deref();
    let expected_len = enc.len;
    if expected_len == 0 || expected_len > max_rows {
        return Err(corrupt(
            "columnar int filter row count exceeds block row count",
        ));
    }
    let Some(root) = enc.tree.nodes.first_mut() else {
        return Err(corrupt("columnar chunk has no root node"));
    };
    match root {
        ColNode::IntOne { value, len } => {
            if *len != expected_len || *len > max_rows {
                return Err(corrupt("IntOne length mismatch"));
            }
            if eval_i64_op(op, value.cast_signed(), target) {
                push_valid_mask_all(*len, valid, out_mask)?;
            } else {
                out_mask
                    .try_reserve(*len)
                    .map_err(|_| LimboError::OutOfMemory)?;
                out_mask.resize(out_mask.len().saturating_add(*len), false);
            }
            Ok(())
        }
        ColNode::IntPacked(packed) => {
            if packed.len != expected_len || packed.len > max_rows {
                return Err(corrupt("IntPacked length mismatch"));
            }
            let min_i64 = packed.base.cast_signed();
            if target < min_i64 {
                let all_match = matches!(op, IntFilterOp::Ne | IntFilterOp::Gt | IntFilterOp::Ge);
                if all_match {
                    push_valid_mask_all(packed.len, valid, out_mask)?;
                } else {
                    out_mask
                        .try_reserve(packed.len)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    out_mask.resize(out_mask.len().saturating_add(packed.len), false);
                }
                return Ok(());
            }
            // Since every stored value satisfies `v >= min_i64` and `target >= min_i64`, unsigned
            // distances `d = v.wrapping_sub(base)` preserve signed ordering across all of `i64`.
            let d_target = target.cast_unsigned().wrapping_sub(packed.base);
            let filter_op = signed_distance_filter_op(op, d_target);
            packed.base = 0;
            if packed.layout == ColLayout::Interleaved {
                match col_pack::packed_range_match(packed, filter_op)
                    .map_err(|e| corrupt(&format!("fastlanes packed range check failed: {e}")))?
                {
                    ColRangeMatch::None => {
                        out_mask
                            .try_reserve(packed.len)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        out_mask.resize(out_mask.len().saturating_add(packed.len), false);
                    }
                    ColRangeMatch::All => {
                        push_valid_mask_all(packed.len, valid, out_mask)?;
                    }
                    ColRangeMatch::Partial => {
                        let _ =
                            col_pack::filter_interleaved_bitmask(packed, filter_op, bitmask_buf)
                                .map_err(|e| {
                                    corrupt(&format!("fastlanes fused bitmask filter failed: {e}"))
                                })?;
                        out_mask
                            .try_reserve(packed.len)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        let word_bits = usize::try_from(u64::BITS).unwrap_or(64);
                        for i in 0..packed.len {
                            let wi = i.checked_div(word_bits).unwrap_or(usize::MAX);
                            let bi =
                                u32::try_from(i.checked_rem(word_bits).unwrap_or(0)).unwrap_or(0);
                            let hit = bitmask_buf
                                .get(wi)
                                .is_some_and(|w| w.checked_shr(bi).unwrap_or(0) & 1 != 0);
                            out_mask.push(hit && valid_bitmap_bit(valid, i));
                        }
                    }
                }
            } else {
                let max_span = if packed.width == 0 {
                    0u64
                } else if packed.width >= u64::BITS {
                    u64::MAX
                } else {
                    u64::MAX.wrapping_shr(u64::BITS.saturating_sub(packed.width))
                };
                let (all_none, all_hit) = match filter_op {
                    ColFilterOp::Eq(t) => (t > max_span, packed.width == 0 && t == 0),
                    ColFilterOp::Ne(t) => (packed.width == 0 && t == 0, t > max_span),
                    ColFilterOp::Lt(t) => (t == 0, t > max_span),
                    ColFilterOp::Le(t) => (false, t >= max_span),
                    ColFilterOp::Gt(t) => (t >= max_span, false),
                    ColFilterOp::Ge(t) => (t > max_span, t == 0),
                    ColFilterOp::Between(lo, hi) => {
                        (lo > hi || lo > max_span, lo == 0 && hi >= max_span)
                    }
                };
                if all_none {
                    out_mask
                        .try_reserve(packed.len)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    out_mask.resize(out_mask.len().saturating_add(packed.len), false);
                } else if all_hit {
                    push_valid_mask_all(packed.len, valid, out_mask)?;
                } else {
                    col_pack::unpack(packed, unpack_buf)
                        .map_err(|e| corrupt(&format!("horizontal packed unpack failed: {e}")))?;
                    out_mask
                        .try_reserve(unpack_buf.len())
                        .map_err(|_| LimboError::OutOfMemory)?;
                    for (i, &d) in unpack_buf.iter().enumerate() {
                        out_mask.push(filter_op.matches(d) && valid_bitmap_bit(valid, i));
                    }
                }
            }
            Ok(())
        }
        ColNode::IntRaw(v) => {
            if v.len() != expected_len || v.len() > max_rows {
                return Err(corrupt("IntRaw length mismatch"));
            }
            out_mask
                .try_reserve(v.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            for (i, &x) in v.iter().enumerate() {
                out_mask
                    .push(eval_i64_op(op, x.cast_signed(), target) && valid_bitmap_bit(valid, i));
            }
            Ok(())
        }
        ColNode::IntDelta { bases, deltas } => {
            if deltas.len != expected_len || deltas.len > max_rows {
                return Err(corrupt("IntDelta length mismatch"));
            }
            col_pack::unpack(deltas, unpack_buf)
                .map_err(|e| corrupt(&format!("delta unpack failed: {e}")))?;
            col_pack::delta_decode(unpack_buf, bases)
                .map_err(|e| corrupt(&format!("delta decode failed: {e}")))?;
            out_mask
                .try_reserve(unpack_buf.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            for (i, &x) in unpack_buf.iter().enumerate() {
                out_mask
                    .push(eval_i64_op(op, x.cast_signed(), target) && valid_bitmap_bit(valid, i));
            }
            Ok(())
        }
        _ => {
            let decoded = enc
                .decode()
                .map_err(|e| corrupt(&format!("columnar int filter decode failed: {e}")))?;
            let ColValues::Int(vs) = decoded.values else {
                return Err(corrupt("expected Int values in columnar filter"));
            };
            if vs.len() != expected_len || vs.len() > max_rows {
                return Err(corrupt("columnar int filter decoded length mismatch"));
            }
            out_mask
                .try_reserve(vs.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            for (i, &x) in vs.iter().enumerate() {
                let ok = decoded
                    .valid
                    .as_ref()
                    .is_none_or(|v| v.get(i).copied().unwrap_or(false));
                out_mask.push(ok && eval_i64_op(op, x, target));
            }
            Ok(())
        }
    }
}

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

    /// Compresses a column chunk with both LZ4 and `amphora-columnar` (`FastLanes` / `BtrBlocks`
    /// for numeric columns, `StrOne` / `StrDict` for text), returning whichever representation
    /// fits `<= max_total` in the fewest bytes (preferring `Chunk::Columnar` on equal byte length
    /// to enable fused compressed filters). Running LZ4 first passes its tight compressed byte
    /// length as `col_cap` so non-dictionary text chunks abort early without scanning every row.
    fn compress_column_to_fit(raw: &[u8], max_total: usize) -> Option<Self> {
        let lz4 = Self::compress_to_fit(raw, max_total);
        let col_cap = lz4.as_ref().map_or(max_total, Vec::len);
        if let Some(columnar) = try_compress_columnar_to_fit(raw, col_cap) {
            return Some(Self::Columnar(columnar));
        }
        lz4.map(Self::Lz4)
    }

    fn compress_column(mut raw: Vec<u8>) -> Self {
        if let Some(max_total) = raw.len().checked_sub(1) {
            if let Some(chunk) = Self::compress_column_to_fit(&raw, max_total) {
                return chunk;
            }
        }
        raw.shrink_to_fit();
        Self::Raw(raw)
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Raw(b) | Self::Lz4(b) | Self::Columnar(b) => b,
        }
    }

    fn resident(&self) -> usize {
        CHUNK_HEAD.saturating_add(self.as_bytes().len())
    }

    fn decompress_into(&self, max_rows: usize, out: &mut Vec<u8>) -> Result<()> {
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
            Self::Columnar(b) => decompress_columnar_chunk_to_raw(b, max_rows, out),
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
            Self::Columnar(b) => {
                out.push(2);
                push_leb(out, b.len());
                out.extend_from_slice(b);
            }
        }
    }

    fn parse<'a>(
        bytes: &'a [u8],
        at: &mut usize,
        is_column_chunk: bool,
        max_rows: usize,
    ) -> Result<(u8, &'a [u8], Option<usize>)> {
        let tag = *take(bytes, at, 1)?
            .first()
            .ok_or_else(|| corrupt("missing chunk encoding tag"))?;
        let len = read_leb(bytes, at)?;
        let data = take(bytes, at, len)?;
        let rows = match tag {
            0 => validate_raw_chunk(data, is_column_chunk, max_rows)?,
            1 => {
                validate_lz4_chunk(data)?;
                None
            }
            2 if is_column_chunk => Some(validate_columnar_wire(data, max_rows)?),
            _ => return Err(corrupt("unknown chunk encoding tag")),
        };
        Ok((tag, data, rows))
    }

    fn from_parsed(tag: u8, data: &[u8]) -> Result<Self> {
        match tag {
            0 => Ok(Self::Raw(data.to_vec())),
            1 => Ok(Self::Lz4(data.to_vec())),
            2 => Ok(Self::Columnar(data.to_vec())),
            _ => Err(corrupt("unknown chunk encoding tag")),
        }
    }
}

fn validate_column_chunk_bytes(data: &[u8], max_rows: usize) -> Result<usize> {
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
    let mut rows = 0usize;
    while !hdr.is_empty() {
        rows = rows
            .checked_add(1)
            .ok_or_else(|| corrupt("raw column chunk row count overflow"))?;
        if rows > max_rows {
            return Err(corrupt(
                "raw column chunk row count exceeds block row count",
            ));
        }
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
    Ok(rows)
}

fn validate_raw_chunk(
    data: &[u8],
    is_column_chunk: bool,
    max_rows: usize,
) -> Result<Option<usize>> {
    if data.is_empty() {
        return Err(corrupt("empty chunk payload"));
    }
    if is_column_chunk {
        return Ok(Some(validate_column_chunk_bytes(data, max_rows)?));
    }
    Ok(None)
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

/// Resizes `buf`'s heap capacity to `target` without geometric over-allocation.
fn set_vec_cap(buf: &mut Vec<u8>, target: usize) {
    if target == 0 && buf.is_empty() {
        *buf = Vec::new();
        return;
    }
    let cap = buf.capacity();
    if target > cap {
        if let Some(extra) = target.checked_sub(buf.len()) {
            buf.reserve_exact(extra);
        }
    } else if target < cap && target >= buf.len() {
        buf.shrink_to(target);
    }
}

/// Target staging capacity for `next_len` bytes when the buffer holds capacity `cur_cap`,
/// bounded by `cap_limit` when unflushed and exact when flushing immediately.
fn staged_target_cap_bounded(
    cur_cap: usize,
    next_len: usize,
    flushes_now: bool,
    cap_limit: usize,
) -> usize {
    if flushes_now || next_len >= CHUNK_TARGET {
        return cur_cap.max(next_len);
    }
    let limit = cap_limit.max(next_len);
    if next_len <= cur_cap {
        cur_cap.min(limit)
    } else {
        next_len
            .checked_next_power_of_two()
            .map_or(limit, |p| p.min(limit))
    }
}

fn reserve_staged_bounded(
    buf: &mut Vec<u8>,
    cur_cap: &mut usize,
    next_len: usize,
    flushes_now: bool,
    cap_limit: usize,
) {
    let target = staged_target_cap_bounded(*cur_cap, next_len, flushes_now, cap_limit);
    set_vec_cap(buf, target);
    *cur_cap = target;
}

/// Target `(st_cap, val_cap)` for a column's paired staging buffers. Keeps
/// `new_st_cap + new_val_cap <= cap_limit.max(new_st + new_val)` while unflushed by splitting
/// remaining slack on collision (`O(log CHUNK_TARGET)` rebalances per chunk, amortized `O(1)`).
fn column_target_caps(
    st_cap: usize,
    val_cap: usize,
    new_st: usize,
    new_val: usize,
    flushes_now: bool,
    cap_limit: usize,
) -> (usize, usize) {
    if flushes_now || new_st.saturating_add(new_val) >= CHUNK_TARGET {
        return (st_cap.max(new_st), val_cap.max(new_val));
    }
    let min_total = new_st.saturating_add(new_val);
    let limit = cap_limit.max(min_total);
    let rebalance = || {
        if new_val == 0 && val_cap == 0 {
            return (limit, 0);
        }
        let slack = limit.saturating_sub(min_total);
        let half = slack.checked_shr(1).unwrap_or(0);
        let st_target = new_st.saturating_add(half);
        let val_target = limit.saturating_sub(st_target);
        (st_target, val_target)
    };
    match (new_st <= st_cap, new_val <= val_cap) {
        (true, true) => {
            if st_cap.saturating_add(val_cap) <= limit {
                (st_cap, val_cap)
            } else {
                rebalance()
            }
        }
        (false, true) => {
            if new_st.saturating_add(val_cap) <= limit {
                let avail = limit.saturating_sub(val_cap);
                let next_st = new_st
                    .checked_next_power_of_two()
                    .map_or(avail, |p| p.min(avail));
                (next_st, val_cap)
            } else {
                rebalance()
            }
        }
        (true, false) => {
            if st_cap.saturating_add(new_val) <= limit {
                let avail = limit.saturating_sub(st_cap);
                let next_val = new_val
                    .checked_next_power_of_two()
                    .map_or(avail, |p| p.min(avail));
                (st_cap, next_val)
            } else {
                rebalance()
            }
        }
        (false, false) => {
            let p_st = new_st
                .checked_next_power_of_two()
                .map_or(limit, |p| p.min(limit));
            let p_val = new_val
                .checked_next_power_of_two()
                .map_or(limit, |p| p.min(limit));
            if p_st.saturating_add(p_val) <= limit {
                (p_st, p_val)
            } else {
                rebalance()
            }
        }
    }
}

fn reserve_column_pair(
    st_buf: &mut Vec<u8>,
    val_buf: &mut Vec<u8>,
    cur_caps: (usize, usize),
    next_lens: (usize, usize),
    flushes_now: bool,
    cap_limit: usize,
) -> (usize, usize) {
    let (target_st, target_val) = column_target_caps(
        cur_caps.0,
        cur_caps.1,
        next_lens.0,
        next_lens.1,
        flushes_now,
        cap_limit,
    );
    if target_st < st_buf.capacity() {
        set_vec_cap(st_buf, target_st);
    }
    if target_val < val_buf.capacity() {
        set_vec_cap(val_buf, target_val);
    }
    set_vec_cap(st_buf, target_st);
    set_vec_cap(val_buf, target_val);
    (target_st, target_val)
}

/// Consumes both staging buffers into one contiguous `[leb(st_len), st_buf, val_buf]` chunk
/// in place without retaining uncharged staging capacity or allocating a duplicate copy.
fn take_column_raw(st_buf: &mut Vec<u8>, val_buf: &mut Vec<u8>) -> Vec<u8> {
    let mut st = std::mem::take(st_buf);
    let mut val = std::mem::take(val_buf);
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

/// Active staging buffer for one column's in-flight chunk inside [`ColumnBuilder`].
#[derive(Default)]
struct ColumnStaging {
    st_buf: Vec<u8>,
    val_buf: Vec<u8>,
    st_len: usize,
    val_len: usize,
    st_cap: usize,
    val_cap: usize,
    staged_rows: usize,
}

fn column_adds_row(
    st_len: usize,
    val_len: usize,
    st_cap: usize,
    val_cap: usize,
    st_add: usize,
    val_add: usize,
) -> usize {
    let prev_full = st_len.saturating_add(val_len) >= CHUNK_TARGET;
    let new_st = st_len.saturating_add(st_add);
    let new_val = val_len.saturating_add(val_add);
    let flushes_now = new_st.saturating_add(new_val) >= CHUNK_TARGET;
    let (new_st_cap, new_val_cap) =
        column_target_caps(st_cap, val_cap, new_st, new_val, flushes_now, CHUNK_TARGET);
    let cap_delta = new_st_cap
        .saturating_add(new_val_cap)
        .saturating_sub(st_cap.saturating_add(val_cap));
    let flush_meta = if !prev_full && flushes_now {
        CHUNK_HEAD.saturating_add(leb_len(new_st))
    } else {
        0
    };
    cap_delta.saturating_add(flush_meta)
}

fn column_adds_new(backfill_nulls: usize, st_add: usize, val_add: usize) -> usize {
    let new_st = backfill_nulls.saturating_add(st_add);
    let flushes_now = new_st.saturating_add(val_add) >= CHUNK_TARGET;
    let (new_st_cap, new_val_cap) =
        column_target_caps(0, 0, new_st, val_add, flushes_now, CHUNK_TARGET);
    let flush_meta = if flushes_now {
        CHUNK_HEAD.saturating_add(leb_len(new_st))
    } else {
        0
    };
    COLUMN_HEAD
        .saturating_add(new_st_cap)
        .saturating_add(new_val_cap)
        .saturating_add(flush_meta)
}

fn arity_adds_bytes(staged_len: usize, staged_cap: usize, add: usize) -> usize {
    let next = staged_len.saturating_add(add);
    let flushes_now = next >= CHUNK_TARGET;
    let new_cap = staged_target_cap_bounded(staged_cap, next, flushes_now, CHUNK_TARGET);
    let cap_delta = new_cap.saturating_sub(staged_cap);
    let flush_meta = if staged_len < CHUNK_TARGET && flushes_now {
        CHUNK_HEAD
    } else {
        0
    };
    cap_delta.saturating_add(flush_meta)
}

impl ColumnStaging {
    fn window_state(&self) -> (usize, usize, usize, usize) {
        (self.st_len, self.val_len, self.st_cap, self.val_cap)
    }

    fn new_with_row(backfill_nulls: usize, st: u64, st_len: usize, val: &[u8]) -> Self {
        let mut s = Self::default();
        let next_st = backfill_nulls.saturating_add(st_len);
        let next_val = val.len();
        let flushes_now = next_st.saturating_add(next_val) >= CHUNK_TARGET;
        let (st_cap, val_cap) = reserve_column_pair(
            &mut s.st_buf,
            &mut s.val_buf,
            (0, 0),
            (next_st, next_val),
            flushes_now,
            CHUNK_TARGET,
        );
        s.st_cap = st_cap;
        s.val_cap = val_cap;
        if backfill_nulls > 0 {
            s.st_buf.resize(backfill_nulls, 0);
        }
        push_sqlite_varint(&mut s.st_buf, st);
        s.val_buf.extend_from_slice(val);
        s.st_len = next_st;
        s.val_len = next_val;
        s.staged_rows = backfill_nulls.saturating_add(1);
        s
    }

    fn push_value(&mut self, st: u64, st_len: usize, val: &[u8]) {
        let next_st = self.st_len.saturating_add(st_len);
        let next_val = self.val_len.saturating_add(val.len());
        let flushes_now = next_st.saturating_add(next_val) >= CHUNK_TARGET;
        let (st_cap, val_cap) = reserve_column_pair(
            &mut self.st_buf,
            &mut self.val_buf,
            (self.st_cap, self.val_cap),
            (next_st, next_val),
            flushes_now,
            CHUNK_TARGET,
        );
        self.st_cap = st_cap;
        self.val_cap = val_cap;
        push_sqlite_varint(&mut self.st_buf, st);
        self.val_buf.extend_from_slice(val);
        self.st_len = next_st;
        self.val_len = next_val;
        self.staged_rows = self.staged_rows.saturating_add(1);
    }

    fn push_nulls(&mut self, count: usize) {
        if count > 0 {
            let next_st = self.st_len.saturating_add(count);
            let next_val = self.val_len;
            let flushes_now = next_st.saturating_add(next_val) >= CHUNK_TARGET;
            let (st_cap, val_cap) = reserve_column_pair(
                &mut self.st_buf,
                &mut self.val_buf,
                (self.st_cap, self.val_cap),
                (next_st, next_val),
                flushes_now,
                CHUNK_TARGET,
            );
            self.st_cap = st_cap;
            self.val_cap = val_cap;
            self.st_buf.resize(next_st, 0);
            self.st_len = next_st;
            self.staged_rows = self.staged_rows.saturating_add(count);
        }
    }

    fn pass_row(&mut self, st_add: usize, val_add: usize) {
        let next_st = self.st_len.saturating_add(st_add);
        let next_val = self.val_len.saturating_add(val_add);
        if next_st.saturating_add(next_val) >= CHUNK_TARGET {
            self.st_len = 0;
            self.val_len = 0;
            self.st_cap = 0;
            self.val_cap = 0;
            self.staged_rows = 0;
        } else {
            let (st_cap, val_cap) = column_target_caps(
                self.st_cap,
                self.val_cap,
                next_st,
                next_val,
                false,
                CHUNK_TARGET,
            );
            self.st_cap = st_cap;
            self.val_cap = val_cap;
            self.st_len = next_st;
            self.val_len = next_val;
            self.staged_rows = self.staged_rows.saturating_add(1);
        }
    }

    fn pass_new(backfill_nulls: usize, st_add: usize, val_add: usize) -> Self {
        let mut s = Self::default();
        let new_st = backfill_nulls.saturating_add(st_add);
        if new_st.saturating_add(val_add) < CHUNK_TARGET {
            let (st_cap, val_cap) = column_target_caps(0, 0, new_st, val_add, false, CHUNK_TARGET);
            s.st_cap = st_cap;
            s.val_cap = val_cap;
            s.st_len = new_st;
            s.val_len = val_add;
            s.staged_rows = backfill_nulls.saturating_add(1);
        }
        s
    }

    fn is_full(&self) -> bool {
        self.staged_rows > 0 && self.st_len.saturating_add(self.val_len) >= CHUNK_TARGET
    }

    fn full_granted(&self) -> usize {
        self.st_cap
            .saturating_add(self.val_cap)
            .saturating_add(CHUNK_HEAD)
            .saturating_add(leb_len(self.st_len))
    }

    fn take_raw(&mut self) -> Vec<u8> {
        self.st_len = 0;
        self.val_len = 0;
        self.st_cap = 0;
        self.val_cap = 0;
        self.staged_rows = 0;
        take_column_raw(&mut self.st_buf, &mut self.val_buf)
    }

    fn finish_chunk(&mut self) -> Chunk {
        Chunk::compress_column(self.take_raw())
    }

    fn restore_from_raw(&mut self, mut raw: Vec<u8>, saved_rows: usize) {
        let mut at = 0usize;
        if let Ok(st_len) = read_leb(&raw, &mut at) {
            if let Some(val_start) = at.checked_add(st_len) {
                if val_start <= raw.len() {
                    let mut val = raw.split_off(val_start);
                    raw.drain(..at);
                    raw.shrink_to_fit();
                    val.shrink_to_fit();
                    self.st_len = raw.len();
                    self.val_len = val.len();
                    self.st_cap = raw.capacity();
                    self.val_cap = val.capacity();
                    self.st_buf = raw;
                    self.val_buf = val;
                    self.staged_rows = saved_rows;
                }
            }
        }
    }

    fn ends(&self) -> usize {
        if self.staged_rows > 0 {
            CHUNK_HEAD
                .saturating_add(leb_len(self.st_len))
                .saturating_add(self.st_len)
                .saturating_add(self.val_len)
                .saturating_sub(self.st_cap.saturating_add(self.val_cap))
        } else {
            0
        }
    }

    #[cfg(test)]
    fn staging_capacity(&self) -> usize {
        self.st_buf
            .capacity()
            .saturating_add(self.val_buf.capacity())
    }
}

/// Incremental builder for one column's chunked stream inside [`PackedMaking`].
#[derive(Default)]
struct ColumnBuilder {
    chunks: Vec<Chunk>,
    staging: ColumnStaging,
}

impl ColumnBuilder {
    fn window_state(&self) -> (usize, usize, usize, usize) {
        self.staging.window_state()
    }

    fn new_with_row(backfill_nulls: usize, st: u64, st_len: usize, val: &[u8]) -> Self {
        Self {
            chunks: Vec::new(),
            staging: ColumnStaging::new_with_row(backfill_nulls, st, st_len, val),
        }
    }

    fn push_value(&mut self, st: u64, st_len: usize, val: &[u8]) {
        self.staging.push_value(st, st_len, val);
    }

    fn push_nulls(&mut self, count: usize) {
        self.staging.push_nulls(count);
    }

    fn pass_row(&mut self, st_add: usize, val_add: usize) {
        self.staging.pass_row(st_add, val_add);
    }

    fn pass_new(backfill_nulls: usize, st_add: usize, val_add: usize) -> Self {
        Self {
            chunks: Vec::new(),
            staging: ColumnStaging::pass_new(backfill_nulls, st_add, val_add),
        }
    }

    fn flush_full(&mut self) -> usize {
        if !self.staging.is_full() {
            return 0;
        }
        let staged_granted = self.staging.full_granted();
        let chunk = self.staging.finish_chunk();
        let after = chunk.resident();
        self.chunks.push(chunk);
        staged_granted.saturating_sub(after)
    }

    fn compact(&mut self) -> usize {
        if self.staging.staged_rows == 0 {
            return 0;
        }
        let staged_granted = self.staging.st_cap.saturating_add(self.staging.val_cap);
        let Some(max_chunk_bytes) = staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1)) else {
            return 0;
        };
        if max_chunk_bytes <= LZ4_SIZE_PREFIX {
            return 0;
        }
        let saved_rows = self.staging.staged_rows;
        let raw = self.staging.take_raw();
        let max_total = max_chunk_bytes.min(raw.len().saturating_sub(1));
        if let Some(chunk) = Chunk::compress_column_to_fit(&raw, max_total) {
            drop(raw);
            let after = chunk.resident();
            self.chunks.push(chunk);
            return staged_granted.saturating_sub(after);
        }
        self.staging.restore_from_raw(raw, saved_rows);
        staged_granted.saturating_sub(self.staging.st_cap.saturating_add(self.staging.val_cap))
    }

    fn ends(&self) -> usize {
        self.staging.ends()
    }

    fn done(mut self) -> ColumnStream {
        if self.staging.staged_rows > 0 {
            let chunk = self.staging.finish_chunk();
            self.chunks.push(chunk);
        }
        self.chunks.shrink_to_fit();
        ColumnStream {
            chunks: self.chunks,
        }
    }

    #[cfg(test)]
    fn staging_capacity(&self) -> usize {
        self.staging.staging_capacity()
    }
}

/// Active staging buffer for the optional variable-arity LEB128 stream, shared by
/// [`ArityBuilder`] and [`Packed::sized`].
#[derive(Default)]
struct ArityStaging {
    buf: Vec<u8>,
    staged_len: usize,
    staged_cap: usize,
}

impl ArityStaging {
    fn window_state(&self) -> (usize, usize) {
        (self.staged_len, self.staged_cap)
    }

    fn push_value_bounded(&mut self, arity: usize, cap_limit: usize) {
        let len = leb_len(arity);
        let next = self.staged_len.saturating_add(len);
        let flushes_now = next >= CHUNK_TARGET;
        reserve_staged_bounded(
            &mut self.buf,
            &mut self.staged_cap,
            next,
            flushes_now,
            cap_limit,
        );
        push_leb(&mut self.buf, arity);
        self.staged_len = next;
    }

    fn push_backfill_and_value_bounded(
        &mut self,
        prev_arity: usize,
        count: usize,
        cur_arity: usize,
        cap_limit: usize,
    ) {
        let mut prev_enc = [0u8; 10];
        let mut prev_len = 0usize;
        let mut v = prev_arity;
        loop {
            let low = u8::try_from(v & 0x7f).unwrap_or(0);
            v = v.checked_shr(7).unwrap_or(0);
            if let Some(slot) = prev_enc.get_mut(prev_len) {
                *slot = if v == 0 { low } else { low | 0x80 };
            }
            prev_len = prev_len.saturating_add(1);
            if v == 0 {
                break;
            }
        }
        let add = count
            .saturating_mul(prev_len)
            .saturating_add(leb_len(cur_arity));
        let next = self.staged_len.saturating_add(add);
        let flushes_now = next >= CHUNK_TARGET;
        reserve_staged_bounded(
            &mut self.buf,
            &mut self.staged_cap,
            next,
            flushes_now,
            cap_limit,
        );
        if prev_len == 1 {
            if let Some(&b) = prev_enc.first() {
                self.buf.resize(self.buf.len().saturating_add(count), b);
            }
        } else if let Some(slice) = prev_enc.get(..prev_len) {
            for _ in 0..count {
                self.buf.extend_from_slice(slice);
            }
        }
        push_leb(&mut self.buf, cur_arity);
        self.staged_len = next;
    }

    fn pass_bytes(&mut self, add: usize) {
        let next = self.staged_len.saturating_add(add);
        if next >= CHUNK_TARGET {
            self.staged_len = 0;
            self.staged_cap = 0;
        } else {
            self.staged_cap = staged_target_cap_bounded(self.staged_cap, next, false, CHUNK_TARGET);
            self.staged_len = next;
        }
    }

    fn is_full(&self) -> bool {
        self.staged_len >= CHUNK_TARGET
    }

    fn full_granted(&self) -> usize {
        self.staged_cap.saturating_add(CHUNK_HEAD)
    }

    fn finish_chunk(&mut self) -> Chunk {
        let raw = std::mem::take(&mut self.buf);
        self.staged_len = 0;
        self.staged_cap = 0;
        Chunk::compress(raw)
    }

    fn ends(&self) -> usize {
        if self.staged_len > 0 {
            CHUNK_HEAD
                .saturating_add(self.staged_len)
                .saturating_sub(self.staged_cap)
        } else {
            0
        }
    }
}

/// Incremental builder for the optional variable-arity LEB128 stream.
#[derive(Default)]
struct ArityBuilder {
    chunks: Vec<Chunk>,
    staging: ArityStaging,
}

impl ArityBuilder {
    fn window_state(&self) -> (usize, usize) {
        self.staging.window_state()
    }

    fn push_value(&mut self, arity: usize) {
        self.staging.push_value_bounded(arity, CHUNK_TARGET);
    }

    fn push_backfill_and_value(&mut self, prev_arity: usize, count: usize, cur_arity: usize) {
        self.staging
            .push_backfill_and_value_bounded(prev_arity, count, cur_arity, CHUNK_TARGET);
    }

    fn pass_bytes(&mut self, add: usize) {
        self.staging.pass_bytes(add);
    }

    fn flush_full(&mut self) -> usize {
        if !self.staging.is_full() {
            return 0;
        }
        let staged_granted = self.staging.full_granted();
        let chunk = self.staging.finish_chunk();
        let after = chunk.resident();
        self.chunks.push(chunk);
        staged_granted.saturating_sub(after)
    }

    fn compact(&mut self) -> usize {
        if self.staging.staged_len == 0 {
            return 0;
        }
        let staged_granted = self.staging.staged_cap;
        let Some(max_chunk_bytes) = staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1)) else {
            return 0;
        };
        let max_total = max_chunk_bytes.min(self.staging.buf.len().saturating_sub(1));
        let Some(compressed) = Chunk::compress_to_fit(&self.staging.buf, max_total) else {
            return 0;
        };
        self.staging.buf = Vec::new();
        self.staging.staged_len = 0;
        self.staging.staged_cap = 0;
        let chunk = Chunk::Lz4(compressed);
        let after = chunk.resident();
        self.chunks.push(chunk);
        staged_granted.saturating_sub(after)
    }

    fn ends(&self) -> usize {
        self.staging.ends()
    }

    fn done(mut self) -> Vec<Chunk> {
        if self.staging.staged_len > 0 {
            let chunk = self.staging.finish_chunk();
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
            } => columns.iter().fold(arities.staging.buf.capacity(), |n, c| {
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
        let mut add = 0usize;
        for_each_canonical_field(row, |c, _st, st_len, val| {
            let delta = match columns.get(c) {
                Some(col) => {
                    let (cur_st, cur_val, st_cap, val_cap) = col.window_state();
                    column_adds_row(cur_st, cur_val, st_cap, val_cap, st_len, val.len())
                }
                None => column_adds_new(n, st_len, val.len()),
            };
            add = add.saturating_add(delta);
        });
        for col in columns.get(k..).unwrap_or(&[]) {
            let (cur_st, cur_val, st_cap, val_cap) = col.window_state();
            add = add.saturating_add(column_adds_row(cur_st, cur_val, st_cap, val_cap, 1, 0));
        }
        if n > 0 {
            let (arity_len, arity_cap) = arities.window_state();
            match uniform_arity {
                Some(u) if u != k => {
                    let arity_bytes = n.saturating_mul(leb_len(u)).saturating_add(leb_len(k));
                    add = add
                        .saturating_add(VEC_HEAD)
                        .saturating_add(arity_adds_bytes(arity_len, arity_cap, arity_bytes));
                }
                Some(_) => {}
                None => {
                    add = add.saturating_add(arity_adds_bytes(arity_len, arity_cap, leb_len(k)));
                }
            }
        }
        add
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
                    if columns.len() < k {
                        columns.reserve_exact(k.saturating_sub(columns.len()));
                    }
                    let had = columns.len();
                    for_each_canonical_field(row, |c, st, st_len, val| {
                        if let Some(col) = columns.get_mut(c) {
                            col.push_value(st, st_len, val);
                        } else {
                            columns.push(ColumnBuilder::new_with_row(n, st, st_len, val));
                        }
                    });
                    for col in columns.get_mut(k..had).unwrap_or(&mut []) {
                        col.push_nulls(1);
                    }
                    if n == 0 {
                        *uniform_arity = Some(k);
                    } else {
                        match *uniform_arity {
                            Some(u) if u != k => {
                                *uniform_arity = None;
                                arities.push_backfill_and_value(u, n, k);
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
                    values.reserve_exact(opaque_equiv.saturating_add(row_opaque));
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
    max_rows: usize,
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
        max_rows: usize,
        #[cfg(test)] counter: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            chunks: &stream.chunks,
            max_rows,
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
        chunk.decompress_into(self.max_rows, &mut self.buf)?;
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
            chunk.decompress_into(0, &mut self.buf)?;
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
        max_rows: usize,
        columns: &'a [ColumnStream],
        arities: Option<&'a [Chunk]>,
        #[cfg(test)] counters: Option<&'a [std::sync::atomic::AtomicU64]>,
    ) -> Self {
        #[cfg(test)]
        let cursors = columns
            .iter()
            .enumerate()
            .map(|(c, s)| ColumnCursor::new(s, max_rows, counters.and_then(|arr| arr.get(c))))
            .collect();
        #[cfg(not(test))]
        let cursors = columns
            .iter()
            .map(|s| ColumnCursor::new(s, max_rows))
            .collect();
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
        n,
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
            fused_filter_hits: AtomicU64::new(0),
            #[cfg(test)]
            column_decompressions,
        }
    }

    /// Whether column `col` holds at least one `amphora-columnar` (`FastLanes`/`BtrBlocks`) chunk.
    pub fn column_has_columnar(&self, col: usize) -> bool {
        match &self.payload {
            Payload::Columnar { columns, .. } => columns
                .get(col)
                .is_some_and(|s| s.chunks.iter().any(|c| matches!(c, Chunk::Columnar(_)))),
            Payload::Opaque(_) => false,
        }
    }

    /// Total `Chunk::Columnar` chunks stored across all columns in this block.
    pub fn columnar_chunk_count(&self) -> usize {
        match &self.payload {
            Payload::Columnar { columns, .. } => columns.iter().fold(0usize, |acc, s| {
                acc.saturating_add(
                    s.chunks
                        .iter()
                        .filter(|c| matches!(c, Chunk::Columnar(_)))
                        .count(),
                )
            }),
            Payload::Opaque(_) => 0,
        }
    }

    /// Number of fused compressed integer filter evaluations served directly on this block.
    pub fn fused_filter_hits(&self) -> u64 {
        self.fused_filter_hits.load(AtomicOrdering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn column_decompressions(&self, col: usize) -> u64 {
        self.column_decompressions
            .get(col)
            .map_or(0, |a| a.load(AtomicOrdering::Relaxed))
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
                    if chunk_count > n {
                        return Err(corrupt("chunk count exceeds block row count"));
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
                    let mut known_rows = 0usize;
                    let mut lz4_chunks = 0usize;
                    for chunk_idx in 0..chunk_count {
                        let trailing = chunk_count.saturating_sub(chunk_idx).saturating_sub(1);
                        let reserved_min = lz4_chunks.saturating_add(trailing);
                        let max_chunk_rows = n
                            .checked_sub(known_rows)
                            .and_then(|rem| rem.checked_sub(reserved_min))
                            .filter(|&m| m > 0)
                            .ok_or_else(|| {
                                corrupt("column chunk row counts exceed block row count")
                            })?;
                        let (tag, data, chunk_rows) =
                            Chunk::parse(bytes, at, true, max_chunk_rows)?;
                        match chunk_rows {
                            Some(rows) => {
                                known_rows = known_rows
                                    .checked_add(rows)
                                    .ok_or_else(|| corrupt("column row count overflow"))?;
                            }
                            None => {
                                lz4_chunks = lz4_chunks.saturating_add(1);
                            }
                        }
                        total = total.saturating_add(CHUNK_HEAD).saturating_add(data.len());
                        on_event(V2Event::ColumnChunk(tag, data))?;
                    }
                    if lz4_chunks == 0 && known_rows != n {
                        return Err(corrupt(
                            "column chunk row counts do not match block row count",
                        ));
                    }
                    if lz4_chunks > 0 && known_rows.saturating_add(lz4_chunks) > n {
                        return Err(corrupt("column chunk row counts exceed block row count"));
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
                            let (tag, data, _) = Chunk::parse(bytes, at, false, n)?;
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

#[cfg(test)]
thread_local! {
    static KEY_SIZER_REALLOCS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static DEFERRED_REPLAYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Front-coding key sizer for [`Packed::sized`]: retains `prev` only while the next key is not
/// already a restart (guaranteeing `prev.capacity() <= PAGE_SIZE` for every key length), reuses
/// spare capacity when it fits within the caller's remaining page budget, and keeps only
/// `first_len` / `last_len` for `ends_base`.
#[derive(Default)]
struct KeySizer {
    first_len: usize,
    last_len: usize,
    max_prev_len: usize,
    prev: Vec<u8>,
    at: usize,
    last: Option<usize>,
    restarts: usize,
    n: usize,
}

impl KeySizer {
    fn with_hint(cap_hint: usize) -> Self {
        Self {
            prev: Vec::with_capacity(cap_hint.min(PAGE_SIZE)),
            ..Self::default()
        }
    }

    fn entry<'a>(&self, k: &'a [u8]) -> (usize, &'a [u8], Option<usize>) {
        let restart = is_restart(self.last, self.at);
        let shared = if restart { 0 } else { common(&self.prev, k) };
        let rest = k.get(shared..).unwrap_or(&[]);
        (shared, rest, if restart { Some(self.at) } else { None })
    }

    fn entry_bytes(&self, k: &[u8]) -> usize {
        let (shared, rest, restart) = self.entry(k);
        leb_len(shared)
            .saturating_add(leb_len(rest.len()))
            .saturating_add(rest.len())
            .saturating_add(if restart.is_some() { RESTART } else { 0 })
    }

    fn next_is_restart(&self, k: &[u8]) -> bool {
        let (shared, rest, restart) = self.entry(k);
        let next_last = if restart.is_some() {
            Some(self.at)
        } else {
            self.last
        };
        let next_at = self
            .at
            .saturating_add(leb_len(shared))
            .saturating_add(leb_len(rest.len()))
            .saturating_add(rest.len());
        is_restart(next_last, next_at)
    }

    /// Minimum heap bytes `self.prev` must hold after advancing on `k`.
    fn min_live_after(&self, k: &[u8]) -> usize {
        if self.next_is_restart(k) {
            0
        } else {
            k.len()
        }
    }

    /// Target capacity for `self.prev` after advancing on `k` within `cap_budget`: reuses existing
    /// capacity when it fits, doubles on growth (bounded by `cap_budget`), and shrinks only when
    /// `cap_budget` requires it.
    fn target_cap_for(&self, k: &[u8], cap_budget: usize) -> usize {
        let cur = self.prev.capacity();
        if self.next_is_restart(k) {
            if cur <= cap_budget {
                cur
            } else {
                0
            }
        } else {
            let limit = cap_budget.max(k.len());
            if k.len() <= cur {
                cur.min(limit)
            } else if cur == 0 {
                k.len()
            } else {
                cur.saturating_mul(2).max(k.len()).min(limit)
            }
        }
    }

    /// Preferred heap bytes `self.prev` holds after [`Self::advance`] on `k` when page room allows.
    fn live_after(&self, k: &[u8]) -> usize {
        if self.next_is_restart(k) {
            0
        } else {
            self.target_cap_for(k, PAGE_SIZE)
        }
    }

    fn advance(&mut self, k: &[u8], cap_budget: usize) {
        let target = self.target_cap_for(k, cap_budget);
        let (shared, rest, restart) = self.entry(k);
        if restart.is_some() {
            self.last = Some(self.at);
            self.restarts = self.restarts.saturating_add(1);
        }
        self.at = self
            .at
            .saturating_add(leb_len(shared))
            .saturating_add(leb_len(rest.len()))
            .saturating_add(rest.len());
        if self.n == 0 {
            self.first_len = k.len();
        }
        self.last_len = k.len();
        self.n = self.n.saturating_add(1);
        #[cfg(test)]
        let (before_ptr, before_cap) = (self.prev.as_ptr(), self.prev.capacity());
        if is_restart(self.last, self.at) {
            self.prev.clear();
            if target == 0 {
                self.prev = Vec::new();
            }
        } else {
            self.max_prev_len = self.max_prev_len.max(k.len());
            self.prev.clear();
            set_vec_cap(&mut self.prev, target);
            self.prev.extend_from_slice(k);
        }
        #[cfg(test)]
        {
            let (after_ptr, after_cap) = (self.prev.as_ptr(), self.prev.capacity());
            if before_cap > 0
                && after_cap > 0
                && (after_cap != before_cap || after_ptr != before_ptr)
            {
                KEY_SIZER_REALLOCS.with(|c| c.set(c.get().saturating_add(1)));
            }
        }
    }

    fn granted_bytes(&self) -> usize {
        self.at
            .saturating_add(self.restarts.saturating_mul(RESTART))
    }

    fn ends_base(&self) -> usize {
        self.first_len
            .saturating_add(self.last_len)
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS))
    }

    #[cfg(test)]
    fn live_heap_bytes(&self) -> usize {
        self.prev.capacity()
    }
}

/// Number of row-time buckets fitting in one [`PAGE_SIZE`] stack buffer (`512` on 64-bit, `1024`
/// on 32-bit): exact per-row coexisting grant tracking for up to `PEAK_BUCKETS` multi-pass rows
/// with zero heap allocation, coalescing adjacent pairs online for larger tables.
const PEAK_BUCKETS: usize = match PAGE_SIZE.checked_div(std::mem::size_of::<usize>()) {
    Some(n) => n,
    None => 1,
};

const HALF_PEAK_BUCKETS: usize = match PEAK_BUCKETS.checked_div(2) {
    Some(n) => n,
    None => 1,
};

fn bucket_shift_for_len(len: usize) -> u32 {
    let mut shift = 0u32;
    let last = len.saturating_sub(1);
    while last.checked_shr(shift).unwrap_or(0) >= PEAK_BUCKETS {
        shift = shift.saturating_add(1);
    }
    shift
}

/// Fixed-size stack-allocated row-time bucket accumulator (`PAGE_SIZE` bytes, zero heap) storing
/// per-window grant maxima across `2^shift`-row intervals.
struct PeakBuckets {
    bins: [usize; PEAK_BUCKETS],
}

impl PeakBuckets {
    fn new() -> Self {
        Self {
            bins: [0; PEAK_BUCKETS],
        }
    }

    fn clear(&mut self) {
        self.bins.fill(0);
    }

    fn coalesce_halves(&mut self) {
        for i in 0..HALF_PEAK_BUCKETS {
            let lo = i.saturating_mul(2);
            let hi = lo.saturating_add(1);
            let merged = self
                .bins
                .get(lo)
                .copied()
                .unwrap_or(0)
                .max(self.bins.get(hi).copied().unwrap_or(0));
            if let Some(slot) = self.bins.get_mut(i) {
                *slot = merged;
            }
        }
        if let Some(tail) = self.bins.get_mut(HALF_PEAK_BUCKETS..) {
            tail.fill(0);
        }
    }

    fn record_at(&mut self, idx: usize, val: usize) {
        if let Some(slot) = self.bins.get_mut(idx) {
            if val > *slot {
                *slot = val;
            }
        }
    }

    fn record_fixed(&mut self, rel: usize, shift: u32, val: usize) {
        let idx = rel.checked_shr(shift).unwrap_or(0);
        self.record_at(idx, val);
    }

    fn add_assign(&mut self, other: &Self) {
        for (dst, src) in self.bins.iter_mut().zip(&other.bins) {
            *dst = dst.saturating_add(*src);
        }
    }

    fn max_val(&self) -> usize {
        self.bins.iter().copied().max().unwrap_or(0)
    }
}

const MASK_BITS: usize = std::mem::size_of::<u64>().saturating_mul(8);
const MASK_SHIFT: u32 = u64::BITS.trailing_zeros();
const MASK_BIT_MASK: usize = MASK_BITS.saturating_sub(1);
const MASK_WORDS: usize = match PEAK_BUCKETS.checked_div(MASK_BITS) {
    Some(n) => n,
    None => 1,
};
/// Maximum height of the `PEAK_BUCKETS`-way compaction tree on the host pointer width.
const MAX_COMPACT_DEPTH: usize = match usize::BITS.checked_sub(PEAK_BUCKETS.trailing_zeros()) {
    Some(n) => n as usize,
    None => 1,
};
const BUCKET_SHIFT_STEP: u32 = PEAK_BUCKETS.trailing_zeros();
/// Maximum zoom depth for probing one coarse bin down to `shift == 0`.
const MAX_PROBE_DEPTH: usize = match usize::BITS.checked_div(BUCKET_SHIFT_STEP) {
    Some(n) => (n as usize).saturating_add(1),
    None => 1,
};

/// Fixed-size bitmask over [`PEAK_BUCKETS`] bins with precomputed word prefix popcounts for
/// `O(1)` membership and rank queries.
#[derive(Clone, Copy)]
struct ActiveMask {
    words: [u64; MASK_WORDS],
    prefix: [u16; MASK_WORDS],
    count: u16,
}

impl ActiveMask {
    const fn empty() -> Self {
        Self {
            words: [0; MASK_WORDS],
            prefix: [0; MASK_WORDS],
            count: 0,
        }
    }

    fn from_words(words: [u64; MASK_WORDS]) -> Self {
        let mut prefix = [0u16; MASK_WORDS];
        let mut acc = 0u16;
        for (dst, &w) in prefix.iter_mut().zip(&words) {
            *dst = acc;
            let ones = u16::try_from(w.count_ones()).unwrap_or(u16::MAX);
            acc = acc.saturating_add(ones);
        }
        Self {
            words,
            prefix,
            count: acc,
        }
    }

    fn set_word_bit(words: &mut [u64; MASK_WORDS], bin: usize) {
        let wi = bin.checked_shr(MASK_SHIFT).unwrap_or(MASK_WORDS);
        let bit = u32::try_from(bin & MASK_BIT_MASK).unwrap_or(0);
        if let Some(slot) = words.get_mut(wi) {
            *slot |= 1u64.checked_shl(bit).unwrap_or(0);
        }
    }

    fn contains(&self, bin: usize) -> bool {
        let wi = bin.checked_shr(MASK_SHIFT).unwrap_or(MASK_WORDS);
        let bit = u32::try_from(bin & MASK_BIT_MASK).unwrap_or(0);
        self.words
            .get(wi)
            .is_some_and(|&w| (w & 1u64.checked_shl(bit).unwrap_or(0)) != 0)
    }

    fn rank(&self, bin: usize) -> usize {
        let wi = bin.checked_shr(MASK_SHIFT).unwrap_or(MASK_WORDS);
        let bit = u32::try_from(bin & MASK_BIT_MASK).unwrap_or(0);
        let base = usize::from(self.prefix.get(wi).copied().unwrap_or(0));
        let word = self.words.get(wi).copied().unwrap_or(0);
        let below = 1u64.checked_shl(bit).unwrap_or(0).saturating_sub(1);
        let in_word = usize::try_from((word & below).count_ones()).unwrap_or(0);
        base.saturating_add(in_word)
    }

    fn lowest_bin(&self) -> Option<usize> {
        for (wi, &w) in self.words.iter().enumerate() {
            if w != 0 {
                let tz = usize::try_from(w.trailing_zeros()).unwrap_or(0);
                return Some(wi.saturating_mul(MASK_BITS).saturating_add(tz));
            }
        }
        None
    }

    fn highest_bin(&self) -> Option<usize> {
        for (wi, &w) in self.words.iter().enumerate().rev() {
            if w != 0 {
                let lz = usize::try_from(w.leading_zeros()).unwrap_or(0);
                let top = MASK_BIT_MASK.saturating_sub(lz);
                return Some(wi.saturating_mul(MASK_BITS).saturating_add(top));
            }
        }
        None
    }

    fn select(&self, target_rank: usize) -> Option<usize> {
        let mut rem = target_rank;
        for (wi, &w) in self.words.iter().enumerate() {
            let ones = usize::try_from(w.count_ones()).unwrap_or(0);
            if rem < ones {
                let mut cur = w;
                let mut k = rem;
                while k > 0 {
                    cur &= cur.saturating_sub(1);
                    k = k.saturating_sub(1);
                }
                let tz = usize::try_from(cur.trailing_zeros()).unwrap_or(0);
                return Some(wi.saturating_mul(MASK_BITS).saturating_add(tz));
            }
            rem = rem.saturating_sub(ones);
        }
        None
    }
}

/// Partition of active bins (`val > best_exact`) at one coarse refinement level.
enum ActiveSplit {
    None,
    All(ActiveMask),
    Split {
        primary: ActiveMask,
        deferred: [u64; MASK_WORDS],
        deferred_upper: usize,
    },
}

/// Selects every bin exceeding `best_exact`; when more than [`HALF_PEAK_BUCKETS`] bins are active,
/// splits into the highest-bound `HALF_PEAK_BUCKETS` bins (`primary`) and the remaining active
/// bins (`deferred`) so both halves strictly lower `shift` while minimizing `deferred_upper`.
fn partition_active_bins(bins: &[usize; PEAK_BUCKETS], best_exact: usize) -> ActiveSplit {
    let mut all_words = [0u64; MASK_WORDS];
    let mut active_count = 0usize;
    let mut min_active = usize::MAX;
    let mut max_active = 0usize;
    for (b, &v) in bins.iter().enumerate() {
        if v > best_exact {
            ActiveMask::set_word_bit(&mut all_words, b);
            active_count = active_count.saturating_add(1);
            min_active = min_active.min(v);
            max_active = max_active.max(v);
        }
    }
    if active_count == 0 {
        return ActiveSplit::None;
    }
    if active_count <= HALF_PEAK_BUCKETS {
        return ActiveSplit::All(ActiveMask::from_words(all_words));
    }

    let mut lo = min_active;
    let mut hi = max_active;
    while lo < hi {
        let diff = hi.saturating_sub(lo);
        let mid = lo
            .saturating_add(diff.checked_shr(1).unwrap_or(0))
            .saturating_add(diff & 1);
        let mut ge = 0usize;
        for &v in bins {
            if v >= mid {
                ge = ge.saturating_add(1);
            }
        }
        if ge >= HALF_PEAK_BUCKETS {
            lo = mid;
        } else {
            hi = mid.saturating_sub(1);
        }
    }
    let thresh = lo;

    let mut primary_words = [0u64; MASK_WORDS];
    let mut deferred_words = [0u64; MASK_WORDS];
    let mut primary_count = 0usize;
    let mut deferred_upper = 0usize;
    for (b, &v) in bins.iter().enumerate() {
        if v > thresh {
            ActiveMask::set_word_bit(&mut primary_words, b);
            primary_count = primary_count.saturating_add(1);
        }
    }
    for (b, &v) in bins.iter().enumerate().rev() {
        if v > best_exact && v <= thresh {
            if v == thresh && primary_count < HALF_PEAK_BUCKETS {
                ActiveMask::set_word_bit(&mut primary_words, b);
                primary_count = primary_count.saturating_add(1);
            } else {
                ActiveMask::set_word_bit(&mut deferred_words, b);
                deferred_upper = deferred_upper.max(v);
            }
        }
    }
    ActiveSplit::Split {
        primary: ActiveMask::from_words(primary_words),
        deferred: deferred_words,
        deferred_upper,
    }
}

/// One level on the iterative active-bin compaction DFS stack.
#[derive(Clone, Copy)]
struct CompactFrame {
    active: ActiveMask,
    deferred: [u64; MASK_WORDS],
    deferred_upper: usize,
    shift: u32,
}

impl CompactFrame {
    const fn empty() -> Self {
        Self {
            active: ActiveMask::empty(),
            deferred: [0; MASK_WORDS],
            deferred_upper: 0,
            shift: 0,
        }
    }
}

/// Stack-allocated pair of [`PeakBuckets`] (`2 * PAGE_SIZE` bytes, zero heap) synchronizing online
/// coalescing between Pass 0's monotonic key stream and the current pass's column/arity stream.
struct MultiPassPeaks {
    total: PeakBuckets,
    pass: PeakBuckets,
    shift: u32,
}

impl MultiPassPeaks {
    fn new() -> Self {
        Self {
            total: PeakBuckets::new(),
            pass: PeakBuckets::new(),
            shift: 0,
        }
    }

    fn record_pass0(&mut self, rel: usize, keys_val: usize, pass_val: usize) {
        while rel.checked_shr(self.shift).unwrap_or(0) >= PEAK_BUCKETS {
            self.total.coalesce_halves();
            self.pass.coalesce_halves();
            self.shift = self.shift.saturating_add(1);
        }
        let idx = rel.checked_shr(self.shift).unwrap_or(0);
        self.total.record_at(idx, keys_val);
        self.pass.record_at(idx, pass_val);
    }

    fn fold_pass(&mut self) {
        self.total.add_assign(&self.pass);
        self.pass.clear();
    }
}

/// Exact finalized resident and end-grant summary for one sized column.
struct ColumnSummary {
    final_resident: usize,
    end_grant: usize,
}

/// Per-column streaming chunk sizer used by [`Packed::sized`]: runs real [`Chunk::compress`] at
/// [`ColumnBuilder`]'s exact [`CHUNK_TARGET`] boundaries while keeping physical staging buffers
/// within the caller's page budget and mirroring [`ColumnBuilder`]'s virtual grant state.
#[derive(Default)]
struct ColumnStage {
    st_buf: Vec<u8>,
    val_buf: Vec<u8>,
    chunks_resident: usize,
    virt_st_cap: u16,
    virt_val_cap: u16,
}

impl ColumnStage {
    fn staged_virt_cap(&self) -> usize {
        usize::from(self.virt_st_cap).saturating_add(usize::from(self.virt_val_cap))
    }

    fn granted_now(&self) -> usize {
        COLUMN_HEAD
            .saturating_add(self.chunks_resident)
            .saturating_add(self.staged_virt_cap())
    }

    fn buf_bytes(&self) -> usize {
        self.st_buf
            .capacity()
            .saturating_add(self.val_buf.capacity())
    }

    fn post_flush_cap(&self, st_add: usize, val_add: usize, cap_limit: usize) -> usize {
        let next_st = self.st_buf.len().saturating_add(st_add);
        let next_val = self.val_buf.len().saturating_add(val_add);
        if next_st.saturating_add(next_val) >= CHUNK_TARGET {
            0
        } else {
            let (st_cap, val_cap) = column_target_caps(
                self.st_buf.capacity(),
                self.val_buf.capacity(),
                next_st,
                next_val,
                false,
                cap_limit,
            );
            st_cap.saturating_add(val_cap)
        }
    }

    fn post_flush_cap_new(
        backfill_nulls: usize,
        st_add: usize,
        val_add: usize,
        cap_limit: usize,
    ) -> usize {
        let next_st = backfill_nulls.saturating_add(st_add);
        if next_st.saturating_add(val_add) >= CHUNK_TARGET {
            0
        } else {
            let (st_cap, val_cap) = column_target_caps(0, 0, next_st, val_add, false, cap_limit);
            st_cap.saturating_add(val_cap)
        }
    }

    fn new_with_row_observed(
        backfill_nulls: usize,
        st: u64,
        st_len: usize,
        val: &[u8],
        buf_budget: usize,
    ) -> (Self, usize, usize, Option<usize>) {
        let mut stage = Self::default();
        let next_st = backfill_nulls.saturating_add(st_len);
        let next_val = val.len();
        let flushes_now = next_st.saturating_add(next_val) >= CHUNK_TARGET;
        let added = column_adds_new(backfill_nulls, st_len, next_val);
        let (virt_st_cap, virt_val_cap) =
            column_target_caps(0, 0, next_st, next_val, flushes_now, CHUNK_TARGET);
        reserve_column_pair(
            &mut stage.st_buf,
            &mut stage.val_buf,
            (0, 0),
            (next_st, next_val),
            flushes_now,
            buf_budget.min(CHUNK_TARGET),
        );
        if backfill_nulls > 0 {
            stage.st_buf.resize(backfill_nulls, 0);
        }
        push_sqlite_varint(&mut stage.st_buf, st);
        stage.val_buf.extend_from_slice(val);
        let (saved, flushed_after) = if flushes_now {
            let full_granted = virt_st_cap
                .saturating_add(virt_val_cap)
                .saturating_add(CHUNK_HEAD)
                .saturating_add(leb_len(next_st));
            let after =
                Chunk::compress_column(take_column_raw(&mut stage.st_buf, &mut stage.val_buf))
                    .resident();
            stage.chunks_resident = after;
            (full_granted.saturating_sub(after), Some(after))
        } else {
            stage.virt_st_cap = u16::try_from(virt_st_cap).unwrap_or(u16::MAX);
            stage.virt_val_cap = u16::try_from(virt_val_cap).unwrap_or(u16::MAX);
            (0, None)
        };
        (stage, added, saved, flushed_after)
    }

    fn push_field_with_compact(
        &mut self,
        field: (Option<u64>, usize, &[u8]),
        buf_budget: usize,
        compact_cap: usize,
        mut trackers: Option<&mut [CompactTracker; COMPACT_LEVELS]>,
    ) -> (usize, usize, usize, [usize; COMPACT_LEVELS]) {
        let (st, st_len, val) = field;
        let mut tracker_pre = [0usize; COMPACT_LEVELS];
        if let Some(trs) = trackers.as_deref_mut() {
            for (lvl, (tr, dst)) in trs.iter_mut().zip(tracker_pre.iter_mut()).enumerate() {
                *dst = tr.pre_push_field(
                    compact_cap_for_level(lvl),
                    &self.st_buf,
                    &self.val_buf,
                    st_len,
                    val.len(),
                );
            }
        }
        let mut compact_saved = 0usize;
        if compact_cap < CHUNK_TARGET && !self.st_buf.is_empty() {
            let cur_st = self.st_buf.len();
            let cur_val = self.val_buf.len();
            let cur_vst = usize::from(self.virt_st_cap);
            let cur_vval = usize::from(self.virt_val_cap);
            let staged_granted = cur_vst.saturating_add(cur_vval);
            let added_raw = column_adds_row(cur_st, cur_val, cur_vst, cur_vval, st_len, val.len());
            let next_st = cur_st.saturating_add(st_len);
            let next_val = cur_val.saturating_add(val.len());
            let flushes = next_st.saturating_add(next_val) >= CHUNK_TARGET;
            let (next_vst, next_vval) =
                column_target_caps(cur_vst, cur_vval, next_st, next_val, flushes, CHUNK_TARGET);
            if added_raw > 0
                && (staged_granted >= compact_cap
                    || next_vst.saturating_add(next_vval) > CHUNK_TARGET)
            {
                if let Some(max_chunk_bytes) =
                    staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1))
                {
                    if max_chunk_bytes > LZ4_SIZE_PREFIX {
                        if let Some(after) = column_raw_compressed_resident(
                            &self.st_buf,
                            &self.val_buf,
                            max_chunk_bytes,
                        ) {
                            self.chunks_resident = self.chunks_resident.saturating_add(after);
                            self.st_buf = Vec::new();
                            self.val_buf = Vec::new();
                            self.virt_st_cap = 0;
                            self.virt_val_cap = 0;
                            compact_saved = staged_granted.saturating_sub(after);
                        } else {
                            let shrunk = cur_st.saturating_add(cur_val);
                            self.virt_st_cap = u16::try_from(cur_st).unwrap_or(u16::MAX);
                            self.virt_val_cap = u16::try_from(cur_val).unwrap_or(u16::MAX);
                            compact_saved = staged_granted.saturating_sub(shrunk);
                        }
                    }
                }
            }
        }
        let cur_st = self.st_buf.len();
        let cur_val = self.val_buf.len();
        let cur_vst = usize::from(self.virt_st_cap);
        let cur_vval = usize::from(self.virt_val_cap);
        let added = column_adds_row(cur_st, cur_val, cur_vst, cur_vval, st_len, val.len());
        let next_st = cur_st.saturating_add(st_len);
        let next_val = cur_val.saturating_add(val.len());
        let flushes_now = next_st.saturating_add(next_val) >= CHUNK_TARGET;
        let (next_vst, next_vval) = column_target_caps(
            cur_vst,
            cur_vval,
            next_st,
            next_val,
            flushes_now,
            CHUNK_TARGET,
        );
        let cur_caps = (self.st_buf.capacity(), self.val_buf.capacity());
        reserve_column_pair(
            &mut self.st_buf,
            &mut self.val_buf,
            cur_caps,
            (next_st, next_val),
            flushes_now,
            buf_budget.min(CHUNK_TARGET),
        );
        match st {
            Some(code) => {
                push_sqlite_varint(&mut self.st_buf, code);
                self.val_buf.extend_from_slice(val);
            }
            None => {
                self.st_buf.push(0);
            }
        }
        let saved = if flushes_now {
            let mut reuse_after = [false; COMPACT_LEVELS];
            if let Some(trs) = trackers.as_deref_mut() {
                for (tr, flag) in trs.iter_mut().zip(reuse_after.iter_mut()) {
                    *flag = tr.pre_stage_flush(&self.st_buf, &self.val_buf);
                }
            }
            let full_granted = next_vst
                .saturating_add(next_vval)
                .saturating_add(CHUNK_HEAD)
                .saturating_add(leb_len(next_st));
            let after =
                Chunk::compress_column(take_column_raw(&mut self.st_buf, &mut self.val_buf))
                    .resident();
            self.chunks_resident = self.chunks_resident.saturating_add(after);
            self.virt_st_cap = 0;
            self.virt_val_cap = 0;
            if let Some(trs) = trackers {
                for (tr, &reused) in trs.iter_mut().zip(reuse_after.iter()) {
                    if reused {
                        tr.post_stage_flush_reuse(after);
                    }
                }
            }
            full_granted.saturating_sub(after)
        } else {
            self.virt_st_cap = u16::try_from(next_vst).unwrap_or(u16::MAX);
            self.virt_val_cap = u16::try_from(next_vval).unwrap_or(u16::MAX);
            0
        };
        (added, saved, compact_saved, tracker_pre)
    }

    fn ends(&self) -> usize {
        if !self.st_buf.is_empty() {
            CHUNK_HEAD
                .saturating_add(leb_len(self.st_buf.len()))
                .saturating_add(self.st_buf.len())
                .saturating_add(self.val_buf.len())
                .saturating_sub(self.staged_virt_cap())
        } else {
            0
        }
    }

    fn finish(self) -> ColumnSummary {
        self.finish_with_compact(CHUNK_TARGET)
    }

    fn finish_with_compact(mut self, compact_cap: usize) -> ColumnSummary {
        if compact_cap < CHUNK_TARGET && !self.st_buf.is_empty() && self.ends() > 0 {
            let staged_granted = self.staged_virt_cap();
            if let Some(max_chunk_bytes) = staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1))
            {
                if max_chunk_bytes > LZ4_SIZE_PREFIX {
                    if let Some(after) =
                        column_raw_compressed_resident(&self.st_buf, &self.val_buf, max_chunk_bytes)
                    {
                        self.chunks_resident = self.chunks_resident.saturating_add(after);
                        self.st_buf = Vec::new();
                        self.val_buf = Vec::new();
                        self.virt_st_cap = 0;
                        self.virt_val_cap = 0;
                    } else {
                        self.virt_st_cap = u16::try_from(self.st_buf.len()).unwrap_or(u16::MAX);
                        self.virt_val_cap = u16::try_from(self.val_buf.len()).unwrap_or(u16::MAX);
                    }
                }
            }
        }
        let end_grant = self.granted_now().saturating_add(self.ends());
        if !self.st_buf.is_empty() {
            let after =
                Chunk::compress_column(take_column_raw(&mut self.st_buf, &mut self.val_buf))
                    .resident();
            self.chunks_resident = self.chunks_resident.saturating_add(after);
        }
        ColumnSummary {
            final_resident: COLUMN_HEAD.saturating_add(self.chunks_resident),
            end_grant,
        }
    }

    fn finish_at_switch(self) -> usize {
        self.granted_now()
    }
}

/// Exact finalized resident and end-grant summary for the variable-arity stream.
#[derive(Default)]
struct AritySummary {
    final_resident: usize,
    end_grant: usize,
    granted_at_switch: usize,
}

/// Streaming variable-arity chunk sizer used by [`Packed::sized`]: runs real [`Chunk::compress`]
/// through [`ArityStaging`] while bounding physical staging to `buf_budget` and mirroring
/// [`ArityBuilder`]'s `CHUNK_TARGET` grant capacity in `virtual_cap`.
#[derive(Default)]
struct ArityStage {
    staging: ArityStaging,
    virtual_cap: usize,
    chunks_resident: usize,
    active: bool,
}

impl ArityStage {
    fn live_bytes(&self) -> usize {
        self.staging.buf.capacity()
    }

    fn granted_before_row(&self) -> usize {
        if self.active {
            VEC_HEAD
                .saturating_add(self.chunks_resident)
                .saturating_add(self.virtual_cap)
        } else {
            0
        }
    }

    fn push_backfill_and_value_with_compact(
        &mut self,
        prev_arity: usize,
        count: usize,
        cur_arity: usize,
        buf_budget: usize,
        trackers: Option<&mut [ArityCompactTracker; COMPACT_LEVELS]>,
    ) -> (usize, usize, [usize; COMPACT_LEVELS]) {
        self.active = true;
        let add = count
            .saturating_mul(leb_len(prev_arity))
            .saturating_add(leb_len(cur_arity));
        let added_grant = VEC_HEAD.saturating_add(arity_adds_bytes(
            self.staging.staged_len,
            self.virtual_cap,
            add,
        ));
        let next = self.staging.staged_len.saturating_add(add);
        let flushes_now = next >= CHUNK_TARGET;
        let next_virtual_cap =
            staged_target_cap_bounded(self.virtual_cap, next, flushes_now, CHUNK_TARGET);
        self.staging.push_backfill_and_value_bounded(
            prev_arity,
            count,
            cur_arity,
            buf_budget.min(CHUNK_TARGET),
        );
        self.virtual_cap = next_virtual_cap;
        let (saved, flushed_after) = self.flush_if_full();
        let mut tracker_pre = [0usize; COMPACT_LEVELS];
        if let Some(trs) = trackers {
            for (tr, dst) in trs.iter_mut().zip(tracker_pre.iter_mut()) {
                *dst = tr.init_with_bytes(add, flushed_after);
            }
        }
        (added_grant, saved, tracker_pre)
    }

    fn push_value_with_compact(
        &mut self,
        arity: usize,
        buf_budget: usize,
        compact_cap: usize,
        mut trackers: Option<&mut [ArityCompactTracker; COMPACT_LEVELS]>,
    ) -> (usize, usize, usize, [usize; COMPACT_LEVELS]) {
        let add = leb_len(arity);
        let mut tracker_pre = [0usize; COMPACT_LEVELS];
        if let Some(trs) = trackers.as_deref_mut() {
            for (lvl, (tr, dst)) in trs.iter_mut().zip(tracker_pre.iter_mut()).enumerate() {
                *dst = tr.pre_push_bytes(compact_cap_for_level(lvl), &self.staging.buf, add);
            }
        }
        let mut compact_saved = 0usize;
        if compact_cap < CHUNK_TARGET && self.staging.staged_len > 0 {
            let added_raw = arity_adds_bytes(self.staging.staged_len, self.virtual_cap, add);
            let next = self.staging.staged_len.saturating_add(add);
            let flushes = next >= CHUNK_TARGET;
            let next_vcap =
                staged_target_cap_bounded(self.virtual_cap, next, flushes, CHUNK_TARGET);
            if added_raw > 0 && (self.virtual_cap >= compact_cap || next_vcap > CHUNK_TARGET) {
                let staged_granted = self.virtual_cap;
                if let Some(max_chunk_bytes) =
                    staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1))
                {
                    if let Some(after) =
                        arity_slice_compressed_resident(&self.staging.buf, max_chunk_bytes)
                    {
                        self.chunks_resident = self.chunks_resident.saturating_add(after);
                        self.staging.buf = Vec::new();
                        self.staging.staged_len = 0;
                        self.staging.staged_cap = 0;
                        self.virtual_cap = 0;
                        compact_saved = staged_granted.saturating_sub(after);
                    }
                }
            }
        }
        let added_grant = arity_adds_bytes(self.staging.staged_len, self.virtual_cap, add);
        let next = self.staging.staged_len.saturating_add(add);
        let flushes_now = next >= CHUNK_TARGET;
        let next_virtual_cap =
            staged_target_cap_bounded(self.virtual_cap, next, flushes_now, CHUNK_TARGET);
        self.staging
            .push_value_bounded(arity, buf_budget.min(CHUNK_TARGET));
        self.virtual_cap = next_virtual_cap;
        let mut reuse_after = [false; COMPACT_LEVELS];
        if self.staging.is_full() {
            if let Some(trs) = trackers.as_deref_mut() {
                for (tr, flag) in trs.iter_mut().zip(reuse_after.iter_mut()) {
                    *flag = tr.pre_stage_flush(&self.staging.buf);
                }
            }
        }
        let (saved, flushed_after) = self.flush_if_full();
        if let (Some(after), Some(trs)) = (flushed_after, trackers) {
            for (tr, &reused) in trs.iter_mut().zip(reuse_after.iter()) {
                if reused {
                    tr.post_stage_flush_reuse(after);
                }
            }
        }
        (added_grant, saved, compact_saved, tracker_pre)
    }

    fn flush_if_full(&mut self) -> (usize, Option<usize>) {
        if !self.staging.is_full() {
            return (0, None);
        }
        let staged_granted = self.virtual_cap.saturating_add(CHUNK_HEAD);
        let after = self.staging.finish_chunk().resident();
        self.chunks_resident = self.chunks_resident.saturating_add(after);
        self.virtual_cap = 0;
        (staged_granted.saturating_sub(after), Some(after))
    }

    fn ends(&self) -> usize {
        if self.staging.staged_len > 0 {
            CHUNK_HEAD
                .saturating_add(self.staging.staged_len)
                .saturating_sub(self.virtual_cap)
        } else {
            0
        }
    }

    fn finish(self) -> AritySummary {
        self.finish_with_compact(CHUNK_TARGET)
    }

    fn finish_with_compact(mut self, compact_cap: usize) -> AritySummary {
        if !self.active {
            return AritySummary::default();
        }
        if compact_cap < CHUNK_TARGET && self.staging.staged_len > 0 && self.ends() > 0 {
            if let Some(max_chunk_bytes) =
                self.virtual_cap.checked_sub(CHUNK_HEAD.saturating_add(1))
            {
                if let Some(after) =
                    arity_slice_compressed_resident(&self.staging.buf, max_chunk_bytes)
                {
                    self.chunks_resident = self.chunks_resident.saturating_add(after);
                    self.staging.buf = Vec::new();
                    self.staging.staged_len = 0;
                    self.staging.staged_cap = 0;
                    self.virtual_cap = 0;
                }
            }
        }
        let granted_at_switch = self.granted_before_row();
        let end_grant = granted_at_switch.saturating_add(self.ends());
        if self.staging.staged_len > 0 {
            let after = self.staging.finish_chunk().resident();
            self.chunks_resident = self.chunks_resident.saturating_add(after);
        }
        AritySummary {
            final_resident: VEC_HEAD.saturating_add(self.chunks_resident),
            end_grant,
            granted_at_switch,
        }
    }

    fn finish_at_switch(self) -> AritySummary {
        if !self.active {
            return AritySummary::default();
        }
        AritySummary {
            final_resident: 0,
            end_grant: 0,
            granted_at_switch: self.granted_before_row(),
        }
    }
}

/// Minimum staging grant at which [`ColumnBuilder::compact`] / [`ArityBuilder::compact`]
/// can emit a smaller LZ4 chunk (`CHUNK_HEAD + LZ4_SIZE_PREFIX + 1`).
const COMPACT_MIN_CAP: usize = CHUNK_HEAD.saturating_add(LZ4_SIZE_PREFIX).saturating_add(1);

/// Number of power-of-two pressure-compaction thresholds strictly below [`CHUNK_TARGET`] down to
/// [`COMPACT_MIN_CAP`].
const COMPACT_LEVELS: usize = {
    let mut cap = match CHUNK_TARGET.checked_shr(1) {
        Some(v) => v,
        None => 0,
    };
    let mut n = 0usize;
    while cap >= COMPACT_MIN_CAP {
        n = n.saturating_add(1);
        cap = match cap.checked_shr(1) {
            Some(v) => v,
            None => 0,
        };
    }
    n
};

/// Maximum LEB128 header bytes for a `usize` (`ceil(usize::BITS / 7)`).
const MAX_LEB_BYTES: usize = match usize::BITS.checked_add(6) {
    Some(n) => match n.checked_div(7) {
        Some(v) => v as usize,
        None => 1,
    },
    None => 10,
};

const STACK_RAW_CAP: usize = CHUNK_TARGET.saturating_add(MAX_LEB_BYTES);

/// Maximum number of columns that can coexist in one [`PassGroup`] within `PAGE_SIZE`.
const MAX_PASS_COLS: usize = match PAGE_SIZE.checked_div(std::mem::size_of::<ColumnStage>()) {
    Some(n) => n,
    None => 1,
};

fn compact_cap_for_level(level: usize) -> usize {
    let shift = u32::try_from(level.saturating_add(1)).unwrap_or(u32::BITS);
    CHUNK_TARGET.checked_shr(shift).unwrap_or(0)
}

fn write_leb_slice(out: &mut [u8], mut v: usize) -> usize {
    let mut pos = 0usize;
    loop {
        let low = u8::try_from(v & 0x7f).unwrap_or(0);
        v = v.checked_shr(7).unwrap_or(0);
        if let Some(slot) = out.get_mut(pos) {
            *slot = if v == 0 { low } else { low | 0x80 };
        }
        pos = pos.saturating_add(1);
        if v == 0 {
            return pos;
        }
    }
}

fn with_column_raw<T>(st: &[u8], val: &[u8], f: impl FnOnce(&[u8]) -> T) -> T {
    let prefix = leb_len(st.len());
    let total = prefix.saturating_add(st.len()).saturating_add(val.len());
    if total <= STACK_RAW_CAP {
        let mut buf = [0u8; STACK_RAW_CAP];
        let p = write_leb_slice(&mut buf, st.len());
        let st_end = p.saturating_add(st.len());
        if let Some(dst) = buf.get_mut(p..st_end) {
            dst.copy_from_slice(st);
        }
        if let Some(dst) = buf.get_mut(st_end..total) {
            dst.copy_from_slice(val);
        }
        f(buf.get(..total).unwrap_or(&[]))
    } else {
        let mut raw = Vec::with_capacity(total);
        push_leb(&mut raw, st.len());
        raw.extend_from_slice(st);
        raw.extend_from_slice(val);
        f(&raw)
    }
}

fn column_raw_compressed_resident(st: &[u8], val: &[u8], max_chunk_bytes: usize) -> Option<usize> {
    if max_chunk_bytes <= LZ4_SIZE_PREFIX {
        return None;
    }
    with_column_raw(st, val, |raw| {
        let max_total = max_chunk_bytes.min(raw.len().saturating_sub(1));
        Chunk::compress_column_to_fit(raw, max_total).map(|c| c.resident())
    })
}

fn column_raw_chunk_resident(st: &[u8], val: &[u8]) -> usize {
    with_column_raw(st, val, |raw| {
        let max_total = raw.len().saturating_sub(1);
        Chunk::compress_column_to_fit(raw, max_total)
            .map_or_else(|| CHUNK_HEAD.saturating_add(raw.len()), |c| c.resident())
    })
}

fn arity_slice_compressed_resident(buf: &[u8], max_chunk_bytes: usize) -> Option<usize> {
    if max_chunk_bytes <= LZ4_SIZE_PREFIX {
        return None;
    }
    let max_total = max_chunk_bytes.min(buf.len().saturating_sub(1));
    Chunk::compress_to_fit(buf, max_total).map(|c| CHUNK_HEAD.saturating_add(c.len()))
}

fn arity_slice_chunk_resident(buf: &[u8]) -> usize {
    let max_total = buf.len().saturating_sub(1);
    Chunk::compress_to_fit(buf, max_total).map_or_else(
        || CHUNK_HEAD.saturating_add(buf.len()),
        |c| CHUNK_HEAD.saturating_add(c.len()),
    )
}

/// Zero-heap stack tracker mirroring [`ColumnBuilder::compact`] at one power-of-two staging cap
/// while sharing [`ColumnStage`]'s `st_buf`/`val_buf` slice suffixes.
#[derive(Clone, Copy, Default)]
struct CompactTracker {
    st_start: u16,
    val_start: u16,
    virt_st_cap: u16,
    virt_val_cap: u16,
    chunks_resident: usize,
    peak_grant: usize,
}

impl CompactTracker {
    const fn empty() -> Self {
        Self {
            st_start: 0,
            val_start: 0,
            virt_st_cap: 0,
            virt_val_cap: 0,
            chunks_resident: 0,
            peak_grant: 0,
        }
    }

    fn staged_virt_cap(&self) -> usize {
        usize::from(self.virt_st_cap).saturating_add(usize::from(self.virt_val_cap))
    }

    fn granted_now(&self) -> usize {
        COLUMN_HEAD
            .saturating_add(self.chunks_resident)
            .saturating_add(self.staged_virt_cap())
    }

    fn init_with_row(
        &mut self,
        backfill_nulls: usize,
        st_len: usize,
        val_len: usize,
        flushed_after: Option<usize>,
    ) -> usize {
        let next_st = backfill_nulls.saturating_add(st_len);
        let flushes_now = next_st.saturating_add(val_len) >= CHUNK_TARGET;
        let added = column_adds_new(backfill_nulls, st_len, val_len);
        self.st_start = 0;
        self.val_start = 0;
        self.peak_grant = added;
        if flushes_now {
            self.chunks_resident = flushed_after.unwrap_or(0);
            self.virt_st_cap = 0;
            self.virt_val_cap = 0;
        } else {
            let (vst, vval) = column_target_caps(0, 0, next_st, val_len, false, CHUNK_TARGET);
            self.chunks_resident = 0;
            self.virt_st_cap = u16::try_from(vst).unwrap_or(u16::MAX);
            self.virt_val_cap = u16::try_from(vval).unwrap_or(u16::MAX);
        }
        added
    }

    fn pre_push_field(
        &mut self,
        compact_cap: usize,
        st_buf: &[u8],
        val_buf: &[u8],
        st_len: usize,
        val_len: usize,
    ) -> usize {
        let buf_st = st_buf.len();
        let buf_val = val_buf.len();
        let st_start = usize::from(self.st_start);
        let val_start = usize::from(self.val_start);
        let mut cur_st = buf_st.saturating_sub(st_start);
        let mut cur_val = buf_val.saturating_sub(val_start);
        let mut cur_vst = usize::from(self.virt_st_cap);
        let mut cur_vval = usize::from(self.virt_val_cap);

        let added_raw = column_adds_row(cur_st, cur_val, cur_vst, cur_vval, st_len, val_len);
        let next_st = cur_st.saturating_add(st_len);
        let next_val = cur_val.saturating_add(val_len);
        let tr_flushes = next_st.saturating_add(next_val) >= CHUNK_TARGET;
        let (next_vst, next_vval) = column_target_caps(
            cur_vst,
            cur_vval,
            next_st,
            next_val,
            tr_flushes,
            CHUNK_TARGET,
        );

        let staged_granted = cur_vst.saturating_add(cur_vval);
        if cur_st > 0
            && added_raw > 0
            && (staged_granted >= compact_cap || next_vst.saturating_add(next_vval) > CHUNK_TARGET)
        {
            if let Some(max_chunk_bytes) = staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1))
            {
                if max_chunk_bytes > LZ4_SIZE_PREFIX {
                    let st_slice = st_buf.get(st_start..).unwrap_or(&[]);
                    let val_slice = val_buf.get(val_start..).unwrap_or(&[]);
                    if let Some(after) =
                        column_raw_compressed_resident(st_slice, val_slice, max_chunk_bytes)
                    {
                        self.chunks_resident = self.chunks_resident.saturating_add(after);
                        self.st_start = u16::try_from(buf_st).unwrap_or(u16::MAX);
                        self.val_start = u16::try_from(buf_val).unwrap_or(u16::MAX);
                        self.virt_st_cap = 0;
                        self.virt_val_cap = 0;
                        cur_st = 0;
                        cur_val = 0;
                        cur_vst = 0;
                        cur_vval = 0;
                    } else {
                        self.virt_st_cap = u16::try_from(cur_st).unwrap_or(u16::MAX);
                        self.virt_val_cap = u16::try_from(cur_val).unwrap_or(u16::MAX);
                        cur_vst = cur_st;
                        cur_vval = cur_val;
                    }
                }
            }
        }

        let added = column_adds_row(cur_st, cur_val, cur_vst, cur_vval, st_len, val_len);
        let pre_row_grant = self.granted_now().saturating_add(added);
        self.peak_grant = self.peak_grant.max(pre_row_grant);

        let final_st = cur_st.saturating_add(st_len);
        let final_val = cur_val.saturating_add(val_len);
        let final_flushes = final_st.saturating_add(final_val) >= CHUNK_TARGET;
        let (post_vst, post_vval) = column_target_caps(
            cur_vst,
            cur_vval,
            final_st,
            final_val,
            final_flushes,
            CHUNK_TARGET,
        );
        self.virt_st_cap = u16::try_from(post_vst).unwrap_or(u16::MAX);
        self.virt_val_cap = u16::try_from(post_vval).unwrap_or(u16::MAX);
        pre_row_grant
    }

    /// Returns `true` when this tracker spans the entire buffer and should reuse `ColumnStage`'s
    /// compressed chunk size once computed.
    fn pre_stage_flush(&mut self, st_buf: &[u8], val_buf: &[u8]) -> bool {
        let st_start = usize::from(self.st_start);
        let val_start = usize::from(self.val_start);
        if st_start == 0 && val_start == 0 {
            return true;
        }
        let st_slice = st_buf.get(st_start..).unwrap_or(&[]);
        let val_slice = val_buf.get(val_start..).unwrap_or(&[]);
        if !st_slice.is_empty() {
            let after = column_raw_chunk_resident(st_slice, val_slice);
            self.chunks_resident = self.chunks_resident.saturating_add(after);
        }
        self.st_start = 0;
        self.val_start = 0;
        self.virt_st_cap = 0;
        self.virt_val_cap = 0;
        self.peak_grant = self.peak_grant.max(self.granted_now());
        false
    }

    fn post_stage_flush_reuse(&mut self, col_after: usize) {
        self.chunks_resident = self.chunks_resident.saturating_add(col_after);
        self.st_start = 0;
        self.val_start = 0;
        self.virt_st_cap = 0;
        self.virt_val_cap = 0;
        self.peak_grant = self.peak_grant.max(self.granted_now());
    }

    fn finish(&mut self, st_buf: &[u8], val_buf: &[u8]) -> ColumnSummary {
        let st_start = usize::from(self.st_start);
        let val_start = usize::from(self.val_start);
        let st_slice = st_buf.get(st_start..).unwrap_or(&[]);
        let val_slice = val_buf.get(val_start..).unwrap_or(&[]);
        let mut compacted_empty = st_slice.is_empty();
        if !compacted_empty {
            let ends_raw = CHUNK_HEAD
                .saturating_add(leb_len(st_slice.len()))
                .saturating_add(st_slice.len())
                .saturating_add(val_slice.len())
                .saturating_sub(self.staged_virt_cap());
            if ends_raw > 0 {
                let staged_granted = self.staged_virt_cap();
                if let Some(max_chunk_bytes) =
                    staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1))
                {
                    if max_chunk_bytes > LZ4_SIZE_PREFIX {
                        if let Some(after) =
                            column_raw_compressed_resident(st_slice, val_slice, max_chunk_bytes)
                        {
                            self.chunks_resident = self.chunks_resident.saturating_add(after);
                            self.virt_st_cap = 0;
                            self.virt_val_cap = 0;
                            compacted_empty = true;
                        } else {
                            self.virt_st_cap = u16::try_from(st_slice.len()).unwrap_or(u16::MAX);
                            self.virt_val_cap = u16::try_from(val_slice.len()).unwrap_or(u16::MAX);
                        }
                    }
                }
            }
        }
        let rem_ends = if compacted_empty {
            0
        } else {
            CHUNK_HEAD
                .saturating_add(leb_len(st_slice.len()))
                .saturating_add(st_slice.len())
                .saturating_add(val_slice.len())
                .saturating_sub(self.staged_virt_cap())
        };
        let end_grant = self.granted_now().saturating_add(rem_ends);
        if !compacted_empty {
            let after = column_raw_chunk_resident(st_slice, val_slice);
            self.chunks_resident = self.chunks_resident.saturating_add(after);
        }
        let final_resident = COLUMN_HEAD.saturating_add(self.chunks_resident);
        self.peak_grant = self.peak_grant.max(end_grant).max(final_resident);
        ColumnSummary {
            final_resident,
            end_grant,
        }
    }
}

/// Zero-heap stack tracker mirroring [`ArityBuilder::compact`] at one power-of-two staging cap.
#[derive(Clone, Copy, Default)]
struct ArityCompactTracker {
    buf_start: u16,
    virtual_cap: u16,
    chunks_resident: usize,
    peak_grant: usize,
    active: bool,
}

impl ArityCompactTracker {
    const fn empty() -> Self {
        Self {
            buf_start: 0,
            virtual_cap: 0,
            chunks_resident: 0,
            peak_grant: 0,
            active: false,
        }
    }

    fn granted_now(&self) -> usize {
        if self.active {
            VEC_HEAD
                .saturating_add(self.chunks_resident)
                .saturating_add(usize::from(self.virtual_cap))
        } else {
            0
        }
    }

    fn init_with_bytes(&mut self, add: usize, flushed_after: Option<usize>) -> usize {
        self.active = true;
        self.buf_start = 0;
        let added = VEC_HEAD.saturating_add(arity_adds_bytes(0, 0, add));
        self.peak_grant = added;
        if add >= CHUNK_TARGET {
            self.chunks_resident = flushed_after.unwrap_or(0);
            self.virtual_cap = 0;
        } else {
            let vcap = staged_target_cap_bounded(0, add, false, CHUNK_TARGET);
            self.chunks_resident = 0;
            self.virtual_cap = u16::try_from(vcap).unwrap_or(u16::MAX);
        }
        added
    }

    fn pre_push_bytes(&mut self, compact_cap: usize, buf: &[u8], add: usize) -> usize {
        let buf_len = buf.len();
        let buf_start = usize::from(self.buf_start);
        let mut cur_len = buf_len.saturating_sub(buf_start);
        let mut cur_vcap = usize::from(self.virtual_cap);
        let added_raw = arity_adds_bytes(cur_len, cur_vcap, add);
        let next = cur_len.saturating_add(add);
        let flushes = next >= CHUNK_TARGET;
        let next_vcap = staged_target_cap_bounded(cur_vcap, next, flushes, CHUNK_TARGET);
        if cur_len > 0 && added_raw > 0 && (cur_vcap >= compact_cap || next_vcap > CHUNK_TARGET) {
            if let Some(max_chunk_bytes) = cur_vcap.checked_sub(CHUNK_HEAD.saturating_add(1)) {
                let slice = buf.get(buf_start..).unwrap_or(&[]);
                if let Some(after) = arity_slice_compressed_resident(slice, max_chunk_bytes) {
                    self.chunks_resident = self.chunks_resident.saturating_add(after);
                    self.buf_start = u16::try_from(buf_len).unwrap_or(u16::MAX);
                    self.virtual_cap = 0;
                    cur_len = 0;
                    cur_vcap = 0;
                }
            }
        }
        let added = arity_adds_bytes(cur_len, cur_vcap, add);
        let pre_row = self.granted_now().saturating_add(added);
        self.peak_grant = self.peak_grant.max(pre_row);
        let final_len = cur_len.saturating_add(add);
        let final_flushes = final_len >= CHUNK_TARGET;
        let post_vcap = staged_target_cap_bounded(cur_vcap, final_len, final_flushes, CHUNK_TARGET);
        self.virtual_cap = u16::try_from(post_vcap).unwrap_or(u16::MAX);
        pre_row
    }

    fn pre_stage_flush(&mut self, buf: &[u8]) -> bool {
        let buf_start = usize::from(self.buf_start);
        if buf_start == 0 {
            return true;
        }
        let slice = buf.get(buf_start..).unwrap_or(&[]);
        if !slice.is_empty() {
            let after = arity_slice_chunk_resident(slice);
            self.chunks_resident = self.chunks_resident.saturating_add(after);
        }
        self.buf_start = 0;
        self.virtual_cap = 0;
        self.peak_grant = self.peak_grant.max(self.granted_now());
        false
    }

    fn post_stage_flush_reuse(&mut self, after: usize) {
        self.chunks_resident = self.chunks_resident.saturating_add(after);
        self.buf_start = 0;
        self.virtual_cap = 0;
        self.peak_grant = self.peak_grant.max(self.granted_now());
    }

    fn finish(&mut self, buf: &[u8]) -> AritySummary {
        if !self.active {
            return AritySummary::default();
        }
        let buf_start = usize::from(self.buf_start);
        let slice = buf.get(buf_start..).unwrap_or(&[]);
        let mut compacted_empty = slice.is_empty();
        if !compacted_empty {
            let ends_raw = CHUNK_HEAD
                .saturating_add(slice.len())
                .saturating_sub(usize::from(self.virtual_cap));
            if ends_raw > 0 {
                let staged_granted = usize::from(self.virtual_cap);
                if let Some(max_chunk_bytes) =
                    staged_granted.checked_sub(CHUNK_HEAD.saturating_add(1))
                {
                    if let Some(after) = arity_slice_compressed_resident(slice, max_chunk_bytes) {
                        self.chunks_resident = self.chunks_resident.saturating_add(after);
                        self.virtual_cap = 0;
                        compacted_empty = true;
                    }
                }
            }
        }
        let granted_at_switch = self.granted_now();
        let rem_ends = if compacted_empty {
            0
        } else {
            CHUNK_HEAD
                .saturating_add(slice.len())
                .saturating_sub(usize::from(self.virtual_cap))
        };
        let end_grant = granted_at_switch.saturating_add(rem_ends);
        if !compacted_empty {
            let after = arity_slice_chunk_resident(slice);
            self.chunks_resident = self.chunks_resident.saturating_add(after);
        }
        let final_resident = VEC_HEAD.saturating_add(self.chunks_resident);
        self.peak_grant = self.peak_grant.max(end_grant).max(final_resident);
        AritySummary {
            final_resident,
            end_grant,
            granted_at_switch,
        }
    }
}

/// Compact stack-allocated pressure-compaction state (`~12 KiB`, zero heap) collected alongside
/// [`exact_packed_sized_inner`] for [`sized_for_retry`], evaluating all [`COMPACT_LEVELS`]
/// power-of-two staging caps without extra full-table passes.
struct RetryCompact {
    col_trackers: [[CompactTracker; COMPACT_LEVELS]; MAX_PASS_COLS],
    uncompacted_col_peak: [usize; MAX_PASS_COLS],
    arity_trackers: [ArityCompactTracker; COMPACT_LEVELS],
    uncompacted_arity_peak: usize,
    single_pass_peak: [usize; COMPACT_LEVELS],
    exact_pre_split_peak: [usize; COMPACT_LEVELS],
    opaque_single_pass_granted: [Option<usize>; COMPACT_LEVELS],
    cols_final: [usize; COMPACT_LEVELS],
    cols_end_grant: [usize; COMPACT_LEVELS],
    cols_at_switch: [usize; COMPACT_LEVELS],
    level_col_peak_sum: [usize; COMPACT_LEVELS],
    arity_final: [usize; COMPACT_LEVELS],
    arity_end_grant: [usize; COMPACT_LEVELS],
    arity_at_switch: [Option<usize>; COMPACT_LEVELS],
    arity_level_peak: [usize; COMPACT_LEVELS],
    uncompacted_col_peak_sum: usize,
    per_col_best_sum: usize,
    best_arity_peak: usize,
}

impl RetryCompact {
    const fn empty() -> Self {
        Self {
            col_trackers: [[CompactTracker::empty(); COMPACT_LEVELS]; MAX_PASS_COLS],
            uncompacted_col_peak: [0; MAX_PASS_COLS],
            arity_trackers: [ArityCompactTracker::empty(); COMPACT_LEVELS],
            uncompacted_arity_peak: 0,
            single_pass_peak: [0; COMPACT_LEVELS],
            exact_pre_split_peak: [0; COMPACT_LEVELS],
            opaque_single_pass_granted: [None; COMPACT_LEVELS],
            cols_final: [0; COMPACT_LEVELS],
            cols_end_grant: [0; COMPACT_LEVELS],
            cols_at_switch: [0; COMPACT_LEVELS],
            level_col_peak_sum: [0; COMPACT_LEVELS],
            arity_final: [0; COMPACT_LEVELS],
            arity_end_grant: [0; COMPACT_LEVELS],
            arity_at_switch: [None; COMPACT_LEVELS],
            arity_level_peak: [0; COMPACT_LEVELS],
            uncompacted_col_peak_sum: 0,
            per_col_best_sum: 0,
            best_arity_peak: 0,
        }
    }

    fn reset_group_trackers(&mut self) {
        self.col_trackers = [[CompactTracker::empty(); COMPACT_LEVELS]; MAX_PASS_COLS];
        self.uncompacted_col_peak = [0; MAX_PASS_COLS];
    }

    fn reset_arity_trackers(&mut self) {
        self.arity_trackers = [ArityCompactTracker::empty(); COMPACT_LEVELS];
        self.uncompacted_arity_peak = 0;
    }

    fn finish_col_trackers(&mut self, idx: usize, col: &ColumnStage) -> usize {
        let mut best = usize::MAX;
        if let Some(trs) = self.col_trackers.get_mut(idx) {
            for (((tr, cf), ce), lp) in trs
                .iter_mut()
                .zip(self.cols_final.iter_mut())
                .zip(self.cols_end_grant.iter_mut())
                .zip(self.level_col_peak_sum.iter_mut())
            {
                let s = tr.finish(&col.st_buf, &col.val_buf);
                *cf = cf.saturating_add(s.final_resident);
                *ce = ce.saturating_add(s.end_grant);
                *lp = lp.saturating_add(tr.peak_grant);
                best = best.min(tr.peak_grant);
            }
        }
        best
    }

    fn record_col_best(&mut self, idx: usize, compact_best: usize, uncompacted: &ColumnSummary) {
        let base = self
            .uncompacted_col_peak
            .get(idx)
            .copied()
            .unwrap_or(0)
            .max(uncompacted.end_grant)
            .max(uncompacted.final_resident);
        self.uncompacted_col_peak_sum = self.uncompacted_col_peak_sum.saturating_add(base);
        self.per_col_best_sum = self.per_col_best_sum.saturating_add(base.min(compact_best));
    }

    fn finish_col_at_switch(&mut self, idx: usize) {
        if let Some(trs) = self.col_trackers.get(idx) {
            for ((tr, cs), lp) in trs
                .iter()
                .zip(self.cols_at_switch.iter_mut())
                .zip(self.level_col_peak_sum.iter_mut())
            {
                *cs = cs.saturating_add(tr.granted_now());
                *lp = lp.saturating_add(tr.peak_grant);
            }
        }
        let base = self.uncompacted_col_peak.get(idx).copied().unwrap_or(0);
        self.uncompacted_col_peak_sum = self.uncompacted_col_peak_sum.saturating_add(base);
    }

    fn finish_arity_trackers(&mut self, arities: &ArityStage) -> usize {
        let mut best = usize::MAX;
        for ((((tr, af), ae), asw), lp) in self
            .arity_trackers
            .iter_mut()
            .zip(self.arity_final.iter_mut())
            .zip(self.arity_end_grant.iter_mut())
            .zip(self.arity_at_switch.iter_mut())
            .zip(self.arity_level_peak.iter_mut())
        {
            let s = tr.finish(&arities.staging.buf);
            *af = s.final_resident;
            *ae = s.end_grant;
            *asw = Some(s.granted_at_switch);
            *lp = tr.peak_grant;
            best = best.min(tr.peak_grant);
        }
        best
    }

    fn record_arity_best(&mut self, compact_best: usize, uncompacted: &AritySummary) {
        let base = self
            .uncompacted_arity_peak
            .max(uncompacted.end_grant)
            .max(uncompacted.final_resident);
        self.uncompacted_arity_peak = base;
        self.best_arity_peak = base.min(compact_best);
    }

    fn finish_arity_at_switch(&mut self) {
        for ((tr, asw), lp) in self
            .arity_trackers
            .iter()
            .zip(self.arity_at_switch.iter_mut())
            .zip(self.arity_level_peak.iter_mut())
        {
            *asw = Some(tr.granted_now());
            *lp = tr.peak_grant;
        }
    }

    fn record_uncompacted_col_pre(&mut self, idx: usize, pre: usize) {
        if let Some(slot) = self.uncompacted_col_peak.get_mut(idx) {
            *slot = (*slot).max(pre);
        }
    }

    fn clear_col_slot(&mut self, idx: usize) {
        if let Some(trs) = self.col_trackers.get_mut(idx) {
            *trs = [CompactTracker::empty(); COMPACT_LEVELS];
        }
        if let Some(slot) = self.uncompacted_col_peak.get_mut(idx) {
            *slot = 0;
        }
    }
}

/// Active column stages for one sizing pass: stores `0` or `1` column inline (`0 B` heap container)
/// so a single near-`PAGE_SIZE` column stays strictly `<= PAGE_SIZE`, allocating an exact-fit
/// `Vec<ColumnStage>` only when `>= 2` columns share the pass.
#[derive(Default)]
enum ActiveCols {
    #[default]
    Empty,
    One(ColumnStage),
    Many(Vec<ColumnStage>),
}

impl ActiveCols {
    fn container_bytes(len: usize) -> usize {
        if len <= 1 {
            0
        } else {
            len.saturating_mul(std::mem::size_of::<ColumnStage>())
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(v) => v.len(),
        }
    }

    fn as_slice(&self) -> &[ColumnStage] {
        match self {
            Self::Empty => &[],
            Self::One(c) => std::slice::from_ref(c),
            Self::Many(v) => v.as_slice(),
        }
    }

    fn as_mut_slice(&mut self) -> &mut [ColumnStage] {
        match self {
            Self::Empty => &mut [],
            Self::One(c) => std::slice::from_mut(c),
            Self::Many(v) => v.as_mut_slice(),
        }
    }

    fn get(&self, idx: usize) -> Option<&ColumnStage> {
        self.as_slice().get(idx)
    }

    fn get_mut(&mut self, idx: usize) -> Option<&mut ColumnStage> {
        self.as_mut_slice().get_mut(idx)
    }

    fn push(&mut self, col: ColumnStage) {
        match std::mem::take(self) {
            Self::Empty => *self = Self::One(col),
            Self::One(first) => {
                *self = Self::Many(vec![first, col]);
            }
            Self::Many(mut v) => {
                v.reserve_exact(1);
                v.push(col);
                *self = Self::Many(v);
            }
        }
    }

    fn pop(&mut self) -> Option<ColumnStage> {
        match self {
            Self::Empty => None,
            Self::One(_) => match std::mem::take(self) {
                Self::One(c) => Some(c),
                _ => None,
            },
            Self::Many(v) => {
                let popped = v.pop()?;
                if v.len() == 1 {
                    if let Some(first) = v.pop() {
                        *self = Self::One(first);
                    }
                } else if v.is_empty() {
                    *self = Self::Empty;
                }
                Some(popped)
            }
        }
    }

    fn shrink_to_fit(&mut self) {
        if let Self::Many(v) = self {
            if v.capacity() > v.len() {
                v.shrink_to_fit();
            }
        }
    }

    fn for_each_consume(self, mut f: impl FnMut(ColumnStage)) {
        match self {
            Self::Empty => {}
            Self::One(c) => f(c),
            Self::Many(v) => {
                for c in v {
                    f(c);
                }
            }
        }
    }

    #[cfg(test)]
    fn live_heap_bytes(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(c) => c.buf_bytes(),
            Self::Many(v) => v
                .capacity()
                .saturating_mul(std::mem::size_of::<ColumnStage>())
                .saturating_add(
                    v.iter()
                        .fold(0usize, |acc, c| acc.saturating_add(c.buf_bytes())),
                ),
        }
    }
}

/// One column-group sizing pass bounding total active column staging + container heap to `PAGE_SIZE`.
struct PassGroup {
    group_start: usize,
    active: ActiveCols,
    /// Once set, columns `>= end` are excluded from this pass.
    capped_end: Option<usize>,
    /// Sum of `st_buf.capacity() + val_buf.capacity()` across `active`.
    active_bufs: usize,
    /// Sum of `col.granted_now()` across `active` (maintained during multi-pass streaming).
    active_granted: usize,
    /// True if `pop_last()` evicted a column on or after the pass's bucket-recording window start.
    popped_in_window: bool,
}

impl PassGroup {
    fn new(group_start: usize) -> Self {
        Self::new_capped(group_start, None)
    }

    fn new_capped(group_start: usize, capped_end: Option<usize>) -> Self {
        Self {
            group_start,
            active: ActiveCols::Empty,
            capped_end,
            active_bufs: 0,
            active_granted: 0,
            popped_in_window: false,
        }
    }

    fn heap_bytes(&self) -> usize {
        ActiveCols::container_bytes(self.active.len()).saturating_add(self.active_bufs)
    }

    fn sync_active_granted(&mut self) {
        self.active_granted = self
            .active
            .as_slice()
            .iter()
            .fold(0usize, |acc, c| acc.saturating_add(c.granted_now()));
    }

    fn shrink_bufs_to_len(&mut self) {
        let mut total = 0usize;
        for col in self.active.as_mut_slice() {
            let st_len = col.st_buf.len();
            let val_len = col.val_buf.len();
            set_vec_cap(&mut col.st_buf, st_len);
            set_vec_cap(&mut col.val_buf, val_len);
            total = total.saturating_add(col.buf_bytes());
        }
        self.active_bufs = total;
    }

    #[cfg(test)]
    fn live_heap_bytes(&self) -> usize {
        self.active.live_heap_bytes()
    }

    fn pop_last(&mut self, in_window: bool) -> Option<usize> {
        let dropped = self.active.pop()?;
        let bufs = dropped.buf_bytes();
        self.active_bufs = self.active_bufs.saturating_sub(bufs);
        self.active_granted = self.active_granted.saturating_sub(dropped.granted_now());
        self.capped_end = Some(self.group_start.saturating_add(self.active.len()));
        if in_window {
            self.popped_in_window = true;
        }
        Some(bufs)
    }

    fn push_existing_budgeted(
        &mut self,
        idx: usize,
        field: (Option<u64>, usize, &[u8]),
        cfg: (usize, usize, bool, usize),
        mut retry: Option<&mut RetryCompact>,
    ) -> (usize, usize, [usize; COMPACT_LEVELS]) {
        let (st, st_len, val) = field;
        let (other_live, min_len, in_window, compact_cap) = cfg;
        let zero_pre = [0usize; COMPACT_LEVELS];
        let (mut cur_bufs, min_post_bufs) = match self.active.get(idx) {
            Some(col) => {
                let next = col
                    .st_buf
                    .len()
                    .saturating_add(st_len)
                    .saturating_add(col.val_buf.len())
                    .saturating_add(val.len());
                (col.buf_bytes(), if next >= CHUNK_TARGET { 0 } else { next })
            }
            None => return (0, 0, zero_pre),
        };
        if self.active.len() > 1 {
            let used_without_cur = other_live
                .saturating_add(ActiveCols::container_bytes(self.active.len()))
                .saturating_add(self.active_bufs.saturating_sub(cur_bufs));
            if used_without_cur.saturating_add(min_post_bufs) > PAGE_SIZE {
                self.shrink_bufs_to_len();
                cur_bufs = self.active.get(idx).map_or(0, ColumnStage::buf_bytes);
            }
        }
        while self.active.len() > min_len {
            let used_without_cur = other_live
                .saturating_add(ActiveCols::container_bytes(self.active.len()))
                .saturating_add(self.active_bufs.saturating_sub(cur_bufs));
            if used_without_cur.saturating_add(min_post_bufs) <= PAGE_SIZE {
                break;
            }
            if self.pop_last(in_window).is_none() {
                return (0, 0, zero_pre);
            }
            if let Some(r) = retry.as_deref_mut() {
                r.clear_col_slot(self.active.len());
            }
            if idx >= self.active.len() {
                return (0, 0, zero_pre);
            }
        }
        let used_elsewhere = other_live
            .saturating_add(ActiveCols::container_bytes(self.active.len()))
            .saturating_add(self.active_bufs.saturating_sub(cur_bufs));
        let buf_budget = PAGE_SIZE.saturating_sub(used_elsewhere);
        if let Some(col) = self.active.get_mut(idx) {
            let before_granted = col.granted_now();
            self.active_bufs = self.active_bufs.saturating_sub(cur_bufs);
            let trackers = retry
                .as_deref_mut()
                .and_then(|r| r.col_trackers.get_mut(idx));
            let (added, _, compact_saved, tracker_pre) =
                col.push_field_with_compact((st, st_len, val), buf_budget, compact_cap, trackers);
            if let Some(r) = retry {
                r.record_uncompacted_col_pre(idx, before_granted.saturating_add(added));
            }
            self.active_bufs = self.active_bufs.saturating_add(col.buf_bytes());
            self.active_granted = self
                .active_granted
                .saturating_sub(before_granted)
                .saturating_add(col.granted_now());
            (added, compact_saved, tracker_pre)
        } else {
            (0, 0, zero_pre)
        }
    }

    /// Pushes one canonical row's columns in `[group_start..)` while keeping
    /// `other_live + heap_bytes() <= PAGE_SIZE` (preserving at least `1` column when
    /// `!allow_empty` so every deferred pass strictly advances `group_start`), returning this
    /// group's exact pre-flush grant on `row_idx` when no column was popped during this row.
    fn push_row_budgeted(
        &mut self,
        row_idx: usize,
        row: &[u8],
        k: usize,
        cfg: (usize, bool, bool, usize),
        mut retry: Option<&mut RetryCompact>,
    ) -> (usize, [usize; COMPACT_LEVELS]) {
        let (other_live, allow_empty, in_window, compact_cap) = cfg;
        let before_granted = self.active_granted;
        let mut row_added = 0usize;
        let mut row_compact_saved = 0usize;
        let mut group_tracker_pre = [0usize; COMPACT_LEVELS];
        let min_len = if allow_empty { 0 } else { 1 };
        for_each_canonical_field(row, |c, st, st_len, val| {
            if c < self.group_start {
                return;
            }
            if let Some(end) = self.capped_end {
                if c >= end {
                    return;
                }
            }
            let idx = c.saturating_sub(self.group_start);
            if idx < self.active.len() {
                let (added, saved, tracker_pre) = self.push_existing_budgeted(
                    idx,
                    (Some(st), st_len, val),
                    (other_live, min_len, in_window, compact_cap),
                    retry.as_deref_mut(),
                );
                row_added = row_added.saturating_add(added);
                row_compact_saved = row_compact_saved.saturating_add(saved);
                for (dst, &src) in group_tracker_pre.iter_mut().zip(tracker_pre.iter()) {
                    *dst = dst.saturating_add(src);
                }
            } else if idx == self.active.len() {
                let next = row_idx.saturating_add(st_len).saturating_add(val.len());
                let min_post_bufs = if next >= CHUNK_TARGET { 0 } else { next };
                let new_len = self.active.len().saturating_add(1);
                let mut used_elsewhere = other_live
                    .saturating_add(ActiveCols::container_bytes(new_len))
                    .saturating_add(self.active_bufs);
                if used_elsewhere.saturating_add(min_post_bufs) > PAGE_SIZE && self.active.len() > 0
                {
                    self.shrink_bufs_to_len();
                    used_elsewhere = other_live
                        .saturating_add(ActiveCols::container_bytes(new_len))
                        .saturating_add(self.active_bufs);
                }
                if used_elsewhere.saturating_add(min_post_bufs) > PAGE_SIZE
                    && self.active.len() >= min_len
                {
                    self.capped_end = Some(c);
                    return;
                }
                let buf_budget = PAGE_SIZE.saturating_sub(used_elsewhere);
                let (col, added, _, flushed_after) =
                    ColumnStage::new_with_row_observed(row_idx, st, st_len, val, buf_budget);
                self.active_bufs = self.active_bufs.saturating_add(col.buf_bytes());
                self.active_granted = self.active_granted.saturating_add(col.granted_now());
                self.active.push(col);
                row_added = row_added.saturating_add(added);
                if let Some(r) = retry.as_deref_mut() {
                    r.record_uncompacted_col_pre(idx, added);
                    if let Some(trs) = r.col_trackers.get_mut(idx) {
                        for (tr, dst) in trs.iter_mut().zip(group_tracker_pre.iter_mut()) {
                            let pre = tr.init_with_row(row_idx, st_len, val.len(), flushed_after);
                            *dst = dst.saturating_add(pre);
                        }
                    }
                }
            }
        });

        let mut idx = k.saturating_sub(self.group_start);
        while idx < self.active.len() {
            let (added, saved, tracker_pre) = self.push_existing_budgeted(
                idx,
                (None, 1, &[]),
                (other_live, min_len, in_window, compact_cap),
                retry.as_deref_mut(),
            );
            row_added = row_added.saturating_add(added);
            row_compact_saved = row_compact_saved.saturating_add(saved);
            for (dst, &src) in group_tracker_pre.iter_mut().zip(tracker_pre.iter()) {
                *dst = dst.saturating_add(src);
            }
            idx = idx.saturating_add(1);
        }
        self.active.shrink_to_fit();
        (
            before_granted
                .saturating_sub(row_compact_saved)
                .saturating_add(row_added),
            group_tracker_pre,
        )
    }
}

/// Snapshot recorded when Pass 0 switches from multi-pass columnar to opaque mid-stream.
struct OpaqueSwitch {
    split_row: usize,
    switch_row: usize,
    max_width: usize,
    finished_cols_count: usize,
    finished_cols_granted: usize,
    /// `None` when arities must be replayed over `0..switch_row` (deferred or Pass 0 buckets discarded).
    arity_at_switch: Option<usize>,
    has_var_arity: bool,
    pass0_group_clean: bool,
    exact_pre_split_peak: usize,
    opaque_equiv_at_switch: usize,
}

enum ExactSizePayload {
    Columnar {
        group: PassGroup,
        max_width: usize,
        uniform_arity: Option<usize>,
        arities: ArityStage,
        arities_deferred: bool,
        arities_contributed_to_pass: bool,
        opaque_equiv: usize,
        payload_granted: usize,
        single_pass: bool,
        split_row: Option<usize>,
        exact_pre_split_peak: usize,
    },
    Opaque {
        bytes: usize,
        single_pass_granted: Option<usize>,
        multipass_switch: Option<OpaqueSwitch>,
    },
}

struct ExactPass0 {
    keys: KeySizer,
    live_granted: usize,
    peak_single_pass: usize,
    payload: ExactSizePayload,
}

impl Default for ExactPass0 {
    fn default() -> Self {
        Self {
            keys: KeySizer::default(),
            live_granted: 0,
            peak_single_pass: 0,
            payload: ExactSizePayload::Columnar {
                group: PassGroup::new(0),
                max_width: 0,
                uniform_arity: None,
                arities: ArityStage::default(),
                arities_deferred: false,
                arities_contributed_to_pass: false,
                opaque_equiv: 0,
                payload_granted: 0,
                single_pass: true,
                split_row: None,
                exact_pre_split_peak: 0,
            },
        }
    }
}

impl ExactPass0 {
    #[cfg(test)]
    fn live_heap_bytes(&self) -> usize {
        let base = self.keys.live_heap_bytes();
        match &self.payload {
            ExactSizePayload::Opaque { .. } => base,
            ExactSizePayload::Columnar { group, arities, .. } => base
                .saturating_add(group.live_heap_bytes())
                .saturating_add(arities.live_bytes()),
        }
    }

    fn push(
        &mut self,
        key: &[u8],
        row: &[u8],
        peaks: &mut MultiPassPeaks,
        mut retry: Option<&mut RetryCompact>,
    ) {
        let n = self.keys.n;
        let key_bytes = self.keys.entry_bytes(key);
        let keys_min = self.keys.min_live_after(key);
        let keys_live = self.keys.live_after(key);
        let keys_after = self.keys.granted_bytes().saturating_add(key_bytes);
        let row_opaque = leb_len(row.len()).saturating_add(row.len());
        let mut switch_to_opaque: Option<ExactSizePayload> = None;

        match &mut self.payload {
            ExactSizePayload::Opaque {
                bytes,
                single_pass_granted,
                ..
            } => {
                *bytes = bytes.saturating_add(row_opaque);
                if let Some(g) = single_pass_granted {
                    *g = g.saturating_add(key_bytes).saturating_add(row_opaque);
                    self.peak_single_pass = self.peak_single_pass.max(*g);
                }
                if let Some(r) = retry.as_deref_mut() {
                    for (slot, pk) in r
                        .opaque_single_pass_granted
                        .iter_mut()
                        .zip(r.single_pass_peak.iter_mut())
                    {
                        if let Some(g) = slot {
                            *g = g.saturating_add(key_bytes).saturating_add(row_opaque);
                            *pk = (*pk).max(*g);
                        }
                    }
                }
            }
            ExactSizePayload::Columnar {
                group,
                max_width,
                uniform_arity,
                arities,
                arities_deferred,
                arities_contributed_to_pass,
                opaque_equiv,
                payload_granted,
                single_pass,
                split_row,
                exact_pre_split_peak,
            } => match validate_canonical_record(row) {
                Some(k) => {
                    *max_width = (*max_width).max(k);
                    *opaque_equiv = opaque_equiv.saturating_add(row_opaque);

                    let arity_add_bytes = if n > 0 {
                        match *uniform_arity {
                            Some(u) if u != k => {
                                Some(n.saturating_mul(leb_len(u)).saturating_add(leb_len(k)))
                            }
                            Some(_) => None,
                            None => Some(leb_len(k)),
                        }
                    } else {
                        None
                    };

                    let arity_min_post = match arity_add_bytes {
                        Some(add) => {
                            let next = arities.staging.staged_len.saturating_add(add);
                            if next >= CHUNK_TARGET {
                                0
                            } else {
                                next
                            }
                        }
                        None => arities.staging.staged_len,
                    };

                    if !*arities_deferred && keys_min.saturating_add(arity_min_post) > PAGE_SIZE {
                        if *single_pass {
                            *single_pass = false;
                            *exact_pre_split_peak = self.peak_single_pass;
                            *split_row = Some(n);
                            group.sync_active_granted();
                            if let Some(r) = retry.as_deref_mut() {
                                r.exact_pre_split_peak = r.single_pass_peak;
                            }
                        }
                        *arities = ArityStage::default();
                        *arities_deferred = true;
                        if let Some(r) = retry.as_deref_mut() {
                            r.reset_arity_trackers();
                        }
                    }

                    let mut single_pass_col_limit = CHUNK_TARGET;
                    if *single_pass {
                        let arity_post_cap = match arity_add_bytes {
                            Some(add) => {
                                let next = arities.staging.staged_len.saturating_add(add);
                                if next >= CHUNK_TARGET {
                                    0
                                } else {
                                    staged_target_cap_bounded(
                                        arities.live_bytes(),
                                        next,
                                        false,
                                        PAGE_SIZE.saturating_sub(keys_live),
                                    )
                                }
                            }
                            None => arities.live_bytes(),
                        };
                        let new_width = group.active.len().max(k);
                        single_pass_col_limit = if new_width <= 1 {
                            PAGE_SIZE
                                .saturating_sub(keys_live.saturating_add(arity_post_cap))
                                .min(CHUNK_TARGET)
                        } else {
                            CHUNK_TARGET
                        };
                        let mut projected_cols = ActiveCols::container_bytes(new_width);
                        for_each_canonical_field(row, |c, _st, st_len, val| {
                            let cap = match group.active.get(c) {
                                Some(col) => {
                                    col.post_flush_cap(st_len, val.len(), single_pass_col_limit)
                                }
                                None => ColumnStage::post_flush_cap_new(
                                    n,
                                    st_len,
                                    val.len(),
                                    single_pass_col_limit,
                                ),
                            };
                            projected_cols = projected_cols.saturating_add(cap);
                        });
                        for col in group.active.as_slice().get(k..).unwrap_or(&[]) {
                            projected_cols = projected_cols.saturating_add(col.post_flush_cap(
                                1,
                                0,
                                single_pass_col_limit,
                            ));
                        }
                        let total_projected = keys_live
                            .saturating_add(arity_post_cap)
                            .saturating_add(projected_cols);
                        if total_projected > PAGE_SIZE {
                            *single_pass = false;
                            *exact_pre_split_peak = self.peak_single_pass;
                            *split_row = Some(n);
                            group.sync_active_granted();
                            if let Some(r) = retry.as_deref_mut() {
                                r.exact_pre_split_peak = r.single_pass_peak;
                            }
                        }
                    }

                    if *single_pass {
                        let had = group.active.len();
                        let mut row_payload_add = 0usize;
                        let mut row_saved = 0usize;
                        let mut cols_tracker_pre = [0usize; COMPACT_LEVELS];
                        for_each_canonical_field(row, |c, st, st_len, val| {
                            let (added, saved) = if let Some(col) = group.active.get_mut(c) {
                                let before_bufs = col.buf_bytes();
                                let before_granted = col.granted_now();
                                let trackers =
                                    retry.as_deref_mut().and_then(|r| r.col_trackers.get_mut(c));
                                let (added, saved, _, tracker_pre) = col.push_field_with_compact(
                                    (Some(st), st_len, val),
                                    single_pass_col_limit,
                                    CHUNK_TARGET,
                                    trackers,
                                );
                                if let Some(r) = retry.as_deref_mut() {
                                    r.record_uncompacted_col_pre(
                                        c,
                                        before_granted.saturating_add(added),
                                    );
                                    for (dst, &src) in
                                        cols_tracker_pre.iter_mut().zip(tracker_pre.iter())
                                    {
                                        *dst = dst.saturating_add(src);
                                    }
                                }
                                group.active_bufs = group
                                    .active_bufs
                                    .saturating_sub(before_bufs)
                                    .saturating_add(col.buf_bytes());
                                (added, saved)
                            } else {
                                let (col, added, saved, flushed_after) =
                                    ColumnStage::new_with_row_observed(
                                        n,
                                        st,
                                        st_len,
                                        val,
                                        single_pass_col_limit,
                                    );
                                group.active_bufs =
                                    group.active_bufs.saturating_add(col.buf_bytes());
                                group.active.push(col);
                                if let Some(r) = retry.as_deref_mut() {
                                    r.record_uncompacted_col_pre(c, added);
                                    if let Some(trs) = r.col_trackers.get_mut(c) {
                                        for (tr, dst) in
                                            trs.iter_mut().zip(cols_tracker_pre.iter_mut())
                                        {
                                            let pre = tr.init_with_row(
                                                n,
                                                st_len,
                                                val.len(),
                                                flushed_after,
                                            );
                                            *dst = dst.saturating_add(pre);
                                        }
                                    }
                                }
                                (added, saved)
                            };
                            row_payload_add = row_payload_add.saturating_add(added);
                            row_saved = row_saved.saturating_add(saved);
                        });
                        for (offset, col) in group
                            .active
                            .as_mut_slice()
                            .get_mut(k..had)
                            .unwrap_or(&mut [])
                            .iter_mut()
                            .enumerate()
                        {
                            let c = k.saturating_add(offset);
                            let before_bufs = col.buf_bytes();
                            let before_granted = col.granted_now();
                            let trackers =
                                retry.as_deref_mut().and_then(|r| r.col_trackers.get_mut(c));
                            let (added, saved, _, tracker_pre) = col.push_field_with_compact(
                                (None, 1, &[]),
                                single_pass_col_limit,
                                CHUNK_TARGET,
                                trackers,
                            );
                            if let Some(r) = retry.as_deref_mut() {
                                r.record_uncompacted_col_pre(
                                    c,
                                    before_granted.saturating_add(added),
                                );
                                for (dst, &src) in
                                    cols_tracker_pre.iter_mut().zip(tracker_pre.iter())
                                {
                                    *dst = dst.saturating_add(src);
                                }
                            }
                            group.active_bufs = group
                                .active_bufs
                                .saturating_sub(before_bufs)
                                .saturating_add(col.buf_bytes());
                            row_payload_add = row_payload_add.saturating_add(added);
                            row_saved = row_saved.saturating_add(saved);
                        }
                        let arity_budget =
                            PAGE_SIZE.saturating_sub(keys_live.saturating_add(group.heap_bytes()));
                        let arity_before = arities.granted_before_row();
                        let (arity_add, arity_saved, arity_tracker_pre) = if n == 0 {
                            *uniform_arity = Some(k);
                            (0, 0, [0usize; COMPACT_LEVELS])
                        } else {
                            match *uniform_arity {
                                Some(u) if u != k => {
                                    *uniform_arity = None;
                                    let trackers =
                                        retry.as_deref_mut().map(|r| &mut r.arity_trackers);
                                    arities.push_backfill_and_value_with_compact(
                                        u,
                                        n,
                                        k,
                                        arity_budget,
                                        trackers,
                                    )
                                }
                                Some(_) => (0, 0, [0usize; COMPACT_LEVELS]),
                                None => {
                                    let trackers =
                                        retry.as_deref_mut().map(|r| &mut r.arity_trackers);
                                    let (add, saved, _, pre) = arities.push_value_with_compact(
                                        k,
                                        arity_budget,
                                        CHUNK_TARGET,
                                        trackers,
                                    );
                                    (add, saved, pre)
                                }
                            }
                        };
                        if let Some(r) = retry.as_deref_mut() {
                            r.uncompacted_arity_peak = r
                                .uncompacted_arity_peak
                                .max(arity_before.saturating_add(arity_add));
                            for ((pk, &cp), &ap) in r
                                .single_pass_peak
                                .iter_mut()
                                .zip(cols_tracker_pre.iter())
                                .zip(arity_tracker_pre.iter())
                            {
                                let row_total = keys_after.saturating_add(cp).saturating_add(ap);
                                *pk = (*pk).max(row_total);
                            }
                        }
                        row_payload_add = row_payload_add.saturating_add(arity_add);
                        row_saved = row_saved.saturating_add(arity_saved);
                        let row_add = key_bytes.saturating_add(row_payload_add);
                        self.peak_single_pass = self
                            .peak_single_pass
                            .max(self.live_granted.saturating_add(row_add));
                        self.live_granted = self
                            .live_granted
                            .saturating_add(row_add)
                            .saturating_sub(row_saved);
                        *payload_granted = payload_granted
                            .saturating_add(row_payload_add)
                            .saturating_sub(row_saved);
                    } else {
                        let split = split_row.unwrap_or(n);
                        let arity_before = if *arities_deferred {
                            0
                        } else {
                            arities.granted_before_row()
                        };
                        let arity_key_reserve =
                            if keys_live.saturating_add(arity_min_post) <= PAGE_SIZE {
                                keys_live
                            } else {
                                keys_min
                            };
                        let arity_budget = PAGE_SIZE.saturating_sub(arity_key_reserve);
                        let (arity_add, arity_tracker_pre) = if n == 0 {
                            *uniform_arity = Some(k);
                            (0, [0usize; COMPACT_LEVELS])
                        } else {
                            match *uniform_arity {
                                Some(u) if u != k => {
                                    *uniform_arity = None;
                                    if *arities_deferred {
                                        (0, [0usize; COMPACT_LEVELS])
                                    } else {
                                        let trackers =
                                            retry.as_deref_mut().map(|r| &mut r.arity_trackers);
                                        let (add, _, pre) = arities
                                            .push_backfill_and_value_with_compact(
                                                u,
                                                n,
                                                k,
                                                arity_budget,
                                                trackers,
                                            );
                                        (add, pre)
                                    }
                                }
                                Some(_) => (0, [0usize; COMPACT_LEVELS]),
                                None => {
                                    if *arities_deferred {
                                        (0, [0usize; COMPACT_LEVELS])
                                    } else {
                                        let trackers =
                                            retry.as_deref_mut().map(|r| &mut r.arity_trackers);
                                        let (add, _, _, pre) = arities.push_value_with_compact(
                                            k,
                                            arity_budget,
                                            CHUNK_TARGET,
                                            trackers,
                                        );
                                        (add, pre)
                                    }
                                }
                            }
                        };
                        let arity_pre = if *arities_deferred {
                            0
                        } else {
                            arity_before.saturating_add(arity_add)
                        };
                        if let Some(r) = retry.as_deref_mut() {
                            if !*arities_deferred {
                                r.uncompacted_arity_peak = r.uncompacted_arity_peak.max(arity_pre);
                            }
                        }
                        if arity_pre > 0 {
                            *arities_contributed_to_pass = true;
                        }
                        let other_live = keys_live.saturating_add(arities.live_bytes());
                        let (group_pre, _) = group.push_row_budgeted(
                            n,
                            row,
                            k,
                            (other_live, true, true, CHUNK_TARGET),
                            retry.as_deref_mut(),
                        );
                        let rel = n.saturating_sub(split);
                        peaks.record_pass0(rel, keys_after, arity_pre.saturating_add(group_pre));
                        let _ = arity_tracker_pre;
                    }
                }
                None => {
                    let target = opaque_equiv.saturating_add(row_opaque);
                    if *single_pass {
                        let extra = target.saturating_sub(*payload_granted);
                        let row_add = key_bytes.saturating_add(extra);
                        self.peak_single_pass = self
                            .peak_single_pass
                            .max(self.live_granted.saturating_add(row_add));
                        self.live_granted = self.live_granted.saturating_add(row_add);
                        if let Some(r) = retry.as_deref_mut() {
                            let active_len = group.active.len();
                            for lvl in 0..COMPACT_LEVELS {
                                let mut payload_g = r
                                    .arity_trackers
                                    .get(lvl)
                                    .map_or(0, ArityCompactTracker::granted_now);
                                for idx in 0..active_len {
                                    if let Some(tr) =
                                        r.col_trackers.get(idx).and_then(|arr| arr.get(lvl))
                                    {
                                        payload_g = payload_g.saturating_add(tr.granted_now());
                                    }
                                }
                                let at_switch = keys_after.saturating_add(payload_g.max(target));
                                if let Some(pk) = r.single_pass_peak.get_mut(lvl) {
                                    *pk = (*pk).max(at_switch);
                                }
                                if let Some(slot) = r.opaque_single_pass_granted.get_mut(lvl) {
                                    *slot = Some(at_switch);
                                }
                            }
                        }
                        switch_to_opaque = Some(ExactSizePayload::Opaque {
                            bytes: target,
                            single_pass_granted: Some(self.live_granted),
                            multipass_switch: None,
                        });
                    } else {
                        let pass0_dirty = group.popped_in_window
                            || (*arities_deferred && *arities_contributed_to_pass);
                        let has_var_arity = *arities_deferred || arities.active;
                        let active = std::mem::take(&mut group.active);
                        let (finished_cols_count, finished_cols_granted) = if pass0_dirty {
                            (0, 0)
                        } else {
                            let count = active.len();
                            let mut granted = 0usize;
                            let mut idx = 0usize;
                            active.for_each_consume(|col| {
                                granted = granted.saturating_add(col.finish_at_switch());
                                if let Some(r) = retry.as_deref_mut() {
                                    r.finish_col_at_switch(idx);
                                }
                                idx = idx.saturating_add(1);
                            });
                            (count, granted)
                        };
                        let arity_at_switch = if *arities_deferred || (pass0_dirty && has_var_arity)
                        {
                            None
                        } else {
                            if let Some(r) = retry {
                                r.finish_arity_at_switch();
                            }
                            Some(arities.granted_before_row())
                        };
                        let switch = OpaqueSwitch {
                            split_row: split_row.unwrap_or(n),
                            switch_row: n,
                            max_width: *max_width,
                            finished_cols_count,
                            finished_cols_granted,
                            arity_at_switch,
                            has_var_arity,
                            pass0_group_clean: !pass0_dirty,
                            exact_pre_split_peak: *exact_pre_split_peak,
                            opaque_equiv_at_switch: target,
                        };
                        switch_to_opaque = Some(ExactSizePayload::Opaque {
                            bytes: target,
                            single_pass_granted: None,
                            multipass_switch: Some(switch),
                        });
                    }
                }
            },
        }
        if let Some(next_payload) = switch_to_opaque {
            self.payload = next_payload;
        }
        let payload_live = match &self.payload {
            ExactSizePayload::Opaque { .. } => 0,
            ExactSizePayload::Columnar { group, arities, .. } => {
                group.heap_bytes().saturating_add(arities.live_bytes())
            }
        };
        self.keys
            .advance(key, PAGE_SIZE.saturating_sub(payload_live));
    }
}

/// Row projection from `[start, end)` through `frames` into `PEAK_BUCKETS` bins of width
/// `2^shift`. `[active_start, active_end)` bounds every row that survives `frames`.
#[derive(Clone, Copy)]
struct PeakWindow<'a> {
    start: usize,
    end: usize,
    active_start: usize,
    active_end: usize,
    shift: u32,
    frames: &'a [CompactFrame],
}

impl<'a> PeakWindow<'a> {
    fn contiguous(start: usize, end: usize, shift: u32) -> Self {
        Self {
            start,
            end,
            active_start: start,
            active_end: end,
            shift,
            frames: &[],
        }
    }

    fn compacted(start: usize, end: usize, shift: u32, frames: &'a [CompactFrame]) -> Self {
        let (active_start, active_end) = active_row_bounds(start, end, frames);
        Self {
            start,
            end,
            active_start,
            active_end,
            shift,
            frames,
        }
    }

    fn in_span(&self, row_idx: usize) -> bool {
        row_idx >= self.active_start && row_idx < self.active_end
    }

    fn record(&self, buckets: &mut PeakBuckets, row_idx: usize, val: usize) {
        if !self.in_span(row_idx) {
            return;
        }
        let mut pos = row_idx.saturating_sub(self.start);
        for frame in self.frames {
            let bin = pos.checked_shr(frame.shift).unwrap_or(0);
            if !frame.active.contains(bin) {
                return;
            }
            let step = 1usize.checked_shl(frame.shift).unwrap_or(usize::MAX);
            let off = pos & step.saturating_sub(1);
            pos = frame.active.rank(bin).checked_shl(frame.shift).unwrap_or(0) | off;
        }
        buckets.record_fixed(pos, self.shift, val);
    }
}

fn active_row_bounds(
    initial_start: usize,
    initial_end: usize,
    frames: &[CompactFrame],
) -> (usize, usize) {
    let Some(last) = frames.last() else {
        return (initial_start, initial_end);
    };
    let (Some(lo_bin), Some(hi_bin)) = (last.active.lowest_bin(), last.active.highest_bin()) else {
        return (initial_start, initial_start);
    };
    let step = 1usize.checked_shl(last.shift).unwrap_or(usize::MAX);
    let low_mask = step.saturating_sub(1);
    let mut min_pos = lo_bin.saturating_mul(step);
    let mut max_pos = hi_bin.saturating_mul(step) | low_mask;

    for frame in frames.iter().rev().skip(1) {
        let f_step = 1usize.checked_shl(frame.shift).unwrap_or(usize::MAX);
        let f_mask = f_step.saturating_sub(1);

        let min_rank = min_pos.checked_shr(frame.shift).unwrap_or(0);
        let min_off = min_pos & f_mask;
        let min_b = frame.active.select(min_rank).unwrap_or(0);
        min_pos = min_b.saturating_mul(f_step) | min_off;

        let max_rank = max_pos.checked_shr(frame.shift).unwrap_or(0);
        let max_off = max_pos & f_mask;
        let max_b = frame
            .active
            .select(max_rank)
            .or_else(|| frame.active.highest_bin())
            .unwrap_or(PEAK_BUCKETS.saturating_sub(1));
        max_pos = max_b.saturating_mul(f_step) | max_off;
    }

    let active_start = initial_start.saturating_add(min_pos).min(initial_end);
    let active_end = initial_start
        .saturating_add(max_pos)
        .saturating_add(1)
        .min(initial_end);
    (active_start, active_end)
}

#[cfg(test)]
struct PassObserver<'a> {
    pass_num: usize,
    observe: &'a mut dyn FnMut(usize, usize),
}

#[cfg(test)]
impl PassObserver<'_> {
    fn record(&mut self, live: usize) {
        (self.observe)(self.pass_num, live);
    }

    fn next_pass(&mut self) {
        self.pass_num = self.pass_num.saturating_add(1);
    }
}

/// Runs a dedicated variable-arity sizing pass after `KeySizer` is dropped (`other_live = 0`),
/// recording exact per-row pre-flush arity grants into `buckets` over `window`.
fn run_arity_pass(
    rows: &dyn Rows,
    window: PeakWindow<'_>,
    cfg: (bool, usize),
    buckets: &mut PeakBuckets,
    mut retry: Option<&mut RetryCompact>,
    #[cfg(test)] obs: &mut PassObserver<'_>,
) -> Result<AritySummary> {
    let (is_switch, compact_cap) = cfg;
    if let Some(r) = retry.as_deref_mut() {
        r.reset_arity_trackers();
    }
    let mut arities = ArityStage::default();
    let mut uniform_arity: Option<usize> = None;
    let mut row_idx = 0usize;
    rows.each(&mut |_key, row| {
        if row_idx < window.active_end {
            let mut k = 0usize;
            for_each_canonical_field(row, |c, _, _, _| {
                k = c.saturating_add(1);
            });
            let before = arities.granted_before_row();
            let (add, compact_saved) = if row_idx == 0 {
                uniform_arity = Some(k);
                (0, 0)
            } else {
                match uniform_arity {
                    Some(u) if u != k => {
                        uniform_arity = None;
                        let trackers = retry.as_deref_mut().map(|r| &mut r.arity_trackers);
                        let (a, _, _) = arities.push_backfill_and_value_with_compact(
                            u, row_idx, k, PAGE_SIZE, trackers,
                        );
                        (a, 0)
                    }
                    Some(_) => (0, 0),
                    None => {
                        let trackers = retry.as_deref_mut().map(|r| &mut r.arity_trackers);
                        let (a, _, cs, _) =
                            arities.push_value_with_compact(k, PAGE_SIZE, compact_cap, trackers);
                        (a, cs)
                    }
                }
            };
            let pre = before.saturating_sub(compact_saved).saturating_add(add);
            window.record(buckets, row_idx, pre);
            if let Some(r) = retry.as_deref_mut() {
                r.uncompacted_arity_peak = r.uncompacted_arity_peak.max(pre);
            }
            #[cfg(test)]
            obs.record(arities.live_bytes());
        }
        row_idx = row_idx.saturating_add(1);
        Ok(())
    })?;
    #[cfg(test)]
    obs.next_pass();
    if is_switch {
        if let Some(r) = retry {
            r.finish_arity_at_switch();
        }
        Ok(arities.finish_at_switch())
    } else if let Some(r) = retry {
        let compact_best = r.finish_arity_trackers(&arities);
        let summary = arities.finish_with_compact(compact_cap);
        r.record_arity_best(compact_best, &summary);
        Ok(summary)
    } else {
        Ok(arities.finish_with_compact(compact_cap))
    }
}

/// Aggregated column-group summaries returned by [`run_column_groups`].
#[derive(Default)]
struct ColumnGroupTotals {
    final_resident: usize,
    end_grant: usize,
    granted_at_switch: usize,
}

/// Runs budgeted `PAGE_SIZE` column-group passes covering `[group_start..max_width)` over
/// `0..window.active_end`, folding each clean group's per-row pre-flush maxima into `peaks.total`.
fn run_column_groups(
    rows: &dyn Rows,
    window: PeakWindow<'_>,
    cols: (usize, usize),
    cfg: (bool, usize),
    peaks: &mut MultiPassPeaks,
    mut retry: Option<&mut RetryCompact>,
    #[cfg(test)] obs: &mut PassObserver<'_>,
) -> Result<ColumnGroupTotals> {
    let (mut group_start, max_width) = cols;
    let (is_switch, compact_cap) = cfg;
    let mut totals = ColumnGroupTotals::default();
    let mut fixed_end: Option<usize> = None;
    while group_start < max_width {
        let mut group = PassGroup::new_capped(group_start, fixed_end);
        peaks.pass.clear();
        if let Some(r) = retry.as_deref_mut() {
            r.reset_group_trackers();
        }
        let mut row_idx = 0usize;
        rows.each(&mut |_key, row| {
            if row_idx < window.active_end {
                let mut k = 0usize;
                for_each_canonical_field(row, |c, _, _, _| {
                    k = c.saturating_add(1);
                });
                let in_window = window.in_span(row_idx);
                let (group_pre, _) = group.push_row_budgeted(
                    row_idx,
                    row,
                    k,
                    (0, false, in_window, compact_cap),
                    retry.as_deref_mut(),
                );
                window.record(&mut peaks.pass, row_idx, group_pre);
                #[cfg(test)]
                obs.record(group.live_heap_bytes());
            }
            row_idx = row_idx.saturating_add(1);
            Ok(())
        })?;
        #[cfg(test)]
        obs.next_pass();
        let finished = group.active.len();
        if finished == 0 {
            break;
        }
        if group.popped_in_window {
            let next_end = group_start.saturating_add(finished);
            if fixed_end.is_none_or(|prev| next_end < prev) {
                fixed_end = Some(next_end);
                continue;
            }
        }
        peaks.fold_pass();
        let mut idx = 0usize;
        group.active.for_each_consume(|col| {
            if is_switch {
                totals.granted_at_switch = totals
                    .granted_at_switch
                    .saturating_add(col.finish_at_switch());
                if let Some(r) = retry.as_deref_mut() {
                    r.finish_col_at_switch(idx);
                }
            } else {
                let compact_best = retry
                    .as_deref_mut()
                    .map(|r| r.finish_col_trackers(idx, &col));
                let s = col.finish_with_compact(compact_cap);
                if let (Some(r), Some(best)) = (retry.as_deref_mut(), compact_best) {
                    r.record_col_best(idx, best, &s);
                }
                totals.final_resident = totals.final_resident.saturating_add(s.final_resident);
                totals.end_grant = totals.end_grant.saturating_add(s.end_grant);
            }
            idx = idx.saturating_add(1);
        });
        group_start = group_start.saturating_add(finished);
        fixed_end = None;
    }
    Ok(totals)
}

/// Evaluates keys, variable arities, and column groups over `window` into `peaks.total`, using
/// `key_cap_hint` to avoid repeated key-buffer growth while keeping row-end heap `<= PAGE_SIZE`.
/// Returns `(payload_final_resident, payload_end_grant)` when `is_switch == false`.
fn eval_refined_window(
    rows: &dyn Rows,
    window: PeakWindow<'_>,
    spec: (usize, bool, usize, usize, bool),
    peaks: &mut MultiPassPeaks,
    #[cfg(test)] obs: &mut PassObserver<'_>,
) -> Result<(usize, usize)> {
    let (max_width, has_var_arity, key_cap_hint, compact_cap, is_switch) = spec;
    peaks.total.clear();
    peaks.pass.clear();
    {
        let mut keys = KeySizer::with_hint(key_cap_hint);
        let mut row_idx = 0usize;
        rows.each(&mut |key, _row| {
            if row_idx < window.active_end {
                let keys_after = keys.granted_bytes().saturating_add(keys.entry_bytes(key));
                window.record(&mut peaks.total, row_idx, keys_after);
                keys.advance(key, PAGE_SIZE);
                #[cfg(test)]
                obs.record(keys.live_heap_bytes());
            }
            row_idx = row_idx.saturating_add(1);
            Ok(())
        })?;
        #[cfg(test)]
        obs.next_pass();
    }
    let arity_sum = if has_var_arity {
        peaks.pass.clear();
        let s = run_arity_pass(
            rows,
            window,
            (is_switch, compact_cap),
            &mut peaks.pass,
            None,
            #[cfg(test)]
            obs,
        )?;
        peaks.fold_pass();
        s
    } else {
        AritySummary::default()
    };
    let col_totals = run_column_groups(
        rows,
        window,
        (0, max_width),
        (is_switch, compact_cap),
        peaks,
        None,
        #[cfg(test)]
        obs,
    )?;
    Ok((
        col_totals
            .final_resident
            .saturating_add(arity_sum.final_resident),
        col_totals.end_grant.saturating_add(arity_sum.end_grant),
    ))
}

fn max_deferred_upper(frames: &[CompactFrame]) -> usize {
    frames.iter().map(|f| f.deferred_upper).max().unwrap_or(0)
}

/// Selects the contiguous top-tier active bin cluster `[lo..=hi]` that reaches exact row
/// resolution (`shift == 0`) in one step while keeping every endpoint strictly above all trimmed
/// bins, returning `None` when `ActiveSplit` already jumps straight to `shift == 0` on the top half
/// or when no strict subset improves pruning.
fn find_highest_probe_cluster(
    bins: &[usize; PEAK_BUCKETS],
    best_exact: usize,
    cur_shift: u32,
) -> Option<(ActiveMask, bool)> {
    let mut active_count = 0usize;
    let mut max_active = 0usize;
    let mut min_active = usize::MAX;
    let mut lo = PEAK_BUCKETS;
    let mut hi = 0usize;
    for (b, &v) in bins.iter().enumerate() {
        if v > best_exact {
            active_count = active_count.saturating_add(1);
            max_active = max_active.max(v);
            min_active = min_active.min(v);
            if b < lo {
                lo = b;
            }
            if b > hi {
                hi = b;
            }
        }
    }
    if active_count <= 1 {
        return None;
    }
    let step = 1usize.checked_shl(cur_shift).unwrap_or(usize::MAX);
    let all_next_shift = bucket_shift_for_len(active_count.saturating_mul(step));
    if all_next_shift == 0 && max_active == min_active {
        return None;
    }
    // When `ActiveSplit::Split` already evaluates the top `HALF_PEAK_BUCKETS` bins at `shift == 0`
    // in one pass, skip the separate probe and let the main loop split primary/deferred directly.
    if active_count > HALF_PEAK_BUCKETS
        && bucket_shift_for_len(HALF_PEAK_BUCKETS.saturating_mul(step)) == 0
    {
        return None;
    }

    let mut trimmed_max = best_exact;
    while lo < hi {
        let lv = bins.get(lo).copied().unwrap_or(0);
        let hv = bins.get(hi).copied().unwrap_or(0);
        let min_end = lv.min(hv);
        let span_bins = hi.saturating_sub(lo).saturating_add(1);
        let span_shift = bucket_shift_for_len(span_bins.saturating_mul(step));
        if span_shift == 0 && (min_end > trimmed_max || min_end == max_active) {
            break;
        }
        trimmed_max = trimmed_max.max(min_end);
        if lv <= hv {
            lo = lo.saturating_add(1);
        } else {
            hi = hi.saturating_sub(1);
        }
    }

    let mut words = [0u64; MASK_WORDS];
    for (b, &v) in bins.iter().enumerate().take(hi.saturating_add(1)).skip(lo) {
        if v > best_exact {
            ActiveMask::set_word_bit(&mut words, b);
        }
    }
    let mask = ActiveMask::from_words(words);
    if mask.count == 0 || usize::from(mask.count) == active_count {
        return None;
    }
    let exact_one_step = bucket_shift_for_len(usize::from(mask.count).saturating_mul(step)) == 0;
    Some((mask, exact_one_step))
}

/// Refines every coarse bin (`initial.shift > 0`) whose upper bound exceeds `best_exact` via
/// highest-bound-first exact probing followed by iterative active-bin bitmask compaction with zero
/// heap overhead and bounded stack/pass budget (`MAX_COMPACT_DEPTH`). Always returns a sound upper
/// bound (`>= max_row peak`).
fn refine_multipass_peak(
    rows: &dyn Rows,
    initial: PeakWindow<'_>,
    spec: (usize, bool, usize, usize, usize),
    peaks: &mut MultiPassPeaks,
    #[cfg(test)] obs: &mut PassObserver<'_>,
) -> Result<usize> {
    let (max_width, has_var_arity, floor, key_cap_hint, compact_cap) = spec;
    let mut best_exact = floor;
    if initial.shift == 0 || initial.end <= initial.start {
        return Ok(best_exact.max(peaks.total.max_val()));
    }

    let mut stack = [CompactFrame::empty(); MAX_COMPACT_DEPTH];
    let mut depth = 0usize;
    let mut cur_shift = initial.shift;
    let mut evals = 0usize;

    // Probe the highest-bound top-tier cluster down to exact row resolution first so its exact
    // peak immediately raises `best_exact` and prunes lower coarse bins before expanding them.
    if let Some((init_mask, exact_one_step)) =
        find_highest_probe_cluster(&peaks.total.bins, best_exact, cur_shift)
    {
        let mut saved_bins = peaks.total.bins;
        let mut probe_stack = [CompactFrame::empty(); MAX_PROBE_DEPTH];
        let mut probe_depth = 0usize;
        let mut probe_shift = cur_shift;
        let mut next_mask = init_mask;
        let mut cleared_cluster = false;

        while probe_shift > 0 && evals < MAX_COMPACT_DEPTH && probe_depth < MAX_PROBE_DEPTH {
            let p_step = 1usize.checked_shl(probe_shift).unwrap_or(usize::MAX);
            let p_len = usize::from(next_mask.count).saturating_mul(p_step);
            let p_next_shift = bucket_shift_for_len(p_len);
            if p_next_shift >= probe_shift {
                break;
            }
            if let Some(slot) = probe_stack.get_mut(probe_depth) {
                *slot = CompactFrame {
                    active: next_mask,
                    deferred: [0u64; MASK_WORDS],
                    deferred_upper: 0,
                    shift: probe_shift,
                };
            }
            probe_depth = probe_depth.saturating_add(1);
            probe_shift = p_next_shift;
            evals = evals.saturating_add(1);
            let frames = probe_stack.get(..probe_depth).unwrap_or(&[]);
            eval_refined_window(
                rows,
                PeakWindow::compacted(initial.start, initial.end, probe_shift, frames),
                (max_width, has_var_arity, key_cap_hint, compact_cap, true),
                peaks,
                #[cfg(test)]
                obs,
            )?;
            if probe_shift == 0 {
                best_exact = best_exact.max(peaks.total.max_val());
                if probe_depth == 1 && exact_one_step {
                    cleared_cluster = true;
                }
                break;
            }
            let mut next_max = 0usize;
            let mut next_bin = 0usize;
            for (b, &v) in peaks.total.bins.iter().enumerate() {
                if v > next_max {
                    next_max = v;
                    next_bin = b;
                }
            }
            if next_max <= best_exact {
                break;
            }
            let mut words = [0u64; MASK_WORDS];
            ActiveMask::set_word_bit(&mut words, next_bin);
            next_mask = ActiveMask::from_words(words);
        }
        if cleared_cluster {
            for (b, slot) in saved_bins.iter_mut().enumerate() {
                if init_mask.contains(b) {
                    *slot = 0;
                }
            }
        }
        peaks.total.bins = saved_bins;
    }

    loop {
        if cur_shift == 0 {
            best_exact = best_exact.max(peaks.total.max_val());
        } else {
            let next_active = match partition_active_bins(&peaks.total.bins, best_exact) {
                ActiveSplit::None => None,
                ActiveSplit::All(primary) => Some((primary, [0u64; MASK_WORDS], 0usize)),
                ActiveSplit::Split {
                    primary,
                    deferred,
                    deferred_upper,
                } => Some((primary, deferred, deferred_upper)),
            };
            if let Some((primary, deferred, deferred_upper)) = next_active {
                let deferred_max = max_deferred_upper(stack.get(..depth).unwrap_or(&[]));
                if evals >= MAX_COMPACT_DEPTH || depth >= MAX_COMPACT_DEPTH {
                    return Ok(best_exact.max(peaks.total.max_val()).max(deferred_max));
                }
                let step = 1usize.checked_shl(cur_shift).unwrap_or(usize::MAX);
                let next_len = usize::from(primary.count).saturating_mul(step);
                let next_shift = bucket_shift_for_len(next_len);
                if next_shift >= cur_shift {
                    return Ok(best_exact
                        .max(peaks.total.max_val())
                        .max(deferred_max)
                        .max(deferred_upper));
                }
                if let Some(slot) = stack.get_mut(depth) {
                    *slot = CompactFrame {
                        active: primary,
                        deferred,
                        deferred_upper,
                        shift: cur_shift,
                    };
                }
                depth = depth.saturating_add(1);
                cur_shift = next_shift;
                evals = evals.saturating_add(1);
                let frames = stack.get(..depth).unwrap_or(&[]);
                eval_refined_window(
                    rows,
                    PeakWindow::compacted(initial.start, initial.end, cur_shift, frames),
                    (max_width, has_var_arity, key_cap_hint, compact_cap, true),
                    peaks,
                    #[cfg(test)]
                    obs,
                )?;
                continue;
            }
        }

        let mut resumed = false;
        while depth > 0 {
            let top_idx = depth.saturating_sub(1);
            let deferred_info = stack.get_mut(top_idx).and_then(|top| {
                if top.deferred_upper > 0 {
                    let upper = top.deferred_upper;
                    let words = top.deferred;
                    top.deferred_upper = 0;
                    top.deferred = [0u64; MASK_WORDS];
                    Some((words, upper, top.shift))
                } else {
                    None
                }
            });
            if let Some((words, upper, parent_shift)) = deferred_info {
                if upper <= best_exact {
                    depth = top_idx;
                    continue;
                }
                let deferred_max = max_deferred_upper(stack.get(..top_idx).unwrap_or(&[]));
                if evals >= MAX_COMPACT_DEPTH {
                    return Ok(best_exact.max(upper).max(deferred_max));
                }
                #[cfg(test)]
                DEFERRED_REPLAYS.with(|c| c.set(c.get().saturating_add(1)));
                let next_mask = ActiveMask::from_words(words);
                let step = 1usize.checked_shl(parent_shift).unwrap_or(usize::MAX);
                let next_len = usize::from(next_mask.count).saturating_mul(step);
                let next_shift = bucket_shift_for_len(next_len);
                if next_shift >= parent_shift {
                    return Ok(best_exact.max(upper).max(deferred_max));
                }
                if let Some(top) = stack.get_mut(top_idx) {
                    top.active = next_mask;
                }
                cur_shift = next_shift;
                evals = evals.saturating_add(1);
                let frames = stack.get(..depth).unwrap_or(&[]);
                eval_refined_window(
                    rows,
                    PeakWindow::compacted(initial.start, initial.end, cur_shift, frames),
                    (max_width, has_var_arity, key_cap_hint, compact_cap, true),
                    peaks,
                    #[cfg(test)]
                    obs,
                )?;
                resumed = true;
                break;
            }
            depth = top_idx;
        }
        if !resumed {
            return Ok(best_exact);
        }
    }
}

/// Evaluates the single most promising compacted level row-coexisting when columns peaked on
/// disjoint rows (`has_disjoint_peaks`) and a compacted level's floor can beat `best`.
fn refine_best_compact_level(
    rows: &dyn Rows,
    window: PeakWindow<'_>,
    spec: (usize, bool, usize, usize, bool),
    ctx: (
        usize,
        bool,
        &[usize; COMPACT_LEVELS],
        &[usize; COMPACT_LEVELS],
        &[usize; COMPACT_LEVELS],
    ),
    peaks: &mut MultiPassPeaks,
    #[cfg(test)] obs: &mut PassObserver<'_>,
) -> Result<usize> {
    let (max_width, has_var_arity, key_cap_hint, best, has_disjoint_peaks) = spec;
    let (keys_and_ends, is_opaque_switch, floors, sums, pre_splits) = ctx;
    if !has_disjoint_peaks || window.end <= window.start {
        return Ok(best);
    }
    let mut chosen: Option<(usize, usize)> = None;
    for lvl in 0..COMPACT_LEVELS {
        let floor = floors.get(lvl).copied().unwrap_or(usize::MAX);
        let sum = sums.get(lvl).copied().unwrap_or(usize::MAX);
        if floor < best && sum > best && chosen.is_none_or(|(_, prev)| sum < prev) {
            chosen = Some((lvl, sum));
        }
    }
    let Some((lvl, _)) = chosen else {
        return Ok(best);
    };
    let compact_cap = compact_cap_for_level(lvl);
    let (payload_final, payload_end) = eval_refined_window(
        rows,
        window,
        (
            max_width,
            has_var_arity,
            key_cap_hint,
            compact_cap,
            is_opaque_switch,
        ),
        peaks,
        #[cfg(test)]
        obs,
    )?;
    let floor = if is_opaque_switch {
        floors.get(lvl).copied().unwrap_or(0)
    } else {
        let pre = pre_splits.get(lvl).copied().unwrap_or(0);
        keys_and_ends
            .saturating_add(payload_final)
            .max(keys_and_ends.saturating_add(payload_end))
            .max(pre)
    };
    let refined = refine_multipass_peak(
        rows,
        window,
        (max_width, has_var_arity, floor, key_cap_hint, compact_cap),
        peaks,
        #[cfg(test)]
        obs,
    )?;
    Ok(best.min(floor.max(refined)))
}

/// Computes exact `Packed::sized(rows)` (when `retry` is `None`) or the pressure-compacted retry
/// need for SQL `Rebuy::Room` (when `retry` is `Some`), via budgeted column-group passes using
/// real [`Chunk::compress`], keeping retained heap `<= PAGE_SIZE` after every row callback.
fn exact_packed_sized_inner(
    rows: &dyn Rows,
    mut retry: Option<&mut RetryCompact>,
    #[cfg(test)] mut observe_pass_row: impl FnMut(usize, usize),
) -> Result<(usize, Read)> {
    let mut pass0 = ExactPass0::default();
    let mut peaks = MultiPassPeaks::new();
    let mut read = Read::default();
    rows.each(&mut |key, row| {
        read.add(key, row);
        pass0.push(key, row, &mut peaks, retry.as_deref_mut());
        #[cfg(test)]
        observe_pass_row(0, pass0.live_heap_bytes());
        Ok(())
    })?;

    let ExactPass0 {
        keys,
        live_granted,
        peak_single_pass,
        payload,
    } = pass0;
    let total_rows = keys.n;
    let keys_total = keys.granted_bytes();
    let ends_base = keys.ends_base();
    let key_cap_hint = keys.max_prev_len.min(PAGE_SIZE);
    let keys_and_ends = keys_total.saturating_add(ends_base);
    drop(keys);

    #[cfg(test)]
    let mut obs = PassObserver {
        pass_num: 1,
        observe: &mut observe_pass_row,
    };

    match payload {
        ExactSizePayload::Opaque {
            bytes,
            single_pass_granted,
            multipass_switch,
        } => {
            let opaque_final = keys_and_ends.saturating_add(bytes);
            if let Some(granted) = single_pass_granted {
                let uncapped = opaque_final
                    .max(peak_single_pass)
                    .max(granted.saturating_add(ends_base));
                let Some(r) = retry else {
                    return Ok((uncapped, read));
                };
                let mut best = uncapped;
                for (&pk, &g_opt) in r
                    .single_pass_peak
                    .iter()
                    .zip(r.opaque_single_pass_granted.iter())
                {
                    let end = g_opt.map_or(opaque_final, |g| g.saturating_add(ends_base));
                    best = best.min(opaque_final.max(pk).max(end));
                }
                return Ok((best.max(opaque_final), read));
            }
            let Some(sw) = multipass_switch else {
                return Ok((opaque_final, read));
            };
            let window = PeakWindow::contiguous(sw.split_row, sw.switch_row, peaks.shift);
            if sw.pass0_group_clean {
                peaks.fold_pass();
            } else {
                peaks.pass.clear();
            }
            let arity_at_switch = match sw.arity_at_switch {
                Some(a) => a,
                None => {
                    peaks.pass.clear();
                    let arity_sum = run_arity_pass(
                        rows,
                        window,
                        (true, CHUNK_TARGET),
                        &mut peaks.pass,
                        retry.as_deref_mut(),
                        #[cfg(test)]
                        &mut obs,
                    )?;
                    peaks.fold_pass();
                    arity_sum.granted_at_switch
                }
            };
            let col_totals = run_column_groups(
                rows,
                window,
                (sw.finished_cols_count, sw.max_width),
                (true, CHUNK_TARGET),
                &mut peaks,
                retry.as_deref_mut(),
                #[cfg(test)]
                &mut obs,
            )?;
            let total_cols_granted = sw
                .finished_cols_granted
                .saturating_add(col_totals.granted_at_switch);
            let payload_granted_at_switch = arity_at_switch.saturating_add(total_cols_granted);
            let opaque_after_switch = bytes.saturating_sub(sw.opaque_equiv_at_switch);
            let end_peak = keys_and_ends
                .saturating_add(payload_granted_at_switch.max(sw.opaque_equiv_at_switch))
                .saturating_add(opaque_after_switch);
            let floor = opaque_final.max(end_peak).max(sw.exact_pre_split_peak);
            let multipass_peak = refine_multipass_peak(
                rows,
                window,
                (
                    sw.max_width,
                    sw.has_var_arity,
                    floor,
                    key_cap_hint,
                    CHUNK_TARGET,
                ),
                &mut peaks,
                #[cfg(test)]
                &mut obs,
            )?;
            let uncapped = floor.max(multipass_peak);
            let Some(r) = retry else {
                return Ok((uncapped, read));
            };
            let uncompacted_sum = keys_and_ends
                .saturating_add(r.uncompacted_arity_peak)
                .saturating_add(r.uncompacted_col_peak_sum);
            let mut best = uncapped;
            let mut floors = [0usize; COMPACT_LEVELS];
            let mut sums = [0usize; COMPACT_LEVELS];
            for lvl in 0..COMPACT_LEVELS {
                let a_sw = r.arity_at_switch.get(lvl).copied().flatten().unwrap_or(0);
                let c_sw = r.cols_at_switch.get(lvl).copied().unwrap_or(0);
                let p_sw = a_sw.saturating_add(c_sw);
                let ep = keys_and_ends
                    .saturating_add(p_sw.max(sw.opaque_equiv_at_switch))
                    .saturating_add(opaque_after_switch);
                let pre = r.exact_pre_split_peak.get(lvl).copied().unwrap_or(0);
                let fl = opaque_final.max(ep).max(pre);
                let a_pk = r.arity_level_peak.get(lvl).copied().unwrap_or(0);
                let c_pk = r.level_col_peak_sum.get(lvl).copied().unwrap_or(0);
                let lv_sum = fl.max(keys_and_ends.saturating_add(a_pk).saturating_add(c_pk));
                if let Some(slot) = floors.get_mut(lvl) {
                    *slot = fl;
                }
                if let Some(slot) = sums.get_mut(lvl) {
                    *slot = lv_sum;
                }
                best = best.min(lv_sum);
            }
            let has_disjoint = uncapped < uncompacted_sum;
            best = refine_best_compact_level(
                rows,
                window,
                (
                    sw.max_width,
                    sw.has_var_arity,
                    key_cap_hint,
                    best,
                    has_disjoint,
                ),
                (keys_and_ends, true, &floors, &sums, &r.exact_pre_split_peak),
                &mut peaks,
                #[cfg(test)]
                &mut obs,
            )?;
            Ok((best.max(opaque_final), read))
        }
        ExactSizePayload::Columnar {
            group,
            max_width,
            arities,
            arities_deferred,
            arities_contributed_to_pass,
            single_pass,
            split_row,
            exact_pre_split_peak,
            ..
        } => {
            if single_pass {
                let cols_ends = group
                    .active
                    .as_slice()
                    .iter()
                    .fold(0usize, |acc, c| acc.saturating_add(c.ends()));
                let end_total = ends_base
                    .saturating_add(cols_ends)
                    .saturating_add(arities.ends());
                let peak_grant = peak_single_pass.max(live_granted.saturating_add(end_total));
                let mut cols_final = 0usize;
                let mut idx = 0usize;
                group.active.for_each_consume(|col| {
                    let compact_best = retry
                        .as_deref_mut()
                        .map(|r| r.finish_col_trackers(idx, &col));
                    let s = col.finish();
                    if let (Some(r), Some(best)) = (retry.as_deref_mut(), compact_best) {
                        r.record_col_best(idx, best, &s);
                    }
                    cols_final = cols_final.saturating_add(s.final_resident);
                    idx = idx.saturating_add(1);
                });
                let arity_compact_best = retry
                    .as_deref_mut()
                    .map(|r| r.finish_arity_trackers(&arities));
                let arity_sum = arities.finish();
                if let (Some(r), Some(best)) = (retry.as_deref_mut(), arity_compact_best) {
                    r.record_arity_best(best, &arity_sum);
                }
                let final_resident = keys_and_ends
                    .saturating_add(cols_final)
                    .saturating_add(arity_sum.final_resident);
                let uncapped = final_resident.max(peak_grant);
                let Some(r) = retry else {
                    return Ok((uncapped, read));
                };
                let per_col_best = keys_and_ends
                    .saturating_add(r.best_arity_peak)
                    .saturating_add(r.per_col_best_sum);
                let mut best = uncapped.min(per_col_best);
                for lvl in 0..COMPACT_LEVELS {
                    let cf = r.cols_final.get(lvl).copied().unwrap_or(0);
                    let ce = r.cols_end_grant.get(lvl).copied().unwrap_or(0);
                    let af = r.arity_final.get(lvl).copied().unwrap_or(0);
                    let ae = r.arity_end_grant.get(lvl).copied().unwrap_or(0);
                    let sp = r.single_pass_peak.get(lvl).copied().unwrap_or(0);
                    let fin = keys_and_ends.saturating_add(cf).saturating_add(af);
                    let end = keys_and_ends.saturating_add(ce).saturating_add(ae);
                    best = best.min(fin.max(end).max(sp));
                }
                return Ok((best.max(final_resident), read));
            }

            let window =
                PeakWindow::contiguous(split_row.unwrap_or(total_rows), total_rows, peaks.shift);
            let pass0_dirty =
                group.popped_in_window || (arities_deferred && arities_contributed_to_pass);
            let has_var_arity = arities_deferred || arities.active;

            let mut cols_final = 0usize;
            let mut cols_end_grant = 0usize;
            let group_start = if pass0_dirty {
                drop(group);
                peaks.pass.clear();
                if let Some(r) = retry.as_deref_mut() {
                    r.reset_group_trackers();
                }
                0
            } else {
                peaks.fold_pass();
                let count = group.active.len();
                let mut idx = 0usize;
                group.active.for_each_consume(|col| {
                    let compact_best = retry
                        .as_deref_mut()
                        .map(|r| r.finish_col_trackers(idx, &col));
                    let s = col.finish();
                    if let (Some(r), Some(best)) = (retry.as_deref_mut(), compact_best) {
                        r.record_col_best(idx, best, &s);
                    }
                    cols_final = cols_final.saturating_add(s.final_resident);
                    cols_end_grant = cols_end_grant.saturating_add(s.end_grant);
                    idx = idx.saturating_add(1);
                });
                count
            };

            let arity_sum = if arities_deferred || (pass0_dirty && has_var_arity) {
                drop(arities);
                peaks.pass.clear();
                let s = run_arity_pass(
                    rows,
                    window,
                    (false, CHUNK_TARGET),
                    &mut peaks.pass,
                    retry.as_deref_mut(),
                    #[cfg(test)]
                    &mut obs,
                )?;
                peaks.fold_pass();
                s
            } else {
                let compact_best = retry
                    .as_deref_mut()
                    .map(|r| r.finish_arity_trackers(&arities));
                let s = arities.finish();
                if let (Some(r), Some(best)) = (retry.as_deref_mut(), compact_best) {
                    r.record_arity_best(best, &s);
                }
                s
            };

            let col_totals = run_column_groups(
                rows,
                window,
                (group_start, max_width),
                (false, CHUNK_TARGET),
                &mut peaks,
                retry.as_deref_mut(),
                #[cfg(test)]
                &mut obs,
            )?;
            cols_final = cols_final.saturating_add(col_totals.final_resident);
            cols_end_grant = cols_end_grant.saturating_add(col_totals.end_grant);

            let final_resident = keys_and_ends
                .saturating_add(cols_final)
                .saturating_add(arity_sum.final_resident);
            let end_peak = keys_and_ends
                .saturating_add(cols_end_grant)
                .saturating_add(arity_sum.end_grant);
            let floor = final_resident.max(end_peak).max(exact_pre_split_peak);
            let multipass_peak = refine_multipass_peak(
                rows,
                window,
                (max_width, has_var_arity, floor, key_cap_hint, CHUNK_TARGET),
                &mut peaks,
                #[cfg(test)]
                &mut obs,
            )?;
            let uncapped = floor.max(multipass_peak);
            let Some(r) = retry else {
                return Ok((uncapped, read));
            };
            let uncompacted_sum = keys_and_ends
                .saturating_add(r.uncompacted_arity_peak)
                .saturating_add(r.uncompacted_col_peak_sum);
            let per_col_best = keys_and_ends
                .saturating_add(r.best_arity_peak)
                .saturating_add(r.per_col_best_sum);
            let mut best = uncapped.min(per_col_best);
            let mut floors = [0usize; COMPACT_LEVELS];
            let mut sums = [0usize; COMPACT_LEVELS];
            for lvl in 0..COMPACT_LEVELS {
                let cf = r.cols_final.get(lvl).copied().unwrap_or(0);
                let ce = r.cols_end_grant.get(lvl).copied().unwrap_or(0);
                let af = r.arity_final.get(lvl).copied().unwrap_or(0);
                let ae = r.arity_end_grant.get(lvl).copied().unwrap_or(0);
                let pre = r.exact_pre_split_peak.get(lvl).copied().unwrap_or(0);
                let fin = keys_and_ends.saturating_add(cf).saturating_add(af);
                let end = keys_and_ends.saturating_add(ce).saturating_add(ae);
                let fl = fin.max(end).max(pre);
                let a_pk = r.arity_level_peak.get(lvl).copied().unwrap_or(0);
                let c_pk = r.level_col_peak_sum.get(lvl).copied().unwrap_or(0);
                let lv_sum = fl.max(keys_and_ends.saturating_add(a_pk).saturating_add(c_pk));
                if let Some(slot) = floors.get_mut(lvl) {
                    *slot = fl;
                }
                if let Some(slot) = sums.get_mut(lvl) {
                    *slot = lv_sum;
                }
                best = best.min(lv_sum);
            }
            let has_disjoint = uncapped < uncompacted_sum;
            best = refine_best_compact_level(
                rows,
                window,
                (max_width, has_var_arity, key_cap_hint, best, has_disjoint),
                (
                    keys_and_ends,
                    false,
                    &floors,
                    &sums,
                    &r.exact_pre_split_peak,
                ),
                &mut peaks,
                #[cfg(test)]
                &mut obs,
            )?;
            Ok((best.max(final_resident), read))
        }
    }
}

/// Computes exact `Packed::sized(rows)` via budgeted column-group passes using real
/// [`Chunk::compress`], keeping retained heap `<= PAGE_SIZE` after every row callback and
/// tracking row-coexisting multi-pass peaks via [`PeakBuckets`] (zero heap overhead).
fn exact_packed_sized(
    rows: &dyn Rows,
    #[cfg(test)] observe_pass_row: impl FnMut(usize, usize),
) -> Result<(usize, Read)> {
    exact_packed_sized_inner(
        rows,
        None,
        #[cfg(test)]
        observe_pass_row,
    )
}

/// Pressure-compacted retry threshold for SQL [`super::columns_sql::Rebuy::Room`]: models
/// [`PackedMaking::compact`] across every power-of-two staging cap below [`CHUNK_TARGET`] while
/// keeping retained heap `<= PAGE_SIZE` and staying at or above the uncompacted resident floor.
pub(super) fn sized_for_retry(rows: &dyn Rows) -> Result<(usize, Read)> {
    let mut retry = RetryCompact::empty();
    exact_packed_sized_inner(
        rows,
        Some(&mut retry),
        #[cfg(test)]
        |_, _| {},
    )
}

#[cfg(test)]
fn exact_packed_sized_for_retry(
    rows: &dyn Rows,
    observe_pass_row: impl FnMut(usize, usize),
) -> Result<(usize, Read)> {
    let mut retry = RetryCompact::empty();
    exact_packed_sized_inner(rows, Some(&mut retry), observe_pass_row)
}

impl Block for Packed {
    type Making = PackedMaking;
    fn sized(rows: &dyn Rows) -> Result<(usize, Read)> {
        exact_packed_sized(
            rows,
            #[cfg(test)]
            |_, _| {},
        )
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
                    self.n,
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
        let mut row_idx = 0usize;
        let mut raw_buf = Vec::new();
        for chunk in &stream.chunks {
            match chunk {
                Chunk::Columnar(bytes) => {
                    #[cfg(test)]
                    if let Some(c) = self.column_decompressions.get(col) {
                        c.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    let remaining = self.n.saturating_sub(row_idx);
                    let (kind, enc) = decode_columnar_wire(bytes, remaining)?;
                    let decoded = enc
                        .decode()
                        .map_err(|e| corrupt(&format!("columnar chunk decode failed: {e}")))?;
                    let is_valid = |i: usize| {
                        decoded
                            .valid
                            .as_ref()
                            .is_none_or(|v| v.get(i).copied().unwrap_or(false))
                    };
                    match (kind, &decoded.values) {
                        (COL_KIND_INT, ColValues::Int(vs)) => {
                            for (i, &v) in vs.iter().enumerate() {
                                if row_idx >= self.n {
                                    return Err(corrupt(
                                        "column stream length does not match row count",
                                    ));
                                }
                                let val = if is_valid(i) {
                                    ColumnValue::Int(v)
                                } else {
                                    ColumnValue::Null
                                };
                                f(row_idx, val)?;
                                row_idx = row_idx.saturating_add(1);
                            }
                        }
                        (COL_KIND_REAL, ColValues::Double(vs)) => {
                            for (i, &v) in vs.iter().enumerate() {
                                if row_idx >= self.n {
                                    return Err(corrupt(
                                        "column stream length does not match row count",
                                    ));
                                }
                                let val = if !is_valid(i) || v.is_nan() {
                                    ColumnValue::Null
                                } else {
                                    ColumnValue::Real(v)
                                };
                                f(row_idx, val)?;
                                row_idx = row_idx.saturating_add(1);
                            }
                        }
                        (COL_KIND_TEXT, ColValues::Str(strs)) => {
                            for i in 0..strs.len() {
                                if row_idx >= self.n {
                                    return Err(corrupt(
                                        "column stream length does not match row count",
                                    ));
                                }
                                let val = if is_valid(i) {
                                    let s = strs.get(i).ok_or_else(|| {
                                        corrupt("missing text value in columnar chunk")
                                    })?;
                                    if crate::types::validate_utf8(s).is_none() {
                                        return Err(corrupt("TEXT value contains invalid UTF-8"));
                                    }
                                    ColumnValue::Text(s)
                                } else {
                                    ColumnValue::Null
                                };
                                f(row_idx, val)?;
                                row_idx = row_idx.saturating_add(1);
                            }
                        }
                        _ => {
                            return Err(corrupt("columnar chunk kind mismatches decoded values"));
                        }
                    }
                }
                Chunk::Raw(_) | Chunk::Lz4(_) => {
                    let remaining = self.n.saturating_sub(row_idx);
                    chunk.decompress_into(remaining, &mut raw_buf)?;
                    #[cfg(test)]
                    if let Some(c) = self.column_decompressions.get(col) {
                        c.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    let mut at = 0usize;
                    let st_len = read_leb(&raw_buf, &mut at)?;
                    if st_len == 0 {
                        return Err(corrupt("empty column chunk serial types"));
                    }
                    let st_end = at
                        .checked_add(st_len)
                        .ok_or_else(|| corrupt("column chunk serial types overflow"))?;
                    let mut hdr = raw_buf
                        .get(at..st_end)
                        .ok_or_else(|| corrupt("column chunk serial types past end"))?;
                    let mut body = raw_buf
                        .get(st_end..)
                        .ok_or_else(|| corrupt("column chunk values past end"))?;
                    while !hdr.is_empty() {
                        if row_idx >= self.n {
                            return Err(corrupt("column stream length does not match row count"));
                        }
                        let (st, slen) = read_varint(hdr)?;
                        if !SerialType::u64_is_valid_serial_type(st) {
                            return Err(corrupt("reserved serial type in column chunk"));
                        }
                        let val_len = serial_type_size(st)
                            .ok_or_else(|| corrupt("invalid serial type in column chunk"))?;
                        let raw = body
                            .get(..val_len)
                            .ok_or_else(|| corrupt("column chunk value past end"))?;
                        let val = decode_column_value(st, raw)?;
                        f(row_idx, val)?;
                        row_idx = row_idx.saturating_add(1);
                        hdr = hdr
                            .get(slen..)
                            .ok_or_else(|| corrupt("column chunk header past end"))?;
                        body = body
                            .get(val_len..)
                            .ok_or_else(|| corrupt("column chunk value past end"))?;
                    }
                    if !body.is_empty() {
                        return Err(corrupt("column chunk has trailing unconsumed value bytes"));
                    }
                }
            }
        }
        if row_idx != self.n {
            return Err(corrupt("column stream length does not match row count"));
        }
        Ok(true)
    }

    fn filter_int_column(
        &self,
        col: usize,
        op: IntFilterOp,
        target: i64,
    ) -> Result<Option<Vec<bool>>> {
        let Payload::Columnar { columns, .. } = &self.payload else {
            return Ok(None);
        };
        let Some(stream) = columns.get(col) else {
            return Ok(None);
        };
        if self.n == 0 {
            return Ok(Some(Vec::new()));
        }
        if stream.chunks.is_empty() {
            return Ok(None);
        }
        for chunk in &stream.chunks {
            let Chunk::Columnar(bytes) = chunk else {
                return Ok(None);
            };
            if columnar_chunk_kind(bytes) != Some(COL_KIND_INT) {
                return Ok(None);
            }
        }
        let mut mask = Vec::with_capacity(self.n);
        let mut bitmask_buf = Vec::new();
        let mut unpack_buf = Vec::new();
        for chunk in &stream.chunks {
            let Chunk::Columnar(bytes) = chunk else {
                return Ok(None);
            };
            let remaining = self.n.saturating_sub(mask.len());
            let (_, mut enc) = decode_columnar_wire(bytes, remaining)?;
            eval_encoded_int_filter(
                &mut enc,
                remaining,
                op,
                target,
                &mut mask,
                &mut bitmask_buf,
                &mut unpack_buf,
            )?;
        }
        if mask.len() != self.n {
            return Err(corrupt("columnar int filter length mismatch"));
        }
        self.fused_filter_hits.fetch_add(1, AtomicOrdering::Relaxed);
        Ok(Some(mask))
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
    /// Optional hardware-derived initial granule cap (rows per block) before any size is measured.
    initial_cap: Option<usize>,
}

impl Sizer {
    /// A sizer whose initial block cut is bounded by `cap` rows (derived from hardware L1d cache)
    /// so large tables start multi-granule for core parallelism and zone-map pruning.
    pub(crate) fn with_initial_cap(cap: usize) -> Self {
        Self {
            measured: BTreeMap::new(),
            current: None,
            initial_cap: Some(cap.max(1)),
        }
    }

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

    /// The size to cut a generation of at most `rows` rows at: all of them (capped by
    /// `initial_cap` when set) while no size is measured.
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
            None => self.initial_cap.map_or(rows, |cap| rows.min(cap)),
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
        Self::with_sizer(feed, room, Sizer::default())
    }

    /// A copy whose initial generation block size is capped at `initial_cap` rows (derived from
    /// hardware cache capacity).
    pub(crate) fn new_with_initial_cap(
        feed: Arc<Feed>,
        room: Arc<dyn Source>,
        initial_cap: usize,
    ) -> Self {
        Self::with_sizer(feed, room, Sizer::with_initial_cap(initial_cap))
    }

    fn with_sizer(feed: Arc<Feed>, room: Arc<dyn Source>, sizer: Sizer) -> Self {
        Self {
            feed,
            room,
            state: RwLock::new(State {
                current: None,
                previous: None,
                behind: None,
                previous_behind: None,
                sizer,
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
    /// Whether any block in the current generation stores column `col` using `amphora-columnar`
    /// (`FastLanes` / `BtrBlocks` FSST).
    pub fn current_column_has_columnar(&self, col: usize) -> bool {
        self.state
            .read()
            .current
            .as_ref()
            .is_some_and(|g| g.blocks.iter().any(|b| b.column_has_columnar(col)))
    }

    /// Total `amphora-columnar` compressed chunks across all blocks in the current generation.
    pub fn current_columnar_chunk_count(&self) -> usize {
        self.state.read().current.as_ref().map_or(0, |g| {
            g.blocks.iter().fold(0usize, |acc, b| {
                acc.saturating_add(b.columnar_chunk_count())
            })
        })
    }

    /// Total fused compressed integer filter evaluations served across all blocks of the current
    /// generation.
    pub fn current_fused_filter_hits(&self) -> u64 {
        self.state.read().current.as_ref().map_or(0, |g| {
            g.blocks
                .iter()
                .fold(0u64, |acc, b| acc.saturating_add(b.fused_filter_hits()))
        })
    }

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
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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

    /// W3C-2d R3/R6 (AC-CB.1.1, CLAUDE.md §2, `build_budget`): flushing a `>= CHUNK_TARGET` column
    /// chunk (`65,533 B` blobs in alternating columns under a `70 KiB` cap) must release its
    /// staging buffers completely after returning saved bytes to `Grant` (zero uncharged pinned
    /// staging capacity), keep `granted == resident`, round-trip losslessly, and return `0` on
    /// drop. Also verifies `sized::<Packed>` reports compressed resident / build-peak need rather
    /// than uncompressed sum and that `Columns::<Packed>::rebuild` succeeds at `sized`.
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
        // build (~66 KB), NOT the 131 KB uncompressed total, and rebuilds Ok at `giant_need`.
        let (giant_need, _) = sized::<Packed>(&rows).unwrap();
        assert!(
            giant_need <= usize::try_from(cap).unwrap() && giant_need >= 65_533,
            "expected single-row build need ~66 KB, got {giant_need}"
        );
        let giant_room = Arc::new(Capped::new(as_u64(giant_need)));
        let giant_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(1, giant_room.clone(), Box::new(|| 0))),
            giant_room.clone(),
        );
        giant_copy.rebuild(1, &rows, 0).unwrap();
        assert_eq!(giant_copy.blocks_resident(), blk.resident());
        drop(giant_copy);
        assert_eq!(giant_room.held(), 0);

        // `sized::<Packed>` on a 2,000-row compressible table reports compressed `resident()` plus
        // in-flight `PAGE_SIZE` column staging (<< ~2 MB uncompressed sum) and rebuilds Ok at it.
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
        let staging_slack = CHUNK_TARGET * 2 + 2_048;
        let (sized_need, read) = sized::<Packed>(&compressible).unwrap();
        assert_eq!(read.rows, 2_000);
        assert!(
            sized_need >= expected_res && sized_need <= expected_res + staging_slack,
            "sized::<Packed> must return compressed resident + bounded PAGE_SIZE staging ({expected_res}..={}), not uncompressed ({sized_need})",
            expected_res + staging_slack
        );
        let comp_room = Arc::new(Capped::new(as_u64(sized_need)));
        let comp_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(2, comp_room.clone(), Box::new(|| 0))),
            comp_room.clone(),
        );
        comp_copy.rebuild(1, &compressible, 0).unwrap();
        assert_eq!(comp_copy.blocks_resident(), expected_res);
        drop(comp_copy);
        assert_eq!(comp_room.held(), 0);
    }

    /// W3C-2d R4/R6 (AC-CB.1.1, AC-CB.2.1, CLAUDE.md §2, `staging size`): exact `Chunk::compress`
    /// `sized::<Packed>` keeps live staging bounded to `<= PAGE_SIZE` (`<= 2 KiB` on immediate-flush
    /// 8×8,000 B tables) across every row and pass, computes exact compressed/raw resident + build
    /// peak, guarantees `Columns::<Packed>::rebuild` succeeds at `sized`, and handles variable-arity
    /// and `Columnar -> Opaque` transitions cleanly.
    #[test]
    fn w3c2d_sized_retains_zero_row_buffers_and_sizes_compressed_and_raw() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let run_sized_checked = |rows: &Rowset, max_live_limit: usize| -> (usize, Read, usize) {
            let mut max_live = 0usize;
            let mut max_pass = 0usize;
            let (need, read) = exact_packed_sized(rows, |pass, live| {
                max_pass = max_pass.max(pass);
                max_live = max_live.max(live);
                assert!(
                    live <= max_live_limit,
                    "pass {pass}: exact_packed_sized retained {live} B (limit {max_live_limit} B)"
                );
            })
            .unwrap();
            assert_eq!(sized::<Packed>(rows).unwrap(), (need, read));
            (need, read, max_pass + 1)
        };

        // 0. Empty table, 0-column canonical rows, and all-opaque rows match `resident()` exactly.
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
        let all_opaque: Rowset = (0u8..16)
            .map(|i| (vec![i], vec![0xff, 0x00, i, 0x55]))
            .collect();
        assert_eq!(
            sized::<Packed>(&all_opaque).unwrap().0,
            Packed::make(&all_opaque).unwrap().resident()
        );

        // 1. Exact `staging.rs size` shape: 8 columns × 8,000 B blobs across 16 rows. Every column
        // flushes immediately at `CHUNK_TARGET` (`PAGE_SIZE`), so all 8 columns finish in 1 pass
        // with `<= 2 KiB` retained live heap after every row.
        let wide_values = vec![Value::from_blob(vec![42u8; 8_000]); 8];
        let wide_rec = ImmutableRecord::from_values(wide_values.iter(), wide_values.len())
            .unwrap()
            .get_payload()
            .to_vec();
        let wide_rows: Rowset = (1u8..=16).map(|i| (vec![i], wide_rec.clone())).collect();
        let (wide_sized, wide_read, wide_passes) = run_sized_checked(&wide_rows, 2_048);
        assert_eq!(wide_passes, 1);
        assert_eq!(wide_read.rows, 16);
        assert!(
            wide_sized >= 64_000,
            "single-row peak on 8×8000 B row must be >= 64,000 B, got {wide_sized}"
        );

        // 2. `retry`-like 2,000-row compressible table: bounded `<= PAGE_SIZE + 512 B` live staging
        // and tight compressed build budget (NOT ~2 MB uncompressed).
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
        let (comp_est, comp_read, _) = run_sized_checked(&compressible, PAGE_SIZE + 512);
        let comp_actual = Packed::make(&compressible).unwrap().resident();
        let staging_slack = CHUNK_TARGET * 2 + 2_048;
        assert_eq!(comp_read.rows, 2_000);
        assert!(
            comp_est >= comp_actual && comp_est <= comp_actual + staging_slack,
            "compressible estimate {comp_est} outside [{comp_actual}, {}]",
            comp_actual + staging_slack
        );

        // 3. Incompressible deterministic random blobs: `sized::<Packed>` >= exact resident and
        // within bounded staging slack, with rebuild succeeding at `rand_est`.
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
        let (rand_est, _, _) = run_sized_checked(&random_rows, PAGE_SIZE + 512);
        let rand_actual = Packed::make(&random_rows).unwrap().resident();
        let rand_ceil = rand_actual + CHUNK_TARGET * 2 + 2_048;
        assert!(
            rand_est >= rand_actual && rand_est <= rand_ceil,
            "random incompressible estimate {rand_est} outside [{rand_actual}, {rand_ceil}]"
        );
        let rand_room = Arc::new(Capped::new(as_u64(rand_est)));
        let rand_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(3, rand_room.clone(), Box::new(|| 0))),
            rand_room.clone(),
        );
        rand_copy.rebuild(1, &random_rows, 0).unwrap();
        assert_eq!(rand_copy.blocks_resident(), rand_actual);
        drop(rand_copy);
        assert_eq!(rand_room.held(), 0);

        // 4. Variable arity + mixed `Columnar -> Opaque` fallback: bounded live staging, sound
        // build peak >= opaque resident, and rebuild succeeds at `mixed_est`.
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
        let (mixed_est, _, _) = run_sized_checked(&mixed, PAGE_SIZE + 512);
        let mixed_actual = Packed::make(&mixed).unwrap().resident();
        assert!(
            mixed_est >= mixed_actual,
            "mixed columnar->opaque est {mixed_est} < actual {mixed_actual}"
        );
        let mixed_room = Arc::new(Capped::new(as_u64(mixed_est)));
        let mixed_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(4, mixed_room.clone(), Box::new(|| 0))),
            mixed_room.clone(),
        );
        mixed_copy.rebuild(1, &mixed, 0).unwrap();
        assert_eq!(mixed_copy.blocks_resident(), mixed_actual);
        assert_eq!(mixed_copy.scan(1, &mixed).unwrap().0, mixed);
        drop(mixed_copy);
        assert_eq!(mixed_room.held(), 0);
    }

    /// W3C-2d R5/R6 (AC-CB.2.2, T-CB.2.1, `shipping_rebuy`, alternating arities): cross-row
    /// repeats within `CHUNK_TARGET` (`PAGE_SIZE`) chunks are sized with exact `Chunk::compress`,
    /// so a refused copy on alternating shipping descriptions resumes within feasible room and
    /// alternating variable-arity streams size tightly and rebuild `Ok` at their advertised cap.
    #[test]
    fn w3c2d_r5_cross_row_repeats_resume_and_size_alternating_arities() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            crate::storage::versioned::memory::reclaim_idle_credits();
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

        // 2. Alternating 1-byte arities across 65,535 rows (16 `PAGE_SIZE` arity chunks): bounded
        // near resident and rebuilds Ok at advertised cap.
        let alt_count = usize::from(u16::MAX);
        let r1 = ImmutableRecord::from_values([Value::from_i64(1)].iter(), 1)
            .unwrap()
            .get_payload()
            .to_vec();
        let r2 = ImmutableRecord::from_values([Value::from_i64(1), Value::from_i64(2)].iter(), 2)
            .unwrap()
            .get_payload()
            .to_vec();
        let alt_rows: Rowset = (0..alt_count)
            .map(|i| {
                let key = (i as u32).to_be_bytes().to_vec();
                let rec = if i % 2 == 0 { r1.clone() } else { r2.clone() };
                (key, rec)
            })
            .collect();
        let alt_actual = Packed::make(&alt_rows).unwrap().resident();
        let (alt_est, alt_read) = sized::<Packed>(&alt_rows).unwrap();
        assert_eq!(alt_read.rows, as_u64(alt_count));
        assert!(
            alt_est >= alt_actual && alt_est <= alt_actual + CHUNK_TARGET * 4,
            "alternating-arity estimate {alt_est} drifted from actual {alt_actual}"
        );
        let alt_room = Arc::new(Capped::new(as_u64(alt_est)));
        let alt_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(5, alt_room.clone(), Box::new(|| 0))),
            alt_room.clone(),
        );
        alt_copy.rebuild(1, &alt_rows, 0).unwrap();
        assert_eq!(alt_copy.blocks_resident(), alt_actual);
        drop(alt_copy);
        assert_eq!(alt_room.held(), 0);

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
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            crate::storage::versioned::memory::reclaim_idle_credits();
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

    /// W3C-2d R6 (AC-CB.2.2, T-CB.2.1, `shipping_services`, `sensor_metadata`, `resident_metadata`):
    /// exact `Chunk::compress`-based `Packed::sized` must (1) resume a refused 48-card shared-suffix
    /// shipping table within 128 KiB free where a fresh copy succeeds, (2) never wake a 2,000-row
    /// two-channel+metadata sensor table at `built - 1` bytes free, and (3) guarantee that
    /// `Columns::<Packed>::rebuild` at `Capped::new(sized)` succeeds with exact round-trip and zero
    /// leaked bytes on drop.
    #[test]
    fn w3c2d_r6_shipping_services_and_sensor_metadata_exact_sized() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            crate::storage::versioned::memory::reclaim_idle_credits();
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

        // 1. `shipping_services` (48 recurring shared-suffix descriptions): resumes at 128 KiB free.
        let setup_shipping_services = || {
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
                "INSERT INTO t SELECT value, printf('Shipping service %04d: dispatched from the regional warehouse with parcel tracking included and delivery confirmation sent by email.', value % 48) FROM generate_series(1, 2000)",
            )
            .unwrap();
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let (_cdb, control, cb) = setup_shipping_services();
        let (_tdb, test, tb) = setup_shipping_services();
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
        assert!(
            built.0 > 0,
            "fresh shipping_services build must fit 128 KiB"
        );
        assert!(
            waiting[0].bytes >= built.0 && waiting[0].bytes <= room,
            "shipping_services waiting_bytes={} outside [built={}, room={room}]",
            waiting[0].bytes,
            built.0
        );
        limit_room(&tb, &mut tight, room);
        let rebuys_before = st.copy_counts().rebuys;
        for _ in 0..3 {
            run_sum(&test);
        }
        assert!(
            st.copy_counts().rebuys > rebuys_before && st.copy_waiting().is_empty(),
            "refused shipping_services copy stalled at {room} B free: waiting={:?}",
            st.copy_waiting()
        );
        assert_eq!(st.copy_held(), built);

        // 2. `resident_metadata` (2,000 x (32B+32B+127B) packets): sized >= resident AND rebuild Ok.
        let make_metadata_packet = |state: &mut u64| {
            let mut next_byte = || {
                *state ^= *state << 13;
                *state ^= *state >> 7;
                *state ^= *state << 17;
                (*state >> 16) as u8
            };
            let channel: Vec<u8> = (0..32).map(|_| next_byte()).collect();
            let mut packet = channel.clone();
            packet.extend_from_slice(&channel);
            packet.extend((0..127).map(|_| next_byte()));
            packet
        };
        let mut state = 17u64;
        let meta_rows: Rowset = (0..2_000u64)
            .map(|n| {
                let packet = make_metadata_packet(&mut state);
                let rec = ImmutableRecord::from_values([Value::from_blob(packet)].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (n.to_be_bytes().to_vec(), rec)
            })
            .collect();
        let (meta_est, meta_read) = sized::<Packed>(&meta_rows).unwrap();
        let meta_actual = Packed::make(&meta_rows).unwrap().resident();
        assert_eq!(meta_read.rows, 2_000);
        assert!(
            meta_est >= meta_actual,
            "resident_metadata est {meta_est} < actual {meta_actual}"
        );
        let meta_room = Arc::new(Capped::new(as_u64(meta_est)));
        let meta_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(1, meta_room.clone(), Box::new(|| 0))),
            meta_room.clone(),
        );
        meta_copy
            .rebuild(1, &meta_rows, 0)
            .expect("rebuild at advertised sized::<Packed> budget must succeed");
        assert_eq!(meta_copy.blocks_resident(), meta_actual);
        assert_eq!(meta_copy.scan(1, &meta_rows).unwrap().0, meta_rows);
        drop(meta_copy);
        assert_eq!(meta_room.held(), 0);

        // 3. `sensor_metadata` SQL: zero early resume and zero retry rows at `built - 1`.
        let setup_sensor_metadata = || {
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
                let packet = make_metadata_packet(&mut st);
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
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let (_scdb, scontrol, _scb) = setup_sensor_metadata();
        let (_stdb, stest, stb) = setup_sensor_metadata();
        let ssc = scontrol.versioned_storage().unwrap();
        let sst = stest.versioned_storage().unwrap();
        let mut stight = 0u64;
        run_sum(&scontrol);
        run_sum(&stest);
        limit_room(&stb, &mut stight, 1_000);
        run_sum(&stest);
        assert_eq!(sst.copy_waiting().len(), 1);
        run_sum(&scontrol);
        let sbuilt = ssc.copy_held();
        assert!(sbuilt.0 > 0);
        assert!(
            sst.copy_waiting()[0].bytes >= sbuilt.0,
            "sensor_metadata waiting_bytes={} < control built={}",
            sst.copy_waiting()[0].bytes,
            sbuilt.0
        );
        limit_room(&stb, &mut stight, sbuilt.0 - 1);
        let before = sst.copy_counts();
        run_sum(&stest);
        let after = sst.copy_counts();
        assert_eq!(after.resumed, before.resumed);
        assert_eq!(after.rebuy_rows, before.rebuy_rows);
        limit_room(&stb, &mut stight, 1024 * 1024);
        run_sum(&stest);
        assert!(sst.copy_waiting().is_empty());
        assert_eq!(sst.copy_held(), sbuilt);
    }

    /// W3C-2d R6 (AC-CB.1.1, CLAUDE.md §2, `staging_build`): column staging capacity must never
    /// outrun granted bytes via uncharged `Vec` doubling, both on 8,000 B rows (flushing at
    /// `PAGE_SIZE`) and on sub-`PAGE_SIZE` rows before their first flush.
    #[test]
    fn w3c2d_r6_staging_build_never_retains_uncharged_vec_doubling() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        // 1. Exact `staging_build` fixture: 1 col x 8,000 B x 3 rows under 26,000 B cap.
        let rec_8k = ImmutableRecord::from_values([Value::from_blob(vec![42u8; 8_000])].iter(), 1)
            .unwrap()
            .get_payload()
            .to_vec();
        let rows_8k: Rowset = (1u8..=3).map(|i| (vec![i], rec_8k.clone())).collect();
        let mut making = PackedMaking::default();
        let mut granted = 0usize;
        for (k, v) in &rows_8k {
            let add = making.adds(k, v);
            granted += add;
            assert!(
                granted <= 26_000,
                "staging_build granted {granted} exceeded 26,000 B cap"
            );
            making.push(k, v);
            let saved = making.flush_full();
            granted -= saved;
            assert!(
                making.staging_capacity() <= granted,
                "staging_capacity {} exceeded granted {granted}",
                making.staging_capacity()
            );
        }
        let blk = making.done().unwrap();
        let cap = 26_000u64;
        let room = Arc::new(Capped::new(cap));
        let copy = Columns::<Packed>::new(
            Arc::new(Feed::new(1, room.clone(), Box::new(|| 0))),
            room.clone(),
        );
        copy.rebuild(1, &rows_8k, 0).unwrap();
        assert_eq!(copy.blocks_resident(), blk.resident());
        assert_eq!(copy.granted(), blk.resident());
        assert_eq!(copy.scan(1, &rows_8k).unwrap().0, rows_8k);
        drop(copy);
        assert_eq!(room.held(), 0);

        // 2. Sub-PAGE_SIZE unflushed rows: 1 col x 1,200 B x 3 rows (3,600 B < PAGE_SIZE).
        // Vec doubling must never allocate capacity past `granted`.
        let rec_1200 = ImmutableRecord::from_values([Value::from_blob(vec![7u8; 1_200])].iter(), 1)
            .unwrap()
            .get_payload()
            .to_vec();
        let rows_1200: Rowset = (1u8..=3).map(|i| (vec![i], rec_1200.clone())).collect();
        let mut sub_making = PackedMaking::default();
        let mut sub_granted = 0usize;
        for (k, v) in &rows_1200 {
            sub_granted += sub_making.adds(k, v);
            sub_making.push(k, v);
            sub_granted -= sub_making.flush_full();
            assert!(
                sub_making.staging_capacity() <= sub_granted,
                "sub-PAGE_SIZE staging_capacity {} exceeded granted {sub_granted}",
                sub_making.staging_capacity()
            );
        }
        let sub_blk = sub_making.done().unwrap();
        let (sub_est, _) = sized::<Packed>(&rows_1200).unwrap();
        assert!(sub_est >= sub_blk.resident());
        let sub_room = Arc::new(Capped::new(as_u64(sub_est)));
        let sub_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(2, sub_room.clone(), Box::new(|| 0))),
            sub_room.clone(),
        );
        sub_copy.rebuild(1, &rows_1200, 0).unwrap();
        assert_eq!(sub_copy.blocks_resident(), sub_blk.resident());
        assert_eq!(sub_copy.granted(), sub_blk.resident());
        drop(sub_copy);
        assert_eq!(sub_room.held(), 0);
    }

    /// W3C-2d R6 (AC-CB.1.1, AC-CB.2.1, CLAUDE.md §2): wide tables whose columns hold sub-`PAGE_SIZE`
    /// staging simultaneously (8 cols × 2,000 B, late-appearing variable-arity columns, and
    /// multi-pass `Columnar -> Opaque` fallback) must execute budgeted column-group passes keeping
    /// live staging `<= PAGE_SIZE` after every row callback, without double-counting `Read`, while
    /// producing exact `>= resident` sizing where `Columns::<Packed>::rebuild` succeeds at `sized`.
    #[test]
    fn w3c2d_r6_multipass_wide_sized_bounds_live_staging_within_page() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let check_multipass = |label: &str, rows: &Rowset| {
            let mut max_live = 0usize;
            let mut max_pass = 0usize;
            let (need, read) = exact_packed_sized(rows, |pass, live| {
                max_pass = max_pass.max(pass);
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(sized::<Packed>(rows).unwrap(), (need, read), "{label}");
            assert_eq!(
                read.rows,
                as_u64(rows.len()),
                "{label}: multi-pass must not double-count Read.rows"
            );
            assert!(
                max_pass >= 1,
                "{label}: fixture must trigger multi-pass (got 1 pass)"
            );
            assert!(
                max_live <= PAGE_SIZE + 512,
                "{label}: live staging {max_live} exceeded PAGE_SIZE + coding slack"
            );
            let actual = Packed::make(rows).unwrap().resident();
            assert!(
                need >= actual,
                "{label}: sized {need} < actual resident {actual}"
            );
            let room = Arc::new(Capped::new(as_u64(need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(9, room.clone(), Box::new(|| 0))),
                room.clone(),
            );
            copy.rebuild(1, rows, 0)
                .expect("rebuild at multi-pass sized budget must succeed");
            assert_eq!(copy.blocks_resident(), actual, "{label}");
            assert_eq!(copy.granted(), actual, "{label}");
            assert_eq!(copy.scan(1, rows).unwrap().0, *rows, "{label}");
            drop(copy);
            assert_eq!(room.held(), 0, "{label}");
        };

        // 1. Uniform 8 cols x 2,000 B blobs across 12 rows (16 KiB/row > PAGE_SIZE, sub-PAGE_SIZE
        // per column so columns stay staged across rows 0..1 before flushing on row 2).
        let vals_8x2k = vec![Value::from_blob(vec![0x5a; 2_000]); 8];
        let rec_8x2k = ImmutableRecord::from_values(vals_8x2k.iter(), vals_8x2k.len())
            .unwrap()
            .get_payload()
            .to_vec();
        let wide_2k: Rowset = (0u8..12).map(|i| (vec![i], rec_8x2k.clone())).collect();
        check_multipass("wide_8x2k", &wide_2k);

        // 2. Variable-arity late columns: rows 0..10 have 2 cols x 2,000 B, rows 10..15 widen to
        // 8 cols x 2,000 B (backfilling 10 NULLs on deferred columns), rows 15..20 narrow to 2 cols.
        let vals_2x2k = vec![Value::from_blob(vec![0x33; 2_000]); 2];
        let rec_2x2k = ImmutableRecord::from_values(vals_2x2k.iter(), vals_2x2k.len())
            .unwrap()
            .get_payload()
            .to_vec();
        let var_wide: Rowset = (0u8..20)
            .map(|i| {
                let rec = if (10..15).contains(&i) {
                    rec_8x2k.clone()
                } else {
                    rec_2x2k.clone()
                };
                (vec![i], rec)
            })
            .collect();
        check_multipass("var_wide_late_cols", &var_wide);

        // 3. Multi-pass Columnar -> Opaque mid-stream switch.
        let mut opaque_wide: Rowset = (0u8..5).map(|i| (vec![i], rec_8x2k.clone())).collect();
        opaque_wide.push((vec![5], vec![0xff, 0x00, 0xde, 0xad]));
        for i in 6u8..9 {
            opaque_wide.push((vec![i], rec_2x2k.clone()));
        }
        check_multipass("multipass_columnar_to_opaque", &opaque_wide);
    }

    /// W3C-2d R7 (AC-CB.2.2, `wide_sql`): multi-pass `Packed::sized` must compute a row-wise peak
    /// grant instead of summing independent staggered per-column peaks across rows, so a refused
    /// 8-column table with one 64,000 B blob on row `c+1` resumes in one shot at 128 KiB free
    /// where a fresh control copy succeeds.
    #[test]
    fn w3c2d_r7_staggered_wide_sql_resumes_at_128kib() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        use crate::io::MemoryIO;
        use crate::storage::versioned::{
            columns_sql::Rebuy,
            memory::{Capped, Source},
        };
        use crate::{ConnectOpts, Connection, Database, SqliteDialect, Value};

        let run_sum = |c: &Arc<Connection>| {
            let mut rows = 0usize;
            let mut stmt = c.prepare("SELECT SUM(id) FROM t").unwrap();
            stmt.run_with_row_callback(|row| {
                let values: Vec<_> = row.get_values().cloned().collect();
                assert_eq!(values, vec![Value::from_i64(24 * 25 / 2)]);
                rows += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(rows, 1);
        };
        let setup = || {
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
            let cols = (0..8)
                .map(|c| format!("v{c} BLOB"))
                .collect::<Vec<_>>()
                .join(", ");
            c.execute(format!(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, {cols}) COLUMNAR"
            ))
            .unwrap();
            let payloads = (0..8)
                .map(|c| {
                    format!(
                        "zeroblob(CASE WHEN value = {} THEN 64000 ELSE 1200 END)",
                        c + 1
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            c.execute(format!(
                "INSERT INTO t SELECT value, {payloads} FROM generate_series(1, 24)"
            ))
            .unwrap();
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            crate::storage::versioned::memory::reclaim_idle_credits();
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

        let (_cdb, control, cb) = setup();
        let (_tdb, test, tb) = setup();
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
        let requested = waiting[0].bytes;
        let room = 128 * 1024;
        limit_room(&cb, &mut normal, room);
        run_sum(&control);
        let built = sc.copy_held();
        assert!(built.0 > 0, "fresh build must succeed with 128 KiB free");
        assert!(
            requested >= built.0 && requested <= room,
            "staggered wide_sql waiting_bytes={requested} outside [built={}, room={room}]",
            built.0
        );
        limit_room(&tb, &mut tight, room);
        let rebuys_before = st.copy_counts().rebuys;
        run_sum(&test);
        assert!(
            st.copy_counts().rebuys > rebuys_before && st.copy_waiting().is_empty(),
            "refused staggered wide_sql copy did not resume in 1 shot at {room} B free: waiting={:?}",
            st.copy_waiting()
        );
        assert_eq!(st.copy_held(), built);
    }

    /// W3C-2d R7 (AC-CB.1.1, CLAUDE.md §2, `split-buffers`): when a column accumulates 1,025
    /// NULLs (`st_buf`) followed by a 2,049 B blob (`val_buf`) without crossing `PAGE_SIZE`,
    /// combined staging capacity and total live heap in `Packed::sized` must stay `<= PAGE_SIZE`
    /// across all 1,026 rows and every pass while preserving exact sizing and rebuild round-trip.
    #[test]
    fn w3c2d_r7_split_buffers_sized_stays_within_page_size() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let rows: Rowset = (0..1_026usize)
            .map(|i| {
                let vals: Vec<Value> = (0..8)
                    .map(|_| {
                        if i == 1_025 {
                            Value::from_blob(vec![7u8; 2_049])
                        } else {
                            Value::Null
                        }
                    })
                    .collect();
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                ((i as u64).to_be_bytes().to_vec(), rec)
            })
            .collect();

        let check_split = |label: &str, rows: &Rowset| {
            let mut max_live = 0usize;
            let mut max_pass = 0usize;
            let (need, read) = exact_packed_sized(rows, |pass, live| {
                max_pass = max_pass.max(pass);
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(sized::<Packed>(rows).unwrap(), (need, read), "{label}");
            assert_eq!(read.rows, 1_026, "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: split-buffers retained heap {max_live} exceeded PAGE_SIZE ({PAGE_SIZE}) across {} passes",
                max_pass + 1
            );

            let actual = Packed::make(rows).unwrap().resident();
            assert!(
                need >= actual,
                "{label}: sized {need} < actual resident {actual}"
            );
            let room = Arc::new(Capped::new(as_u64(need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(7, room.clone(), Box::new(|| 0))),
                room.clone(),
            );
            copy.rebuild(1, rows, 0)
                .expect("rebuild at split-buffers sized budget must succeed");
            assert_eq!(copy.blocks_resident(), actual, "{label}");
            assert_eq!(copy.granted(), actual, "{label}");
            assert_eq!(copy.scan(1, rows).unwrap().0, *rows, "{label}");
            drop(copy);
            assert_eq!(room.held(), 0, "{label}");
        };

        // 1. Exact `split-buffers` (8 cols: 1,025 NULLs then 2,049 B blob).
        check_split("split_8col_nulls_then_blob", &rows);

        // 2. Single-pass 1-column `split-buffers` (1,025 NULLs then 2,049 B blob).
        let rows_1col: Rowset = (0..1_026usize)
            .map(|i| {
                let val = if i == 1_025 {
                    Value::from_blob(vec![7u8; 2_049])
                } else {
                    Value::Null
                };
                let rec = ImmutableRecord::from_values([val].iter(), 1)
                    .unwrap()
                    .get_payload()
                    .to_vec();
                ((i as u64).to_be_bytes().to_vec(), rec)
            })
            .collect();
        check_split("split_1col_nulls_then_blob", &rows_1col);

        // 3. Reverse order (8 cols: 2,049 B blob on row 0, then 1,025 NULLs colliding with val_cap).
        let rows_rev: Rowset = (0..1_026usize)
            .map(|i| {
                let vals: Vec<Value> = (0..8)
                    .map(|_| {
                        if i == 0 {
                            Value::from_blob(vec![7u8; 2_049])
                        } else {
                            Value::Null
                        }
                    })
                    .collect();
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                ((i as u64).to_be_bytes().to_vec(), rec)
            })
            .collect();
        check_split("split_8col_blob_then_nulls", &rows_rev);
    }

    /// W3C-2d R8 (AC-CB.2.2, `aligned_sql`): multi-pass `Packed::sized` must NOT double-count
    /// flushed incompressible chunks against pre-flush row staging (`sum(M_j) + min(row_spike,
    /// sum(Delta_c))`), so a refused 8-column table with row 1 = `8 x zeroblob(1200)` and row 2 =
    /// `8 x random(12000)` resumes in one shot at 128 KiB free where a fresh control copy succeeds,
    /// while a simultaneous `8 x zeroblob(64000)` burst never underestimates its whole-row peak.
    #[test]
    fn w3c2d_r8_aligned_wide_sql_resumes_at_128kib() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        use crate::io::MemoryIO;
        use crate::storage::versioned::{
            columns_sql::Rebuy,
            memory::{Capped, Source},
        };
        use crate::types::ImmutableRecord;
        use crate::{ConnectOpts, Connection, Database, SqliteDialect, Value};
        use std::fmt::Write;

        let run_sum = |c: &Arc<Connection>| {
            let mut rows = 0usize;
            let mut stmt = c.prepare("SELECT SUM(id) FROM t").unwrap();
            stmt.run_with_row_callback(|row| {
                let values: Vec<_> = row.get_values().cloned().collect();
                assert_eq!(values, vec![Value::from_i64(24 * 25 / 2)]);
                rows += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(rows, 1);
        };
        let setup = || {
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
            let cols = (0..8)
                .map(|c| format!("v{c} BLOB"))
                .collect::<Vec<_>>()
                .join(", ");
            c.execute(format!(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, {cols}) COLUMNAR"
            ))
            .unwrap();
            let mut seed = 0x7241_d9e0_a572_dac1_u64;
            for id in 1..=24 {
                let mut fields = Vec::new();
                for _ in 0..8 {
                    if id == 2 {
                        let mut literal = String::from("X'");
                        for _ in 0..12_000 {
                            seed ^= seed << 13;
                            seed ^= seed >> 7;
                            seed ^= seed << 17;
                            write!(&mut literal, "{:02x}", (seed >> 24) as u8).unwrap();
                        }
                        literal.push('\'');
                        fields.push(literal);
                    } else if id == 1 {
                        fields.push("zeroblob(1200)".into());
                    } else {
                        fields.push("NULL".into());
                    }
                }
                c.execute(format!("INSERT INTO t VALUES ({id},{})", fields.join(",")))
                    .unwrap();
            }
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            crate::storage::versioned::memory::reclaim_idle_credits();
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

        let (_cdb, control, cb) = setup();
        let (_tdb, test, tb) = setup();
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
        let requested = waiting[0].bytes;
        let room = 128 * 1024;
        limit_room(&cb, &mut normal, room);
        run_sum(&control);
        let built = sc.copy_held();
        assert!(built.0 > 0, "fresh build must succeed with 128 KiB free");
        assert!(
            requested >= built.0 && requested <= room,
            "aligned_sql waiting_bytes={requested} outside [built={}, room={room}]",
            built.0
        );
        limit_room(&tb, &mut tight, room);
        let rebuys_before = st.copy_counts().rebuys;
        run_sum(&test);
        assert!(
            st.copy_counts().rebuys > rebuys_before && st.copy_waiting().is_empty(),
            "refused aligned_sql copy did not resume in 1 shot at {room} B free: waiting={:?}",
            st.copy_waiting()
        );
        assert_eq!(st.copy_held(), built);

        // Same-row compressible burst: 8 columns each flushing 64 KiB zeros simultaneously on row 1
        // must never underestimate the whole-row flush peak, so rebuild at `sized` always succeeds.
        let row0 =
            ImmutableRecord::from_values(vec![Value::from_blob(vec![0u8; 1_200]); 8].iter(), 8)
                .unwrap()
                .get_payload()
                .to_vec();
        let row1 =
            ImmutableRecord::from_values(vec![Value::from_blob(vec![0u8; 64_000]); 8].iter(), 8)
                .unwrap()
                .get_payload()
                .to_vec();
        let burst: Rowset = vec![
            (0u64.to_be_bytes().to_vec(), row0),
            (1u64.to_be_bytes().to_vec(), row1),
        ];
        let (burst_need, burst_read) = sized::<Packed>(&burst).unwrap();
        let burst_actual = Packed::make(&burst).unwrap().resident();
        assert_eq!(burst_read.rows, 2);
        assert!(
            burst_need >= burst_actual,
            "same-row 8x64KiB zero burst need={burst_need} < actual={burst_actual}"
        );
        let burst_room = Arc::new(Capped::new(as_u64(burst_need)));
        let burst_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(11, burst_room.clone(), Box::new(|| 0))),
            burst_room.clone(),
        );
        burst_copy
            .rebuild(1, &burst, 0)
            .expect("rebuild of same-row 8x64KiB burst at sized budget must succeed");
        assert_eq!(burst_copy.blocks_resident(), burst_actual);
        assert_eq!(burst_copy.granted(), burst_actual);
        assert_eq!(burst_copy.scan(1, &burst).unwrap().0, burst);
        drop(burst_copy);
        assert_eq!(burst_room.held(), 0);
    }

    /// W3C-2d R8 (AC-CB.1.1, CLAUDE.md §2, `page.rs`): `Packed::sized` must keep total retained
    /// heap strictly `<= PAGE_SIZE` (`4,096 B`) after every row callback across `null-2000`
    /// (O(1)-RAM multi-pass peak, zero `Vec<WindowState>`), `near-page` (`8 x blob(4090)` and
    /// `1 x blob(4090)`), `arity-tail` (4,092 alternating 2/3-col NULL rows and opaque switch),
    /// and growing/oversized keys.
    #[test]
    fn w3c2d_r8_wide_null_near_page_and_arity_tail_stay_within_page_size() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let key = |i: usize| (i as u64).to_be_bytes().to_vec();
        let rec = |vals: Vec<Value>| {
            ImmutableRecord::from_values(vals.iter(), vals.len())
                .unwrap()
                .get_payload()
                .to_vec()
        };
        let check = |label: &str, rows: &Rowset| {
            let mut max_live = 0usize;
            let mut max_pass = 0usize;
            let (need, read) = exact_packed_sized(rows, |pass, live| {
                max_pass = max_pass.max(pass);
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(sized::<Packed>(rows).unwrap(), (need, read), "{label}");
            assert_eq!(read.rows, as_u64(rows.len()), "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: retained heap {max_live} exceeded PAGE_SIZE ({PAGE_SIZE}) across {} passes",
                max_pass + 1
            );
            let actual = Packed::make(rows).unwrap().resident();
            assert!(
                need >= actual,
                "{label}: sized {need} < actual resident {actual}"
            );
            let room = Arc::new(Capped::new(as_u64(need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(12, room.clone(), Box::new(|| 0))),
                room.clone(),
            );
            copy.rebuild(1, rows, 0)
                .unwrap_or_else(|e| panic!("{label}: rebuild at sized {need} failed: {e:?}"));
            assert_eq!(copy.blocks_resident(), actual, "{label}");
            assert_eq!(copy.granted(), actual, "{label}");
            assert_eq!(copy.scan(1, rows).unwrap().0, *rows, "{label}");
            drop(copy);
            assert_eq!(room.held(), 0, "{label}");
        };

        // 1. `null-2000`: 1 row, 2,000 NULL columns.
        let null_2000 = vec![(key(0), rec(vec![Value::Null; 2_000]))];
        check("null-2000", &null_2000);

        // 2. `near-page`: 1 row, 8 x blob(4090) and 1 x blob(4090) with 8B and 500B keys.
        let near_page = vec![(key(0), rec(vec![Value::from_blob(vec![7u8; 4_090]); 8]))];
        check("near-page", &near_page);
        let near_page_1col = vec![(key(0), rec(vec![Value::from_blob(vec![7u8; 4_090])]))];
        check("near-page-1col", &near_page_1col);
        let mut big_key = key(0);
        big_key.resize(508, 0xaa);
        let near_page_1col_big_key = vec![(big_key, rec(vec![Value::from_blob(vec![7u8; 4_090])]))];
        check("near-page-1col-big-key", &near_page_1col_big_key);

        // 3. `arity-tail`: 4,092 alternating 2/3-col NULL rows, plus opaque switch after deferral.
        let arity_tail: Rowset = (0..4_092usize)
            .map(|i| {
                (
                    key(i),
                    rec(vec![Value::Null; if i % 2 == 0 { 2 } else { 3 }]),
                )
            })
            .collect();
        check("arity-tail", &arity_tail);
        let mut arity_tail_opaque = arity_tail;
        arity_tail_opaque.push((key(4_092), vec![3, 1, 15, 42, 128]));
        arity_tail_opaque.push((key(4_093), rec(vec![Value::Null; 2])));
        check("arity-tail-opaque-switch", &arity_tail_opaque);

        // 4. Giant 10 KiB keys stay within PAGE_SIZE because restart keys need not retain `prev`.
        let giant_keys: Rowset = (0..4usize)
            .map(|i| {
                let mut k = key(i);
                k.resize(10_000, i as u8);
                (k, rec(vec![Value::Null; 2]))
            })
            .collect();
        check("giant-keys", &giant_keys);
    }

    /// Measures the exact uncapped peak grant taken from a [`Source`] during a full
    /// `Columns::<Packed>::rebuild` (one block of all `rows`), alongside the final resident size.
    fn measure_uncapped_peak_grant(rows: &Rowset) -> (usize, usize) {
        use std::sync::atomic::{AtomicU64, Ordering};

        struct PeakSource {
            held: AtomicU64,
            peak: AtomicU64,
        }
        impl Source for PeakSource {
            fn take(&self, _what: &'static str, bytes: u64) -> Result<()> {
                let now = self.held.fetch_add(bytes, Ordering::SeqCst) + bytes;
                self.peak.fetch_max(now, Ordering::SeqCst);
                Ok(())
            }
            fn give(&self, bytes: u64) {
                self.held.fetch_sub(bytes, Ordering::SeqCst);
            }
            fn room(&self) -> Result<u64> {
                Ok(u64::MAX)
            }
        }

        let src = Arc::new(PeakSource {
            held: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        });
        let room: Arc<dyn Source> = src.clone();
        let copy =
            Columns::<Packed>::new(Arc::new(Feed::new(77, room.clone(), Box::new(|| 0))), room);
        copy.rebuild(1, rows, 0).unwrap();
        let resident = copy.blocks_resident();
        let peak = usize::try_from(src.peak.load(Ordering::SeqCst)).unwrap();
        drop(copy);
        assert_eq!(src.held.load(Ordering::SeqCst), 0);
        (peak, resident)
    }

    /// W3C-2d R9 (AC-CB.2.2, `replay_sparse.py` / `rev-w3c2d-r8-codex` P2): staggered sparse
    /// columns (64 rows x 32 nullable BLOB cols, each column holding 3,000 B zeros in two
    /// consecutive staggered rows) peak at ~11 KiB during an uncapped build; multi-pass
    /// `Packed::sized` must track row-coexisting peaks instead of summing disjoint per-column
    /// maxima (which produced 136,299 B > 131,072 B), so a refused copy rebuilds immediately at
    /// 128 KiB free.
    #[test]
    fn w3c2d_r9_staggered_sparse_sql_resumes_at_128kib() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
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
                assert_eq!(values, vec![Value::from_i64(64 * 65 / 2)]);
                rows += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(rows, 1);
        };
        let setup = || {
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
            let cols = (0..32)
                .map(|c| format!("v{c} BLOB"))
                .collect::<Vec<_>>()
                .join(", ");
            c.execute(format!(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, {cols}) COLUMNAR"
            ))
            .unwrap();
            let payloads = (0..32)
                .map(|c| {
                    format!(
                        "CASE WHEN value IN ({}, {}) THEN zeroblob(3000) ELSE NULL END",
                        2 * c + 1,
                        2 * c + 2
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            c.execute(format!(
                "INSERT INTO t SELECT value, {payloads} FROM generate_series(1, 64)"
            ))
            .unwrap();
            c.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, c, budget)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            crate::storage::versioned::memory::reclaim_idle_credits();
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

        let (_cdb, control, cb) = setup();
        let (_tdb, test, tb) = setup();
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
        let requested = waiting[0].bytes;
        let room = 128 * 1024;
        limit_room(&cb, &mut normal, room);
        run_sum(&control);
        let built = sc.copy_held();
        assert!(built.0 > 0, "fresh sparse build must succeed at 128 KiB");
        assert!(
            requested >= built.0 && requested <= 20_000,
            "staggered sparse waiting_bytes={requested} outside [built={}, 20_000]",
            built.0
        );
        limit_room(&tb, &mut tight, room);
        let rebuys_before = st.copy_counts().rebuys;
        for _ in 0..3 {
            run_sum(&test);
        }
        assert!(
            st.copy_counts().rebuys > rebuys_before && st.copy_waiting().is_empty(),
            "refused sparse copy stayed queued at {room} B free: waiting={:?}",
            st.copy_waiting()
        );
        assert_eq!(st.copy_held(), built);

        // Storage-level checks: forward rotate-16/32/48, reverse rotate-32 (adversarial popping),
        // rotate-32 + 2,000 NULL rows, and a 4,160-row staggered 64 KiB burst straddling coarse
        // buckets (proving span-zoom refinement collapses multi-bucket collisions to exact peak).
        let make_rotate =
            |cols: usize, reverse: bool, extra_null_rows: usize, blob_a: usize, blob_b: usize| {
                let total_rows = cols * 2 + extra_null_rows;
                (0..total_rows)
                    .map(|r| {
                        let vals: Vec<Value> = (0..cols)
                            .map(|c| {
                                let slot = if reverse { cols - 1 - c } else { c };
                                if r == 2 * slot {
                                    Value::from_blob(vec![0u8; blob_a])
                                } else if r == 2 * slot + 1 {
                                    Value::from_blob(vec![0u8; blob_b])
                                } else {
                                    Value::Null
                                }
                            })
                            .collect();
                        let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                            .unwrap()
                            .get_payload()
                            .to_vec();
                        ((r as u64).to_be_bytes().to_vec(), rec)
                    })
                    .collect::<Rowset>()
            };

        for (label, rows, max_need) in [
            (
                "rotate-16",
                make_rotate(16, false, 0, 3_000, 3_000),
                12_000usize,
            ),
            (
                "rotate-32",
                make_rotate(32, false, 0, 3_000, 3_000),
                15_000usize,
            ),
            (
                "rotate-48",
                make_rotate(48, false, 0, 3_000, 3_000),
                20_000usize,
            ),
            (
                "reverse-rotate-32",
                make_rotate(32, true, 0, 3_000, 3_000),
                15_000usize,
            ),
            (
                "rotate-32-plus-2000-nulls",
                make_rotate(32, false, 2_000, 4_090, 4_090),
                95_000usize,
            ),
            (
                "rotate-16-64k-straddling-4160-rows",
                make_rotate(16, false, 4_128, 4_090, 64_000),
                110_000usize,
            ),
        ] {
            let mut max_live = 0usize;
            let (need, read) = exact_packed_sized(&rows, |_, live| {
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(read.rows, as_u64(rows.len()), "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: live heap {max_live} exceeded PAGE_SIZE ({PAGE_SIZE})"
            );
            let (peak, resident) = measure_uncapped_peak_grant(&rows);
            assert!(
                need >= peak && need >= resident,
                "{label}: underestimate need={need} < peak={peak} / resident={resident}"
            );
            assert!(
                need <= max_need && need <= peak.saturating_add(PAGE_SIZE),
                "{label}: overestimate need={need} > min({max_need}, peak+PAGE_SIZE={}) (actual peak={peak})",
                peak.saturating_add(PAGE_SIZE)
            );
            let cap = Arc::new(Capped::new(as_u64(need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(81, cap.clone(), Box::new(|| 0))),
                cap.clone(),
            );
            copy.rebuild(1, &rows, 0)
                .unwrap_or_else(|e| panic!("{label}: rebuild at sized {need} failed: {e:?}"));
            assert_eq!(copy.blocks_resident(), resident, "{label}");
            assert_eq!(copy.scan(1, &rows).unwrap().0, rows, "{label}");
            drop(copy);
            assert_eq!(cap.held(), 0, "{label}");
        }
    }

    /// W3C-2d R9 (AC-CB.1.1, AC-CB.2.2, CLAUDE.md §2): simultaneous 32-column aligned flushes,
    /// wide growing tables (`0 -> 1 -> 50 -> 2,000` cols), opaque mid-stream switches, and 512
    /// seeded randomized tables must ALL keep row-end retained heap `<= PAGE_SIZE` (`4,096 B`)
    /// with ZERO grant underestimates against the uncapped build peak.
    #[test]
    fn w3c2d_r9_wide_simultaneous_and_seeded_matrix_zero_underestimates() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let key = |i: usize| (i as u64).to_be_bytes().to_vec();
        let rec = |vals: Vec<Value>| {
            ImmutableRecord::from_values(vals.iter(), vals.len())
                .unwrap()
                .get_payload()
                .to_vec()
        };
        let verify_table = |label: &str, rows: &Rowset| {
            let mut max_live = 0usize;
            let (need, read) = exact_packed_sized(rows, |_, live| {
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(sized::<Packed>(rows).unwrap(), (need, read), "{label}");
            assert_eq!(read.rows, as_u64(rows.len()), "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: retained heap {max_live} > PAGE_SIZE ({PAGE_SIZE})"
            );
            let (peak, resident) = measure_uncapped_peak_grant(rows);
            assert!(
                need >= peak && need >= resident,
                "{label}: UNDERESTIMATE need={need} < peak={peak} (resident={resident})"
            );
            let cap = Arc::new(Capped::new(as_u64(need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(82, cap.clone(), Box::new(|| 0))),
                cap.clone(),
            );
            copy.rebuild(1, rows, 0)
                .unwrap_or_else(|e| panic!("{label}: rebuild at {need} failed: {e:?}"));
            assert_eq!(copy.blocks_resident(), resident, "{label}");
            assert_eq!(copy.granted(), resident, "{label}");
            drop(copy);
            assert_eq!(cap.held(), 0, "{label}");
            (need, peak)
        };

        // 1. Simultaneous 32-column aligned flushes (compressible & incompressible).
        let mut rng = 0x51a7_9b3c_d4e2_f001_u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let rand_blob = |next: &mut dyn FnMut() -> u64, len: usize| -> Vec<u8> {
            (0..len).map(|_| (next() >> 24) as u8).collect()
        };
        let sim_32_incomp: Rowset = (0..6usize)
            .map(|r| {
                let vals: Vec<Value> = (0..32)
                    .map(|_| {
                        if r == 0 {
                            Value::from_blob(vec![0u8; 1_200])
                        } else if r == 1 {
                            Value::from_blob(rand_blob(&mut next_u64, 3_000))
                        } else {
                            Value::Null
                        }
                    })
                    .collect();
                (key(r), rec(vals))
            })
            .collect();
        let (sim_incomp_need, sim_incomp_peak) =
            verify_table("sim-32-incompressible", &sim_32_incomp);
        assert!(
            sim_incomp_need <= sim_incomp_peak.saturating_add(PAGE_SIZE),
            "sim-32-incompressible double-counted flush: need={sim_incomp_need} vs peak={sim_incomp_peak}"
        );

        let aligned_8_incomp: Rowset = (0..24usize)
            .map(|r| {
                let vals: Vec<Value> = (0..8)
                    .map(|_| {
                        if r == 0 {
                            Value::from_blob(vec![0u8; 1_200])
                        } else if r == 1 {
                            Value::from_blob(rand_blob(&mut next_u64, 12_000))
                        } else {
                            Value::Null
                        }
                    })
                    .collect();
                (key(r), rec(vals))
            })
            .collect();
        let (aligned_8_need, aligned_8_peak) =
            verify_table("aligned-8-incompressible", &aligned_8_incomp);
        assert!(
            aligned_8_need <= 131_072,
            "aligned-8-incompressible need={aligned_8_need} > 131,072 (peak={aligned_8_peak})"
        );

        let sim_32_comp: Rowset = (0..6usize)
            .map(|r| {
                let vals: Vec<Value> = (0..32)
                    .map(|_| {
                        if r <= 1 {
                            Value::from_blob(vec![0u8; 3_000])
                        } else {
                            Value::Null
                        }
                    })
                    .collect();
                (key(r), rec(vals))
            })
            .collect();
        verify_table("sim-32-compressible", &sim_32_comp);

        // 2. Growing widths 0 -> 1 -> 50 -> 2,000 + opaque switch variant.
        let widths = [0usize, 1, 50, 2_000, 1, 50];
        let late_width: Rowset = widths
            .iter()
            .enumerate()
            .map(|(i, &w)| (key(i), rec(vec![Value::Null; w])))
            .collect();
        verify_table("late-width-2000", &late_width);

        let mut late_switch = late_width;
        late_switch.push((key(widths.len()), vec![0xff, 0x00, 0xab, 0xcd]));
        late_switch.push((key(widths.len() + 1), rec(vec![Value::from_i64(7); 4])));
        verify_table("late-switch-2000", &late_switch);

        // 3. 512 deterministic seeded randomized tables across diverse shapes.
        for seed_idx in 0..512u64 {
            let mut s = 0x2026_1201_0000_0001_u64
                .wrapping_add(seed_idx.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let mut next = || {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s
            };
            let nrows = match seed_idx % 8 {
                0 => 1 + (next() as usize % 8),
                1 => 8 + (next() as usize % 40),
                2 => 32 + (next() as usize % 96),
                3 => 64 + (next() as usize % 200),
                _ => 4 + (next() as usize % 48),
            };
            let base_cols = match seed_idx % 6 {
                0 => 1 + (next() as usize % 4),
                1 => 8 + (next() as usize % 24),
                2 => 24 + (next() as usize % 48),
                _ => 2 + (next() as usize % 16),
            };
            let var_arity = seed_idx % 3 == 0;
            let opaque_row = if seed_idx % 7 == 0 && nrows > 2 {
                Some(1 + (next() as usize % (nrows - 1)))
            } else {
                None
            };
            let mut rows = Vec::with_capacity(nrows);
            for r in 0..nrows {
                let mut k = (r as u64).to_be_bytes().to_vec();
                match seed_idx % 5 {
                    0 => {}
                    1 => {
                        if r % 2 == 1 {
                            k.push(0x41);
                        }
                    }
                    2 => {
                        let extra = (next() as usize) % 64;
                        k.resize(8 + extra, (r & 0xff) as u8);
                    }
                    3 if r == 0 => {
                        k.resize(5_000, 0x55);
                    }
                    _ => {}
                }
                if opaque_row == Some(r) {
                    let len = 4 + (next() as usize % 64);
                    let mut raw = vec![0xffu8];
                    for _ in 1..len {
                        raw.push((next() >> 16) as u8);
                    }
                    rows.push((k, raw));
                    continue;
                }
                let ncols = if var_arity {
                    match next() % 5 {
                        0 => 0,
                        1 => base_cols / 2,
                        2 => base_cols + (next() as usize % 8),
                        _ => base_cols,
                    }
                } else {
                    base_cols
                };
                let mut vals = Vec::with_capacity(ncols);
                for c in 0..ncols {
                    let roll = next() % 100;
                    let v = if roll < 55 {
                        Value::Null
                    } else if roll < 70 {
                        Value::from_i64((next() as i64) % 10_000)
                    } else if roll < 80 {
                        let len = 1 + (next() as usize % 128);
                        Value::from_text("a".repeat(len))
                    } else if roll < 92 {
                        // Compressible blob (including staggered & near-page lengths).
                        let len = match next() % 4 {
                            0 => 300,
                            1 => 2_500,
                            2 => 4_090,
                            _ => 5_000,
                        };
                        if seed_idx % 4 == 0 && (r / 2) % base_cols.max(1) != c {
                            Value::Null
                        } else {
                            Value::from_blob(vec![(c & 0xff) as u8; len])
                        }
                    } else {
                        // Incompressible blob.
                        let len = match next() % 3 {
                            0 => 200,
                            1 => 1_800,
                            _ => 4_500,
                        };
                        let bytes: Vec<u8> = (0..len).map(|_| (next() >> 24) as u8).collect();
                        Value::from_blob(bytes)
                    };
                    vals.push(v);
                }
                rows.push((k, rec(vals)));
            }
            verify_table(&format!("seed-{seed_idx}"), &rows);
        }
    }

    /// W3C-2d R9 (`rev-w3c2d-r8-codex` P4): `KeySizer::advance` must reuse existing spare capacity
    /// when `retained_key_capacity + other_retained_buffers <= PAGE_SIZE`, eliminating per-row
    /// reallocation churn on alternating short keys (8,192 rows of 8B/9B keys => `<= 2` reallocs
    /// for both 0-col and 1-integer-col rows) while still shrinking to keep row-end heap
    /// `<= PAGE_SIZE` on large keys up to 16,384 B and near-page column buffers.
    #[test]
    fn w3c2d_r9_key_sizer_reuses_capacity_on_alternating_short_keys_and_bounds_large_keys() {
        use crate::types::{ImmutableRecord, Value};

        let run_alternating = |with_int_col: bool| -> (usize, usize, usize, usize) {
            let mut pass0 = ExactPass0::default();
            let mut peaks = MultiPassPeaks::new();
            let mut allocs = 0usize;
            let mut reallocs = 0usize;
            let mut deallocs = 0usize;
            let mut max_live = 0usize;
            let mut prev_ptr = pass0.keys.prev.as_ptr();
            let mut prev_cap = pass0.keys.prev.capacity();

            for i in 0..8_192u64 {
                let mut key = i.to_be_bytes().to_vec();
                if i % 2 == 1 {
                    key.push(b'x');
                }
                let row = if with_int_col {
                    ImmutableRecord::from_values([Value::from_i64(i as i64)].iter(), 1)
                        .unwrap()
                        .get_payload()
                        .to_vec()
                } else {
                    ImmutableRecord::from_values(std::iter::empty::<&Value>(), 0)
                        .unwrap()
                        .get_payload()
                        .to_vec()
                };
                pass0.push(&key, &row, &mut peaks, None);
                max_live = max_live.max(pass0.live_heap_bytes());
                let cur_ptr = pass0.keys.prev.as_ptr();
                let cur_cap = pass0.keys.prev.capacity();
                if cur_cap != prev_cap || (cur_cap > 0 && cur_ptr != prev_ptr) {
                    match (prev_cap == 0, cur_cap == 0) {
                        (true, false) => allocs += 1,
                        (false, true) => deallocs += 1,
                        (false, false) => reallocs += 1,
                        (true, true) => {}
                    }
                    prev_ptr = cur_ptr;
                    prev_cap = cur_cap;
                }
            }
            (allocs, reallocs, deallocs, max_live)
        };

        let (a0, r0, d0, live0) = run_alternating(false);
        assert!(
            r0 <= 2 && a0 <= 2 && d0 == 0,
            "0-col alternating 8B/9B keys churned: allocs={a0}, reallocs={r0}, deallocs={d0}"
        );
        assert!(live0 <= PAGE_SIZE, "0-col live={live0} > PAGE_SIZE");

        let (a1, r1, d1, live1) = run_alternating(true);
        assert!(
            r1 <= 2 && a1 <= 2 && d1 == 0,
            "1-int-col alternating 8B/9B keys churned: allocs={a1}, reallocs={r1}, deallocs={d1}"
        );
        assert!(live1 <= PAGE_SIZE, "1-int-col live={live1} > PAGE_SIZE");

        // Large keys (up to 16,384 B) followed by short keys + near-page column data must shrink
        // cleanly so total row-end retained heap stays <= PAGE_SIZE.
        let mut mixed_rows: Rowset = Vec::new();
        for (idx, klen, blen) in [
            (0usize, 3_500usize, 100usize),
            (1, 8, 3_900),
            (2, 9, 50),
            (3, 16_384, 4_090),
            (4, 8, 4_090),
            (5, 9, 4_090),
        ] {
            let mut k = (idx as u64).to_be_bytes().to_vec();
            k.resize(klen, (idx as u8).wrapping_add(1));
            let rec = ImmutableRecord::from_values([Value::from_blob(vec![0x55; blen])].iter(), 1)
                .unwrap()
                .get_payload()
                .to_vec();
            mixed_rows.push((k, rec));
        }
        let mut max_live = 0usize;
        let (need, read) = exact_packed_sized(&mixed_rows, |_, live| {
            max_live = max_live.max(live);
        })
        .unwrap();
        assert_eq!(read.rows, as_u64(mixed_rows.len()));
        assert!(
            max_live <= PAGE_SIZE,
            "large/short mixed keys exceeded PAGE_SIZE: {max_live}"
        );
        let (peak, resident) = measure_uncapped_peak_grant(&mixed_rows);
        assert!(
            need >= peak && need >= resident,
            "mixed keys underestimate need={need} < peak={peak} / resident={resident}"
        );
    }

    /// W3C-2d R10 (`rev-w3c2d-r9-codex` P2 `multi_burst_sql-r9`): separated groups of wide values
    /// (2 bursts, 3 bursts, 8 bursts, 64 bursts, dense all-bins-active >256-bin splits, opaque
    /// switch, variable arity, and 256 KiB thread stack) must all refine every active bucket
    /// without discarding secondary bursts into an unrefined coarse bound, so the SQL copy rebuilds
    /// at 131,072 B free while keeping row-end retained heap `<= PAGE_SIZE` and zero underestimates.
    #[test]
    fn w3c2d_r10_multi_burst_sql_and_storage_separated_peaks_resume_at_128kib() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        use crate::io::MemoryIO;
        use crate::storage::versioned::columns_sql::Rebuy;
        use crate::storage::versioned::memory::{Capped, Source};
        use crate::types::{ImmutableRecord, Value};
        use crate::{ConnectOpts, Connection, Database, SqliteDialect};

        let run_sql_burst_case = |label: &str, burst_starts: &[usize], max_waiting: u64| {
            let setup = || {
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
                let cols = (0..4)
                    .map(|c| format!("v{c} BLOB"))
                    .collect::<Vec<_>>()
                    .join(", ");
                c.execute(format!(
                    "CREATE TABLE t(id INTEGER PRIMARY KEY, {cols}) COLUMNAR"
                ))
                .unwrap();
                let payloads = (0..4)
                    .map(|c| {
                        let list = burst_starts
                            .iter()
                            .map(|s| format!("{}", s + c))
                            .collect::<Vec<_>>()
                            .join(",");
                        format!(
                            "CASE WHEN value IN ({list}) THEN zeroblob(64000) \
                             WHEN value = 1 AND {c} < 2 THEN zeroblob(3000) ELSE NULL END"
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                c.execute(format!(
                    "INSERT INTO t SELECT value, {payloads} FROM generate_series(1, 4160)"
                ))
                .unwrap();
                c.versioned_storage()
                    .unwrap()
                    .quiesce_background_checkpoint();
                (db, c, budget)
            };

            let run_sum = |c: &Arc<Connection>| {
                let mut rows = 0usize;
                let mut stmt = c.prepare("SELECT SUM(id) FROM t").unwrap();
                stmt.run_with_row_callback(|row| {
                    let values: Vec<_> = row.get_values().cloned().collect();
                    assert_eq!(values, vec![Value::from_i64(4160 * 4161 / 2)]);
                    rows += 1;
                    Ok(())
                })
                .unwrap();
                assert_eq!(rows, 1);
            };

            let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
                crate::storage::versioned::memory::reclaim_idle_credits();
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

            let (_cdb, control, cb) = setup();
            let (_tdb, test, tb) = setup();
            let sc = control.versioned_storage().unwrap();
            let st = test.versioned_storage().unwrap();
            let mut normal = 0u64;
            let mut tight = 0u64;

            run_sum(&control);
            run_sum(&test);
            limit_room(&tb, &mut tight, 1_000);
            run_sum(&test);

            let waiting = st.copy_waiting();
            assert_eq!(waiting.len(), 1, "{label}: expected queued copy");
            let requested = waiting[0].bytes;
            let room = 131_072u64;

            limit_room(&cb, &mut normal, room);
            run_sum(&control);
            let built = sc.copy_held();
            assert!(built.0 > 0, "{label}: fresh build must succeed at {room} B");
            assert!(
                requested >= built.0 && requested <= max_waiting,
                "{label}: waiting_bytes={requested} outside [built={}, {max_waiting}]",
                built.0
            );

            limit_room(&tb, &mut tight, room);
            let rebuys_before = st.copy_counts().rebuys;
            for _ in 0..3 {
                run_sum(&test);
            }
            assert!(
                st.copy_counts().rebuys > rebuys_before && st.copy_waiting().is_empty(),
                "{label}: refused copy stayed queued at {room} B free: waiting={:?}",
                st.copy_waiting()
            );
            assert_eq!(st.copy_held(), built, "{label}");
        };

        // 1. Exact `multi_burst_sql-r9` 2-burst SQL repro, single-burst control, and 3-burst SQL.
        run_sql_burst_case("sql-2-burst", &[129, 3905], 98_000);
        run_sql_burst_case("sql-1-burst-control", &[3905], 98_000);
        run_sql_burst_case("sql-3-burst", &[129, 2049, 3905], 105_000);

        // 2. Storage-level multi-burst cases: 2, 3, 8, 64 separated bursts + dense >256-bin split
        //    + reverse-column multi-burst + variable-arity + opaque switch.
        let make_bursts = |nrows: usize,
                           cols: usize,
                           burst_starts: &[usize],
                           blob_len: usize,
                           reverse: bool|
         -> Rowset {
            let mut rows = Vec::with_capacity(nrows);
            for r in 0..nrows {
                let mut vals = vec![Value::Null; cols];
                if r == 0 && cols >= 2 {
                    vals[0] = Value::from_blob(vec![0u8; 3_000]);
                    vals[1] = Value::from_blob(vec![0u8; 3_000]);
                }
                for &start in burst_starts {
                    if r >= start && r < start + cols {
                        let offset = r - start;
                        let col = if reverse { cols - 1 - offset } else { offset };
                        vals[col] = Value::from_blob(vec![0u8; blob_len]);
                    }
                }
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                rows.push(((r as u64).to_be_bytes().to_vec(), rec));
            }
            rows
        };

        let verify_exact = |label: &str, rows: &Rowset, allow_slack: usize| {
            let mut max_live = 0usize;
            let (need, read) = exact_packed_sized(rows, |_, live| {
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(sized::<Packed>(rows).unwrap(), (need, read), "{label}");
            assert_eq!(read.rows, as_u64(rows.len()), "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: live heap {max_live} > PAGE_SIZE ({PAGE_SIZE})"
            );
            let (peak, resident) = measure_uncapped_peak_grant(rows);
            let exact = peak.max(resident);
            assert!(
                need >= exact,
                "{label}: UNDERESTIMATE need={need} < exact={exact} (peak={peak}, resident={resident})"
            );
            assert!(
                need <= exact.saturating_add(allow_slack),
                "{label}: OVERESTIMATE need={need} > exact+slack={} (exact={exact})",
                exact.saturating_add(allow_slack)
            );
            let cap = Arc::new(Capped::new(as_u64(need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(83, cap.clone(), Box::new(|| 0))),
                cap.clone(),
            );
            copy.rebuild(1, rows, 0)
                .unwrap_or_else(|e| panic!("{label}: rebuild at {need} failed: {e:?}"));
            assert_eq!(copy.blocks_resident(), resident, "{label}");
            assert_eq!(copy.scan(1, rows).unwrap().0, *rows, "{label}");
            drop(copy);
            assert_eq!(cap.held(), 0, "{label}");
        };

        let bursts_2 = make_bursts(4_160, 4, &[128, 3_904], 64_000, false);
        verify_exact("storage-2-burst", &bursts_2, 0);

        let bursts_3 = make_bursts(4_160, 4, &[128, 2_048, 3_904], 64_000, false);
        verify_exact("storage-3-burst", &bursts_3, 0);

        let starts_8: Vec<usize> = (0..8).map(|i| 16 + i * 512).collect();
        let bursts_8 = make_bursts(4_160, 4, &starts_8, 64_000, false);
        verify_exact("storage-8-burst", &bursts_8, 0);

        let starts_64: Vec<usize> = (0..64).map(|i| 16 + i * 64).collect();
        let bursts_64 = make_bursts(4_160, 4, &starts_64, 16_000, false);
        verify_exact("storage-64-burst", &bursts_64, 0);

        let bursts_reverse = make_bursts(4_160, 4, &[128, 3_904], 64_000, true);
        verify_exact("storage-2-burst-reverse", &bursts_reverse, 0);

        // Dense >HALF_PEAK_BUCKETS active-bin split test: 260 coarse bins exceed floor,
        // exercising `ActiveSplit::Split` and deferred-bound pruning on 4,160 rows.
        let starts_dense: Vec<usize> = (1..260).map(|b| b * 16).collect();
        let bursts_dense = make_bursts(4_160, 4, &starts_dense, 64_000, false);
        verify_exact("storage-dense-260-bins-split", &bursts_dense, 0);

        // Multi-burst + opaque switch after second burst.
        let mut bursts_opaque = bursts_2;
        bursts_opaque.push(((4_160u64).to_be_bytes().to_vec(), vec![0xff, 0x01, 0x02]));
        verify_exact("storage-2-burst-opaque", &bursts_opaque, 0);

        // Run multi-burst + dense-split sizing on a strict 256 KiB thread stack (zero recursion).
        let stack_rows = bursts_dense;
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let (need, read) = sized::<Packed>(&stack_rows).unwrap();
                assert_eq!(read.rows, as_u64(stack_rows.len()));
                let (peak, resident) = measure_uncapped_peak_grant(&stack_rows);
                assert_eq!(need, peak.max(resident));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// W3C-2d R10 (`rev-w3c2d-r9-codex` P4 `review-key_reallocs 1`): public `sized::<Packed>`
    /// must bound `KeySizer::advance` reallocations to `<= 2` across Pass 0 AND every refinement
    /// pass for 0-col, 1-integer-constant-col (`vec![2, 9]`), and 1-integer-varying-col rows with
    /// 8,192 alternating 8B/9B keys while preserving `<= PAGE_SIZE` live heap and zero underestimates.
    #[test]
    fn w3c2d_r10_public_sized_key_reallocs_bounded_on_zero_and_one_col() {
        use crate::types::{ImmutableRecord, Value};

        let check_case = |label: &str, rows: &Rowset| {
            KEY_SIZER_REALLOCS.with(|c| c.set(0));
            let (need, read) = sized::<Packed>(rows).unwrap();
            let reallocs = KEY_SIZER_REALLOCS.with(|c| c.get());
            assert_eq!(read.rows, as_u64(rows.len()), "{label}");
            assert!(
                reallocs <= 2,
                "{label}: public sized::<Packed> triggered {reallocs} KeySizer reallocs (> 2)"
            );
            let mut max_live = 0usize;
            let (need2, _) = exact_packed_sized(rows, |_, live| {
                max_live = max_live.max(live);
            })
            .unwrap();
            assert_eq!(need, need2, "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: live heap {max_live} > PAGE_SIZE ({PAGE_SIZE})"
            );
            let (peak, resident) = measure_uncapped_peak_grant(rows);
            assert!(
                need >= peak && need >= resident,
                "{label}: underestimate need={need} < peak={peak} / resident={resident}"
            );
        };

        let make_alt = |row_fn: &dyn Fn(u64) -> Vec<u8>| -> Rowset {
            (0..8_192u64)
                .map(|i| {
                    let mut k = i.to_be_bytes().to_vec();
                    if i % 2 == 1 {
                        k.push(0);
                    }
                    (k, row_fn(i))
                })
                .collect()
        };

        // 0 columns (canonical empty record `[1]`).
        let rows_0col = make_alt(&|_| vec![1]);
        check_case("0-col-alternating-8b-9b", &rows_0col);

        // 1 integer column constant `1` (canonical record `[2, 9]`, exact `review-key_reallocs 1`).
        let rows_1col_const = make_alt(&|_| vec![2, 9]);
        check_case("1-int-const-alternating-8b-9b", &rows_1col_const);

        // 1 integer column varying `i` (forces multi-pass + refinement).
        let rows_1col_var = make_alt(&|i| {
            ImmutableRecord::from_values([Value::from_i64(i as i64)].iter(), 1)
                .unwrap()
                .get_payload()
                .to_vec()
        });
        check_case("1-int-var-alternating-8b-9b", &rows_1col_var);

        // Alternating 8B/9B keys preceded by a 16,384 B restart key.
        let mut rows_large_prefix = rows_1col_const;
        rows_large_prefix[0].0 = vec![0u8; 16_384];
        check_case("1-int-large-restart-plus-alternating", &rows_large_prefix);
    }

    /// W3C-2d R10: verifies `ActiveMask` rank/select round-trips, `partition_active_bins`
    /// optimality/disjointness (including ties and `usize::MAX`), `active_row_bounds` overflow
    /// safety at `usize::MAX`, stack footprint bounds, later-pass `Interrupt` propagation during
    /// compaction refinement, multi-level dense splits, and 64 seeded long multi-burst tables.
    #[test]
    fn w3c2d_r10_compaction_invariants_interrupts_and_seeded_multi_burst() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        // 1. Bounded stack footprint (zero heap in MultiPassPeaks & DFS stack).
        assert!(
            std::mem::size_of::<MultiPassPeaks>() <= 2 * PAGE_SIZE + 16,
            "MultiPassPeaks grew: {}",
            std::mem::size_of::<MultiPassPeaks>()
        );
        assert!(
            std::mem::size_of::<[CompactFrame; MAX_COMPACT_DEPTH]>() <= 3 * PAGE_SIZE,
            "CompactFrame stack grew: {}",
            std::mem::size_of::<[CompactFrame; MAX_COMPACT_DEPTH]>()
        );

        // 2. ActiveMask rank/select/lowest/highest round-trip on sparse and boundary bits.
        let sample_bins = [
            0usize,
            1,
            63,
            64,
            65,
            127,
            128,
            255,
            256,
            PEAK_BUCKETS - 2,
            PEAK_BUCKETS - 1,
        ];
        let mut words = [0u64; MASK_WORDS];
        for &b in &sample_bins {
            ActiveMask::set_word_bit(&mut words, b);
        }
        let mask = ActiveMask::from_words(words);
        assert_eq!(usize::from(mask.count), sample_bins.len());
        assert_eq!(mask.lowest_bin(), Some(0));
        assert_eq!(mask.highest_bin(), Some(PEAK_BUCKETS - 1));
        for (expected_rank, &b) in sample_bins.iter().enumerate() {
            assert!(mask.contains(b));
            assert_eq!(mask.rank(b), expected_rank);
            assert_eq!(mask.select(expected_rank), Some(b));
        }
        assert!(!mask.contains(2));
        assert_eq!(mask.select(sample_bins.len()), None);

        // 3. partition_active_bins across None, All, and Split (ties, top-heavy, usize::MAX).
        let verify_split = |label: &str, bins: &[usize; PEAK_BUCKETS], best_exact: usize| {
            let expected_active: Vec<usize> = bins
                .iter()
                .enumerate()
                .filter_map(|(b, &v)| (v > best_exact).then_some(b))
                .collect();
            match partition_active_bins(bins, best_exact) {
                ActiveSplit::None => {
                    assert!(expected_active.is_empty(), "{label}: missed active bins");
                }
                ActiveSplit::All(m) => {
                    assert!(
                        !expected_active.is_empty() && expected_active.len() <= HALF_PEAK_BUCKETS,
                        "{label}: unexpected All for {} active",
                        expected_active.len()
                    );
                    assert_eq!(usize::from(m.count), expected_active.len(), "{label}");
                    for &b in &expected_active {
                        assert!(m.contains(b), "{label}: missing bin {b}");
                    }
                }
                ActiveSplit::Split {
                    primary,
                    deferred,
                    deferred_upper,
                } => {
                    assert!(
                        expected_active.len() > HALF_PEAK_BUCKETS,
                        "{label}: unexpected Split for {} active",
                        expected_active.len()
                    );
                    let def_mask = ActiveMask::from_words(deferred);
                    assert_eq!(usize::from(primary.count), HALF_PEAK_BUCKETS, "{label}");
                    assert_eq!(
                        usize::from(primary.count) + usize::from(def_mask.count),
                        expected_active.len(),
                        "{label}"
                    );
                    let mut min_primary = usize::MAX;
                    let mut max_deferred = 0usize;
                    for (b, &v) in bins.iter().enumerate() {
                        let in_p = primary.contains(b);
                        let in_d = def_mask.contains(b);
                        assert!(!(in_p && in_d), "{label}: overlapping bin {b}");
                        if v > best_exact {
                            assert!(in_p || in_d, "{label}: dropped active bin {b}");
                        } else {
                            assert!(!in_p && !in_d, "{label}: included inactive bin {b}");
                        }
                        if in_p {
                            min_primary = min_primary.min(v);
                        }
                        if in_d {
                            max_deferred = max_deferred.max(v);
                        }
                    }
                    assert_eq!(deferred_upper, max_deferred, "{label}");
                    assert!(
                        min_primary >= deferred_upper && deferred_upper > best_exact,
                        "{label}: non-optimal split min_primary={min_primary}, deferred_upper={deferred_upper}"
                    );
                }
            }
        };

        verify_split("all-zero", &[0; PEAK_BUCKETS], 0);
        let mut all_equal = [264_273usize; PEAK_BUCKETS];
        verify_split("all-equal", &all_equal, 100_000);
        all_equal[0] = usize::MAX;
        all_equal[PEAK_BUCKETS - 1] = usize::MAX - 1;
        verify_split("usize-max-extremes", &all_equal, 100_000);
        let mut count_257 = [0usize; PEAK_BUCKETS];
        for (i, slot) in count_257.iter_mut().enumerate().take(HALF_PEAK_BUCKETS + 1) {
            *slot = if i == 0 { 300_000 } else { 200_000 };
        }
        verify_split("top-heavy-257", &count_257, 100_000);
        let mut mono = [0usize; PEAK_BUCKETS];
        for (i, slot) in mono.iter_mut().enumerate() {
            *slot = 10_000 + i * 7;
        }
        verify_split("monotonic-all", &mono, 5_000);

        // 4. active_row_bounds at usize::MAX with highest bit set at MAX_COMPACT_DEPTH.
        let mut top_words = [0u64; MASK_WORDS];
        ActiveMask::set_word_bit(&mut top_words, PEAK_BUCKETS - 1);
        let top_frame = CompactFrame {
            active: ActiveMask::from_words(top_words),
            deferred: [0; MASK_WORDS],
            deferred_upper: 0,
            shift: u32::try_from(MAX_COMPACT_DEPTH).unwrap(),
        };
        let (lo_bound, hi_bound) = active_row_bounds(0, usize::MAX, &[top_frame]);
        assert_eq!(hi_bound, usize::MAX);
        assert!(lo_bound < hi_bound);

        // 5. Later-pass LimboError::Interrupt propagation during compaction refinement.
        struct InterruptOnPass {
            rows: Rowset,
            fail_on_pass: usize,
            passes: std::cell::Cell<usize>,
        }
        impl Rows for InterruptOnPass {
            fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
                self.rows.get(key)
            }
            fn all(&self) -> Result<Rowset> {
                self.rows.all()
            }
            fn each(&self, f: &mut RowSink<'_>) -> Result<()> {
                let p = self.passes.get() + 1;
                self.passes.set(p);
                if p == self.fail_on_pass {
                    return Err(crate::LimboError::Interrupt);
                }
                self.rows.each(f)
            }
        }
        let burst_rows: Rowset = (0..4_160usize)
            .map(|r| {
                let mut vals = vec![Value::Null; 4];
                if r == 0 {
                    vals[0] = Value::from_blob(vec![0u8; 3_000]);
                    vals[1] = Value::from_blob(vec![0u8; 3_000]);
                }
                for start in [128usize, 3_904] {
                    if r >= start && r < start + 4 {
                        vals[r - start] = Value::from_blob(vec![0u8; 64_000]);
                    }
                }
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                ((r as u64).to_be_bytes().to_vec(), rec)
            })
            .collect();
        // First measure total passes, then inject Interrupt on the final refinement pass.
        let counter = InterruptOnPass {
            rows: burst_rows.clone(),
            fail_on_pass: usize::MAX,
            passes: std::cell::Cell::new(0),
        };
        let _ = sized::<Packed>(&counter).unwrap();
        let total_passes = counter.passes.get();
        assert!(
            total_passes >= 5,
            "expected refinement passes, got {total_passes}"
        );
        let failing = InterruptOnPass {
            rows: burst_rows,
            fail_on_pass: total_passes,
            passes: std::cell::Cell::new(0),
        };
        assert!(matches!(
            sized::<Packed>(&failing),
            Err(crate::LimboError::Interrupt)
        ));

        // 6. Dense 100%-bursts-every-4-rows (1,040 bursts across 4,160 rows -> multi-level splits).
        let dense_all: Rowset = (0..4_160usize)
            .map(|r| {
                let mut vals = vec![Value::Null; 4];
                if r == 0 {
                    vals[0] = Value::from_blob(vec![0u8; 3_000]);
                    vals[1] = Value::from_blob(vec![0u8; 3_000]);
                } else {
                    vals[r % 4] = Value::from_blob(vec![0u8; 16_000]);
                }
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                ((r as u64).to_be_bytes().to_vec(), rec)
            })
            .collect();
        let mut max_live = 0usize;
        let (need, read) = exact_packed_sized(&dense_all, |_, live| {
            max_live = max_live.max(live);
        })
        .unwrap();
        assert_eq!(read.rows, 4_160);
        assert!(max_live <= PAGE_SIZE);
        let (peak, resident) = measure_uncapped_peak_grant(&dense_all);
        assert_eq!(need, peak.max(resident));

        // 7. 64 seeded long multi-burst tables (600..2,000 rows, 2..8 separated bursts,
        //    variable arity, opaque switches, alternating keys) -> zero underestimates.
        for seed in 0..64u64 {
            let mut s =
                0x5eed_10a0_c0de_0001_u64.wrapping_add(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let mut next = || {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s
            };
            let nrows = 600 + (next() as usize % 1_400);
            let ncols = 3 + (next() as usize % 6);
            let nbursts = 2 + (next() as usize % 7);
            let var_arity = seed % 3 == 0;
            let opaque_row = if seed % 4 == 0 {
                Some(nrows - 1 - (next() as usize % 32))
            } else {
                None
            };
            let mut bursts = Vec::with_capacity(nbursts);
            for _ in 0..nbursts {
                bursts.push(2 + (next() as usize % nrows.saturating_sub(ncols + 4).max(1)));
            }
            let blob_len = 8_000 + (next() as usize % 24_000);
            let mut rows = Vec::with_capacity(nrows);
            for r in 0..nrows {
                let mut k = (r as u64).to_be_bytes().to_vec();
                if r % 2 == 1 {
                    k.push(b'z');
                }
                if opaque_row == Some(r) {
                    rows.push((k, vec![0xff, 0x01, 0x02, 0x03]));
                    continue;
                }
                let width = if var_arity && r % 17 == 0 {
                    ncols / 2
                } else {
                    ncols
                };
                let mut vals = vec![Value::Null; width];
                if r == 0 && width >= 2 {
                    vals[0] = Value::from_blob(vec![0u8; 3_000]);
                    vals[1] = Value::from_blob(vec![0u8; 3_000]);
                }
                for &bstart in &bursts {
                    if r >= bstart && r < bstart + width {
                        let c = r - bstart;
                        vals[c] = Value::from_blob(vec![(c as u8).wrapping_add(1); blob_len]);
                    }
                }
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                rows.push((k, rec));
            }
            let mut live_peak = 0usize;
            let (est, rd) = exact_packed_sized(&rows, |_, live| {
                live_peak = live_peak.max(live);
            })
            .unwrap();
            assert_eq!(rd.rows, as_u64(rows.len()), "multi-burst seed-{seed}");
            assert!(
                live_peak <= PAGE_SIZE,
                "multi-burst seed-{seed}: live={live_peak} > PAGE_SIZE"
            );
            let (pk, res) = measure_uncapped_peak_grant(&rows);
            let exact = pk.max(res);
            assert!(
                est >= exact,
                "multi-burst seed-{seed}: UNDERESTIMATE est={est} < exact={exact}"
            );
            assert!(
                est <= exact.saturating_add(PAGE_SIZE),
                "multi-burst seed-{seed}: OVERESTIMATE est={est} > exact+PAGE_SIZE={}",
                exact.saturating_add(PAGE_SIZE)
            );
            let cap = Arc::new(Capped::new(as_u64(est)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(84, cap.clone(), Box::new(|| 0))),
                cap.clone(),
            );
            copy.rebuild(1, &rows, 0)
                .unwrap_or_else(|e| panic!("multi-burst seed-{seed}: rebuild at {est}: {e:?}"));
            assert_eq!(copy.blocks_resident(), res, "multi-burst seed-{seed}");
            drop(copy);
            assert_eq!(cap.held(), 0, "multi-burst seed-{seed}");
        }
    }

    /// W3C-2d R11 (`rev-w3c2d-r10-codex` P3 `single_peak`): refining the highest-bound peak bin
    /// first must prune lower coarse bins immediately so a 4,160-row single early burst uses
    /// `<= 35` scans on 16 columns and `<= 67` scans on 32 columns (matching R9) while returning
    /// the exact independently measured grant and keeping retained heap `<= PAGE_SIZE`.
    #[test]
    fn w3c2d_r11_single_early_burst_scan_count_bounded_by_highest_first() {
        use crate::types::{ImmutableRecord, Value};
        use std::cell::Cell;

        struct CountingRows {
            rows: Rowset,
            passes: Cell<usize>,
            visits: Cell<usize>,
        }
        impl Rows for CountingRows {
            fn each(&self, sink: &mut RowSink<'_>) -> Result<()> {
                self.passes.set(self.passes.get() + 1);
                for (key, row) in &self.rows {
                    self.visits.set(self.visits.get() + 1);
                    sink(key, row)?;
                }
                Ok(())
            }
            fn all(&self) -> Result<Rowset> {
                self.rows.all()
            }
            fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>> {
                Rows::get(&self.rows, k)
            }
        }

        for (width, start, extra, max_passes) in [
            (16usize, 16usize, 16_384usize, 35usize),
            (32usize, 32usize, 131_072usize, 67usize),
        ] {
            let mut builder = PackedMaking::default();
            let mut held = 0usize;
            let mut peak = 0usize;
            let rows: Rowset = (0..4_160usize)
                .map(|r| {
                    let v: Vec<Value> = (0..width)
                        .map(|c| {
                            if r == start + c {
                                Value::from_blob(vec![
                                    99u8;
                                    64_000
                                        + if c == width - 1 { extra } else { 0 }
                                ])
                            } else if r == 0 && c < 2 {
                                Value::from_blob(vec![99u8; 3_000])
                            } else {
                                Value::Null
                            }
                        })
                        .collect();
                    let k = (r as u64).to_be_bytes().to_vec();
                    let row = ImmutableRecord::from_values(v.iter(), width)
                        .unwrap()
                        .get_payload()
                        .to_vec();
                    let grant = held + builder.adds(&k, &row);
                    peak = peak.max(grant);
                    builder.push(&k, &row);
                    held = grant - builder.flush_full();
                    (k, row)
                })
                .collect();
            let actual = peak.max(held + builder.ends());

            let input = CountingRows {
                rows,
                passes: Cell::new(0),
                visits: Cell::new(0),
            };
            let mut max_live = 0usize;
            let (estimate, read) = exact_packed_sized(&input, |_, live| {
                max_live = max_live.max(live);
            })
            .unwrap();
            let passes = input.passes.get();
            assert_eq!(read.rows, 4_160, "width={width}");
            assert_eq!(estimate, actual, "width={width}: exact peak mismatch");
            assert!(
                max_live <= PAGE_SIZE,
                "width={width}: live heap {max_live} > PAGE_SIZE ({PAGE_SIZE})"
            );
            assert!(
                passes <= max_passes,
                "width={width}: scan count regressed to {passes} (> {max_passes})"
            );
        }
    }

    /// W3C-2d R11 (`rev-w3c2d-r10-codex` P4 `deferred_rows`): when the true peak row lies
    /// strictly inside the deferred sibling half of `ActiveSplit::Split`, `sized::<Packed>` must
    /// execute deferred-sibling backtracking (`DEFERRED_REPLAYS > 0`), return the exact
    /// independently measured grant (`264,279 B`), keep live heap `<= PAGE_SIZE`, stay within a
    /// 256 KiB stack, and propagate `LimboError::Interrupt` on every single pass.
    #[test]
    fn w3c2d_r11_deferred_sibling_winner_replays_backtracking_and_propagates_interrupts() {
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};
        use std::cell::Cell;

        #[derive(Default)]
        struct GrantOracle {
            maker: PackedMaking,
            held: usize,
        }
        impl GrantOracle {
            fn step(&mut self, k: &[u8], v: &[u8]) -> usize {
                let pre = self.held + self.maker.adds(k, v);
                self.maker.push(k, v);
                self.held = pre - self.maker.flush_full();
                pre
            }
        }
        let record = |v: &[Value]| -> Vec<u8> {
            ImmutableRecord::from_values(v.iter(), v.len())
                .unwrap()
                .get_payload()
                .to_vec()
        };

        struct InterruptibleRows {
            rows: Rowset,
            passes: Cell<usize>,
            interrupt_on: Cell<usize>,
        }
        impl Rows for InterruptibleRows {
            fn each(&self, s: &mut RowSink<'_>) -> Result<()> {
                let next = self.passes.get() + 1;
                self.passes.set(next);
                if next == self.interrupt_on.get() {
                    return Err(LimboError::Interrupt);
                }
                self.rows.each(s)
            }
            fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>> {
                Rows::get(&self.rows, k)
            }
            fn all(&self) -> Result<Rowset> {
                self.rows.all()
            }
        }

        // Exact `deferred_rows_r10 1024 1 262144 700 2048` shape.
        let (n, wide, special, special_len) = (1_024usize, 262_144usize, 700usize, 2_048usize);
        let mut full = GrantOracle::default();
        let mut keys = GrantOracle::default();
        let mut cols: [GrantOracle; 2] = std::array::from_fn(|_| GrantOracle::default());
        let mut timeline = Vec::with_capacity(n);
        let mut rows = Rowset::with_capacity(n);
        let mut row_peak = 0usize;
        for row in 0..n {
            let len = wide.saturating_sub(full.held).max(1);
            let values: Vec<Value> = (0..2)
                .map(|c| {
                    if row == 0 {
                        Value::from_blob(vec![11u8; 3_000])
                    } else if row == special && c == row % 2 {
                        Value::from_blob(vec![9u8; len + special_len])
                    } else if row % 2 == c {
                        Value::from_blob(vec![7u8; len])
                    } else {
                        Value::Null
                    }
                })
                .collect();
            let k = (row as u64).to_be_bytes();
            let key = keys.step(&k, &record(&[]));
            let mut part = [key, 0, 0];
            for c in 0..2 {
                part[c + 1] = cols[c].step(&k, &record(&values[c..=c])) - key;
            }
            let payload = record(&values);
            let sum = full.step(&k, &payload);
            assert_eq!(sum, part.iter().sum::<usize>());
            row_peak = row_peak.max(sum);
            timeline.push(part);
            rows.push((k.to_vec(), payload));
        }
        let floor = full.held + full.maker.ends();
        let exact = floor.max(row_peak);
        let width = n.next_power_of_two() / PEAK_BUCKETS;
        let mut bins: Vec<(usize, usize, usize)> = timeline
            .chunks(width)
            .enumerate()
            .map(|(idx, g)| {
                let upper = (0..3)
                    .map(|c| g.iter().map(|x| x[c]).max().unwrap())
                    .sum::<usize>();
                let actual = g.iter().map(|x| x.iter().sum::<usize>()).max().unwrap();
                (upper, idx, actual)
            })
            .filter(|t| t.0 > floor)
            .collect();
        bins.sort_unstable_by(|a, b| b.cmp(a));
        let split = bins.len().min(HALF_PEAK_BUCKETS);
        let primary_peak = bins[..split].iter().map(|t| t.2).max().unwrap_or(0);
        let deferred_peak = bins[split..].iter().map(|t| t.2).max().unwrap_or(0);
        assert!(
            deferred_peak > floor.max(primary_peak) && deferred_peak == exact,
            "fixture must place winning row in deferred half: floor={floor}, primary={primary_peak}, deferred={deferred_peak}, exact={exact}"
        );

        let input = InterruptibleRows {
            rows: rows.clone(),
            passes: Cell::new(0),
            interrupt_on: Cell::new(0),
        };
        DEFERRED_REPLAYS.with(|c| c.set(0));
        let mut max_live = 0usize;
        let (estimated, read) = exact_packed_sized(&input, |_, live| {
            max_live = max_live.max(live);
        })
        .unwrap();
        let replays = DEFERRED_REPLAYS.with(|c| c.get());
        let total_passes = input.passes.get();
        assert_eq!(read.rows, as_u64(n));
        assert_eq!(estimated, exact);
        assert!(
            replays > 0,
            "expected genuine deferred-sibling replay, got {replays}"
        );
        assert!(
            max_live <= PAGE_SIZE,
            "live heap {max_live} > PAGE_SIZE ({PAGE_SIZE})"
        );
        assert_eq!(sized::<Packed>(&rows).unwrap().0, exact);

        // Rebuild cleanly at the exact published grant and round-trip every row.
        let cap = Arc::new(Capped::new(as_u64(exact)));
        let copy = Columns::<Packed>::new(
            Arc::new(Feed::new(91, cap.clone(), Box::new(|| 0))),
            cap.clone(),
        );
        copy.rebuild(1, &rows, 0)
            .expect("rebuild at deferred-winner exact grant must succeed");
        assert_eq!(copy.scan(1, &rows).unwrap().0, rows);
        drop(copy);
        assert_eq!(cap.held(), 0);

        // Verify LimboError::Interrupt propagates on every pass (including deferred replay).
        for pass in 1..=total_passes {
            input.passes.set(0);
            input.interrupt_on.set(pass);
            assert!(
                matches!(sized::<Packed>(&input), Err(LimboError::Interrupt)),
                "pass {pass}/{total_passes} did not propagate Interrupt"
            );
            assert_eq!(input.passes.get(), pass);
        }

        // Verify strict 256 KiB stack budget on the deferred-winner shape.
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                DEFERRED_REPLAYS.with(|c| c.set(0));
                let (need, rd) = sized::<Packed>(&rows).unwrap();
                assert_eq!(rd.rows, as_u64(n));
                assert_eq!(need, exact);
                assert!(DEFERRED_REPLAYS.with(|c| c.get()) > 0);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// W3C-2d R11 (`sized_for_retry` invariants): verifies that `sized_for_retry` keeps public
    /// `sized::<Packed>` uncapped while keeping retained heap `<= PAGE_SIZE`, fitting inside a
    /// 256 KiB stack, staying `>= final_resident`, rebuilding cleanly at `sized_for_retry`, and
    /// tracking pressure-compacted builds on wide uniform and heterogeneous tables.
    #[test]
    fn w3c2d_r11_sized_for_retry_bounded_heap_stack_and_heterogeneous_compaction() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        use crate::storage::versioned::memory::Capped;
        use crate::types::{ImmutableRecord, Value};

        let verify_retry = |label: &str, rows: &Rowset, max_retry: usize| {
            let mut max_live = 0usize;
            let (retry_need, retry_read) = exact_packed_sized_for_retry(rows, |_, live| {
                max_live = max_live.max(live);
            })
            .unwrap();
            let (pub_need, pub_read) = sized::<Packed>(rows).unwrap();
            let (uncapped_peak, uncompacted_res) = measure_uncapped_peak_grant(rows);
            assert_eq!(retry_read, pub_read, "{label}");
            assert_eq!(pub_need, uncapped_peak.max(uncompacted_res), "{label}");
            assert!(
                max_live <= PAGE_SIZE,
                "{label}: sized_for_retry live heap {max_live} > PAGE_SIZE ({PAGE_SIZE})"
            );
            assert!(
                retry_need >= uncompacted_res && retry_need <= pub_need,
                "{label}: retry_need={retry_need} outside [{uncompacted_res}, {pub_need}]"
            );
            assert!(
                retry_need <= max_retry,
                "{label}: retry_need={retry_need} exceeded {max_retry} (pub_need={pub_need})"
            );

            // Fresh build at `retry_need` must succeed with pressure compaction.
            let cap = Arc::new(Capped::new(as_u64(retry_need)));
            let copy = Columns::<Packed>::new(
                Arc::new(Feed::new(92, cap.clone(), Box::new(|| 0))),
                cap.clone(),
            );
            copy.rebuild(1, rows, 0).unwrap_or_else(|e| {
                panic!("{label}: rebuild at retry_need={retry_need} failed: {e:?}")
            });
            assert_eq!(copy.scan(1, rows).unwrap().0, *rows, "{label}");
            drop(copy);
            assert_eq!(cap.held(), 0, "{label}");

            // Fresh build at `retry_need / 2` must NOT succeed (half-grant invariant).
            let half = retry_need / 2;
            let half_cap = Arc::new(Capped::new(as_u64(half)));
            let half_copy = Columns::<Packed>::new(
                Arc::new(Feed::new(93, half_cap.clone(), Box::new(|| 0))),
                half_cap.clone(),
            );
            assert!(
                matches!(
                    half_copy.rebuild(1, rows, 0),
                    Err(LimboError::MemoryBudget(_))
                ),
                "{label}: fresh build succeeded at half={half} (retry_need={retry_need})"
            );
            drop(half_copy);
            assert_eq!(half_cap.held(), 0, "{label}");
        };

        // 1. 64 rows x 64x100B zero BLOBs (`pressure_sql 64 64 100`).
        let wide_64: Rowset = (0..64u64)
            .map(|r| {
                let mut vals = vec![Value::Null];
                vals.extend((0..64).map(|_| Value::from_blob(vec![0u8; 100])));
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (r.to_be_bytes().to_vec(), rec)
            })
            .collect();
        verify_retry("pressure-64x64x100", &wide_64, 131_072);

        // 2. 64 rows x 16x100B zero BLOBs (`pressure_sql 64 16 100`).
        let wide_16: Rowset = (0..64u64)
            .map(|r| {
                let mut vals = vec![Value::Null];
                vals.extend((0..16).map(|_| Value::from_blob(vec![0u8; 100])));
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (r.to_be_bytes().to_vec(), rec)
            })
            .collect();
        verify_retry("pressure-64x16x100", &wide_16, 34_077);

        // 3. Heterogeneous columns: col 0 heavy (500B zeros/row) + 32 light NULL cols across 1,200 rows.
        let hetero: Rowset = (0..1_200u64)
            .map(|r| {
                let mut vals = Vec::with_capacity(33);
                vals.push(Value::from_blob(vec![0u8; 500]));
                vals.extend((0..32).map(|_| Value::Null));
                let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (r.to_be_bytes().to_vec(), rec)
            })
            .collect();
        verify_retry("heterogeneous-1heavy-32light", &hetero, 75_000);

        // 4. Combo: 64 wide compressible cols + staggered 64 KiB bursts (256 rows and 1,024 rows)
        //    exercising disjoint-peak `refine_best_compact_level` alongside wide pressure compaction.
        let make_combo = |nrows: u64, b1: u64, b2: u64| -> Rowset {
            (0..nrows)
                .map(|r| {
                    let mut vals: Vec<Value> = (0..64)
                        .map(|c| {
                            let in_b1 = r >= b1 && r < b1 + 4 && c == (r - b1) as usize;
                            let in_b2 = r >= b2 && r < b2 + 4 && c == (r - b2) as usize;
                            if in_b1 || in_b2 {
                                Value::from_blob(vec![0u8; 64_000])
                            } else {
                                Value::from_blob(vec![0u8; 100])
                            }
                        })
                        .collect();
                    vals.insert(0, Value::Null);
                    let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
                        .unwrap()
                        .get_payload()
                        .to_vec();
                    (r.to_be_bytes().to_vec(), rec)
                })
                .collect()
        };
        let combo_256 = make_combo(256, 32, 200);
        verify_retry("combo-256-64wide-plus-2bursts", &combo_256, 250_000);
        let combo_1024 = make_combo(1_024, 128, 800);
        verify_retry("combo-1024-64wide-plus-2bursts", &combo_1024, 400_000);

        // 5. Verify `sized_for_retry` fits inside a strict 256 KiB thread stack.
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let (need, rd) = sized_for_retry(&wide_64).unwrap();
                assert_eq!(rd.rows, 64);
                assert!(need <= 131_072);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn p2_eval_encoded_int_filter_and_validate_columnar_wire_bound_row_counts() {
        // 1. Direct `eval_encoded_int_filter` rejects `len > max_rows` before resizing `out_mask`.
        for hostile_len in [1usize << 61, 16_777_216usize, 101usize] {
            let mut enc = ColEncoded {
                codec: ColCodec::FastLanes,
                len: hostile_len,
                valid: None,
                tree: ColTree {
                    nodes: vec![ColNode::IntOne {
                        value: 7,
                        len: hostile_len,
                    }],
                },
            };
            let mut out_mask = Vec::new();
            let mut bitmask_buf = Vec::new();
            let mut unpack_buf = Vec::new();
            let err = eval_encoded_int_filter(
                &mut enc,
                100,
                IntFilterOp::Eq,
                7,
                &mut out_mask,
                &mut bitmask_buf,
                &mut unpack_buf,
            );
            assert!(
                matches!(err, Err(LimboError::Corrupt(_))),
                "eval_encoded_int_filter must reject IntOne len={hostile_len} > 100, got {err:?}"
            );
            assert!(
                out_mask.is_empty() && out_mask.capacity() == 0,
                "out_mask must not allocate when eval_encoded_int_filter rejects hostile length"
            );

            // Width-0 IntPacked hostile length must also be refused before any allocation.
            let mut enc_packed = ColEncoded {
                codec: ColCodec::FastLanes,
                len: hostile_len,
                valid: None,
                tree: ColTree {
                    nodes: vec![ColNode::IntPacked(ColPacked {
                        layout: ColLayout::Interleaved,
                        width: 0,
                        base: 7,
                        len: hostile_len,
                        words: Vec::new(),
                    })],
                },
            };
            let err = eval_encoded_int_filter(
                &mut enc_packed,
                100,
                IntFilterOp::Eq,
                7,
                &mut out_mask,
                &mut bitmask_buf,
                &mut unpack_buf,
            );
            assert!(
                matches!(err, Err(LimboError::Corrupt(_))),
                "eval_encoded_int_filter must reject Packed len={hostile_len} > 100, got {err:?}"
            );
            assert!(out_mask.is_empty() && out_mask.capacity() == 0);
        }

        // 2. Direct `validate_columnar_wire` rejects IntDelta excess length, DblDecimal out-of-bounds
        //    patch index, duplicate child references, and orphan nodes.
        {
            // IntDelta with deltas.len = 200 > header len = 100.
            let mut wire = vec![COL_KIND_INT];
            push_leb(&mut wire, 100);
            push_leb(&mut wire, 1);
            wire.push(NODE_INT_DELTA);
            wire.push(1); // Interleaved
            wire.push(0); // width = 0
            push_u64_le(&mut wire, 0);
            push_leb(&mut wire, 200);
            for _ in 0..col_pack::delta_bases(200) {
                push_u64_le(&mut wire, 0);
            }
            assert!(matches!(
                validate_columnar_wire(&wire, 100),
                Err(LimboError::Corrupt(_))
            ));
        }
        {
            // DblDecimal with patch row_idx == len (out of bounds).
            let mut wire = vec![COL_KIND_REAL];
            push_leb(&mut wire, 4);
            push_leb(&mut wire, 3);
            wire.push(NODE_DBL_DECIMAL);
            push_leb(&mut wire, 1);
            push_leb(&mut wire, 2);
            push_leb(&mut wire, 1); // 1 patch
            push_leb(&mut wire, 4); // row_idx == len (OOB)
            push_u64_le(&mut wire, 1.0f64.to_bits());
            wire.push(NODE_INT_ONE);
            push_u64_le(&mut wire, 1);
            push_leb(&mut wire, 4);
            wire.push(NODE_INT_ONE);
            push_u64_le(&mut wire, 0);
            push_leb(&mut wire, 4);
            assert!(matches!(
                validate_columnar_wire(&wire, 4),
                Err(LimboError::Corrupt(_))
            ));
        }
        {
            // Duplicate child node reference (`values == lengths == 1`) with orphan node 2.
            let mut wire = vec![COL_KIND_INT];
            push_leb(&mut wire, 4);
            push_leb(&mut wire, 3);
            wire.push(NODE_INT_RLE);
            push_leb(&mut wire, 4);
            push_leb(&mut wire, 1);
            push_leb(&mut wire, 1);
            wire.push(NODE_INT_ONE);
            push_u64_le(&mut wire, 1);
            push_leb(&mut wire, 1);
            wire.push(NODE_INT_ONE);
            push_u64_le(&mut wire, 4);
            push_leb(&mut wire, 1);
            assert!(matches!(
                validate_columnar_wire(&wire, 4),
                Err(LimboError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn p4_columnar_chunk_decode_preserves_codec_error_detail() {
        // Hostile IntRle with zero-length run passes wire validation and fails during cascade
        // decode with a specific `CodecError`; both chunk decompression and encoded int filter
        // must surface the `CodecError` cause detail inside `LimboError::Corrupt`.
        let mut wire = vec![COL_KIND_INT];
        push_leb(&mut wire, 4); // header len
        push_leb(&mut wire, 3); // 3 nodes: root + values + lengths
        wire.push(NODE_INT_RLE);
        push_leb(&mut wire, 4); // rle len
        push_leb(&mut wire, 1); // values node
        push_leb(&mut wire, 2); // lengths node
        wire.push(NODE_INT_ONE);
        push_u64_le(&mut wire, 42);
        push_leb(&mut wire, 1);
        wire.push(NODE_INT_ONE);
        push_u64_le(&mut wire, 0); // zero-length run -> CodecError::Corrupt(...)
        push_leb(&mut wire, 1);

        let (_, mut enc) = decode_columnar_wire(&wire, 4).unwrap();
        let expected_detail = enc.decode().unwrap_err().to_string();
        assert!(!expected_detail.is_empty());

        let mut raw_out = Vec::new();
        let err = decompress_columnar_chunk_to_raw(&wire, 4, &mut raw_out).unwrap_err();
        let LimboError::Corrupt(msg) = err else {
            panic!("expected Corrupt from decompress_columnar_chunk_to_raw, got {err:?}");
        };
        assert!(
            msg.contains(&expected_detail),
            "decompress error `{msg}` must carry CodecError detail `{expected_detail}`"
        );

        let mut out_mask = Vec::new();
        let mut bitmask_buf = Vec::new();
        let mut unpack_buf = Vec::new();
        let filter_err = eval_encoded_int_filter(
            &mut enc,
            4,
            IntFilterOp::Eq,
            42,
            &mut out_mask,
            &mut bitmask_buf,
            &mut unpack_buf,
        )
        .unwrap_err();
        let LimboError::Corrupt(filter_msg) = filter_err else {
            panic!("expected Corrupt from eval_encoded_int_filter, got {filter_err:?}");
        };
        assert!(
            filter_msg.contains(&expected_detail),
            "filter error `{filter_msg}` must carry CodecError detail `{expected_detail}`"
        );

        // Wrap the same hostile columnar chunk inside a 4-row Packed v2 block to exercise
        // `visit_column` and `rows` (scan paths).
        let mut block_wire = PACKED_V2_TAG.to_vec();
        push_leb(&mut block_wire, 4); // n = 4 rows
        let mut keys = Vec::new();
        for k in 1u8..=4u8 {
            push_leb(&mut keys, 0); // shared prefix length
            push_leb(&mut keys, 1); // rest length
            keys.push(k);
        }
        push_leb(&mut block_wire, keys.len());
        block_wire.extend_from_slice(&keys);
        push_leb(&mut block_wire, 1);
        block_wire.push(1); // first key
        push_leb(&mut block_wire, 1);
        block_wire.push(4); // last key
        block_wire.push(1); // Payload::Columnar
        push_leb(&mut block_wire, 1); // 1 column
        push_leb(&mut block_wire, 1); // 1 chunk
        block_wire.push(2); // Chunk::Columnar
        push_leb(&mut block_wire, wire.len());
        block_wire.extend_from_slice(&wire);
        block_wire.push(0); // has_arities = 0

        let blk = Packed::decode(&block_wire, &mut 0).unwrap();
        let LimboError::Corrupt(visit_msg) = blk.visit_column(0, &mut |_, _| Ok(())).unwrap_err()
        else {
            panic!("expected Corrupt from visit_column");
        };
        assert!(
            visit_msg.contains(&expected_detail),
            "visit_column error `{visit_msg}` must carry CodecError detail `{expected_detail}`"
        );
        let LimboError::Corrupt(rows_msg) = blk.rows(&mut |_, _, _| Ok(true)).unwrap_err() else {
            panic!("expected Corrupt from rows");
        };
        assert!(
            rows_msg.contains(&expected_detail),
            "rows error `{rows_msg}` must carry CodecError detail `{expected_detail}`"
        );
    }

    /// Verifies (`AC-CS.3.1`, `no-picked-constants`): `try_compress_text_columnar_to_fit` derives
    /// dictionary eligibility from `crates/columnar/src/cascade.rs`'s `Scheme::Dict` vs
    /// `Scheme::Raw` cost model and `max_total` instead of a fixed `rows / 2` cutoff, encoding
    /// cost-effective dictionaries above `rows / 2` distinct strings while yielding to LZ4 on
    /// high-cardinality text chunks and round-tripping bit-exact in every case.
    #[test]
    fn w16d_text_dict_cutoff_derived_from_cascade_cost_and_lz4_footprint() {
        fn build_raw_text_chunk(strings: &[&str]) -> Vec<u8> {
            let mut st_buf = Vec::new();
            let mut val_buf = Vec::new();
            for s in strings {
                let st = (s.len() as u64) * 2 + 13;
                push_sqlite_varint(&mut st_buf, st);
                val_buf.extend_from_slice(s.as_bytes());
            }
            let mut raw = Vec::new();
            push_leb(&mut raw, st_buf.len());
            raw.extend_from_slice(&st_buf);
            raw.extend_from_slice(&val_buf);
            raw
        }

        // Case 1: 55 distinct 40-byte strings across 100 rows (> rows/2!) where 45 rows repeat
        // earlier distinct entries and no intra-string redundancy favors LZ4 over StrDict.
        let mut dict_above_half: Vec<String> = Vec::with_capacity(100);
        for i in 0..55usize {
            let mut s = String::with_capacity(40);
            let mut x = (i as u64)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .wrapping_add(1);
            for _ in 0..40 {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let ch = b'a' + ((x >> 33) % 26) as u8;
                s.push(ch as char);
            }
            dict_above_half.push(s);
        }
        for i in 0..45usize {
            dict_above_half.push(dict_above_half[i].clone());
        }
        let refs1: Vec<&str> = dict_above_half.iter().map(String::as_str).collect();
        let raw1 = build_raw_text_chunk(&refs1);
        let dict_only1 = try_compress_text_columnar_to_fit(&raw1, raw1.len() - 1)
            .expect("cascade cost model must admit cost-effective StrDict above rows/2");
        let mut decoded1 = Vec::new();
        decompress_columnar_chunk_to_raw(&dict_only1, refs1.len(), &mut decoded1).unwrap();
        assert_eq!(decoded1, raw1);
        let chosen1 = Chunk::compress_column(raw1.clone());
        assert!(chosen1.as_bytes().len() < raw1.len());

        // Case 2: High-cardinality structured text chunk (~4 KiB, matching items.name in 1M bench)
        // — compare LZ4, full cascade (StrFsst), and chosen chunk sizes, verifying exact round-trip.
        let high_card: Vec<String> = (0..220usize)
            .map(|i| format!("item-order-record-{i:06}"))
            .collect();
        let refs2: Vec<&str> = high_card.iter().map(String::as_str).collect();
        let raw2 = build_raw_text_chunk(&refs2);
        let lz4_2 = Chunk::compress_to_fit(&raw2, raw2.len() - 1).unwrap();
        let (_, col2) = try_parse_columnar_chunk(&raw2).unwrap();
        let fsst_enc2 = amphora_columnar::encode(ColCodec::BtrBlocks, &col2).unwrap();
        let fsst_wire2 = encode_columnar_wire(COL_KIND_TEXT, &fsst_enc2).unwrap();
        let chosen2 = Chunk::compress_column(raw2.clone());
        assert!(
            matches!(chosen2, Chunk::Lz4(_)),
            "high-cardinality structured text should pick LZ4"
        );
        let mut decoded2 = Vec::new();
        chosen2.decompress_into(refs2.len(), &mut decoded2).unwrap();
        assert_eq!(decoded2, raw2);

        // Case 3: High-cardinality English-like prose chunk (~4 KiB) — compare LZ4 vs StrFsst.
        let words = [
            "customer",
            "invoice",
            "warehouse",
            "shipment",
            "payment",
            "analytics",
            "quarterly",
            "settlement",
            "inventory",
            "dispatch",
            "schedule",
            "merchant",
            "regional",
            "delivery",
            "account",
            "tracking",
        ];
        let prose: Vec<String> = (0..110usize)
            .map(|i| {
                format!(
                    "{} {} {} #{:04}",
                    words[i % words.len()],
                    words[(i * 7 + 3) % words.len()],
                    words[(i * 11 + 5) % words.len()],
                    i
                )
            })
            .collect();
        let refs3: Vec<&str> = prose.iter().map(String::as_str).collect();
        let raw3 = build_raw_text_chunk(&refs3);
        let lz4_3 = Chunk::compress_to_fit(&raw3, raw3.len() - 1).unwrap();
        let (_, col3) = try_parse_columnar_chunk(&raw3).unwrap();
        let fsst_enc3 = amphora_columnar::encode(ColCodec::BtrBlocks, &col3).unwrap();
        let fsst_wire3 = encode_columnar_wire(COL_KIND_TEXT, &fsst_enc3).unwrap();
        let chosen3 = Chunk::compress_column(raw3.clone());
        let mut decoded3 = Vec::new();
        chosen3.decompress_into(refs3.len(), &mut decoded3).unwrap();
        assert_eq!(decoded3, raw3);

        // Ensure chosen chunk never exceeds LZ4 on either high-cardinality shape.
        assert!(chosen2.as_bytes().len() <= lz4_2.len());
        assert!(chosen3.as_bytes().len() <= lz4_3.len());
        eprintln!(
            "W16D_TEXT_FOOTPRINT dict55: raw={} strdict={} chosen={} | structured220: raw={} lz4={} fsst={} chosen={} | prose110: raw={} lz4={} fsst={} chosen={}",
            raw1.len(),
            dict_only1.len(),
            chosen1.as_bytes().len(),
            raw2.len(),
            lz4_2.len(),
            fsst_wire2.len(),
            chosen2.as_bytes().len(),
            raw3.len(),
            lz4_3.len(),
            fsst_wire3.len(),
            chosen3.as_bytes().len(),
        );
    }
}
