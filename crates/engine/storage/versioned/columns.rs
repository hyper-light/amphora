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
use crate::sync::{Arc, Mutex, RwLock};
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

/// What a read of rows hands each row to, in key order: its key and row.
pub type RowSink<'a> = dyn FnMut(&[u8], &[u8]) -> Result<()> + 'a;

/// A block made a row at a time, its rows pushed in key order.
pub trait Making<B>: Default {
    /// The bytes [`Making::push`] of `key` and `row` next adds to the block's resident bytes,
    /// from the format alone: what the row is granted before it's kept (AC-CB.1.1).
    fn adds(&self, key: &[u8], row: &[u8]) -> usize;
    fn push(&mut self, key: &[u8], row: &[u8]);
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
        }
        making.done()
    }
    /// The bytes `make(rows)` keeps resident, from the format alone, before it's made: what the
    /// block is granted before it's built (AC-CB.1.1). Equal to the made block's
    /// [`Block::resident`].
    fn bytes(rows: &[(Vec<u8>, Vec<u8>)]) -> usize {
        let mut making = Self::Making::default();
        let mut n = 0usize;
        for (key, row) in rows {
            n = n.saturating_add(making.adds(key, row));
            making.pass(key, row);
        }
        n.saturating_add(making.ends())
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
/// before and the rest), and the row column, lengths as LEB128, each in its own buffer, so a block
/// made a row at a time writes each where it stays (encoded, the row column follows the key
/// column in one body); its first and last keys whole, for finding a key's block.
///
/// A key whose entry starts a page or more past the last restart's is a restart: written whole
/// (sharing nothing) and its place kept, so [`Block::rank`] bisects the restarts and reads at most
/// a page of entries past the one it finds, as a B-tree's search reads one page ([`PAGE_SIZE`],
/// the engine's page, a format value). The restarts follow from the key column alone, so a block
/// read back finds the same ones; they cost 16 bytes a page of keys, as the pool's slots do.
pub struct Packed {
    keys: Vec<u8>,
    values: Vec<u8>,
    n: usize,
    first: Vec<u8>,
    last: Vec<u8>,
    /// Each restart's entry: where it starts in the key column and its key's position.
    restarts: Vec<(usize, usize)>,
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
        (shared, rest, restart.then_some(self.at))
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

/// A [`Packed`] block made a row at a time.
#[derive(Default)]
pub struct PackedMaking {
    keys: Vec<u8>,
    values: Vec<u8>,
    restarts: Vec<(usize, usize)>,
    coding: Coding,
}

impl Making<Packed> for PackedMaking {
    fn adds(&self, key: &[u8], row: &[u8]) -> usize {
        self.coding
            .entry_bytes(key)
            .saturating_add(leb_len(row.len()))
            .saturating_add(row.len())
    }
    fn push(&mut self, key: &[u8], row: &[u8]) {
        let (shared, rest, restart) = self.coding.entry(key);
        if let Some(at) = restart {
            self.restarts.push((at, self.coding.n));
        }
        push_leb(&mut self.keys, shared);
        push_leb(&mut self.keys, rest.len());
        self.keys.extend_from_slice(rest);
        push_leb(&mut self.values, row.len());
        self.values.extend_from_slice(row);
        self.coding.advance(key);
    }
    fn pass(&mut self, key: &[u8], _row: &[u8]) {
        self.coding.advance(key);
    }
    fn ends(&self) -> usize {
        self.coding
            .first
            .len()
            .saturating_add(self.coding.prev.len())
            .saturating_add(VEC_HEAD.saturating_mul(PACKED_VECS))
    }
    fn len(&self) -> usize {
        self.coding.n
    }
    fn done(self) -> Result<Packed> {
        let Self {
            mut keys,
            mut values,
            mut restarts,
            coding,
        } = self;
        keys.shrink_to_fit();
        values.shrink_to_fit();
        restarts.shrink_to_fit();
        Ok(Packed {
            keys,
            values,
            n: coding.n,
            first: coding.first,
            last: coding.prev,
            restarts,
        })
    }
}

/// The `Vec`s a [`Packed`] holds: its key and row columns, first and last keys, and restarts.
const PACKED_VECS: usize = 5;

/// The restarts of the `n`-key front-coded column `keys`, each handed to `f` with its key's
/// position: every entry the rule of [`Coding`] makes one that shares nothing. A column written
/// before restarts were kept has none forced, and its entries that share nothing are restarts.
fn restarts_of(keys: &[u8], n: usize, mut f: impl FnMut(usize, usize)) -> Result<()> {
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

impl Packed {
    /// Each key in order, with its position, while `f` returns true.
    fn keys(&self, f: &mut dyn FnMut(usize, &[u8]) -> Result<bool>) -> Result<()> {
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
        push_leb(out, self.n);
        push_leb(out, self.keys.len());
        push_leb(out, self.keys.len().saturating_add(self.values.len()));
        out.extend_from_slice(&self.keys);
        out.extend_from_slice(&self.values);
        push_leb(out, self.first.len());
        out.extend_from_slice(&self.first);
        push_leb(out, self.last.len());
        out.extend_from_slice(&self.last);
    }

    /// The bytes the block encoded at `at` keeps resident once decoded, read from its lengths and
    /// its key column alone: what it is granted before it's decoded (AC-CB.1.1). `at` is left
    /// where it was.
    fn known_size(bytes: &[u8], at: usize) -> Result<usize> {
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

    fn decode(bytes: &[u8], at: &mut usize) -> Result<Self> {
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
        Ok(Self {
            keys: keys.to_vec(),
            values: values.to_vec(),
            n,
            first,
            last,
            restarts,
        })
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

impl Block for Packed {
    type Making = PackedMaking;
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
        let mut vat = 0usize;
        let bytes = &self.values;
        self.keys(&mut |i, k| {
            let len = read_leb(bytes, &mut vat)?;
            let v = take(bytes, &mut vat, len)?;
            f(i, k, v)
        })
    }
    fn resident(&self) -> usize {
        self.keys
            .len()
            .saturating_add(self.values.len())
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
    /// taken from `room` before it is kept, and each block's ends before it is made; refused, what
    /// it took goes back with the blocks made (AC-CB.1.2). With it, what it read.
    fn new(made: Ts, rows: &dyn Rows, size: usize, room: &Arc<dyn Source>) -> Result<(Self, Read)> {
        // Declared before the blocks, so the blocks go first when a refusal returns early.
        let mut grant = Grant::new(room.clone());
        let mut blocks = Vec::new();
        let mut making = B::Making::default();
        let mut read = Read::default();
        let size = size.max(1);
        rows.each(&mut |key, row| {
            read.add(key, row);
            grant.take(making.adds(key, row))?;
            making.push(key, row);
            if making.len() >= size {
                let full = std::mem::take(&mut making);
                grant.take(full.ends())?;
                blocks.push(full.done()?);
            }
            Ok(())
        })?;
        // The rows past the last full block; an empty table's generation still has a block, for
        // its deltas to be filed under.
        if !making.is_empty() || blocks.is_empty() {
            grant.take(making.ends())?;
            blocks.push(making.done()?);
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

/// The bytes one block of `rows` would keep resident ([`Block::bytes`]), read a row at a time and
/// none kept; with what it read.
pub fn sized<B: Block>(rows: &dyn Rows) -> Result<(usize, Read)> {
    let mut making = B::Making::default();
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
        // The rows are not counted until read: every size measured is a candidate.
        let size = self.state.read().sizer.choose(usize::MAX);
        let (mut g, read) = Generation::<B>::new(made, rows, size, &self.room)?;
        // Records committed up to now go to the old generation first, so it still answers every
        // snapshot before `made`.
        self.catch_up(now)?;
        let mut st = self.state.write();
        // Its changes after `made` are carried over before anything is replaced: one refused
        // leaves the copy as it was (AC-CB.1.2).
        if let Some(old) = st.current.as_ref() {
            for ((_, _, key), versions) in &old.deltas {
                for (ts, value) in versions.iter().filter(|(ts, _)| *ts > made) {
                    g.apply(
                        *ts,
                        Change {
                            key: key.clone(),
                            value: value.clone(),
                        },
                    )?;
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

const SHELF_MAGIC: &[u8; 4] = b"ACC1";

impl Columns<Packed> {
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
        let mut out = SHELF_MAGIC.to_vec();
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
        if take(&bytes, &mut at, SHELF_MAGIC.len())? != SHELF_MAGIC {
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
        for _ in 0..versions {
            let vts = u64_at(&mut at)?;
            let kl = read_leb(&bytes, &mut at)?;
            let key = take(&bytes, &mut at, kl)?.to_vec();
            let flag = take(&bytes, &mut at, 1)?;
            let value = if flag == [1] {
                let vl = read_leb(&bytes, &mut at)?;
                Some(take(&bytes, &mut at, vl)?.to_vec())
            } else {
                None
            };
            g.apply(vts, Change { key, value })?;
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
            let block = Packed {
                keys: keys.to_vec(),
                values: Vec::new(),
                n,
                first: Vec::new(),
                last: Vec::new(),
                restarts: Vec::new(),
            };
            assert!(matches!(
                block.keys(&mut |_, _| Ok(true)),
                Err(LimboError::Corrupt(_))
            ));
        }
    }
}
