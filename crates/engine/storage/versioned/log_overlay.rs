//! Amphora: reads that see a commit the moment its log entry is durable, before the trees hold
//! it (`docs/CONCURRENCY_DESIGN.md` Phase 3 Item 3.4; `docs/design/replication.md`'s log-tail
//! overlay). A durable commit's envelope, the bytes the log was handed, becomes an immutable slab
//! of the [`LogTailOverlay`] and its operations index entries pointing into it
//! ([`SlabSliceRef`]: no byte is copied). A read whose snapshot is ahead of what the trees hold
//! merges the overlay's versions in `(materialized_ts, snap_ts]` over the trees' answer; a read
//! that is not ahead pays one atomic load ([`LogTailOverlay::needs_overlay`]), and a key the
//! overlay never saw costs one more load of its 256-bit filter.
//!
//! [`KeyPartitionedMaterializer`] applies durable envelopes to the trees, a key's operations on
//! one worker in commit order, and moves `materialized_ts` only over a prefix every worker
//! finished, so no read ever skips an unapplied commit; then it hands each applied record to
//! the [`DownstreamSink`]s (column copies, the audit log, change feeds) in commit order.
//!
//! An envelope: `ops: u32`, then per operation `tree: u32, kind: u8 (0 put, 1 delete),
//! key_len: u32, value_len: u32`, the key and the value, little-endian.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Instant;

use crate::error::{BudgetFull, LimboError};
use crate::Result;

use super::virtual_log::{LogPos, LogRecord, VirtualLog};

/// A slice of an immutable overlay slab: its slab and the bytes' place in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlabSliceRef {
    pub slab_id: u32,
    pub offset: u32,
    pub len: u32,
}

/// One operation of a commit, as its writer hands it to [`encode_envelope`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitOp<'a> {
    pub tree: u32,
    pub key: &'a [u8],
    /// `None`: a delete.
    pub value: Option<&'a [u8]>,
}

const OP_HEADER: usize = 13;
const KIND_PUT: u8 = 0;
const KIND_DELETE: u8 = 1;

/// Encodes a commit's operations once: the bytes the log appends and the overlay indexes.
pub fn encode_envelope(ops: &[CommitOp<'_>]) -> Result<Vec<u8>> {
    let count = u32::try_from(ops.len()).map_err(|_| LimboError::TooBig)?;
    let mut size = 4usize;
    for op in ops {
        size = size
            .checked_add(OP_HEADER)
            .and_then(|s| s.checked_add(op.key.len()))
            .and_then(|s| s.checked_add(op.value.map_or(0, <[u8]>::len)))
            .ok_or(LimboError::TooBig)?;
    }
    u32::try_from(size).map_err(|_| LimboError::TooBig)?;
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(&count.to_le_bytes());
    for op in ops {
        let klen = u32::try_from(op.key.len()).map_err(|_| LimboError::TooBig)?;
        let vlen =
            u32::try_from(op.value.map_or(0, <[u8]>::len)).map_err(|_| LimboError::TooBig)?;
        out.extend_from_slice(&op.tree.to_le_bytes());
        out.push(if op.value.is_some() {
            KIND_PUT
        } else {
            KIND_DELETE
        });
        out.extend_from_slice(&klen.to_le_bytes());
        out.extend_from_slice(&vlen.to_le_bytes());
        out.extend_from_slice(op.key);
        if let Some(v) = op.value {
            out.extend_from_slice(v);
        }
    }
    Ok(out)
}

/// An operation parsed from an envelope: where its key and value sit in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OpRef {
    tree: u32,
    key: (u32, u32),
    value: Option<(u32, u32)>,
}

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("commit envelope: {what}"))
}

fn le_u32(b: &[u8], at: usize) -> Result<u32> {
    let end = at
        .checked_add(4)
        .ok_or_else(|| corrupt("length overflows"))?;
    let raw = b
        .get(at..end)
        .ok_or_else(|| corrupt("ends inside a header"))?;
    Ok(u32::from_le_bytes(
        raw.try_into().map_err(|_| corrupt("short field"))?,
    ))
}

/// Parses an envelope once, at the boundary: every slice it names lies inside it.
fn parse_envelope(bytes: &[u8]) -> Result<Vec<OpRef>> {
    u32::try_from(bytes.len()).map_err(|_| LimboError::TooBig)?;
    let count = le_u32(bytes, 0)?;
    let mut ops = Vec::new();
    let mut at = 4usize;
    for _ in 0..count {
        let tree = le_u32(bytes, at)?;
        let kind = *bytes
            .get(at.checked_add(4).ok_or_else(|| corrupt("overflow"))?)
            .ok_or_else(|| corrupt("ends inside a header"))?;
        let klen = le_u32(bytes, at.saturating_add(5))?;
        let vlen = le_u32(bytes, at.saturating_add(9))?;
        let key_at = at
            .checked_add(OP_HEADER)
            .ok_or_else(|| corrupt("overflow"))?;
        let value_at = key_at
            .checked_add(usize::try_from(klen).map_err(|_| corrupt("key length"))?)
            .ok_or_else(|| corrupt("overflow"))?;
        let end = value_at
            .checked_add(usize::try_from(vlen).map_err(|_| corrupt("value length"))?)
            .ok_or_else(|| corrupt("overflow"))?;
        if end > bytes.len() {
            return Err(corrupt("an operation runs past its end"));
        }
        let key = (u32::try_from(key_at).map_err(|_| LimboError::TooBig)?, klen);
        let value = match kind {
            KIND_PUT => Some((
                u32::try_from(value_at).map_err(|_| LimboError::TooBig)?,
                vlen,
            )),
            KIND_DELETE if vlen == 0 => None,
            _ => return Err(corrupt("an unknown operation kind")),
        };
        ops.push(OpRef { tree, key, value });
        at = end;
    }
    if at != bytes.len() {
        return Err(corrupt("bytes after its last operation"));
    }
    Ok(ops)
}

fn slice(bytes: &[u8], (offset, len): (u32, u32)) -> Result<&[u8]> {
    let start = usize::try_from(offset).map_err(|_| LimboError::IntegerOverflow)?;
    let end = start
        .checked_add(usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?)
        .ok_or(LimboError::IntegerOverflow)?;
    bytes.get(start..end).ok_or(LimboError::IntegerOverflow)
}

/// An operation borrowed from an envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnvelopeOp<'a> {
    pub tree: u32,
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

/// The operations of an envelope, refused as [`LimboError::Corrupt`] if any is malformed.
pub fn envelope_ops(bytes: &[u8]) -> Result<Vec<EnvelopeOp<'_>>> {
    parse_envelope(bytes)?
        .into_iter()
        .map(|op| {
            Ok(EnvelopeOp {
                tree: op.tree,
                key: slice(bytes, op.key)?,
                value: op.value.map(|v| slice(bytes, v)).transpose()?,
            })
        })
        .collect()
}

/// One version in the overlay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OverlayEntry {
    pub commit_ts: u64,
    pub tree: u32,
    pub key: SlabSliceRef,
    pub value: Option<SlabSliceRef>,
}

/// The bytes an indexed operation costs beyond its envelope's.
const ENTRY_BYTES: usize = std::mem::size_of::<OverlayEntry>();

struct Slab {
    commit_ts: u64,
    charge: u64,
    bytes: Box<[u8]>,
}

struct OverlayState {
    /// In commit order; slab `front_id + i` at `i`.
    slabs: VecDeque<Slab>,
    front_id: u32,
    /// Ordered by tree, key, then commit order.
    entries: Vec<OverlayEntry>,
    /// Bytes reserved or indexed.
    held: u64,
    last_ts: u64,
}

impl OverlayState {
    fn bytes(&self, r: SlabSliceRef) -> Result<&[u8]> {
        let i = r
            .slab_id
            .checked_sub(self.front_id)
            .ok_or(LimboError::IntegerOverflow)?;
        let slab = self
            .slabs
            .get(usize::try_from(i).map_err(|_| LimboError::IntegerOverflow)?)
            .ok_or(LimboError::IntegerOverflow)?;
        slice(&slab.bytes, (r.offset, r.len))
    }

    /// The first entry at or after `(tree, key)`, or past it when `inclusive`.
    fn bound(&self, tree: u32, key: &[u8], inclusive: bool) -> Result<usize> {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = lo.midpoint(hi);
            let e = self.entries.get(mid).ok_or(LimboError::IntegerOverflow)?;
            let order = (e.tree, self.bytes(e.key)?).cmp(&(tree, key));
            let before = match order {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Equal => inclusive,
                std::cmp::Ordering::Greater => false,
            };
            if before {
                lo = mid.saturating_add(1);
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }
}

/// What the overlay says of a key at a snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OverlayHit {
    /// No version in `(materialized_ts, snap_ts]`: the trees answer.
    Absent,
    Put(Vec<u8>),
    Deleted,
}

/// Bytes of the overlay's budget held for one commit until it is indexed; returned if dropped.
pub struct OverlayRoom<'o> {
    overlay: &'o LogTailOverlay,
    bytes: u64,
}

impl OverlayRoom<'_> {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for OverlayRoom<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.overlay.release(self.bytes);
        }
    }
}

/// The committed log tail the trees do not hold yet, bounded by `budget` bytes.
pub struct LogTailOverlay {
    materialized_ts: AtomicU64,
    /// One bit per hash of `(tree, key)` indexed since the overlay was last empty.
    bloom: [AtomicU64; 4],
    budget: u64,
    state: Mutex<OverlayState>,
    drained: Condvar,
}

fn key_hash(tree: u32, key: &[u8]) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = FNV_OFFSET;
    for b in tree.to_le_bytes().iter().chain(key) {
        h ^= u64::from(*b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

/// The filter word and bit of a hash: its low 8 bits pick one of 256.
fn bloom_bit(h: u64) -> (usize, u64) {
    let word = usize::try_from((h & 0xff).checked_shr(6).unwrap_or(0)).unwrap_or(0);
    let bit = 1u64
        .checked_shl(u32::try_from(h & 63).unwrap_or(0))
        .unwrap_or(0);
    (word, bit)
}

impl LogTailOverlay {
    /// An empty overlay holding at most `budget` bytes of envelopes and their entries.
    pub fn new(budget: u64) -> Self {
        Self {
            materialized_ts: AtomicU64::new(0),
            bloom: Default::default(),
            budget,
            state: Mutex::new(OverlayState {
                slabs: VecDeque::new(),
                front_id: 0,
                entries: Vec::new(),
                held: 0,
                last_ts: 0,
            }),
            drained: Condvar::new(),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, OverlayState>> {
        self.state
            .lock()
            .map_err(|_| LimboError::InternalError("log-tail overlay: lock poisoned".into()))
    }

    /// Whether a read at `snap_ts` must consult the overlay: one atomic load.
    #[inline]
    pub fn needs_overlay(&self, snap_ts: u64) -> bool {
        snap_ts > self.materialized_ts.load(Ordering::Acquire)
    }

    pub fn materialized_ts(&self) -> u64 {
        self.materialized_ts.load(Ordering::Acquire)
    }

    /// Bytes reserved or indexed now.
    pub fn held_bytes(&self) -> Result<u64> {
        Ok(self.lock()?.held)
    }

    /// Versions indexed now.
    pub fn entries(&self) -> Result<usize> {
        Ok(self.lock()?.entries.len())
    }

    /// What indexing `envelope` costs: its bytes and an entry per operation.
    pub fn charge_for(envelope: &[u8]) -> Result<u64> {
        let ops = parse_envelope(envelope)?.len();
        let entries = ops.checked_mul(ENTRY_BYTES).ok_or(LimboError::TooBig)?;
        u64::try_from(
            envelope
                .len()
                .checked_add(entries)
                .ok_or(LimboError::TooBig)?,
        )
        .map_err(|_| LimboError::TooBig)
    }

    fn try_take(&self, st: &mut OverlayState, bytes: u64) -> Result<bool> {
        let after = st.held.checked_add(bytes).ok_or(LimboError::TooBig)?;
        if bytes > self.budget {
            return Err(self.full(st.held, bytes));
        }
        if after > self.budget {
            return Ok(false);
        }
        st.held = after;
        Ok(true)
    }

    fn full(&self, held: u64, asked: u64) -> LimboError {
        LimboError::MemoryBudget(Box::new(BudgetFull {
            what: "log-tail overlay",
            asked,
            held,
            limit: self.budget,
        }))
    }

    /// Reserves `bytes` before a commit is appended, refusing with
    /// [`LimboError::MemoryBudget`] when the materializer has fallen a whole budget behind.
    pub fn reserve(&self, bytes: u64) -> Result<OverlayRoom<'_>> {
        let mut st = self.lock()?;
        if self.try_take(&mut st, bytes)? {
            Ok(OverlayRoom {
                overlay: self,
                bytes,
            })
        } else {
            Err(self.full(st.held, bytes))
        }
    }

    /// As [`LogTailOverlay::reserve`], parking until [`LogTailOverlay::advance_materialized`]
    /// frees room or `deadline` passes.
    pub fn reserve_waiting(&self, bytes: u64, deadline: Instant) -> Result<OverlayRoom<'_>> {
        let mut st = self.lock()?;
        loop {
            if self.try_take(&mut st, bytes)? {
                return Ok(OverlayRoom {
                    overlay: self,
                    bytes,
                });
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(self.full(st.held, bytes));
            }
            st = self
                .drained
                .wait_timeout(st, left)
                .map_err(|_| LimboError::InternalError("log-tail overlay: lock poisoned".into()))?
                .0;
        }
    }

    /// Returns room even past a poisoned lock: the count it guards stays exact.
    fn release(&self, bytes: u64) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.held = st.held.saturating_sub(bytes);
        self.drained.notify_all();
    }

    /// Indexes a commit whose log entry is durable at `commit_ts`, with the room reserved for
    /// it; `envelope` becomes an immutable slab the entries point into.
    pub fn index_durable(
        &self,
        mut room: OverlayRoom<'_>,
        commit_ts: u64,
        envelope: Box<[u8]>,
    ) -> Result<()> {
        let ops = parse_envelope(&envelope)?;
        let charge = Self::charge_for(&envelope)?;
        if charge > room.bytes {
            return Err(LimboError::InvalidArgument(format!(
                "log-tail overlay: a commit costing {charge} bytes reserved {}",
                room.bytes
            )));
        }
        let mut st = self.lock()?;
        if commit_ts <= st.last_ts || commit_ts <= self.materialized_ts() {
            return Err(LimboError::InvalidArgument(format!(
                "log-tail overlay: commit {commit_ts} does not follow {}",
                st.last_ts
            )));
        }
        let slab_id = st
            .front_id
            .checked_add(u32::try_from(st.slabs.len()).map_err(|_| LimboError::TooBig)?)
            .ok_or(LimboError::TooBig)?;
        st.slabs.push_back(Slab {
            commit_ts,
            charge: room.bytes,
            bytes: envelope,
        });
        room.bytes = 0;
        st.last_ts = commit_ts;
        for op in ops {
            let entry = OverlayEntry {
                commit_ts,
                tree: op.tree,
                key: SlabSliceRef {
                    slab_id,
                    offset: op.key.0,
                    len: op.key.1,
                },
                value: op.value.map(|(offset, len)| SlabSliceRef {
                    slab_id,
                    offset,
                    len,
                }),
            };
            let key = st.bytes(entry.key)?;
            let (word, bit) = bloom_bit(key_hash(op.tree, key));
            let at = st.bound(op.tree, key, true)?;
            st.entries.insert(at, entry);
            if let Some(w) = self.bloom.get(word) {
                w.fetch_or(bit, Ordering::Release);
            }
        }
        Ok(())
    }

    fn maybe_holds(&self, tree: u32, key: &[u8]) -> bool {
        let (word, bit) = bloom_bit(key_hash(tree, key));
        self.bloom
            .get(word)
            .is_none_or(|w| w.load(Ordering::Acquire) & bit != 0)
    }

    /// The overlay's newest version of `key` at or before `snap_ts`.
    pub fn get_as_of(&self, tree: u32, key: &[u8], snap_ts: u64) -> Result<OverlayHit> {
        if !self.needs_overlay(snap_ts) || !self.maybe_holds(tree, key) {
            return Ok(OverlayHit::Absent);
        }
        let st = self.lock()?;
        let lo = st.bound(tree, key, false)?;
        let hi = st.bound(tree, key, true)?;
        let found = st
            .entries
            .get(lo..hi)
            .unwrap_or_default()
            .iter()
            .rev()
            .find(|e| e.commit_ts <= snap_ts);
        Ok(match found {
            None => OverlayHit::Absent,
            Some(OverlayEntry { value: None, .. }) => OverlayHit::Deleted,
            Some(OverlayEntry { value: Some(v), .. }) => OverlayHit::Put(st.bytes(*v)?.to_vec()),
        })
    }

    /// The overlay's newest version at or before `snap_ts` of each key of `tree` in
    /// `[lo, hi)`, in key order.
    pub fn range_as_of(
        &self,
        tree: u32,
        lo: &[u8],
        hi: &[u8],
        snap_ts: u64,
    ) -> Result<Vec<OverlayRow>> {
        let mut out: Vec<OverlayRow> = Vec::new();
        if !self.needs_overlay(snap_ts) {
            return Ok(out);
        }
        let st = self.lock()?;
        let start = st.bound(tree, lo, false)?;
        for e in st.entries.get(start..).unwrap_or_default() {
            let key = st.bytes(e.key)?;
            if e.tree != tree || key >= hi {
                break;
            }
            if e.commit_ts > snap_ts {
                continue;
            }
            let value = e
                .value
                .map(|v| st.bytes(v).map(<[u8]>::to_vec))
                .transpose()?;
            match out.last_mut() {
                Some((k, v)) if k.as_slice() == key => *v = value,
                _ => out.push((key.to_vec(), value)),
            }
        }
        Ok(out)
    }

    /// The trees hold every commit through `ts`: those versions leave the overlay and their
    /// bytes return to the budget, waking any reservation waiting for room.
    pub fn advance_materialized(&self, ts: u64) -> Result<()> {
        self.materialized_ts.fetch_max(ts, Ordering::AcqRel);
        let mut st = self.lock()?;
        let through = self.materialized_ts();
        st.entries.retain(|e| e.commit_ts > through);
        while st.slabs.front().is_some_and(|s| s.commit_ts <= through) {
            if let Some(slab) = st.slabs.pop_front() {
                st.held = st.held.saturating_sub(slab.charge);
                st.front_id = st.front_id.checked_add(1).ok_or(LimboError::TooBig)?;
            }
        }
        if st.entries.is_empty() {
            for w in &self.bloom {
                w.store(0, Ordering::Release);
            }
        }
        self.drained.notify_all();
        Ok(())
    }
}

/// A key and its value.
pub type Row = (Vec<u8>, Vec<u8>);

/// A key and the overlay's version of it: `None` for a delete.
pub type OverlayRow = (Vec<u8>, Option<Vec<u8>>);

/// Merges the overlay's versions over the trees' rows of a range, both in key order: an overlay
/// put replaces or adds a row, an overlay delete removes it.
pub fn merge_range(base: Vec<Row>, overlay: Vec<OverlayRow>) -> Vec<Row> {
    let mut out = Vec::with_capacity(base.len().saturating_add(overlay.len()));
    let mut base = base.into_iter().peekable();
    let mut over = overlay.into_iter().peekable();
    loop {
        let take_base = match (base.peek(), over.peek()) {
            (None, None) => break,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some((bk, _)), Some((ok, _))) => bk < ok,
        };
        if take_base {
            if let Some(row) = base.next() {
                out.push(row);
            }
            continue;
        }
        if let Some((k, v)) = over.next() {
            if base.peek().is_some_and(|(bk, _)| *bk == k) {
                base.next();
            }
            if let Some(v) = v {
                out.push((k, v));
            }
        }
    }
    out
}

/// Where materialized operations go: the trees.
pub trait MaterializeTarget: Sync {
    fn apply(&self, tree: u32, key: &[u8], value: Option<&[u8]>, commit_ts: u64) -> Result<()>;
}

/// A consumer of durable, applied commits in commit order: column copies, the audit log,
/// change feeds.
pub trait DownstreamSink: Sync {
    fn deliver(&self, record: &LogRecord) -> Result<()>;
}

/// How far a materializer got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Materialized {
    pub pos: LogPos,
    pub commit_ts: u64,
}

/// Applies durable records on `workers` workers, each key's operations on the worker its hash
/// picks, in commit order. One owner drives it (`&mut self`), so batches never interleave.
pub struct KeyPartitionedMaterializer {
    workers: usize,
    /// Every worker applied every record through here; the next batch starts right after.
    applied: LogPos,
}

/// A worker's operations: the record each came from and the operation.
type Bucket<'a> = Vec<(usize, EnvelopeOp<'a>)>;

impl KeyPartitionedMaterializer {
    /// `workers` from the caller's core budget (`MachineProfile::cores`), resuming after
    /// `applied`, the last position the trees hold; 0 workers is refused.
    pub fn new(workers: usize, applied: LogPos) -> Result<Self> {
        if workers == 0 {
            return Err(LimboError::InvalidArgument(
                "materializer: needs a worker".into(),
            ));
        }
        Ok(Self { workers, applied })
    }

    /// The worker every operation on `(tree, key)` goes to.
    pub fn partition_of(&self, tree: u32, key: &[u8]) -> usize {
        let workers = u64::try_from(self.workers).unwrap_or(u64::MAX);
        usize::try_from(key_hash(tree, key).checked_rem(workers).unwrap_or(0)).unwrap_or(0)
    }

    /// Applies `records` (durable, in log order) to `target`, then moves the materialized
    /// position over the longest prefix every worker applied: the overlay drops those versions,
    /// the log may compact through them, and each sink receives them in order. A worker's
    /// failure stops the prefix at the first record it failed on and is returned.
    pub fn materialize(
        &mut self,
        records: &[LogRecord],
        target: &dyn MaterializeTarget,
        sinks: &[&dyn DownstreamSink],
        overlay: &LogTailOverlay,
        log: &dyn VirtualLog,
    ) -> Result<Materialized> {
        let mut expect = self.applied.0;
        for record in records {
            expect = expect.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            if record.pos.0 != expect {
                return Err(LimboError::InvalidArgument(format!(
                    "materializer: record {} does not follow {}",
                    record.pos.0,
                    expect.saturating_sub(1)
                )));
            }
        }
        let mut buckets: Vec<Bucket<'_>> = (0..self.workers).map(|_| Vec::new()).collect();
        for (i, record) in records.iter().enumerate() {
            for op in envelope_ops(&record.payload)? {
                let p = self.partition_of(op.tree, op.key);
                buckets
                    .get_mut(p)
                    .ok_or(LimboError::IntegerOverflow)?
                    .push((i, op));
            }
        }
        let apply = |bucket: &Bucket<'_>| -> Option<(usize, LimboError)> {
            for (i, op) in bucket {
                let ts = records.get(*i).map_or(0, |r| r.hlc_ts);
                if let Err(e) = target.apply(op.tree, op.key, op.value, ts) {
                    return Some((*i, e));
                }
            }
            None
        };
        let failures: Vec<(usize, LimboError)> = std::thread::scope(|s| {
            let mut rest = buckets.iter();
            let first = rest.next();
            let mut handles = Vec::new();
            let mut failures = Vec::new();
            for bucket in rest {
                match std::thread::Builder::new().spawn_scoped(s, move || apply(bucket)) {
                    Ok(h) => handles.push(h),
                    Err(e) => failures.push((
                        0,
                        LimboError::InternalError(format!("materializer: spawn: {e}")),
                    )),
                }
            }
            failures.extend(first.and_then(apply));
            for h in handles {
                match h.join() {
                    Ok(f) => failures.extend(f),
                    Err(_) => failures.push((
                        0,
                        LimboError::InternalError("materializer: a worker panicked".into()),
                    )),
                }
            }
            failures
        });
        let failed = failures.into_iter().min_by_key(|(i, _)| *i);
        let prefix = failed.as_ref().map_or(records.len(), |(i, _)| *i);
        let applied = records.get(..prefix).unwrap_or_default();
        for record in applied {
            for sink in sinks {
                sink.deliver(record)?;
            }
        }
        let through = match applied.last() {
            Some(r) => Materialized {
                pos: r.pos,
                commit_ts: r.hlc_ts,
            },
            None => Materialized {
                pos: LogPos(0),
                commit_ts: overlay.materialized_ts(),
            },
        };
        if applied.last().is_some() {
            self.applied = through.pos;
            overlay.advance_materialized(through.commit_ts)?;
            log.note_materialized(through.pos);
        }
        match failed {
            Some((_, e)) => Err(e),
            None => Ok(through),
        }
    }
}
