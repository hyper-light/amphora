//! Amphora: reads that see a commit the moment its log entry is durable, before the trees hold
//! it (`docs/CONCURRENCY_DESIGN.md` Phase 3 Item 3.4; `docs/design/replication.md`'s log-tail
//! overlay). A durable commit's ACE1 [`CommitEnvelope`] frame, the bytes the log was handed,
//! becomes an immutable slab of the [`LogTailOverlay`], its checksums verified once
//! ([`EnvelopeSlice::decode`]), and every operation indexes a version pointing into it: no byte
//! is copied and no operation re-encoded. A read whose snapshot is ahead of what the trees hold
//! merges the overlay's versions in `(materialized_ts, snap_ts]` over the trees' answer; a read
//! that is not ahead pays one atomic load ([`LogTailOverlay::needs_overlay`]), and a key the
//! overlay never saw costs one more load of its 256-bit filter.
//!
//! [`KeyPartitionedMaterializer`] applies durable envelopes to the trees, a key's operations on
//! one worker in commit order, and moves `materialized_ts` only over a prefix every worker
//! finished, so no read ever skips an unapplied commit; then it hands each applied record to
//! the [`DownstreamSink`]s (column copies, the audit log, change feeds) in commit order, its
//! payload the envelope's bytes as the log holds them.
//!
//! [`CommitEnvelope`]: super::commit_envelope::CommitEnvelope

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Instant;

use crate::error::{BudgetFull, LimboError};
use crate::Result;

use super::commit_envelope::{EnvelopeOp, EnvelopeSlice};
use super::virtual_log::{LogPos, LogRecord, VirtualLog};

/// Bytes of one overlay slab: their offset in it and their length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Span {
    offset: u32,
    len: u32,
}

/// What an `EscrowAdd` adds to one column of its row (`docs/CONCURRENCY_DESIGN.md` Item 2.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EscrowDelta {
    pub column: u16,
    pub delta: i64,
    pub min_bound: i64,
}

/// What one committed operation made of its row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Version {
    Put(Span),
    Removed,
    Escrow(EscrowDelta),
}

/// One row version in the overlay: its commit, the slab holding its bytes, its row and what it
/// made of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RowEntry {
    commit_ts: u64,
    slab_id: u32,
    tree: u64,
    key: Span,
    version: Version,
}

/// One database-header field's version in the overlay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HeaderEntry {
    commit_ts: u64,
    field: u32,
    value: u64,
}

/// The bytes an indexed operation costs beyond its envelope's.
const ROW_ENTRY_BYTES: usize = size_of::<RowEntry>();
const HEADER_ENTRY_BYTES: usize = size_of::<HeaderEntry>();

struct Slab {
    commit_ts: u64,
    charge: u64,
    bytes: Box<[u8]>,
}

struct OverlayState {
    /// In commit order; slab `front_id + i` at `i`.
    slabs: VecDeque<Slab>,
    front_id: u32,
    /// Ordered by tree, key, then commit and operation order.
    rows: Vec<RowEntry>,
    /// In commit and operation order.
    headers: Vec<HeaderEntry>,
    /// Bytes reserved or indexed.
    held: u64,
    last_ts: u64,
}

impl OverlayState {
    fn bytes(&self, slab_id: u32, span: Span) -> Result<&[u8]> {
        let i = slab_id
            .checked_sub(self.front_id)
            .ok_or(LimboError::IntegerOverflow)?;
        let slab = self
            .slabs
            .get(usize::try_from(i).map_err(|_| LimboError::IntegerOverflow)?)
            .ok_or(LimboError::IntegerOverflow)?;
        let start = usize::try_from(span.offset).map_err(|_| LimboError::IntegerOverflow)?;
        let end = start
            .checked_add(usize::try_from(span.len).map_err(|_| LimboError::IntegerOverflow)?)
            .ok_or(LimboError::IntegerOverflow)?;
        slab.bytes
            .get(start..end)
            .ok_or(LimboError::IntegerOverflow)
    }

    fn key(&self, e: &RowEntry) -> Result<&[u8]> {
        self.bytes(e.slab_id, e.key)
    }

    /// The first row entry at or after `(tree, key)`, or past it when `inclusive`.
    fn bound(&self, tree: u64, key: &[u8], inclusive: bool) -> Result<usize> {
        let mut lo = 0usize;
        let mut hi = self.rows.len();
        while lo < hi {
            let mid = lo.midpoint(hi);
            let e = self.rows.get(mid).ok_or(LimboError::IntegerOverflow)?;
            let order = (e.tree, self.key(e)?).cmp(&(tree, key));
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

    /// A row's newest version at or before `snap_ts` from `versions`, its entries in commit order:
    /// the escrow adds committed after its newest put or delete ride on that put or delete.
    fn resolve(&self, versions: &[RowEntry], snap_ts: u64) -> Result<OverlayHit> {
        let mut deltas = Vec::new();
        let mut base = EscrowBase::Trees;
        for e in versions.iter().rev().filter(|e| e.commit_ts <= snap_ts) {
            match e.version {
                Version::Escrow(d) => deltas.push(d),
                Version::Put(value) => {
                    base = EscrowBase::Put(self.bytes(e.slab_id, value)?.to_vec());
                    break;
                }
                Version::Removed => {
                    base = EscrowBase::Deleted;
                    break;
                }
            }
        }
        if !deltas.is_empty() {
            deltas.reverse();
            return Ok(OverlayHit::Escrowed { base, deltas });
        }
        Ok(match base {
            EscrowBase::Trees => OverlayHit::Absent,
            EscrowBase::Put(value) => OverlayHit::Put(value),
            EscrowBase::Deleted => OverlayHit::Deleted,
        })
    }
}

/// The row a run of escrow adds applies to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EscrowBase {
    /// No put or delete of the row in `(materialized_ts, snap_ts]`: the trees hold it.
    Trees,
    Put(Vec<u8>),
    Deleted,
}

/// What the overlay says of a key at a snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OverlayHit {
    /// No version in `(materialized_ts, snap_ts]`: the trees answer.
    Absent,
    Put(Vec<u8>),
    Deleted,
    /// Escrow adds committed after `base`, in commit order: the row is `base` with each added.
    Escrowed {
        base: EscrowBase,
        deltas: Vec<EscrowDelta>,
    },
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

/// A row operation of an envelope: its row and what it made of it, its bytes where they sit in
/// the envelope.
struct RowOp {
    tree: u64,
    key: Span,
    version: Version,
}

/// An envelope's operations as the overlay indexes them, gathered before its slab is kept.
struct Indexed {
    rows: Vec<RowOp>,
    headers: Vec<HeaderEntry>,
}

/// The overlay's entries for `slice`, committed at `commit_ts`.
fn entries_of(slice: &EnvelopeSlice<'_>, commit_ts: u64) -> Result<Indexed> {
    let span = |part: &[u8]| -> Result<Span> {
        Ok(Span {
            offset: slice.offset_of(part)?,
            len: u32::try_from(part.len()).map_err(|_| LimboError::TooBig)?,
        })
    };
    let mut out = Indexed {
        rows: Vec::new(),
        headers: Vec::new(),
    };
    for op in slice.ops() {
        let (tree, key, version) = match op? {
            EnvelopeOp::Put { tree, key, value } => (tree, key, Version::Put(span(value)?)),
            EnvelopeOp::Remove { tree, key } => (tree, key, Version::Removed),
            EnvelopeOp::EscrowAdd {
                tree,
                key,
                column,
                delta,
                min_bound,
            } => (
                tree,
                key,
                Version::Escrow(EscrowDelta {
                    column,
                    delta,
                    min_bound,
                }),
            ),
            EnvelopeOp::Header { field, value } => {
                out.headers.push(HeaderEntry {
                    commit_ts,
                    field,
                    value,
                });
                continue;
            }
        };
        out.rows.push(RowOp {
            tree,
            key: span(key)?,
            version,
        });
    }
    Ok(out)
}

/// What indexing `slice` costs: its bytes and an entry per operation.
fn charge_of(slice: &EnvelopeSlice<'_>) -> Result<u64> {
    let mut charge = slice.as_bytes().len();
    for op in slice.ops() {
        let entry = match op? {
            EnvelopeOp::Header { .. } => HEADER_ENTRY_BYTES,
            EnvelopeOp::Put { .. } | EnvelopeOp::Remove { .. } | EnvelopeOp::EscrowAdd { .. } => {
                ROW_ENTRY_BYTES
            }
        };
        charge = charge.checked_add(entry).ok_or(LimboError::TooBig)?;
    }
    u64::try_from(charge).map_err(|_| LimboError::TooBig)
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

/// FNV-1a 64 (Fowler, Noll, Vo; IETF draft-eastlake-fnv-21 §2: offset basis and prime).
fn key_hash(tree: u64, key: &[u8]) -> u64 {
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
                rows: Vec::new(),
                headers: Vec::new(),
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

    /// Versions indexed now: rows' and header fields'.
    pub fn entries(&self) -> Result<usize> {
        let st = self.lock()?;
        st.rows
            .len()
            .checked_add(st.headers.len())
            .ok_or(LimboError::IntegerOverflow)
    }

    /// What indexing `envelope` costs: its bytes and an entry per operation;
    /// [`LimboError::Corrupt`] unless it is an ACE1 frame whose checksums hold.
    pub fn charge_for(envelope: &[u8]) -> Result<u64> {
        charge_of(&EnvelopeSlice::decode(envelope)?)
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
    /// it; `envelope`, an ACE1 frame whose checksums must hold, becomes an immutable slab its
    /// entries point into. Refused before anything is indexed if it does not decode.
    pub fn index_durable(
        &self,
        room: OverlayRoom<'_>,
        commit_ts: u64,
        envelope: Box<[u8]>,
    ) -> Result<()> {
        let (charge, indexed) = {
            let slice = EnvelopeSlice::decode(&envelope)?;
            (charge_of(&slice)?, entries_of(&slice, commit_ts)?)
        };
        self.keep(room, commit_ts, envelope, charge, indexed)
    }

    /// As [`LogTailOverlay::index_durable`], reserving the commit's room first and parking for
    /// it until `deadline`: the envelope's checksums are verified once for both.
    pub fn index_durable_waiting(
        &self,
        commit_ts: u64,
        envelope: Box<[u8]>,
        deadline: Instant,
    ) -> Result<()> {
        let (charge, indexed) = {
            let slice = EnvelopeSlice::decode(&envelope)?;
            (charge_of(&slice)?, entries_of(&slice, commit_ts)?)
        };
        let room = self.reserve_waiting(charge, deadline)?;
        self.keep(room, commit_ts, envelope, charge, indexed)
    }

    /// Keeps `envelope` as the commit's slab, moved, never copied, and indexes its entries.
    fn keep(
        &self,
        mut room: OverlayRoom<'_>,
        commit_ts: u64,
        envelope: Box<[u8]>,
        charge: u64,
        indexed: Indexed,
    ) -> Result<()> {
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
        for op in indexed.rows {
            let entry = RowEntry {
                commit_ts,
                slab_id,
                tree: op.tree,
                key: op.key,
                version: op.version,
            };
            let key = st.key(&entry)?;
            let (word, bit) = bloom_bit(key_hash(entry.tree, key));
            let at = st.bound(entry.tree, key, true)?;
            st.rows.insert(at, entry);
            if let Some(w) = self.bloom.get(word) {
                w.fetch_or(bit, Ordering::Release);
            }
        }
        st.headers.extend(indexed.headers);
        Ok(())
    }

    fn maybe_holds(&self, tree: u64, key: &[u8]) -> bool {
        let (word, bit) = bloom_bit(key_hash(tree, key));
        self.bloom
            .get(word)
            .is_none_or(|w| w.load(Ordering::Acquire) & bit != 0)
    }

    /// The overlay's newest version of `key` at or before `snap_ts`.
    pub fn get_as_of(&self, tree: u64, key: &[u8], snap_ts: u64) -> Result<OverlayHit> {
        if !self.needs_overlay(snap_ts) || !self.maybe_holds(tree, key) {
            return Ok(OverlayHit::Absent);
        }
        let st = self.lock()?;
        let lo = st.bound(tree, key, false)?;
        let hi = st.bound(tree, key, true)?;
        st.resolve(st.rows.get(lo..hi).unwrap_or_default(), snap_ts)
    }

    /// The overlay's newest value of header field `field` at or before `snap_ts`; `None`: the
    /// trees answer.
    pub fn header_as_of(&self, field: u32, snap_ts: u64) -> Result<Option<u64>> {
        if !self.needs_overlay(snap_ts) {
            return Ok(None);
        }
        let st = self.lock()?;
        Ok(st
            .headers
            .iter()
            .rev()
            .find(|h| h.field == field && h.commit_ts <= snap_ts)
            .map(|h| h.value))
    }

    /// The overlay's newest version at or before `snap_ts` of each key of `tree` in `[lo, hi)`
    /// it holds one of, in key order.
    pub fn range_as_of(
        &self,
        tree: u64,
        lo: &[u8],
        hi: &[u8],
        snap_ts: u64,
    ) -> Result<Vec<OverlayRow>> {
        let mut out: Vec<OverlayRow> = Vec::new();
        if !self.needs_overlay(snap_ts) {
            return Ok(out);
        }
        let st = self.lock()?;
        let mut at = st.bound(tree, lo, false)?;
        while let Some(first) = st.rows.get(at) {
            let key = st.key(first)?;
            if first.tree != tree || key >= hi {
                break;
            }
            let end = st.bound(tree, key, true)?.max(at.saturating_add(1));
            let hit = st.resolve(st.rows.get(at..end).unwrap_or_default(), snap_ts)?;
            if hit != OverlayHit::Absent {
                out.push((key.to_vec(), hit));
            }
            at = end;
        }
        Ok(out)
    }

    /// The trees hold every commit through `ts`: those versions leave the overlay and their
    /// bytes return to the budget, waking any reservation waiting for room.
    pub fn advance_materialized(&self, ts: u64) -> Result<()> {
        self.materialized_ts.fetch_max(ts, Ordering::AcqRel);
        let mut st = self.lock()?;
        let through = self.materialized_ts();
        st.rows.retain(|e| e.commit_ts > through);
        st.headers.retain(|h| h.commit_ts > through);
        while st.slabs.front().is_some_and(|s| s.commit_ts <= through) {
            if let Some(slab) = st.slabs.pop_front() {
                st.held = st.held.saturating_sub(slab.charge);
                st.front_id = st.front_id.checked_add(1).ok_or(LimboError::TooBig)?;
            }
        }
        if st.rows.is_empty() {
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

/// A key and the overlay's version of it, never [`OverlayHit::Absent`].
pub type OverlayRow = (Vec<u8>, OverlayHit);

/// Adds escrow deltas, in commit order, to the row they apply to (`None`: no row): the row's
/// codec owns its columns.
pub type EscrowFold = dyn Fn(Option<Vec<u8>>, &[EscrowDelta]) -> Result<Option<Vec<u8>>>;

/// Merges the overlay's versions over the trees' rows of a range, both in key order: an overlay
/// put replaces or adds a row, an overlay delete removes it, and escrow adds are folded by
/// `fold` over the row they apply to.
pub fn merge_range(
    base: Vec<Row>,
    overlay: Vec<OverlayRow>,
    fold: &EscrowFold,
) -> Result<Vec<Row>> {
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
        let Some((k, hit)) = over.next() else {
            continue;
        };
        let trees = match base.peek() {
            Some((bk, _)) if *bk == k => base.next().map(|(_, v)| v),
            _ => None,
        };
        let value = match hit {
            OverlayHit::Absent => trees,
            OverlayHit::Put(v) => Some(v),
            OverlayHit::Deleted => None,
            OverlayHit::Escrowed { base, deltas } => {
                let under = match base {
                    EscrowBase::Trees => trees,
                    EscrowBase::Put(v) => Some(v),
                    EscrowBase::Deleted => None,
                };
                fold(under, &deltas)?
            }
        };
        if let Some(v) = value {
            out.push((k, v));
        }
    }
    Ok(out)
}

/// Where materialized operations go: the trees and the database header.
pub trait MaterializeTarget: Sync {
    /// Applies one committed operation, any of an envelope's kinds, at `commit_ts`.
    fn apply(&self, op: EnvelopeOp<'_>, commit_ts: u64) -> Result<()>;
}

/// A consumer of durable, applied commits in commit order: column copies, the audit log,
/// change feeds. A record's payload is its ACE1 envelope as the log holds it.
pub trait DownstreamSink: Sync {
    fn deliver(&self, record: &LogRecord) -> Result<()>;
}

/// How far a materializer got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Materialized {
    pub pos: LogPos,
    pub commit_ts: u64,
}

/// Applies durable records on `workers` workers, each row's operations on the worker its hash
/// picks and each header field's on the worker its field picks, in commit order. One owner
/// drives it (`&mut self`), so batches never interleave.
///
/// A failed call is retried by handing again every record after
/// [`KeyPartitionedMaterializer::applied`]: each worker resumes at the first operation it has not
/// applied and each sink at the first record it has not received, so a retry applies no
/// operation twice and delivers no record twice, and ends where a run with no failure ends.
pub struct KeyPartitionedMaterializer {
    /// Per worker, the next operation it applies: every operation of its bucket before it is
    /// applied.
    next: Vec<OpAt>,
    /// Per sink, by its place in the `sinks` a call is handed, the last record it received.
    delivered: Vec<LogPos>,
    /// Every worker applied, and every sink received, every record through here; the next batch
    /// starts right after.
    applied: LogPos,
}

/// An operation's place in the log: its record's position, then its index among the record's
/// operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct OpAt {
    pos: u64,
    op: usize,
}

impl OpAt {
    fn first_of(pos: u64) -> Self {
        Self { pos, op: 0 }
    }
}

/// A worker's operations: the record each came from, its index among that record's operations,
/// and the operation.
type Bucket<'a> = Vec<(usize, usize, EnvelopeOp<'a>)>;

impl KeyPartitionedMaterializer {
    /// `workers` from the caller's core budget (`MachineProfile::cores`), resuming after
    /// `applied`, the last position the trees hold; 0 workers is refused.
    pub fn new(workers: usize, applied: LogPos) -> Result<Self> {
        if workers == 0 {
            return Err(LimboError::InvalidArgument(
                "materializer: needs a worker".into(),
            ));
        }
        let first = OpAt::first_of(
            applied
                .0
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?,
        );
        let mut next = Vec::new();
        next.try_reserve_exact(workers)
            .map_err(|_| LimboError::OutOfMemory)?;
        next.resize(workers, first);
        Ok(Self {
            next,
            delivered: Vec::new(),
            applied,
        })
    }

    /// The last position every worker applied and every sink received.
    pub fn applied(&self) -> LogPos {
        self.applied
    }

    /// The worker `op` goes to: a row's by its tree and key, a header op's by its field.
    pub fn partition_of(&self, op: &EnvelopeOp<'_>) -> usize {
        let h = match op {
            EnvelopeOp::Put { tree, key, .. }
            | EnvelopeOp::Remove { tree, key }
            | EnvelopeOp::EscrowAdd { tree, key, .. } => key_hash(*tree, key),
            EnvelopeOp::Header { field, .. } => key_hash(0, &field.to_le_bytes()),
        };
        let workers = u64::try_from(self.next.len()).unwrap_or(u64::MAX);
        usize::try_from(h.checked_rem(workers).unwrap_or(0)).unwrap_or(0)
    }

    /// Tracks `sinks` sinks from [`KeyPartitionedMaterializer::applied`] when their number
    /// changes; refused while a sink is behind or ahead of it, for the retry of a failed call
    /// hands the sinks that call was handed.
    fn track_sinks(&mut self, sinks: usize) -> Result<()> {
        if self.delivered.len() == sinks {
            return Ok(());
        }
        if self.delivered.iter().any(|d| *d != self.applied) {
            return Err(LimboError::InvalidArgument(
                "materializer: a retry must hand the sinks the failed call was handed".into(),
            ));
        }
        self.delivered.clear();
        self.delivered
            .try_reserve_exact(sinks)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.delivered.resize(sinks, self.applied);
        Ok(())
    }

    /// Applies `records` (durable ACE1 envelopes, in log order, the first right after
    /// [`KeyPartitionedMaterializer::applied`]) to `target`, each worker from its own next
    /// operation. The overlay then drops the longest prefix every worker applied, each sink
    /// receives that prefix's records it has not, in order, and the materialized position and
    /// the log's compaction fence move over what every worker applied and every sink received.
    /// A record that does not decode is refused before anything is applied; the failure at the
    /// earliest record, a worker's or a sink's, is returned, and what failed is handed again by
    /// the next call. Empty `records` changes nothing and returns this materializer's `applied`
    /// with the shared overlay's materialized timestamp ([`LogTailOverlay::materialized_ts`]),
    /// which need not be the timestamp of the record at `applied`.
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
        let Some(last) = records.last() else {
            return Ok(Materialized {
                pos: self.applied,
                commit_ts: overlay.materialized_ts(),
            });
        };
        self.track_sinks(sinks.len())?;
        let mut slices = Vec::new();
        slices
            .try_reserve_exact(records.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for record in records {
            slices.push(EnvelopeSlice::decode(&record.payload)?);
        }
        let mut buckets: Vec<Bucket<'_>> = (0..self.next.len()).map(|_| Vec::new()).collect();
        for (i, slice) in slices.iter().enumerate() {
            for (j, op) in slice.ops().enumerate() {
                let op = op?;
                let p = self.partition_of(&op);
                buckets
                    .get_mut(p)
                    .ok_or(LimboError::IntegerOverflow)?
                    .push((i, j, op));
            }
        }
        let end = OpAt::first_of(
            last.pos
                .0
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?,
        );
        let apply = |bucket: &Bucket<'_>, next: &mut OpAt| -> Result<()> {
            for (i, j, op) in bucket {
                let record = records.get(*i).ok_or(LimboError::IntegerOverflow)?;
                let at = OpAt {
                    pos: record.pos.0,
                    op: *j,
                };
                if at < *next {
                    continue;
                }
                *next = at;
                target.apply(*op, record.hlc_ts)?;
                *next = OpAt {
                    pos: at.pos,
                    op: j.checked_add(1).ok_or(LimboError::IntegerOverflow)?,
                };
            }
            *next = (*next).max(end);
            Ok(())
        };
        let worker_failures: Vec<(usize, LimboError)> = std::thread::scope(|s| {
            let mut lanes = buckets.iter().zip(self.next.iter_mut()).enumerate();
            let first = lanes.next();
            let mut handles = Vec::new();
            let mut failures = Vec::new();
            for (w, (bucket, next)) in lanes {
                match std::thread::Builder::new().spawn_scoped(s, move || apply(bucket, next)) {
                    Ok(h) => handles.push((w, h)),
                    Err(e) => failures.push((
                        w,
                        LimboError::InternalError(format!("materializer: spawn: {e}")),
                    )),
                }
            }
            if let Some((w, (bucket, next))) = first {
                if let Err(e) = apply(bucket, next) {
                    failures.push((w, e));
                }
            }
            for (w, h) in handles {
                match h.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => failures.push((w, e)),
                    Err(_) => failures.push((
                        w,
                        LimboError::InternalError("materializer: a worker panicked".into()),
                    )),
                }
            }
            failures
        });
        let mut failures: Vec<(u64, LimboError)> = worker_failures
            .into_iter()
            .map(|(w, e)| (self.next.get(w).map_or(0, |n| n.pos), e))
            .collect();
        let first_pos = self
            .applied
            .0
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let held = |pos: u64| -> Option<&LogRecord> {
            records.get(usize::try_from(pos.checked_sub(first_pos)?).ok()?)
        };
        let trees_through = self
            .next
            .iter()
            .map(|n| n.pos)
            .min()
            .unwrap_or(end.pos)
            .checked_sub(1)
            .ok_or(LimboError::IntegerOverflow)?
            .min(last.pos.0);
        if let Some(r) = held(trees_through) {
            overlay.advance_materialized(r.hlc_ts)?;
        }
        for (sink, delivered) in sinks.iter().zip(self.delivered.iter_mut()) {
            for record in records {
                if record.pos.0 > trees_through {
                    break;
                }
                if record.pos <= *delivered {
                    continue;
                }
                if let Err(e) = sink.deliver(record) {
                    failures.push((record.pos.0, e));
                    break;
                }
                *delivered = record.pos;
            }
        }
        let through = self
            .delivered
            .iter()
            .map(|d| d.0)
            .min()
            .unwrap_or(trees_through)
            .min(trees_through);
        if through > self.applied.0 {
            self.applied = LogPos(through);
            log.note_materialized(self.applied);
        }
        if let Some((_, e)) = failures.into_iter().min_by_key(|(pos, _)| *pos) {
            return Err(e);
        }
        Ok(Materialized {
            pos: self.applied,
            commit_ts: held(self.applied.0).map_or_else(|| overlay.materialized_ts(), |r| r.hlc_ts),
        })
    }
}
