//! Amphora: the executor's cursor on the versioned storage (Amphora's `docs/design/engine.md`,
//! decision 9; kiln plan 01a16b0f46fa72e384b8dd0065dc94f9, step 1, `NS.1`): [`CursorTrait`], the
//! interface the bytecode executor drives, on one B-link tree's rows as one snapshot sees them.
//!
//! A table's tree is keyed by rowid, 8 bytes big-endian with the sign bit flipped (a format value:
//! its bytes order as the integers do), with the row's record as the value. An index's tree, and a
//! WITHOUT ROWID table's, is keyed by the record itself with an empty value, ordered by the index's
//! columns (their collations and directions, `IndexInfo::key_info`) and, among records equal on
//! those, by their bytes: a cell's key is then exactly the record put, and a record that replaces
//! an equal one with other bytes (another spelling under NOCASE, a WITHOUT ROWID row's other
//! columns) replaces it by removal and insertion, so each snapshot sees the record it saw. A unique
//! index on one ascending column of integers never NULL may instead keep its integer as the key,
//! encoded as a rowid is, and the row's rowid as the value ([`KeyOrder::UniqueIntBe8`]): the cursor
//! hands the executor the `[integer, rowid]` record it would have kept, and places each seek's
//! probe among the integers as the record comparison would.
//!
//! The cursor holds no latch between calls. It reads a leaf at a time: the rows of the leaf its
//! snapshot sees, copied under the leaf's shared latch with the frame's version they were copied
//! at. While that version stays, the copy is the leaf's rows; once it moves (a write to the leaf,
//! the cursor's own or another's) the cursor finds its row again by its key, which is how it sees
//! its transaction's writes through other cursors, as SQLite's cursors do through
//! saveAllCursors. Moving on from a copy's last row goes to the leaf its right link names; moving
//! back from its first descends again to the leaf before its lower bound, as a B-link tree links
//! its leaves only to the right. Every walk is bounded by the pages handed out.
//!
//! A writing cursor keeps what it reads for its transaction's commit's validation (decision 5,
//! T-G8.4.1): each move keeps the span of keys it read past, from where it started (a seek's key;
//! for a probe of an index, the nearest key the leaf holds before it) to the row it stopped on, or
//! to the end where it found none, so a commit since the snapshot that wrote a row there, or put
//! one in a gap there, refuses it. A walk keeps one span (`Versioned::keep_read` joins them).
//!
//! A row larger than a page's cell keeps its tail in the database's overflow tree (`AC-NS.2.4`): the
//! cursor puts it back when the row's value is read, the leaf's latch released, once for every
//! read of that row of a copy; moves, seeks and counts, which read keys alone, read no tail. What
//! waits for the catalog (step 2): dropping a tree, and a comparison per tree in one database.

use super::blink::{Before, Comparator, Descender, Leaf};
use super::durable::Database;
use super::durable::RowLock;
use super::overflow;
use super::version::{
    GetIntoCtx, GetIntoState, HeldTree, LeafSlice, OverlayLookup, RowidTryAlloc, SharedSpeculative,
    Snapshot, Txn, VTree, VersionedOverlay,
};
use crate::error::LimboError;
#[cfg(any(test, injected_yields))]
use crate::mvcc::cursor::CursorYieldPoint;
use crate::numeric::{nonnan::NonNan, Numeric};
use crate::storage::btree::{BTreeKey, CursorTrait};
use crate::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use crate::sync::{Arc, Mutex, Weak};
use crate::translate::collate::CollationSeq;
use crate::types::{
    compare_immutable_iter, find_compare, get_tie_breaker_from_seek_op, AsValueRef, IOResult,
    IOResultOr, ImmutableRecord, ImmutableRecordRef, IndexInfo, RecordBuf, RecordCompare, SeekKey,
    SeekOp, SeekResult, Value, ValueRef,
};
use crate::vdbe::Register;
use crate::{Connection, Pager, Result};
use amphora_engine_parser::ast::{NullsOrder, SortOrder};
use smallvec::SmallVec;
use std::cell::Cell as LocalCell;
use std::cmp::Ordering;

/// Inline key storage for cursor positioning (`At::Put` / `At::Gap`), keeping 8-byte rowids and
/// small index keys off the heap.
type CursorKey = SmallVec<[u8; 24]>;

/// A table's key for `rowid`: big-endian with the sign bit flipped, so the bytes order as the
/// integers do.
pub fn rowid_key(rowid: i64) -> [u8; 8] {
    let mut key = rowid.to_be_bytes();
    if let Some(top) = key.first_mut() {
        *top ^= 0x80;
    }
    key
}

/// The rowid a table's key holds.
pub fn key_rowid(key: &[u8]) -> Result<i64> {
    let mut bytes: [u8; 8] = key
        .try_into()
        .map_err(|_| corrupt("a table's key not 8 bytes"))?;
    if let Some(top) = bytes.first_mut() {
        *top ^= 0x80;
    }
    Ok(i64::from_be_bytes(bytes))
}

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("versioned cursor: {what}"))
}

/// How a tree's keys are ordered. Its [`KeyOrder::comparator`] orders the tree itself, which can't
/// return an error: a record it can't read is ordered by its bytes and marked, and the cursor's
/// write that met it is refused (`Corrupt`), as SQLite's record comparison notes a corrupt record
/// in the key it compares.
#[derive(Clone)]
pub enum KeyOrder {
    /// A table's: keys are [`rowid_key`]s, values the rows' records.
    Rowid,
    /// An index's, or a WITHOUT ROWID table's: keys are records with empty values, ordered by the
    /// index's columns and then by the records' bytes.
    Record {
        info: Arc<IndexInfo>,
        unreadable: Arc<AtomicBool>,
    },
    /// A unique index on one ascending column whose values are integers and never NULL: each
    /// key is the column's integer as a [`rowid_key`] and its value the row's rowid, 8 bytes
    /// big-endian, so the keys order as the integers do. The executor sees the record
    /// `[integer, rowid]` the cursor makes of a row, as it would see it in a [`KeyOrder::Record`]
    /// tree.
    UniqueIntBe8(Arc<IndexInfo>),
}

impl KeyOrder {
    /// A table's: keys are [`rowid_key`]s.
    pub fn rowid() -> Self {
        Self::Rowid
    }

    /// An index's, or a WITHOUT ROWID table's: keys are records.
    pub fn index(info: Arc<IndexInfo>) -> Self {
        Self::Record {
            info,
            unreadable: Arc::new(AtomicBool::new(false)),
        }
    }

    /// A unique index's on one ascending integer column that is never NULL: keys are its integers.
    pub fn unique_int_be8(info: Arc<IndexInfo>) -> Self {
        Self::UniqueIntBe8(info)
    }

    /// The index the tree's keys belong to; `None` for a table's.
    pub fn info(&self) -> Option<&Arc<IndexInfo>> {
        match self {
            Self::Rowid => None,
            Self::Record { info, .. } | Self::UniqueIntBe8(info) => Some(info),
        }
    }

    /// Whether the tree's keys order as their bytes do (`blink::Tree::mark_byte_order`).
    pub fn is_byte_order(&self) -> bool {
        matches!(self, Self::Rowid | Self::UniqueIntBe8(_))
    }

    /// The order of two keys of the tree.
    fn order(&self, a: &[u8], b: &[u8]) -> Result<Ordering> {
        let Self::Record { info, .. } = self else {
            return Ok(a.cmp(b));
        };
        let columns = compare_immutable_iter(
            ImmutableRecordRef::from_bin_record(a).iter()?,
            ImmutableRecordRef::from_bin_record(b).iter()?,
            &info.key_info,
        )?;
        Ok(columns.then_with(|| a.cmp(b)))
    }

    /// Whether two records are equal on the index's columns.
    fn same_columns(info: &IndexInfo, a: &[u8], b: &[u8]) -> Result<bool> {
        Ok(compare_immutable_iter(
            ImmutableRecordRef::from_bin_record(a).iter()?,
            ImmutableRecordRef::from_bin_record(b).iter()?,
            &info.key_info,
        )? == Ordering::Equal)
    }

    /// The tree's comparison (`Database::open`'s): [`KeyOrder::order`], a record it can't read
    /// ordered by its bytes and marked.
    pub fn comparator(&self) -> Comparator {
        if self.is_byte_order() {
            return Box::new(|a: &[u8], b: &[u8]| a.cmp(b));
        }
        let order = self.clone();
        Box::new(move |a: &[u8], b: &[u8]| order.compare(a, b))
    }

    /// [`KeyOrder::order`], a record it can't read ordered by its bytes and marked.
    #[inline]
    pub fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        let Self::Record { unreadable, .. } = self else {
            return a.cmp(b);
        };
        match self.order(a, b) {
            Ok(o) => o,
            Err(_) => {
                unreadable.store(true, AtomicOrdering::Release);
                a.cmp(b)
            }
        }
    }

    /// Refuses once the tree's comparison has met a record it can't read.
    fn check(&self) -> Result<()> {
        if let Self::Record { unreadable, .. } = self {
            if unreadable.load(AtomicOrdering::Acquire) {
                return Err(corrupt("a key in the tree isn't a readable record"));
            }
        }
        Ok(())
    }

    /// Whether `key` comes before `point`.
    fn before(&self, point: &Point<'_>, key: &[u8]) -> Result<bool> {
        Ok(match point {
            Point::First => false,
            Point::Last => true,
            Point::Below(k) => self.order(key, k)? == Ordering::Less,
            Point::Above(k) => self.order(key, k)? != Ordering::Greater,
            Point::Probe {
                values,
                compare,
                tie,
            } => {
                let Self::Record { info, .. } = self else {
                    return Err(corrupt("a record's probe of a tree not keyed by records"));
                };
                compare.compare_payload(key, values.iter(), info, *tie)? == Ordering::Less
            }
        })
    }
}

/// A unique integer index's row as the executor sees it: its integer and its rowid
/// ([`KeyOrder::UniqueIntBe8`]).
fn int_key_row(key: &[u8], value: &[u8]) -> Result<(i64, i64)> {
    let rowid: [u8; 8] = value
        .try_into()
        .map_err(|_| corrupt("a unique integer index's rowid not 8 bytes"))?;
    Ok((key_rowid(key)?, i64::from_be_bytes(rowid)))
}

/// The key and value a unique integer index keeps for `record`, the executor's `[integer, rowid]`
/// ([`KeyOrder::UniqueIntBe8`]): refused (`InternalError`) for a record of another shape, which
/// the index's column never holds.
fn int_key_cell(record: ImmutableRecordRef<'_>) -> Result<([u8; 8], [u8; 8])> {
    let mut values = record.iter()?;
    let mut int = || match values.next() {
        Some(Ok(ValueRef::Numeric(Numeric::Integer(v)))) => Ok(v),
        Some(Err(e)) => Err(e),
        _ => Err(LimboError::InternalError(
            "a unique integer index's entry is not [integer, rowid]".into(),
        )),
    };
    let (key, rowid) = (int()?, int()?);
    if values.next().is_some() {
        return Err(LimboError::InternalError(
            "a unique integer index's entry is not [integer, rowid]".into(),
        ));
    }
    Ok((rowid_key(key), rowid.to_be_bytes()))
}

/// Where a probe's value falls among the 64-bit integers, as the record comparison orders values:
/// NULL before every number (after them all on a column ordered NULLS LAST), a REAL among the
/// integers by its value (sqlite3IntFloatCompare), TEXT and BLOB after every number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntProbe {
    BeforeAll,
    AfterAll,
    Int(i64),
    /// A REAL strictly between two adjacent integers: the one below it and the one above.
    Between(i64, i64),
}

impl IntProbe {
    fn of(value: &ValueRef<'_>, nulls_last: bool) -> Self {
        match value {
            ValueRef::Null if nulls_last => Self::AfterAll,
            ValueRef::Null => Self::BeforeAll,
            ValueRef::Numeric(Numeric::Integer(i)) => Self::Int(*i),
            ValueRef::Numeric(Numeric::Float(f)) => Self::real(f64::from(*f)),
            ValueRef::Text(_) | ValueRef::Blob(_) => Self::AfterAll,
        }
    }

    /// 2^63, the least REAL above every 64-bit integer; -2^63 is `i64::MIN` exactly.
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;

    fn real(r: f64) -> Self {
        if r >= Self::TWO_POW_63 {
            return Self::AfterAll;
        }
        if r < -Self::TWO_POW_63 {
            return Self::BeforeAll;
        }
        // Within [-2^63, 2^63) a REAL's floor and ceiling are integers `real_to_i64` converts
        // exactly: every REAL from 2^52 on is an integer already.
        let (floor, ceil) = (
            crate::vdbe::affinity::real_to_i64(r.floor()),
            crate::vdbe::affinity::real_to_i64(r.ceil()),
        );
        if floor == ceil {
            Self::Int(floor)
        } else {
            Self::Between(floor, ceil)
        }
    }

    /// How `rowid` orders against `value`, as [`IntProbe::of`] places a value in the rowid's
    /// column (ascending, NULLs first).
    fn order_of(rowid: i64, value: &ValueRef<'_>) -> Ordering {
        match Self::of(value, false) {
            Self::BeforeAll => Ordering::Greater,
            Self::AfterAll => Ordering::Less,
            Self::Int(i) => rowid.cmp(&i),
            Self::Between(floor, _) => {
                if rowid <= floor {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
        }
    }
}

/// A point between keys that a move starts from.
enum Point<'a> {
    /// Before every key.
    First,
    /// Past every key.
    Last,
    /// Just short of this key.
    Below(&'a [u8]),
    /// Just past this key.
    Above(&'a [u8]),
    /// A seek's place among an index's records: past every record that compares below the seek's
    /// values, with records equal on them placed by the seek's tie (SQLite's `default_rc`).
    Probe {
        values: &'a [ValueRef<'a>],
        compare: RecordCompare,
        tie: Ordering,
    },
}

// Per-thread cursor epoch counter giving each `VersionedCursor` a disjoint 32-bit copy-ID
// namespace with zero cross-core atomic cache-line bouncing (`no-shared-writes`).
thread_local! {
    static CURSOR_EPOCH: LocalCell<u64> = const { LocalCell::new(1) };
}

fn next_cursor_copy_base() -> u64 {
    CURSOR_EPOCH.with(|cell| {
        let epoch = cell.get();
        let next = epoch.wrapping_add(1).max(1);
        cell.set(next);
        epoch.wrapping_shl(32)
    })
}

/// The rows of one leaf a cursor copied, as its snapshot sees them, in key order.
#[derive(Default)]
struct Rows {
    /// Amphora (QT.7 on the versioned storage): this copy's unique number within this cursor's
    /// namespace, so a column batch decoded from it is known for it alone (`vdbe/leaf_batch.rs`).
    copy: u64,
    /// Per-cursor local counter incremented on every leaf copy / exact lookup (zero atomics).
    next_copy: u64,
    leaf: u64,
    version: u64,
    low: Option<Vec<u8>>,
    high: Option<Vec<u8>>,
    right: Option<u64>,
    /// Whether this buffer holds a single row fetched directly via optimistic `VTree::get_into`
    /// (`eq_only: true` point lookup) rather than a copied leaf slice.
    exact: bool,
    /// `Txn::mutation_seq()` when this copy (or single-row fetch) was populated; unchanged
    /// `mutation_seq` proves no write in our transaction invalidated our snapshot view.
    mutation_seq: u64,
    /// Whether the copy runs to the leaf's last cell: not when copied going back from a point
    /// inside it.
    end: bool,
    /// The nearest key the leaf holds on the point's other side (going forward, the cell just
    /// before it, else the leaf's lower bound; going back, the cell at it, else its upper bound;
    /// none: past every key that way): where a read from a probe is kept from, or to.
    edge: Option<Vec<u8>>,
    /// Each row's key and its cell's value, as copied.
    bytes: Vec<u8>,
    /// Each row's start in `bytes`, its key's length and its cell's value's length.
    at: Vec<(usize, usize, usize)>,
    joined: Joined,
}

/// The value, whole, of the row of a copy the cursor last read whose value continues in the
/// overflow tree: one row's, at most [`overflow::max_value`] bytes, so a copy's other rows'
/// chunks are never read unless the cursor reads those rows.
#[derive(Default)]
struct Joined {
    /// The copy (`Rows::copy`, unique to it) and row `value` is of; none while it is of no row.
    row: Option<(u64, usize)>,
    value: Vec<u8>,
    #[cfg(test)]
    joins: u64,
}

/// Row `i`'s key and its cell's value in a copy's `bytes` and `at`.
fn cell<'a>(
    bytes: &'a [u8],
    at: &[(usize, usize, usize)],
    i: usize,
) -> Result<(&'a [u8], &'a [u8])> {
    let &(start, key, value) = at
        .get(i)
        .ok_or_else(|| corrupt("a row past the leaf's copy"))?;
    let mid = start.checked_add(key).ok_or(LimboError::IntegerOverflow)?;
    let end = mid.checked_add(value).ok_or(LimboError::IntegerOverflow)?;
    let k = bytes
        .get(start..mid)
        .ok_or_else(|| corrupt("a key past the copy"))?;
    let v = bytes
        .get(mid..end)
        .ok_or_else(|| corrupt("a value past the copy"))?;
    Ok((k, v))
}

fn keep(slot: &mut Option<Vec<u8>>, from: Option<&[u8]>) {
    match (slot.as_mut(), from) {
        (Some(v), Some(b)) => {
            v.clear();
            v.extend_from_slice(b);
        }
        (None, Some(b)) => *slot = Some(b.to_vec()),
        (_, None) => *slot = None,
    }
}

impl Rows {
    fn with_cursor_epoch() -> Self {
        Self {
            next_copy: next_cursor_copy_base(),
            ..Self::default()
        }
    }

    #[inline]
    fn bump_copy(&mut self) {
        self.next_copy = self.next_copy.wrapping_add(1);
        self.copy = self.next_copy;
    }

    /// Releases or clears the joined overflow buffer when leaving a row/leaf copy (`AC-NS.2.4`):
    /// preserves capacity for reuse only when the previous copy joined an overflow value AND the
    /// new row/leaf also contains an overflow cell; otherwise releases the allocation immediately.
    #[inline]
    fn release_joined(&mut self, used_last_copy: bool, has_overflow: bool) {
        if self.joined.value.capacity() > 0 {
            if used_last_copy && has_overflow {
                self.joined.value.clear();
            } else {
                self.joined.value = Vec::new();
            }
        }
    }

    fn len(&self) -> usize {
        self.at.len()
    }

    fn is_empty(&self) -> bool {
        self.at.is_empty()
    }

    /// Row `i`'s key and its cell's value: the value's head alone where it continues in the
    /// overflow tree.
    fn row(&self, i: usize) -> Result<(&[u8], &[u8])> {
        cell(&self.bytes, &self.at, i)
    }

    fn key(&self, i: usize) -> Result<&[u8]> {
        self.row(i).map(|(k, _)| k)
    }

    /// Row `i`'s key and its value whole (`AC-NS.2.4`): a value that continues in the overflow
    /// tree has its chunks put back as `snap`, the copy's snapshot, sees them, once for every
    /// read of the row. While the copy is the leaf's rows (`VersionedCursor::fresh`), so are the
    /// chunks: a row's chunks are written only with its cell, which moves the leaf's version.
    fn whole(
        &mut self,
        i: usize,
        db: &Database,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
    ) -> Result<(&[u8], &[u8])> {
        let Self {
            copy,
            bytes,
            at,
            joined,
            ..
        } = self;
        let (k, v) = cell(bytes, at, i)?;
        if !overflow::continues(k, v) {
            return Ok((k, v));
        }
        let row = Some((*copy, i));
        if joined.row != row {
            joined.row = None;
            joined.value.clear();
            joined.value.extend_from_slice(v);
            if let Err(e) = db.join(d, snap, tree, k, &mut joined.value) {
                joined.value = Vec::new();
                return Err(e);
            }
            // CLRS §17.4 quarter-capacity contraction (matching `redo.rs`): avoid retaining a
            // huge overflow allocation once the cursor moves to smaller overflow rows.
            if joined.value.capacity() > joined.value.len().saturating_mul(4) {
                joined.value.shrink_to(joined.value.len());
            }
            joined.row = row;
            #[cfg(test)]
            {
                joined.joins += 1;
            }
        }
        Ok((k, &joined.value))
    }

    /// [`Rows::whole`] for speculative cursors: resolves overflow chunks (`tree = 2`) from the
    /// chained [`VersionedOverlay`] first and falls back to live `db` at `snap`.
    fn whole_speculative(
        &mut self,
        i: usize,
        db: &Database,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
        overlay: &SharedSpeculative,
    ) -> Result<(&[u8], &[u8])> {
        let Self {
            copy,
            bytes,
            at,
            joined,
            ..
        } = self;
        let (k, v) = cell(bytes, at, i)?;
        if !overflow::continues(k, v) {
            return Ok((k, v));
        }
        let row = Some((*copy, i));
        if joined.row != row {
            joined.row = None;
            joined.value.clear();
            joined.value.extend_from_slice(v);
            let max_chunks = overflow::max_chunks(k)?;
            let ov_guard = overlay.lock();
            let ov = ov_guard.as_ref().ok_or_else(ended)?;
            for idx in 0..=max_chunks {
                let ck = overflow::chunk_key(tree, k, idx);
                let chunk_opt = match ov.lookup(2, &ck) {
                    OverlayLookup::Put(bytes) => Some(bytes.to_vec()),
                    OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => None,
                    OverlayLookup::Fallthrough => db.v.with_tree_at(2, snap, |chunks| {
                        chunks.get(&db.v.pool, d, &db.v.clock, snap, &ck)
                    })?,
                };
                match chunk_opt {
                    Some(chunk) => {
                        joined
                            .value
                            .try_reserve(chunk.len())
                            .map_err(|_| LimboError::OutOfMemory)?;
                        joined.value.extend_from_slice(&chunk);
                    }
                    None => break,
                }
            }
            if joined.value.capacity() > joined.value.len().saturating_mul(4) {
                joined.value.shrink_to(joined.value.len());
            }
            joined.row = row;
            #[cfg(test)]
            {
                joined.joins += 1;
            }
        }
        Ok((k, &joined.value))
    }

    /// How many rows' chunks were put back (tests count the work a read does).
    #[cfg(test)]
    fn joins(&self) -> u64 {
        self.joined.joins
    }

    #[cfg(test)]
    fn joined_capacity(&self) -> usize {
        self.joined.value.capacity()
    }

    /// An empty copy of no leaf, spanning every key: a tree with no committed rows.
    fn copy_nothing(&mut self) {
        self.joined.row = None;
        self.release_joined(false, false);
        self.bump_copy();
        self.exact = false;
        self.leaf = 0;
        self.version = 0;
        (self.low, self.high, self.right, self.edge) = (None, None, None, None);
        self.end = true;
        self.bytes.clear();
        self.at.clear();
    }

    /// Copies `leaf`'s rows on `after`'s side of the point it was read for, as `snap` sees them.
    fn copy(
        &mut self,
        vt: &VTree,
        db: &Database,
        snap: &Snapshot,
        leaf: Leaf<'_>,
        after: bool,
        include_graveyard: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<()> {
        let used_last_copy = self.joined.row.take().is_some();
        let had_joined_cap = self.joined.value.capacity() > 0;
        let mut has_overflow = false;
        self.bump_copy();
        self.exact = false;
        self.leaf = leaf.no;
        self.version = leaf.version;
        let high = super::page::high(leaf.page)?;
        keep(&mut self.low, leaf.low);
        keep(&mut self.high, high);
        self.right = super::page::right(leaf.page)?;
        self.bytes.clear();
        self.at.clear();
        let count = super::page::count(leaf.page)?;
        self.end = after || leaf.split >= count;
        let edge = if after {
            match leaf.split.checked_sub(1) {
                Some(i) => Some(super::page::key(leaf.page, i)?),
                None => leaf.low,
            }
        } else if leaf.split < count {
            Some(super::page::key(leaf.page, leaf.split)?)
        } else {
            high
        };
        keep(&mut self.edge, edge);
        let cells = if after {
            leaf.split..count
        } else {
            0..leaf.split
        };
        let (bytes, at) = (&mut self.bytes, &mut self.at);
        let slice = LeafSlice {
            page: leaf.page,
            cells,
            low: leaf.low,
            high,
        };
        let _ =
            vt.leaf_rows_bounded(&db.v.clock, snap, slice, include_graveyard, |key, value| {
                if had_joined_cap && !has_overflow && overflow::continues(key, value) {
                    has_overflow = true;
                }
                at.push((bytes.len(), key.len(), value.len()));
                bytes.extend_from_slice(key);
                bytes.extend_from_slice(value);
                Ok(true)
            })?;
        self.release_joined(used_last_copy, has_overflow);
        Ok(())
    }
}

/// A transaction the cursors of one connection write in: `None` once it has ended (committed or
/// rolled back while a cursor still held it), which a cursor's write is refused for.
pub type SharedTxn = Arc<Mutex<Option<Txn>>>;

/// What a cursor may do: read as a snapshot sees the tree, write in a live transaction, or execute
/// speculatively against a budget-charged [`VersionedOverlay`] without mutating live storage.
pub enum Access {
    Read(Snapshot),
    Write(SharedTxn),
    Speculative {
        snap: Snapshot,
        overlay: SharedSpeculative,
    },
}

/// What a speculative cursor ([`Access::Speculative`]; `None` on every other cursor) keeps beside the
/// committed rows it walks: its overlay chain, and the rows the chain stages on the cursor's tree, in
/// the tree's order. The committed rows are never gathered: each leaf's copy is laid under the staged
/// rows of its span ([`SpeculativeCursor::lay_over`]), so a move costs its descent and the rows it
/// reads, whatever the table's size.
struct SpeculativeCursor {
    overlay: SharedSpeculative,
    /// The newest row the chain puts under each key of the tree, sorted. A key the chain removed has
    /// none: [`VersionedOverlay::lookup`] says so of the committed row it hides.
    staged: Vec<(Vec<u8>, Vec<u8>)>,
    /// The overlay's `mutation_seq` the staged rows were read at; none before the first read.
    staged_at: Option<u64>,
    /// Whether the chain made or dropped the tree, which then has no committed rows.
    hides_committed: bool,
    /// The most rows the last copy could take: one where a walk starts, so a seek asks the chain
    /// about the row it lands on and no other, and twice the copy before's as the walk goes on.
    window: usize,
    /// What `staged` is charged to, and the bytes charged (`CLAUDE.md §2`).
    source: Option<Arc<dyn super::memory::Source>>,
    charged: u64,
    /// The buffers the next copy is laid in, then traded with the cursor's.
    laid: Vec<Laid>,
    bytes: Vec<u8>,
    at: Vec<(usize, usize, usize)>,
}

/// A row of a speculative cursor's copy, by its place in the side it comes from.
#[derive(Clone, Copy)]
enum Laid {
    Committed(usize),
    Staged(usize),
}

/// A leaf a walk goes on from, with its lower bound (none: the leftmost leaf).
type OnFrom = (u64, Option<Vec<u8>>);

/// The tree a speculative walk reads, and the snapshot its committed rows are read at.
#[derive(Clone, Copy)]
struct Walked<'a> {
    db: &'a Database,
    snap: &'a Snapshot,
    tree: u64,
    order: &'a KeyOrder,
}

impl SpeculativeCursor {
    fn new(overlay: SharedSpeculative) -> Box<Self> {
        Box::new(Self {
            overlay,
            staged: Vec::new(),
            staged_at: None,
            hides_committed: false,
            window: 1,
            source: None,
            charged: 0,
            laid: Vec::new(),
            bytes: Vec::new(),
            at: Vec::new(),
        })
    }

    /// Reads the chain's rows of `tree` again where the overlay has changed since they were read,
    /// charged before they are copied: the `mutation_seq` they are now those of.
    fn read_staged(&mut self, tree: u64, order: &KeyOrder) -> Result<u64> {
        let overlay = Arc::clone(&self.overlay);
        let guard = overlay.lock();
        let ov = guard.as_ref().ok_or_else(ended)?;
        let seq = ov.mutation_seq();
        if self.staged_at == Some(seq) {
            return Ok(seq);
        }
        self.drop_staged();
        let source = ov.source();
        let bound = ov.overlay_tree_row_bytes_bound(tree)?;
        if bound > 0 {
            source.take("speculative_cursor_rows", bound)?;
        }
        self.source = Some(Arc::clone(&source));
        self.charged = bound;
        self.staged = ov.merge_tree_rows(tree, Vec::new(), &*order.comparator());
        let mut held: u64 = 0;
        for (key, value) in &self.staged {
            held = held
                .checked_add(staged_row_bytes(key.len(), value.len())?)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        // The bound counts a key's row once for each overlay that puts it.
        let spare = bound.saturating_sub(held);
        if spare > 0 {
            self.charged = held;
            source.give(spare);
        }
        self.hides_committed = ov.tree_status(tree).is_some();
        self.staged_at = Some(seq);
        Ok(seq)
    }

    /// Follows the cursor's own put of `value` under `key` (none: its removal), which took the
    /// overlay from `was` to `now`, so a run of them reads the chain's rows once. Where the staged
    /// rows aren't those at `was`, or the new row's room is refused, the next read takes them from
    /// the chain again.
    fn follow(
        &mut self,
        (was, now): (u64, u64),
        order: &KeyOrder,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<()> {
        if self.staged_at != Some(was) {
            return Ok(());
        }
        let place = self.first_staged(|k| Ok(order.order(k, key)? == Ordering::Less))?;
        if self.staged.get(place).is_some_and(|(k, _)| k == key) {
            let (k, v) = self.staged.remove(place);
            let bytes = staged_row_bytes(k.len(), v.len())?;
            drop((k, v));
            self.charged = self.charged.saturating_sub(bytes);
            if let Some(source) = &self.source {
                source.give(bytes);
            }
        }
        if let Some(value) = value {
            let bytes = staged_row_bytes(key.len(), value.len())?;
            let granted = self
                .source
                .as_ref()
                .is_some_and(|source| source.take("speculative_cursor_rows", bytes).is_ok());
            if !granted {
                self.drop_staged();
                return Ok(());
            }
            self.charged = self.charged.saturating_add(bytes);
            self.staged.insert(place, (key.to_vec(), value.to_vec()));
        }
        self.staged_at = Some(now);
        Ok(())
    }

    fn drop_staged(&mut self) {
        self.staged_at = None;
        drop(std::mem::take(&mut self.staged));
        let refund = std::mem::take(&mut self.charged);
        if let Some(source) = self.source.as_ref().filter(|_| refund > 0) {
            source.give(refund);
        }
    }

    /// The place of the first staged row `before` doesn't hold for: it holds for those up to it.
    fn first_staged(&self, mut before: impl FnMut(&[u8]) -> Result<bool>) -> Result<usize> {
        let mut failed = None;
        let place = self.staged.partition_point(|(key, _)| {
            before(key).unwrap_or_else(|error| {
                failed = Some(error);
                false
            })
        });
        failed.map_or(Ok(place), Err)
    }

    fn staged_row(&self, i: usize) -> Result<(&[u8], &[u8])> {
        self.staged
            .get(i)
            .map(|(key, value)| (key.as_slice(), value.as_slice()))
            .ok_or_else(|| corrupt("a row past the staged rows"))
    }

    /// The nearest key on the far side of a walk's point, the leaf's (`Rows::edge`) or the
    /// chain's, whichever is nearer; `place` is the first staged row past the point.
    fn edge(
        &self,
        rows: &Rows,
        order: &KeyOrder,
        place: usize,
        after: bool,
    ) -> Result<Option<Vec<u8>>> {
        let staged = if after {
            place.checked_sub(1)
        } else {
            Some(place)
        }
        .and_then(|i| self.staged.get(i))
        .map(|(key, _)| key);
        let (leaf, staged) = match (&rows.edge, staged) {
            (Some(leaf), Some(staged)) => (leaf, staged),
            (leaf, staged) => return Ok(leaf.as_ref().or(staged).cloned()),
        };
        let farther = if after {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        Ok(Some(if order.order(leaf, staged)? == farther {
            staged.clone()
        } else {
            leaf.clone()
        }))
    }

    /// Lays the chain's rows over `rows`, a leaf's committed rows on one side of a walk's point
    /// (`after` it, else before it; `before` tells the sides apart). The staged rows of the leaf's
    /// span on that side take their places among them, and the committed rows the chain put again
    /// or removed leave. What stays is the run of rows nearest the point: as many as the walk's
    /// window, up to a page's bytes, and one at least where the leaf has any.
    ///
    /// Returns the place of the first staged row past the point.
    fn lay_over(
        &mut self,
        rows: &mut Rows,
        walked: Walked<'_>,
        before: Before<'_>,
        after: bool,
    ) -> Result<usize> {
        let Walked {
            db,
            snap,
            tree,
            order,
        } = walked;
        let place = self.first_staged(|key| before(key))?;
        let short_of = |bound: &Option<Vec<u8>>| {
            bound
                .as_ref()
                .map(|b| self.first_staged(|key| Ok(order.order(key, b)? == Ordering::Less)))
                .transpose()
        };
        let mut staged = if after {
            place
                ..short_of(&rows.high)?
                    .unwrap_or(self.staged.len())
                    .max(place)
        } else {
            short_of(&rows.low)?.unwrap_or(0).min(place)..place
        };
        let mut committed = 0..rows.len();
        let nearest = |side: &std::ops::Range<usize>| {
            let mut side = side.clone();
            if after {
                side.next()
            } else {
                side.next_back()
            }
        };
        let pass = |side: &mut std::ops::Range<usize>| {
            if after {
                side.next()
            } else {
                side.next_back()
            }
        };
        let mut laid = std::mem::take(&mut self.laid);
        laid.clear();
        let mut bytes = 0usize;
        let guard = self.overlay.lock();
        let ov = guard.as_ref().ok_or_else(ended)?;
        while laid.len() < self.window && bytes < super::page::PAGE_SIZE {
            let next = match (nearest(&committed), nearest(&staged)) {
                (None, None) => break,
                (Some(c), None) => Laid::Committed(c),
                (None, Some(s)) => Laid::Staged(s),
                (Some(c), Some(s)) => {
                    match (order.order(rows.key(c)?, self.staged_row(s)?.0)?, after) {
                        (Ordering::Equal, _) => {
                            let _ = pass(&mut committed);
                            Laid::Staged(s)
                        }
                        (Ordering::Less, true) | (Ordering::Greater, false) => Laid::Committed(c),
                        (Ordering::Less, false) | (Ordering::Greater, true) => Laid::Staged(s),
                    }
                }
            };
            let (key, value) = match next {
                Laid::Committed(c) => {
                    let _ = pass(&mut committed);
                    let row = rows.row(c)?;
                    if ov.lookup(tree, row.0) != OverlayLookup::Fallthrough {
                        continue;
                    }
                    row
                }
                Laid::Staged(s) => {
                    let _ = pass(&mut staged);
                    self.staged_row(s)?
                }
            };
            bytes = bytes.saturating_add(key.len()).saturating_add(value.len());
            laid.push(next);
        }
        drop(guard);
        if !after {
            laid.reverse();
        }
        let mut out = std::mem::take(&mut self.bytes);
        let mut at = std::mem::take(&mut self.at);
        out.clear();
        at.clear();
        for row in &laid {
            let resolved: Vec<u8>;
            let (key, value) = match *row {
                Laid::Committed(c) => {
                    let (key, value) = rows.row(c)?;
                    if db.v.has_escrow() {
                        resolved =
                            db.v.resolve_escrow_record_at(tree, key, snap.start, value.to_vec())?;
                        (key, resolved.as_slice())
                    } else {
                        (key, value)
                    }
                }
                Laid::Staged(s) => self.staged_row(s)?,
            };
            at.push((out.len(), key.len(), value.len()));
            out.extend_from_slice(key);
            out.extend_from_slice(value);
        }
        self.laid = laid;
        self.bytes = std::mem::replace(&mut rows.bytes, out);
        self.at = std::mem::replace(&mut rows.at, at);
        // Going back, the copy stops at the point: the chain's rows past it in the leaf's span are
        // read once the walk turns forward.
        rows.end = after && committed.is_empty() && staged.is_empty();
        Ok(place)
    }
}

impl Drop for SpeculativeCursor {
    fn drop(&mut self) {
        self.drop_staged();
    }
}

/// The bytes a staged row keeps: its key, its value, and their place.
fn staged_row_bytes(key_len: usize, val_len: usize) -> Result<u64> {
    let total = key_len
        .checked_add(val_len)
        .and_then(|n| n.checked_add(std::mem::size_of::<(Vec<u8>, Vec<u8>)>()))
        .ok_or(LimboError::IntegerOverflow)?;
    u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)
}

fn ended() -> LimboError {
    LimboError::TxError("versioned cursor: its transaction has ended".into())
}

/// Where a cursor is.
#[derive(Debug)]
enum At {
    /// On no row: before the first, past the last, or not yet placed.
    Nowhere,
    /// On row `i` of its copy of a leaf.
    Row(usize),
    /// On the row under this key, put by the cursor since its leaf was copied.
    Put(CursorKey),
    /// Where the row under this key was, removed by the cursor: the next row is the first after
    /// it, the previous the last before it (SQLite's cursor after a delete).
    Gap(CursorKey),
}

/// For a numeric SQLite value that has both an `Integer` and a `Float` encoding comparing `Equal`,
/// returns `(min_byte_encoding, max_byte_encoding)` ordered by SQLite record serial-type bytes
/// (`Float` = 7 < `Integer(0/1)` = 8/9; `Integer(other)` = 1..6 < `Float` = 7).
fn numeric_encoding_bounds(v: ValueRef<'_>) -> Option<(ValueRef<'_>, ValueRef<'_>)> {
    match v {
        ValueRef::Numeric(Numeric::Integer(i)) => {
            let f = NonNan::from(i);
            if Numeric::Integer(i) == Numeric::Float(f) {
                if i == 0 || i == 1 {
                    Some((
                        ValueRef::Numeric(Numeric::Float(f)),
                        ValueRef::Numeric(Numeric::Integer(i)),
                    ))
                } else {
                    Some((
                        ValueRef::Numeric(Numeric::Integer(i)),
                        ValueRef::Numeric(Numeric::Float(f)),
                    ))
                }
            } else {
                None
            }
        }
        ValueRef::Numeric(Numeric::Float(f)) => {
            let i = crate::numeric::real_same_as_int(f64::from(f))?;
            let canon_f = NonNan::from(i);
            if i == 0 || i == 1 {
                Some((
                    ValueRef::Numeric(Numeric::Float(canon_f)),
                    ValueRef::Numeric(Numeric::Integer(i)),
                ))
            } else {
                Some((
                    ValueRef::Numeric(Numeric::Integer(i)),
                    ValueRef::Numeric(Numeric::Float(canon_f)),
                ))
            }
        }
        _ => None,
    }
}

/// The executor's cursor on one tree of a versioned database.
pub struct VersionedCursor {
    db: Arc<Database>,
    tree: u64,
    /// Long-lived handle to this tree's [`VTree`], checked against the catalog to avoid repeated
    /// `enter_reclaim_epoch` + `ArcSwap::load` per seek/insert; recycled cursors never cross DDL.
    vtree: HeldTree,
    root_page: i64,
    order: KeyOrder,
    snap: Snapshot,
    txn: Option<SharedTxn>,
    /// The connection's pager, which the executor asks a cursor for; this storage keeps no page
    /// in it.
    pager: Arc<Pager>,
    d: Descender,
    rows: Rows,
    at: At,
    null_flag: bool,
    record: Option<ImmutableRecord>,
    /// The row's newest version, which the cursor's transaction locked ([`VersionedCursor::lock_row`]):
    /// what the cursor's columns are until it moves, its snapshot's otherwise.
    moved: Option<Vec<u8>>,
    /// The row incremental blob I/O stands on (`sqlite3_blob_open`), as the handle last saw it.
    blob: Option<BlobPin>,
    /// Whether the blob handle's row was written by another cursor or removed: refused for good
    /// (SQLite's expired handle, `SQLITE_ABORT`).
    blob_expired: bool,
    /// Recycled record buffers for tight SSI prefix-bound serialization in
    /// [`VersionedCursor::seek_values_unique_exact`] (zero steady-state allocations).
    prefix_lo_buf: Option<RecordBuf>,
    prefix_hi_buf: Option<RecordBuf>,
    /// Amphora (G7 step 2, `AC-NS.2.7`): the connection whose statement steps this cursor. A walk
    /// over many leaves (a count, a clear, a skip past rows the snapshot can't see) asks it at
    /// each leaf whether the statement was interrupted, so it stops there, not at the tree's end.
    conn: Weak<Connection>,
    /// Generation ID of `self.db` when this cursor was opened, preventing cross-generation cursor
    /// reuse even if allocator addresses repeat after [`Storage::install_snapshot`].
    gen_id: u64,
    /// Cold speculative overlay state (`None` on all non-speculative cursors).
    speculative: Option<Box<SpeculativeCursor>>,
    /// This cursor among the connection's, for its yield injector's bookkeeping (tests only).
    #[cfg(any(test, injected_yields))]
    yield_instance: u64,
}

/// What [`VersionedCursor::lock_row`] took: the version the cursor's snapshot sees, a later one, to be
/// judged again, or a row a later commit removed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RowLocked {
    Held,
    Moved,
    Gone,
}

/// Amphora (QT.7 on the versioned storage, G7 step 2): the copy of the table leaf a cursor stands
/// on, for the executor's column batches (`vdbe/leaf_batch.rs`): the copy's number, the row the
/// cursor is on, and each row's record.
pub(crate) struct LeafUnderCursor<'a> {
    pub(crate) copy: u64,
    pub(crate) cell: usize,
    rows: &'a Rows,
}

impl LeafUnderCursor<'_> {
    /// The rows in the copy.
    pub(crate) fn cell_count(&self) -> usize {
        self.rows.len()
    }

    /// Row `i`'s record; none where it continues in the overflow tree (`AC-NS.2.4`), a row the
    /// executor then reads row-at-a-time, its chunks put back.
    pub(crate) fn payload(&self, i: usize) -> Option<&[u8]> {
        let (key, value) = self.rows.row(i).ok()?;
        if overflow::continues(key, value) {
            None
        } else {
            Some(value)
        }
    }
}

/// Refuses with `Interrupt` once `conn`'s statement is interrupted (`sqlite3_interrupt`); asked a
/// leaf at a time, never a row at a time.
fn stop_if_interrupted(conn: &Weak<Connection>) -> Result<()> {
    match conn.upgrade() {
        Some(conn) if conn.is_interrupted() => Err(LimboError::Interrupt),
        _ => Ok(()),
    }
}

/// The row a blob handle stands on: its key, and its record as the handle last read or wrote it.
struct BlobPin {
    key: Vec<u8>,
    value: Vec<u8>,
}

impl VersionedCursor {
    /// Heap bytes owned by this cursor beside itself (descender routing cache, copied leaf rows,
    /// joined overflow buffer, and positioned key/record buffers).
    pub(crate) fn heap_bytes(&self) -> usize {
        let rows_bytes = self
            .rows
            .low
            .as_ref()
            .map_or(0, Vec::capacity)
            .saturating_add(self.rows.high.as_ref().map_or(0, Vec::capacity))
            .saturating_add(self.rows.edge.as_ref().map_or(0, Vec::capacity))
            .saturating_add(self.rows.bytes.capacity())
            .saturating_add(self.rows.at.capacity().saturating_mul(std::mem::size_of::<(
                usize,
                usize,
                usize,
            )>()))
            .saturating_add(self.rows.joined.value.capacity());
        let at_bytes = match &self.at {
            At::Put(k) | At::Gap(k) if k.spilled() => k.capacity(),
            _ => 0,
        };
        let blob_bytes = self
            .blob
            .as_ref()
            .map_or(0, |b| b.key.capacity().saturating_add(b.value.capacity()));
        [
            std::mem::size_of::<Self>(),
            self.d.heap_bytes(),
            rows_bytes,
            at_bytes,
            self.record.as_ref().map_or(0, |r| r.get_payload().len()),
            self.moved.as_ref().map_or(0, Vec::capacity),
            blob_bytes,
            self.prefix_lo_buf.as_ref().map_or(0, RecordBuf::capacity),
            self.prefix_hi_buf.as_ref().map_or(0, RecordBuf::capacity),
        ]
        .into_iter()
        .fold(0usize, usize::saturating_add)
    }

    /// A cursor on tree `tree` of `db`, whose keys `order` orders (the order its comparison was
    /// opened with).
    pub fn new(
        db: Arc<Database>,
        tree: u64,
        order: KeyOrder,
        access: Access,
        pager: Arc<Pager>,
    ) -> Result<Self> {
        let root_page = i64::try_from(tree).map_err(|_| LimboError::IntegerOverflow)?;
        let (snap, txn, speculative) = match access {
            Access::Read(snap) => (snap, None, None),
            Access::Write(txn) => {
                let snap = txn.lock().as_ref().ok_or_else(ended)?.snapshot();
                (snap, Some(txn), None)
            }
            Access::Speculative { snap, overlay } => {
                (snap, None, Some(SpeculativeCursor::new(overlay)))
            }
        };
        let vtree = if speculative.is_some() {
            match db.v.tree_arc(tree, &snap) {
                Ok(vt) => vt,
                Err(_) => db.v.tree_arc(1, &snap)?,
            }
        } else {
            db.v.tree_arc(tree, &snap)?
        };
        Ok(Self {
            db,
            tree,
            vtree,
            root_page,
            order,
            snap,
            txn,
            pager,
            d: Descender::new(),
            rows: Rows::with_cursor_epoch(),
            at: At::Nowhere,
            null_flag: false,
            record: None,
            moved: None,
            blob: None,
            blob_expired: false,
            prefix_lo_buf: None,
            prefix_hi_buf: None,
            conn: Weak::new(),
            gen_id: 0,
            speculative,
            #[cfg(any(test, injected_yields))]
            yield_instance: 0,
        })
    }

    /// Stamps this cursor with its owning [`super::switch::Generation::gen_id`].
    #[inline]
    pub(crate) fn with_gen_id(mut self, gen_id: u64) -> Self {
        self.gen_id = gen_id;
        self
    }

    /// Whether this recycled cursor targets the exact same `(db, gen_id, tree)` at the same catalog
    /// epoch, on a tree not dropped when it opened (`AC-NS.2.5`, `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
    #[inline]
    pub(crate) fn can_reuse_for(
        &self,
        db: &Arc<Database>,
        gen_id: u64,
        tree: u64,
        catalog_epoch: u64,
    ) -> bool {
        self.speculative.is_none()
            && self.gen_id == gen_id
            && Arc::ptr_eq(&self.db, db)
            && self.tree == tree
            && self.vtree.reusable_at(catalog_epoch)
    }

    #[inline]
    pub(crate) fn belongs_to(&self, db: &Arc<Database>) -> bool {
        Arc::ptr_eq(&self.db, db)
    }

    /// Detaches this cursor from its ended transaction/snapshot on `Statement::reset()` so idle
    /// prepared statements never pin a `SharedTxn` or snapshot while keeping the heap allocation,
    /// warm `Descender` inner-page cache, `Rows` buffers, `ImmutableRecord`, and prefix buffers.
    pub(crate) fn rebind_idle(&mut self) {
        self.txn = None;
        self.speculative = None;
        self.snap = Snapshot::idle();
        self.at = At::Nowhere;
        self.null_flag = false;
        self.leave();
        self.blob = None;
        self.blob_expired = false;
        self.rows.exact = false;
        let retain_cap = super::page::PAGE_SIZE.saturating_mul(2);
        if self.rows.bytes.capacity() > retain_cap {
            self.rows.bytes = Vec::new();
            self.rows.at = Vec::new();
        } else {
            self.rows.bytes.clear();
            self.rows.at.clear();
        }
        self.rows.joined.row = None;
        if self.rows.joined.value.capacity() > 0 {
            self.rows.joined.value = Vec::new();
        }
        self.rows.bump_copy();
    }

    /// Rebinds an idle recycled cursor in place to `access` with zero heap allocations.
    pub(crate) fn rebind(&mut self, access: Access) -> Result<()> {
        let (snap, txn, speculative) = match access {
            Access::Read(snap) => (snap, None, None),
            Access::Write(txn) => {
                let snap = txn.lock().as_ref().ok_or_else(ended)?.snapshot();
                (snap, Some(txn), None)
            }
            Access::Speculative { snap, overlay } => {
                (snap, None, Some(SpeculativeCursor::new(overlay)))
            }
        };
        if speculative.is_none() && self.vtree.current(&self.db.v, Some(snap.start)).is_none() {
            self.vtree = self.db.v.tree_arc(self.tree, &snap)?;
        }
        self.snap = snap;
        self.txn = txn;
        self.speculative = speculative;
        self.at = At::Nowhere;
        self.null_flag = false;
        self.leave();
        self.blob = None;
        self.blob_expired = false;
        self.rows.exact = false;
        let retain_cap = super::page::PAGE_SIZE.saturating_mul(2);
        if self.rows.bytes.capacity() > retain_cap {
            self.rows.bytes = Vec::new();
            self.rows.at = Vec::new();
        } else {
            self.rows.bytes.clear();
            self.rows.at.clear();
        }
        self.rows.joined.row = None;
        self.rows.bump_copy();
        Ok(())
    }

    /// The copy of the table leaf the cursor stands on (QT.7 on the versioned storage): none on
    /// an index, a blob handle's row, a null row, a row the cursor put or removed since the copy,
    /// or a copy no longer the leaf's rows (the row is then read again, row-at-a-time).
    pub(crate) fn table_leaf_under_cursor(&self) -> Option<LeafUnderCursor<'_>> {
        if self.null_flag
            || self.speculative.is_some()
            || self.rows.exact
            || self.order.info().is_some()
            || self.blob.is_some()
            || self.moved.is_some()
        {
            return None;
        }
        let At::Row(cell) = self.at else {
            return None;
        };
        if !self.fresh().ok()? {
            return None;
        }
        Some(LeafUnderCursor {
            copy: self.rows.copy,
            cell,
            rows: &self.rows,
        })
    }

    /// The pager the cursor's statement runs beside (its statement memory budget).
    pub(crate) fn pager(&self) -> &Arc<Pager> {
        &self.pager
    }

    /// The cursor watched by `conn` (G7 step 2, `AC-NS.2.7`): its long walks stop at the next leaf
    /// once `conn`'s statement is interrupted, and in tests the connection's yield injector pauses
    /// it where it pauses the pager's cursor.
    pub(crate) fn watched_by(mut self, conn: &Arc<Connection>) -> Self {
        self.conn = Arc::downgrade(conn);
        #[cfg(any(test, injected_yields))]
        {
            self.yield_instance = conn.next_yield_instance_id();
        }
        self
    }

    /// The pause the connection's yield injector asks for at `point`, before the step does any of
    /// its work, so the step re-entered does it all once.
    #[cfg(any(test, injected_yields))]
    fn injected<T>(&self, point: CursorYieldPoint) -> Option<IOResult<T>> {
        let conn = self.conn.upgrade()?;
        crate::mvcc::yield_hooks::maybe_inject_io_yield(
            conn.yield_injector().as_ref(),
            self.yield_instance,
            self.tree,
            point,
        )
    }

    /// Current mutation sequence of this cursor's transaction (`0` for read-only snapshots).
    fn current_mutation_seq(&self) -> Option<u64> {
        if let Some(ref spec) = self.speculative {
            return spec
                .overlay
                .lock()
                .as_ref()
                .map(VersionedOverlay::mutation_seq);
        }
        match &self.txn {
            None => Some(0),
            Some(shared) => shared.lock().as_ref().map(|txn| txn.mutation_seq()),
        }
    }

    /// Whether the copy (or single-row fetch) still reflects everything `self.snap` sees:
    /// concurrent other transactions cannot alter `self.snap`'s immutable snapshot, so an
    /// unchanged `Txn::mutation_seq` proves freshness without re-copying leaves under write load.
    fn fresh(&self) -> Result<bool> {
        if self.speculative.is_some() {
            return Ok(self.current_mutation_seq() == Some(self.rows.mutation_seq));
        }
        if self.rows.exact {
            return Ok(self.current_mutation_seq() == Some(self.rows.mutation_seq));
        }
        if self.current_mutation_seq() == Some(self.rows.mutation_seq) {
            return Ok(true);
        }
        Ok(self.db.v.pool.version(self.rows.leaf)? == self.rows.version)
    }

    /// [`VersionedCursor::first_after`] on a speculative cursor: the same walk over the committed
    /// leaves, the chain's rows laid over each ([`SpeculativeCursor::lay_over`]), its copy at most
    /// `window` rows. Keeps the span it read past where `noted`.
    fn speculative_first_after(
        &mut self,
        point: &Point<'_>,
        from: Option<OnFrom>,
        window: usize,
        noted: bool,
    ) -> Result<bool> {
        let Self {
            db,
            tree,
            order,
            snap,
            d,
            rows,
            conn,
            speculative,
            ..
        } = self;
        let spec = speculative.as_deref_mut().ok_or_else(ended)?;
        let seq = spec.read_staged(*tree, order)?;
        spec.window = window;
        let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
        let walked = Walked {
            db,
            snap,
            tree: *tree,
            order,
        };
        let mut before = |key: &[u8]| order.before(point, key);
        let mut first_edge: Option<Vec<u8>> = None;
        if spec.hides_committed {
            rows.copy_nothing();
            let place = spec.lay_over(rows, walked, &mut before, true)?;
            first_edge = spec.edge(rows, order, place, true)?;
        } else {
            let pool = &db.v.pool;
            db.v.with_tree_at(*tree, snap, |vt| {
                let (mut leaf, mut low) = match from {
                    Some(from) => from,
                    None => vt.tree().leaf_for(pool, d, &mut before)?,
                };
                let mut leaves = 0u64;
                loop {
                    vt.tree().read_leaf(pool, leaf, low, &mut before, |l| {
                        rows.copy(vt, db, snap, l, true, |k| Ok(!order.before(point, k)?))
                    })?;
                    let place = spec.lay_over(rows, walked, &mut before, true)?;
                    if leaves == 0 {
                        first_edge = spec.edge(rows, order, place, true)?;
                    }
                    if !rows.is_empty() {
                        return Ok(());
                    }
                    let Some(right) = rows.right else {
                        return Ok(());
                    };
                    leaves = leaves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    if leaves > pool.allocated() {
                        return Err(corrupt("right links that don't end"));
                    }
                    leaf = right;
                    low = rows.high.take();
                    stop_if_interrupted(conn)?;
                }
            })?;
        }
        rows.mutation_seq = seq;
        let found = !rows.is_empty();
        self.at = if found { At::Row(0) } else { At::Nowhere };
        if noted {
            let from_key = match point {
                Point::First => None,
                Point::Below(k) | Point::Above(k) => Some(*k),
                Point::Last | Point::Probe { .. } => first_edge.as_deref(),
            };
            let to = if found { Some(self.rows.key(0)?) } else { None };
            self.note(from_key, to)?;
        }
        Ok(found)
    }

    /// [`VersionedCursor::last_before`] on a speculative cursor, as
    /// [`VersionedCursor::speculative_first_after`] is its other way.
    fn speculative_last_before(
        &mut self,
        point: &Point<'_>,
        window: usize,
        noted: bool,
    ) -> Result<bool> {
        let Self {
            db,
            tree,
            order,
            snap,
            d,
            rows,
            conn,
            speculative,
            ..
        } = self;
        let spec = speculative.as_deref_mut().ok_or_else(ended)?;
        let seq = spec.read_staged(*tree, order)?;
        spec.window = window;
        let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
        let walked = Walked {
            db,
            snap,
            tree: *tree,
            order,
        };
        let mut first_edge: Option<Vec<u8>> = None;
        if spec.hides_committed {
            rows.copy_nothing();
            let mut before = |key: &[u8]| order.before(point, key);
            let place = spec.lay_over(rows, walked, &mut before, false)?;
            first_edge = spec.edge(rows, order, place, false)?;
        } else {
            let pool = &db.v.pool;
            db.v.with_tree_at(*tree, snap, |vt| {
                // The point, then just short of the lower bound of each leaf found with no row
                // before it: each lower than the last, so the walk ends within the leaves.
                let mut bound: Option<Vec<u8>> = None;
                let mut leaves = 0u64;
                loop {
                    let short = |key: &[u8]| match &bound {
                        None => order.before(point, key),
                        Some(b) => Ok(order.order(key, b)? == Ordering::Less),
                    };
                    let mut before = short;
                    let (leaf, low) = vt.tree().leaf_for(pool, d, &mut before)?;
                    vt.tree().read_leaf(pool, leaf, low, &mut before, |l| {
                        rows.copy(vt, db, snap, l, false, short)
                    })?;
                    let place = spec.lay_over(rows, walked, &mut before, false)?;
                    if leaves == 0 {
                        first_edge = spec.edge(rows, order, place, false)?;
                    }
                    if !rows.is_empty() {
                        return Ok(());
                    }
                    let Some(low) = rows.low.take() else {
                        return Ok(());
                    };
                    leaves = leaves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    if leaves > pool.allocated() {
                        return Err(corrupt("lower bounds that don't end"));
                    }
                    bound = Some(low);
                    stop_if_interrupted(conn)?;
                }
            })?;
        }
        rows.mutation_seq = seq;
        let last = rows.len().checked_sub(1);
        self.at = last.map_or(At::Nowhere, At::Row);
        if noted {
            let to_key = match point {
                Point::Last => None,
                Point::Below(k) | Point::Above(k) => Some(*k),
                Point::First | Point::Probe { .. } => first_edge.as_deref(),
            };
            let from = last.map(|last| self.rows.key(last)).transpose()?;
            self.note(from, to_key)?;
        }
        Ok(last.is_some())
    }

    /// Where a speculative walk forward goes on from past its copy's last row: that row's key, and
    /// the rest of its leaf, or the leaf right of it; `None` where the tree ends.
    fn past_copy(&mut self) -> Result<Option<(Vec<u8>, OnFrom)>> {
        let Some(last) = self.rows.len().checked_sub(1) else {
            return Ok(None);
        };
        let key = self.rows.key(last)?.to_vec();
        if !self.rows.end {
            return Ok(Some((key, (self.rows.leaf, self.rows.low.clone()))));
        }
        Ok(self
            .rows
            .right
            .map(|right| (key, (right, self.rows.high.take()))))
    }

    /// The window of a speculative walk's next copy ([`SpeculativeCursor::window`]).
    fn wider(&self) -> usize {
        self.speculative
            .as_ref()
            .map_or(1, |spec| spec.window.saturating_mul(2))
    }

    /// Seals any active unsealed parallel epoch and renews the snapshot of an autocommit write
    /// transaction that deferred its seal at begin and has neither read nor written since, so
    /// read-your-writes on scans or duplicate keys sees immediately prior unsealed commits; any
    /// other transaction's snapshot stays where it began (`AC-NS.2.1`).
    fn ensure_unsealed_visible_if_fresh(&mut self) -> Result<bool> {
        let Some(ref shared) = self.txn else {
            return Ok(false);
        };
        // Nothing to renew to: no commit is unsealed and none was sealed past the snapshot. The
        // epoch is read first: a seal stores `visible` before it clears `epoch_dirty`, so a seal
        // between the snapshot and here shows as `published() > start`.
        let clock = &self.db.v.clock;
        if !clock.has_unsealed_epoch() && clock.published() <= self.snap.start {
            return Ok(false);
        }
        let mut guard = shared.lock();
        let Some(txn) = guard.as_mut() else {
            return Ok(false);
        };
        if !txn.takes_unsealed_renewal() {
            return Ok(false);
        }
        self.db.v.clock.renew(txn)?;
        self.snap = txn.snapshot();
        Ok(true)
    }

    /// Places the cursor on the first row after `point`, reading from leaf `from` (with its lower
    /// bound) if given, else from the root; on no row if there is none. Whether it found one.
    fn first_after(
        &mut self,
        point: &Point<'_>,
        from: Option<(u64, Option<Vec<u8>>)>,
    ) -> Result<bool> {
        if self.speculative.is_some() {
            return self.speculative_first_after(point, from, 1, true);
        }
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        let mutation_seq = self.current_mutation_seq().unwrap_or(u64::MAX);
        let Self {
            db,
            tree,
            order,
            snap,
            d,
            rows,
            at,
            conn,
            ..
        } = self;
        rows.mutation_seq = mutation_seq;
        let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
        let pool = &db.v.pool;
        let mut first_edge: Option<Vec<u8>> = None;
        let found = db.v.with_tree_at(*tree, snap, |vt| {
            let mut before = |key: &[u8]| order.before(point, key);
            let (mut leaf, mut low) = match from {
                Some(from) => from,
                None => vt.tree().leaf_for(pool, d, &mut before)?,
            };
            let mut leaves = 0u64;
            loop {
                vt.tree().read_leaf(pool, leaf, low, &mut before, |l| {
                    rows.copy(vt, db, snap, l, true, |k| Ok(!order.before(point, k)?))
                })?;
                if leaves == 0 && matches!(point, Point::Last | Point::Probe { .. }) {
                    first_edge.clone_from(&rows.edge);
                }
                if !rows.is_empty() {
                    *at = At::Row(0);
                    return Ok(true);
                }
                // Every row of the leaves right of this one is past the point, which is below this
                // leaf's upper bound.
                let Some(right) = rows.right else {
                    *at = At::Nowhere;
                    return Ok(false);
                };
                leaves = leaves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                if leaves > pool.allocated() {
                    return Err(corrupt("right links that don't end"));
                }
                leaf = right;
                low = rows.high.take();
                stop_if_interrupted(conn)?;
            }
        })?;
        let from_key = match point {
            Point::First => None,
            Point::Below(k) | Point::Above(k) => Some(*k),
            Point::Last | Point::Probe { .. } => first_edge.as_deref(),
        };
        let to = if found { Some(self.rows.key(0)?) } else { None };
        self.note(from_key, to)?;
        Ok(found)
    }

    /// Places the cursor on the last row before `point`; on no row if there is none. Whether it
    /// found one.
    fn last_before(&mut self, point: &Point<'_>) -> Result<bool> {
        if self.speculative.is_some() {
            return self.speculative_last_before(point, 1, true);
        }
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        let mutation_seq = self.current_mutation_seq().unwrap_or(u64::MAX);
        let Self {
            db,
            tree,
            order,
            snap,
            d,
            rows,
            at,
            ..
        } = self;
        rows.mutation_seq = mutation_seq;
        let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
        let pool = &db.v.pool;
        let mut first_edge: Option<Vec<u8>> = None;
        let found = db.v.with_tree_at(*tree, snap, |vt| {
            // The point, then just short of the lower bound of each leaf found with no row before
            // it: each lower than the last, so the walk ends within the leaves.
            let mut bound: Option<Vec<u8>> = None;
            let mut leaves = 0u64;
            loop {
                {
                    let mut before = |key: &[u8]| match &bound {
                        None => order.before(point, key),
                        Some(b) => Ok(order.order(key, b)? == Ordering::Less),
                    };
                    let (leaf, low) = vt.tree().leaf_for(pool, d, &mut before)?;
                    vt.tree().read_leaf(pool, leaf, low, &mut before, |l| {
                        rows.copy(vt, db, snap, l, false, |k| match &bound {
                            None => order.before(point, k),
                            Some(b) => Ok(order.order(k, b)? == Ordering::Less),
                        })
                    })?;
                }
                if leaves == 0 && matches!(point, Point::First | Point::Probe { .. }) {
                    first_edge.clone_from(&rows.edge);
                }
                if let Some(last) = rows.len().checked_sub(1) {
                    *at = At::Row(last);
                    return Ok(Some(last));
                }
                let Some(low) = rows.low.take() else {
                    *at = At::Nowhere;
                    return Ok(None);
                };
                leaves = leaves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                if leaves > pool.allocated() {
                    return Err(corrupt("lower bounds that don't end"));
                }
                bound = Some(low);
            }
        })?;
        let to_key = match point {
            Point::Last => None,
            Point::Below(k) | Point::Above(k) => Some(*k),
            Point::First | Point::Probe { .. } => first_edge.as_deref(),
        };
        let from = found.map(|last| self.rows.key(last)).transpose()?;
        self.note(from, to_key)?;
        Ok(found.is_some())
    }

    /// The largest rowid of the table's rows, read as a reading cursor reads it: the transaction keeps
    /// no read of it, so no insert past it refuses its commit (`Dialect::next_rowid`).
    pub(crate) fn largest_rowid(&mut self) -> Result<Option<i64>> {
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        let txn = self.txn.take();
        let found = if self.speculative.is_some() {
            self.speculative_last_before(&Point::Last, 1, false)
        } else {
            self.last_before(&Point::Last)
        };
        let rowid = match found {
            Ok(true) => self.rowid_now(),
            Ok(false) => Ok(None),
            Err(error) => Err(error),
        };
        self.txn = txn;
        // As an append leaves it: the insert that follows puts by key wherever the cursor is.
        self.record_stale();
        self.at = At::Nowhere;
        rowid
    }

    /// The largest committed rowid visible at `self.snap.start` (ignoring this transaction's own
    /// uncommitted writes) without recording an SSI tail span, so `RowidAllocator` lazy seeding
    /// never populates `committed_max` with an uncommitted rowid.
    fn largest_committed_rowid(&mut self) -> Result<Option<i64>> {
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        let txn = self.txn.take();
        let saved_snap = self.snap;
        self.snap = saved_snap.committed_only();
        let found = if self.speculative.is_some() {
            self.speculative_last_before(&Point::Last, 1, false)
        } else {
            self.last_before(&Point::Last)
        };
        let rowid = match found {
            Ok(true) => self.rowid_now(),
            Ok(false) => Ok(None),
            Err(error) => Err(error),
        };
        self.snap = saved_snap;
        self.txn = txn;
        self.record_stale();
        self.at = At::Nowhere;
        rowid
    }

    /// Largest rowid visible through the active speculative overlay chain, recording the tail
    /// range read `[last_key, +inf)` (or full tree when empty) so concurrent tail inserts
    /// conflict deterministically under Raft OCC rebase.
    fn speculative_largest_rowid_recording_tail(&mut self) -> Result<Option<i64>> {
        let found = self.speculative_last_before(&Point::Last, 1, true)?;
        let rowid = if found { self.rowid_now()? } else { None };
        self.record_stale();
        self.at = At::Nowhere;
        Ok(rowid)
    }

    /// The largest committed rowid in `[lo, hi]` visible at `self.snap.start` without recording an
    /// SSI range read, used to seed a shard's disjoint PostgreSQL anonymous-rowid band across
    /// reopens and differing core counts.
    fn largest_committed_rowid_in_range(&mut self, lo: i64, hi: i64) -> Result<Option<i64>> {
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        let txn = self.txn.take();
        let saved_snap = self.snap;
        self.snap = saved_snap.committed_only();
        let hi_key = rowid_key(hi);
        let found = if self.speculative.is_some() {
            self.speculative_last_before(&Point::Above(&hi_key), 1, false)
        } else {
            self.last_before(&Point::Above(&hi_key))
        };
        let rowid = match found {
            Ok(true) => match self.rowid_now()? {
                Some(r) if r >= lo && r <= hi => Ok(Some(r)),
                _ => Ok(None),
            },
            Ok(false) => Ok(None),
            Err(error) => Err(error),
        };
        self.snap = saved_snap;
        self.txn = txn;
        self.record_stale();
        self.at = At::Nowhere;
        rowid
    }

    /// Lock-free per-shard CAS allocation inside this thread's disjoint anonymous-rowid band for
    /// keyless PostgreSQL heap tables (`no-shared-writes`), falling back cleanly to `Ok(None)`
    /// under speculative execution or if the shard's `> 10^17` band is exhausted.
    pub(crate) fn next_partitioned_rowid(&mut self) -> Result<Option<i64>> {
        if self.speculative.is_some() {
            return Ok(None);
        }
        let shared = self.txn()?;
        let txn_id = {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            match self
                .db
                .v
                .try_next_partitioned_rowid_for_txn(txn, self.tree)?
            {
                RowidTryAlloc::Ready(opt) => return Ok(opt),
                RowidTryAlloc::Uninitialized => txn.id,
            }
        };
        let range = self.db.v.current_rowid_partition_range(txn_id, self.tree)?;
        let shard_seed = match range {
            Some((lo, hi)) => self.largest_committed_rowid_in_range(lo, hi)?,
            None => None,
        };
        let global_seed = self.largest_committed_rowid()?;
        let guard = shared.lock();
        let txn = guard.as_ref().ok_or_else(ended)?;
        self.db
            .v
            .init_and_next_partitioned_rowid_for_txn(txn, self.tree, shard_seed, global_seed)
    }

    /// Lock-free monotonic rowid allocation backed by the table tree's per-tree `RowidAllocator`,
    /// lazily seeded once from committed rows without recording an SSI tail range read
    /// (`AC-NS.2.1`). Returns `Ok(None)` only at `i64::MAX` for random fallback.
    pub(crate) fn next_rowid(&mut self) -> Result<Option<(i64, Option<i64>)>> {
        self.next_rowid_after(None)
    }

    /// Like [`VersionedCursor::next_rowid`], first observing any explicit `after` rowid seen
    /// earlier in the same multi-row statement so auto-generated rowids stay strictly larger.
    pub(crate) fn next_rowid_after(
        &mut self,
        after: Option<i64>,
    ) -> Result<Option<(i64, Option<i64>)>> {
        if self.speculative.is_some() {
            let prev = self.speculative_largest_rowid_recording_tail()?;
            let base = match (prev, after) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let next = match base {
                Some(cur) => cur.checked_add(1),
                None => Some(1),
            };
            return Ok(next.map(|new_rowid| (new_rowid, base)));
        }
        let shared = self.txn()?;
        {
            let mut guard = shared.lock();
            let txn = guard.as_mut().ok_or_else(ended)?;
            if let RowidTryAlloc::Ready(allocated) = self
                .db
                .v
                .try_next_rowid_after_for_txn(txn, self.tree, after)?
            {
                return Ok(allocated);
            }
        }
        let seed = self.largest_committed_rowid()?;
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        self.db
            .v
            .init_and_next_rowid_after_for_txn(txn, self.tree, seed, after)
    }

    /// Lock-free contiguous block reservation of `count` strictly disjoint auto-generated rowids
    /// `(base_max + 1)..=(base_max + count)` backed by the table tree's `RowidAllocator` (lazily
    /// seeded once from committed rows without recording an SSI tail-of-table range read,
    /// `AC-NS.2.1`). Returns `Ok(None)` if `count` would overflow `i64::MAX`.
    pub(crate) fn next_rowid_block(&mut self, count: usize) -> Result<Option<i64>> {
        let Ok(count_i64) = i64::try_from(count) else {
            return Ok(None);
        };
        if self.speculative.is_some() {
            let prev = self.speculative_largest_rowid_recording_tail()?;
            let base = prev.unwrap_or(0);
            if count_i64 <= 0 {
                return Ok(Some(base));
            }
            return Ok(base.checked_add(count_i64).map(|_| base));
        }
        let shared = self.txn()?;
        {
            let mut guard = shared.lock();
            let txn = guard.as_mut().ok_or_else(ended)?;
            if let RowidTryAlloc::Ready(base_max) = self
                .db
                .v
                .try_next_rowid_block_for_txn(txn, self.tree, count_i64)?
            {
                return Ok(base_max);
            }
        }
        let seed = self.largest_committed_rowid()?;
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        self.db
            .v
            .init_and_next_rowid_block_for_txn(txn, self.tree, seed, count_i64)
    }

    /// Keeps, for the transaction's commit's validation, that the cursor read the keys from
    /// `from` to `to` (none: from the least, to the greatest): `Versioned::keep_read`. A reading
    /// cursor keeps none (a snapshot never validates), nor one whose transaction has ended.
    fn note(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> Result<()> {
        if let Some(ref spec) = self.speculative {
            let mut guard = spec.overlay.lock();
            let ov = guard.as_mut().ok_or_else(ended)?;
            if self.order.is_byte_order() {
                return ov.record_read_range(self.tree, from, to);
            }
            let cmp = self.order.comparator();
            return ov.record_read_range_with_cmp(self.tree, from, to, Some(&*cmp));
        }
        let Some(txn) = &self.txn else {
            return Ok(());
        };
        let mut guard = txn.lock();
        let Some(txn) = guard.as_mut() else {
            return Ok(());
        };
        self.db.v.keep_read(txn, self.tree, from, to)
    }

    /// Finds the cursor's row again by its key where its copy is no longer the leaf's rows or it
    /// put the row since: on it if it is still there, else in its gap.
    fn settle(&mut self) -> Result<()> {
        let key: CursorKey = match std::mem::replace(&mut self.at, At::Nowhere) {
            At::Row(i) => {
                if self.fresh()? {
                    self.at = At::Row(i);
                    return Ok(());
                }
                CursorKey::from_slice(self.rows.key(i)?)
            }
            At::Put(key) => key,
            other => {
                self.at = other;
                return Ok(());
            }
        };
        let found = self.first_after(&Point::Below(&key), None)?;
        if !(found && self.rows.key(0)? == key.as_slice()) {
            self.at = At::Gap(key);
        }
        Ok(())
    }

    /// The key and value, whole, of the row the cursor is on, its copy current.
    fn current(&mut self) -> Result<Option<(&[u8], &[u8])>> {
        self.settle()?;
        match self.at {
            At::Row(i) => {
                if let Some(ref spec) = self.speculative {
                    self.rows
                        .whole_speculative(
                            i,
                            &self.db,
                            &mut self.d,
                            &self.snap,
                            self.tree,
                            &spec.overlay,
                        )
                        .map(Some)
                } else {
                    self.rows
                        .whole(i, &self.db, &mut self.d, &self.snap, self.tree)
                        .map(Some)
                }
            }
            _ => Ok(None),
        }
    }

    /// The key of the row the cursor is on, its copy current: its value isn't read.
    fn current_key(&mut self) -> Result<Option<&[u8]>> {
        self.settle()?;
        match self.at {
            At::Row(i) => self.rows.key(i).map(Some),
            _ => Ok(None),
        }
    }

    fn step_next(&mut self) -> Result<()> {
        self.leave();
        let key = match std::mem::replace(&mut self.at, At::Nowhere) {
            At::Nowhere => return Ok(()),
            At::Row(i) => {
                if !self.rows.exact && self.fresh()? {
                    let next = i.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    if next < self.rows.len() {
                        self.note(Some(self.rows.key(i)?), Some(self.rows.key(next)?))?;
                        self.at = At::Row(next);
                        return Ok(());
                    }
                    if self.speculative.is_some() {
                        let Some((key, from)) = self.past_copy()? else {
                            return self.note(Some(self.rows.key(i)?), None);
                        };
                        let (point, window) = (Point::Above(&key), self.wider());
                        return self
                            .speculative_first_after(&point, Some(from), window, true)
                            .map(|_| ());
                    }
                    // Past the copy's last row, where the copy stops short of the leaf's end
                    // (copied going back): the rest of this leaf, then on (T-NS.1.1).
                    if !self.rows.end {
                        let key = self.rows.key(i)?.to_vec();
                        let from = (self.rows.leaf, self.rows.low.clone());
                        return self
                            .first_after(&Point::Above(&key), Some(from))
                            .map(|_| ());
                    }
                    // Else on to the leaf right of it, whose rows are all past the copy's upper
                    // bound.
                    let Some(right) = self.rows.right else {
                        return self.note(Some(self.rows.key(i)?), None);
                    };
                    let key = self.rows.key(i)?.to_vec();
                    let low = self.rows.high.take();
                    return self
                        .first_after(&Point::Above(&key), Some((right, low)))
                        .map(|_| ());
                }
                CursorKey::from_slice(self.rows.key(i)?)
            }
            At::Put(key) | At::Gap(key) => key,
        };
        self.first_after(&Point::Above(&key), None).map(|_| ())
    }

    fn step_prev(&mut self) -> Result<()> {
        self.leave();
        let key: CursorKey = match std::mem::replace(&mut self.at, At::Nowhere) {
            At::Nowhere => return Ok(()),
            At::Row(i) => {
                if !self.rows.exact && self.fresh()? {
                    if let Some(prev) = i.checked_sub(1) {
                        self.note(Some(self.rows.key(prev)?), Some(self.rows.key(i)?))?;
                        self.at = At::Row(prev);
                        return Ok(());
                    }
                    if self.speculative.is_some() {
                        let key = self.rows.key(i)?.to_vec();
                        let (point, window) = (Point::Below(&key), self.wider());
                        return self
                            .speculative_last_before(&point, window, true)
                            .map(|_| ());
                    }
                }
                CursorKey::from_slice(self.rows.key(i)?)
            }
            At::Put(key) | At::Gap(key) => key,
        };
        self.last_before(&Point::Below(&key)).map(|_| ())
    }

    fn record_stale(&mut self) {
        if let Some(record) = self.record.as_mut() {
            record.invalidate();
        }
    }

    /// The key of the row whose newest version the cursor holds ([`VersionedCursor::lock_row`]).
    fn moved_key(&self) -> Option<&[u8]> {
        match (&self.moved, &self.at) {
            (Some(_), At::Put(key)) => Some(key.as_slice()),
            _ => None,
        }
    }

    /// The cursor leaves its row.
    fn leave(&mut self) {
        self.record_stale();
        self.moved = None;
    }

    /// Places the cursor for `op` at `point`: on the first row after it going forward, the last
    /// before it going back. Whether it found one.
    fn place(&mut self, point: &Point<'_>, op: SeekOp) -> Result<bool> {
        self.null_flag = false;
        self.leave();
        match op {
            SeekOp::GE { .. } | SeekOp::GT => self.first_after(point, None),
            SeekOp::LE { .. } | SeekOp::LT => self.last_before(point),
        }
    }

    /// Optimistic lock-free exact rowid lookup (`SeekRowid` / `eq_only: true`): fetches only the
    /// single matching cell directly into `self.rows.bytes` via `VTree::get_into`, avoiding page
    /// latches and whole-leaf copies of unrelated rows while releasing the joined overflow buffer
    /// whenever moving off overflow rows (`AC-NS.2.4`).
    fn seek_rowid_exact(&mut self, key: [u8; 8]) -> Result<SeekResult> {
        if let Some(overlay_arc) = self.speculative.as_ref().map(|s| Arc::clone(&s.overlay)) {
            self.null_flag = false;
            self.leave();
            let used_last_copy = self.rows.joined.row.take().is_some();
            self.rows.bytes.clear();
            self.rows.at.clear();
            self.rows.exact = false;
            let (found_val, seq) = {
                let mut guard = overlay_arc.lock();
                let ov = guard.as_mut().ok_or_else(ended)?;
                ov.record_read_key(self.tree, &key)?;
                let found = match ov.lookup(self.tree, &key) {
                    OverlayLookup::Put(bytes) => Some(bytes.to_vec()),
                    OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => None,
                    OverlayLookup::Fallthrough => {
                        let raw = self.db.v.with_tree_at(self.tree, &self.snap, |vt| {
                            vt.get(
                                &self.db.v.pool,
                                &mut self.d,
                                &self.db.v.clock,
                                &self.snap,
                                &key,
                            )
                        })?;
                        match raw {
                            Some(bytes) => Some(self.db.v.resolve_escrow_record_at(
                                self.tree,
                                &key,
                                self.snap.start,
                                bytes,
                            )?),
                            None => None,
                        }
                    }
                };
                (found, ov.mutation_seq())
            };
            if let Some(val) = found_val {
                let has_overflow = overflow::continues(&key, &val);
                self.rows.release_joined(used_last_copy, has_overflow);
                self.rows.bytes.extend_from_slice(&key);
                self.rows.bytes.extend_from_slice(&val);
                self.rows.at.push((0, key.len(), val.len()));
                self.rows.exact = true;
                self.rows.mutation_seq = seq;
                self.rows.bump_copy();
                self.at = At::Row(0);
                return Ok(SeekResult::Found);
            }
            self.rows.release_joined(used_last_copy, false);
            self.at = At::Nowhere;
            return Ok(SeekResult::NotFound);
        }
        self.null_flag = false;
        self.leave();
        let used_last_copy = self.rows.joined.row.take().is_some();
        let mut check_unsealed = self.txn.is_some();
        let found = loop {
            self.rows.bytes.clear();
            self.rows.at.clear();
            self.rows.exact = false;
            self.rows.bytes.extend_from_slice(&key);
            let ctx = GetIntoCtx {
                pool: &self.db.v.pool,
                clock: &self.db.v.clock,
                snap: &self.snap,
                check_unsealed,
            };
            let outcome = if let Some(vt) = self.vtree.current(&self.db.v, Some(self.snap.start)) {
                vt.get_into_checked(ctx, &mut self.d, &key, &mut self.rows.bytes)?
            } else {
                self.db.v.with_tree_at(self.tree, &self.snap, |vt| {
                    vt.get_into_checked(ctx, &mut self.d, &key, &mut self.rows.bytes)
                })?
            };
            match outcome {
                GetIntoState::Found => break true,
                GetIntoState::Absent => break false,
                GetIntoState::NewerCommitted => {
                    check_unsealed = false;
                    if !self.ensure_unsealed_visible_if_fresh()? {
                        // Transaction already read/wrote or has no fresh autocommit state:
                        // re-evaluate visibility at its fixed snapshot without sealing/renewing.
                        continue;
                    }
                }
            }
        };
        let mutation_seq = match &self.txn {
            None => 0,
            Some(shared) => {
                let mut guard = shared.lock();
                if let Some(txn) = guard.as_mut() {
                    self.db.v.keep_point(txn, self.tree, &key)?;
                    txn.mutation_seq()
                } else {
                    u64::MAX
                }
            }
        };
        if found {
            let val_slice = self.rows.bytes.get(key.len()..).unwrap_or_default();
            let val_len = val_slice.len();
            let has_overflow = overflow::continues(&key, val_slice);
            self.rows.release_joined(used_last_copy, has_overflow);
            self.rows.at.push((0, key.len(), val_len));
            self.rows.exact = true;
            self.rows.mutation_seq = mutation_seq;
            self.rows.bump_copy();
            self.at = At::Row(0);
            Ok(SeekResult::Found)
        } else {
            self.rows.release_joined(used_last_copy, false);
            self.rows.bytes.clear();
            self.at = At::Nowhere;
            Ok(SeekResult::NotFound)
        }
    }

    fn seek_rowid(&mut self, rowid: i64, op: SeekOp) -> Result<SeekResult> {
        if self.order.info().is_some() {
            return Err(corrupt("a rowid's seek on an index's tree"));
        }
        self.seek_key(rowid_key(rowid), op)
    }

    /// [`VersionedCursor::seek_rowid`] on a tree whose keys order as their bytes, by `key`.
    fn seek_key(&mut self, key: [u8; 8], op: SeekOp) -> Result<SeekResult> {
        if matches!(
            op,
            SeekOp::GE { eq_only: true } | SeekOp::LE { eq_only: true }
        ) {
            return self.seek_rowid_exact(key);
        }
        let point = match op {
            SeekOp::GE { .. } | SeekOp::LT => Point::Below(&key),
            SeekOp::GT | SeekOp::LE { .. } => Point::Above(&key),
        };
        let found = self.place(&point, op)?;
        let hit = match (op, &self.at) {
            (SeekOp::GE { eq_only: true } | SeekOp::LE { eq_only: true }, At::Row(i)) => {
                self.rows.key(*i)? == key.as_slice()
            }
            _ => found,
        };
        Ok(if hit {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        })
    }

    /// Zero-leaf-copy exact lookup for a unique rowid-backed index (`SeekOp::GE { eq_only: true }`
    /// with all indexed columns supplied). Probes only matching prefix cells without copying
    /// unrelated leaf rows and records the exact tight prefix SSI span
    /// `[encode(values, NULL), encode(values, Blob(&[]))]` (`Null < Integer(rowid) < Blob`),
    /// eliminating false neighbor-key gap conflicts between disjoint unique keys (`AC-NS.2.1`).
    fn seek_values_unique_exact(
        &mut self,
        values: &[ValueRef<'_>],
        info: &IndexInfo,
        compare: RecordCompare,
    ) -> Result<SeekResult> {
        if self.speculative.is_some() {
            let point = Point::Probe {
                values,
                compare,
                tie: get_tie_breaker_from_seek_op(SeekOp::GE { eq_only: false }),
            };
            let found = self.place(&point, SeekOp::GE { eq_only: false })?;
            if found {
                if let Some(k) = self.current_key()? {
                    if compare.compare_payload(k, values.iter(), info, Ordering::Equal)?
                        == Ordering::Equal
                    {
                        return Ok(SeekResult::Found);
                    }
                }
            }
            self.at = At::Nowhere;
            return Ok(SeekResult::NotFound);
        }
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        self.null_flag = false;
        self.leave();
        let used_last_copy = self.rows.joined.row.take().is_some();
        self.rows.bytes.clear();
        self.rows.at.clear();
        self.rows.exact = false;

        let mutation_seq = self.current_mutation_seq().unwrap_or(u64::MAX);
        // GE tie-breaker (`Ordering::Greater`) ensures cells matching `values` on the prefix sort
        // at or after the probe so `l.split` lands on the first matching cell.
        let point = Point::Probe {
            values,
            compare,
            tie: get_tie_breaker_from_seek_op(SeekOp::GE { eq_only: false }),
        };
        enum ProbeStep {
            Found,
            NotFound,
            Right(u64, Option<Vec<u8>>),
        }
        let found = {
            let Self {
                db,
                tree,
                order,
                snap,
                d,
                rows,
                conn,
                ..
            } = self;
            let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
            let pool = &db.v.pool;
            db.v.with_tree_at(*tree, snap, |vt| {
                let mut before = |key: &[u8]| order.before(&point, key);
                let (mut leaf, mut low) = vt.tree().leaf_for(pool, d, &mut before)?;
                let mut leaves = 0u64;
                loop {
                    let step = vt.tree().read_leaf(pool, leaf, low, &mut before, |l| {
                        let count = super::page::count(l.page)?;
                        let high = super::page::high(l.page)?;
                        let right = super::page::right(l.page)?;
                        let mut passed_prefix = false;
                        for i in l.split..count {
                            let cell_key = super::page::key(l.page, i)?;
                            if compare.compare_payload(
                                cell_key,
                                values.iter(),
                                info,
                                Ordering::Equal,
                            )? != Ordering::Equal
                            {
                                passed_prefix = true;
                                break;
                            }
                            let (flags, inline_writer, value) = super::page::leaf_cell(l.page, i)?;
                            let cell = super::blink::Cell {
                                flags,
                                inline_writer,
                                value,
                            };
                            if vt.is_cell_visible(&db.v.clock, snap, cell_key, cell)? {
                                rows.bytes.extend_from_slice(cell_key);
                                rows.bytes.extend_from_slice(cell.value);
                                rows.at.push((0, cell_key.len(), cell.value.len()));
                                return Ok(ProbeStep::Found);
                            }
                        }
                        if vt.needs_graveyard(snap.start) {
                            if let Some(gk) = vt.has_visible_graveyard_match(snap.start, |gk| {
                                if compare.compare_payload(
                                    gk,
                                    values.iter(),
                                    info,
                                    Ordering::Equal,
                                )? != Ordering::Equal
                                {
                                    return Ok(false);
                                }
                                let in_low = match l.low {
                                    None => true,
                                    Some(lo) => order.order(gk, lo)? != Ordering::Less,
                                };
                                let in_high = match high {
                                    None => true,
                                    Some(hi) => order.order(gk, hi)? == Ordering::Less,
                                };
                                Ok(in_low && in_high)
                            })? {
                                rows.bytes.extend_from_slice(&gk);
                                rows.at.push((0, gk.len(), 0));
                                return Ok(ProbeStep::Found);
                            }
                        }
                        if passed_prefix {
                            return Ok(ProbeStep::NotFound);
                        }
                        let may_continue = match (right, high) {
                            (Some(r), Some(h))
                                if compare.compare_payload(
                                    h,
                                    values.iter(),
                                    info,
                                    Ordering::Equal,
                                )? == Ordering::Equal =>
                            {
                                Some((r, Some(h.to_vec())))
                            }
                            _ => None,
                        };
                        Ok(match may_continue {
                            Some((r, next_low)) => ProbeStep::Right(r, next_low),
                            None => ProbeStep::NotFound,
                        })
                    })?;
                    match step {
                        ProbeStep::Found => return Ok(true),
                        ProbeStep::NotFound => return Ok(false),
                        ProbeStep::Right(r, next_low) => {
                            leaves = leaves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                            if leaves > pool.allocated() {
                                return Err(corrupt("right links that don't end"));
                            }
                            leaf = r;
                            low = next_low;
                            stop_if_interrupted(conn)?;
                        }
                    }
                }
            })?
        };

        // Record the exact tight prefix span `[values + NULL, values + Blob(&[])]` when this
        // cursor belongs to a transaction that tracks reads for validation.
        if let Some(shared) = &self.txn {
            let needs_note = {
                let guard = shared.lock();
                guard.as_ref().is_some_and(|txn| txn.tracks_reads())
            };
            if needs_note {
                let lo_buf = self.prefix_lo_buf.take().unwrap_or_else(RecordBuf::alloc);
                let hi_buf = self.prefix_hi_buf.take().unwrap_or_else(RecordBuf::alloc);
                let lo_rec = ImmutableRecord::build(
                    values
                        .iter()
                        .copied()
                        .chain(std::iter::once(ValueRef::Null)),
                    lo_buf,
                )?;
                let hi_rec = ImmutableRecord::build(
                    values
                        .iter()
                        .copied()
                        .chain(std::iter::once(ValueRef::Blob(&[]))),
                    hi_buf,
                )?;
                let noted = self.note(Some(lo_rec.get_payload()), Some(hi_rec.get_payload()));
                self.prefix_lo_buf = Some(lo_rec.retire());
                self.prefix_hi_buf = Some(hi_rec.retire());
                noted?;
            }
        }

        if found {
            let has_overflow = self
                .rows
                .row(0)
                .is_ok_and(|(k, v)| overflow::continues(k, v));
            self.rows.release_joined(used_last_copy, has_overflow);
            self.rows.exact = true;
            self.rows.mutation_seq = mutation_seq;
            self.rows.bump_copy();
            self.at = At::Row(0);
            Ok(SeekResult::Found)
        } else {
            self.rows.release_joined(used_last_copy, false);
            self.at = At::Nowhere;
            Ok(SeekResult::NotFound)
        }
    }

    /// Zero-leaf-copy exact full-key lookup (`SeekOp::GE { eq_only: true }` with all
    /// `info.key_info.len()` columns supplied, e.g. `op_idx_delete` or full-key unique probe).
    /// On binary-collated index trees (`num_cols == key_info.len()`), tries the lock-free seqlock
    /// `VTree::get_into` path first and records either `keep_point` (when canonical) or a tight
    /// numeric-encoding span `[lo, hi]` covering 100% of `Integer`/`Float` equivalents and 0% of
    /// neighbor keys (`AC-NS.2.1`).
    fn seek_values_full_exact(
        &mut self,
        values: &[ValueRef<'_>],
        info: &IndexInfo,
        compare: RecordCompare,
    ) -> Result<SeekResult> {
        if self.speculative.is_some() {
            let point = Point::Probe {
                values,
                compare,
                tie: get_tie_breaker_from_seek_op(SeekOp::GE { eq_only: false }),
            };
            let found = self.place(&point, SeekOp::GE { eq_only: false })?;
            if found {
                if let Some(k) = self.current_key()? {
                    if compare.compare_payload(k, values.iter(), info, Ordering::Equal)?
                        == Ordering::Equal
                    {
                        return Ok(SeekResult::Found);
                    }
                }
            }
            self.at = At::Nowhere;
            return Ok(SeekResult::NotFound);
        }
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        self.null_flag = false;
        self.leave();
        let used_last_copy = self.rows.joined.row.take().is_some();
        self.rows.bytes.clear();
        self.rows.at.clear();
        self.rows.exact = false;

        let mut has_alt_numeric = false;
        for (idx, &v) in values.iter().enumerate() {
            let is_trailing_rowid = info.has_rowid && idx.checked_add(1) == Some(values.len());
            if !is_trailing_rowid && numeric_encoding_bounds(v).is_some() {
                has_alt_numeric = true;
                break;
            }
        }

        let key_buf = self.prefix_lo_buf.take().unwrap_or_else(RecordBuf::alloc);
        let key_rec = ImmutableRecord::build(values.iter().copied(), key_buf)?;
        let key_len = key_rec.get_payload().len();
        self.rows.bytes.extend_from_slice(key_rec.get_payload());
        let found = self.db.v.with_tree_at(self.tree, &self.snap, |vt| {
            vt.get_into(
                &self.db.v.pool,
                &mut self.d,
                &self.db.v.clock,
                &self.snap,
                key_rec.get_payload(),
                &mut self.rows.bytes,
            )
        })?;

        if !found && has_alt_numeric {
            // Rare miss where an alternate numeric encoding (e.g. `1.0` vs `1`) could still exist:
            // probe matching prefix cells on the leaf with zero whole-leaf copy.
            self.prefix_lo_buf = Some(key_rec.retire());
            self.rows.bytes.clear();
            return self.seek_values_full_exact_probe(values, info, compare);
        }

        let mutation_seq = match &self.txn {
            None => 0,
            Some(shared) => {
                let (tracks, seq) = {
                    let guard = shared.lock();
                    match guard.as_ref() {
                        Some(txn) => (txn.tracks_reads(), txn.mutation_seq()),
                        None => (false, u64::MAX),
                    }
                };
                if tracks {
                    if !has_alt_numeric {
                        let mut guard = shared.lock();
                        if let Some(txn) = guard.as_mut() {
                            self.db
                                .v
                                .keep_point(txn, self.tree, key_rec.get_payload())?;
                        }
                    } else {
                        let key_buf_back = key_rec.retire();
                        let hi_buf = self.prefix_hi_buf.take().unwrap_or_else(RecordBuf::alloc);
                        let lo_rec = ImmutableRecord::build(
                            values.iter().enumerate().map(|(idx, &v)| {
                                let is_rowid =
                                    info.has_rowid && idx.checked_add(1) == Some(values.len());
                                if is_rowid {
                                    v
                                } else {
                                    numeric_encoding_bounds(v).map_or(v, |(lo, _)| lo)
                                }
                            }),
                            key_buf_back,
                        )?;
                        let hi_rec = ImmutableRecord::build(
                            values.iter().enumerate().map(|(idx, &v)| {
                                let is_rowid =
                                    info.has_rowid && idx.checked_add(1) == Some(values.len());
                                if is_rowid {
                                    v
                                } else {
                                    numeric_encoding_bounds(v).map_or(v, |(_, hi)| hi)
                                }
                            }),
                            hi_buf,
                        )?;
                        let noted =
                            self.note(Some(lo_rec.get_payload()), Some(hi_rec.get_payload()));
                        self.prefix_lo_buf = Some(lo_rec.retire());
                        self.prefix_hi_buf = Some(hi_rec.retire());
                        noted?;
                        return self.finish_full_exact(found, used_last_copy, key_len, seq);
                    }
                }
                seq
            }
        };
        self.prefix_lo_buf = Some(key_rec.retire());
        self.finish_full_exact(found, used_last_copy, key_len, mutation_seq)
    }

    fn finish_full_exact(
        &mut self,
        found: bool,
        used_last_copy: bool,
        key_len: usize,
        mutation_seq: u64,
    ) -> Result<SeekResult> {
        if found {
            let val_len = self.rows.bytes.len().saturating_sub(key_len);
            let has_overflow = self
                .rows
                .bytes
                .get(..key_len)
                .zip(self.rows.bytes.get(key_len..))
                .is_some_and(|(k, v)| overflow::continues(k, v));
            self.rows.release_joined(used_last_copy, has_overflow);
            self.rows.at.push((0, key_len, val_len));
            self.rows.exact = true;
            self.rows.mutation_seq = mutation_seq;
            self.rows.bump_copy();
            self.at = At::Row(0);
            Ok(SeekResult::Found)
        } else {
            self.rows.release_joined(used_last_copy, false);
            self.rows.bytes.clear();
            self.at = At::Nowhere;
            Ok(SeekResult::NotFound)
        }
    }

    fn seek_values_full_exact_probe(
        &mut self,
        values: &[ValueRef<'_>],
        info: &IndexInfo,
        compare: RecordCompare,
    ) -> Result<SeekResult> {
        let used_last_copy = self.rows.joined.row.take().is_some();
        let mutation_seq = self.current_mutation_seq().unwrap_or(u64::MAX);
        let point = Point::Probe {
            values,
            compare,
            tie: get_tie_breaker_from_seek_op(SeekOp::GE { eq_only: false }),
        };
        enum ProbeStep {
            Found,
            NotFound,
            Right(u64, Option<Vec<u8>>),
        }
        let found = {
            let Self {
                db,
                tree,
                order,
                snap,
                d,
                rows,
                conn,
                ..
            } = self;
            let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
            let pool = &db.v.pool;
            db.v.with_tree_at(*tree, snap, |vt| {
                let mut before = |key: &[u8]| order.before(&point, key);
                let (mut leaf, mut low) = vt.tree().leaf_for(pool, d, &mut before)?;
                let mut leaves = 0u64;
                loop {
                    let step = vt.tree().read_leaf(pool, leaf, low, &mut before, |l| {
                        let count = super::page::count(l.page)?;
                        let high = super::page::high(l.page)?;
                        let right = super::page::right(l.page)?;
                        let mut passed = false;
                        for i in l.split..count {
                            let cell_key = super::page::key(l.page, i)?;
                            if compare.compare_payload(
                                cell_key,
                                values.iter(),
                                info,
                                Ordering::Equal,
                            )? != Ordering::Equal
                            {
                                passed = true;
                                break;
                            }
                            let (flags, inline_writer, value) = super::page::leaf_cell(l.page, i)?;
                            let cell = super::blink::Cell {
                                flags,
                                inline_writer,
                                value,
                            };
                            if vt.is_cell_visible(&db.v.clock, snap, cell_key, cell)? {
                                rows.bytes.extend_from_slice(cell_key);
                                rows.bytes.extend_from_slice(cell.value);
                                rows.at.push((0, cell_key.len(), cell.value.len()));
                                return Ok(ProbeStep::Found);
                            }
                        }
                        if vt.needs_graveyard(snap.start) {
                            if let Some(gk) = vt.has_visible_graveyard_match(snap.start, |gk| {
                                if compare.compare_payload(
                                    gk,
                                    values.iter(),
                                    info,
                                    Ordering::Equal,
                                )? != Ordering::Equal
                                {
                                    return Ok(false);
                                }
                                let in_low = match l.low {
                                    None => true,
                                    Some(lo) => order.order(gk, lo)? != Ordering::Less,
                                };
                                let in_high = match high {
                                    None => true,
                                    Some(hi) => order.order(gk, hi)? == Ordering::Less,
                                };
                                Ok(in_low && in_high)
                            })? {
                                rows.bytes.extend_from_slice(&gk);
                                rows.at.push((0, gk.len(), 0));
                                return Ok(ProbeStep::Found);
                            }
                        }
                        if passed {
                            return Ok(ProbeStep::NotFound);
                        }
                        let may_continue = match (right, high) {
                            (Some(r), Some(h))
                                if compare.compare_payload(
                                    h,
                                    values.iter(),
                                    info,
                                    Ordering::Equal,
                                )? == Ordering::Equal =>
                            {
                                Some((r, Some(h.to_vec())))
                            }
                            _ => None,
                        };
                        Ok(match may_continue {
                            Some((r, next_low)) => ProbeStep::Right(r, next_low),
                            None => ProbeStep::NotFound,
                        })
                    })?;
                    match step {
                        ProbeStep::Found => return Ok(true),
                        ProbeStep::NotFound => return Ok(false),
                        ProbeStep::Right(r, next_low) => {
                            leaves = leaves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                            if leaves > pool.allocated() {
                                return Err(corrupt("right links that don't end"));
                            }
                            leaf = r;
                            low = next_low;
                            stop_if_interrupted(conn)?;
                        }
                    }
                }
            })?
        };

        if let Some(shared) = &self.txn {
            let tracks = shared.lock().as_ref().is_some_and(|txn| txn.tracks_reads());
            if tracks {
                let lo_buf = self.prefix_lo_buf.take().unwrap_or_else(RecordBuf::alloc);
                let hi_buf = self.prefix_hi_buf.take().unwrap_or_else(RecordBuf::alloc);
                let lo_rec = ImmutableRecord::build(
                    values.iter().enumerate().map(|(idx, &v)| {
                        let is_rowid = info.has_rowid && idx.checked_add(1) == Some(values.len());
                        if is_rowid {
                            v
                        } else {
                            numeric_encoding_bounds(v).map_or(v, |(lo, _)| lo)
                        }
                    }),
                    lo_buf,
                )?;
                let hi_rec = ImmutableRecord::build(
                    values.iter().enumerate().map(|(idx, &v)| {
                        let is_rowid = info.has_rowid && idx.checked_add(1) == Some(values.len());
                        if is_rowid {
                            v
                        } else {
                            numeric_encoding_bounds(v).map_or(v, |(_, hi)| hi)
                        }
                    }),
                    hi_buf,
                )?;
                let noted = self.note(Some(lo_rec.get_payload()), Some(hi_rec.get_payload()));
                self.prefix_lo_buf = Some(lo_rec.retire());
                self.prefix_hi_buf = Some(hi_rec.retire());
                noted?;
            }
        }

        if found {
            let has_overflow = self
                .rows
                .row(0)
                .is_ok_and(|(k, v)| overflow::continues(k, v));
            self.rows.release_joined(used_last_copy, has_overflow);
            self.rows.exact = true;
            self.rows.mutation_seq = mutation_seq;
            self.rows.bump_copy();
            self.at = At::Row(0);
            Ok(SeekResult::Found)
        } else {
            self.rows.release_joined(used_last_copy, false);
            self.at = At::Nowhere;
            Ok(SeekResult::NotFound)
        }
    }

    fn seek_values(&mut self, values: &[ValueRef<'_>], op: SeekOp) -> Result<SeekResult> {
        let info = match &self.order {
            KeyOrder::Record { info, .. } => info.clone(),
            KeyOrder::UniqueIntBe8(_) => return self.seek_int_key(values, op),
            KeyOrder::Rowid => return Err(corrupt("a record's seek on a table's tree")),
        };
        let compare = find_compare(values.iter().peekable(), &info);
        if matches!(op, SeekOp::GE { eq_only: true }) {
            if info.is_unique
                && info.has_rowid
                && values.len().checked_add(1) == Some(info.key_info.len())
                && !values.iter().any(|v| matches!(v, ValueRef::Null))
                && info
                    .key_info
                    .last()
                    .is_some_and(|k| k.sort_order == SortOrder::Asc && k.nulls_order.is_none())
            {
                return self.seek_values_unique_exact(values, &info, compare);
            }
            // A unique key without a rowid also describes a WITHOUT ROWID table's tree
            // (`BTreeCursor::new_without_rowid_table`), whose records carry the row's other
            // columns after the key: a lookup of the key's bytes alone matches none of them.
            let records_are_keys = info.has_rowid || !info.is_unique;
            if records_are_keys
                && info.num_cols == info.key_info.len()
                && values.len() == info.key_info.len()
                && info
                    .key_info
                    .iter()
                    .all(|k| matches!(k.collation, CollationSeq::Unset | CollationSeq::Binary))
            {
                return self.seek_values_full_exact(values, &info, compare);
            }
        }
        // An exact seek is placed as its inexact kind is (the first record at least the key, the
        // last at most it), then asked whether that record equals the key.
        let placing = match op {
            SeekOp::GE { .. } => SeekOp::GE { eq_only: false },
            SeekOp::LE { .. } => SeekOp::LE { eq_only: false },
            other => other,
        };
        let point = Point::Probe {
            values,
            compare,
            tie: get_tie_breaker_from_seek_op(placing),
        };
        let found = self.place(&point, op)?;
        let hit = match (op, &self.at) {
            (SeekOp::GE { eq_only: true } | SeekOp::LE { eq_only: true }, At::Row(i)) => {
                compare.compare_payload(
                    self.rows.key(*i)?,
                    values.iter(),
                    &info,
                    Ordering::Equal,
                )? == Ordering::Equal
            }
            _ => found,
        };
        Ok(if hit {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        })
    }

    /// [`VersionedCursor::seek_values`] on a unique integer index's tree
    /// ([`KeyOrder::UniqueIntBe8`]): the probe's first value placed among the integer keys as the
    /// record comparison places it ([`IntProbe`]), then its rowid, when given, against the one row
    /// that integer can have, with the seek's tie for a probe equal on both.
    fn seek_int_key(&mut self, values: &[ValueRef<'_>], op: SeekOp) -> Result<SeekResult> {
        let Some(first) = values.first() else {
            return Err(corrupt(
                "a seek with no key on a unique integer index's tree",
            ));
        };
        let nulls_last = self.order.info().is_some_and(|info| {
            info.key_info
                .first()
                .is_some_and(|k| k.nulls_order == Some(NullsOrder::Last))
        });
        let probe = IntProbe::of(first, nulls_last);
        let rowid = values.get(1);
        if matches!(
            op,
            SeekOp::GE { eq_only: true } | SeekOp::LE { eq_only: true }
        ) {
            // A value no integer equals finds no row, and no write can put one there.
            let IntProbe::Int(int) = probe else {
                self.null_flag = false;
                self.leave();
                self.at = At::Nowhere;
                return Ok(SeekResult::NotFound);
            };
            if self.seek_key(rowid_key(int), SeekOp::GE { eq_only: true })? == SeekResult::NotFound
            {
                return Ok(SeekResult::NotFound);
            }
            let Some(rowid) = rowid else {
                return Ok(SeekResult::Found);
            };
            let row_rowid = match self.current()? {
                Some((key, value)) => int_key_row(key, value)?.1,
                None => return Ok(SeekResult::NotFound),
            };
            if IntProbe::order_of(row_rowid, rowid) == Ordering::Equal {
                return Ok(SeekResult::Found);
            }
            self.at = At::Nowhere;
            return Ok(SeekResult::NotFound);
        }
        let forward = matches!(op, SeekOp::GE { .. } | SeekOp::GT);
        let below = matches!(op, SeekOp::GE { .. } | SeekOp::LT);
        let found = match probe {
            IntProbe::BeforeAll => self.place(&Point::First, op)?,
            IntProbe::AfterAll => self.place(&Point::Last, op)?,
            IntProbe::Between(floor, ceil) => {
                let key = rowid_key(if below { ceil } else { floor });
                let point = if below {
                    Point::Below(&key)
                } else {
                    Point::Above(&key)
                };
                self.place(&point, op)?
            }
            IntProbe::Int(i) => {
                let key = rowid_key(i);
                // With a rowid, start inclusively on the integer's own row and step past it below
                // if its rowid falls on the excluded side of the probe.
                let inclusive = if rowid.is_some() { forward } else { below };
                let point = if inclusive {
                    Point::Below(&key)
                } else {
                    Point::Above(&key)
                };
                let mut found = self.place(&point, op)?;
                if let (Some(rowid), true) = (rowid, found) {
                    let row = match self.current()? {
                        Some((at, value)) if at == key.as_slice() => {
                            Some(int_key_row(at, value)?.1)
                        }
                        _ => None,
                    };
                    if let Some(row_rowid) = row {
                        let order = IntProbe::order_of(row_rowid, rowid);
                        let kept = match op {
                            SeekOp::GE { .. } => order != Ordering::Less,
                            SeekOp::GT => order == Ordering::Greater,
                            SeekOp::LE { .. } => order != Ordering::Greater,
                            SeekOp::LT => order == Ordering::Less,
                        };
                        if !kept {
                            let past = if forward {
                                Point::Above(&key)
                            } else {
                                Point::Below(&key)
                            };
                            found = self.place(&past, op)?;
                        }
                    }
                }
                found
            }
        };
        Ok(if found {
            SeekResult::Found
        } else {
            SeekResult::NotFound
        })
    }

    /// The transaction the cursor writes in: refused (`ReadOnly`) for a reading cursor.
    fn txn(&self) -> Result<SharedTxn> {
        self.txn.clone().ok_or(LimboError::ReadOnly)
    }

    fn put(&mut self, key: &[u8], value: &[u8], table_rowid: Option<i64>) -> Result<()> {
        if let Some(ref mut spec) = self.speculative {
            let (head, chunks) = overflow::split(key, value)?;
            let mut guard = spec.overlay.lock();
            let ov = guard.as_mut().ok_or_else(ended)?;
            let was = ov.mutation_seq();
            // Clean up any excess overflow chunks beyond the new chunk count.
            let prev_had_overflow = match ov.lookup(self.tree, key) {
                OverlayLookup::Put(prev) => overflow::continues(key, prev),
                OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => false,
                OverlayLookup::Fallthrough => self
                    .db
                    .v
                    .with_tree_at(self.tree, &self.snap, |vt| {
                        vt.get(
                            &self.db.v.pool,
                            &mut self.d,
                            &self.db.v.clock,
                            &self.snap,
                            key,
                        )
                    })?
                    .is_some_and(|prev| overflow::continues(key, &prev)),
            };
            let mut new_chunks = 0u32;
            for (i, chunk) in chunks.into_iter().enumerate() {
                let idx = u32::try_from(i).map_err(|_| LimboError::IntegerOverflow)?;
                let ck = overflow::chunk_key(self.tree, key, idx);
                ov.put(2, ck, chunk.to_vec())?;
                new_chunks = idx.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            }
            if prev_had_overflow {
                let max_chunks = overflow::max_chunks(key)?;
                for idx in new_chunks..=max_chunks {
                    let ck = overflow::chunk_key(self.tree, key, idx);
                    let exists = match ov.lookup(2, &ck) {
                        OverlayLookup::Put(_) => true,
                        OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => false,
                        OverlayLookup::Fallthrough => self
                            .db
                            .v
                            .with_tree_at(2, &self.snap, |vt| {
                                vt.get(
                                    &self.db.v.pool,
                                    &mut self.d,
                                    &self.db.v.clock,
                                    &self.snap,
                                    &ck,
                                )
                            })?
                            .is_some(),
                    };
                    if !exists {
                        break;
                    }
                    ov.remove(2, ck)?;
                }
            }
            ov.put(self.tree, key.to_vec(), head.to_vec())?;
            let now = ov.mutation_seq();
            drop(guard);
            spec.follow((was, now), &self.order, key, Some(head))?;
            return self.order.check();
        }
        let txn = self.txn()?;
        let mut txn = txn.lock();
        let txn = txn.as_mut().ok_or_else(ended)?;
        self.db
            .put_on_vtree(&self.vtree, &mut self.d, txn, key, value, table_rowid)?;
        self.order.check()
    }

    fn remove(&mut self, key: &[u8]) -> Result<()> {
        if let Some(ref mut spec) = self.speculative {
            let mut guard = spec.overlay.lock();
            let ov = guard.as_mut().ok_or_else(ended)?;
            let was = ov.mutation_seq();
            let prev_had_overflow = match ov.lookup(self.tree, key) {
                OverlayLookup::Put(prev) => overflow::continues(key, prev),
                OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => false,
                OverlayLookup::Fallthrough => self
                    .db
                    .v
                    .with_tree_at(self.tree, &self.snap, |vt| {
                        vt.get(
                            &self.db.v.pool,
                            &mut self.d,
                            &self.db.v.clock,
                            &self.snap,
                            key,
                        )
                    })?
                    .is_some_and(|prev| overflow::continues(key, &prev)),
            };
            if prev_had_overflow {
                let max_chunks = overflow::max_chunks(key)?;
                for idx in 0..=max_chunks {
                    let ck = overflow::chunk_key(self.tree, key, idx);
                    let exists = match ov.lookup(2, &ck) {
                        OverlayLookup::Put(_) => true,
                        OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => false,
                        OverlayLookup::Fallthrough => self
                            .db
                            .v
                            .with_tree_at(2, &self.snap, |vt| {
                                vt.get(
                                    &self.db.v.pool,
                                    &mut self.d,
                                    &self.db.v.clock,
                                    &self.snap,
                                    &ck,
                                )
                            })?
                            .is_some(),
                    };
                    if !exists {
                        break;
                    }
                    ov.remove(2, ck)?;
                }
            }
            ov.remove(self.tree, key.to_vec())?;
            let now = ov.mutation_seq();
            drop(guard);
            spec.follow((was, now), &self.order, key, None)?;
            return self.order.check();
        }
        let txn = self.txn()?;
        let mut txn = txn.lock();
        let txn = txn.as_mut().ok_or_else(ended)?;
        self.db.remove(&mut self.d, txn, self.tree, key)?;
        self.order.check()
    }

    /// The transaction takes the row the cursor is on before its statement changes it, and the
    /// cursor's columns are then its newest version's ([`super::version::VTree::lock`]).
    pub(crate) fn lock_row(&mut self) -> Result<RowLocked> {
        if let Some(overlay_arc) = self.speculative.as_ref().map(|s| Arc::clone(&s.overlay)) {
            if let Some(key) = self.current_key()?.map(<[u8]>::to_vec) {
                let mut guard = overlay_arc.lock();
                if let Some(ov) = guard.as_mut() {
                    ov.record_read_key(self.tree, &key)?;
                }
            }
            return Ok(RowLocked::Held);
        }
        let Some(key) = self.current_key()? else {
            return Err(LimboError::InternalError(
                "a row's lock with the cursor on no row".into(),
            ));
        };
        let key = key.to_vec();
        let shared = self.txn()?;
        let locked = {
            let mut txn = shared.lock();
            let txn = txn.as_mut().ok_or_else(ended)?;
            self.db
                .lock(&mut self.d, txn, self.tree, &key, self.snap.start)?
        };
        Ok(match locked {
            RowLock::Held => RowLocked::Held,
            RowLock::Gone => RowLocked::Gone,
            RowLock::Moved(value) => {
                self.record_stale();
                self.at = At::Put(CursorKey::from_vec(key));
                self.moved = Some(value);
                RowLocked::Moved
            }
        })
    }

    /// The cursor reads from here on what its transaction's changes are made against
    /// ([`super::version::Txn::newest`]): an index's, whose entry for a row its statement follows
    /// to a later version is that version's.
    pub(crate) fn read_newest(&mut self) -> Result<()> {
        if self.speculative.is_some() {
            return Ok(());
        }
        let shared = self.txn()?;
        let newest = shared.lock().as_ref().ok_or_else(ended)?.newest();
        self.leave();
        self.at = At::Nowhere;
        self.snap = newest;
        Ok(())
    }

    /// Single-descent `NotExists + Insert` for integer-rowid table rows: inserts `(rowid, value)`
    /// iff the key is provably absent at this cursor's snapshot (`AC-NS.2.1`). Returns `Ok(true)`
    /// if written (cursor positioned at `At::Put(key)`), or `Ok(false)` with zero mutations so the
    /// caller falls back cleanly to standard `exists()` + conflict handling.
    pub(crate) fn insert_rowid_if_absent(&mut self, rowid: i64, value: &[u8]) -> Result<bool> {
        if self.speculative.is_some() || self.order.info().is_some() {
            return Ok(false);
        }
        let key = rowid_key(rowid);
        let shared = self.txn()?;
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        if txn.has_buffered_writes() || self.snap.start != txn.snapshot().start {
            return Ok(false);
        }
        let inserted =
            self.db
                .put_if_absent_on_vtree(&self.vtree, &mut self.d, txn, &key, value, rowid)?;
        if inserted {
            drop(guard);
            self.order.check()?;
            self.leave();
            self.at = At::Put(CursorKey::from_slice(&key));
            self.null_flag = false;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Direct index key insert for non-unique secondary indexes where legacy cursor positioning
    /// is unnecessary: writes directly by key without calling `current_key()` / `settle()`,
    /// avoiding redundant leaf copies and wide right-edge SSI gap reads (`AC-NS.2.1`).
    pub(crate) fn insert_index_direct(&mut self, record: ImmutableRecordRef<'_>) -> Result<()> {
        self.leave();
        let new = match &self.order {
            KeyOrder::Record { .. } => record.get_payload(),
            KeyOrder::UniqueIntBe8(_) => {
                let (key, value) = int_key_cell(record)?;
                self.put(&key, &value, None)?;
                self.at = At::Put(CursorKey::from_slice(&key));
                return Ok(());
            }
            KeyOrder::Rowid => {
                return Err(LimboError::InternalError(
                    "a key of the other kind of tree inserted".into(),
                ))
            }
        };
        self.put(new, &[], None)?;
        self.at = At::Put(CursorKey::from_slice(new));
        Ok(())
    }

    /// Inserts a strictly ascending batch of fresh table `(rowid_key_be8, record_payload)` rows
    /// into this rowid table cursor under one transaction lock, one shared gate, and leaf-batched
    /// B-link writes (`OpBulkInsert` fast path). Preserves exact duplicate-key reporting via
    /// [`super::version::BatchInsertOutcome::ConflictAt`] and observes `max_rowid`, when given, on
    /// the table's lock-free rowid allocator: a batch put in several calls gives its highest rowid
    /// to the first.
    pub(crate) fn insert_sorted_fresh_rowid_batch(
        &mut self,
        rows: &[(&[u8], &[u8])],
        max_rowid: Option<i64>,
    ) -> Result<super::version::BatchInsertOutcome> {
        if self.order.info().is_some() {
            return Err(LimboError::InternalError(
                "versioned cursor: rowid batch insert on index cursor".into(),
            ));
        }
        if rows.is_empty() {
            return Ok(super::version::BatchInsertOutcome::AllInserted);
        }
        self.leave();
        if self.speculative.is_some() {
            let mut last_key: Option<&[u8]> = None;
            for (idx, &(key, value)) in rows.iter().enumerate() {
                if key.len() == 8 {
                    let mut k8 = [0u8; 8];
                    k8.copy_from_slice(key);
                    if self.seek_rowid_exact(k8)? == SeekResult::Found {
                        return Ok(super::version::BatchInsertOutcome::ConflictAt {
                            pos: idx,
                            inserted: idx,
                        });
                    }
                }
                self.put(key, value, None)?;
                last_key = Some(key);
            }
            if let Some(last) = last_key {
                self.at = At::Put(CursorKey::from_slice(last));
            }
            self.null_flag = false;
            return Ok(super::version::BatchInsertOutcome::AllInserted);
        }
        let shared = self.txn()?;
        let outcome = {
            let mut guard = shared.lock();
            let txn = guard.as_mut().ok_or_else(ended)?;
            if let Some(max_rowid) = max_rowid {
                self.db.v.observe_rowid_for_txn(txn, self.tree, max_rowid)?;
            }
            self.db
                .put_sorted_fresh_rowid_batch(&mut self.d, txn, self.tree, rows)?
        };
        self.order.check()?;
        let last_inserted = match outcome {
            super::version::BatchInsertOutcome::AllInserted => rows.len().checked_sub(1),
            super::version::BatchInsertOutcome::ConflictAt { inserted, .. } => {
                inserted.checked_sub(1)
            }
        };
        if let Some(last_idx) = last_inserted {
            if let Some(&(last_key, _)) = rows.get(last_idx) {
                self.at = At::Put(CursorKey::from_slice(last_key));
            }
        }
        Ok(outcome)
    }

    fn insert_key(&mut self, key: &BTreeKey<'_>) -> Result<()> {
        self.leave();
        let int_cell: [u8; 8];
        let (k, value, table_rowid): (CursorKey, &[u8], Option<i64>) =
            match (key, self.order.clone()) {
                (BTreeKey::TableRowId((rowid, record)), KeyOrder::Rowid) => {
                    let record = record.ok_or_else(|| {
                        LimboError::InternalError(
                            "a table's row inserted without its record".into(),
                        )
                    })?;
                    (
                        CursorKey::from_slice(&rowid_key(*rowid)),
                        record.get_payload(),
                        Some(*rowid),
                    )
                }
                // The tree keeps one row per integer: a put on the key replaces its rowid, as
                // a record equal on the columns replaces another below.
                (BTreeKey::IndexKey(record), KeyOrder::UniqueIntBe8(_)) => {
                    let (key, value) =
                        int_key_cell(ImmutableRecordRef::from_bin_record(record.get_payload()))?;
                    int_cell = value;
                    (CursorKey::from_slice(&key), &int_cell, None)
                }
                (BTreeKey::IndexKey(record), KeyOrder::Record { info, .. }) => {
                    let new = record.get_payload();
                    // A record equal on the index's columns to the one the cursor is on (where the
                    // executor's seek placed it) replaces it: by removal first if its bytes differ,
                    // as the tree orders such records apart (the module's note).
                    let old = match self.current_key()? {
                        Some(old) if old != new && KeyOrder::same_columns(&info, old, new)? => {
                            Some(CursorKey::from_slice(old))
                        }
                        _ => None,
                    };
                    if let Some(old) = old {
                        self.remove(&old)?;
                    }
                    (CursorKey::from_slice(new), &[], None)
                }
                _ => {
                    return Err(LimboError::InternalError(
                        "a key of the other kind of tree inserted".into(),
                    ))
                }
            };
        self.put(&k, value, table_rowid)?;
        self.at = At::Put(k);
        Ok(())
    }

    fn delete_row(&mut self) -> Result<()> {
        let key = match self.moved_key() {
            Some(key) => Some(CursorKey::from_slice(key)),
            None => self.current_key()?.map(CursorKey::from_slice),
        };
        self.leave();
        let Some(key) = key else {
            return Err(LimboError::InternalError(
                "a delete with the cursor on no row".into(),
            ));
        };
        self.remove(&key)?;
        self.at = At::Gap(key);
        Ok(())
    }

    /// The rows the snapshot sees, counted directly across B-link leaves without copying payloads.
    fn count_rows(&mut self) -> Result<usize> {
        // A count reads every row and every gap: the whole tree, kept once.
        self.note(None, None)?;
        if self.speculative.is_some() {
            let mut n = 0usize;
            let mut found = self.speculative_first_after(&Point::First, None, usize::MAX, false)?;
            while found {
                stop_if_interrupted(&self.conn)?;
                n = n
                    .checked_add(self.rows.len())
                    .ok_or(LimboError::IntegerOverflow)?;
                found = match self.past_copy()? {
                    Some((key, from)) => self.speculative_first_after(
                        &Point::Above(&key),
                        Some(from),
                        usize::MAX,
                        false,
                    )?,
                    None => false,
                };
            }
            self.at = At::Nowhere;
            return Ok(n);
        }
        let _ = self.ensure_unsealed_visible_if_fresh()?;
        let held;
        let vt = match self.vtree.current(&self.db.v, Some(self.snap.start)) {
            Some(vt) => vt,
            None => {
                held = self.db.v.tree_arc(self.tree, &self.snap)?;
                held.arc()
            }
        };
        let n = super::version::VTree::count_all(vt, &self.db, self.snap, &self.conn)?;
        self.order.check()?;
        self.at = At::Nowhere;
        Ok(n)
    }

    /// Removes every row the snapshot sees, in the cursor's transaction: how many.
    pub(crate) fn clear_rows(&mut self) -> Result<u64> {
        self.record_stale();
        // Which rows there are to remove is a read of the whole tree.
        self.note(None, None)?;
        let mut n = 0u64;
        let mut keys: Vec<Vec<u8>> = Vec::new();
        let mut found = self.clear_from(&Point::First)?;
        while found {
            stop_if_interrupted(&self.conn)?;
            keys.clear();
            for i in 0..self.rows.len() {
                keys.push(self.rows.key(i)?.to_vec());
            }
            for key in &keys {
                self.remove(key)?;
                n = n.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            }
            let Some(last) = keys.last() else { break };
            found = self.clear_from(&Point::Above(last))?;
        }
        self.at = At::Nowhere;
        Ok(n)
    }

    /// The next rows past `point` for [`VersionedCursor::clear_rows`], which has kept the whole tree
    /// as read.
    fn clear_from(&mut self, point: &Point<'_>) -> Result<bool> {
        if self.speculative.is_some() {
            return self.speculative_first_after(point, None, usize::MAX, false);
        }
        self.first_after(point, None)
    }

    fn rowid_now(&mut self) -> Result<Option<i64>> {
        if self.null_flag {
            return Ok(None);
        }
        if matches!(self.order, KeyOrder::UniqueIntBe8(_)) {
            if let (Some(key), Some(value)) = (self.moved_key(), self.moved.as_deref()) {
                return int_key_row(key, value).map(|(_, rowid)| Some(rowid));
            }
            return match self.current()? {
                Some((key, value)) => int_key_row(key, value).map(|(_, rowid)| Some(rowid)),
                None => Ok(None),
            };
        }
        let is_index = match self.order.info() {
            Some(info) if !info.has_rowid => return Ok(None),
            Some(_) => true,
            None => false,
        };
        if let Some(key) = self.moved_key() {
            return key_rowid(key).map(Some);
        }
        let Some(key) = self.current_key()? else {
            return Ok(None);
        };
        if !is_index {
            return key_rowid(key).map(Some);
        }
        match ImmutableRecordRef::from_bin_record(key).last_value() {
            Some(Ok(ValueRef::Numeric(Numeric::Integer(rowid)))) => Ok(Some(rowid)),
            Some(Err(e)) => Err(e),
            _ => Err(corrupt("an index record whose last column isn't a rowid")),
        }
    }

    fn payload_now(&mut self) -> Result<Option<&[u8]>> {
        if self.null_flag {
            return Ok(None);
        }
        if matches!(self.order, KeyOrder::UniqueIntBe8(_)) {
            return Ok(self.record_now()?.map(ImmutableRecord::get_payload));
        }
        if self.moved.is_some() {
            return Ok(self.moved.as_deref());
        }
        let is_index = self.order.info().is_some();
        Ok(self
            .current()?
            .map(|(key, value)| if is_index { key } else { value }))
    }

    /// The record of the row a blob handle stands on (G7 step 2, `AC-NS.2.1`): pinned at the
    /// handle's first access, and refused for good (`BlobHandleExpired`) once the row is gone or
    /// its record differs from what the handle last saw, so a write to the row by another cursor
    /// expires the handle while writes to other rows leave it. Only a table's rows.
    fn blob_row(&mut self) -> Result<&mut BlobPin> {
        if self.order.info().is_some() {
            return Err(LimboError::InternalError(
                "incremental blob I/O is only supported on table rows".into(),
            ));
        }
        if self.blob_expired {
            return Err(LimboError::BlobHandleExpired);
        }
        // Once the transaction the cursor began in has ended (another statement's autocommit),
        // its snapshot no longer shows the connection's writes: the row is read as committed now.
        let ended = self.txn.as_ref().is_some_and(|t| t.lock().is_none());
        if ended {
            if let Some(pin) = self.blob.as_ref() {
                // Read outside the transaction's snapshot, what is answered or refused here
                // settles on the watching connection's switch (T-T1.3.1).
                let switch = self
                    .conn
                    .upgrade()
                    .and_then(|conn| conn.versioned_switch_for(&self.db));
                let snap = self.db.snapshot()?;
                let start = snap.start;
                let now = self.db.get(&mut self.d, &snap, self.tree, &pin.key);
                self.db.close_snapshot(snap);
                if now?.as_deref() == Some(pin.value.as_slice()) {
                    if let Some(switch) = &switch {
                        switch.settle_external_read(start)?;
                    }
                    return self
                        .blob
                        .as_mut()
                        .ok_or_else(|| corrupt("a blob row unpinned"));
                }
                if let Some(switch) = &switch {
                    switch.settle_external_refusal()?;
                }
                self.blob_expired = true;
                return Err(LimboError::BlobHandleExpired);
            }
        }
        // A copy still current is the row as the handle last saw it; else the row is found
        // again by its key and its record compared.
        let unmoved = self.blob.is_some() && matches!(self.at, At::Row(_)) && self.fresh()?;
        let live = if unmoved {
            true
        } else {
            self.settle()?;
            let row = match self.at {
                At::Row(i) => {
                    if let Some(ref spec) = self.speculative {
                        Some(self.rows.whole_speculative(
                            i,
                            &self.db,
                            &mut self.d,
                            &self.snap,
                            self.tree,
                            &spec.overlay,
                        )?)
                    } else {
                        Some(
                            self.rows
                                .whole(i, &self.db, &mut self.d, &self.snap, self.tree)?,
                        )
                    }
                }
                _ => None,
            };
            match (row, &self.blob) {
                (None, _) => false,
                (Some((key, value)), Some(pin)) => key == pin.key && value == pin.value,
                (Some((key, value)), None) => {
                    let pin = BlobPin {
                        key: key.to_vec(),
                        value: value.to_vec(),
                    };
                    self.blob = Some(pin);
                    true
                }
            }
        };
        match self.blob.as_mut() {
            Some(pin) if live => Ok(pin),
            _ => {
                self.blob_expired = true;
                Err(LimboError::BlobHandleExpired)
            }
        }
    }

    /// Where column `column`'s value lies in the blob row's record, `[start, start + len)`, after
    /// checking it is TEXT or BLOB and that `[off, off + want)` lies within it.
    fn blob_span(&mut self, column: usize, off: usize, want: usize) -> Result<(usize, usize)> {
        let record = self.blob_row()?.value.as_slice();
        let (header, hpos0) = crate::storage::sqlite3_ondisk::read_varint(record)?;
        let header = usize::try_from(header)
            .ok()
            .and_then(|h| record.get(..h))
            .ok_or_else(|| corrupt("a record whose header runs past its end"))?;
        let (start, len, serial) = crate::storage::btree::blob_locate_column_in_header(
            header,
            hpos0,
            record.len(),
            column,
        )?;
        crate::storage::btree::blob_text_or_blob(serial)?;
        if off.saturating_add(want) > len {
            return Err(LimboError::InternalError(
                "blob access past end of column value".into(),
            ));
        }
        Ok((start, len))
    }

    fn blob_read(
        &mut self,
        column: usize,
        off: usize,
        len: usize,
        out: &mut crate::ValueBlob,
    ) -> Result<()> {
        let (start, _) = self.blob_span(column, off, len)?;
        let from = start.checked_add(off).ok_or(LimboError::IntegerOverflow)?;
        let to = from.checked_add(len).ok_or(LimboError::IntegerOverflow)?;
        let bytes = self
            .blob
            .as_ref()
            .and_then(|pin| pin.value.get(from..to))
            .ok_or_else(|| corrupt("a blob's range past its record"))?;
        out.clear();
        out.try_reserve(len)
            .map_err(|_| LimboError::InternalError("no memory for a blob's read".into()))?;
        out.extend_from_slice(bytes);
        Ok(())
    }

    /// Writes `data` at `off` in column `column`'s value: the row's record again, its size kept,
    /// as a new version of the row in the cursor's transaction.
    fn blob_write(&mut self, column: usize, off: usize, data: &[u8]) -> Result<()> {
        let (start, _) = self.blob_span(column, off, data.len())?;
        if data.is_empty() {
            return Ok(());
        }
        let from = start.checked_add(off).ok_or(LimboError::IntegerOverflow)?;
        let to = from
            .checked_add(data.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let (key, value) = {
            let pin = self
                .blob
                .as_mut()
                .ok_or_else(|| corrupt("a blob row unpinned"))?;
            pin.value
                .get_mut(from..to)
                .ok_or_else(|| corrupt("a blob's range past its record"))?
                .copy_from_slice(data);
            (pin.key.clone(), pin.value.clone())
        };
        self.record_stale();
        self.put(&key, &value, None)?;
        self.at = At::Put(CursorKey::from_vec(key));
        Ok(())
    }

    fn record_now(&mut self) -> Result<Option<&ImmutableRecord>> {
        if self.null_flag {
            return Ok(None);
        }
        let current = self.record.as_ref().is_some_and(|r| !r.is_invalidated());
        if !current && matches!(self.order, KeyOrder::UniqueIntBe8(_)) {
            let buf = match self.record.take() {
                Some(r) => r.retire(),
                None => RecordBuf::alloc(),
            };
            let row = match (self.moved_key(), self.moved.as_deref()) {
                (Some(key), Some(value)) => Some(int_key_row(key, value)?),
                _ => match self.current()? {
                    Some((key, value)) => Some(int_key_row(key, value)?),
                    None => None,
                },
            };
            let Some((int, rowid)) = row else {
                self.record = Some(ImmutableRecord::from_buf(buf));
                return Ok(None);
            };
            self.record = Some(ImmutableRecord::build(
                [
                    ValueRef::Numeric(Numeric::Integer(int)),
                    ValueRef::Numeric(Numeric::Integer(rowid)),
                ],
                buf,
            )?);
            return Ok(self.record.as_ref());
        }
        if !current {
            let is_index = self.order.info().is_some();
            let mut record = match self.record.take() {
                Some(r) => r,
                None => ImmutableRecord::new(0)?,
            };
            record.invalidate();
            if let Some(moved) = &self.moved {
                record.start_serialization(moved)?;
            } else if let Some((key, value)) = self.current()? {
                record.start_serialization(if is_index { key } else { value })?;
            }
            let empty = record.is_invalidated();
            self.record = Some(record);
            if empty {
                return Ok(None);
            }
        }
        Ok(self.record.as_ref())
    }
}

fn done<T>(r: Result<T>) -> IOResultOr<T> {
    Ok(IOResult::Done(r?))
}

impl CursorTrait for VersionedCursor {
    fn tracks_reads(&self) -> bool {
        self.speculative.is_some()
            || self
                .txn
                .as_ref()
                .is_some_and(|shared| shared.lock().as_ref().is_some_and(Txn::tracks_reads))
    }

    fn blob_read_column(
        &mut self,
        column: usize,
        off: usize,
        len: usize,
        out: &mut crate::ValueBlob,
    ) -> IOResultOr<()> {
        done(self.blob_read(column, off, len, out))
    }

    fn blob_write_column(&mut self, column: usize, off: usize, data: &[u8]) -> IOResultOr<()> {
        done(self.blob_write(column, off, data))
    }

    fn blob_column_len(&mut self, column: usize) -> IOResultOr<usize> {
        done(self.blob_span(column, 0, 0).map(|(_, len)| len))
    }

    fn last(&mut self) -> IOResultOr<()> {
        done(
            self.place(&Point::Last, SeekOp::LE { eq_only: false })
                .map(|_| ()),
        )
    }

    fn next(&mut self) -> IOResultOr<()> {
        #[cfg(any(test, injected_yields))]
        if let Some(paused) = self.injected(CursorYieldPoint::NextStart) {
            return Ok(paused);
        }
        done(self.step_next())
    }

    fn prev(&mut self) -> IOResultOr<()> {
        done(self.step_prev())
    }

    fn rowid(&mut self) -> IOResultOr<Option<i64>> {
        done(self.rowid_now())
    }

    fn record(&mut self) -> IOResultOr<Option<&ImmutableRecord>> {
        Ok(IOResult::Done(self.record_now()?))
    }

    fn record_payload(&mut self) -> IOResultOr<Option<&[u8]>> {
        Ok(IOResult::Done(self.payload_now()?))
    }

    fn seek(&mut self, key: SeekKey<'_>, op: SeekOp) -> IOResultOr<SeekResult> {
        #[cfg(any(test, injected_yields))]
        if let Some(paused) = self.injected(CursorYieldPoint::SeekStart) {
            return Ok(paused);
        }
        match key {
            SeekKey::TableRowId(rowid) => done(self.seek_rowid(rowid, op)),
            SeekKey::IndexKey(record) => {
                let values = record.get_values()?;
                done(self.seek_values(&values, op))
            }
        }
    }

    fn seek_unpacked(&mut self, registers: &[Register], op: SeekOp) -> IOResultOr<SeekResult> {
        let values: Vec<ValueRef<'_>> = registers
            .iter()
            .map(|r| r.get_value().as_value_ref())
            .collect();
        done(self.seek_values(&values, op))
    }

    fn seek_unpacked_values(
        &mut self,
        key_values: &[ValueRef<'_>],
        op: SeekOp,
    ) -> IOResultOr<SeekResult> {
        done(self.seek_values(key_values, op))
    }

    fn insert(&mut self, key: &BTreeKey) -> IOResultOr<()> {
        done(self.insert_key(key))
    }

    fn delete(&mut self) -> IOResultOr<()> {
        done(self.delete_row())
    }

    fn set_null_flag(&mut self, flag: bool) {
        self.null_flag = flag;
    }

    fn get_null_flag(&self) -> bool {
        self.null_flag
    }

    fn exists(&mut self, key: &Value) -> IOResultOr<bool> {
        let Value::Numeric(Numeric::Integer(rowid)) = key else {
            return Err(
                LimboError::InternalError("a table's rowid that isn't an integer".into()).into(),
            );
        };
        let found = self.seek_rowid(*rowid, SeekOp::GE { eq_only: true })?;
        Ok(IOResult::Done(found == SeekResult::Found))
    }

    fn clear_btree(&mut self) -> IOResultOr<u64> {
        done(self.clear_rows())
    }

    fn btree_destroy(&mut self) -> IOResultOr<Option<usize>> {
        Err(LimboError::InternalError(
            "versioned storage: dropping a tree comes with its catalog (G7 step 2)".into(),
        )
        .into())
    }

    fn count(&mut self) -> IOResultOr<usize> {
        #[cfg(any(test, injected_yields))]
        if let Some(paused) = self.injected(CursorYieldPoint::CountProgress) {
            return Ok(paused);
        }
        done(self.count_rows())
    }

    fn is_empty(&self) -> bool {
        !self.has_record()
    }

    fn root_page(&self) -> i64 {
        self.root_page
    }

    fn rewind(&mut self) -> IOResultOr<()> {
        done(
            self.place(&Point::First, SeekOp::GE { eq_only: false })
                .map(|_| ()),
        )
    }

    fn has_record(&self) -> bool {
        matches!(self.at, At::Row(_) | At::Put(_))
    }

    fn set_has_record(&mut self, has_record: bool) {
        // Only a cursor's own moves put it on a row; the executor clears it.
        if !has_record {
            self.at = At::Nowhere;
        }
    }

    fn index_info(&self) -> Option<&Arc<IndexInfo>> {
        self.order.info()
    }

    fn seek_end(&mut self) -> IOResultOr<()> {
        // An append follows: the cursor puts by key wherever it is.
        self.record_stale();
        self.at = At::Nowhere;
        Ok(IOResult::Done(()))
    }

    fn seek_to_last(&mut self) -> IOResultOr<()> {
        self.last()
    }

    fn is_versioned(&self) -> bool {
        true
    }

    fn invalidate_record(&mut self) {
        self.record_stale();
    }

    fn has_rowid(&self) -> bool {
        self.order.info().is_none_or(|info| info.has_rowid)
    }

    fn get_pager(&self) -> Arc<Pager> {
        self.pager.clone()
    }

    fn get_skip_advance(&self) -> bool {
        // A move after a delete starts from the removed row's key (`At::Gap`): nothing to skip.
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{MemoryIO, IO};
    use crate::storage::versioned::disk::Simulated;
    use crate::storage::versioned::page::MAX_CELL;
    use crate::vdbe::Register;
    use crate::{ConnectOpts, SqliteDialect};

    fn now<T>(r: IOResultOr<T>) -> T {
        match r.unwrap() {
            IOResult::Done(t) => t,
            IOResult::IO(_) => panic!("the versioned cursor waited on I/O"),
        }
    }

    /// Row `rowid`'s BLOB: three cells long, its bytes naming the row, so its record continues
    /// in the overflow tree over several chunks and no two rows' records are equal.
    fn blob(rowid: i64) -> Vec<u8> {
        let len = MAX_CELL * 3 + usize::try_from(rowid).unwrap();
        (0..len)
            .map(|i| u8::try_from((i + 31 * usize::try_from(rowid).unwrap()) % 251).unwrap())
            .collect()
    }

    /// A record of one BLOB.
    fn record_of(blob: &[u8]) -> ImmutableRecord {
        let regs = [Register::Value(Value::from_slice(blob).unwrap())];
        ImmutableRecord::from_registers(&regs, regs.len()).unwrap()
    }

    /// Row `rowid`'s record.
    fn long(rowid: i64) -> ImmutableRecord {
        record_of(&blob(rowid))
    }

    /// Do: commit row 1 of table tree `a`, open transaction `t` and snapshot `old`, open a
    /// writing cursor `pw` and a reading one `pr` before the drop, drop `a`, open a writing
    /// cursor for `t` and a reading one on `old` (both older than the drop), insert row 2
    /// through the first, seek row 1 through the second, then rebind it, recycled, to a snapshot
    /// opened after the drop and seek row 1 again; insert row 3 through `pw`'s rowid fast path,
    /// seek row 1 through `pr`, then rebind `pr`, recycled, to a snapshot opened after the drop.
    /// Expect: each insert refused `no tree`, `old` and `pr` find row 1, each recycled cursor
    /// refused `no tree`: a cursor's kept tree serves only the snapshots and writes the tree is
    /// there for, whether the cursor was opened before the drop or after it (AC-NS.2.5).
    #[test]
    fn a_cursor_never_writes_a_dropped_tree_nor_reads_it_past_the_drop() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let engine = crate::Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = engine.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load().clone();
        let order = KeyOrder::rowid();
        let db = Arc::new(
            Database::open(Arc::new(Simulated::new(7, 1).unwrap()), 4_000, 1, || {
                order.comparator()
            })
            .unwrap(),
        );
        let no_tree = |got: &Result<()>, tree: u64| {
            matches!(got, Err(LimboError::InternalError(m))
                if *m == format!("versioned storage: no tree {tree}"))
        };
        let mut d = Descender::new();
        let a = db.make_tree(&mut d, order.comparator()).unwrap();
        let first = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        {
            let mut w = VersionedCursor::new(
                db.clone(),
                a,
                order.clone(),
                Access::Write(first.clone()),
                pager.clone(),
            )
            .unwrap();
            now(w.insert(&BTreeKey::new_table_rowid(1, Some(&long(1)))));
        }
        let txn = first.lock().take().unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        let t = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        let old = db.snapshot().unwrap();
        let mut pw = VersionedCursor::new(
            db.clone(),
            a,
            order.clone(),
            Access::Write(Arc::new(Mutex::new(Some(db.begin().unwrap())))),
            pager.clone(),
        )
        .unwrap();
        let mut pr = VersionedCursor::new(
            db.clone(),
            a,
            order.clone(),
            Access::Read(db.snapshot().unwrap()),
            pager.clone(),
        )
        .unwrap();
        db.drop_tree(&mut d, a).unwrap();
        let mut w = VersionedCursor::new(
            db.clone(),
            a,
            order.clone(),
            Access::Write(t),
            pager.clone(),
        )
        .unwrap();
        let inserted = w
            .insert(&BTreeKey::new_table_rowid(2, Some(&long(2))))
            .map(|_| ())
            .map_err(|e| *e);
        assert!(no_tree(&inserted, a), "{inserted:?}");
        let mut r = VersionedCursor::new(db.clone(), a, order, Access::Read(old), pager).unwrap();
        assert!(matches!(
            r.seek_rowid_exact(rowid_key(1)).unwrap(),
            SeekResult::Found
        ));
        r.rebind_idle();
        let new = db.snapshot().unwrap();
        let recycled = r
            .rebind(Access::Read(new))
            .and_then(|()| r.seek_rowid_exact(rowid_key(1)).map(|_| ()));
        assert!(no_tree(&recycled, a), "{recycled:?}");
        let fast = pw
            .insert_rowid_if_absent(3, record_of(&[3]).get_payload())
            .map(|_| ());
        assert!(matches!(
            pr.seek_rowid_exact(rowid_key(1)).unwrap(),
            SeekResult::Found
        ));
        pr.rebind_idle();
        let recycled = pr.rebind(Access::Read(db.snapshot().unwrap()));
        assert!(no_tree(&fast, a), "insert {fast:?}, rebind {recycled:?}");
        assert!(
            no_tree(&recycled, a),
            "insert {fast:?}, rebind {recycled:?}"
        );
    }

    /// Rows 1 to 8, each [`long`], and two cursors on their table in one transaction: `w`, which
    /// put them, and `c`, which has read nothing yet. The engine's database and connection,
    /// whose pager the cursors hold, are kept until the cursors are dropped.
    struct EightLong {
        w: VersionedCursor,
        c: VersionedCursor,
        _engine: (Arc<crate::Database>, Arc<Connection>),
    }

    fn eight_long() -> EightLong {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let engine = crate::Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = engine.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load().clone();
        let order = KeyOrder::rowid();
        let db = Arc::new(
            Database::open(Arc::new(Simulated::new(7, 1).unwrap()), 4_000, 1, || {
                order.comparator()
            })
            .unwrap(),
        );
        let txn = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        let mut w = VersionedCursor::new(
            db.clone(),
            0,
            order.clone(),
            Access::Write(txn.clone()),
            pager.clone(),
        )
        .unwrap();
        let c = VersionedCursor::new(db, 0, order, Access::Write(txn), pager).unwrap();
        for rowid in 1..=8 {
            now(w.insert(&BTreeKey::new_table_rowid(rowid, Some(&long(rowid)))));
        }
        EightLong {
            w,
            c,
            _engine: (engine, conn),
        }
    }

    /// AC-NS.2.4, T-NS.2.4: do: put eight rows whose records continue in the overflow tree,
    /// count them, seek one by its rowid and read its record twice, scan all eight reading each
    /// record, then rewrite a row read through another cursor of the transaction and read it
    /// again. Expect: the count and the seek read no row's chunks; reading the sought row puts
    /// back its chunks alone, once however often it is read; the scan reads each row's exact
    /// record, putting back each row's chunks once; the rewritten row reads as rewritten, whole.
    #[test]
    fn ns_2_4_a_cursor_puts_back_the_chunks_of_the_rows_it_reads_alone() {
        let EightLong {
            mut w,
            mut c,
            _engine,
        } = eight_long();

        assert_eq!(now(c.count()), 8);
        assert_eq!(c.rows.joins(), 0, "a count reads no row's chunks");

        let found = now(c.seek(SeekKey::TableRowId(1), SeekOp::GE { eq_only: true }));
        assert_eq!(found, SeekResult::Found);
        assert_eq!(c.rows.joins(), 0, "a seek reads no row's chunks");
        let read = now(c.record_payload()).map(<[u8]>::to_vec);
        assert_eq!(read, Some(long(1).get_payload().to_vec()));
        let again = now(c.record()).map(|r| r.get_payload().to_vec());
        assert_eq!(again, Some(long(1).get_payload().to_vec()));
        assert_eq!(now(c.rowid()), Some(1));
        assert_eq!(c.rows.joins(), 1, "the sought row's chunks alone, once");

        let before = c.rows.joins();
        now(c.rewind());
        let mut seen = Vec::new();
        while c.has_record() {
            let rowid = now(c.rowid()).unwrap();
            let read = now(c.record_payload()).map(<[u8]>::to_vec);
            assert_eq!(
                read,
                Some(long(rowid).get_payload().to_vec()),
                "row {rowid}"
            );
            seen.push(rowid);
            now(c.next());
        }
        assert_eq!(seen, (1..=8).collect::<Vec<_>>());
        assert_eq!(c.rows.joins() - before, 8, "each row's chunks once");

        let found = now(c.seek(SeekKey::TableRowId(3), SeekOp::GE { eq_only: true }));
        assert_eq!(found, SeekResult::Found);
        let read = now(c.record_payload()).map(<[u8]>::to_vec);
        assert_eq!(read, Some(long(3).get_payload().to_vec()));
        now(w.insert(&BTreeKey::new_table_rowid(3, Some(&long(30)))));
        let read = now(c.record_payload()).map(<[u8]>::to_vec);
        assert_eq!(
            read,
            Some(long(30).get_payload().to_vec()),
            "the row rewritten"
        );
        assert_eq!(now(c.rowid()), Some(3));
    }

    /// AC-NS.2.4 with incremental blob I/O (AC-NS.2.1): do: on a row whose record continues in
    /// the overflow tree, read a blob range across the cell's room and one in its last chunk,
    /// write bytes within a chunk, then read the row's record. Expect: each read is the row's
    /// exact bytes there, and the record read back is the row's with those bytes written.
    #[test]
    fn ns_2_4_blob_io_reads_and_writes_a_row_whose_record_continues_in_the_overflow_tree() {
        let EightLong {
            w: _w,
            mut c,
            _engine,
        } = eight_long();
        let found = now(c.seek(SeekKey::TableRowId(4), SeekOp::GE { eq_only: true }));
        assert_eq!(found, SeekResult::Found);
        let bytes = blob(4);
        assert_eq!(now(c.blob_column_len(0)), bytes.len());
        let mut out: crate::ValueBlob = crate::alloc::TursoAllocExt::new();
        for (off, len) in [(MAX_CELL - 100, 400), (bytes.len() - 50, 50)] {
            now(c.blob_read_column(0, off, len, &mut out));
            assert_eq!(&out[..], &bytes[off..off + len], "bytes from {off}");
        }

        let at = MAX_CELL * 2 + 7;
        now(c.blob_write_column(0, at, b"xyz"));
        let mut written = bytes;
        written[at..at + 3].copy_from_slice(b"xyz");
        let read = now(c.record_payload()).map(<[u8]>::to_vec);
        assert_eq!(read, Some(record_of(&written).get_payload().to_vec()));
    }

    /// AC-NS.2.4: do: read a large overflow row, then a small overflow row, then seek onto a leaf
    /// containing only inline rows. Expect: the joined overflow buffer shrinks once a much smaller
    /// overflow row is read (<= 4x len) and releases its allocation once the cursor moves onto a
    /// leaf with no overflow cells.
    #[test]
    fn ns_2_4_joined_overflow_buffer_shrinks_and_releases_off_overflow_leaves() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let engine = crate::Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = engine.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load().clone();
        let order = KeyOrder::rowid();
        let db = Arc::new(
            Database::open(Arc::new(Simulated::new(7, 1).unwrap()), 4_000, 1, || {
                order.comparator()
            })
            .unwrap(),
        );
        let txn = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        let mut w = VersionedCursor::new(
            db.clone(),
            0,
            order.clone(),
            Access::Write(txn.clone()),
            pager.clone(),
        )
        .unwrap();
        let mut c = VersionedCursor::new(db, 0, order, Access::Write(txn), pager).unwrap();

        let huge_blob = vec![0xABu8; 64 * 1024];
        let small_overflow_blob = vec![0xCDu8; MAX_CELL + 64];
        let huge_rec = record_of(&huge_blob);
        let small_overflow_rec = record_of(&small_overflow_blob);
        let tiny_rec = record_of(b"tiny");
        now(w.insert(&BTreeKey::new_table_rowid(1, Some(&huge_rec))));
        now(w.insert(&BTreeKey::new_table_rowid(2, Some(&small_overflow_rec))));
        // Insert enough tiny rows to split onto inline-only leaves well past row 2.
        for rowid in 3..=400 {
            now(w.insert(&BTreeKey::new_table_rowid(rowid, Some(&tiny_rec))));
        }

        assert_eq!(
            now(c.seek(SeekKey::TableRowId(1), SeekOp::GE { eq_only: true })),
            SeekResult::Found
        );
        assert_eq!(
            now(c.record_payload()).map(<[u8]>::to_vec),
            Some(huge_rec.get_payload().to_vec())
        );
        assert!(c.rows.joined_capacity() >= huge_rec.get_payload().len());

        assert_eq!(
            now(c.seek(SeekKey::TableRowId(2), SeekOp::GE { eq_only: true })),
            SeekResult::Found
        );
        assert_eq!(
            now(c.record_payload()).map(<[u8]>::to_vec),
            Some(small_overflow_rec.get_payload().to_vec())
        );
        assert!(
            c.rows.joined_capacity() <= small_overflow_rec.get_payload().len() * 4,
            "joined buffer kept {} bytes after reading {}-byte overflow row",
            c.rows.joined_capacity(),
            small_overflow_rec.get_payload().len()
        );

        assert_eq!(
            now(c.seek(SeekKey::TableRowId(400), SeekOp::GE { eq_only: true })),
            SeekResult::Found
        );
        assert_eq!(
            now(c.record_payload()).map(<[u8]>::to_vec),
            Some(tiny_rec.get_payload().to_vec())
        );
        assert_eq!(
            c.rows.joined_capacity(),
            0,
            "joined buffer was not released after moving to an inline-only leaf"
        );
    }
    /// A unique integer index's `[integer, rowid]` entry, as the executor makes it.
    fn int_entry(int: i64, rowid: i64) -> ImmutableRecord {
        let regs = [
            Register::Value(Value::from_i64(int)),
            Register::Value(Value::from_i64(rowid)),
        ];
        ImmutableRecord::from_registers(&regs, regs.len()).unwrap()
    }

    /// The order of a unique index on one ascending integer column and the rowid.
    fn int_order() -> KeyOrder {
        let key = || crate::types::KeyInfo {
            sort_order: SortOrder::Asc,
            collation: CollationSeq::Binary,
            nulls_order: None,
        };
        KeyOrder::unique_int_be8(Arc::new(
            IndexInfo::new([key(), key()], true, 2, true).unwrap(),
        ))
    }

    /// The entries the unique integer index tests put, unsorted: the key domain's ends, -1, 0, 1
    /// and 7, each with its own rowid.
    const INT_ENTRIES: [(i64, i64); 6] = [
        (0, 100),
        (i64::MIN, 101),
        (i64::MAX, 102),
        (-1, 103),
        (1, 104),
        (7, 105),
    ];

    /// A unique integer index's tree holding [`INT_ENTRIES`], committed, with its pager.
    fn int_index() -> (Arc<Database>, u64, Arc<Pager>) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let engine = crate::Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = engine.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load().clone();
        let order = int_order();
        let db = Arc::new(
            Database::open(Arc::new(Simulated::new(11, 1).unwrap()), 4_000, 1, || {
                KeyOrder::rowid().comparator()
            })
            .unwrap(),
        );
        let mut d = Descender::new();
        let tree = db.make_tree(&mut d, order.comparator()).unwrap();
        db.v.mark_tree_byte_order(tree);
        let txn = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        {
            let mut w = VersionedCursor::new(
                db.clone(),
                tree,
                order,
                Access::Write(txn.clone()),
                pager.clone(),
            )
            .unwrap();
            for (int, rowid) in INT_ENTRIES {
                let entry = int_entry(int, rowid);
                now(w.insert(&BTreeKey::new_index_key(
                    ImmutableRecordRef::from_bin_record(entry.get_payload()),
                )));
            }
        }
        let txn = txn.lock().take().unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        (db, tree, pager)
    }

    /// The `[integer, rowid]` the cursor's record holds, read from the record's bytes.
    fn entry_at(c: &mut VersionedCursor) -> (i64, i64) {
        let record = now(c.record()).expect("a record");
        let values = record.get_values().unwrap();
        match values.as_slice() {
            [ValueRef::Numeric(Numeric::Integer(int)), ValueRef::Numeric(Numeric::Integer(rowid))] => {
                (*int, *rowid)
            }
            other => panic!("not [integer, rowid]: {other:?}"),
        }
    }

    /// Do: put [`INT_ENTRIES`] unsorted into a unique integer index's tree, then walk it forward
    /// and back, reading each row's record, payload and rowid, and count it. Expect: the rows in
    /// integer order from `i64::MIN` to `i64::MAX`, each record byte for byte the entry the
    /// executor put, its rowid the entry's, and six rows (W2-1, AC-NS.2.1).
    #[test]
    fn unique_int_be8_rows_walk_in_integer_order_as_the_records_put() {
        let (db, tree, pager) = int_index();
        let mut c = VersionedCursor::new(
            db.clone(),
            tree,
            int_order(),
            Access::Read(db.snapshot().unwrap()),
            pager,
        )
        .unwrap();
        let sorted = [
            (i64::MIN, 101),
            (-1, 103),
            (0, 100),
            (1, 104),
            (7, 105),
            (i64::MAX, 102),
        ];
        now(c.rewind());
        let mut forward = Vec::new();
        while c.has_record() {
            let (int, rowid) = entry_at(&mut c);
            assert_eq!(now(c.rowid()), Some(rowid), "the rowid of {int}");
            assert_eq!(
                now(c.record_payload()).unwrap(),
                int_entry(int, rowid).get_payload(),
                "the payload of {int}"
            );
            forward.push((int, rowid));
            now(c.next());
        }
        assert_eq!(forward, sorted);
        now(c.last());
        let mut back = Vec::new();
        while c.has_record() {
            back.push(entry_at(&mut c));
            now(c.prev());
        }
        back.reverse();
        assert_eq!(back, sorted);
        assert_eq!(now(c.count()), 6);
    }

    /// Do: seek [`INT_ENTRIES`]'s tree by integers, REALs on and between integers and past the
    /// 64-bit range, NULL, TEXT and BLOB, alone and with a rowid, each way, and exactly. Expect:
    /// each lands where SQLite's record comparison places the probe (NULL before every number,
    /// numbers by value, TEXT and BLOB after them, a probe equal on its values taking the seek's
    /// tie), the expectations worked by hand (W2-1, AC-NS.2.1).
    #[test]
    fn unique_int_be8_seeks_land_where_the_record_comparison_places_each_probe() {
        let (db, tree, pager) = int_index();
        let mut c = VersionedCursor::new(
            db.clone(),
            tree,
            int_order(),
            Access::Read(db.snapshot().unwrap()),
            pager,
        )
        .unwrap();
        let int = |v: i64| ValueRef::Numeric(Numeric::Integer(v));
        let real = |v: f64| ValueRef::Numeric(Numeric::Float(NonNan::new(v).unwrap()));
        let ge = SeekOp::GE { eq_only: false };
        let le = SeekOp::LE { eq_only: false };
        let two_63 = 9_223_372_036_854_775_808.0;
        let text = Value::from_text("7");
        let blob = Value::from_slice(&[7]).unwrap();
        let cases: Vec<(Vec<ValueRef<'_>>, SeekOp, Option<i64>)> = vec![
            (vec![int(2)], ge, Some(7)),
            (vec![int(1)], ge, Some(1)),
            (vec![int(1)], SeekOp::GT, Some(7)),
            (vec![int(6)], le, Some(1)),
            (vec![int(7)], le, Some(7)),
            (vec![int(7)], SeekOp::LT, Some(1)),
            (vec![int(i64::MIN)], ge, Some(i64::MIN)),
            (vec![int(i64::MIN)], SeekOp::LT, None),
            (vec![int(i64::MAX)], SeekOp::GT, None),
            (vec![int(i64::MAX)], le, Some(i64::MAX)),
            (vec![real(0.5)], ge, Some(1)),
            (vec![real(0.5)], SeekOp::GT, Some(1)),
            (vec![real(0.5)], le, Some(0)),
            (vec![real(0.5)], SeekOp::LT, Some(0)),
            (vec![real(-0.5)], ge, Some(0)),
            (vec![real(-0.5)], SeekOp::LT, Some(-1)),
            (vec![real(1.0)], ge, Some(1)),
            (vec![real(1.0)], SeekOp::GT, Some(7)),
            (vec![real(1.0)], le, Some(1)),
            (vec![real(1.0)], SeekOp::LT, Some(0)),
            (vec![real(1e300)], ge, None),
            (vec![real(1e300)], le, Some(i64::MAX)),
            (vec![real(-1e300)], SeekOp::GT, Some(i64::MIN)),
            (vec![real(-1e300)], le, None),
            (vec![real(two_63)], ge, None),
            (vec![real(two_63)], SeekOp::LT, Some(i64::MAX)),
            (vec![real(-two_63)], ge, Some(i64::MIN)),
            (vec![real(-two_63)], SeekOp::LT, None),
            (vec![ValueRef::Null], ge, Some(i64::MIN)),
            (vec![ValueRef::Null], SeekOp::GT, Some(i64::MIN)),
            (vec![ValueRef::Null], le, None),
            (vec![ValueRef::Null], SeekOp::LT, None),
            (vec![text.as_value_ref()], ge, None),
            (vec![text.as_value_ref()], le, Some(i64::MAX)),
            (vec![blob.as_value_ref()], SeekOp::GT, None),
            (vec![blob.as_value_ref()], SeekOp::LT, Some(i64::MAX)),
            (vec![int(7), int(106)], ge, Some(i64::MAX)),
            (vec![int(7), int(105)], ge, Some(7)),
            (vec![int(7), int(105)], SeekOp::GT, Some(i64::MAX)),
            (vec![int(7), int(104)], le, Some(1)),
            (vec![int(7), int(105)], le, Some(7)),
            (vec![int(7), int(105)], SeekOp::LT, Some(1)),
            (vec![int(7), int(106)], SeekOp::LT, Some(7)),
            (vec![int(7), int(104)], SeekOp::GT, Some(7)),
            (vec![int(7), int(104)], SeekOp::LT, Some(1)),
            (vec![int(7), int(106)], SeekOp::GT, Some(i64::MAX)),
            (vec![int(2), int(0)], ge, Some(7)),
            (vec![int(2), int(0)], le, Some(1)),
            (vec![int(7)], SeekOp::GE { eq_only: true }, Some(7)),
            (vec![int(7)], SeekOp::LE { eq_only: true }, Some(7)),
            (vec![int(2)], SeekOp::GE { eq_only: true }, None),
            (vec![real(7.0)], SeekOp::GE { eq_only: true }, Some(7)),
            (vec![real(7.5)], SeekOp::GE { eq_only: true }, None),
            (vec![ValueRef::Null], SeekOp::GE { eq_only: true }, None),
            (
                vec![text.as_value_ref()],
                SeekOp::GE { eq_only: true },
                None,
            ),
            (
                vec![int(7), int(105)],
                SeekOp::GE { eq_only: true },
                Some(7),
            ),
            (vec![int(7), int(104)], SeekOp::GE { eq_only: true }, None),
        ];
        for (probe, op, want) in cases {
            let got = now(c.seek_unpacked_values(&probe, op));
            let landed = (got == SeekResult::Found).then(|| entry_at(&mut c).0);
            assert_eq!(landed, want, "{probe:?} {op:?}");
        }
        // The same rows under NULLS LAST: a NULL probe sorts after every integer.
        let key = |nulls_order| crate::types::KeyInfo {
            sort_order: SortOrder::Asc,
            collation: CollationSeq::Binary,
            nulls_order,
        };
        let nulls_last = KeyOrder::unique_int_be8(Arc::new(
            IndexInfo::new([key(Some(NullsOrder::Last)), key(None)], true, 2, true).unwrap(),
        ));
        let mut c = VersionedCursor::new(
            db.clone(),
            tree,
            nulls_last,
            Access::Read(db.snapshot().unwrap()),
            c.pager.clone(),
        )
        .unwrap();
        for (op, want) in [
            (ge, None),
            (SeekOp::GT, None),
            (le, Some(i64::MAX)),
            (SeekOp::LT, Some(i64::MAX)),
        ] {
            let got = now(c.seek_unpacked_values(&[ValueRef::Null], op));
            let landed = (got == SeekResult::Found).then(|| entry_at(&mut c).0);
            assert_eq!(landed, want, "NULL {op:?} under NULLS LAST");
        }
    }

    /// Do: in a transaction on [`INT_ENTRIES`]'s tree, delete integer 1 by an exact seek, put it
    /// back with another rowid, then put an entry whose integer is TEXT and one with a third
    /// value. Expect: the delete leaves five rows and integer 1 unfound, the new entry reads
    /// back with its rowid, and both malformed entries are refused with a typed error, the tree
    /// unchanged (W2-1, AC-NS.2.1).
    #[test]
    fn unique_int_be8_writes_delete_replace_and_refuse_malformed_entries() {
        let (db, tree, pager) = int_index();
        let txn = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        let mut w = VersionedCursor::new(db, tree, int_order(), Access::Write(txn), pager).unwrap();
        let one = [ValueRef::Numeric(Numeric::Integer(1))];
        let exact = SeekOp::GE { eq_only: true };
        assert_eq!(now(w.seek_unpacked_values(&one, exact)), SeekResult::Found);
        now(w.delete());
        assert_eq!(now(w.count()), 5);
        assert_eq!(
            now(w.seek_unpacked_values(&one, exact)),
            SeekResult::NotFound
        );
        let entry = int_entry(1, 200);
        now(w.insert(&BTreeKey::new_index_key(
            ImmutableRecordRef::from_bin_record(entry.get_payload()),
        )));
        assert_eq!(now(w.seek_unpacked_values(&one, exact)), SeekResult::Found);
        assert_eq!(entry_at(&mut w), (1, 200));
        assert_eq!(now(w.rowid()), Some(200));
        let text = ImmutableRecord::from_registers(
            &[
                Register::Value(Value::from_text("1")),
                Register::Value(Value::from_i64(300)),
            ],
            2,
        )
        .unwrap();
        let three = ImmutableRecord::from_registers(
            &[
                Register::Value(Value::from_i64(2)),
                Register::Value(Value::from_i64(300)),
                Register::Value(Value::from_i64(301)),
            ],
            3,
        )
        .unwrap();
        for bad in [text, three] {
            let refused = w
                .insert(&BTreeKey::new_index_key(
                    ImmutableRecordRef::from_bin_record(bad.get_payload()),
                ))
                .map(|_| ())
                .map_err(|e| *e);
            assert!(
                matches!(refused, Err(LimboError::InternalError(_))),
                "{refused:?}"
            );
        }
        assert_eq!(now(w.count()), 6);
    }

    /// `[value, rowid]` rows committed under `rowids` in a table's tree.
    fn committed_rows(rowids: &[i64]) -> (Arc<Database>, u64, Arc<Pager>) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let engine = crate::Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = engine.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load().clone();
        let db = Arc::new(
            Database::open(Arc::new(Simulated::new(23, 1).unwrap()), 4_000, 1, || {
                KeyOrder::rowid().comparator()
            })
            .unwrap(),
        );
        let mut d = Descender::new();
        let tree = db
            .make_tree(&mut d, KeyOrder::rowid().comparator())
            .unwrap();
        let txn = Arc::new(Mutex::new(Some(db.begin().unwrap())));
        let mut w = VersionedCursor::new(
            db.clone(),
            tree,
            KeyOrder::rowid(),
            Access::Write(txn.clone()),
            pager.clone(),
        )
        .unwrap();
        for rowid in rowids {
            now(w.insert(&BTreeKey::new_table_rowid(
                *rowid,
                Some(&int_entry(*rowid, *rowid)),
            )));
        }
        drop(w);
        let txn = txn.lock().take().unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        (db, tree, pager)
    }

    /// An empty overlay over `parent` at `snap`, charged to `source`.
    fn overlay(
        source: &Arc<crate::storage::versioned::memory::Capped>,
        parent: Option<Arc<VersionedOverlay>>,
        snap: &Snapshot,
    ) -> VersionedOverlay {
        let source: Arc<dyn crate::storage::versioned::memory::Source> = source.clone();
        let header = crate::storage::versioned::txn_arena::HeaderMetadata::default();
        VersionedOverlay::new(source, parent, snap.start, 0, header, 8)
    }

    /// The next number under `bound` of a seeded run (Marsaglia's xorshift64).
    fn next_under(seed: &mut u64, bound: i64) -> i64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        (*seed % bound as u64) as i64
    }

    /// The row the cursor is on, as `(rowid, value)` read from its record.
    fn row_at(c: &mut VersionedCursor) -> Option<(i64, i64)> {
        let rowid = now(c.rowid())?;
        let record = now(c.record()).expect("a row without its record");
        match record.get_values().unwrap().as_slice() {
            [ValueRef::Numeric(Numeric::Integer(value)), _] => Some((rowid, *value)),
            other => panic!("not [value, rowid]: {other:?}"),
        }
    }

    /// Do: commit 1,500 rows; stage over them a chain of three overlays, each putting rows again,
    /// putting new ones and removing others, a run of 300 rowids among them; then, as a `BTreeMap`
    /// does beside it, seek a speculative cursor by every comparison and to both ends, walk it on
    /// and back, and change rows under it, for eight seeds. Expect: the map's row at every step, its
    /// count at the end, and every byte the chain and its cursor were charged given back (W12B-1,
    /// `AC-NS.2.1`).
    #[test]
    fn a_speculative_cursor_walks_its_chain_over_the_committed_rows_as_one_table() {
        use std::collections::BTreeMap;
        use std::ops::Bound::{Excluded, Unbounded};
        let rows: Vec<i64> = (0..1_500).map(|i| i * 2).collect();
        let mut past_an_empty_leaf = 0;
        for seed in 1..=8u64 {
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let (db, tree, pager) = committed_rows(&rows);
            let snap = db.snapshot().unwrap();
            let source = Arc::new(crate::storage::versioned::memory::Capped::new(1 << 30));
            let mut model: BTreeMap<i64, i64> = rows.iter().map(|r| (*r, *r)).collect();
            let mut parent = None;
            let mut top = None;
            for layer in 0..3 {
                let mut ov = overlay(&source, parent.take(), &snap);
                for i in 0..200 {
                    let rowid = next_under(&mut rng, 3_040) - 20;
                    let key = rowid_key(rowid).to_vec();
                    if next_under(&mut rng, 3) == 0 {
                        ov.remove(tree, key).unwrap();
                        model.remove(&rowid);
                    } else {
                        let value = (layer + 1) * 10_000 + i;
                        let record = int_entry(value, rowid).get_payload().to_vec();
                        ov.put(tree, key, record).unwrap();
                        model.insert(rowid, value);
                    }
                }
                // The last layer's run ends at the greatest committed rowid, so `last` steps back
                // over leaves with no row left.
                let from = if layer == 2 {
                    2_700
                } else {
                    next_under(&mut rng, 2_700)
                };
                for rowid in from..from + 300 {
                    ov.remove(tree, rowid_key(rowid).to_vec()).unwrap();
                    model.remove(&rowid);
                }
                if layer == 2 {
                    top = Some(ov);
                } else {
                    parent = Some(ov.into_resolved_commit().overlay);
                }
            }
            let shared = Arc::new(Mutex::new(top));
            let mut c = VersionedCursor::new(
                db.clone(),
                tree,
                KeyOrder::rowid(),
                Access::Speculative {
                    snap,
                    overlay: shared.clone(),
                },
                pager,
            )
            .unwrap();
            for round in 0..250i64 {
                let probe = next_under(&mut rng, 3_060) - 30;
                let seek = next_under(&mut rng, 7);
                let mut want = match seek {
                    0 => model.range(probe..).next(),
                    1 => model.range((Excluded(probe), Unbounded)).next(),
                    2 => model.range(..=probe).next_back(),
                    3 => model.range(..probe).next_back(),
                    4 => model.get_key_value(&probe),
                    5 => model.iter().next(),
                    _ => model.iter().next_back(),
                }
                .map(|(k, v)| (*k, *v));
                let key = SeekKey::TableRowId(probe);
                match seek {
                    0 => drop(c.seek(key, SeekOp::GE { eq_only: false }).unwrap()),
                    1 => drop(c.seek(key, SeekOp::GT).unwrap()),
                    2 => drop(c.seek(key, SeekOp::LE { eq_only: false }).unwrap()),
                    3 => drop(c.seek(key, SeekOp::LT).unwrap()),
                    4 => drop(c.seek(key, SeekOp::GE { eq_only: true }).unwrap()),
                    5 => now(c.rewind()),
                    _ => now(c.last()),
                }
                assert_eq!(
                    row_at(&mut c),
                    want,
                    "seed {seed} round {round} seek {seek} {probe}"
                );
                let mut forward = next_under(&mut rng, 2) == 0;
                for step in 0..next_under(&mut rng, 120) {
                    let Some((here, _)) = want else { break };
                    match next_under(&mut rng, 24) {
                        0 => {
                            now(c.delete());
                            model.remove(&here);
                        }
                        1 => {
                            let value = 90_000 + round;
                            let entry = int_entry(value, here);
                            now(c.insert(&BTreeKey::new_table_rowid(here, Some(&entry))));
                            model.insert(here, value);
                        }
                        2 => forward = !forward,
                        _ => {}
                    }
                    let next = if forward {
                        now(c.next());
                        model.range((Excluded(here), Unbounded)).next()
                    } else {
                        now(c.prev());
                        model.range(..here).next_back()
                    };
                    want = next.map(|(k, v)| (*k, *v));
                    if want.is_some_and(|(there, _)| (there - here).abs() > 250) {
                        past_an_empty_leaf += 1;
                    }
                    assert_eq!(
                        row_at(&mut c),
                        want,
                        "seed {seed} round {round} step {step} from {here}, forward {forward}"
                    );
                }
            }
            assert_eq!(now(c.count()), model.len(), "seed {seed}");
            drop(c);
            shared.lock().take();
            assert_eq!(source.held(), 0, "seed {seed}: bytes still charged");
        }
        assert!(past_an_empty_leaf > 0, "no walk crossed a leaf left empty");
    }

    /// Do: over 600 committed rows, and over a tree the chain itself made and filled with 600, take
    /// the span a speculative cursor keeps for a seek each way, a step each way, the last row and a
    /// seek past the ends. Expect: from the row or key it started at to the row it stopped on, and
    /// to the tree's end where it found none, so a commit that puts or changes a row there is
    /// refused and none elsewhere is (W12B-1, `AC-NS.2.1`, T-G8.4.1).
    #[test]
    fn a_speculative_cursor_keeps_exactly_the_spans_it_reads() {
        let rows: Vec<i64> = (0..600).map(|i| i * 10).collect();
        let (db, live, pager) = committed_rows(&rows);
        let snap = db.snapshot().unwrap();
        let source = Arc::new(crate::storage::versioned::memory::Capped::new(1 << 30));
        for made in [false, true] {
            let mut ov = overlay(&source, None, &snap);
            let tree = if made {
                let tree = ov.make_tree(true, u64::MAX).unwrap();
                for rowid in &rows {
                    let record = int_entry(*rowid, *rowid).get_payload().to_vec();
                    ov.put(tree, rowid_key(*rowid).to_vec(), record).unwrap();
                }
                tree
            } else {
                live
            };
            // The greatest row goes, so the last is one the chain leaves.
            ov.remove(tree, rowid_key(5_990).to_vec()).unwrap();
            let shared = Arc::new(Mutex::new(Some(ov)));
            let mut c = VersionedCursor::new(
                db.clone(),
                tree,
                KeyOrder::rowid(),
                Access::Speculative {
                    snap,
                    overlay: shared.clone(),
                },
                pager.clone(),
            )
            .unwrap();
            let seek = |c: &mut VersionedCursor, rowid: i64, op: SeekOp| {
                drop(c.seek(SeekKey::TableRowId(rowid), op).unwrap());
            };
            seek(&mut c, 1_005, SeekOp::GE { eq_only: false });
            now(c.next());
            seek(&mut c, 1_005, SeekOp::LE { eq_only: false });
            now(c.prev());
            seek(&mut c, 5_980, SeekOp::GT);
            seek(&mut c, 0, SeekOp::LT);
            now(c.last());
            assert_eq!(
                c.next_rowid_after(None).unwrap(),
                Some((5_981, Some(5_980)))
            );
            assert_eq!(c.largest_rowid().unwrap(), Some(5_980));
            seek(&mut c, 2_000, SeekOp::GE { eq_only: true });
            drop(c);
            let read = shared
                .lock()
                .take()
                .unwrap()
                .into_resolved_commit()
                .read_set;
            let rowid = |key: &Vec<u8>| key_rowid(key).unwrap();
            let spans: Vec<(Option<i64>, Option<i64>)> = read
                .read_ranges
                .iter()
                .map(|r| (r.start.as_ref().map(rowid), r.end.as_ref().map(rowid)))
                .collect();
            assert_eq!(
                spans,
                [
                    (Some(1_005), Some(1_010)),
                    (Some(1_010), Some(1_020)),
                    (Some(1_000), Some(1_005)),
                    (Some(990), Some(1_000)),
                    (Some(5_980), None),
                    (None, Some(0)),
                    (Some(5_980), None),
                    (Some(5_980), None),
                ],
                "made {made}"
            );
            assert_eq!(read.read_keys, [(tree, rowid_key(2_000).to_vec())]);
        }
    }

    /// Do: drop in an overlay a tree of 600 committed rows and read it with a speculative cursor;
    /// beside it, read one the chain made and left empty. Expect: no row any way, a first rowid of
    /// 1, and the whole tree kept as read (W12B-1, `AC-NS.2.1`).
    #[test]
    fn a_speculative_cursor_reads_no_row_of_a_tree_its_chain_dropped_or_left_empty() {
        let rows: Vec<i64> = (1..=600).collect();
        let (db, live, pager) = committed_rows(&rows);
        let snap = db.snapshot().unwrap();
        let source = Arc::new(crate::storage::versioned::memory::Capped::new(1 << 30));
        for dropped in [false, true] {
            let mut ov = overlay(&source, None, &snap);
            let tree = if dropped {
                ov.put(live, rowid_key(9).to_vec(), vec![1]).unwrap();
                ov.drop_tree(live).unwrap();
                live
            } else {
                ov.make_tree(true, u64::MAX).unwrap()
            };
            let shared = Arc::new(Mutex::new(Some(ov)));
            let mut c = VersionedCursor::new(
                db.clone(),
                tree,
                KeyOrder::rowid(),
                Access::Speculative {
                    snap,
                    overlay: shared.clone(),
                },
                pager.clone(),
            )
            .unwrap();
            now(c.rewind());
            assert_eq!(now(c.rowid()), None);
            now(c.last());
            assert_eq!(now(c.rowid()), None);
            assert_eq!(now(c.count()), 0);
            assert_eq!(c.next_rowid_after(None).unwrap(), Some((1, None)));
            drop(c);
            let read = shared
                .lock()
                .take()
                .unwrap()
                .into_resolved_commit()
                .read_set;
            assert!(read
                .read_ranges
                .iter()
                .all(|r| r.tree == tree && r.start.is_none() && r.end.is_none()));
        }
    }
}
