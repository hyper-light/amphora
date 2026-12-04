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
//! columns) replaces it by removal and insertion, so each snapshot sees the record it saw.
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
//! cursor puts it back after copying a leaf, its latch released. What waits for the catalog
//! (step 2): dropping a tree, and a comparison per tree in one database.

use super::blink::{Comparator, Descender, Leaf};
use super::durable::Database;
use super::durable::RowLock;
use super::overflow;
use super::version::{LeafSlice, Snapshot, Txn, VTree};
use crate::error::LimboError;
#[cfg(any(test, injected_yields))]
use crate::mvcc::cursor::CursorYieldPoint;
use crate::numeric::Numeric;
use crate::storage::btree::{BTreeKey, CursorTrait};
use crate::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use crate::sync::{Arc, Mutex, Weak};
use crate::types::{
    compare_immutable_iter, find_compare, get_tie_breaker_from_seek_op, AsValueRef, IOResult,
    IOResultOr, ImmutableRecord, ImmutableRecordRef, IndexInfo, RecordCompare, SeekKey, SeekOp,
    SeekResult, Value, ValueRef,
};
use crate::vdbe::Register;
use crate::{Connection, Pager, Result};
use std::cmp::Ordering;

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

/// How a tree's keys are ordered: by rowid, or by an index's columns and then the record's bytes.
/// Its [`KeyOrder::comparator`] orders the tree itself, which can't return an error: a record it
/// can't read is ordered by its bytes and marked, and the cursor's write that met it is refused
/// (`Corrupt`), as SQLite's record comparison notes a corrupt record in the key it compares.
#[derive(Clone)]
pub struct KeyOrder {
    index: Option<Arc<IndexInfo>>,
    unreadable: Arc<AtomicBool>,
}

impl KeyOrder {
    /// A table's: keys are [`rowid_key`]s.
    pub fn rowid() -> Self {
        Self {
            index: None,
            unreadable: Arc::new(AtomicBool::new(false)),
        }
    }

    /// An index's, or a WITHOUT ROWID table's: keys are records.
    pub fn index(info: Arc<IndexInfo>) -> Self {
        Self {
            index: Some(info),
            unreadable: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The order of two keys of the tree.
    fn order(&self, a: &[u8], b: &[u8]) -> Result<Ordering> {
        let Some(info) = &self.index else {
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
        let order = self.clone();
        Box::new(move |a: &[u8], b: &[u8]| order.compare(a, b))
    }

    /// [`KeyOrder::order`], a record it can't read ordered by its bytes and marked.
    pub fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        match self.order(a, b) {
            Ok(o) => o,
            Err(_) => {
                self.unreadable.store(true, AtomicOrdering::Release);
                a.cmp(b)
            }
        }
    }

    /// Refuses once the tree's comparison has met a record it can't read.
    fn check(&self) -> Result<()> {
        if self.unreadable.load(AtomicOrdering::Acquire) {
            return Err(corrupt("a key in the tree isn't a readable record"));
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
                let info = self
                    .index
                    .as_deref()
                    .ok_or_else(|| corrupt("a record's seek on a table's tree"))?;
                compare.compare_payload(key, values.iter(), info, *tie)? == Ordering::Less
            }
        })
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

/// The rows of one leaf a cursor copied, as its snapshot sees them, in key order.
#[derive(Default)]
struct Rows {
    /// Amphora (QT.7 on the versioned storage): this copy among every copy the process made, so
    /// a column batch decoded from it is known for it alone (`vdbe/leaf_batch.rs`).
    copy: u64,
    leaf: u64,
    version: u64,
    low: Option<Vec<u8>>,
    high: Option<Vec<u8>>,
    right: Option<u64>,
    /// Whether the copy runs to the leaf's last cell: not when copied going back from a point
    /// inside it.
    end: bool,
    /// The nearest key the leaf holds on the point's other side (going forward, the cell just
    /// before it, else the leaf's lower bound; going back, the cell at it, else its upper bound;
    /// none: past every key that way): where a read from a probe is kept from, or to.
    edge: Option<Vec<u8>>,
    bytes: Vec<u8>,
    /// Each row's start in `bytes`, its key's length and its value's length.
    at: Vec<(usize, usize, usize)>,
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
    fn len(&self) -> usize {
        self.at.len()
    }

    fn is_empty(&self) -> bool {
        self.at.is_empty()
    }

    fn row(&self, i: usize) -> Result<(&[u8], &[u8])> {
        let &(start, key, value) = self
            .at
            .get(i)
            .ok_or_else(|| corrupt("a row past the leaf's copy"))?;
        let mid = start.checked_add(key).ok_or(LimboError::IntegerOverflow)?;
        let end = mid.checked_add(value).ok_or(LimboError::IntegerOverflow)?;
        let k = self
            .bytes
            .get(start..mid)
            .ok_or_else(|| corrupt("a key past the copy"))?;
        let v = self
            .bytes
            .get(mid..end)
            .ok_or_else(|| corrupt("a value past the copy"))?;
        Ok((k, v))
    }

    fn key(&self, i: usize) -> Result<&[u8]> {
        self.row(i).map(|(k, _)| k)
    }

    /// Puts back the chunks of the copied rows that continue in the overflow tree (`AC-NS.2.4`), as
    /// `snap` sees them: after the copy, with the leaf's latch released.
    fn join_chunks(
        &mut self,
        db: &Database,
        d: &mut Descender,
        snap: &Snapshot,
        tree: u64,
    ) -> Result<()> {
        let mut long = false;
        for i in 0..self.len() {
            let (k, v) = self.row(i)?;
            long |= overflow::continues(k, v);
        }
        if !long {
            return Ok(());
        }
        let mut bytes = Vec::with_capacity(self.bytes.len());
        let mut at = Vec::with_capacity(self.at.len());
        for i in 0..self.len() {
            let (k, v) = self.row(i)?;
            let start = bytes.len();
            bytes.extend_from_slice(k);
            let mut value = v.to_vec();
            db.join(d, snap, tree, k, &mut value)?;
            bytes.extend_from_slice(&value);
            at.push((start, k.len(), value.len()));
        }
        self.bytes = bytes;
        self.at = at;
        Ok(())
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
        self.copy = COPIES.fetch_add(1, AtomicOrdering::Relaxed);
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
                at.push((bytes.len(), key.len(), value.len()));
                bytes.extend_from_slice(key);
                bytes.extend_from_slice(value);
                Ok(true)
            })?;
        Ok(())
    }
}

/// A transaction the cursors of one connection write in: `None` once it has ended (committed or
/// rolled back while a cursor still held it), which a cursor's write is refused for.
pub type SharedTxn = Arc<Mutex<Option<Txn>>>;

/// What a cursor may do: read as a snapshot sees the tree, or also write in a transaction (whose
/// snapshot it reads as).
pub enum Access {
    Read(Snapshot),
    Write(SharedTxn),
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
    Put(Vec<u8>),
    /// Where the row under this key was, removed by the cursor: the next row is the first after
    /// it, the previous the last before it (SQLite's cursor after a delete).
    Gap(Vec<u8>),
}

/// The executor's cursor on one tree of a versioned database.
pub struct VersionedCursor {
    db: Arc<Database>,
    tree: u64,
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
    /// Amphora (G7 step 2, `AC-NS.2.7`): the connection whose statement steps this cursor. A walk
    /// over many leaves (a count, a clear, a skip past rows the snapshot can't see) asks it at
    /// each leaf whether the statement was interrupted, so it stops there, not at the tree's end.
    conn: Weak<Connection>,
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

/// The leaf copies the process has made: each copy's number (`Rows::copy`).
static COPIES: AtomicU64 = AtomicU64::new(1);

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

    /// Row `i`'s record, whole (its overflow chunks were joined as the leaf was copied).
    pub(crate) fn payload(&self, i: usize) -> Option<&[u8]> {
        self.rows.row(i).ok().map(|(_, value)| value)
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
    /// A cursor on tree `tree` of `db`, whose keys `order` orders (the order its comparison was
    /// opened with).
    pub fn new(
        db: Arc<Database>,
        tree: u64,
        order: KeyOrder,
        access: Access,
        pager: Arc<Pager>,
    ) -> Result<Self> {
        db.v.with_tree(tree, |_| Ok(()))?;
        let root_page = i64::try_from(tree).map_err(|_| LimboError::IntegerOverflow)?;
        let (snap, txn) = match access {
            Access::Read(snap) => (snap, None),
            Access::Write(txn) => {
                let snap = txn.lock().as_ref().ok_or_else(ended)?.snapshot();
                (snap, Some(txn))
            }
        };
        Ok(Self {
            db,
            tree,
            root_page,
            order,
            snap,
            txn,
            pager,
            d: Descender::new(),
            rows: Rows::default(),
            at: At::Nowhere,
            null_flag: false,
            record: None,
            moved: None,
            blob: None,
            blob_expired: false,
            conn: Weak::new(),
            #[cfg(any(test, injected_yields))]
            yield_instance: 0,
        })
    }

    /// The copy of the table leaf the cursor stands on (QT.7 on the versioned storage): none on
    /// an index, a blob handle's row, a null row, a row the cursor put or removed since the copy,
    /// or a copy no longer the leaf's rows (the row is then read again, row-at-a-time).
    pub(crate) fn table_leaf_under_cursor(&self) -> Option<LeafUnderCursor<'_>> {
        if self.null_flag
            || self.order.index.is_some()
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

    /// Whether the copy is still the leaf's rows.
    fn fresh(&self) -> Result<bool> {
        Ok(self.db.v.pool.version(self.rows.leaf)? == self.rows.version)
    }

    /// Places the cursor on the first row after `point`, reading from leaf `from` (with its lower
    /// bound) if given, else from the root; on no row if there is none. Whether it found one.
    fn first_after(
        &mut self,
        point: &Point<'_>,
        from: Option<(u64, Option<Vec<u8>>)>,
    ) -> Result<bool> {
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
        let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
        let pool = &db.v.pool;
        let mut from_key: Option<Vec<u8>> = None;
        let found = db.v.with_tree(*tree, |vt| {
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
                if leaves == 0 {
                    from_key = match point {
                        Point::First => None,
                        Point::Below(k) | Point::Above(k) => Some(k.to_vec()),
                        Point::Last | Point::Probe { .. } => rows.edge.clone(),
                    };
                }
                rows.join_chunks(db, d, snap, *tree)?;
                if !rows.is_empty() {
                    *at = At::Row(0);
                    return Ok(Some(rows.key(0)?.to_vec()));
                }
                // Every row of the leaves right of this one is past the point, which is below this
                // leaf's upper bound.
                let Some(right) = rows.right else {
                    *at = At::Nowhere;
                    return Ok(None);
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
        self.note(from_key.as_deref(), found.as_deref())?;
        Ok(found.is_some())
    }

    /// Places the cursor on the last row before `point`; on no row if there is none. Whether it
    /// found one.
    fn last_before(&mut self, point: &Point<'_>) -> Result<bool> {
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
        let (db, order, snap): (&Database, &KeyOrder, &Snapshot) = (db, order, snap);
        let pool = &db.v.pool;
        let mut to_key: Option<Vec<u8>> = None;
        let found = db.v.with_tree(*tree, |vt| {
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
                    rows.join_chunks(db, d, snap, *tree)?;
                }
                if leaves == 0 {
                    to_key = match point {
                        Point::Last => None,
                        Point::Below(k) | Point::Above(k) => Some(k.to_vec()),
                        Point::First | Point::Probe { .. } => rows.edge.clone(),
                    };
                }
                if let Some(last) = rows.len().checked_sub(1) {
                    *at = At::Row(last);
                    return Ok(Some(rows.key(last)?.to_vec()));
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
        self.note(found.as_deref(), to_key.as_deref())?;
        Ok(found.is_some())
    }

    /// The largest rowid of the table's rows, read as a reading cursor reads it: the transaction keeps
    /// no read of it, so no insert past it refuses its commit (`Dialect::next_rowid`).
    pub(crate) fn largest_rowid(&mut self) -> Result<Option<i64>> {
        let txn = self.txn.take();
        let rowid = match self.last_before(&Point::Last) {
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

    /// Keeps, for the transaction's commit's validation, that the cursor read the keys from
    /// `from` to `to` (none: from the least, to the greatest): `Versioned::keep_read`. A reading
    /// cursor keeps none (a snapshot never validates), nor one whose transaction has ended.
    fn note(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> Result<()> {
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
        let key = match std::mem::replace(&mut self.at, At::Nowhere) {
            At::Row(i) => {
                if self.fresh()? {
                    self.at = At::Row(i);
                    return Ok(());
                }
                self.rows.key(i)?.to_vec()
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

    /// The key and value of the row the cursor is on, its copy current.
    fn current(&mut self) -> Result<Option<(&[u8], &[u8])>> {
        self.settle()?;
        match self.at {
            At::Row(i) => self.rows.row(i).map(Some),
            _ => Ok(None),
        }
    }

    fn step_next(&mut self) -> Result<()> {
        self.leave();
        let key = match std::mem::replace(&mut self.at, At::Nowhere) {
            At::Nowhere => return Ok(()),
            At::Row(i) => {
                if self.fresh()? {
                    let next = i.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    if next < self.rows.len() {
                        self.note(Some(self.rows.key(i)?), Some(self.rows.key(next)?))?;
                        self.at = At::Row(next);
                        return Ok(());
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
                self.rows.key(i)?.to_vec()
            }
            At::Put(key) | At::Gap(key) => key,
        };
        self.first_after(&Point::Above(&key), None).map(|_| ())
    }

    fn step_prev(&mut self) -> Result<()> {
        self.leave();
        let key = match std::mem::replace(&mut self.at, At::Nowhere) {
            At::Nowhere => return Ok(()),
            At::Row(i) => {
                if self.fresh()? {
                    if let Some(prev) = i.checked_sub(1) {
                        self.note(Some(self.rows.key(prev)?), Some(self.rows.key(i)?))?;
                        self.at = At::Row(prev);
                        return Ok(());
                    }
                }
                self.rows.key(i)?.to_vec()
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
            (Some(_), At::Put(key)) => Some(key),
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

    fn seek_rowid(&mut self, rowid: i64, op: SeekOp) -> Result<SeekResult> {
        if self.order.index.is_some() {
            return Err(corrupt("a rowid's seek on an index's tree"));
        }
        let key = rowid_key(rowid);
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

    fn seek_values(&mut self, values: &[ValueRef<'_>], op: SeekOp) -> Result<SeekResult> {
        let info = self
            .order
            .index
            .clone()
            .ok_or_else(|| corrupt("a record's seek on a table's tree"))?;
        let compare = find_compare(values.iter().peekable(), &info);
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

    /// The transaction the cursor writes in: refused (`ReadOnly`) for a reading cursor.
    fn txn(&self) -> Result<SharedTxn> {
        self.txn.clone().ok_or(LimboError::ReadOnly)
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let txn = self.txn()?;
        let mut txn = txn.lock();
        let txn = txn.as_mut().ok_or_else(ended)?;
        self.db.put(&mut self.d, txn, self.tree, key, value)?;
        self.order.check()
    }

    fn remove(&mut self, key: &[u8]) -> Result<()> {
        let txn = self.txn()?;
        let mut txn = txn.lock();
        let txn = txn.as_mut().ok_or_else(ended)?;
        self.db.remove(&mut self.d, txn, self.tree, key)?;
        self.order.check()
    }

    /// The transaction takes the row the cursor is on before its statement changes it, and the
    /// cursor's columns are then its newest version's ([`super::version::VTree::lock`]).
    pub(crate) fn lock_row(&mut self) -> Result<RowLocked> {
        let Some((key, _)) = self.current()? else {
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
                self.at = At::Put(key);
                self.moved = Some(value);
                RowLocked::Moved
            }
        })
    }

    /// The cursor reads from here on what its transaction's changes are made against
    /// ([`super::version::Txn::newest`]): an index's, whose entry for a row its statement follows
    /// to a later version is that version's.
    pub(crate) fn read_newest(&mut self) -> Result<()> {
        let shared = self.txn()?;
        let newest = shared.lock().as_ref().ok_or_else(ended)?.newest();
        self.leave();
        self.at = At::Nowhere;
        self.snap = newest;
        Ok(())
    }

    fn insert_key(&mut self, key: &BTreeKey<'_>) -> Result<()> {
        self.leave();
        let (k, value): (Vec<u8>, &[u8]) = match (key, self.order.index.clone()) {
            (BTreeKey::TableRowId((rowid, record)), None) => {
                let record = record.ok_or_else(|| {
                    LimboError::InternalError("a table's row inserted without its record".into())
                })?;
                (rowid_key(*rowid).to_vec(), record.get_payload())
            }
            (BTreeKey::IndexKey(record), Some(info)) => {
                let new = record.get_payload();
                // A record equal on the index's columns to the one the cursor is on (where the
                // executor's seek placed it) replaces it: by removal first if its bytes differ,
                // as the tree orders such records apart (the module's note).
                let old = match self.current()? {
                    Some((old, _)) if old != new && KeyOrder::same_columns(&info, old, new)? => {
                        Some(old.to_vec())
                    }
                    _ => None,
                };
                if let Some(old) = old {
                    self.remove(&old)?;
                }
                (new.to_vec(), &[])
            }
            _ => {
                return Err(LimboError::InternalError(
                    "a key of the other kind of tree inserted".into(),
                ))
            }
        };
        self.put(&k, value)?;
        self.at = At::Put(k);
        Ok(())
    }

    fn delete_row(&mut self) -> Result<()> {
        let key = match self.moved_key() {
            Some(key) => Some(key.to_vec()),
            None => self.current()?.map(|(key, _)| key.to_vec()),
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

    /// The rows the snapshot sees, a leaf's copy at a time.
    fn count_rows(&mut self) -> Result<usize> {
        // A count reads every row and every gap: the whole tree, kept once.
        self.note(None, None)?;
        let mut n = 0usize;
        let mut found = self.first_after(&Point::First, None)?;
        while found {
            stop_if_interrupted(&self.conn)?;
            n = n
                .checked_add(self.rows.len())
                .ok_or(LimboError::IntegerOverflow)?;
            let last = self
                .rows
                .len()
                .checked_sub(1)
                .ok_or(LimboError::IntegerOverflow)?;
            let key = self.rows.key(last)?.to_vec();
            found = match self.rows.right {
                Some(right) => {
                    let low = self.rows.high.take();
                    self.first_after(&Point::Above(&key), Some((right, low)))?
                }
                None => false,
            };
        }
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
        let mut found = self.first_after(&Point::First, None)?;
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
            found = self.first_after(&Point::Above(last), None)?;
        }
        self.at = At::Nowhere;
        Ok(n)
    }

    fn rowid_now(&mut self) -> Result<Option<i64>> {
        if self.null_flag {
            return Ok(None);
        }
        let is_index = self.order.index.is_some();
        if let Some(key) = self.moved_key() {
            return key_rowid(key).map(Some);
        }
        let Some((key, _)) = self.current()? else {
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
        if self.moved.is_some() {
            return Ok(self.moved.as_deref());
        }
        let is_index = self.order.index.is_some();
        Ok(self
            .current()?
            .map(|(key, value)| if is_index { key } else { value }))
    }

    /// The record of the row a blob handle stands on (G7 step 2, `AC-NS.2.1`): pinned at the
    /// handle's first access, and refused for good (`BlobHandleExpired`) once the row is gone or
    /// its record differs from what the handle last saw, so a write to the row by another cursor
    /// expires the handle while writes to other rows leave it. Only a table's rows.
    fn blob_row(&mut self) -> Result<&mut BlobPin> {
        if self.order.index.is_some() {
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
                let snap = self.db.snapshot()?;
                let now = self.db.get(&mut self.d, &snap, self.tree, &pin.key);
                self.db.close_snapshot(snap);
                if now?.as_deref() == Some(pin.value.as_slice()) {
                    return self
                        .blob
                        .as_mut()
                        .ok_or_else(|| corrupt("a blob row unpinned"));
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
                At::Row(i) => Some(self.rows.row(i)?),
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
        self.put(&key, &value)?;
        self.at = At::Put(key);
        Ok(())
    }

    fn record_now(&mut self) -> Result<Option<&ImmutableRecord>> {
        if self.null_flag {
            return Ok(None);
        }
        let current = self.record.as_ref().is_some_and(|r| !r.is_invalidated());
        if !current {
            let is_index = self.order.index.is_some();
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
        self.order.index.as_ref()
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

    fn invalidate_record(&mut self) {
        self.record_stale();
    }

    fn has_rowid(&self) -> bool {
        self.order.index.as_ref().is_none_or(|info| info.has_rowid)
    }

    fn get_pager(&self) -> Arc<Pager> {
        self.pager.clone()
    }

    fn get_skip_advance(&self) -> bool {
        // A move after a delete starts from the removed row's key (`At::Gap`): nothing to skip.
        false
    }
}
