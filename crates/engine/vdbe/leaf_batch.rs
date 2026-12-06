//! Amphora (query speed step 7, QT.7; G5 step 2): a table scan that decodes each leaf once into
//! column batches.
//!
//! When the connection's switch is on (`Connection::set_vectorized_scans`), a read-only program's
//! scanned table cursors (opened, rewound and stepped, never sought) read their columns from a
//! batch: the cells of the leaf under the cursor, from the cell it stands on onward (backward
//! for a descending scan), decoded together, each record header parsed once, into one vector per
//! column the program reads. Every `Column` on the cursor's rows then copies its value out of
//! the batch, so the filters and aggregates after it consume the leaf batch by batch, through
//! the VDBE's one evaluator of each expression (CLAUDE.md §13: no second copy of SQL's
//! semantics). The record format is unchanged.
//!
//! The batch size is derived where the scan runs, never picked: a batch holds as many rows as fit
//! in the smaller of the core's measured second-level data cache (Boncz et al., MonetDB/X100,
//! CIDR 2005: vectors that stay in cache; Kersten et al., VLDB 2018: the vector working set must
//! fit the cache) and the statement's memory budget shared among its batched cursors, each row
//! charged its own measured size (its record's bytes on the page, an upper bound of its decoded
//! text and blob bytes, plus one value slot per column read). Its stated fallback: a row the
//! budget can't hold, or whose record spills to overflow pages, is read row-at-a-time as before;
//! a platform whose cache size can't be read (`BatchRefusal::CacheSizeUnknown`) scans
//! row-at-a-time.
//!
//! On the versioned storage (G7 step 2) the same batches are decoded from the copy of the leaf
//! the cursor stands on (`VersionedCursor::table_leaf_under_cursor`), under the same switch: off,
//! its scans read row-at-a-time, the control the batched scans are checked against.
//!
//! COUNT(*) over a whole table is answered from the leaves' cell counts without decoding a row,
//! by the `Count` instruction (`translate/select.rs`, `BTreeCursor::count`), switch on or off.

use crate::alloc::TryClone;
use crate::error::LimboError;
use crate::storage::btree::{BTreeCursor, TableLeafUnderCursor};
use crate::storage::versioned::cursor::{LeafUnderCursor, VersionedCursor};
use crate::vdbe::builder::{CursorKey, CursorType};
use crate::vdbe::insn::Insn;
use crate::vdbe::row_header::RowHeader;
use crate::vdbe::Register;
use crate::{Result, Value};

/// The scanned table cursors of a program and the columns it reads from each, found once when
/// the program is built.
#[derive(Debug, Clone, Default)]
pub struct BatchPlan {
    /// By cursor id: the columns the program reads from it, ascending, or None when it isn't a
    /// scanned table cursor.
    columns: Vec<Option<Box<[usize]>>>,
    /// How many cursors share the statement's memory budget.
    batched_cursors: usize,
    /// The scan loops whose bodies run over a whole batch, by their Next's address
    /// (`leaf_batch/fused.rs`), ascending.
    fused: Vec<fused::FusedLoop>,
}

impl BatchPlan {
    /// The plan for a read-only program, or None when no cursor qualifies. A table cursor
    /// qualifies when the program rewinds it (or moves it to its last row) and never seeks it:
    /// a scan walks a leaf's cells in order, where a probe would decode a batch to read one row.
    pub fn for_program(
        insns: &[(Insn, usize)],
        cursor_ref: &[(Option<CursorKey>, CursorType)],
    ) -> Option<Self> {
        #[derive(Clone, Copy, PartialEq)]
        enum Use {
            Unseen,
            Scanned,
            Sought,
        }
        let mut uses = Vec::new();
        uses.try_reserve_exact(cursor_ref.len()).ok()?;
        uses.resize(cursor_ref.len(), Use::Unseen);
        let mut columns: Vec<Vec<usize>> = Vec::new();
        columns.try_reserve_exact(cursor_ref.len()).ok()?;
        columns.resize_with(cursor_ref.len(), Vec::new);
        for (insn, _) in insns {
            let (cursor, seen) = match insn {
                Insn::Rewind { cursor_id, .. } | Insn::Last { cursor_id, .. } => {
                    (*cursor_id, Use::Scanned)
                }
                Insn::SeekRowid { cursor_id, .. }
                | Insn::SeekEnd { cursor_id }
                | Insn::SeekGE { cursor_id, .. }
                | Insn::SeekGT { cursor_id, .. }
                | Insn::SeekLE { cursor_id, .. }
                | Insn::SeekLT { cursor_id, .. }
                | Insn::NotExists {
                    cursor: cursor_id, ..
                }
                | Insn::DeferredSeek {
                    table_cursor_id: cursor_id,
                    ..
                } => (*cursor_id, Use::Sought),
                Insn::Column {
                    cursor_id, column, ..
                } => {
                    if let Some(read) = columns.get_mut(*cursor_id) {
                        read.try_reserve(1).ok()?;
                        read.push(*column);
                    }
                    continue;
                }
                Insn::ColumnRange {
                    cursor_id,
                    start_column,
                    defaults,
                    ..
                } => {
                    if let Some(read) = columns.get_mut(*cursor_id) {
                        read.try_reserve(defaults.len()).ok()?;
                        for offset in 0..defaults.len() {
                            read.push(start_column.checked_add(offset)?);
                        }
                    }
                    continue;
                }
                _ => continue,
            };
            if let Some(used) = uses.get_mut(cursor) {
                if *used != Use::Sought {
                    *used = seen;
                }
            }
        }
        let mut plan = Self::default();
        plan.columns.try_reserve_exact(cursor_ref.len()).ok()?;
        for ((used, mut read), (_, kind)) in uses.into_iter().zip(columns).zip(cursor_ref) {
            let scanned_table = used == Use::Scanned
                && matches!(kind, CursorType::BTreeTable(table) if table.has_rowid);
            if !scanned_table || read.is_empty() {
                plan.columns.push(None);
                continue;
            }
            read.sort_unstable();
            read.dedup();
            plan.columns.push(Some(read.into_boxed_slice()));
            plan.batched_cursors = plan.batched_cursors.checked_add(1)?;
        }
        if plan.batched_cursors == 0 {
            return None;
        }
        plan.fused = fused::loops(insns, &plan)?;
        Some(plan)
    }

    /// The fused scan loop whose Next is at `next_pc`.
    pub(crate) fn fused_loop(&self, next_pc: usize) -> Option<&fused::FusedLoop> {
        let at = self
            .fused
            .binary_search_by_key(&next_pc, fused::FusedLoop::next_pc)
            .ok()?;
        self.fused.get(at)
    }

    fn columns(&self, cursor_id: usize) -> Option<&[usize]> {
        self.columns.get(cursor_id)?.as_deref()
    }
}

/// Why a scan reads row-at-a-time instead of by batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchRefusal {
    /// The platform's cache size could not be read, so no batch size can be derived on it.
    CacheSizeUnknown { platform: &'static str },
}

/// One value of a batch.
#[derive(Debug)]
enum Slot {
    Value(Value),
    /// The record holds fewer columns: an `ALTER TABLE ... ADD COLUMN` came after it was
    /// written, and the column's default applies.
    PastEnd,
    /// Not decoded into the batch (the record spills to overflow pages): read row-at-a-time.
    Unbatched,
}

/// A scanned table's cursor: the pager's, or the versioned storage's.
#[derive(Clone, Copy)]
pub(crate) enum ScanCursor<'a> {
    Pager(&'a BTreeCursor),
    Versioned(&'a VersionedCursor),
}

impl<'a> ScanCursor<'a> {
    fn leaf(self) -> Option<Leaf<'a>> {
        match self {
            Self::Pager(cursor) => cursor.table_leaf_under_cursor().map(Leaf::Pager),
            Self::Versioned(cursor) => cursor.table_leaf_under_cursor().map(Leaf::Versioned),
        }
    }

    fn statement_memory_budget(self) -> usize {
        match self {
            Self::Pager(cursor) => cursor.pager.statement_memory_budget(),
            Self::Versioned(cursor) => cursor.pager().statement_memory_budget(),
        }
    }
}

/// Which leaf a batch was decoded from: a page as its cursor's peers last changed it, or one
/// copy of a versioned leaf.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum LeafId {
    #[default]
    None,
    Page {
        id: usize,
        peers_epoch: u64,
    },
    Copy(u64),
}

/// The leaf under a scanned table's cursor.
pub(crate) enum Leaf<'a> {
    Pager(TableLeafUnderCursor<'a>),
    Versioned(LeafUnderCursor<'a>),
}

impl Leaf<'_> {
    fn id(&self) -> LeafId {
        match self {
            Self::Pager(leaf) => LeafId::Page {
                id: leaf.contents.id(),
                peers_epoch: leaf.peers_epoch,
            },
            Self::Versioned(leaf) => LeafId::Copy(leaf.copy),
        }
    }

    fn cell(&self) -> usize {
        match self {
            Self::Pager(leaf) => leaf.cell,
            Self::Versioned(leaf) => leaf.cell,
        }
    }

    fn cell_count(&self) -> usize {
        match self {
            Self::Pager(leaf) => leaf.contents.cell_count(),
            Self::Versioned(leaf) => leaf.cell_count(),
        }
    }

    /// Cell `cell`'s rowid, where the leaf holds it apart from the record (the pager's table
    /// leaves); None on a versioned leaf copy, whose window isn't bounded by a skipping run (lane
    /// skip-7, T-SKU.9: skipping scans read the pager's tables).
    fn rowid(&self, cell: usize) -> Result<Option<i64>> {
        match self {
            Self::Pager(leaf) => leaf.contents.cell_table_leaf_read_rowid(cell).map(Some),
            Self::Versioned(_) => Ok(None),
        }
    }

    /// Cell `cell`'s record, or None when it spills to overflow pages (read row-at-a-time).
    fn payload(&self, cell: usize) -> Option<&[u8]> {
        match self {
            Self::Pager(leaf) => leaf
                .contents
                .decode_leaf_cell_without_overflow(cell, leaf.limits)
                .map(|(payload, _)| payload),
            Self::Versioned(leaf) => leaf.payload(cell),
        }
    }
}

/// The decoded window of one leaf under one cursor.
#[derive(Debug, Default)]
struct LeafBatch {
    leaf: LeafId,
    /// The cells `first..first + rows` of the leaf.
    first: usize,
    rows: usize,
    /// Column-major: the batch's column `slot` holds `values[slot * rows..(slot + 1) * rows]`.
    values: Vec<Slot>,
    /// Whether the batch holds a decoded window (false after a reset).
    live: bool,
}

impl LeafBatch {
    fn covers(&self, leaf: &Leaf<'_>) -> bool {
        self.live
            && self.leaf == leaf.id()
            && leaf.cell() >= self.first
            && leaf
                .cell()
                .checked_sub(self.first)
                .is_some_and(|row| row < self.rows)
    }

    fn slot(&self, column_slot: usize, cell: usize) -> Option<&Slot> {
        let row = cell.checked_sub(self.first)?;
        let at = column_slot.checked_mul(self.rows)?.checked_add(row)?;
        self.values.get(at)
    }
}

/// A program run's batches, one per batched cursor.
#[derive(Debug, Default)]
pub struct LeafBatches {
    by_cursor: Vec<LeafBatch>,
}

impl LeafBatches {
    /// Forgets every window (a new run, a reset): the memory stays for the next run.
    pub fn clear(&mut self) {
        self.by_cursor.iter_mut().for_each(|batch| {
            batch.live = false;
            batch.values.clear();
        });
    }
}

/// What a batch did for one `Column`.
pub enum Served {
    /// The value is in the register.
    Value,
    /// The record holds fewer columns: the column's default applies.
    PastEnd,
    /// Not from a batch: read the row as before.
    RowAtATime,
}

/// Serves column `column` of the row under `cursor` (cursor id `cursor_id`) from its leaf's
/// batch, decoding a new window when the cursor has moved past the last one. `until`: a skipping
/// scan's candidate run ends at that rowid, and a new window stops there (lane skip-7, T-SKU.9).
pub(crate) fn serve_column(
    batches: &mut LeafBatches,
    plan: &BatchPlan,
    cursor_id: usize,
    cursor: ScanCursor<'_>,
    column: usize,
    dest: &mut Register,
    until: Option<i64>,
) -> Result<Served> {
    let Some(columns) = plan.columns(cursor_id) else {
        return Ok(Served::RowAtATime);
    };
    let Ok(column_slot) = columns.binary_search(&column) else {
        return Ok(Served::RowAtATime);
    };
    let Some(cell) = window(batches, plan, cursor_id, cursor, until)? else {
        return Ok(Served::RowAtATime);
    };
    let batch = batches
        .by_cursor
        .get(cursor_id)
        .ok_or_else(|| LimboError::InternalError(format!("batch {cursor_id} out of range")))?;
    match batch.slot(column_slot, cell) {
        Some(Slot::Value(value)) => {
            dest.set_value(value.try_clone().map_err(alloc_error)?);
            Ok(Served::Value)
        }
        Some(Slot::PastEnd) => Ok(Served::PastEnd),
        Some(Slot::Unbatched) | None => Ok(Served::RowAtATime),
    }
}

/// The cell under `cursor`, its leaf's batch decoded around it (a new window when the cursor
/// has moved past the last one), or None when the row is read row-at-a-time. A new window going
/// forward stops after the last row whose rowid is at most `until` (a skipping scan's candidate
/// run: lane skip-7, T-SKU.9), so rows the scan seeks past are never decoded.
fn window(
    batches: &mut LeafBatches,
    plan: &BatchPlan,
    cursor_id: usize,
    cursor: ScanCursor<'_>,
    until: Option<i64>,
) -> Result<Option<usize>> {
    let Some(columns) = plan.columns(cursor_id) else {
        return Ok(None);
    };
    let Some(leaf) = cursor.leaf() else {
        return Ok(None);
    };
    if batches.by_cursor.len() <= cursor_id {
        let slots = cursor_id
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("cursor id overflows".into()))?;
        batches
            .by_cursor
            .try_reserve_exact(slots.saturating_sub(batches.by_cursor.len()))
            .map_err(alloc_error)?;
        batches.by_cursor.resize_with(slots, LeafBatch::default);
    }
    let batch = batches
        .by_cursor
        .get_mut(cursor_id)
        .ok_or_else(|| LimboError::InternalError(format!("batch {cursor_id} out of range")))?;
    if !batch.covers(&leaf) {
        let Ok(budget) = budget_bytes(cursor, plan.batched_cursors) else {
            return Ok(None);
        };
        let backward = batch.live && batch.leaf == leaf.id() && leaf.cell() < batch.first;
        let until = until.filter(|_| !backward);
        let rows = decode_window(batch, &leaf, columns, budget, backward, until)?;
        #[cfg(test)]
        tests::note_decoded(rows);
        if rows == 0 {
            return Ok(None);
        }
    }
    Ok(Some(leaf.cell()))
}

/// Decodes the window of the leaf that starts at the cursor's cell (ends at it, `backward`),
/// as many rows as `budget` bytes hold, and going forward none whose rowid is past `until`.
/// Returns how many rows it decoded: none when the cursor's own row alone is over the budget
/// (the stated fallback: row-at-a-time).
fn decode_window(
    batch: &mut LeafBatch,
    leaf: &Leaf<'_>,
    columns: &[usize],
    budget: usize,
    backward: bool,
    until: Option<i64>,
) -> Result<usize> {
    batch.live = false;
    batch.values.clear();
    let cells = leaf.cell_count();
    let slot_bytes = columns
        .len()
        .checked_mul(std::mem::size_of::<Slot>())
        .ok_or_else(|| LimboError::InternalError("batch slots overflow".into()))?;
    // Pass 1: the window, each row charged its local record bytes and its value slots. Ends at
    // the leaf's edge or the budget: at most the leaf's cell count steps.
    let mut charged = 0usize;
    let mut taken = 0usize;
    loop {
        let next = if backward {
            leaf.cell().checked_sub(taken)
        } else {
            leaf.cell().checked_add(taken)
        };
        let Some(cell) = next.filter(|cell| *cell < cells) else {
            break;
        };
        // Lane skip-7 (T-SKU.9): the candidate run ends here; the scan seeks past what follows.
        if let Some(until) = until {
            if leaf.rowid(cell)?.is_some_and(|rowid| rowid > until) {
                break;
            }
        }
        let record = leaf.payload(cell).map_or(0, <[u8]>::len);
        let charge = record.saturating_add(slot_bytes);
        match charged.checked_add(charge).filter(|total| *total <= budget) {
            Some(total) => charged = total,
            None => break,
        }
        taken = taken.saturating_add(1);
    }
    let (lo, hi) = if backward {
        let hi = leaf.cell().saturating_add(1);
        (hi.saturating_sub(taken), hi)
    } else {
        (leaf.cell(), leaf.cell().saturating_add(taken))
    };
    let rows = hi.saturating_sub(lo);
    if rows == 0 {
        return Ok(0);
    }
    let total = rows
        .checked_mul(columns.len())
        .ok_or_else(|| LimboError::InternalError("batch size overflows".into()))?;
    batch.values.try_reserve_exact(total).map_err(alloc_error)?;
    batch.values.resize_with(total, || Slot::Unbatched);
    // Pass 2: each row's header parsed once, its read columns decoded into their vectors.
    let bound = columns.last().map_or(0, |last| last.saturating_add(1));
    let mut header = RowHeader::new(bound);
    let mut scratch = Register::Value(Value::Null);
    for row in 0..rows {
        let cell = lo.saturating_add(row);
        let Some(payload) = leaf.payload(cell) else {
            continue;
        };
        header.forget();
        for (column_slot, column) in columns.iter().enumerate() {
            let value = if header.column_into_register(payload, *column, &mut scratch)? {
                match std::mem::replace(&mut scratch, Register::Value(Value::Null)) {
                    Register::Value(value) => Slot::Value(value),
                    _ => {
                        return Err(LimboError::InternalError(
                            "a decoded column is not a value".into(),
                        ))
                    }
                }
            } else {
                Slot::PastEnd
            };
            let at = column_slot
                .checked_mul(rows)
                .and_then(|start| start.checked_add(row))
                .ok_or_else(|| LimboError::InternalError("batch slot overflows".into()))?;
            if let Some(slot) = batch.values.get_mut(at) {
                *slot = value;
            }
        }
    }
    batch.leaf = leaf.id();
    batch.first = lo;
    batch.rows = rows;
    batch.live = true;
    Ok(rows)
}

fn alloc_error<E: std::fmt::Display>(error: E) -> LimboError {
    LimboError::InternalError(format!("a column batch could not be allocated: {error}"))
}

/// The bytes one cursor's batch may hold: the measured second-level cache, or the statement's
/// memory budget shared among its batched cursors when that is smaller.
fn budget_bytes(
    cursor: ScanCursor<'_>,
    batched_cursors: usize,
) -> std::result::Result<usize, BatchRefusal> {
    #[cfg(test)]
    if let Some(bytes) = tests::budget_override() {
        return Ok(bytes);
    }
    let cache = cache::second_level_bytes()?;
    let share = cursor
        .statement_memory_budget()
        .checked_div(batched_cursors)
        .unwrap_or(0);
    Ok(cache.min(share))
}

/// The core's second-level data cache, read from the operating system once per process.
mod cache {
    use super::BatchRefusal;
    use std::sync::OnceLock;

    static SECOND_LEVEL: OnceLock<Result<usize, BatchRefusal>> = OnceLock::new();

    pub(super) fn second_level_bytes() -> Result<usize, BatchRefusal> {
        *SECOND_LEVEL.get_or_init(read)
    }

    /// Linux: the kernel's description of CPU 0's caches (`Documentation/ABI/testing/
    /// sysfs-devices-system-cpu`, `cache/index*/{level,type,size}`).
    #[cfg(target_os = "linux")]
    fn read() -> Result<usize, BatchRefusal> {
        let refused = BatchRefusal::CacheSizeUnknown { platform: "linux" };
        let entries =
            std::fs::read_dir("/sys/devices/system/cpu/cpu0/cache").map_err(|_| refused)?;
        for entry in entries.flatten() {
            let path = entry.path();
            let field = |name: &str| std::fs::read_to_string(path.join(name)).ok();
            let level = field("level");
            let kind = field("type");
            if level.as_deref().map(str::trim) != Some("2")
                || !matches!(kind.as_deref().map(str::trim), Some("Data" | "Unified"))
            {
                continue;
            }
            if let Some(bytes) = field("size").as_deref().and_then(parse_size) {
                return Ok(bytes);
            }
        }
        Err(refused)
    }

    /// macOS: the kernel's `hw.perflevel0.l2cachesize` (the performance cores', Apple silicon)
    /// or `hw.l2cachesize`, through sysctl(8), which needs no unsafe code here.
    #[cfg(target_os = "macos")]
    fn read() -> Result<usize, BatchRefusal> {
        for name in ["hw.perflevel0.l2cachesize", "hw.l2cachesize"] {
            let Ok(out) = std::process::Command::new("/usr/sbin/sysctl")
                .args(["-n", name])
                .output()
            else {
                continue;
            };
            if let Some(bytes) = std::str::from_utf8(&out.stdout)
                .ok()
                .and_then(|text| text.trim().parse::<usize>().ok())
                .filter(|bytes| *bytes > 0)
            {
                return Ok(bytes);
            }
        }
        Err(BatchRefusal::CacheSizeUnknown { platform: "macos" })
    }

    /// Elsewhere (Windows among them) the cache size needs an OS call this crate makes only
    /// through unsafe code (CLAUDE.md §12): scans there read row-at-a-time.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fn read() -> Result<usize, BatchRefusal> {
        Err(BatchRefusal::CacheSizeUnknown {
            platform: std::env::consts::OS,
        })
    }

    /// `2048K`, `1M` or a plain byte count, as sysfs writes a cache's size.
    #[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
    pub(super) fn parse_size(text: &str) -> Option<usize> {
        let text = text.trim();
        let (digits, unit) = match text.strip_suffix(['K', 'k']) {
            Some(digits) => (digits, 1024usize),
            None => match text.strip_suffix(['M', 'm']) {
                Some(digits) => (digits, 1024usize.checked_mul(1024)?),
                None => (text, 1),
            },
        };
        digits
            .parse::<usize>()
            .ok()?
            .checked_mul(unit)
            .filter(|bytes| *bytes > 0)
    }
}

/// Maximum byte length of a single SQLite varint (SQLite file format §2.1).
pub(super) const SQLITE_MAX_VARINT_BYTES: usize = 9;

/// Pre-resolved numeric storage decoding action for one referenced column in a SQLite record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DirectColKind {
    Null,
    I8,
    I16,
    I24,
    I32,
    I48,
    I64,
    I8AsReal,
    I16AsReal,
    I24AsReal,
    I32AsReal,
    I48AsReal,
    I64AsReal,
    F64,
    /// Constant `(bits, is_null)` requiring zero payload byte loads (`ConstZero`, `ConstOne`, or
    /// `PastEnd` schema default).
    Const {
        bits: u64,
        is_null: u8,
    },
}

/// Byte offset within a SQLite record payload and pre-resolved decoding kind for one referenced
/// column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DirectColLoc {
    pub(super) payload_offset: usize,
    pub(super) kind: DirectColKind,
}

/// Static decode specification for one referenced column written directly into a
/// `copy_patch::Batch` input slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DirectColSpec {
    pub(super) column: usize,
    pub(super) batch_slot: usize,
    pub(super) want: crate::vdbe::copy_patch::ColumnType,
    pub(super) real_affinity: bool,
    pub(super) default_encoded: Option<(u64, u8)>,
}

#[inline(always)]
fn read_varint_direct(slice: &[u8], pos: &mut usize) -> Option<u64> {
    let b0 = *slice.get(*pos)?;
    if b0 < 0x80 {
        *pos = pos.checked_add(1)?;
        return Some(u64::from(b0));
    }
    let (val, len) = crate::storage::sqlite3_ondisk::read_varint(slice.get(*pos..)?).ok()?;
    *pos = pos.checked_add(len)?;
    Some(val)
}

#[inline(always)]
fn serial_type_size_direct(serial_type: u64) -> Option<usize> {
    match serial_type {
        0 | 8 | 9 => Some(0),
        1 => Some(1),
        2 => Some(2),
        3 => Some(3),
        4 => Some(4),
        5 => Some(6),
        6 | 7 => Some(8),
        10 | 11 => None,
        n => {
            let delta = if (n & 1) == 0 {
                n.checked_sub(12)?
            } else {
                n.checked_sub(13)?
            };
            usize::try_from(delta.wrapping_shr(1)).ok()
        }
    }
}

#[inline(always)]
fn classify_direct_kind(serial_type: u64, spec: &DirectColSpec) -> Option<DirectColKind> {
    use crate::vdbe::copy_patch::ColumnType;
    match (serial_type, spec.want, spec.real_affinity) {
        (0, _, _) => Some(DirectColKind::Null),
        (1, ColumnType::Int, _) => Some(DirectColKind::I8),
        (2, ColumnType::Int, _) => Some(DirectColKind::I16),
        (3, ColumnType::Int, _) => Some(DirectColKind::I24),
        (4, ColumnType::Int, _) => Some(DirectColKind::I32),
        (5, ColumnType::Int, _) => Some(DirectColKind::I48),
        (6, ColumnType::Int, _) => Some(DirectColKind::I64),
        (8, ColumnType::Int, _) => Some(DirectColKind::Const {
            bits: 0,
            is_null: 0,
        }),
        (9, ColumnType::Int, _) => Some(DirectColKind::Const {
            bits: 1,
            is_null: 0,
        }),
        (1, ColumnType::Real, true) => Some(DirectColKind::I8AsReal),
        (2, ColumnType::Real, true) => Some(DirectColKind::I16AsReal),
        (3, ColumnType::Real, true) => Some(DirectColKind::I24AsReal),
        (4, ColumnType::Real, true) => Some(DirectColKind::I32AsReal),
        (5, ColumnType::Real, true) => Some(DirectColKind::I48AsReal),
        (6, ColumnType::Real, true) => Some(DirectColKind::I64AsReal),
        (7, ColumnType::Real, _) => Some(DirectColKind::F64),
        (8, ColumnType::Real, true) => Some(DirectColKind::Const {
            bits: 0.0f64.to_bits(),
            is_null: 0,
        }),
        (9, ColumnType::Real, true) => Some(DirectColKind::Const {
            bits: 1.0f64.to_bits(),
            is_null: 0,
        }),
        _ => None,
    }
}

/// Fast prefix equality check specialized for short record header prefixes (`1..=8` bytes) to
/// avoid libc `memcmp` call overhead on the per-row fast path.
#[inline(always)]
pub(super) fn prefix_matches(payload: &[u8], prefix: &[u8]) -> bool {
    let Some(head) = payload.get(..prefix.len()) else {
        return false;
    };
    match (head, prefix) {
        ([a0], [b0]) => a0 == b0,
        ([a0, a1], [b0, b1]) => u16::from_ne_bytes([*a0, *a1]) == u16::from_ne_bytes([*b0, *b1]),
        ([a0, a1, a2], [b0, b1, b2]) => {
            u16::from_ne_bytes([*a0, *a1]) == u16::from_ne_bytes([*b0, *b1]) && a2 == b2
        }
        ([a0, a1, a2, a3], [b0, b1, b2, b3]) => {
            u32::from_ne_bytes([*a0, *a1, *a2, *a3]) == u32::from_ne_bytes([*b0, *b1, *b2, *b3])
        }
        ([a0, a1, a2, a3, a4], [b0, b1, b2, b3, b4]) => {
            u32::from_ne_bytes([*a0, *a1, *a2, *a3]) == u32::from_ne_bytes([*b0, *b1, *b2, *b3])
                && a4 == b4
        }
        ([a0, a1, a2, a3, a4, a5], [b0, b1, b2, b3, b4, b5]) => {
            u32::from_ne_bytes([*a0, *a1, *a2, *a3]) == u32::from_ne_bytes([*b0, *b1, *b2, *b3])
                && u16::from_ne_bytes([*a4, *a5]) == u16::from_ne_bytes([*b4, *b5])
        }
        ([a0, a1, a2, a3, a4, a5, a6], [b0, b1, b2, b3, b4, b5, b6]) => {
            u32::from_ne_bytes([*a0, *a1, *a2, *a3]) == u32::from_ne_bytes([*b0, *b1, *b2, *b3])
                && u32::from_ne_bytes([*a3, *a4, *a5, *a6])
                    == u32::from_ne_bytes([*b3, *b4, *b5, *b6])
        }
        ([a0, a1, a2, a3, a4, a5, a6, a7], [b0, b1, b2, b3, b4, b5, b6, b7]) => {
            u64::from_ne_bytes([*a0, *a1, *a2, *a3, *a4, *a5, *a6, *a7])
                == u64::from_ne_bytes([*b0, *b1, *b2, *b3, *b4, *b5, *b6, *b7])
        }
        _ => head == prefix,
    }
}

/// Parses a SQLite record header prefix up to the highest column in `specs` (sorted ascending by
/// `DirectColSpec::column`, non-empty), populating `out_locs` 1:1 with `specs`. Returns
/// `Some((prefix_len, min_payload_len))` or `None` on corrupt/truncated records, reserved serial
/// types, or incompatible dynamic types.
pub(super) fn parse_layout_into(
    payload: &[u8],
    specs: &[DirectColSpec],
    out_locs: &mut Vec<DirectColLoc>,
) -> Option<(usize, usize)> {
    let max_col = specs.last()?.column;
    out_locs.clear();

    let mut hdr_pos = 0usize;
    let header_size = usize::try_from(read_varint_direct(payload, &mut hdr_pos)?).ok()?;
    if header_size < hdr_pos || header_size > payload.len() {
        return None;
    }
    let header = payload.get(..header_size)?;

    let mut data_offset = 0usize;
    let mut col_idx = 0usize;
    let mut next_spec = 0usize;

    while next_spec < specs.len() && hdr_pos < header_size {
        let serial_type = read_varint_direct(header, &mut hdr_pos)?;
        let width = serial_type_size_direct(serial_type)?;
        let payload_offset = header_size.checked_add(data_offset)?;
        while let Some(spec) = specs.get(next_spec) {
            if spec.column != col_idx {
                break;
            }
            let kind = classify_direct_kind(serial_type, spec)?;
            out_locs.push(DirectColLoc {
                payload_offset,
                kind,
            });
            next_spec = next_spec.checked_add(1)?;
        }
        data_offset = data_offset.checked_add(width)?;
        if col_idx == max_col {
            break;
        }
        col_idx = col_idx.checked_add(1)?;
    }

    while let Some(spec) = specs.get(next_spec) {
        let (bits, is_null) = spec.default_encoded?;
        out_locs.push(DirectColLoc {
            payload_offset: header_size,
            kind: DirectColKind::Const { bits, is_null },
        });
        next_spec = next_spec.checked_add(1)?;
    }

    let min_payload_len = header_size.checked_add(data_offset)?;
    if payload.len() < min_payload_len {
        return None;
    }
    Some((hdr_pos, min_payload_len))
}

/// Decodes one numeric or NULL value directly from `payload` at `loc` into `copy_patch::Batch`
/// `(bits, is_null)` encoding, converting stored IEEE-754 `NaN` to SQL `NULL` to match
/// `decode_serial_type_into_register`.
#[inline(always)]
pub(super) fn decode_direct_value(payload: &[u8], loc: DirectColLoc) -> Option<(u64, u8)> {
    match loc.kind {
        DirectColKind::Null => Some((0, 1)),
        DirectColKind::Const { bits, is_null } => Some((bits, is_null)),
        DirectColKind::I8 => {
            let b0 = *payload.get(loc.payload_offset)?;
            Some((i64::from(i8::from_be_bytes([b0])).cast_unsigned(), 0))
        }
        DirectColKind::I16 => {
            let end = loc.payload_offset.checked_add(2)?;
            let bytes = <[u8; 2]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            Some((i64::from(i16::from_be_bytes(bytes)).cast_unsigned(), 0))
        }
        DirectColKind::I24 => {
            let end = loc.payload_offset.checked_add(3)?;
            let [b0, b1, b2] = <[u8; 3]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let sign = if b0 <= 0x7F { 0u8 } else { 0xFFu8 };
            let v = i64::from_be_bytes([sign, sign, sign, sign, sign, b0, b1, b2]);
            Some((v.cast_unsigned(), 0))
        }
        DirectColKind::I32 => {
            let end = loc.payload_offset.checked_add(4)?;
            let bytes = <[u8; 4]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            Some((i64::from(i32::from_be_bytes(bytes)).cast_unsigned(), 0))
        }
        DirectColKind::I48 => {
            let end = loc.payload_offset.checked_add(6)?;
            let [b0, b1, b2, b3, b4, b5] =
                <[u8; 6]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let sign = if b0 <= 0x7F { 0u8 } else { 0xFFu8 };
            let v = i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5]);
            Some((v.cast_unsigned(), 0))
        }
        DirectColKind::I64 => {
            let end = loc.payload_offset.checked_add(8)?;
            let bytes = <[u8; 8]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            Some((i64::from_be_bytes(bytes).cast_unsigned(), 0))
        }
        DirectColKind::I8AsReal => {
            let b0 = *payload.get(loc.payload_offset)?;
            let v = i64::from(i8::from_be_bytes([b0]));
            Some(((v as f64).to_bits(), 0))
        }
        DirectColKind::I16AsReal => {
            let end = loc.payload_offset.checked_add(2)?;
            let bytes = <[u8; 2]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let v = i64::from(i16::from_be_bytes(bytes));
            Some(((v as f64).to_bits(), 0))
        }
        DirectColKind::I24AsReal => {
            let end = loc.payload_offset.checked_add(3)?;
            let [b0, b1, b2] = <[u8; 3]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let sign = if b0 <= 0x7F { 0u8 } else { 0xFFu8 };
            let v = i64::from_be_bytes([sign, sign, sign, sign, sign, b0, b1, b2]);
            Some(((v as f64).to_bits(), 0))
        }
        DirectColKind::I32AsReal => {
            let end = loc.payload_offset.checked_add(4)?;
            let bytes = <[u8; 4]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let v = i64::from(i32::from_be_bytes(bytes));
            Some(((v as f64).to_bits(), 0))
        }
        DirectColKind::I48AsReal => {
            let end = loc.payload_offset.checked_add(6)?;
            let [b0, b1, b2, b3, b4, b5] =
                <[u8; 6]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let sign = if b0 <= 0x7F { 0u8 } else { 0xFFu8 };
            let v = i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5]);
            Some(((v as f64).to_bits(), 0))
        }
        DirectColKind::I64AsReal => {
            let end = loc.payload_offset.checked_add(8)?;
            let bytes = <[u8; 8]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let v = i64::from_be_bytes(bytes);
            Some(((v as f64).to_bits(), 0))
        }
        DirectColKind::F64 => {
            let end = loc.payload_offset.checked_add(8)?;
            let bytes = <[u8; 8]>::try_from(payload.get(loc.payload_offset..end)?).ok()?;
            let val = f64::from_be_bytes(bytes);
            if val.is_nan() {
                Some((0, 1))
            } else {
                Some((val.to_bits(), 0))
            }
        }
    }
}

/// Single-slot uniform-header prefix cache with 1-bit replacement hysteresis.
///
/// Caches the raw record header prefix `[0..prefix_len]` up to the highest referenced column and
/// precomputed `(payload_offset, DirectColKind)` entries. An isolated outlier row (e.g., a NULL
/// or narrower integer) parses into `miss_locs` without evicting the dominant layout; two
/// consecutive misses promote the new layout. All buffers are pre-reserved once from the SQLite
/// max varint bound (`9` bytes) and page size for zero steady-state allocations.
#[derive(Debug)]
pub(super) struct HeaderLayoutCache {
    prefix: Vec<u8>,
    min_payload_len: usize,
    locs: Vec<DirectColLoc>,
    miss_locs: Vec<DirectColLoc>,
    last_was_miss: bool,
}

impl HeaderLayoutCache {
    pub(super) fn new(specs: &[DirectColSpec], page_bytes: usize) -> Result<Self> {
        let prefix_cap = specs.last().map_or(0, |s| {
            s.column
                .saturating_add(2)
                .saturating_mul(SQLITE_MAX_VARINT_BYTES)
                .min(page_bytes)
        });
        let mut prefix = Vec::new();
        prefix.try_reserve_exact(prefix_cap).map_err(alloc_error)?;
        let mut locs = Vec::new();
        locs.try_reserve_exact(specs.len()).map_err(alloc_error)?;
        let mut miss_locs = Vec::new();
        miss_locs
            .try_reserve_exact(specs.len())
            .map_err(alloc_error)?;
        Ok(Self {
            prefix,
            min_payload_len: 0,
            locs,
            miss_locs,
            last_was_miss: false,
        })
    }

    /// Resolves `payload`'s column offsets for `specs`, returning `(locs, fast_hit)` or `None` if
    /// the cell must bail to row-at-a-time VDBE execution.
    #[inline(always)]
    pub(super) fn resolve_row(
        &mut self,
        payload: &[u8],
        specs: &[DirectColSpec],
    ) -> Option<(&[DirectColLoc], bool)> {
        if !self.prefix.is_empty()
            && payload.len() >= self.min_payload_len
            && prefix_matches(payload, &self.prefix)
        {
            self.last_was_miss = false;
            return Some((&self.locs, true));
        }
        self.resolve_row_slow(payload, specs)
    }

    #[inline(never)]
    fn resolve_row_slow(
        &mut self,
        payload: &[u8],
        specs: &[DirectColSpec],
    ) -> Option<(&[DirectColLoc], bool)> {
        if self.prefix.is_empty() {
            let (prefix_len, min_payload_len) = parse_layout_into(payload, specs, &mut self.locs)?;
            let prefix_slice = payload.get(..prefix_len)?;
            if prefix_slice.len() > self.prefix.capacity() {
                self.prefix
                    .try_reserve(prefix_slice.len().saturating_sub(self.prefix.len()))
                    .ok()?;
            }
            self.prefix.clear();
            self.prefix.extend_from_slice(prefix_slice);
            self.min_payload_len = min_payload_len;
            self.last_was_miss = false;
            return Some((&self.locs, false));
        }

        let (prefix_len, min_payload_len) = parse_layout_into(payload, specs, &mut self.miss_locs)?;
        if self.last_was_miss {
            let prefix_slice = payload.get(..prefix_len)?;
            if prefix_slice.len() > self.prefix.capacity() {
                self.prefix
                    .try_reserve(prefix_slice.len().saturating_sub(self.prefix.len()))
                    .ok()?;
            }
            self.prefix.clear();
            self.prefix.extend_from_slice(prefix_slice);
            self.min_payload_len = min_payload_len;
            std::mem::swap(&mut self.locs, &mut self.miss_locs);
            self.last_was_miss = false;
            Some((&self.locs, false))
        } else {
            self.last_was_miss = true;
            Some((&self.miss_locs, false))
        }
    }
}

pub(crate) mod fused;

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod direct_tests {
    use super::{decode_direct_value, prefix_matches, DirectColSpec, HeaderLayoutCache};
    use crate::vdbe::copy_patch::ColumnType;

    fn write_varint(out: &mut Vec<u8>, val: u64) {
        let mut buf = [0u8; 9];
        let n = crate::storage::sqlite3_ondisk::write_varint(&mut buf, val);
        out.extend_from_slice(&buf[..n]);
    }

    fn build_record(cols: &[(u64, &[u8])]) -> Vec<u8> {
        let mut hdr_body = Vec::new();
        for &(st, _) in cols {
            write_varint(&mut hdr_body, st);
        }
        // Account for the header_size varint length itself.
        let mut hdr_len_bytes = 1usize;
        loop {
            let total = (hdr_body.len() + hdr_len_bytes) as u64;
            let mut tmp = [0u8; 9];
            let needed = crate::storage::sqlite3_ondisk::write_varint(&mut tmp, total);
            if needed == hdr_len_bytes {
                let mut payload = Vec::new();
                payload.extend_from_slice(&tmp[..needed]);
                payload.extend_from_slice(&hdr_body);
                for &(_, data) in cols {
                    payload.extend_from_slice(data);
                }
                return payload;
            }
            hdr_len_bytes = needed;
        }
    }

    #[test]
    fn direct_decode_covers_all_serial_types_boundary_values_and_nan() {
        let i24_neg = [0x80u8, 0x00, 0x00]; // -8_388_608
        let i24_pos = [0x7Fu8, 0xFF, 0xFF]; // +8_388_607
        let i48_neg = [0x80u8, 0x00, 0x00, 0x00, 0x00, 0x00]; // -140_737_488_355_328
        let i48_pos = [0x7Fu8, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]; // +140_737_488_355_327
        let neg_zero = (-0.0f64).to_be_bytes();
        let nan_bytes = f64::NAN.to_be_bytes();
        let i64_min = i64::MIN.to_be_bytes();
        let i64_max = i64::MAX.to_be_bytes();
        let i32_min = i32::MIN.to_be_bytes();
        let i16_min = i16::MIN.to_be_bytes();
        let i8_min = i8::MIN.to_be_bytes();

        let rec = build_record(&[
            (0, &[]),               // col 0: NULL
            (1, &i8_min),           // col 1: i8::MIN
            (2, &i16_min),          // col 2: i16::MIN
            (3, &i24_neg),          // col 3: i24 min
            (3, &i24_pos),          // col 4: i24 max
            (4, &i32_min),          // col 5: i32::MIN
            (5, &i48_neg),          // col 6: i48 min
            (5, &i48_pos),          // col 7: i48 max
            (6, &i64_min),          // col 8: i64::MIN
            (6, &i64_max),          // col 9: i64::MAX
            (7, &neg_zero),         // col 10: -0.0
            (7, &nan_bytes),        // col 11: NaN -> NULL
            (8, &[]),               // col 12: const 0
            (9, &[]),               // col 13: const 1
            (13 + 2 * 5, b"hello"), // col 14: unreferenced trailing TEXT
        ]);

        let specs: Vec<DirectColSpec> = vec![
            DirectColSpec {
                column: 0,
                batch_slot: 0,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 1,
                batch_slot: 1,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 2,
                batch_slot: 2,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 3,
                batch_slot: 3,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 4,
                batch_slot: 4,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 5,
                batch_slot: 5,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 6,
                batch_slot: 6,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 7,
                batch_slot: 7,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 8,
                batch_slot: 8,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 9,
                batch_slot: 9,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 10,
                batch_slot: 10,
                want: ColumnType::Real,
                real_affinity: true,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 11,
                batch_slot: 11,
                want: ColumnType::Real,
                real_affinity: true,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 12,
                batch_slot: 12,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 13,
                batch_slot: 13,
                want: ColumnType::Real,
                real_affinity: true,
                default_encoded: Some((0, 1)),
            },
            // PastEnd column 20 with numeric default 77
            DirectColSpec {
                column: 20,
                batch_slot: 14,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((77, 0)),
            },
        ];

        let mut cache = HeaderLayoutCache::new(&specs, 4096).unwrap();
        let (locs, hit) = cache.resolve_row(&rec, &specs).unwrap();
        assert!(!hit);
        let decoded: Vec<(u64, u8)> = locs
            .iter()
            .map(|&loc| decode_direct_value(&rec, loc).unwrap())
            .collect();
        assert_eq!(decoded[0], (0, 1));
        assert_eq!(decoded[1], (i64::from(i8::MIN).cast_unsigned(), 0));
        assert_eq!(decoded[2], (i64::from(i16::MIN).cast_unsigned(), 0));
        assert_eq!(decoded[3], ((-8_388_608i64).cast_unsigned(), 0));
        assert_eq!(decoded[4], (8_388_607u64, 0));
        assert_eq!(decoded[5], (i64::from(i32::MIN).cast_unsigned(), 0));
        assert_eq!(decoded[6], ((-140_737_488_355_328i64).cast_unsigned(), 0));
        assert_eq!(decoded[7], (140_737_488_355_327u64, 0));
        assert_eq!(decoded[8], (i64::MIN.cast_unsigned(), 0));
        assert_eq!(decoded[9], (i64::MAX.cast_unsigned(), 0));
        assert_eq!(decoded[10], ((-0.0f64).to_bits(), 0));
        assert_eq!(decoded[11], (0, 1)); // NaN -> NULL
        assert_eq!(decoded[12], (0, 0));
        assert_eq!(decoded[13], (1.0f64.to_bits(), 0)); // ConstOne with RealAffinity
        assert_eq!(decoded[14], (77, 0)); // PastEnd default
    }

    #[test]
    fn header_cache_prefix_matches_ignores_trailing_text_and_keeps_dominant_on_isolated_outlier() {
        let specs = [
            DirectColSpec {
                column: 0,
                batch_slot: 0,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
            DirectColSpec {
                column: 1,
                batch_slot: 1,
                want: ColumnType::Int,
                real_affinity: false,
                default_encoded: Some((0, 1)),
            },
        ];
        let mut cache = HeaderLayoutCache::new(&specs, 4096).unwrap();

        let rec_a = build_record(&[
            (2, &1000i16.to_be_bytes()),
            (2, &2000i16.to_be_bytes()),
            (13 + 2 * 3, b"abc"),
        ]);
        // Same header_size (4 bytes) and same prefix cols (i16, i16), different trailing TEXT len
        let rec_b = build_record(&[
            (2, &3000i16.to_be_bytes()),
            (2, &4000i16.to_be_bytes()),
            (13 + 2 * 10, b"0123456789"),
        ]);
        // Isolated outlier: NULL in col 0
        let rec_outlier = build_record(&[(0, &[]), (2, &500i16.to_be_bytes()), (13, b"")]);

        let (_, hit0) = cache.resolve_row(&rec_a, &specs).unwrap();
        assert!(!hit0);
        let (locs_b, hit1) = cache.resolve_row(&rec_b, &specs).unwrap();
        assert!(
            hit1,
            "trailing TEXT change with same header_size must fast-hit"
        );
        assert_eq!(decode_direct_value(&rec_b, locs_b[0]), Some((3000, 0)));
        assert_eq!(decode_direct_value(&rec_b, locs_b[1]), Some((4000, 0)));

        // One outlier misses without evicting dominant layout
        let (locs_out, hit2) = cache.resolve_row(&rec_outlier, &specs).unwrap();
        assert!(!hit2);
        assert_eq!(decode_direct_value(&rec_outlier, locs_out[0]), Some((0, 1)));
        assert_eq!(
            decode_direct_value(&rec_outlier, locs_out[1]),
            Some((500, 0))
        );

        // Dominant layout STILL hits immediately after one isolated outlier!
        let (_, hit3) = cache.resolve_row(&rec_a, &specs).unwrap();
        assert!(
            hit3,
            "1-bit hysteresis must retain dominant layout after single outlier"
        );

        // Two consecutive misses promote the new layout
        let (_, hit4) = cache.resolve_row(&rec_outlier, &specs).unwrap();
        assert!(!hit4);
        let (_, hit5) = cache.resolve_row(&rec_outlier, &specs).unwrap();
        assert!(!hit5);
        let (_, hit6) = cache.resolve_row(&rec_outlier, &specs).unwrap();
        assert!(
            hit6,
            "new layout must fast-hit after two consecutive misses"
        );

        // Verify short-prefix comparator across lengths 1..=10
        for len in 1..=10usize {
            let p: Vec<u8> = (0..len).map(|i| u8::try_from(i + 1).unwrap()).collect();
            let mut matching = p.clone();
            matching.extend_from_slice(&[0xAA, 0xBB]);
            assert!(prefix_matches(&matching, &p));
            let mut mismatch = matching.clone();
            mismatch[len - 1] ^= 1;
            assert!(!prefix_matches(&mismatch, &p));
            assert!(!prefix_matches(&p[..len - 1], &p));
        }
    }

    #[test]
    fn direct_decode_bails_cleanly_on_corrupt_reserved_truncated_and_type_mismatch() {
        let int_spec = [DirectColSpec {
            column: 1,
            batch_slot: 0,
            want: ColumnType::Int,
            real_affinity: false,
            default_encoded: Some((0, 1)),
        }];
        let mut cache = HeaderLayoutCache::new(&int_spec, 4096).unwrap();

        // Reserved serial type 10 in unreferenced prefix col 0 -> must bail
        let rec_reserved_prefix = build_record(&[(10, &[]), (1, &[7])]);
        assert!(cache.resolve_row(&rec_reserved_prefix, &int_spec).is_none());

        // Reserved serial type 11 in referenced col 1 -> must bail
        let rec_reserved_ref = build_record(&[(1, &[1]), (11, &[])]);
        assert!(cache.resolve_row(&rec_reserved_ref, &int_spec).is_none());

        // TEXT in referenced numeric col 1 -> must bail
        let rec_text = build_record(&[(1, &[1]), (13 + 2 * 2, b"hi")]);
        assert!(cache.resolve_row(&rec_text, &int_spec).is_none());

        // F64 in Int-typed col 1 -> must bail
        let rec_f64 = build_record(&[(1, &[1]), (7, &1.5f64.to_be_bytes())]);
        assert!(cache.resolve_row(&rec_f64, &int_spec).is_none());

        // Truncated payload -> must bail
        let rec_ok = build_record(&[(13 + 2 * 3, b"abc"), (2, &42i16.to_be_bytes())]);
        assert!(cache
            .resolve_row(&rec_ok[..rec_ok.len() - 1], &int_spec)
            .is_none());
        // Full payload with unreferenced prefix TEXT -> must succeed
        let (locs, _) = cache.resolve_row(&rec_ok, &int_spec).unwrap();
        assert_eq!(decode_direct_value(&rec_ok, locs[0]), Some((42, 0)));
    }
}
