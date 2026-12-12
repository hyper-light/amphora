use crate::types::IOResultOr;
use crate::{turso_assert, turso_assert_eq};
use amphora_engine_parser::ast::SortOrder;
use branches::mark_unlikely;

use crate::sync::RwLock;
use crate::sync::{atomic, Arc};
use bumpalo::Bump;
use std::cmp::{Eq, Ord, Ordering, PartialEq, PartialOrd, Reverse};
use std::ptr::NonNull;
use std::rc::Rc;

use crate::alloc::vec;
use crate::alloc::*;
use crate::io::TempFile;
use crate::types::{cmp_in_column, cmp_with_sort, IOCompletions, ValueIterator};
use crate::{
    error::LimboError,
    io::{Buffer, Completion, CompletionGroup, File, IO},
    storage::sqlite3_ondisk::{read_varint, varint_len, write_varint},
    translate::collate::CollationSeq,
    types::{IOResult, ImmutableRecord, KeyInfo, RecordBuf, ValueRef},
    Result,
};
use crate::{io_yield_one, return_if_io, CompletionError};

/// A custom comparison function for sorting custom type columns.
/// Takes two value references and returns an Ordering.
/// Used when a custom type defines a `<` operator for correct sort behavior.
pub type SortComparator = Arc<dyn Fn(&ValueRef, &ValueRef) -> Result<Ordering> + Send + Sync>;

/// Bit position of the 3-bit class rank in a normalized key.
const NORM_CLASS_SHIFT: u32 = 61;

/// Order-preserving 64-bit prefix of the first sort-key column.
///
/// Layout: 3-bit class rank | 61-bit payload. Class ranks follow the SQL type
/// ordering (NULL < numeric < text < blob), with NULL remapped above blob when
/// the effective NULLS placement requires it. The whole key is bit-inverted for
/// DESC so a plain `u64` comparison applies the sort direction.
///
/// Invariant: `norm < other_norm` implies the full key comparison orders this
/// record first, so the sort comparator only falls back to the full (collation
/// and comparator aware) comparison when two normalized keys are equal. The
/// returned `decisive` flag is true when equal normalized keys additionally
/// prove the full keys are equal, letting the comparator skip the fallback.
fn normalized_first_key(
    values: &[ValueRef<'_>],
    key_info: &[KeyInfo],
    comparators: &[Option<SortComparator>],
) -> (u64, bool) {
    use crate::numeric::Numeric;
    let (Some(value), Some(key)) = (values.first(), key_info.first()) else {
        return (0, false);
    };
    if comparators.first().is_some_and(|c| c.is_some()) {
        // Custom ordering: the normalized key cannot mirror it.
        return (0, false);
    }
    let (norm, mut decisive) = match value {
        ValueRef::Null => {
            // Rank NULL above blobs when it must sort after non-NULL values in
            // the pre-inversion key space. With `nulls_order` unset the natural
            // rank is correct for ASC, and the DESC bit inversion below moves
            // NULL last, matching the reversed comparison.
            let rank_high = match (key.nulls_order, key.sort_order) {
                (None, _) => false,
                (Some(amphora_engine_parser::ast::NullsOrder::First), SortOrder::Asc) => false,
                (Some(amphora_engine_parser::ast::NullsOrder::First), SortOrder::Desc) => true,
                (Some(amphora_engine_parser::ast::NullsOrder::Last), SortOrder::Asc) => true,
                (Some(amphora_engine_parser::ast::NullsOrder::Last), SortOrder::Desc) => false,
            };
            (
                if rank_high {
                    4u64 << NORM_CLASS_SHIFT
                } else {
                    0
                },
                true,
            )
        }
        ValueRef::Numeric(n) => {
            // Map both integers and floats through the monotone f64 encoding so
            // cross-type comparisons stay ordered (rounding to nearest is
            // monotone). Equal-after-truncation pairs fall back to the exact
            // comparison; `decisive` only covers integers whose f64 form is
            // exact and injective after dropping the low 3 mantissa bits.
            let (f, exact) = match n {
                Numeric::Integer(i) => (*i as f64, i.unsigned_abs() < (1u64 << 49)),
                Numeric::Float(f) => (f64::from(*f), false),
            };
            let f = if f == 0.0 { 0.0 } else { f }; // collapse -0.0 with +0.0
            let bits = f.to_bits();
            let monotone = if bits >> 63 == 1 {
                !bits
            } else {
                bits | (1u64 << 63)
            };
            ((1u64 << NORM_CLASS_SHIFT) | (monotone >> 3), exact)
        }
        ValueRef::Text(t) => {
            if !matches!(key.collation, CollationSeq::Unset | CollationSeq::Binary) {
                // Non-binary collation: constant key, always full comparison.
                (2u64 << NORM_CLASS_SHIFT, false)
            } else {
                let bytes = t.value.as_bytes();
                (normalized_prefix(2, bytes), bytes.len() <= 7)
            }
        }
        ValueRef::Blob(b) => (normalized_prefix(3, b), b.len() <= 7),
    };
    decisive &= values.len() == 1 && key_info.len() == 1;
    (
        if key.sort_order == SortOrder::Desc {
            !norm
        } else {
            norm
        },
        decisive,
    )
}

/// Packs the first 7 bytes (big-endian) and a length capped at 8 into the
/// 61-bit payload. With equal prefixes the capped length orders a string
/// against its zero-padded extension correctly, and ties beyond the prefix
/// (both lengths >= 8) fall back to the full comparison.
fn normalized_prefix(class: u64, bytes: &[u8]) -> u64 {
    let mut prefix = [0u8; 8];
    let n = bytes.len().min(7);
    prefix[..n].copy_from_slice(&bytes[..n]);
    let p56 = u64::from_be_bytes(prefix) >> 8;
    (class << NORM_CLASS_SHIFT) | (p56 << 5) | (bytes.len().min(8) as u64)
}

#[derive(Debug, Clone, Copy)]
enum SortState {
    Start,
    Flush,
    InitHeap,
    Next,
}

#[derive(Debug, Clone, Copy)]
enum InsertState {
    Start,
    Insert,
}

#[derive(Debug, Clone, Copy)]
enum InitChunkHeapState {
    Start,
    PushChunk { chunk_idx: usize },
}

/// Amphora: a row a bounded sorter keeps, and when it arrived: rows that compare equal keep their
/// arrival order, as the stable sort of every row keeps it.
struct KeptRecord {
    record: Box<BoxedSortableRecord>,
    arrived: u64,
}

impl Ord for KeptRecord {
    fn cmp(&self, other: &Self) -> Ordering {
        self.record
            .cmp(&other.record)
            .then(self.arrived.cmp(&other.arrived))
    }
}

impl PartialOrd for KeptRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for KeptRecord {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for KeptRecord {}

/// Amphora: the rows a bounded sorter keeps: the first `limit` in sort order of those offered, in a
/// max-heap, so the worst of them is the one a new row must beat; then, sorted, in reverse output
/// order (served from the end, as `Sorter::records` are). Their payload bytes are charged to the
/// sorter's buffer (`Sorter::max_buffer_size`), the memory the whole sort may hold before it spills.
struct Kept {
    limit: usize,
    heap: BinaryHeap<KeptRecord>,
    arrived: u64,
    /// The payload bytes of the rows in `heap`.
    bytes: usize,
    sorted: Vec<KeptRecord>,
}

/// Amphora: what a bounded sorter did with a row it was offered.
#[derive(Debug, PartialEq, Eq)]
enum Offered {
    /// Kept, or dropped because `limit` kept rows order before it.
    Done,
    /// Keeping it would hold more payload bytes than the sorter's buffer may: nothing changed, and
    /// the sorter sorts every row from here on.
    OverBudget,
}

impl Kept {
    /// Offers `record`: kept if fewer than `limit` are, or if it orders before the worst kept one,
    /// which then goes, unless the kept rows' payload would then pass `budget` bytes. A row that
    /// can't be kept is dropped with no copy. An error (no memory for the copy) leaves the kept
    /// rows, their bytes and the arrival count as they were.
    fn offer(
        &mut self,
        record: &ImmutableRecord,
        budget: usize,
        key_len: usize,
        index_key_info: &Rc<Vec<KeyInfo>>,
        comparators: &Rc<Vec<Option<SortComparator>>>,
    ) -> Result<Offered> {
        let payload = record.get_payload();
        let mut held = self.bytes;
        let full = self.heap.len() >= self.limit;
        if full {
            let Some(worst) = self.heap.peek() else {
                return Ok(Offered::Done);
            };
            if !orders_before(record, key_len, index_key_info, comparators, &worst.record)? {
                self.arrived = self.arrived.saturating_add(1);
                return Ok(Offered::Done);
            }
            held = held
                .checked_sub(worst.record.record.get_payload().len())
                .ok_or_else(|| {
                    LimboError::InternalError(
                        "a bounded sorter holds fewer bytes than its worst row".to_string(),
                    )
                })?;
        }
        // A sum past usize::MAX bytes is past every budget.
        let Some(after) = held.checked_add(payload.len()) else {
            return Ok(Offered::OverBudget);
        };
        if after > budget {
            return Ok(Offered::OverBudget);
        }
        let mut copy = ImmutableRecord::new(payload.len())?;
        copy.start_serialization(payload)?;
        let record = Box::new(BoxedSortableRecord::new(
            copy,
            key_len,
            index_key_info.clone(),
            comparators.clone(),
        )?);
        // The heap's room is made before it changes: a full heap's pop frees a slot for the push.
        if full {
            self.heap.pop();
        } else {
            self.heap.try_reserve(1)?;
        }
        let arrived = self.arrived;
        self.arrived = self.arrived.saturating_add(1);
        self.heap.try_push(KeptRecord { record, arrived })?;
        self.bytes = after;
        Ok(Offered::Done)
    }

    /// The kept rows in the order they arrived, for a sort of every row to take in.
    fn into_arrival_order(self) -> Vec<KeptRecord> {
        let mut rows = self.heap.into_vec();
        rows.sort_unstable_by_key(|row| row.arrived);
        rows
    }
}

/// Amphora: whether `record`'s sort key orders strictly before `kept`'s, as the boxed records'
/// comparison orders them (a row tying with the worst kept row arrived later, so it doesn't).
fn orders_before(
    record: &ImmutableRecord,
    key_len: usize,
    index_key_info: &[KeyInfo],
    comparators: &[Option<SortComparator>],
    kept: &BoxedSortableRecord,
) -> Result<bool> {
    if kept.deserialization_error.is_some() {
        return Ok(false);
    }
    let mut values = Vec::try_with_capacity_ext(key_len)?;
    let mut iter = record.iter()?;
    for _ in 0..key_len {
        match iter.next() {
            Some(Ok(value)) => values.try_push(value)?,
            Some(Err(e)) => return Err(e),
            None => crate::bail_corrupt_error!("Not enough columns in record"),
        }
    }
    key_orders_before(&values, index_key_info, comparators, kept)
}

/// Amphora: whether the sort key `values` orders strictly before `kept`'s, as the boxed records'
/// comparison orders them.
fn key_orders_before(
    values: &[ValueRef],
    index_key_info: &[KeyInfo],
    comparators: &[Option<SortComparator>],
    kept: &BoxedSortableRecord,
) -> Result<bool> {
    if kept.deserialization_error.is_some() {
        return Ok(false);
    }
    let (norm_key, norm_decisive) = normalized_first_key(values, index_key_info, comparators);
    let ord = match norm_key.cmp(&kept.norm_key) {
        Ordering::Equal if norm_decisive && kept.norm_decisive => Ordering::Equal,
        Ordering::Equal => boxed_full_cmp(values, &kept.key_values, index_key_info, comparators),
        ord => ord,
    };
    Ok(ord == Ordering::Less)
}

pub struct Sorter {
    /// Arena allocator for records - provides fast bump allocation and bulk deallocation.
    /// All record data (payload bytes, key_values) is stored here for in-memory sorting.
    arena: Bump,
    /// Pointers to records allocated in the arena. Sorting moves only 8-byte pointers,
    /// which prevents high memmove costs during sorting.
    /// SAFETY: These pointers are valid as long as the arena hasn't been reset.
    records: Vec<NonNull<ArenaSortableRecord>>,
    /// The current record.
    current: Option<ImmutableRecord>,
    /// The number of values in the key.
    key_len: usize,
    /// The key info.
    pub index_key_info: Rc<Vec<KeyInfo>>,
    /// Per-column custom comparators for custom type ordering.
    /// When present, used instead of standard ValueRef comparison for that column.
    comparators: Rc<Vec<Option<SortComparator>>>,
    /// Sorted chunks stored on disk.
    chunks: Vec<SortedChunk>,
    /// The heap of records consumed from the chunks and their corresponding chunk index.
    chunk_heap: BinaryHeap<(Reverse<Box<BoxedSortableRecord>>, Reverse<usize>)>,
    /// The maximum size of the in-memory buffer in bytes before the records are flushed to a chunk file.
    max_buffer_size: usize,
    /// The current size of the in-memory buffer in bytes.
    current_buffer_size: usize,
    /// The minimum size of a chunk read buffer in bytes. The actual buffer size can be larger if the largest
    /// record in the buffer is larger than this value.
    min_chunk_read_buffer_size: usize,
    /// The maximum record payload size in the in-memory buffer.
    max_payload_size_in_buffer: usize,
    /// The IO object.
    io: Arc<dyn IO>,
    /// The temporary file for chunks.
    temp_file: Option<TempFile>,
    /// Offset where the next chunk will be placed in the `temp_file`
    next_chunk_offset: usize,
    /// State machine for [Sorter::sort]
    sort_state: SortState,
    /// State machine for [Sorter::insert]
    insert_state: InsertState,
    /// State machine for [Sorter::init_chunk_heap]
    init_chunk_heap_state: InitChunkHeapState,
    /// Pending IO completion along with the chunk index that needs to be retried after IO completes.
    pending_completion: Option<(Completion, usize)>,
    /// Temp storage mode (memory vs file) for spilled data
    temp_store: crate::TempStore,
    /// Amphora: the rows kept when the reader takes only some (decision 5), else None.
    kept: Option<Kept>,
    /// Amphora: whether the first insert has decided `kept`.
    limit_decided: bool,
    /// Amphora (PL.13, lane replan-5): every row put in, kept or not, in memory or spilled.
    inserted: u64,
    /// Amphora (QT.5): the rows the last in-memory sort ordered and the nanoseconds it took, for
    /// the database's learned sort cost (`take_in_memory_sort`).
    in_memory_sort: Option<(usize, f64)>,
}

impl Sorter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        order: &[SortOrder],
        collations: Vec<CollationSeq>,
        nulls_orders: Vec<Option<amphora_engine_parser::ast::NullsOrder>>,
        comparators: Vec<Option<SortComparator>>,
        max_buffer_size_bytes: usize,
        min_chunk_read_buffer_size_bytes: usize,
        io: Arc<dyn IO>,
        temp_store: crate::TempStore,
    ) -> Result<Self> {
        turso_assert_eq!(order.len(), collations.len());
        let index_key_info = order
            .iter()
            .zip(collations)
            .zip(nulls_orders)
            .map(|((order, collation), nulls)| KeyInfo {
                sort_order: *order,
                collation,
                nulls_order: nulls,
            })
            .try_collect()?;
        let this = Self {
            arena: Bump::new(),
            records: vec![],
            current: None,
            key_len: order.len(),
            index_key_info: Rc::new(index_key_info),
            comparators: Rc::new(comparators),
            chunks: vec![],
            chunk_heap: TursoAllocExt::new(),
            max_buffer_size: max_buffer_size_bytes,
            current_buffer_size: 0,
            min_chunk_read_buffer_size: min_chunk_read_buffer_size_bytes,
            max_payload_size_in_buffer: 0,
            io,
            temp_file: None,
            next_chunk_offset: 0,
            sort_state: SortState::Start,
            insert_state: InsertState::Start,
            init_chunk_heap_state: InitChunkHeapState::Start,
            pending_completion: None,
            temp_store,
            kept: None,
            limit_decided: false,
            inserted: 0,
            in_memory_sort: None,
        };
        Ok(this)
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
            && self.chunks.is_empty()
            && self
                .kept
                .as_ref()
                .is_none_or(|kept| kept.heap.is_empty() && kept.sorted.is_empty())
    }

    /// Amphora: keeps only the first `limit` rows in sort order from here on (decision 5), if no
    /// row is in yet; asked before each insert, decided at the first. The kept rows' payload is
    /// charged to the sorter's buffer: a row that would take it past `max_buffer_size` ends the
    /// keeping, and every row kept and to come is sorted as it would have been without a limit.
    pub fn limit_to(&mut self, limit: Option<usize>) {
        if self.limit_decided {
            return;
        }
        self.limit_decided = true;
        if let Some(limit) = limit.filter(|&l| l > 0) {
            if self.records.is_empty() && self.chunks.is_empty() {
                self.kept = Some(Kept {
                    limit,
                    heap: BinaryHeap::new(),
                    arrived: 0,
                    bytes: 0,
                    sorted: Vec::new(),
                });
            }
        }
    }

    /// Amphora: whether a row whose sort key is `key` would be dropped (decision 5): the sorter
    /// keeps only its limit's rows, holds that many, and `key` doesn't order before the worst of
    /// them. A dropped row counts as offered, as `insert` counts one.
    pub fn rejects(&mut self, key: &[ValueRef]) -> Result<bool> {
        let Some(kept) = self.kept.as_mut() else {
            return Ok(false);
        };
        if kept.heap.len() < kept.limit {
            return Ok(false);
        }
        let Some(worst) = kept.heap.peek() else {
            return Ok(false);
        };
        if key.len() != self.key_len {
            return Err(LimboError::InternalError(format!(
                "a sort key of {} values offered to a sorter of {}",
                key.len(),
                self.key_len
            )));
        }
        if key_orders_before(key, &self.index_key_info, &self.comparators, &worst.record)? {
            return Ok(false);
        }
        kept.arrived = kept.arrived.saturating_add(1);
        self.inserted = self.inserted.saturating_add(1);
        Ok(true)
    }

    pub const fn has_more(&self) -> bool {
        self.current.is_some()
    }

    /// Amphora (PL.13, lane replan-5): the rows put in so far, whether kept, held or spilled.
    pub fn inserted(&self) -> u64 {
        self.inserted
    }

    /// Amphora (QT.5): the rows the last in-memory sort ordered and the nanoseconds it took, once.
    pub fn take_in_memory_sort(&mut self) -> Option<(usize, f64)> {
        self.in_memory_sort.take()
    }

    // We do the sorting here since this is what is called by the SorterSort instruction
    pub fn sort(&mut self) -> IOResultOr<()> {
        loop {
            match self.sort_state {
                SortState::Start => {
                    if let Some(kept) = self.kept.as_mut() {
                        // The kept rows in output order, last first: served from the end.
                        let mut rows = std::mem::take(&mut kept.heap).into_vec();
                        rows.sort_unstable();
                        rows.reverse();
                        kept.sorted = rows;
                        self.sort_state = SortState::Next;
                    } else if self.chunks.is_empty() {
                        // Sort ascending then reverse - we pop from end so this gives ascending output.
                        // NOTE: We can't just sort descending because stable sort preserves insertion
                        // order for equal elements, and descending sort doesn't reverse equal elements.
                        // SAFETY: All pointers in records are valid (arena hasn't been reset).
                        let started = std::time::Instant::now();
                        self.records
                            .sort_by(|a, b| unsafe { a.as_ref().cmp(b.as_ref()) });
                        self.in_memory_sort =
                            Some((self.records.len(), started.elapsed().as_nanos() as f64));
                        self.records.reverse();
                        self.sort_state = SortState::Next;
                    } else {
                        self.sort_state = SortState::Flush;
                    }
                }
                SortState::Flush => {
                    self.sort_state = SortState::InitHeap;
                    if let Some(c) = self.flush()? {
                        io_yield_one!(c);
                    }
                }
                SortState::InitHeap => {
                    // Check for write errors before proceeding
                    if self.chunks.iter().any(|chunk| {
                        matches!(*chunk.io_state.read(), SortedChunkIOState::WriteError)
                    }) {
                        return Err(CompletionError::IOError(
                            std::io::ErrorKind::WriteZero,
                            "sorter write",
                        )
                        .into());
                    }
                    turso_assert!(
                        !self.chunks.iter().any(|chunk| {
                            matches!(*chunk.io_state.read(), SortedChunkIOState::WaitingForWrite)
                        }),
                        "chunks should been written"
                    );
                    return_if_io!(self.init_chunk_heap());
                    self.sort_state = SortState::Next;
                }
                SortState::Next => {
                    return_if_io!(self.next());
                    self.sort_state = SortState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> IOResultOr<()> {
        if let Some(kept) = self.kept.as_mut() {
            self.current = kept.sorted.pop().map(|kept| kept.record.record);
            return Ok(IOResult::Done(()));
        }
        if self.chunks.is_empty() {
            match self.records.pop() {
                Some(ptr) => {
                    // SAFETY: ptr is valid - arena hasn't been reset yet.
                    let arena_record = unsafe { ptr.as_ref() };
                    let payload = arena_record.payload();

                    match &mut self.current {
                        Some(record) => {
                            record.invalidate();
                            record.start_serialization(payload)?;
                        }
                        None => {
                            self.current = Some(arena_record.to_immutable_record()?);
                        }
                    }

                    if self.records.is_empty() {
                        self.arena.reset();
                    }
                }
                None => self.current = None,
            }
        } else {
            // Serve from sorted chunk files
            match return_if_io!(self.next_from_chunk_heap()) {
                Some(boxed_record) => {
                    if let Some(ref error) = boxed_record.deserialization_error {
                        return Err(error.clone().into());
                    }
                    let payload = boxed_record.record.get_payload();
                    match &mut self.current {
                        Some(record) => {
                            record.invalidate();
                            record.start_serialization(payload)?;
                        }
                        None => {
                            self.current = Some(boxed_record.record);
                        }
                    }
                }
                None => self.current = None,
            }
        }
        Ok(IOResult::Done(()))
    }

    pub const fn record(&self) -> Option<&ImmutableRecord> {
        self.current.as_ref()
    }

    /// Moves the current record out of the sorter, seeding the next
    /// [Sorter::next] call with `spent`'s allocation. This lets SorterData
    /// transfer records to a register with no allocation or payload copy.
    pub fn take_current(&mut self, spent: RecordBuf) -> Option<ImmutableRecord> {
        let current = self.current.take();
        if current.is_some() {
            self.current = Some(ImmutableRecord::from_buf(spent));
        }
        current
    }

    pub fn insert(&mut self, record: &ImmutableRecord) -> IOResultOr<()> {
        if matches!(self.insert_state, InsertState::Start) {
            if let Some(kept) = self.kept.as_mut() {
                match kept.offer(
                    record,
                    self.max_buffer_size,
                    self.key_len,
                    &self.index_key_info,
                    &self.comparators,
                )? {
                    Offered::Done => {
                        self.inserted = self.inserted.saturating_add(1);
                        return Ok(IOResult::Done(()));
                    }
                    Offered::OverBudget => self.unbound()?,
                }
            }
        }
        let payload_size = record.get_payload().len();
        loop {
            match self.insert_state {
                InsertState::Start => {
                    self.insert_state = InsertState::Insert;
                    // A sum past usize::MAX bytes is past every buffer.
                    if self
                        .current_buffer_size
                        .checked_add(payload_size)
                        .is_none_or(|after| after > self.max_buffer_size)
                    {
                        if let Some(c) = self.flush()? {
                            if !c.succeeded() {
                                io_yield_one!(c);
                            }
                        }
                        // Check for write errors immediately after flush completes
                        if self.chunks.iter().any(|chunk| {
                            matches!(*chunk.io_state.read(), SortedChunkIOState::WriteError)
                        }) {
                            return Err(CompletionError::IOError(
                                std::io::ErrorKind::WriteZero,
                                "sorter write",
                            )
                            .into());
                        }
                    }
                }
                InsertState::Insert => {
                    self.hold(record)?;
                    self.insert_state = InsertState::Start;
                    self.inserted = self.inserted.saturating_add(1);
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Puts `record` in the in-memory buffer the whole sort orders.
    fn hold(&mut self, record: &ImmutableRecord) -> Result<()> {
        let payload_size = record.get_payload().len();
        let sortable_record = ArenaSortableRecord::new(
            &self.arena,
            record,
            self.key_len,
            &self.index_key_info,
            &self.comparators,
        )?;
        let record_ref = self.arena.try_alloc(sortable_record)?;
        // SAFETY: try_alloc returns a valid, aligned, non-null pointer.
        self.records.try_push(NonNull::from(record_ref))?;
        self.current_buffer_size = self
            .current_buffer_size
            .checked_add(payload_size)
            .ok_or_else(|| {
                LimboError::InternalError("a sorter's buffer passed usize::MAX bytes".to_string())
            })?;
        self.max_payload_size_in_buffer = self.max_payload_size_in_buffer.max(payload_size);
        Ok(())
    }

    /// Amphora: stops keeping only the limit's rows (decision 5): the kept rows, within the
    /// buffer's bytes, move into it in the order they arrived, so the whole sort orders ties as it
    /// would have, and every later row is sorted with them, spilling to files past the buffer.
    fn unbound(&mut self) -> Result<()> {
        let Some(kept) = self.kept.take() else {
            return Ok(());
        };
        for row in kept.into_arrival_order() {
            self.hold(&row.record.record)?;
        }
        Ok(())
    }

    fn init_chunk_heap(&mut self) -> IOResultOr<()> {
        match self.init_chunk_heap_state {
            InitChunkHeapState::Start => {
                turso_assert!(self.records.is_empty());
                self.records = vec![];
                self.arena = Bump::new();
                let read_buffer_size = self.max_buffer_size / self.chunks.len();
                self.chunk_heap.try_reserve(self.chunks.len())?;
                for chunk in self.chunks.iter_mut() {
                    chunk.grow_buffer(read_buffer_size)?;
                }
                let mut group = CompletionGroup::new(|_| {});
                for chunk in self.chunks.iter_mut() {
                    if let Err(e) = chunk.read(Some(&mut group)) {
                        tracing::error!("Failed to read chunk: {e}");
                        group.cancel();
                        self.io.drain_completions(group.completions())?;
                        return Err(e.into());
                    }
                }
                self.init_chunk_heap_state = InitChunkHeapState::PushChunk { chunk_idx: 0 };
                let completion = group.build();
                io_yield_one!(completion);
            }
            InitChunkHeapState::PushChunk { mut chunk_idx } => {
                // Make sure all chunks read at least one record into their buffer.
                turso_assert!(
                    !self.chunks.iter().any(|chunk| matches!(
                        *chunk.io_state.read(),
                        SortedChunkIOState::WaitingForRead
                    )),
                    "chunks should have been read"
                );
                while chunk_idx < self.chunks.len() {
                    if let Some(completion) = self.push_to_chunk_heap(chunk_idx)? {
                        io_yield_one!(completion);
                    }
                    chunk_idx += 1;
                    self.init_chunk_heap_state = InitChunkHeapState::PushChunk { chunk_idx };
                }
                self.init_chunk_heap_state = InitChunkHeapState::Start;
                Ok(IOResult::Done(()))
            }
        }
    }

    /// Returns the next record from the chunk heap in sorted order.
    ///
    /// The heap contains at most one record per chunk. When we pop a record, we try to refill
    /// from that chunk. If IO is needed, we store it in `pending_completion` and wait for it
    /// on the next call before popping again - this ensures all non-exhausted chunks have
    /// a record in the heap before we decide which is smallest.
    fn next_from_chunk_heap(&mut self) -> IOResultOr<Option<Box<BoxedSortableRecord>>> {
        // If there is a pending IO, we must wait for it before popping from the heap,
        // otherwise we might return records out of order.
        while let Some((completion, chunk_idx)) = self.pending_completion.take() {
            if !completion.succeeded() {
                // IO not complete - put it back and yield
                self.pending_completion = Some((completion.clone(), chunk_idx));
                return Ok(IOResult::IO(IOCompletions(completion)));
            }
            // IO completed - push result to heap and retry
            if let Some(c) = self.push_to_chunk_heap(chunk_idx)? {
                self.pending_completion = Some((c, chunk_idx));
            }
        }

        // No pending IO - safe to pop from heap
        if let Some((next_record, Reverse(chunk_idx))) = self.chunk_heap.pop() {
            if let Some(c) = self.push_to_chunk_heap(chunk_idx)? {
                self.pending_completion = Some((c, chunk_idx));
            }
            return Ok(IOResult::Done(Some(next_record.0)));
        }

        // Heap empty and no pending IO - sorter exhausted
        Ok(IOResult::Done(None))
    }

    /// Pushes the next record of chunk `chunk_idx` onto the heap. If the
    /// chunk needs a read first, the read's completion is returned.
    fn push_to_chunk_heap(&mut self, chunk_idx: usize) -> Result<Option<Completion>> {
        let chunk = &mut self.chunks[chunk_idx];

        match chunk.next()? {
            ChunkNextResult::Done(Some(record)) => {
                self.chunk_heap.try_push((
                    Reverse(Box::new(BoxedSortableRecord::new(
                        record,
                        self.key_len,
                        self.index_key_info.clone(),
                        self.comparators.clone(),
                    )?)),
                    Reverse(chunk_idx),
                ))?;
                Ok(None)
            }
            ChunkNextResult::Done(None) => Ok(None),
            ChunkNextResult::IO(io) => Ok(Some(io)),
        }
    }

    fn flush(&mut self) -> Result<Option<Completion>> {
        if self.records.is_empty() {
            // Dummy completion to not complicate logic handling
            return Ok(None);
        }

        // SAFETY: All pointers are valid (arena not reset).
        self.records
            .sort_by(|a, b| unsafe { a.as_ref().cmp(b.as_ref()) });

        let chunk_file = match &self.temp_file {
            Some(temp_file) => temp_file.file.clone(),
            None => {
                let temp_file = TempFile::with_temp_store(&self.io, self.temp_store)?;
                let chunk_file = temp_file.file.clone();
                self.temp_file = Some(temp_file);
                chunk_file
            }
        };

        // Make sure the chunk buffer size can fit the largest record and its size varint.
        let chunk_buffer_size = self
            .min_chunk_read_buffer_size
            .max(self.max_payload_size_in_buffer + 9);

        let mut chunk_size = 0;
        // Pre-compute varint lengths for record sizes to determine the total buffer size.
        // SAFETY: All pointers are valid because they are allocated in the arena,
        // and the arena hasn't been reset.
        let mut record_size_lengths = Vec::try_with_capacity_ext(self.records.len())?;
        for ptr in self.records.iter() {
            let record_size = unsafe { ptr.as_ref().payload().len() };
            let size_len = varint_len(record_size as u64);
            // Enough space was preallocated to `push` instead of `try_push`
            record_size_lengths.push(size_len);
            chunk_size += size_len + record_size;
        }

        let mut chunk = SortedChunk::new(chunk_file, self.next_chunk_offset, chunk_buffer_size)?;
        let c = chunk.write(&self.records, record_size_lengths, chunk_size)?;
        self.chunks.try_push(chunk)?;

        self.records.clear();
        self.arena.reset();

        self.current_buffer_size = 0;
        self.max_payload_size_in_buffer = 0;
        // increase offset start for next chunk
        self.next_chunk_offset += chunk_size;

        Ok(Some(c))
    }
}

#[derive(Debug, Clone, Copy)]
enum NextState {
    Start,
    Finish,
}

/// A sorted chunk represents a portion of sorted data that has been written to disk
/// during external merge sort. When the in-memory buffer fills up, records are sorted
/// and flushed to a chunk file. During the merge phase, chunks are read back and merged
/// using a heap to produce the final sorted output.
///
/// # Buffer management
///
/// The chunk uses a read buffer (`buffer`) to read data from disk. The buffer
/// has two relevant sizes:
/// - `buffer.len()` (capacity): The total allocated size of the buffer. It is set at
///   creation and can only grow with [SortedChunk::grow_buffer] before the first read.
/// - `buffer_len`: The amount of valid data currently in the buffer (0 to capacity)
///
/// The difference `buffer.len() - buffer_len` is the free space available for reading
/// more data from disk.
///
/// # Reading progress
///
/// - `chunk_size`: Total bytes of this chunk on disk (set when chunk is written)
/// - `total_bytes_read`: Cumulative bytes read from disk so far (0 to chunk_size)
///
/// The difference `chunk_size - total_bytes_read` is the remaining data on disk that
/// hasn't been read yet. When `total_bytes_read == chunk_size`, we've read all data.
///
/// # Record parsing
///
/// Data flows: disk -> buffer -> records -> caller
///
/// 1. `read()` fills `buffer` from disk, updates `total_bytes_read`
/// 2. `next()` parses records from `buffer` into `records` vec, updates `buffer_len`
/// 3. `next()` returns records one at a time from `records`
///
/// Incomplete records at the end of the buffer are kept (buffer compacted) until
/// more data is read to complete them.
struct SortedChunk {
    /// The file containing the chunk data.
    file: Arc<dyn File>,
    /// Byte offset where this chunk starts in the file.
    start_offset: u64,
    /// Total size of this chunk in bytes (set during write, used to detect EOF during read).
    chunk_size: usize,
    /// Buffer for reading data from disk. The capacity (`buffer.len()`) does not change
    /// once reading starts; use `buffer_len` for the amount of valid data.
    buffer: Arc<RwLock<Vec<u8>>>,
    /// Amount of valid (unparsed) data in `buffer`, from index 0 to buffer_len.
    /// This is separate from buffer.len() because we reuse the same allocation.
    buffer_len: Arc<atomic::AtomicUsize>,
    /// Records parsed from the buffer, waiting to be returned by `next()`.
    /// Stored in reverse order so we can efficiently pop from the end.
    records: Vec<ImmutableRecord>,
    /// Current async IO state (None, WaitingForRead, ReadComplete, ReadEOF, etc).
    io_state: Arc<RwLock<SortedChunkIOState>>,
    /// Cumulative bytes read from disk. When this equals `chunk_size`, we've read everything.
    total_bytes_read: Arc<atomic::AtomicUsize>,
    /// State machine for the `next()` method.
    next_state: NextState,
}

enum ChunkNextResult {
    Done(Option<ImmutableRecord>),
    IO(Completion),
}

impl SortedChunk {
    fn new(file: Arc<dyn File>, start_offset: usize, buffer_size: usize) -> Result<Self> {
        Ok(Self {
            file,
            start_offset: start_offset as u64,
            chunk_size: 0,
            buffer: Arc::new(RwLock::new(try_vec![0; buffer_size]?)),
            buffer_len: Arc::new(atomic::AtomicUsize::new(0)),
            records: vec![],
            io_state: Arc::new(RwLock::new(SortedChunkIOState::None)),
            total_bytes_read: Arc::new(atomic::AtomicUsize::new(0)),
            next_state: NextState::Start,
        })
    }

    fn buffer_len(&self) -> usize {
        self.buffer_len.load(atomic::Ordering::SeqCst)
    }

    /// Grows the read buffer to `size` bytes, but never past the size of the
    /// chunk. Must be called before the first read.
    fn grow_buffer(&mut self, size: usize) -> Result<()> {
        turso_assert_eq!(self.total_bytes_read.load(atomic::Ordering::SeqCst), 0);
        let size = size.min(self.chunk_size);
        let mut buffer = self.buffer.write();
        if size > buffer.len() {
            let additional = size - buffer.len();
            buffer.try_reserve_exact(additional)?;
            buffer.resize(size, 0);
        }
        Ok(())
    }

    fn set_buffer_len(&self, len: usize) {
        self.buffer_len.store(len, atomic::Ordering::SeqCst);
    }

    /// Returns the next record from this chunk, or None if exhausted.
    ///
    /// May return `ChunkNextResult::IO` if async IO is needed, in which case
    /// the caller should wait for the completion and call `next()` again.
    ///
    /// Internally manages a two-phase state machine:
    /// - `Start`: Parse records from buffer, issue prefetch read if needed
    /// - `Finish`: Return the next parsed record
    fn next(&mut self) -> Result<ChunkNextResult> {
        loop {
            match self.next_state {
                NextState::Start => {
                    let mut buffer_len = self.buffer_len();
                    if self.records.is_empty() && buffer_len == 0 {
                        return Ok(ChunkNextResult::Done(None));
                    }

                    if self.records.is_empty() {
                        let mut buffer_ref = self.buffer.write();
                        let buffer = buffer_ref.as_mut_slice();
                        let mut buffer_offset = 0;
                        while buffer_offset < buffer_len {
                            // Extract records from the buffer until we run out of the buffer or we hit an incomplete record.
                            let (record_size, bytes_read) =
                                match read_varint(&buffer[buffer_offset..buffer_len]) {
                                    Ok((record_size, bytes_read)) => {
                                        (record_size as usize, bytes_read)
                                    }
                                    Err(LimboError::Corrupt(_))
                                        if *self.io_state.read() != SortedChunkIOState::ReadEOF =>
                                    {
                                        // Failed to decode a partial varint.
                                        break;
                                    }
                                    Err(e) => {
                                        return Err(e);
                                    }
                                };
                            if record_size > buffer_len - (buffer_offset + bytes_read) {
                                if *self.io_state.read() == SortedChunkIOState::ReadEOF {
                                    crate::bail_corrupt_error!("Incomplete record");
                                }
                                break;
                            }
                            buffer_offset += bytes_read;

                            let mut record = ImmutableRecord::new(record_size)?;
                            record.start_serialization(
                                &buffer[buffer_offset..buffer_offset + record_size],
                            )?;
                            buffer_offset += record_size;

                            self.records.try_push(record)?;
                        }
                        if buffer_offset < buffer_len {
                            buffer.copy_within(buffer_offset..buffer_len, 0);
                            buffer_len -= buffer_offset;
                        } else {
                            buffer_len = 0;
                        }
                        self.set_buffer_len(buffer_len);

                        self.records.reverse();
                    }

                    self.next_state = NextState::Finish;
                    // Prefetch: if down to last record, try to read more data into the buffer.
                    if self.records.len() == 1
                        && *self.io_state.read() != SortedChunkIOState::ReadEOF
                    {
                        if let Some(c) = self.read(None)? {
                            if !c.succeeded() {
                                return Ok(ChunkNextResult::IO(c));
                            }
                        }
                    }
                }
                NextState::Finish => {
                    self.next_state = NextState::Start;
                    return Ok(ChunkNextResult::Done(self.records.pop()));
                }
            }
        }
    }

    /// Issues an async read to fill the buffer with more data from the chunk file.
    ///
    /// Reads up to `min(free_buffer_space, remaining_chunk_bytes)` bytes. Returns `None`
    /// if there's no room in the buffer or no data left to read (no IO issued).
    ///
    /// On completion, appends data to `buffer` and updates `buffer_len` and `total_bytes_read`.
    /// Reads more of the chunk file into the buffer. The read is added to
    /// `group`, when given, before it is submitted.
    fn read(&mut self, group: Option<&mut CompletionGroup>) -> Result<Option<Completion>> {
        let free_buffer_space = self.buffer.read().len() - self.buffer_len();
        let remaining_chunk_bytes =
            self.chunk_size - self.total_bytes_read.load(atomic::Ordering::SeqCst);
        let read_buffer_size = free_buffer_space.min(remaining_chunk_bytes);

        // If there's no room in the buffer or nothing left to read, skip the read.
        if read_buffer_size == 0 {
            if remaining_chunk_bytes == 0 {
                // No more data in the chunk file.
                *self.io_state.write() = SortedChunkIOState::ReadEOF;
            }
            return Ok(None);
        }

        *self.io_state.write() = SortedChunkIOState::WaitingForRead;

        let read_buffer = Buffer::new_temporary(read_buffer_size);
        let read_buffer_ref = Arc::new(read_buffer);

        let chunk_io_state_copy = self.io_state.clone();
        let stored_buffer_copy = self.buffer.clone();
        let stored_buffer_len_copy = self.buffer_len.clone();
        let total_bytes_read_copy = self.total_bytes_read.clone();
        let read_complete = Box::new(move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
            let Ok((buf, bytes_read)) = res else {
                return None;
            };
            let read_buf = buf.as_slice();

            let bytes_read = bytes_read as usize;
            if bytes_read == 0 {
                *chunk_io_state_copy.write() = SortedChunkIOState::ReadEOF;
                return None;
            }
            *chunk_io_state_copy.write() = SortedChunkIOState::ReadComplete;

            let mut stored_buf_ref = stored_buffer_copy.write();
            let stored_buf = stored_buf_ref.as_mut_slice();
            let mut stored_buf_len = stored_buffer_len_copy.load(atomic::Ordering::SeqCst);

            stored_buf[stored_buf_len..stored_buf_len + bytes_read]
                .copy_from_slice(&read_buf[..bytes_read]);
            stored_buf_len += bytes_read;

            stored_buffer_len_copy.store(stored_buf_len, atomic::Ordering::SeqCst);
            total_bytes_read_copy.fetch_add(bytes_read, atomic::Ordering::SeqCst);
            None
        });

        let c = Completion::new_read(read_buffer_ref, read_complete);
        if let Some(group) = group {
            group.add(&c);
        }
        let c = self.file.pread(
            self.start_offset + self.total_bytes_read.load(atomic::Ordering::SeqCst) as u64,
            c,
        )?;
        Ok(Some(c))
    }

    fn write(
        &mut self,
        records: &[NonNull<ArenaSortableRecord>],
        record_size_lengths: Vec<usize>,
        chunk_size: usize,
    ) -> Result<Completion> {
        turso_assert_eq!(*self.io_state.read(), SortedChunkIOState::None);
        *self.io_state.write() = SortedChunkIOState::WaitingForWrite;
        self.chunk_size = chunk_size;

        let buffer = Buffer::new_temporary(self.chunk_size);

        let mut buf_pos = 0;
        let buf = buffer.as_mut_slice();
        for (ptr, size_len) in records.iter().zip(record_size_lengths) {
            // SAFETY: All pointers are valid (arena not reset).
            let payload = unsafe { ptr.as_ref().payload() };
            // Write the record size varint.
            write_varint(&mut buf[buf_pos..buf_pos + size_len], payload.len() as u64);
            buf_pos += size_len;
            // Write the record payload.
            buf[buf_pos..buf_pos + payload.len()].copy_from_slice(payload);
            buf_pos += payload.len();
        }

        let buffer_ref = Arc::new(buffer);

        let buffer_ref_copy = buffer_ref.clone();
        let chunk_io_state_copy = self.io_state.clone();
        let write_complete = Box::new(move |res: Result<i32, CompletionError>| {
            let Ok(bytes_written) = res else {
                *chunk_io_state_copy.write() = SortedChunkIOState::WriteError;
                return;
            };
            let buf_len = buffer_ref_copy.len();
            if bytes_written < buf_len as i32 {
                tracing::error!("wrote({bytes_written}) less than expected({buf_len})");
                *chunk_io_state_copy.write() = SortedChunkIOState::WriteError;
            } else {
                *chunk_io_state_copy.write() = SortedChunkIOState::WriteComplete;
            }
        });

        let c = Completion::new_write(write_complete);
        let c = self.file.pwrite(self.start_offset, buffer_ref, c)?;
        Ok(c)
    }
}

/// Record for in-memory sorting. All data lives in the arena, so no Drop is needed.
struct ArenaSortableRecord {
    /// Payload bytes in arena. Using NonNull avoids lifetime issues with
    /// self-referential struct (key_values points into this payload).
    payload: NonNull<[u8]>,
    /// Pre-computed key values in arena. Points into `payload`.
    key_values: NonNull<[ValueRef<'static>]>,
    /// Shared KeyInfo owned by Sorter. Avoids Rc refcount overhead that would
    /// leak when arena.reset() skips Drop.
    index_key_info: NonNull<[KeyInfo]>,
    /// Shared comparators owned by Sorter. Same safety model as index_key_info.
    comparators: NonNull<[Option<SortComparator>]>,
    /// Order-preserving prefix of the first key column; see [normalized_first_key].
    norm_key: u64,
    /// True when equal `norm_key`s prove the full keys are equal.
    norm_decisive: bool,
}

impl ArenaSortableRecord {
    fn new(
        arena: &Bump,
        record: &ImmutableRecord,
        key_len: usize,
        index_key_info: &[KeyInfo],
        comparators: &[Option<SortComparator>],
    ) -> Result<Self> {
        let payload = arena.try_alloc_slice_copy(record.get_payload())?;

        let mut payload_iter = ValueIterator::new(payload)?;

        let mut key_values = bumpalo::collections::Vec::new_in(arena);
        key_values.try_reserve(key_len)?;
        for _ in 0..key_len {
            let value = match payload_iter.next() {
                Some(Ok(v)) => v,
                Some(Err(e)) => return Err(e),
                None => crate::bail_corrupt_error!("Not enough columns in record"),
            };
            // SAFETY: value borrows from payload which is in the arena and outlives this struct.
            let value: ValueRef<'static> = unsafe { std::mem::transmute(value) };
            key_values.push(value);
        }

        let key_values = key_values.into_bump_slice();
        let (norm_key, norm_decisive) =
            normalized_first_key(key_values, index_key_info, comparators);
        Ok(Self {
            payload: NonNull::from(payload),
            key_values: NonNull::from(key_values),
            index_key_info: NonNull::from(index_key_info),
            comparators: NonNull::from(comparators),
            norm_key,
            norm_decisive,
        })
    }

    #[inline]
    const fn key_values(&self) -> &[ValueRef<'static>] {
        // SAFETY: valid from construction, arena not reset
        unsafe { self.key_values.as_ref() }
    }

    #[inline]
    const fn payload(&self) -> &[u8] {
        // SAFETY: valid from construction, arena not reset
        unsafe { self.payload.as_ref() }
    }

    /// Create an ImmutableRecord by copying payload bytes out of the arena.
    fn to_immutable_record(&self) -> Result<ImmutableRecord> {
        let payload = self.payload();
        let mut record = ImmutableRecord::new(payload.len())?;
        record.start_serialization(payload)?;
        Ok(record)
    }
}

impl ArenaSortableRecord {
    /// Full key comparison; only reached when the normalized keys tie.
    fn full_cmp(&self, other: &Self) -> Ordering {
        let self_values = self.key_values();
        let other_values = other.key_values();
        // SAFETY: index_key_info and comparators point to Sorter-owned data that outlives all records.
        let index_key_info = unsafe { self.index_key_info.as_ref() };
        let comparators = unsafe { self.comparators.as_ref() };

        for (i, ((&self_val, &other_val), key_info)) in self_values
            .iter()
            .zip(other_values.iter())
            .zip(index_key_info.iter())
            .enumerate()
        {
            let cmp = if let Some(Some(comparator)) = comparators.get(i) {
                let base =
                    comparator(&self_val, &other_val).expect("Memory allocation failed here");
                cmp_with_sort(base, &self_val, &other_val, key_info)
            } else {
                cmp_in_column(&self_val, &other_val, key_info)
            };
            if cmp != Ordering::Equal {
                return cmp;
            }
        }

        Ordering::Equal
    }
}

impl Ord for ArenaSortableRecord {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match self.norm_key.cmp(&other.norm_key) {
            Ordering::Equal if self.norm_decisive && other.norm_decisive => Ordering::Equal,
            Ordering::Equal => self.full_cmp(other),
            ord => ord,
        }
    }
}

impl PartialOrd for ArenaSortableRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ArenaSortableRecord {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ArenaSortableRecord {}

/// Heap-allocated record for external merge sort. Used when records are read
/// back from chunk files. Normal Drop semantics apply.
struct BoxedSortableRecord {
    record: ImmutableRecord,
    key_values: Vec<ValueRef<'static>>,
    index_key_info: Rc<Vec<KeyInfo>>,
    comparators: Rc<Vec<Option<SortComparator>>>,
    deserialization_error: Option<LimboError>,
    /// Order-preserving prefix of the first key column; see [normalized_first_key].
    norm_key: u64,
    /// True when equal `norm_key`s prove the full keys are equal.
    norm_decisive: bool,
}

impl BoxedSortableRecord {
    fn new(
        record: ImmutableRecord,
        key_len: usize,
        index_key_info: Rc<Vec<KeyInfo>>,
        comparators: Rc<Vec<Option<SortComparator>>>,
    ) -> Result<Self> {
        let mut value_iterator = record.iter()?;
        let mut key_values = Vec::try_with_capacity_ext(key_len)?;
        let mut deserialization_error = None;

        for _ in 0..key_len {
            match value_iterator.next() {
                Some(Ok(value)) => {
                    // SAFETY: value points into record which lives as long as this struct
                    let value: ValueRef<'static> = unsafe { std::mem::transmute(value) };
                    key_values
                        .push_within_capacity(value)
                        .expect("sort key vector was preallocated");
                }
                Some(Err(err)) => {
                    mark_unlikely();
                    deserialization_error = Some(err);
                    break;
                }
                None => {
                    mark_unlikely();
                    deserialization_error = Some(LimboError::Corrupt(
                        "Not enough columns in record".to_string(),
                    ));
                    break;
                }
            }
        }

        let (norm_key, norm_decisive) =
            normalized_first_key(&key_values, &index_key_info, &comparators);
        Ok(Self {
            record,
            key_values,
            index_key_info,
            comparators,
            deserialization_error,
            norm_key,
            norm_decisive,
        })
    }
}

impl BoxedSortableRecord {
    /// Full key comparison; only reached when the normalized keys tie.
    fn full_cmp(&self, other: &Self) -> Ordering {
        boxed_full_cmp(
            &self.key_values,
            &other.key_values,
            &self.index_key_info,
            &self.comparators,
        )
    }
}

/// The boxed records' full key comparison, of two keys' values.
fn boxed_full_cmp(
    self_values: &[ValueRef],
    other_values: &[ValueRef],
    index_key_info: &[KeyInfo],
    comparators: &[Option<SortComparator>],
) -> Ordering {
    for (i, ((&self_val, &other_val), key_info)) in self_values
        .iter()
        .zip(other_values.iter())
        .zip(index_key_info.iter())
        .enumerate()
    {
        let cmp = if let Some(Some(comparator)) = comparators.get(i) {
            comparator(&self_val, &other_val).expect("Memory allocation failed here")
        } else {
            match (self_val, other_val) {
                (ValueRef::Text(left), ValueRef::Text(right)) => {
                    key_info.collation.compare_strings(&left, &right)
                }
                _ => self_val.partial_cmp(&other_val).unwrap_or(Ordering::Equal),
            }
        };
        let cmp = cmp_with_sort(cmp, &self_val, &other_val, key_info);
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

impl Ord for BoxedSortableRecord {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        if self.deserialization_error.is_some() || other.deserialization_error.is_some() {
            return Ordering::Equal;
        }
        match self.norm_key.cmp(&other.norm_key) {
            Ordering::Equal if self.norm_decisive && other.norm_decisive => Ordering::Equal,
            Ordering::Equal => self.full_cmp(other),
            ord => ord,
        }
    }
}

impl PartialOrd for BoxedSortableRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for BoxedSortableRecord {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for BoxedSortableRecord {}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum SortedChunkIOState {
    WaitingForRead,
    ReadComplete,
    WaitingForWrite,
    WriteComplete,
    WriteError,
    ReadEOF,
    None,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::collate::CollationSeq;
    use crate::types::{ImmutableRecord, Value, ValueRef, ValueType};
    use crate::util::IOExt;
    use crate::PlatformIO;
    use rand_chacha::{
        rand_core::{RngCore, SeedableRng},
        ChaCha8Rng,
    };

    fn get_seed() -> u64 {
        std::env::var("SEED").map_or_else(
            |_| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis()
            },
            |v| {
                v.parse()
                    .expect("Failed to parse SEED environment variable as u64")
            },
        ) as u64
    }

    /// Do: a sorter told to keep 5 rows and an unbounded one, each offered the same 1,000 rows whose
    /// descending key takes 50 values (twenty rows to a key), then sorted. Expect: the bounded one
    /// never holds more than 5, and serves exactly the unbounded one's first 5, ties in arrival
    /// order (docs/design/executor.md, decision 5).
    #[test]
    fn a_sorter_told_a_limit_keeps_only_that_many_and_serves_what_the_full_sort_begins_with() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let new_sorter = || {
            Sorter::new(
                &[SortOrder::Desc],
                try_vec![CollationSeq::Binary].unwrap(),
                try_vec![None].unwrap(),
                try_vec![None].unwrap(),
                1 << 20,
                4096,
                io.clone(),
                crate::TempStore::Default,
            )
            .unwrap()
        };
        let (mut bounded, mut full) = (new_sorter(), new_sorter());
        bounded.limit_to(Some(5));
        full.limit_to(None);
        let mut x = 7u64;
        for i in 0..1000i64 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = ((x >> 33) % 50) as i64;
            let values = [Value::from_i64(key), Value::from_i64(i)];
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| bounded.insert(&record)).unwrap();
            io.block(|| full.insert(&record)).unwrap();
            assert!(bounded.kept.as_ref().unwrap().heap.len() <= 5);
        }
        io.block(|| bounded.sort()).unwrap();
        io.block(|| full.sort()).unwrap();
        for _ in 0..5 {
            let want = full.record().unwrap().get_values().unwrap();
            let got = bounded.record().unwrap().get_values().unwrap();
            assert_eq!(got, want);
            io.block(|| bounded.next()).unwrap();
            io.block(|| full.next()).unwrap();
        }
        assert!(!bounded.has_more());
        assert!(full.has_more());
    }

    /// A sorter over one descending key, `budget` bytes of buffer, a 4096-byte chunk read buffer.
    fn desc_sorter(io: &Arc<PlatformIO>, budget: usize) -> Sorter {
        Sorter::new(
            &[SortOrder::Desc],
            try_vec![CollationSeq::Binary].unwrap(),
            try_vec![None].unwrap(),
            try_vec![None].unwrap(),
            budget,
            4096,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap()
    }

    /// Reads `n` rows from a sorted sorter, as values.
    fn first_rows(io: &Arc<PlatformIO>, sorter: &mut Sorter, n: usize) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for _ in 0..n {
            rows.push(sorter.record().unwrap().get_values_owned().unwrap());
            io.block(|| sorter.next()).unwrap();
        }
        rows
    }

    /// Do: a sorter told a limit of 100,000 rows, over a buffer of 4 MiB its rows' 5-byte payloads
    /// fit in many times over, offered 150,000 rows; an unbounded one offered the same. Expect: the
    /// bounded one keeps at most 100,000 rows in memory, never spills to a file, and serves exactly
    /// the unbounded one's first 100,000 rows (docs/design/executor.md, decision 5: the bound is the
    /// buffer's bytes, not a count picked for every row size).
    #[test]
    fn a_limit_whose_rows_fit_the_buffer_is_kept_whatever_its_count() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let (limit, offered) = (100_000usize, 150_000i64);
        let (mut bounded, mut full) = (desc_sorter(&io, 1 << 22), desc_sorter(&io, 1 << 22));
        bounded.limit_to(Some(limit));
        full.limit_to(None);
        for i in 0..offered {
            let values = [Value::from_i64((i * 7919) % offered)];
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| bounded.insert(&record)).unwrap();
            io.block(|| full.insert(&record)).unwrap();
        }
        let kept = bounded
            .kept
            .as_ref()
            .expect("the bounded sorter keeps a heap");
        assert_eq!(kept.heap.len(), limit);
        assert!(bounded.chunks.is_empty() && bounded.records.is_empty());
        io.block(|| bounded.sort()).unwrap();
        io.block(|| full.sort()).unwrap();
        assert_eq!(
            first_rows(&io, &mut bounded, limit),
            first_rows(&io, &mut full, limit)
        );
        assert!(!bounded.has_more());
    }

    /// Do: a sorter told a limit of 200 rows of some 50 payload bytes each (10,000 bytes kept),
    /// over a 4,096-byte buffer, offered 1,000 rows whose descending keys are a permutation of
    /// 0..1000; an unbounded sorter over the same buffer offered the same. Expect: the bounded one
    /// stops keeping once its rows would pass the buffer, sorts every later row with the kept
    /// ones, spilling to files as the unbounded one does, and serves exactly the unbounded one's
    /// first 200 rows: no row lost to the bound.
    #[test]
    fn a_limit_whose_rows_outgrow_the_buffer_sorts_every_row_with_the_same_answer() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let (limit, budget) = (200usize, 4096usize);
        let (mut bounded, mut full) = (desc_sorter(&io, budget), desc_sorter(&io, budget));
        bounded.limit_to(Some(limit));
        full.limit_to(None);
        for i in 0..1000i64 {
            let values = [
                Value::from_i64((i * 104_729) % 1000),
                Value::from_i64(i),
                Value::from_text("x".repeat(40)),
            ];
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| bounded.insert(&record)).unwrap();
            io.block(|| full.insert(&record)).unwrap();
        }
        assert!(bounded.kept.is_none(), "the kept rows outgrew the buffer");
        assert!(!bounded.chunks.is_empty(), "the whole sort spilled");
        io.block(|| bounded.sort()).unwrap();
        io.block(|| full.sort()).unwrap();
        let got = first_rows(&io, &mut bounded, limit);
        assert_eq!(got, first_rows(&io, &mut full, limit));
        let keys: Vec<i64> = got
            .iter()
            .map(|row| match row[0] {
                Value::Numeric(crate::Numeric::Integer(k)) => k,
                ref other => panic!("key {other:?}"),
            })
            .collect();
        assert_eq!(keys, (800..1000).rev().collect::<Vec<i64>>());
    }

    /// Do: a sorter told a limit of 3 over a descending key, asked whether it would drop keys
    /// before it holds 3 and after it holds 30, 20 and 10. Expect: nothing is dropped until 3 are
    /// kept; then a key tying the worst kept one (10) or ordering after it (5) is dropped and
    /// counted as offered, and one ordering before it (15) is not, and isn't counted.
    #[test]
    fn a_full_bounded_sorter_rejects_exactly_the_keys_it_would_drop() {
        use crate::types::AsValueRef;
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = desc_sorter(&io, 1 << 20);
        sorter.limit_to(Some(3));
        let rejects = |sorter: &mut Sorter, k: i64| {
            let key = [Value::from_i64(k)];
            let key: Vec<ValueRef> = key.iter().map(|v| v.as_value_ref()).collect();
            sorter.rejects(&key).unwrap()
        };
        assert!(!rejects(&mut sorter, 1));
        for k in [30i64, 20, 10] {
            let values = [Value::from_i64(k)];
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record)).unwrap();
        }
        assert_eq!(sorter.inserted(), 3);
        assert!(rejects(&mut sorter, 10));
        assert!(rejects(&mut sorter, 5));
        assert_eq!(sorter.inserted(), 5);
        assert!(!rejects(&mut sorter, 15));
        assert_eq!(sorter.inserted(), 5);
    }

    /// Do: a sorter told a limit of 2 over a buffer of usize::MAX bytes, keeping one row, its kept
    /// bytes set to usize::MAX - 1 (no memory holds them), offered a row whose payload takes the sum
    /// past usize::MAX. Expect: the offer is over budget and the kept rows, their bytes and the
    /// arrival count are as they were (decision 5: keeping that would pass the buffer ends).
    #[test]
    fn an_offer_whose_bytes_would_pass_usize_max_is_over_budget_and_changes_nothing() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = desc_sorter(&io, usize::MAX);
        sorter.limit_to(Some(2));
        let record = |k: i64| {
            let values = [Value::from_i64(k)];
            ImmutableRecord::from_values(&values, values.len()).unwrap()
        };
        io.block(|| sorter.insert(&record(1))).unwrap();
        let kept = sorter.kept.as_mut().unwrap();
        kept.bytes = usize::MAX - 1;
        let offered = kept
            .offer(
                &record(2),
                usize::MAX,
                1,
                &sorter.index_key_info,
                &sorter.comparators,
            )
            .unwrap();
        assert_eq!(offered, Offered::OverBudget);
        assert_eq!(
            (kept.heap.len(), kept.bytes, kept.arrived),
            (1, usize::MAX - 1, 1)
        );
    }

    /// Do: an unbounded sorter over a 4,096-byte buffer, holding one row, its held bytes set to
    /// usize::MAX - 1 (no memory holds them), given a row whose payload takes the sum past
    /// usize::MAX, then sorted. Expect: the insert succeeds by moving the held row to a file
    /// first, and both rows are served in order.
    #[test]
    fn an_insert_whose_buffer_bytes_would_pass_usize_max_spills_first() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = desc_sorter(&io, 4096);
        sorter.limit_to(None);
        let record = |k: i64| {
            let values = [Value::from_i64(k)];
            ImmutableRecord::from_values(&values, values.len()).unwrap()
        };
        io.block(|| sorter.insert(&record(1))).unwrap();
        sorter.current_buffer_size = usize::MAX - 1;
        io.block(|| sorter.insert(&record(2))).unwrap();
        assert_eq!(sorter.chunks.len(), 1);
        io.block(|| sorter.sort()).unwrap();
        let want: Vec<Vec<Value>> = [2i64, 1]
            .iter()
            .map(|&k| Vec::from([Value::from_i64(k)]))
            .collect();
        assert_eq!(first_rows(&io, &mut sorter, 2), want);
        assert!(!sorter.has_more());
    }

    #[test]
    fn fuzz_normalized_key_invariant() {
        use crate::types::AsValueRef;
        use amphora_engine_parser::ast::NullsOrder;
        let seed = get_seed();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);

        // Values chosen to stress every branch: type boundaries, f64 exactness
        // limits, shared prefixes, embedded NULs, lengths straddling 7 bytes.
        let gen_value = |rng: &mut ChaCha8Rng| -> Value {
            match rng.next_u64() % 10 {
                0 => Value::Null,
                1 => Value::from_i64(rng.next_u64() as i64),
                2 => Value::from_i64((rng.next_u64() % 100) as i64 - 50),
                3 => {
                    // Integers around the 2^49..2^53 exactness boundaries.
                    let base = 1i64 << (48 + rng.next_u64() % 8);
                    Value::from_i64(base + (rng.next_u64() % 5) as i64 - 2)
                }
                4 => {
                    let numerator = rng.next_u64() as f64;
                    let denominator = (rng.next_u64() as f64).abs().max(1.0);
                    Value::from_f64(numerator / denominator)
                }
                5 => Value::from_f64(if rng.next_u64().is_multiple_of(2) {
                    0.0
                } else {
                    -0.0
                }),
                6..=8 => {
                    let alphabet = *b"ab\0";
                    let len = (rng.next_u64() % 10) as usize;
                    let s: String = (0..len)
                        .map(|_| alphabet[(rng.next_u64() % 3) as usize] as char)
                        .collect();
                    Value::build_text(s)
                }
                _ => {
                    let len = (rng.next_u64() % 10) as usize;
                    let mut blob = try_vec![0u8; len].unwrap();
                    rng.fill_bytes(&mut blob);
                    Value::Blob(blob)
                }
            }
        };

        let gen_key = |rng: &mut ChaCha8Rng| KeyInfo {
            sort_order: if rng.next_u64().is_multiple_of(2) {
                SortOrder::Asc
            } else {
                SortOrder::Desc
            },
            collation: CollationSeq::Binary,
            nulls_order: match rng.next_u64() % 3 {
                0 => None,
                1 => Some(NullsOrder::First),
                _ => Some(NullsOrder::Last),
            },
        };

        for _ in 0..200_000 {
            // Half the iterations use a two-column key so the multi-column path
            // is covered: the normalized key still encodes only the first
            // column, and `decisive` must never be set (else equal first
            // columns would wrongly short-circuit past the second column).
            let ncols = 1 + (rng.next_u64() % 2) as usize;
            // Fixed-size arrays sliced to `ncols`: the crate's `Vec` alias is
            // allocator-parameterized under the nightly cfg and has no
            // `FromIterator`, so `collect()` into it would not compile.
            let va = [gen_value(&mut rng), gen_value(&mut rng)];
            let vb = [gen_value(&mut rng), gen_value(&mut rng)];
            let keys = [gen_key(&mut rng), gen_key(&mut rng)];
            let comparators: [Option<SortComparator>; 2] = [None, None];
            let ra = [va[0].as_value_ref(), va[1].as_value_ref()];
            let rb = [vb[0].as_value_ref(), vb[1].as_value_ref()];

            let (norm_a, dec_a) =
                normalized_first_key(&ra[..ncols], &keys[..ncols], &comparators[..ncols]);
            let (norm_b, dec_b) =
                normalized_first_key(&rb[..ncols], &keys[..ncols], &comparators[..ncols]);
            // The normalized key only ever reflects the first column.
            let a = &ra[0];
            let b = &rb[0];
            let key = &keys[0];
            let reference = cmp_in_column(a, b, key);

            if ncols > 1 {
                assert!(
                    !dec_a && !dec_b,
                    "multi-column keys must never be decisive: {va:?} vs {vb:?} keys {keys:?}"
                );
            }
            match norm_a.cmp(&norm_b) {
                Ordering::Equal => {
                    if dec_a && dec_b {
                        assert_eq!(
                            reference,
                            Ordering::Equal,
                            "decisive equal norms must mean equal keys: {va:?} vs {vb:?} keys {keys:?}"
                        );
                    }
                }
                ord => {
                    // A strict normalized order must match the first-column
                    // reference exactly: it may never contradict the reference,
                    // and it may never separate keys the reference deems equal
                    // (that would split GROUP BY groups or skip a later column).
                    assert_eq!(
                        ord, reference,
                        "strict norm order must match reference: {va:?} vs {vb:?} keys {keys:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn fuzz_external_sort() {
        let seed = get_seed();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);

        let io = Arc::new(PlatformIO::new().unwrap());

        let attempts = 8;
        for _ in 0..attempts {
            let mut sorter = Sorter::new(
                &[SortOrder::Asc],
                try_vec![CollationSeq::Binary].unwrap(),
                try_vec![None].unwrap(),
                try_vec![None].unwrap(),
                256,
                64,
                io.clone(),
                crate::TempStore::Default,
            )
            .unwrap();

            let num_records = 1000 + rng.next_u64() % 2000;
            let num_records = num_records as i64;

            let num_values = 1 + rng.next_u64() % 4;
            let value_types = generate_value_types(&mut rng, num_values as usize);

            let mut initial_records = Vec::with_capacity(num_records as usize);
            for i in (0..num_records).rev() {
                let mut values = try_vec![Value::from_i64(i)].unwrap();
                values.append(&mut generate_values(&mut rng, &value_types));
                let record = ImmutableRecord::from_values(&values, values.len()).unwrap();

                io.block(|| sorter.insert(&record))
                    .expect("Failed to insert the record");
                initial_records.push(record);
            }

            io.block(|| sorter.sort())
                .expect("Failed to sort the records");

            assert!(!sorter.is_empty());
            assert!(!sorter.chunks.is_empty());

            for i in 0..num_records {
                assert!(sorter.has_more());
                let record = sorter.record().unwrap();
                assert_eq!(record.get_values().unwrap()[0], ValueRef::from_i64(i));
                // Check that the record remained unchanged after sorting.
                assert_eq!(record, &initial_records[(num_records - i - 1) as usize]);

                io.block(|| sorter.next())
                    .expect("Failed to get the next record");
            }
            assert!(!sorter.has_more());
        }
    }

    #[test]
    fn spilled_sort_splits_memory_budget_between_chunk_read_buffers() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let max_buffer_size = 2000 * 1024;
        let min_read_buffer_size = 4096;
        let mut sorter = Sorter::new(
            &[SortOrder::Asc],
            try_vec![CollationSeq::Binary].unwrap(),
            try_vec![None].unwrap(),
            try_vec![None].unwrap(),
            max_buffer_size,
            min_read_buffer_size,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        let n = 4000;
        for i in (0..n).rev() {
            let values =
                try_vec![Value::from_i64(i), Value::Blob(try_vec![0; 1000].unwrap())].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record))
                .expect("Failed to insert the record");
        }

        assert!(sorter.arena.allocated_bytes() > 0);
        assert!(sorter.records.capacity() > 0);

        io.block(|| sorter.sort())
            .expect("Failed to sort the records");
        assert_eq!(
            sorter.arena.allocated_bytes(),
            0,
            "input arena must be released before merging"
        );
        assert_eq!(
            sorter.records.capacity(),
            0,
            "input record capacity must be released before merging"
        );
        assert!(sorter.chunks.len() > 1);
        let read_buffer_size = max_buffer_size / sorter.chunks.len();
        assert!(read_buffer_size > min_read_buffer_size);
        for chunk in sorter.chunks.iter() {
            assert!(chunk.buffer.read().len() >= read_buffer_size.min(chunk.chunk_size));
        }

        for i in 0..n {
            assert!(sorter.has_more());
            let record = sorter.record().unwrap();
            assert_eq!(record.get_values().unwrap()[0], ValueRef::from_i64(i));
            io.block(|| sorter.next())
                .expect("Failed to get the next record");
        }
        assert!(!sorter.has_more());
    }

    #[cfg(all(
        feature = "io_memory_yield",
        feature = "fs",
        not(target_family = "wasm")
    ))]
    #[test]
    fn spilled_sort_resumes_heap_initialization_after_prefetch() {
        for num_records in [3, 6, 7] {
            let io = Arc::new(crate::io::MemoryYieldIO::new());
            let mut sorter = Sorter::new(
                &[SortOrder::Asc],
                try_vec![CollationSeq::Binary].unwrap(),
                try_vec![None].unwrap(),
                try_vec![None].unwrap(),
                2000 * 1024,
                4096,
                io.clone(),
                crate::TempStore::File,
            )
            .unwrap();
            let payload = try_vec![0; 800_000].unwrap();
            let mut initial_records = Vec::new();
            for i in (0..num_records).rev() {
                let values =
                    try_vec![Value::from_i64(i), Value::from_slice(&payload).unwrap()].unwrap();
                let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
                io.block(|| sorter.insert(&record)).unwrap();
                initial_records.push(record);
            }

            let mut prefetch_yields = 0;
            loop {
                match sorter.sort().unwrap() {
                    IOResult::Done(()) => break,
                    IOResult::IO(completion) => {
                        if sorter.chunks.iter().any(|chunk| {
                            matches!(chunk.next_state, NextState::Finish)
                                && *chunk.io_state.read() == SortedChunkIOState::WaitingForRead
                        }) {
                            prefetch_yields += 1;
                        }
                        completion.wait(io.as_ref()).unwrap();
                    }
                }
            }
            assert!(prefetch_yields > 0);
            assert!(sorter.chunks.len() > 1);

            for expected in initial_records.iter().rev() {
                assert_eq!(sorter.record(), Some(expected));
                io.block(|| sorter.next()).unwrap();
            }
            assert!(!sorter.has_more());
        }
    }

    #[cfg(all(
        feature = "io_memory_yield",
        feature = "fs",
        not(target_family = "wasm")
    ))]
    #[test]
    fn spilled_sort_buffer_growth_failure_does_not_leave_pending_reads() {
        let io = Arc::new(crate::io::MemoryYieldIO::new());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc],
            try_vec![CollationSeq::Binary].unwrap(),
            try_vec![None].unwrap(),
            try_vec![None].unwrap(),
            2048,
            64,
            io.clone(),
            crate::TempStore::File,
        )
        .unwrap();
        let values = try_vec![Value::Blob(try_vec![0; 1000].unwrap())].unwrap();
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
        for _ in 0..3 {
            io.block(|| sorter.insert(&record)).unwrap();
        }
        let completion = sorter.flush().unwrap().unwrap();
        io.drain_completions(&[completion]).unwrap();
        assert_eq!(sorter.chunks.len(), 2);
        assert!(sorter.chunks[0].buffer.read().len() < sorter.chunks[0].chunk_size);

        sorter.max_buffer_size = usize::MAX;
        sorter.chunks[1].chunk_size = usize::MAX;
        let buffers: Vec<_> = sorter
            .chunks
            .iter()
            .map(|chunk| Arc::downgrade(&chunk.buffer))
            .try_collect()
            .unwrap();
        let error = sorter.init_chunk_heap().unwrap_err();
        assert!(matches!(*error, LimboError::OutOfMemory));
        assert_eq!(
            sorter.chunks[0].buffer.read().len(),
            sorter.chunks[0].chunk_size
        );
        drop(sorter);
        for buffer in buffers {
            assert!(
                buffer.upgrade().is_none(),
                "pending read retained its buffer"
            );
        }
    }

    fn generate_value_types<R: RngCore>(rng: &mut R, num_values: usize) -> Vec<ValueType> {
        let mut value_types = <Vec<ValueType> as TursoVecExt<ValueType>>::with_capacity(num_values);

        for _ in 0..num_values {
            let value_type: ValueType = match rng.next_u64() % 4 {
                0 => ValueType::Integer,
                1 => ValueType::Float,
                2 => ValueType::Blob,
                3 => ValueType::Null,
                _ => unreachable!(),
            };
            value_types.push(value_type);
        }

        value_types
    }

    fn generate_values<R: RngCore>(rng: &mut R, value_types: &[ValueType]) -> Vec<Value> {
        let mut values = <Vec<Value> as TursoVecExt<Value>>::with_capacity(value_types.len());
        for value_type in value_types {
            let value = match value_type {
                ValueType::Integer => Value::from_i64(rng.next_u64() as i64),
                ValueType::Float => {
                    let numerator = rng.next_u64() as f64;
                    let denominator = rng.next_u64() as f64;
                    Value::from_f64(numerator / denominator)
                }
                ValueType::Blob => {
                    let mut blob = <Vec<u8> as TursoVecExt<u8>>::with_capacity(
                        (rng.next_u64() % 2047 + 1) as usize,
                    );
                    rng.fill_bytes(&mut blob);
                    Value::Blob(blob)
                }
                ValueType::Null => Value::Null,
                _ => unreachable!(),
            };
            values.push(value);
        }
        values
    }

    fn assert_secondary_key_sort(
        second_order: SortOrder,
        second_nulls: Option<amphora_engine_parser::ast::NullsOrder>,
        seconds: &[Value],
        expected: &[ValueRef],
    ) {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc, second_order],
            try_vec![CollationSeq::Binary, CollationSeq::Binary].unwrap(),
            try_vec![None, second_nulls].unwrap(),
            try_vec![None, None].unwrap(),
            1 << 20,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        for second in seconds {
            let values = try_vec![Value::from_i64(1), second.clone()].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record))
                .expect("Failed to insert the record");
        }

        io.block(|| sorter.sort())
            .expect("Failed to sort the records");
        assert!(sorter.chunks.is_empty());

        let mut idx = 0;
        while sorter.has_more() {
            {
                let record = sorter.record().unwrap();
                let vals = record.get_values().unwrap();
                assert_eq!(vals[0], ValueRef::from_i64(1));
                assert_eq!(vals[1], expected[idx]);
            }
            idx += 1;
            io.block(|| sorter.next())
                .expect("Failed to get the next record");
        }
        assert_eq!(idx, expected.len());
    }

    #[test]
    fn spilled_sort_orders_secondary_key_across_chunks() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc, SortOrder::Asc],
            try_vec![CollationSeq::Binary, CollationSeq::Binary].unwrap(),
            try_vec![None, None].unwrap(),
            try_vec![None, None].unwrap(),
            // Tiny buffer so the sorter spills to multiple chunk files.
            256,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        let n = 200;
        // Equal first key, ascending second key on insert.
        for x in 0..n {
            let values = try_vec![Value::from_i64(1), Value::from_i64(x)].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record))
                .expect("Failed to insert the record");
        }

        io.block(|| sorter.sort())
            .expect("Failed to sort the records");
        assert!(
            !sorter.chunks.is_empty(),
            "test requires the sorter to have spilled to chunks"
        );

        let mut idx = 0;
        while sorter.has_more() {
            {
                let record = sorter.record().unwrap();
                let vals = record.get_values().unwrap();
                assert_eq!(vals[0], ValueRef::from_i64(1));
                assert_eq!(
                    vals[1],
                    ValueRef::from_i64(idx),
                    "secondary key out of order at position {idx}"
                );
            }
            idx += 1;
            io.block(|| sorter.next())
                .expect("Failed to get the next record");
        }
        assert_eq!(idx, n);
    }

    #[test]
    fn spilled_sort_places_nulls_last_across_chunks() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc, SortOrder::Asc],
            try_vec![CollationSeq::Binary, CollationSeq::Binary].unwrap(),
            try_vec![None, Some(amphora_engine_parser::ast::NullsOrder::Last)].unwrap(),
            try_vec![None, None].unwrap(),
            256,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        let n = 200;
        for x in 0..n {
            let second = if x % 2 == 0 {
                Value::Null
            } else {
                Value::from_i64(x)
            };
            let values = try_vec![Value::from_i64(1), second].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record)).unwrap();
        }

        io.block(|| sorter.sort()).unwrap();
        assert!(
            !sorter.chunks.is_empty(),
            "test requires the sorter to have spilled to chunks"
        );

        let mut idx = 0;
        let mut prev = None;
        while sorter.has_more() {
            {
                let record = sorter.record().unwrap();
                let vals = record.get_values().unwrap();
                assert_eq!(vals[0], ValueRef::from_i64(1));
                match vals[1] {
                    ValueRef::Null => {
                        assert!(idx >= n / 2, "NULL emitted before all non-NULL values");
                    }
                    v => {
                        assert!(idx < n / 2, "non-NULL value {v:?} emitted after NULL block");
                        let current = match v {
                            ValueRef::Numeric(crate::numeric::Numeric::Integer(i)) => i,
                            other => panic!("unexpected value {other:?}"),
                        };
                        if let Some(prev) = prev {
                            assert!(current > prev);
                        }
                        prev = Some(current);
                    }
                }
            }
            idx += 1;
            io.block(|| sorter.next()).unwrap();
        }
        assert_eq!(idx, n);
    }

    #[test]
    fn in_memory_sort_applies_desc_on_secondary_key() {
        let seconds = try_vec![
            Value::from_i64(10),
            Value::from_i64(40),
            Value::from_i64(20),
            Value::from_i64(30)
        ]
        .unwrap();
        assert_secondary_key_sort(
            SortOrder::Desc,
            None,
            &seconds,
            &[
                ValueRef::from_i64(40),
                ValueRef::from_i64(30),
                ValueRef::from_i64(20),
                ValueRef::from_i64(10),
            ],
        );
    }

    #[test]
    fn in_memory_sort_places_nulls_last_on_desc_secondary_key() {
        let seconds = try_vec![
            Value::Null,
            Value::from_i64(10),
            Value::Null,
            Value::from_i64(20)
        ]
        .unwrap();
        assert_secondary_key_sort(
            SortOrder::Desc,
            Some(amphora_engine_parser::ast::NullsOrder::Last),
            &seconds,
            &[
                ValueRef::from_i64(20),
                ValueRef::from_i64(10),
                ValueRef::Null,
                ValueRef::Null,
            ],
        );
    }

    /// Regression test (`AC-NS.2.1`): spilled external k-way merge preserves chunk order on equal
    /// keys so duplicate index keys stay strictly ascending by trailing rowid.
    #[test]
    fn spilled_sort_preserves_chunk_order_on_equal_keys() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc],
            try_vec![CollationSeq::Binary].unwrap(),
            try_vec![None].unwrap(),
            try_vec![None].unwrap(),
            256,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();
        let n = 256i64;
        for rowid in 1..=n {
            let record =
                ImmutableRecord::from_values(&[Value::from_i64(7), Value::from_i64(rowid)], 2)
                    .unwrap();
            io.block(|| sorter.insert(&record)).unwrap();
        }
        assert!(
            sorter.chunks.len() >= 2,
            "test must spill across multiple chunks (chunks={})",
            sorter.chunks.len()
        );
        io.block(|| sorter.sort()).unwrap();
        let mut seen = Vec::new();
        while sorter.has_more() {
            let rec = sorter.record().unwrap();
            let vals = rec.get_values_range(0..2).unwrap();
            assert_eq!(vals[0], ValueRef::from_i64(7));
            let ValueRef::Numeric(crate::numeric::Numeric::Integer(id)) = vals[1] else {
                panic!("expected integer payload");
            };
            seen.push(id);
            io.block(|| sorter.next()).unwrap();
        }
        let expected: Vec<i64> = (1..=n).collect();
        assert_eq!(seen, expected);
    }
}
