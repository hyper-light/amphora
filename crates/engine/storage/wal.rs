#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::io::FileSyncType;
use crate::sync::Mutex;
use crate::sync::OnceLock;
use crate::types::IOResultOr;
use crate::{turso_assert, turso_assert_greater_than, turso_debug_assert};
use branches::mark_unlikely;
use rustc_hash::{FxHashMap, FxHashSet};
use std::array;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use strum::EnumString;
use tracing::{instrument, Level};

use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use crate::sync::RwLock;
use crate::sync::Weak;
use bitflags::bitflags;
use std::fmt::{Debug, Formatter};
use std::{fmt, sync::Arc};

use super::buffer_pool::BufferPool;
use super::changes::{latest_by_page, ChangeLog};
use super::checksum::CHECKSUM_REQUIRED_RESERVED_BYTES;
use super::log_index::{Lookup, ReadIndex};
use super::log_segments::{ReadSpan, Segment, SegmentId, Segments, SegmentsCell};
use super::packed::{self, LogFormat, Record, Records};
use super::page_cache::PageCache;
use super::pager::{Logged, PageRef, Pager};
use super::shared_pages::{generation_is_older, SharedFile, WeakSharedFile};
use super::sqlite3_ondisk::{
    self, checksum_wal, DatabaseHeader, WalHeader, WAL_MAGIC_BE, WAL_MAGIC_LE,
};
use crate::busy::LockRelease;
use crate::fast_lock::SpinLock;
use crate::io::clock::MonotonicInstant;
use crate::io::CompletionGroup;
use crate::io::{File, ReadComplete, IO};
use crate::storage::database::DatabaseStorage;
use crate::storage::page_transform::{
    page_codec_completion_error, PageCodecContext, PageLocation, PageTransform,
};
#[cfg(host_shared_wal)]
use crate::storage::shared_wal_coordination::SharedWalCoordinationOpenMode;
#[cfg(host_shared_wal)]
use crate::storage::shared_wal_coordination::{
    MappedSharedWalCoordination, SharedOwnerRecord, SharedReaderSlot, SharedSegmentHeader,
    SharedWalCoordinationHeader,
};
use crate::storage::sqlite3_ondisk::{
    begin_read_wal_frame, begin_read_wal_frame_raw, finish_read_page, prepare_wal_frame_header,
    recompute_wal_frame_checksum, write_pages_vectored, PageSize, RawVersion, Version,
    WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE,
};
use crate::types::{IOCompletions, IOResult};
use crate::util::IOExt as _;
use crate::{
    bail_corrupt_error, io_yield_one, Buffer, Completion, CompletionError, IOContext, LimboError,
    Result, SyncMode,
};

/// this contains the frame to rollback to and its associated checksum.
#[derive(Debug, Clone)]
pub struct RollbackTo {
    pub frame: u64,
    pub checksum: (u32, u32),
    /// WAL checkpoint sequence (generation) the position was captured in;
    /// asserted against the current generation on rollback.
    pub checkpoint_seq: u32,
}

#[derive(Debug, Clone, Default)]
pub struct CheckpointResult {
    /// max frame in the WAL after checkpoint
    /// note, that as we TRUNCATE wal outside of the main checkpoint routine - this field will be set to non-zero number even for TRUNCATE mode
    pub wal_max_frame: u64,
    /// total amount of frames backfilled to the DB file after checkpoint
    pub wal_total_backfilled: u64,
    /// amount of new frames backfilled to the DB file during this checkpoint procedure
    pub wal_checkpoint_backfilled: u64,
    /// In the case of everything backfilled, we need to hold the locks until the db
    /// file is truncated.
    maybe_guard: Option<CheckpointLocks>,
    pub db_truncate_sent: bool,
    pub db_sync_sent: bool,
    /// How far a TRUNCATE has cut the log's two files.
    cut: LogCut,
    /// The closing segment this passive pass copied (decision 45): its backfill is published and
    /// its copy reported. Every other mode copies the whole log.
    pub closing: Option<SegmentId>,
}

/// A TRUNCATE's cut of the log's two segment files (decision 45), each step's I/O done before the
/// next is asked. The file with the older header goes first, and its cut is synced before the other
/// file's is asked: recovery takes a lone valid header for the log, and the older one's frames are
/// older than the file's pages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum LogCut {
    #[default]
    Asked,
    Truncate {
        segment: SegmentId,
        last: bool,
    },
    Sync {
        segment: SegmentId,
        last: bool,
    },
    Cut,
    Done,
}

impl Drop for CheckpointResult {
    fn drop(&mut self) {
        let _ = self.maybe_guard.take();
    }
}

impl CheckpointResult {
    pub fn new(
        wal_max_frame: u64,
        wal_total_backfilled: u64,
        wal_checkpoint_backfilled: u64,
    ) -> Self {
        Self {
            wal_max_frame,
            wal_total_backfilled,
            wal_checkpoint_backfilled,
            maybe_guard: None,
            db_sync_sent: false,
            db_truncate_sent: false,
            cut: LogCut::Asked,
            closing: None,
        }
    }

    pub const fn everything_backfilled(&self) -> bool {
        self.wal_max_frame == self.wal_total_backfilled
    }
    pub fn should_truncate(&self) -> bool {
        // TRUNCATE should also clear any stale WAL bytes when the log was restarted
        // (wal_max_frame=0) but the file still contains old frames.
        self.everything_backfilled()
    }
    /// Whether a TRUNCATE has cut both of the log's files to nothing.
    pub fn log_is_cut(&self) -> bool {
        self.cut == LogCut::Done
    }
    pub fn release_guard(&mut self) {
        let _ = self.maybe_guard.take();
    }
}

#[cfg(host_shared_wal)]
pub(crate) fn coordination_path_for_wal_path(wal_path: &str) -> String {
    if let Some(db_path) = wal_path.strip_suffix("-wal") {
        format!("{db_path}-tshm")
    } else {
        format!("{wal_path}-tshm")
    }
}

/// The log's second segment's file beside its first (`<db>-wal2` beside `<db>-wal`, decision 45).
pub(crate) fn second_segment_path(wal_path: &str) -> String {
    format!("{wal_path}2")
}

bitflags! {
    /// Automatic WAL maintenance actions a caller permits the engine to take
    /// during routine operations (begin write tx, commit, shutdown).
    ///
    /// Callers that manage WAL state out-of-band — e.g. the sync engine,
    /// which keeps its own watermarks across the WAL header — pass an
    /// explicit subset so unrelated bookkeeping remains untouched. The
    /// previous single `wal_auto_checkpoint_disabled` boolean conflated both
    /// auto-checkpoint and WAL header restart; spelling them out separately
    /// avoids breaking sync-engine assumptions whenever one of the two is
    /// disabled.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct WalAutoActions: u8 {
        /// Run an auto-checkpoint after commit when `should_checkpoint()`
        /// is true, and the truncate-checkpoint on connection shutdown.
        const Checkpoint = 0b01;
        /// Switch the log to its free segment in `switch_before_write` when
        /// every frame has been backfilled, before starting a write tx.
        const Restart    = 0b10;
    }
}

impl WalAutoActions {
    /// Default policy for ordinary connections: every auto action allowed.
    pub const fn all_enabled() -> Self {
        Self::from_bits_truncate(Self::Checkpoint.bits() | Self::Restart.bits())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, EnumString)]
#[strum(ascii_case_insensitive)]
pub enum CheckpointMode {
    /// Checkpoint as many frames as possible without waiting for any database readers or writers to finish, then sync the database file if all frames in the log were checkpointed.
    /// Passive never blocks readers or writers, only ensures (like all modes do) that there are no other checkpointers.
    ///
    /// Optional upper_bound_inclusive parameter can be set in order to checkpoint frames with number no larger than the parameter
    Passive { upper_bound_inclusive: Option<u64> },
    /// This mode blocks until there is no database writer and all readers are reading from the most recent database snapshot. It then checkpoints all frames in the log file and syncs the database file. This mode blocks new database writers while it is pending, but new database readers are allowed to continue unimpeded.
    Full,
    /// This mode works the same way as `Full` with the addition that after checkpointing the log file it blocks (calls the busy-handler callback) until all readers are reading from the database file only. This ensures that the next writer will restart the log file from the beginning. Like `Full`, this mode blocks new database writer attempts while it is pending, but does not impede readers.
    Restart,
    /// This mode works the same way as `Restart` with the addition that it also truncates the log file to zero bytes just prior to a successful return.
    ///
    /// Extra parameter can be set in order to perform conditional TRUNCATE: database will be checkpointed and truncated only if max_frames equals to the parameter value
    /// this behaviour used by sync-engine which consolidate WAL before checkpoint and needs to be sure that no frames will be missed
    Truncate { upper_bound_inclusive: Option<u64> },
}

impl CheckpointMode {
    pub(crate) fn should_restart_log(&self) -> bool {
        matches!(
            self,
            CheckpointMode::Truncate { .. } | CheckpointMode::Restart
        )
    }
    /// All modes other than Passive require a complete backfilling of all available frames
    /// from `shared.metadata.nbackfills + 1 -> shared.metadata.max_frame`
    fn require_all_backfilled(&self) -> bool {
        !matches!(self, CheckpointMode::Passive { .. })
    }
}

/// Immutable view of the WAL metadata a connection snapshots from shared state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalSnapshot {
    max_frame: u64,
    nbackfills: u64,
    last_checksum: (u32, u32),
    checkpoint_seq: u32,
    transaction_count: u64,
}

impl WalSnapshot {
    /// First frame that is still visible in the WAL after checkpoint backfill.
    const fn min_frame(self) -> u64 {
        self.nbackfills + 1
    }
}

/// Which read-mark, if any, currently protects this connection's snapshot, and on which segment
/// of the log (decision 45): the slot is unlocked on the segment it was locked on, which a switch
/// since may have made the closing one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadGuardKind {
    None,
    DbFile(SegmentId),
    ReadMark(SegmentId, NonZeroUsize),
}

/// The bit of a lock index (`WalFile::max_frame_read_lock_index`) that names the second segment:
/// the top one, which no slot reaches. A guard on the first segment keeps its bare slot index.
const SECOND_SEGMENT_LOCK_INDEX: usize = 1usize.rotate_right(1);

impl ReadGuardKind {
    /// Convert the lock index stored on `WalFile` into a semantic guard kind.
    const fn from_lock_index(lock_index: usize) -> Self {
        if lock_index == NO_LOCK_HELD {
            return Self::None;
        }
        let segment = if lock_index & SECOND_SEGMENT_LOCK_INDEX == 0 {
            SegmentId::First
        } else {
            SegmentId::Second
        };
        match NonZeroUsize::new(lock_index & !SECOND_SEGMENT_LOCK_INDEX) {
            None => Self::DbFile(segment),
            Some(slot) => Self::ReadMark(segment, slot),
        }
    }

    /// Convert the semantic guard kind back into the lock index stored on `WalFile`.
    const fn lock_index(self) -> usize {
        match self {
            Self::None => NO_LOCK_HELD,
            Self::DbFile(segment) => Self::segment_bit(segment),
            Self::ReadMark(segment, slot) => slot.get() | Self::segment_bit(segment),
        }
    }

    const fn segment_bit(segment: SegmentId) -> usize {
        match segment {
            SegmentId::First => 0,
            SegmentId::Second => SECOND_SEGMENT_LOCK_INDEX,
        }
    }

    /// The segment and slot of the read mark held, if any: slot 0 for the file alone.
    const fn read_mark(self) -> Option<(SegmentId, usize)> {
        match self {
            Self::None => None,
            Self::DbFile(segment) => Some((segment, 0)),
            Self::ReadMark(segment, slot) => Some((segment, slot.get())),
        }
    }
}

/// Connection-local WAL state derived from a shared snapshot plus a held read guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalConnectionState {
    snapshot: WalSnapshot,
    read_guard: ReadGuardKind,
}

impl WalConnectionState {
    /// Build a new connection-local WAL state bundle.
    const fn new(snapshot: WalSnapshot, read_guard: ReadGuardKind) -> Self {
        Self {
            snapshot,
            read_guard,
        }
    }

    /// Replace just the shared snapshot while preserving the current read guard.
    const fn with_snapshot(self, snapshot: WalSnapshot) -> Self {
        Self {
            snapshot,
            read_guard: self.read_guard,
        }
    }
}

#[repr(transparent)]
#[derive(Debug, Default)]
/// A 64-bit read-write lock with embedded 32-bit value storage.
/// Using a single Atomic allows the reader count and lock state are updated
/// atomically together while sitting in a single cpu cache line.
///
/// # Memory Layout:
/// ```ignore
/// [63:32] Value bits    - 32 bits for stored value
/// [31:1]  Reader count  - 31 bits for reader count
/// [0]     Writer bit    - 1 bit indicating exclusive write lock
/// ```
///
/// # Synchronization Guarantees:
/// - Acquire semantics on lock acquisition ensure visibility of all writes
///   made by the previous lock holder
/// - Release semantics on unlock ensure all writes made while holding the
///   lock are visible to the next acquirer
/// - The embedded value can be atomically read without holding any lock
pub struct TursoRwLock(AtomicU64);

/// Amphora (AUDIT 2.1): one of the log's locks, alone on its cache-line pair. The five read locks,
/// the vacuum, write and checkpoint locks shared one 64-byte line, so a reader taking read lock 1
/// invalidated the line every writer and checkpointer spun on, and the reverse. `CachePadded`
/// aligns to 128 bytes on x86_64 and aarch64 (the adjacent-line prefetcher pulls lines in pairs),
/// as `optimistic_pages`' frames do.
pub type PaddedLock = crossbeam_utils::CachePadded<TursoRwLock>;

pub const READMARK_NOT_USED: u32 = 0xffffffff;
/// A segment's read marks ([`WalSharedRuntime::read_locks`]): mark 0 guards a read of the file
/// alone, the others a read of the log.
const READ_MARKS: usize = 5;
const NO_LOCK_HELD: usize = usize::MAX;

impl TursoRwLock {
    /// Bit 0: Writer flag
    const WRITER: u64 = 0b1;

    /// Reader increment value (bit 1)
    const READER_INC: u64 = 0b10;

    /// Reader count starts at bit 1
    const READER_SHIFT: u32 = 1;

    /// Mask for 31 reader bits [31:1]
    const READER_COUNT_MASK: u64 = 0x7fff_ffffu64 << Self::READER_SHIFT;

    /// Value starts at bit 32
    const VALUE_SHIFT: u32 = 32;

    /// Mask for 32 value bits [63:32]
    const VALUE_MASK: u64 = 0xffff_ffffu64 << Self::VALUE_SHIFT;

    #[inline]
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    const fn has_writer(val: u64) -> bool {
        val & Self::WRITER != 0
    }

    const fn has_readers(val: u64) -> bool {
        val & Self::READER_COUNT_MASK != 0
    }

    #[inline]
    /// Try to acquire a shared read lock.
    pub fn read(&self) -> bool {
        let mut count = 0;
        // Bounded loop to avoid infinite loops
        // Retry on Reader contention (should hopefully be spurious)
        while count < 1_000_000 {
            let cur = self.0.load(Ordering::Acquire);
            // If a writer is present we cannot proceed.
            if Self::has_writer(cur) {
                return false;
            }
            // 2 billion readers is a high enough number where we will skip the branch
            // and assume that we are not overflowing :)
            let desired = cur.wrapping_add(Self::READER_INC);
            // for success, Acquire establishes happens-before relationship with the previous Release from unlock
            // for failure we only care about reading it for the next iteration so we can use Relaxed.
            let res = self
                .0
                .compare_exchange(cur, desired, Ordering::Acquire, Ordering::Relaxed);
            if res.is_err() {
                count += 1;
                crate::thread::spin_loop();
                continue;
            }
            return true;
        }
        // Too much reader contention return Busy
        false
    }

    /// Try to take an exclusive lock. Succeeds if no readers and no writer.
    #[inline]
    pub fn write(&self) -> bool {
        let cur = self.0.load(Ordering::Acquire);
        // exclusive lock, so require no readers and no writer
        if Self::has_writer(cur) || Self::has_readers(cur) {
            return false;
        }
        let desired = cur | Self::WRITER;
        self.0 // Safety: Failure here can be Relaxed as we will read again on next iteration.
            .compare_exchange(cur, desired, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    #[inline]
    pub fn is_write_locked(&self) -> bool {
        Self::has_writer(self.0.load(Ordering::Acquire))
    }

    #[inline]
    pub fn is_locked(&self) -> bool {
        let cur = self.0.load(Ordering::Acquire);
        Self::has_readers(cur) || Self::has_writer(cur)
    }

    /// upgrade read lock to the write lock
    /// only possible if there is exactly single reader at the moment
    /// return true if lock was upgraded succesfully - and false otherwise
    #[inline]
    pub fn upgrade(&self) -> bool {
        let cur = self.0.load(Ordering::Acquire);
        // Check for single reader: exactly one reader, any value
        if (cur & !Self::VALUE_MASK) != Self::READER_INC {
            return false;
        }
        // Preserve value bits, replace reader with writer
        let desired = (cur & Self::VALUE_MASK) | Self::WRITER;
        self.0
            .compare_exchange(cur, desired, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    /// downgrade write lock to the read lock
    /// MUST be called for a lock acquired by the writer
    #[inline]
    pub fn downgrade(&self) {
        let cur = self.0.load(Ordering::Acquire);
        turso_debug_assert!(Self::has_writer(cur));
        // Preserve value bits, replace writer with one reader
        let desired = (cur & Self::VALUE_MASK) | Self::READER_INC;
        #[cfg(debug_assertions)]
        {
            let prev = self
                .0
                .compare_exchange(cur, desired, Ordering::AcqRel, Ordering::Relaxed);
            turso_debug_assert!(
                prev.is_ok(),
                "downgrade CAS failed — lock was mutated concurrently"
            );
        }
        #[cfg(not(debug_assertions))]
        {
            self.0.store(desired, Ordering::Release);
        }
    }

    #[inline]
    /// Unlock whatever lock is currently held.
    /// For write lock: clear writer bit
    /// For read lock: decrement reader count
    pub fn unlock(&self) {
        let cur = self.0.load(Ordering::Acquire);
        if (cur & Self::WRITER) != 0 {
            // Clear writer bit, preserve everything else (including value)
            // Release ordering ensures all our writes are visible to next acquirer
            let cur = self.0.fetch_and(!Self::WRITER, Ordering::Release);
            turso_assert!(!Self::has_readers(cur), "write lock was held with readers");
        } else {
            turso_assert!(
                Self::has_readers(cur),
                "unlock called with no readers or writers"
            );
            self.0.fetch_sub(Self::READER_INC, Ordering::Release);
        }
    }

    #[inline]
    /// Read the embedded 32-bit value atomically regardless of slot occupancy.
    pub fn get_value(&self) -> u32 {
        (self.0.load(Ordering::Acquire) >> Self::VALUE_SHIFT) as u32
    }

    #[inline]
    /// The embedded read-mark value, but only if a reader currently holds this slot
    /// (otherwise the value is stale from a past holder). Lock-free single-load; used to
    /// find the minimum frame any active reader is pinned at without mutating the slot.
    pub fn held_value(&self) -> Option<u32> {
        let cur = self.0.load(Ordering::Acquire);
        if Self::has_readers(cur) {
            Some((cur >> Self::VALUE_SHIFT) as u32)
        } else {
            None
        }
    }

    #[inline]
    /// Set the embedded value while holding the write lock.
    pub fn set_value_exclusive(&self, v: u32) {
        // Must be called only while WRITER bit is set
        let cur = self.0.load(Ordering::Acquire);
        turso_assert!(Self::has_writer(cur), "must hold exclusive lock");
        let desired = (cur & !Self::VALUE_MASK) | ((v as u64) << Self::VALUE_SHIFT);
        self.0.store(desired, Ordering::Release);
    }
}

/// Represents a batch of WAL frames which will be appended to the log
/// with a `pwritev` call and then sync'd to disk.
pub struct PreparedFrames {
    /// File offset for the first frame
    pub offset: u64,
    /// Serialized frame buffers
    pub bufs: Vec<Arc<Buffer>>,
    /// Per-frame metadata: (page_ref, frame_id, cumulative_checksum)
    pub metadata: Vec<(PageRef, u64, (u32, u32))>,
    /// Checksum after all frames in this batch
    pub final_checksum: (u32, u32),
    /// Max frame ID after this batch
    pub final_max_frame: u64,
    /// Epoch at preparation time
    pub epoch: u32,
    /// Amphora: the packed records the frames are, as (first slot, slots), in order; each holds the
    /// pages of `metadata` that map to its first slot. Empty when each frame is a page.
    pub records: Vec<(u64, u32)>,
    /// Amphora: for packed records, each page's depth in its record and its chain's delta bytes
    /// (as `metadata`), the records
    /// decoded (as `records`), and the log's generation they were made in.
    pub(crate) depths: Vec<(u8, u32)>,
    pub(crate) decoded: Vec<Arc<Record>>,
    pub(crate) generation: u32,
}

/// Amphora: page 1's read version, SQLite's guard of its file format (fileformat2.html, 1.3.3). A
/// page shorter than its header says what an unmarked one does.
pub(crate) fn page1_version(page: &[u8]) -> RawVersion {
    const READ_VERSION: usize = 19;
    page.get(READ_VERSION)
        .copied()
        .map_or_else(|| Version::Wal.into(), RawVersion)
}

/// Amphora: what a page's delta is made against: the log's generation, the last frame the writer
/// sees, and the most bytes a delta may take.
struct Against {
    generation: u32,
    upto: u64,
    most: usize,
    /// Deltas in a row the generation's format allows (`packed::most_deltas`).
    deepest: u8,
}

/// Amphora: how a commit logs a page (decisions 17 and 39).
enum Logging {
    /// The bytes that changed since the version of it the log holds: (its depth, its chain's delta
    /// bytes since its image, this delta's included, its runs).
    Delta(u8, u32, Vec<u8>),
    /// Its image, ending a chain the delta would take past its bound: the page's latest frame in
    /// the generation is the version its buffer holds.
    Ends,
    /// Its image, the page new to the log's chains: new to the generation, read back past the
    /// cache, or its latest frame not the version its buffer holds.
    New,
}

/// Amphora: a read of pages from packed records (`WalFile::begin_read_record`): each page's
/// version at `head`, rebuilt from the records of its chain, each record read at most once.
struct RecordRead {
    head: u64,
    generation: u32,
    /// Whether a chain may begin at a page frame (decision 39): a frame of a chain that is no
    /// record is then read as its page's image; in a generation of another format it is a fault.
    frames_begin_chains: bool,
    page_size: usize,
    page_len: i32,
    frame_len: usize,
    file: Arc<dyn File>,
    records: Arc<RwLock<Records>>,
    /// The read it is asked in: its records are kept, and its pages given, while that one stands.
    asked: Asked,
    readers: Vec<PageReader>,
    state: SpinLock<ReadState>,
    /// What the read's callers wait on, finished (and taken) once every record is in.
    done: SpinLock<Option<Completion>>,
}

/// Amphora: a page a [`RecordRead`] reads.
struct PageReader {
    page: u32,
    /// The page's last frames up to the read's head, oldest first: its chain ends them.
    frames: Vec<u64>,
    complete: Box<ReadComplete>,
    image: Arc<Buffer>,
}

/// Amphora: what a [`RecordRead`] has of a frame of a chain: a record, decoded, or a page frame's
/// page, the image a chain begins at (decision 39).
#[derive(Clone)]
enum Held {
    Record(Arc<Record>),
    Page(Arc<Buffer>),
}

/// Amphora: the frames a [`RecordRead`] has, the reads it waits on, and the first failure.
#[derive(Default)]
struct ReadState {
    have: FxHashMap<u64, Held>,
    pending: usize,
    failed: Option<CompletionError>,
}

/// Amphora: where a page's chain stands in the records read so far.
enum Walk {
    /// Back to its image.
    Whole,
    /// The record at this frame is wanted next.
    Wants(u64),
    /// It doesn't hold: a record without the page, or no image within its frames.
    Broken,
}

impl RecordRead {
    /// Moves the read on: reads the frames its chains want next (records not decoded already, and
    /// where a chain begins at a page frame, that frame), and finishes once none is wanted.
    /// Records found decoded let it go on at once; once it waits on a read, the last read to end
    /// calls it again ([`RecordRead::arrived`]). While it issues reads it holds a count of its own,
    /// so a read that ends at once never calls it back within itself.
    fn drive(self: &Arc<Self>) {
        loop {
            let (failed, wants) = {
                let st = self.state.lock();
                let wants: Vec<u64> = match st.failed {
                    Some(_) => Vec::new(),
                    None => {
                        let mut wants: Vec<u64> = self
                            .readers
                            .iter()
                            .filter_map(|reader| match Self::walk(reader, &st.have) {
                                Walk::Wants(frame) => Some(frame),
                                Walk::Whole | Walk::Broken => None,
                            })
                            .collect();
                        wants.sort_unstable();
                        wants.dedup();
                        wants
                    }
                };
                (st.failed, wants)
            };
            if failed.is_some() || wants.is_empty() {
                let Some(done) = self.done.lock().take() else {
                    return;
                };
                match failed {
                    Some(err) => done.error(self.asked.or_ended(err)),
                    None => done.complete(0),
                }
                return;
            }
            let found: Vec<(u64, Option<u32>, Option<Arc<Record>>)> = {
                let records = self.records.read();
                wants
                    .into_iter()
                    .map(|frame| {
                        (
                            frame,
                            records.slots_of(frame),
                            records.decoded(self.generation, frame),
                        )
                    })
                    .collect()
            };
            let mut reads = Vec::new();
            {
                let mut st = self.state.lock();
                for (frame, slots, record) in found {
                    match record {
                        Some(record) => {
                            st.have.insert(frame, Held::Record(record));
                        }
                        None => reads.push((frame, slots)),
                    }
                }
                st.pending = st.pending.saturating_add(reads.len()).saturating_add(1);
            }
            for (frame, slots) in reads {
                if let Err(err) = self.issue(frame, slots) {
                    let mut st = self.state.lock();
                    st.failed = st.failed.or(Some(err));
                    st.pending = st.pending.saturating_sub(1);
                }
            }
            let waiting = {
                let mut st = self.state.lock();
                st.pending = st.pending.saturating_sub(1);
                st.pending > 0
            };
            if waiting {
                return;
            }
        }
    }

    /// Starts the read of the frame at `frame`: the `slots` of the record there, or where it is no
    /// record and a chain may begin at a page frame, that frame's page.
    fn issue(
        self: &Arc<Self>,
        frame: u64,
        slots: Option<u32>,
    ) -> std::result::Result<(), CompletionError> {
        let corrupt = CompletionError::PackedRecordCorrupt {
            frame_id: frame,
            page_idx: 0,
        };
        let at = frame
            .checked_sub(1)
            .and_then(|index| index.checked_mul(u64::try_from(self.frame_len).ok()?))
            .and_then(|at| at.checked_add(WAL_HEADER_SIZE as u64))
            .ok_or(corrupt)?;
        let (len, offset) = match slots {
            Some(slots) => (
                usize::try_from(slots)
                    .ok()
                    .and_then(|slots| slots.checked_mul(self.frame_len))
                    .ok_or(corrupt)?,
                at,
            ),
            None if self.frames_begin_chains => (
                self.page_size,
                at.checked_add(WAL_FRAME_HEADER_SIZE as u64)
                    .ok_or(corrupt)?,
            ),
            None => return Err(corrupt),
        };
        let record = slots.is_some();
        let me = self.clone();
        let c = Completion::new_read(Arc::new(Buffer::new_temporary(len)), move |res| {
            me.arrived(frame, record, len, offset, res);
            None
        });
        match self.file.pread(offset, c) {
            Ok(_) => Ok(()),
            Err(LimboError::CompletionError(err)) => Err(err),
            Err(_) => Err(CompletionError::IOError(
                std::io::ErrorKind::Other,
                "packed log read",
            )),
        }
    }

    /// The read of the frame at `frame` ended (a record's slots where `record`, else a page
    /// frame's page): the last of a round moves the read on.
    fn arrived(
        self: &Arc<Self>,
        frame: u64,
        record: bool,
        len: usize,
        offset: u64,
        res: std::result::Result<(Arc<Buffer>, i32), CompletionError>,
    ) {
        let held = match res {
            Err(err) => Err(err),
            Ok((buf, read)) if usize::try_from(read).ok() == Some(len) && !record => {
                Ok(Held::Page(buf))
            }
            Ok((buf, read)) if usize::try_from(read).ok() == Some(len) => {
                packed::gather(buf.as_slice(), self.page_size)
                    .and_then(|payload| Record::decode(&payload, self.page_size))
                    .map(|decoded| Held::Record(Arc::new(decoded)))
                    .map_err(|e| {
                        mark_unlikely();
                        self.record_fault(frame, 0, &format_args!("record at frame {frame}: {e}"))
                    })
            }
            Ok((_, read)) => Err(CompletionError::ShortReadWalFrame {
                offset,
                expected: len,
                actual: usize::try_from(read).unwrap_or(0),
            }),
        };
        // Kept for other reads only while this one's segment is its own (decision 45).
        let held = match held {
            Ok(Held::Record(decoded)) => self
                .asked
                .admit(|| {
                    self.records.write().keep(
                        self.generation,
                        frame,
                        decoded.clone(),
                        self.page_size,
                    );
                })
                .map(|()| Held::Record(decoded))
                .ok_or(CompletionError::SnapshotTooOld),
            other => other,
        };
        let last = {
            let mut st = self.state.lock();
            match held {
                Ok(held) => {
                    st.have.insert(frame, held);
                }
                Err(err) => st.failed = st.failed.or(Some(err)),
            }
            st.pending = st.pending.saturating_sub(1);
            st.pending == 0
        };
        if last {
            self.drive();
        }
    }

    /// What a record or a chain that doesn't hold is: the log's, said and refused as corrupt, or,
    /// where the log's owner ended the read it was asked in, whose frames may be another
    /// generation's since, that (decision 45).
    fn record_fault(
        &self,
        frame_id: u64,
        page_idx: usize,
        why: &dyn fmt::Display,
    ) -> CompletionError {
        if self.asked.is_ended() {
            return CompletionError::SnapshotTooOld;
        }
        tracing::error!("packed log at frame {}: {why}", self.head);
        CompletionError::PackedRecordCorrupt { frame_id, page_idx }
    }

    /// Where `reader`'s chain stands in `have`: a page frame is an image it begins at.
    fn walk(reader: &PageReader, have: &FxHashMap<u64, Held>) -> Walk {
        for frame in reader.frames.iter().rev() {
            match have.get(frame) {
                None => return Walk::Wants(*frame),
                Some(Held::Page(_)) => return Walk::Whole,
                Some(Held::Record(record)) => match record.body(reader.page) {
                    None => return Walk::Broken,
                    Some(packed::Body::Image(_)) => return Walk::Whole,
                    Some(packed::Body::Delta { .. }) => {}
                },
            }
        }
        Walk::Broken
    }

    /// `reader`'s page rebuilt from its chain in `have`, checking that the chain's depths count
    /// down to its image.
    fn rebuild(&self, reader: &PageReader, have: &FxHashMap<u64, Held>) -> Result<Vec<u8>> {
        let broken = || LimboError::Corrupt(format!("packed log: page {}'s chain", reader.page));
        let mut chain = Vec::new();
        for frame in reader.frames.iter().rev() {
            let body = match have.get(frame) {
                Some(Held::Record(record)) => record.body(reader.page),
                Some(Held::Page(page)) => Some(packed::Body::Image(page.as_slice())),
                None => None,
            }
            .ok_or_else(broken)?;
            let image = matches!(body, packed::Body::Image(_));
            chain.push(body);
            if image {
                break;
            }
        }
        let deltas = chain.len().checked_sub(1).ok_or_else(broken)?;
        for (newer, body) in chain.iter().enumerate() {
            if usize::from(body.depth()).checked_add(newer) != Some(deltas) {
                return Err(broken());
            }
        }
        packed::rebuild(&chain, self.page_size)
    }

    /// Gives each reader its page (or `res`'s error), returning the first error any gave back.
    fn deliver(
        &self,
        res: std::result::Result<(Arc<Buffer>, i32), CompletionError>,
    ) -> Option<CompletionError> {
        let have = self.state.lock().have.clone();
        let mut first = None;
        for reader in &self.readers {
            let given = match &res {
                Err(err) => {
                    (reader.complete)(Err(*err));
                    Some(*err)
                }
                Ok(_) => match self.rebuild(reader, &have) {
                    Ok(page) if page.len() == reader.image.len() => {
                        reader.image.as_mut_slice().copy_from_slice(&page);
                        (reader.complete)(Ok((reader.image.clone(), self.page_len)))
                    }
                    rebuilt => {
                        mark_unlikely();
                        let page_idx = usize::try_from(reader.page).unwrap_or(usize::MAX);
                        let err = match rebuilt {
                            Err(e) => self.record_fault(self.head, page_idx, &e),
                            Ok(page) => self.record_fault(
                                self.head,
                                page_idx,
                                &format_args!("a page of {} bytes", page.len()),
                            ),
                        };
                        (reader.complete)(Err(err));
                        Some(err)
                    }
                },
            };
            first = first.or(given);
        }
        first
    }
}

/// Metadata published by the coordination backend once a WAL commit becomes visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalCommitState {
    max_frame: u64,
    last_checksum: (u32, u32),
    transaction_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoordinationCheckpointGuardKind {
    Read0,
    Writer,
    /// The writer's lock without read mark 0: reads of the file alone go on beside a checkpoint
    /// with nothing to copy under them.
    WriterBesideFileReads,
}

/// Coordination operations that back the WAL's authoritative state.
trait WalCoordination: Debug + Send + Sync {
    /// Load the current authoritative WAL snapshot.
    fn load_snapshot(&self) -> WalSnapshot;

    /// Amphora (lane constants-22): the event every release of this log's locks fires, when every
    /// holder is in this process: None for a log shared across processes, whose holders elsewhere
    /// release unseen.
    fn lock_release(&self) -> Option<Arc<LockRelease>> {
        None
    }

    /// Amphora: whether `ensure_local_frame_cache_covers` has anything to do: only under another
    /// process's authority is there a fallback cache to fill, so a reader in one process builds no
    /// snapshot for it on every page it looks up.
    fn fills_local_frame_cache(&self) -> bool {
        false
    }

    /// Ensure any process-local fallback cache is complete for `snapshot`.
    fn ensure_local_frame_cache_covers(
        &self,
        _io: &Arc<dyn IO>,
        _snapshot: WalSnapshot,
    ) -> Result<()> {
        Ok(())
    }

    /// Publish a newly committed WAL state snapshot.
    fn publish_commit(&self, commit: WalCommitState);

    /// Publish the highest frame durably backfilled during checkpoint.
    fn publish_backfill(&self, max_frame: u64);

    /// Install any backend-specific durable proof before publishing backfill.
    /// Returns an optional completion that must finish before `publish_backfill`.
    fn install_durable_backfill_proof(
        &self,
        max_frame: u64,
        db_size_pages: u32,
        db_header_crc32c: u32,
        sync_type: FileSyncType,
    ) -> Result<Option<Completion>>;

    /// Find the newest frame for `page_id` in `segment` within the caller's visible range.
    fn find_frame(
        &self,
        segment: SegmentId,
        page_id: u64,
        min_frame: u64,
        max_frame: u64,
        frame_watermark: Option<u64>,
    ) -> Option<u64>;

    /// Enumerate the latest visible frame per page in the requested frame range.
    fn iter_latest_frames(&self, min_frame: u64, max_frame: u64) -> Vec<(u64, u64)>;

    /// [`Self::iter_latest_frames`] in `segment`: a checkpoint pass's (decision 45).
    fn iter_segment_frames(
        &self,
        segment: SegmentId,
        min_frame: u64,
        max_frame: u64,
    ) -> Vec<(u64, u64)>;

    /// The log's segments as every process sees them: a checkpoint pass copies
    /// [`Segments::to_copy`] (decision 45's rule 1).
    fn segments(&self) -> Segments;

    /// [`Self::load_snapshot`] of `segment`: a checkpoint pass's (decision 45).
    fn segment_snapshot(&self, segment: SegmentId) -> WalSnapshot;

    /// [`Self::wal_header`] of `segment`: a checkpoint pass's (decision 45).
    fn segment_header(&self, segment: SegmentId) -> WalHeader;

    /// [`Self::publish_backfill`] on `segment`, the one a checkpoint pass copied (decision 45).
    fn publish_segment_backfill(&self, segment: SegmentId, max_frame: u64);

    /// The checkpointer copied the closing segment's last frame and flushed the file: one of its
    /// reset's events (decision 45, The reset).
    fn closing_copied(&self);

    /// Read the current checkpoint epoch used to tag cached WAL pages.
    fn checkpoint_epoch(&self) -> u32;

    /// Advance the checkpoint epoch after checkpoint or restart invalidates cached pages.
    fn bump_checkpoint_epoch(&self) -> u32;

    /// Try to acquire the reader protection needed for `snapshot`: the read mark that guards it
    /// and the segments the read counts on (decision 45), given back together to `end_read_tx`.
    fn try_begin_read_tx(&self, snapshot: WalSnapshot) -> Option<(ReadGuardKind, ReadSpan)>;

    /// Release a read guard previously returned by `try_begin_read_tx`, and give back its span.
    fn end_read_tx(&self, guard: ReadGuardKind, span: ReadSpan);

    /// Try to acquire the WAL writer guard.
    fn try_begin_write_tx(&self) -> bool;

    /// Release a previously acquired WAL writer guard.
    fn end_write_tx(&self);

    /// Acquire the checkpoint-related locks needed for `mode`, read mark 0 on `segment`, the one
    /// the pass copies (decision 45).
    fn acquire_checkpoint_guard(
        &self,
        mode: CheckpointMode,
        segment: SegmentId,
    ) -> Result<CoordinationCheckpointGuardKind>;

    /// Acquire the remaining checkpoint-related locks for VACUUM when the
    /// caller already owns the raw process-local checkpoint lock.
    ///
    /// On error, implementations must release that held checkpoint lock before
    /// returning.
    ///
    fn acquire_vacuum_checkpoint_guard_from_held_lock(
        &self,
        segment: SegmentId,
    ) -> Result<CoordinationCheckpointGuardKind>;

    /// Release the checkpoint-related locks previously acquired for `guard` on `segment`.
    fn release_checkpoint_guard(&self, guard: CoordinationCheckpointGuardKind, segment: SegmentId);

    /// Compute the highest frame of `segment` a checkpoint may safely backfill and refresh its
    /// read marks.
    fn determine_max_safe_checkpoint_frame(&self, segment: SegmentId, max_frame: u64) -> u64;

    /// Lowest read-mark frame any reader is currently pinned at, or `None` if none. Read-only.
    fn min_pinned_read_frame(&self) -> Option<u64>;

    /// Move a checkpoint's read mark 0 from the segment its last pass copied to the one its next
    /// pass copies, its other locks kept (decision 45). On error the mark stays where it was.
    fn move_checkpoint_guard(&self, from: SegmentId, to: SegmentId) -> Result<()>;

    /// The writer's switch to the log's free segment, every frame of the current one in the file
    /// (decision 45): the segment now current. None, with nothing changed, while the other one
    /// closes or where the current one holds no frame. The caller holds the write lock.
    /// `held` is its own read's mark.
    fn switch(&self, io: &dyn IO, held: ReadGuardKind) -> Result<Option<SegmentId>>;

    /// [`Self::switch`] with no read in the log, as RESTART and TRUNCATE promise: Busy while a read
    /// mark of the current segment guards one. The caller holds a checkpoint's locks and the writer's.
    fn switch_unread(&self, io: &dyn IO) -> Result<Option<SegmentId>>;

    /// Both of the log's files are cut: it starts as a new database's does ([`SharedLog::start_first`]).
    fn start_first(&self, io: &dyn IO) -> Result<()>;

    /// [`SharedLog::restart_first`], for a TRUNCATE of a log that may have no second segment yet:
    /// whether it was that log's. Busy while a read is in it. The caller holds a checkpoint's locks,
    /// read mark 0 among them, and the writer's.
    fn restart_unmarked(&self, _io: &dyn IO) -> Result<bool> {
        Ok(false)
    }

    /// Mark the current segment's header unwritten before its file is cut, and return that file.
    fn prepare_truncate(&self) -> Result<Arc<dyn File>>;

    /// Amphora: whether a new header cuts the log's file back to it, its frames from before the
    /// restart dropped. A shared authority does (its snapshot is checked against the file's
    /// length); in one process the file keeps its length and its frames are overwritten in place,
    /// as SQLite's are.
    fn truncates_orphans(&self) -> bool;

    /// Amphora: whether every frame up to `frame` of the log as it is now is known durable
    /// (`WalSharedRuntime::durable`, in the log's current generation).
    fn durable_through(&self, frame: u64) -> bool;

    /// Return the current WAL header snapshot.
    fn wal_header(&self) -> WalHeader;

    /// Return the WAL file used for durable reads and writes.
    fn wal_file(&self) -> Result<Arc<dyn File>>;

    /// The file of one segment of the log (decision 45).
    fn segment_file(&self, segment: SegmentId) -> Result<Arc<dyn File>>;

    /// The segment the writer appends to (decision 45).
    fn current_segment(&self) -> SegmentId;

    /// Clone the shared WAL state backing this coordination backend.
    fn shared_wal_state(&self) -> Arc<SharedLog>;

    /// Report whether the WAL header has already been written and synced.
    fn wal_is_initialized(&self) -> bool;

    /// Initialize or refresh the WAL header before the first append after restart/truncate.
    fn prepare_wal_header(&self, io: &dyn IO, page_size: PageSize) -> Option<WalHeader>;

    /// Mark the WAL header durable after the header sync completes.
    fn mark_initialized(&self);

    /// Record a newly appended frame in the backend's page-to-frame lookup state.
    fn cache_frame(&self, page_id: u64, frame_id: u64);

    /// Amphora: records a packed record of `slots` slots appended at `head`: its slots, then each
    /// of `pages` at `head`, `cache_frame`'s rewind guard applying to the record as a whole.
    fn cache_record(&self, head: u64, slots: u32, pages: &mut dyn Iterator<Item = u64>);

    /// Amphora: the last frame holding `page_id` up to `upto`, backfilled or not.
    fn latest_frame(&self, page_id: u64, upto: u64) -> Option<u64>;

    /// Amphora: the last `most` frames of `segment` holding `page_id` up to `upto`, oldest first.
    fn page_frames(&self, segment: SegmentId, page_id: u64, upto: u64, most: usize) -> Vec<u64>;

    /// Drop any cached frame mappings newer than `max_frame`.
    fn rollback_cache(&self, max_frame: u64);

    /// Amphora: the distinct pages frames `after + 1 ..= upto` hold, at most `most` of them, or
    /// None when the backend can't say (`changes::ChangeLog`; another process's frames are never
    /// listed): a reader then forgets every page it cached.
    fn changed_pages(&self, _after: u64, _upto: u64, _most: usize) -> Option<Vec<u64>> {
        None
    }

    /// Amphora (W3E): registers the single-process shared-page handle on `SharedLog` so log
    /// switches, restarts, and backfills reclaim obsolete WAL frames and retired generations.
    fn register_shared_pages(&self, _shared: &SharedFile) {}

    /// Amphora (W3E): lock-free monotonic counter incremented whenever a backfill, segment
    /// switch/restart, or closing-segment reset makes reader-cached WAL frames eligible for
    /// pruning.
    fn wal_prune_epoch(&self) -> u64 {
        0
    }

    /// Whether a process-local "last connection" close may run shutdown checkpointing.
    fn should_checkpoint_on_close(&self) -> bool;

    #[cfg(test)]
    #[cfg_attr(
        all(target_os = "windows", not(feature = "experimental_win_iocp")),
        allow(dead_code)
    )]
    fn backend_name(&self) -> &'static str;

    #[cfg(test)]
    fn shared_ptr(&self) -> usize;

    #[cfg(test)]
    #[cfg_attr(
        all(target_os = "windows", not(feature = "experimental_win_iocp")),
        allow(dead_code)
    )]
    fn open_mode_name(&self) -> Option<&'static str> {
        None
    }
}

/// Write-ahead log (WAL).
#[aristo::intent("The WAL subsystem maintains LSN monotonicity, frame commitment ordering, recovery idempotency, checkpoint safety, and group commit atomicity.", id = "wal_protocol_correctness", verify = "neural")]
/// A frame of the log (decision 45): the segment it is in and its number there. Frame numbers
/// start again in each segment, so a number alone names no frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameRef {
    pub segment: SegmentId,
    pub frame: u64,
}

/// Snapshot of one live WAL segment's generation and committed/backfilled frame bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveSegmentState {
    pub segment: SegmentId,
    pub generation: u32,
    pub max_frame: u64,
    pub nbackfills: u64,
}

/// Snapshot of the live WAL segments (current, plus optional closing segment under Decision 45),
/// taken once before scanning a reader's cached WAL pages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveWalState {
    pub current: LiveSegmentState,
    pub closing: Option<LiveSegmentState>,
}

impl Default for LiveWalState {
    fn default() -> Self {
        Self {
            current: LiveSegmentState {
                segment: SegmentId::First,
                generation: 0,
                max_frame: 0,
                nbackfills: 0,
            },
            closing: None,
        }
    }
}

impl LiveWalState {
    /// Returns whether WAL version `(generation, frame)` is backfilled to the database file or
    /// belongs to a retired generation (neither current nor live closing segment, nor newer than
    /// current under RFC 1982 ordering).
    #[inline]
    pub fn is_version_backfilled_or_retired(&self, generation: u32, frame: u64) -> bool {
        if generation == self.current.generation {
            return frame <= self.current.nbackfills;
        }
        if let Some(closing) = self.closing {
            if generation == closing.generation {
                return frame <= closing.nbackfills;
            }
        }
        !generation_is_older(self.current.generation, generation)
    }
}

pub trait Wal: Debug + Send + Sync {
    /// Amphora (lane constants-22): the event a statement busy on this log's locks waits on
    /// ([`LockRelease`]); None when a release may come from another process unseen.
    fn lock_release(&self) -> Option<Arc<LockRelease>> {
        None
    }

    /// Begin a read transaction.
    /// Returns what of the database changed since the connection's last read transaction, for its
    /// page cache to forget: nothing, the pages written since (when they are at most `most`), or
    /// everything (Amphora's `docs/design/store.md`, decision 18).
    fn begin_read_tx(&self, most: usize) -> Result<ReadChange>;
    /// MVCC helper: check if WAL state changed without starting a read tx.
    fn mvcc_refresh_if_db_changed(&self) -> bool;

    /// Begin a write transaction.
    ///
    /// `allowed_auto_actions` controls which automatic WAL maintenance
    /// actions are permitted within this call — currently only
    /// `WalAutoActions::Restart` is consulted (it gates
    /// `switch_before_write`). Callers that own WAL state
    /// externally (e.g. the sync engine) pass an empty set to opt out.
    fn begin_write_tx(&self, allowed_auto_actions: WalAutoActions) -> Result<()>;

    /// End a read transaction.
    fn end_read_tx(&self);

    /// End a write transaction.
    fn end_write_tx(&self);

    /// Amphora: whether this write is to carry page 1 with the versions that keep plain SQLite out
    /// (decision 45, [`Mark::Absent`]).
    fn mark_wanted(&self) -> bool {
        false
    }

    /// Amphora: page 1, written to the file itself, says `version`.
    fn page1_in_file(&self, _version: RawVersion) {}

    /// Amphora: whether SQLite would see the whole database were its page 1 to say version 2 again:
    /// the mark is in the file and both of the log's files are empty, the second's emptiness synced
    /// here. The caller holds the write lock.
    fn may_unmark(&self) -> Result<bool> {
        Ok(false)
    }

    /// Returns true if this WAL instance currently holds a read lock.
    fn holds_read_lock(&self) -> bool;

    /// Returns true if this WAL instance currently holds the write lock.
    fn holds_write_lock(&self) -> bool;

    /// Amphora: while this connection holds the write lock, the log's committed end when its
    /// write transaction began: frames past it are the transaction's own (decision 27). None
    /// otherwise, and from a log that doesn't track it.
    fn write_base(&self) -> Option<u64> {
        None
    }

    /// Whether shutdown checkpointing is valid when this process closes its last connection.
    fn should_checkpoint_on_close(&self) -> bool;

    /// Find the latest frame containing a page.
    ///
    /// optional frame_watermark parameter can be passed to force WAL to find frame not larger than watermark value
    /// frame_watermark must be in range [last checkpointed frame, max_frame], otherwise method returns an error
    fn find_frame(&self, page_id: u64, frame_watermark: Option<u64>) -> Result<Option<FrameRef>>;

    /// The checkpoint sequence of the generation `frame`'s segment holds in this connection's
    /// read. The shared pages key a frame's image by it, since frame numbers start again in each
    /// segment (decision 45).
    fn frame_generation(&self, frame: FrameRef) -> u32;

    /// Amphora: what this connection's read under way holds of the log, which the log's owner can
    /// end (decision 45): what a read of the log, the file or the shared pages brings is taken in
    /// only while it isn't. None for a log that can't be ended so.
    fn read_hold(&self) -> Option<&Arc<ReadHold>> {
        None
    }

    /// Read a frame from the WAL. The read is added to `group`, when
    /// given, before it is submitted.
    fn read_frame(
        &self,
        at: FrameRef,
        page: PageRef,
        buffer_pool: Arc<BufferPool>,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Completion>;

    /// Read a contiguous run of WAL frames with a single `pread`.
    /// For each `i`, `pages[i]` receives the decoded page body of frame
    /// `start_frame + i`. This method is a batched version of `read_frame`.
    ///
    /// If `scratch_buf` is `Some`, it is used as the pread destination (must
    /// have length exactly `(page_size + WAL_FRAME_HEADER_SIZE) * pages.len()`).
    /// Otherwise a fresh temporary buffer is allocated. VACUUM passes a
    /// pre-allocated buffer to amortize the ~batch-size allocation across
    /// batches.
    ///
    /// The read is added to `group`, when given, before it is submitted.
    fn read_frames_batch(
        &self,
        start: FrameRef,
        pages: &[PageRef],
        buffer_pool: Arc<BufferPool>,
        scratch_buf: Option<Arc<Buffer>>,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Completion>;

    /// Read a raw WAL frame with its on-disk header and page body decoded by
    /// the configured encryption context or external page codec.
    fn read_frame_raw(&self, frame_id: u64, frame: &mut [u8]) -> Result<Completion>;

    /// Write an in-memory page as a WAL frame.
    ///
    /// TursoDB uses `page_no` and `size_after` from the supplied header, applies
    /// any configured page transform to the body, and overwrites the checksum.
    fn write_frame_raw(
        &self,
        buffer_pool: Arc<BufferPool>,
        frame_id: u64,
        page_id: u64,
        db_size: u64,
        page: &[u8],
        sync_type: FileSyncType,
    ) -> Result<()>;

    /// Prepare WAL header for the future append
    /// Most of the time this method will return Ok(None)
    fn prepare_wal_start(&self, page_sz: PageSize) -> Result<Option<Completion>>;

    fn prepare_wal_finish(&self, sync_type: FileSyncType) -> Result<Completion>;

    /// Prepare a batch of WAL frames for durable commit/append to the log.
    fn prepare_frames(
        &self,
        pages: &[PageRef],
        page_sz: PageSize,
        db_size_on_commit: Option<u32>,
        prev: Option<&PreparedFrames>,
    ) -> Result<PreparedFrames>;

    /// For each prepared frame, update in-memory WAL index and rolling checksum
    /// and advance max_frame to make committed frames visible to readers.
    fn commit_prepared_frames(&self, prepared: &[PreparedFrames]);

    /// Mark in-memory pages clean and set WAL tags after durable commit.
    fn finalize_committed_pages(&self, prepared: &[PreparedFrames]);

    /// Return a handle to the underlying File.
    fn wal_file(&self) -> Result<Arc<dyn File>>;

    /// Write a bunch of frames to the WAL.
    /// db_size is the database size in pages after the transaction finishes.
    /// db_size is set  -> last frame written in transaction
    /// db_size is none -> non-last frame written in transaction
    fn append_frames_vectored(&self, pages: Vec<PageRef>, page_sz: PageSize) -> Result<Completion>;

    /// Amphora: chains again the checksums of the frames this write transaction wrote a page back
    /// over, and of every frame after them, read back from the log (Amphora's
    /// `docs/design/store.md`, decision 30). A commit does this before it prepares its frames, which
    /// chain on from them; done at once when it wrote over none.
    fn rechain(&self) -> IOResultOr<()>;

    /// Complete append of frames by updating shared wal state. Before this
    /// all changes were stored locally.
    fn finish_append_frames_commit(&self) -> Result<()>;

    fn should_checkpoint(&self, checkpoint_threshold: u32) -> bool;
    /// Checkpoint the WAL into the database file.
    /// `sync_mode` controls the WAL durability barrier: unless it is
    /// [SyncMode::Off], the WAL is fsynced before any frame is backfilled so
    /// that a crash mid-backfill can always be healed by WAL recovery.
    fn checkpoint(
        &self,
        pager: &Pager,
        mode: CheckpointMode,
        sync_mode: SyncMode,
    ) -> IOResultOr<CheckpointResult>;
    fn install_durable_backfill_proof(
        &self,
        max_frame: u64,
        db_size_pages: u32,
        db_header_crc32c: u32,
        sync_type: FileSyncType,
    ) -> Result<Option<Completion>>;
    fn publish_backfill(&self, max_frame: u64);
    fn sync(&self, sync_type: FileSyncType) -> Result<Completion>;
    fn is_syncing(&self) -> bool;
    /// Whether the WAL file is dirty: frames were appended that no successful
    /// WAL fsync has covered yet. A dirty WAL owes an fsync before a commit
    /// may be reported durable, even when the committer itself has no dirty
    /// pages to write (e.g. frames inserted through [Wal::write_frame_raw]).
    fn is_dirty(&self) -> bool;
    fn get_max_frame_in_wal(&self) -> u64;
    fn get_checkpoint_seq(&self) -> u32;
    fn get_max_frame(&self) -> u64;
    /// This connection's frozen `(checkpoint_seq, max_frame)`: for a reader it is the WAL read
    /// mark installed at `begin_read_tx`; for a writer it is the position after its last commit.
    /// Used by MVCC to gate btree reads on physical reachability (a materialization at WAL
    /// position `P` is reachable iff `P <= this`, lexicographically). See `RootEntry`.
    fn connection_wal_pos(&self) -> (u32, u64);
    /// The lowest WAL frame any active reader is currently pinned at (across the read-mark
    /// slots), or `None` if no reader holds a slot. This is the authoritative set of pinned
    /// readers — it includes a reader that has called `begin_read_tx` but not yet published an
    /// MVCC transaction — so the MVCC checkpoint uses it as the version-store GC floor (a row
    /// whose btree page was materialized past a pinned reader's frame is invisible in that
    /// reader's snapshot, so its version-store copy must be retained).
    fn min_pinned_read_frame(&self) -> Option<u64>;
    fn get_min_frame(&self) -> u64;
    /// The shared backfill boundary: WAL frames at or below this are durably copied into the DB
    /// file, so a version materialized there is reachable by EVERY snapshot (including a db-file
    /// reader pinned at the boundary). Used as the passive-checkpoint version-store GC floor.
    fn backfill_frame(&self) -> u64;
    fn rollback(&self, rollback_to: Option<RollbackTo>);
    fn abort_checkpoint(&self);
    fn get_last_checksum(&self) -> (u32, u32);

    /// Return unique set of pages changed **after** frame_watermark position and until current WAL session max_frame_no
    fn changed_pages_after(&self, frame_watermark: u64) -> Result<Vec<u32>>;

    fn set_io_context(&self, ctx: IOContext);

    /// Update the max frame to the current shared max frame.
    /// Currently this is only used for MVCC as it takes care of write conflicts on its own.
    /// This should't be used with regular WAL mode.
    fn update_max_frame(&self);

    /// The frames the log's segments hold, and how many of them are in the DB file (decision 45).
    fn frames_and_copied(&self) -> (u64, u64);

    /// Start the log again in its free segment, after a RESTART's copy and the DB file's sync
    /// (decision 45). Busy while a read is in the log.
    fn restart_wal(&self, result: &CheckpointResult) -> Result<()>;

    /// Start the log again and truncate its files to zero, each cut synced. This is called AFTER the
    /// DB file has been synced during TRUNCATE checkpoint mode, ensuring data durability. Busy while
    /// a read is in the log. The result parameter tracks the I/O's progress.
    fn truncate_wal(
        &self,
        result: &mut CheckpointResult,
        sync_type: FileSyncType,
    ) -> IOResultOr<()>;

    /// Try to acquire the checkpoint serialization lock. Returns `Busy` if
    /// another checkpointer or VACUUM already holds it. Used by plain VACUUM
    /// to fail fast if a concurrent checkpoint would block later.
    fn try_begin_vacuum_checkpoint_lock(&self) -> Result<()>;

    /// Release the checkpoint serialization lock acquired by
    /// `try_begin_vacuum_checkpoint_lock`.
    fn release_vacuum_checkpoint_lock(&self);

    /// Amphora (W3E): attaches the single-process `SharedFile` to `SharedLog` for WAL generation
    /// and backfill reclamation.
    fn register_shared_pages(&self, _shared: &SharedFile) {}

    /// Amphora (W3E): attaches a connection's `PageCache` weakly to its `ReadHold` so idle
    /// readers release superseded/backfilled WAL buffers on WAL switch and checkpoint backfill.
    fn register_page_cache(&self, _cache: Weak<RwLock<PageCache>>) {}

    /// Amphora (W3E): this connection's current snapshot `min_frame` (`nbackfills + 1` in active
    /// snapshot, or `0` before the first read).
    fn local_min_frame(&self) -> u64 {
        0
    }

    /// Amphora (W3E): lock-free monotonic counter incremented on WAL backfill advance, segment
    /// switch/restart, or closing-segment reset so `Pager::end_read_tx` skips pruning with one
    /// `Acquire` atomic load when nothing changed.
    fn wal_prune_epoch(&self) -> u64 {
        0
    }

    /// Amphora (W3E): snapshots the live WAL segments (current + optional closing, Decision 45)
    /// once so cache-pruning loops do not re-acquire segment locks per tracked page.
    fn live_wal_state(&self) -> LiveWalState {
        LiveWalState::default()
    }

    /// Amphora (W3E): whether `frame` for `page_id` is already superseded by a newer committed
    /// frame or already backfilled to the database file.
    fn is_frame_superseded(&self, _page_id: u64, _frame: FrameRef) -> bool {
        false
    }

    /// Amphora (W3E): whether WAL version `(generation, frame)` for `page_id` is superseded
    /// against a pre-taken [`LiveWalState`] snapshot (retired generation, backfilled, or
    /// overwritten by a newer committed frame in either live segment).
    fn is_version_superseded_in_state(
        &self,
        _state: &LiveWalState,
        _page_id: u64,
        _generation: u32,
        _frame: u64,
    ) -> bool {
        false
    }

    /// Amphora (W3E): whether WAL version `(generation, frame)` for `page_id` is superseded by
    /// the live WAL state (retired generation, backfilled, or overwritten by a newer committed
    /// frame in either live segment).
    fn is_version_superseded(&self, _page_id: u64, _generation: u32, _frame: u64) -> bool {
        false
    }

    /// Amphora (W3E): whether the database-file version of `page_id` is already superseded by an
    /// unbackfilled committed WAL frame in the live log.
    fn is_file_page_superseded(&self, _page_id: u64) -> bool {
        false
    }

    /// Acquire exclusive WAL access. This will block all new readers and writers. Also,
    /// this routine succeeds only if no other transactions are active. This is used by
    /// VACUUM routine.
    ///
    ///
    /// VACUUM: take `vacuum_lock` exclusively, take the WAL write lock, and install
    /// the source snapshot that VACUUM will copy from.
    ///
    /// This does not acquire a physical read-mark lock. The exclusive snapshot
    /// is protected by `vacuum_lock`: normal readers hold that lock shared for
    /// their read transaction, so once the exclusive lock is acquired no new
    /// normal reader or writer can enter.
    fn begin_vacuum_blocking_tx(&self) -> Result<()>;

    /// Checkpoint using a checkpoint lock already held by the caller. The
    /// method consumes that raw checkpoint-lock ownership: on success the guard
    /// is held by the checkpoint state machine, and on early failure it is
    /// released before returning.
    fn vacuum_checkpoint_with_held_lock(
        &self,
        pager: &Pager,
        sync_mode: SyncMode,
    ) -> IOResultOr<CheckpointResult>;

    /// Release the exclusive VACUUM lock acquired by `begin_vacuum_blocking_tx`.
    /// VACUUM calls this once done, after which new
    /// readers and writers may proceed again.
    fn release_vacuum_lock(&self);

    #[cfg(any(test, debug_assertions))]
    fn as_any(&self) -> &dyn std::any::Any;
}

#[derive(Debug)]
struct InProcessWalCoordination {
    log: Arc<SharedLog>,
    /// Amphora: the log's lookups without the shared state's lock (G3 step 2, decision 40), through
    /// the index of the segment they search ([`SharedLog::read_index`]). False where another
    /// process writes the log too (the shared-memory backend's fallback): its index is filled from
    /// the other processes' frames by paths this one doesn't see.
    lock_free: bool,
}

impl InProcessWalCoordination {
    /// Build the in-process coordination backend over the existing shared WAL state.
    fn new(log: Arc<SharedLog>) -> Self {
        Self {
            log,
            lock_free: true,
        }
    }

    /// The shared-memory backend's fallback: every lookup under the locks.
    #[cfg(host_shared_wal)]
    fn fallback(log: Arc<SharedLog>) -> Self {
        Self {
            log,
            lock_free: false,
        }
    }

    fn find_frame_locked(
        &self,
        segment: SegmentId,
        page_id: u64,
        min_frame: u64,
        max_frame: u64,
        frame_watermark: Option<u64>,
    ) -> Option<u64> {
        let shared = self.log.segment(segment).read();
        let frame_cache = shared.runtime.frame_cache.read();
        let range = frame_watermark
            .map(|x| 0..=x)
            .unwrap_or(min_frame..=max_frame);
        let result = frame_cache
            .get(&page_id)
            .and_then(|frames| shared.runtime.latest_frame_in_range(frames, &range));
        result
    }

    /// Something other than an append changed the frame index: what the lock-free path built from
    /// it is stale.
    fn index_changed(shared: &WalFileShared) {
        shared.runtime.read_index.invalidate();
    }

    #[cfg(test)]
    fn try_read_mark_shared(&self, slot: usize) -> bool {
        self.log.current().read().runtime.read_locks[slot].read()
    }

    fn try_read_mark_exclusive(&self, slot: usize) -> bool {
        self.try_segment_read_mark_exclusive(self.log.current_id(), slot)
    }

    /// Take `slot` of `segment` exclusively: a checkpoint pass's read mark 0 is its segment's.
    fn try_segment_read_mark_exclusive(&self, segment: SegmentId, slot: usize) -> bool {
        self.log
            .segment(segment)
            .read()
            .runtime
            .read_locks
            .get(slot)
            .is_some_and(|read_lock| read_lock.write())
    }

    fn unlock_read_mark(&self, slot: usize) {
        self.unlock_segment_read_mark(self.log.current_id(), slot);
    }

    /// Unlock `slot` on `segment`: a read's guard is released on the segment it was locked on.
    fn unlock_segment_read_mark(&self, segment: SegmentId, slot: usize) {
        if let Some(read_lock) = self
            .log
            .segment(segment)
            .read()
            .runtime
            .read_locks
            .get(slot)
        {
            read_lock.unlock();
        }
        self.log.released.notify();
    }

    #[cfg(test)]
    fn read_mark_value(&self, slot: usize) -> u32 {
        self.log.current().read().runtime.read_locks[slot].get_value()
    }

    fn snapshot_of(shared: &WalFileShared) -> WalSnapshot {
        // Amphora: the generation without the header's lock (decision 28).
        let checkpoint_seq = shared.metadata.wal_header.checkpoint_seq();
        WalSnapshot {
            max_frame: shared.metadata.max_frame.load(Ordering::Acquire),
            nbackfills: shared.metadata.nbackfills.load(Ordering::Acquire),
            last_checksum: shared.metadata.last_checksum,
            checkpoint_seq,
            transaction_count: shared.metadata.transaction_count.load(Ordering::Acquire),
        }
    }

    fn min_held_read_frame(shared: &WalFileShared) -> Option<u64> {
        let mut min: Option<u64> = None;
        for lock in shared.runtime.read_locks.iter().take(5).skip(1) {
            if let Some(v) = lock.held_value() {
                if v != READMARK_NOT_USED {
                    let f = u64::from(v);
                    min = Some(min.map_or(f, |m: u64| m.min(f)));
                }
            }
        }
        min
    }

    fn prune_backfilled_state(shared: &WalFileShared, max_frame: u64) {
        let min_reader = Self::min_held_read_frame(shared);
        Self::prune_backfilled_state_with_reader(shared, max_frame, min_reader);
    }

    fn prune_backfilled_state_with_reader(
        shared: &WalFileShared,
        max_frame: u64,
        min_reader: Option<u64>,
    ) {
        let horizon = min_reader.map_or(max_frame, |m| m.min(max_frame));
        if horizon == 0 {
            return;
        }
        let format = WalFile::format(&shared.metadata.wal_header.lock());
        if format == LogFormat::Pages {
            let initial_high_water = shared
                .runtime
                .frame_cache_high_water
                .load(Ordering::Acquire);
            {
                let changes = shared.runtime.changes.lock();
                if horizon.min(initial_high_water) <= changes.pruned_horizon()
                    && !changes.can_prune_through(horizon)
                {
                    return;
                }
            }
            let mut frame_cache = shared.runtime.frame_cache.write();
            let cache_len = frame_cache.len();
            let high_water = shared
                .runtime
                .frame_cache_high_water
                .load(Ordering::Acquire);
            let cache_horizon = horizon.min(high_water);
            let work = {
                let mut changes = shared.runtime.changes.lock();
                let prev_pruned = changes.pruned_horizon();
                let work = if cache_horizon > prev_pruned && cache_len > 0 {
                    Some(changes.pages(prev_pruned, cache_horizon, cache_len))
                } else {
                    None
                };
                if cache_horizon > prev_pruned {
                    changes.advance_pruned_horizon(cache_horizon);
                }
                changes.prune_through(horizon);
                work
            };
            if let Some(changed) = work {
                match changed {
                    Some(pages) => {
                        for page_id in pages {
                            if let Some(frames) = frame_cache.get_mut(&page_id) {
                                frames.prune_before(cache_horizon);
                            }
                        }
                    }
                    None => {
                        for frames in frame_cache.values_mut() {
                            frames.prune_before(cache_horizon);
                        }
                    }
                }
            }
            return;
        }
        shared.runtime.changes.lock().prune_through(horizon);
    }

    /// Lowest read-mark frame across slots currently held by a reader (1..5; slot 0 is the
    /// db-file read mark), or `None` if no reader holds a slot. Read-only / lock-free.
    fn min_pinned_read_frame_inner(&self) -> Option<u64> {
        let shared = self.log.current().read();
        Self::min_held_read_frame(&shared)
    }

    fn try_upgrade_read_mark(&self, slot: usize) -> bool {
        self.log.current().read().runtime.read_locks[slot].upgrade()
    }

    fn downgrade_read_mark(&self, slot: usize) {
        self.log.current().read().runtime.read_locks[slot].downgrade();
        self.log.released.notify();
    }

    /// The read mark that guards a read of `snapshot` begun with `span`, taken on the segment
    /// current when the read began (decision 45).
    fn try_read_mark(&self, snapshot: WalSnapshot, span: &ReadSpan) -> Option<ReadGuardKind> {
        turso_assert!(
            snapshot.max_frame <= u32::MAX as u64,
            "max_frame exceeds u32 read mark range"
        );
        let segment = span.current();
        // One read lock on the shared state for the whole slot selection.
        // The read marks are atomics inside it, so taking the lock once
        // instead of once per access changes nothing about their ordering,
        // and it saves about eight lock round trips per read transaction.
        let shared = self.log.segment(segment).read();
        let read_locks = &shared.runtime.read_locks;
        // A fully backfilled WAL can be ignored: read straight from the
        // database file under read-mark 0. A checkpoint holds read-mark 0
        // exclusively for as long as it runs, though, and that can be several
        // milliseconds. Like SQLite, a reader that cannot get it does not
        // wait for the checkpoint; it falls through and pins its snapshot
        // with one of the read marks below, which the checkpoint does not
        // touch. Every frame it could want is already in the database file,
        // so the read mark only keeps a later checkpoint from restarting
        // the WAL underneath it. Not while the read counts on a closing
        // segment, though: its uncopied frames are in no file (decision 45's
        // rule 2).
        if snapshot.max_frame == snapshot.nbackfills
            && span.closing().is_none()
            && read_locks[0].read()
        {
            if Self::snapshot_of(&shared) != snapshot {
                read_locks[0].unlock();
                self.log.released.notify();
                return None;
            }
            return Some(ReadGuardKind::DbFile(segment));
        }

        let mut best_idx: i64 = -1;
        let mut best_mark: u32 = 0;
        for (idx, read_lock) in read_locks.iter().enumerate().skip(1) {
            let mark = read_lock.get_value();
            // `best_idx == -1` and not `mark > best_mark` alone: a mark
            // pinned at frame 0 is a valid candidate (the empty snapshot
            // in the tail of a RESTART/TRUNCATE checkpoint), and readers
            // must share it rather than exhaust the slots.
            if mark != READMARK_NOT_USED
                && mark <= snapshot.max_frame as u32
                && (best_idx == -1 || mark > best_mark)
            {
                best_mark = mark;
                best_idx = idx as i64;
            }
        }

        if best_idx == -1 || (best_mark as u64) < snapshot.max_frame {
            for (idx, read_lock) in read_locks.iter().enumerate().skip(1) {
                if !read_lock.write() {
                    continue;
                }
                read_lock.set_value_exclusive(snapshot.max_frame as u32);
                best_idx = idx as i64;
                best_mark = snapshot.max_frame as u32;
                read_lock.unlock();
                self.log.released.notify();
                break;
            }
        }

        if best_idx == -1 || !read_locks[best_idx as usize].read() {
            return None;
        }

        let snapshot_after_lock = Self::snapshot_of(&shared);
        let current_slot_mark = read_locks[best_idx as usize].get_value();
        if current_slot_mark != best_mark || snapshot_after_lock != snapshot {
            read_locks[best_idx as usize].unlock();
            self.log.released.notify();
            return None;
        }

        NonZeroUsize::new(best_idx as usize).map(|slot| ReadGuardKind::ReadMark(segment, slot))
    }

    fn try_write_lock(&self) -> bool {
        self.log.write_lock.write()
    }

    fn unlock_write_lock(&self) {
        self.log.write_lock.unlock();
        self.log.released.notify();
    }

    fn try_checkpoint_lock(&self) -> bool {
        self.log.checkpoint_lock.write()
    }

    fn unlock_checkpoint_lock(&self) {
        self.log.checkpoint_lock.unlock();
        self.log.released.notify();
    }
}

impl WalCoordination for InProcessWalCoordination {
    fn load_snapshot(&self) -> WalSnapshot {
        Self::snapshot_of(&self.log.current().read())
    }

    fn publish_commit(&self, commit: WalCommitState) {
        let mut shared = self.log.current().write();
        shared
            .metadata
            .max_frame
            .store(commit.max_frame, Ordering::Release);
        shared.metadata.last_checksum = commit.last_checksum;
        shared
            .metadata
            .transaction_count
            .store(commit.transaction_count, Ordering::Release);
        self.log.released.notify();
    }

    fn lock_release(&self) -> Option<Arc<LockRelease>> {
        Some(Arc::clone(&self.log.released))
    }

    fn publish_backfill(&self, max_frame: u64) {
        let generation = {
            let shared = self.log.current().write();
            shared
                .metadata
                .nbackfills
                .store(max_frame, Ordering::Release);
            Self::prune_backfilled_state(&shared, max_frame);
            shared.metadata.wal_header.checkpoint_seq()
        };
        self.log.purge_after_backfill(generation, max_frame);
    }

    fn install_durable_backfill_proof(
        &self,
        _max_frame: u64,
        _db_size_pages: u32,
        _db_header_crc32c: u32,
        _sync_type: FileSyncType,
    ) -> Result<Option<Completion>> {
        Ok(None)
    }

    fn find_frame(
        &self,
        segment: SegmentId,
        page_id: u64,
        min_frame: u64,
        max_frame: u64,
        frame_watermark: Option<u64>,
    ) -> Option<u64> {
        // Amphora: without the shared state's lock or the index's (G3 step 2, decision 40); what
        // that path can't answer is answered under them. Frame numbers start
        // again in each segment, so the index searched is the segment's (decision 45).
        if self.lock_free {
            let read_index = self.log.read_index(segment);
            let (low, high) = frame_watermark.map_or((min_frame, max_frame), |x| (0, x));
            let index = |build: &mut super::log_index::FromIndex<'_>| {
                let shared = self.log.segment(segment).read();
                build(&shared.runtime.frame_cache.read());
            };
            match read_index.find(page_id, low, high, &index) {
                Lookup::Absent => return None,
                Lookup::Frame(frame) => return Some(frame),
                Lookup::Ask => {}
            }
        }
        self.find_frame_locked(segment, page_id, min_frame, max_frame, frame_watermark)
    }

    fn iter_latest_frames(&self, min_frame: u64, max_frame: u64) -> Vec<(u64, u64)> {
        self.iter_segment_frames(self.log.current_id(), min_frame, max_frame)
    }

    fn segments(&self) -> Segments {
        self.log.segments.load()
    }

    fn segment_snapshot(&self, segment: SegmentId) -> WalSnapshot {
        Self::snapshot_of(&self.log.segment(segment).read())
    }

    fn segment_header(&self, segment: SegmentId) -> WalHeader {
        *self.log.segment(segment).read().metadata.wal_header.lock()
    }

    fn publish_segment_backfill(&self, segment: SegmentId, max_frame: u64) {
        let generation = {
            let shared = self.log.segment(segment).write();
            shared
                .metadata
                .nbackfills
                .store(max_frame, Ordering::Release);
            Self::prune_backfilled_state(&shared, max_frame);
            shared.metadata.wal_header.checkpoint_seq()
        };
        self.log.purge_after_backfill(generation, max_frame);
    }

    fn closing_copied(&self) {
        let closing_gen = self.log.segments.load().closing().map(|id| {
            (
                id,
                self.log
                    .segment(id)
                    .read()
                    .metadata
                    .wal_header
                    .checkpoint_seq(),
            )
        });
        if let Some(Some(reset)) = self.log.segments.update(Segments::copied) {
            if let Some((_, gen)) = closing_gen.filter(|(id, _)| *id == reset) {
                self.log.purge_generations_before(gen.wrapping_add(1));
            } else {
                self.log.purge_older_than_live();
            }
        }
    }

    fn iter_segment_frames(
        &self,
        segment: SegmentId,
        min_frame: u64,
        max_frame: u64,
    ) -> Vec<(u64, u64)> {
        let shared = self.log.segment(segment).read();
        // Amphora: the pages of the frames to copy, from the frames' own list when it holds them
        // all, rather than from every page the log holds, under the lock every page read takes
        // (docs/design/store.md, decision 24).
        let listed = shared
            .runtime
            .changes
            .lock()
            .entries(min_frame.saturating_sub(1), max_frame);
        match listed {
            Some(entries) => latest_by_page(entries),
            None => shared.runtime.scan_latest_frames(min_frame, max_frame),
        }
    }

    fn checkpoint_epoch(&self) -> u32 {
        self.log
            .current()
            .read()
            .runtime
            .epoch
            .load(Ordering::Acquire)
    }

    fn bump_checkpoint_epoch(&self) -> u32 {
        self.log
            .current()
            .read()
            .runtime
            .epoch
            .fetch_add(1, Ordering::Release)
    }

    fn try_begin_read_tx(&self, snapshot: WalSnapshot) -> Option<(ReadGuardKind, ReadSpan)> {
        let span = self.log.begin_read()?;
        match self.try_read_mark(snapshot, &span) {
            Some(guard) => Some((guard, span)),
            None => {
                self.log.end_read(span);
                None
            }
        }
    }

    fn end_read_tx(&self, guard: ReadGuardKind, span: ReadSpan) {
        if let Some((segment, slot)) = guard.read_mark() {
            self.unlock_segment_read_mark(segment, slot);
        }
        self.log.end_read(span);
    }

    fn try_begin_write_tx(&self) -> bool {
        self.try_write_lock()
    }

    fn end_write_tx(&self) {
        self.unlock_write_lock();
    }

    fn acquire_checkpoint_guard(
        &self,
        mode: CheckpointMode,
        segment: SegmentId,
    ) -> Result<CoordinationCheckpointGuardKind> {
        if !self.try_checkpoint_lock() {
            tracing::trace!("CheckpointGuard::new: checkpoint lock failed, returning Busy");
            return Err(LimboError::Busy);
        }
        match mode {
            CheckpointMode::Passive { .. } => {
                if !self.try_segment_read_mark_exclusive(segment, 0) {
                    self.unlock_checkpoint_lock();
                    tracing::trace!("CheckpointGuard: read0 lock failed, returning Busy");
                    return Err(LimboError::Busy);
                }
                Ok(CoordinationCheckpointGuardKind::Read0)
            }
            CheckpointMode::Full | CheckpointMode::Restart | CheckpointMode::Truncate { .. } => {
                if !self.try_write_lock() {
                    self.unlock_checkpoint_lock();
                    tracing::trace!("CheckpointGuard: write lock failed, returning Busy");
                    return Err(LimboError::Busy);
                }
                if self.try_segment_read_mark_exclusive(segment, 0) {
                    return Ok(CoordinationCheckpointGuardKind::Writer);
                }
                let held = self.segment_snapshot(segment);
                if held.max_frame == held.nbackfills {
                    return Ok(CoordinationCheckpointGuardKind::WriterBesideFileReads);
                }
                self.unlock_write_lock();
                self.unlock_checkpoint_lock();
                tracing::trace!("CheckpointGuard: read0 lock failed, returning Busy");
                Err(LimboError::Busy)
            }
        }
    }

    fn acquire_vacuum_checkpoint_guard_from_held_lock(
        &self,
        segment: SegmentId,
    ) -> Result<CoordinationCheckpointGuardKind> {
        if !self.try_segment_read_mark_exclusive(segment, 0) {
            self.unlock_checkpoint_lock();
            tracing::trace!("CheckpointGuard: held VACUUM read0 lock failed, returning Busy");
            return Err(LimboError::Busy);
        }
        if !self.try_write_lock() {
            self.unlock_segment_read_mark(segment, 0);
            self.unlock_checkpoint_lock();
            tracing::trace!("CheckpointGuard: held VACUUM write lock failed, returning Busy");
            return Err(LimboError::Busy);
        }
        Ok(CoordinationCheckpointGuardKind::Writer)
    }

    fn release_checkpoint_guard(&self, guard: CoordinationCheckpointGuardKind, segment: SegmentId) {
        match guard {
            CoordinationCheckpointGuardKind::Writer => {
                self.unlock_write_lock();
                self.unlock_segment_read_mark(segment, 0);
                self.unlock_checkpoint_lock();
            }
            CoordinationCheckpointGuardKind::WriterBesideFileReads => {
                self.unlock_write_lock();
                self.unlock_checkpoint_lock();
            }
            CoordinationCheckpointGuardKind::Read0 => {
                self.unlock_segment_read_mark(segment, 0);
                self.unlock_checkpoint_lock();
            }
        }
    }

    fn determine_max_safe_checkpoint_frame(&self, segment: SegmentId, max_frame: u64) -> u64 {
        turso_assert!(
            max_frame <= u32::MAX as u64,
            "max_frame exceeds u32 read mark range"
        );
        let shared = self.log.segment(segment).read();
        let mut max_safe_frame = max_frame;
        for (read_lock_idx, read_lock) in
            shared.runtime.read_locks.iter().enumerate().take(5).skip(1)
        {
            let this_mark = read_lock.get_value();
            if this_mark < max_safe_frame as u32 {
                let busy = !read_lock.write();
                if !busy {
                    let val = if read_lock_idx == 1 {
                        max_safe_frame as u32
                    } else {
                        READMARK_NOT_USED
                    };
                    read_lock.set_value_exclusive(val);
                    read_lock.unlock();
                    self.log.released.notify();
                } else {
                    max_safe_frame = this_mark as u64;
                }
            }
        }
        max_safe_frame
    }

    fn min_pinned_read_frame(&self) -> Option<u64> {
        self.min_pinned_read_frame_inner()
    }

    fn start_first(&self, io: &dyn IO) -> Result<()> {
        self.log.start_first(io)
    }

    fn move_checkpoint_guard(&self, from: SegmentId, to: SegmentId) -> Result<()> {
        if !self.try_segment_read_mark_exclusive(to, 0) {
            return Err(LimboError::Busy);
        }
        self.unlock_segment_read_mark(from, 0);
        Ok(())
    }

    fn switch(&self, io: &dyn IO, _held: ReadGuardKind) -> Result<Option<SegmentId>> {
        let switched = self.log.switch_copied(io);
        self.log.released.notify();
        switched
    }

    fn switch_unread(&self, io: &dyn IO) -> Result<Option<SegmentId>> {
        let segment = self.log.current_id();
        let held = (1..READ_MARKS)
            .take_while(|&slot| self.try_segment_read_mark_exclusive(segment, slot))
            .count();
        let switched = if held == READ_MARKS.saturating_sub(1) {
            self.log.switch_copied(io)
        } else {
            Err(LimboError::Busy)
        };
        (1..=held).for_each(|slot| self.unlock_segment_read_mark(segment, slot));
        switched
    }

    fn restart_unmarked(&self, io: &dyn IO) -> Result<bool> {
        let segments = self.log.segments.load();
        // Beside a second file its cut would come first, its header the newer one ([`LogCut`]).
        let one_segment = segments.current() == SegmentId::First
            && segments.closing().is_none()
            && !self.log.has_other();
        if !one_segment || self.log.file_is_marked() {
            return Ok(false);
        }
        let held = (1..READ_MARKS)
            .take_while(|&slot| self.try_segment_read_mark_exclusive(SegmentId::First, slot))
            .count();
        let unread = held == READ_MARKS.saturating_sub(1);
        if unread {
            self.log.restart_first(io);
        }
        (1..=held).for_each(|slot| self.unlock_segment_read_mark(SegmentId::First, slot));
        if unread {
            Ok(true)
        } else {
            Err(LimboError::Busy)
        }
    }

    fn truncates_orphans(&self) -> bool {
        false
    }

    fn durable_through(&self, frame: u64) -> bool {
        let shared = self.log.current().read();
        let generation = shared.metadata.wal_header.lock().checkpoint_seq;
        let durable = *shared.runtime.durable.lock();
        durable.is_some_and(|(g, f)| g == generation && frame <= f)
    }

    fn prepare_truncate(&self) -> Result<Arc<dyn File>> {
        let shared = self.log.current().read();
        turso_assert!(
            shared.metadata.enabled.load(Ordering::Relaxed),
            "WAL must be enabled"
        );
        shared.metadata.initialized.store(false, Ordering::Release);
        shared.runtime.file.as_ref().cloned().ok_or_else(|| {
            mark_unlikely();
            LimboError::InternalError("WAL file not open".into())
        })
    }

    fn wal_header(&self) -> WalHeader {
        // Amphora: the header's copy, without the shared state's lock or the header's (decision 40).
        if self.lock_free {
            if let Some(header) = self.log.read_index(self.log.current_id()).header() {
                return header;
            }
        }
        *self.log.current().read().metadata.wal_header.lock()
    }

    fn wal_file(&self) -> Result<Arc<dyn File>> {
        self.segment_file(self.log.current_id())
    }

    fn current_segment(&self) -> SegmentId {
        self.log.current_id()
    }

    fn segment_file(&self, segment: SegmentId) -> Result<Arc<dyn File>> {
        let shared = self.log.segment(segment).read();
        turso_assert!(
            shared.metadata.enabled.load(Ordering::Relaxed),
            "WAL must be enabled"
        );
        shared.runtime.file.as_ref().cloned().ok_or_else(|| {
            mark_unlikely();
            LimboError::InternalError("WAL file not open".into())
        })
    }

    fn wal_is_initialized(&self) -> bool {
        self.log
            .current()
            .read()
            .metadata
            .initialized
            .load(Ordering::Acquire)
    }

    fn prepare_wal_header(&self, io: &dyn IO, page_size: PageSize) -> Option<WalHeader> {
        let beside = self.log.has_other();
        let mut shared: crate::sync::RwLockWriteGuard<'_, WalFileShared> =
            self.log.current().write();
        if shared.metadata.initialized.load(Ordering::Acquire) {
            return None;
        }

        let (header, checksum) = {
            let mut hdr = shared.metadata.wal_header.lock();
            hdr.magic = if cfg!(target_endian = "big") {
                WAL_MAGIC_BE
            } else {
                WAL_MAGIC_LE
            };
            if hdr.page_size == 0 {
                hdr.page_size = page_size.get();
            }
            if hdr.salt_1 == 0 && hdr.salt_2 == 0 {
                hdr.salt_1 = io.generate_random_number() as u32;
                hdr.salt_2 = io.generate_random_number() as u32;
            }
            // Amphora: a generation takes its format as its header is written, and keeps it.
            hdr.file_format = match shared.runtime.format.load(Ordering::Acquire) {
                packed::PAGE_FORMAT if beside => packed::PAGES_BESIDE_FORMAT,
                format => format,
            };

            let prefix = &hdr.as_bytes()[..WAL_HEADER_SIZE - 8];
            let use_native = (hdr.magic & 1) != 0;
            let (c1, c2) = checksum_wal(prefix, &hdr, (0, 0), use_native);
            hdr.checksum_1 = c1;
            hdr.checksum_2 = c2;
            (*hdr, (c1, c2))
        };
        shared.metadata.last_checksum = checksum;
        Some(header)
    }

    fn mark_initialized(&self) {
        self.log
            .current()
            .read()
            .metadata
            .initialized
            .store(true, Ordering::Release);
    }

    fn cache_frame(&self, page_id: u64, frame_id: u64) {
        let shared = self.log.current().read();
        // Amphora: the registry before the frame cache, as every holder of both takes them
        // (`cache_record`). Only a rewind needs it: it is taken first where the frame looks like
        // one, and again, the frame cache let go for its wait, where only the lock shows it to be.
        let mut registry = None;
        let (mut frame_cache, high_water) = loop {
            let frame_cache = shared.runtime.frame_cache.write();
            let high_water = shared
                .runtime
                .frame_cache_high_water
                .load(Ordering::Acquire);
            if frame_id > high_water || registry.is_some() {
                break (frame_cache, high_water);
            }
            drop(frame_cache);
            registry = Some(shared.runtime.records.write());
        };
        // Frame-slot reuse / append-position rewind guard. Within a WAL
        // generation frames are appended with strictly increasing numbers, so
        // a `frame_id` that does not exceed the current high-water means the
        // slots from `frame_id` upward are being overwritten: by frames from a
        // prior uncommitted/aborted append that was never rolled back out of
        // the cache, or by another connection reusing the slots after a
        // rewind. Drop every stale `page -> frame` mapping for those slots
        // before recording the new one, otherwise `find_frame` can return a
        // frame slot that now physically holds a different page (corruption).
        // (Per-page frame lists are kept ascending, so popping the tail
        // `>= frame_id` removes exactly the overwritten suffix.)
        // Amphora: in a mixed generation the slots written again can cut into a record, which then
        // goes from the cache, the record registry and the list of changes whole, from its first
        // slot, as `cache_record`'s guard has it (decision 37).
        let mut cut = None;
        if frame_id <= high_water {
            let mut records = match registry.take() {
                Some(records) => records,
                None => shared.runtime.records.write(),
            };
            let from = records.covering(frame_id).unwrap_or(frame_id);
            records.drop_after(from.saturating_sub(1));
            drop(records);
            Self::index_changed(&shared);
            frame_cache.retain(|_page_id, frames| {
                while frames.last().is_some_and(|&frame| frame >= from) {
                    frames.pop();
                }
                !frames.is_empty()
            });
            cut = Some(from);
        }
        match frame_cache.get_mut(&page_id) {
            Some(frames) => {
                frames.push(frame_id);
            }
            None => {
                frame_cache.insert(page_id, PageFrames::One(frame_id));
            }
        }
        shared
            .runtime
            .read_index
            .appended(&frame_cache, &mut std::iter::once(page_id), frame_id);
        // Amphora: listed in frame order for readers to forget (decision 18).
        let mut changes = shared.runtime.changes.lock();
        if let Some(from) = cut {
            changes.drop_from(from);
        }
        changes.record(frame_id, 1, std::iter::once(page_id));
        drop(changes);
        shared
            .runtime
            .frame_cache_high_water
            .store(frame_id, Ordering::Release);
    }

    fn cache_record(&self, head: u64, slots: u32, pages: &mut dyn Iterator<Item = u64>) {
        let shared = self.log.current().read();
        // The registry before the frame cache, as every holder of both takes them: its write waits
        // for the readers that hold it, and a writer that waits while it holds the frame cache
        // holds up every reader of the log.
        let mut records = shared.runtime.records.write();
        let mut frame_cache = shared.runtime.frame_cache.write();
        let high_water = shared
            .runtime
            .frame_cache_high_water
            .load(Ordering::Acquire);
        let mut cut = None;
        if head <= high_water {
            // `cache_frame`'s guard: the slots from `head` up are written again, and with them any
            // record they cut into.
            let from = records.covering(head).unwrap_or(head);
            Self::index_changed(&shared);
            frame_cache.retain(|_page_id, frames| {
                while frames.last().is_some_and(|&frame| frame >= from) {
                    frames.pop();
                }
                !frames.is_empty()
            });
            records.drop_after(from.saturating_sub(1));
            cut = Some(from);
        }
        // The record's slots are known before any page maps to it.
        records.publish(head, slots);
        drop(records);
        let pages: Vec<u64> = pages.collect();
        for &page_id in &pages {
            match frame_cache.get_mut(&page_id) {
                Some(frames) => frames.push(head),
                None => {
                    frame_cache.insert(page_id, PageFrames::One(head));
                }
            }
        }
        shared
            .runtime
            .read_index
            .appended(&frame_cache, &mut pages.iter().copied(), head);
        let mut changes = shared.runtime.changes.lock();
        // The frames the cut record began at are gone from the cache: from the list too, which the
        // checkpointer reads as the cache (decision 24).
        if let Some(from) = cut {
            changes.drop_from(from);
        }
        changes.record(head, u64::from(slots), pages.into_iter());
        drop(changes);
        let last = head
            .checked_add(u64::from(slots))
            .and_then(|end| end.checked_sub(1))
            .unwrap_or(head);
        shared
            .runtime
            .frame_cache_high_water
            .store(last, Ordering::Release);
    }

    fn latest_frame(&self, page_id: u64, upto: u64) -> Option<u64> {
        let shared = self.log.current().read();
        let frame_cache = shared.runtime.frame_cache.read();
        let frames = frame_cache.get(&page_id)?;
        let end = frames.partition_point(|&frame| frame <= upto);
        frames.get(..end)?.last().copied()
    }

    fn page_frames(&self, segment: SegmentId, page_id: u64, upto: u64, most: usize) -> Vec<u64> {
        let shared = self.log.segment(segment).read();
        let frame_cache = shared.runtime.frame_cache.read();
        let Some(frames) = frame_cache.get(&page_id) else {
            return Vec::new();
        };
        let end = frames.partition_point(|&frame| frame <= upto);
        frames
            .get(end.saturating_sub(most)..end)
            .map(<[u64]>::to_vec)
            .unwrap_or_default()
    }

    fn rollback_cache(&self, max_frame: u64) {
        let shared = self.log.current().read();
        // The registry before the frame cache, as every holder of both takes them (`cache_record`).
        let mut records = shared.runtime.records.write();
        let mut frame_cache = shared.runtime.frame_cache.write();
        Self::index_changed(&shared);
        frame_cache.retain(|_page_id, frames| {
            while frames.last().is_some_and(|&frame| frame > max_frame) {
                frames.pop();
            }
            !frames.is_empty()
        });
        if frame_cache.is_empty() {
            frame_cache.shrink_to_fit();
        } else if frame_cache.len().saturating_mul(4) <= frame_cache.capacity() {
            let target = frame_cache.len().saturating_mul(2);
            frame_cache.shrink_to(target);
        }
        // Amphora: and the packed records past it, and its listed changes.
        records.drop_after(max_frame);
        drop(records);
        shared
            .runtime
            .changes
            .lock()
            .drop_from(max_frame.saturating_add(1));
        // Keep the high-water consistent with the truncation so a subsequent
        // append at `max_frame + 1` is not misread as a rewind.
        if shared
            .runtime
            .frame_cache_high_water
            .load(Ordering::Acquire)
            > max_frame
        {
            shared
                .runtime
                .frame_cache_high_water
                .store(max_frame, Ordering::Release);
        }
    }

    fn should_checkpoint_on_close(&self) -> bool {
        true
    }

    fn changed_pages(&self, after: u64, upto: u64, most: usize) -> Option<Vec<u64>> {
        self.log
            .current()
            .read()
            .runtime
            .changes
            .lock()
            .pages(after, upto, most)
    }

    fn register_shared_pages(&self, shared: &SharedFile) {
        self.log.register_shared_pages(shared);
    }

    fn wal_prune_epoch(&self) -> u64 {
        self.log.wal_prune_epoch()
    }

    #[cfg(test)]
    fn backend_name(&self) -> &'static str {
        "in_process"
    }

    #[cfg(test)]
    fn shared_ptr(&self) -> usize {
        Arc::as_ptr(&self.log) as usize
    }

    fn shared_wal_state(&self) -> Arc<SharedLog> {
        self.log.clone()
    }
}

/// Per-connection WAL coordination that delegates to the mmap'd tshm authority.
///
/// One instance exists per `WalFile` (i.e. per `Connection`). All instances
/// within a process share the same `Arc<MappedSharedWalCoordination>` and the
/// same `SharedOwnerRecord` (derived from the authority at construction time).
///
/// `fallback` provides the process-local read-mark / write-lock layer (the
/// same locks used in single-process mode). `authority` provides the
/// cross-process shared state (reader slots, frame index, snapshot metadata).
/// Both are consulted: the fallback serializes same-process connections, the
/// authority serializes across processes.
#[cfg(host_shared_wal)]
#[derive(Debug)]
struct ShmWalCoordination {
    log: Arc<SharedLog>,
    fallback: InProcessWalCoordination,
    authority: Arc<MappedSharedWalCoordination>,
    /// This connection's currently held reader slot, if any.
    active_reader: Mutex<Option<SharedReaderSlot>>,
    /// Copied from `authority.owner_record()` at construction — all connections
    /// in the same process share the same owner identity.
    owner: SharedOwnerRecord,
}

#[cfg(host_shared_wal)]
impl ShmWalCoordination {
    /// The read mark that guards a read of `snapshot` begun with `span`, taken on the segment
    /// current when the read began (decision 45). The read is counted on `span`'s segments in
    /// its shared reader slot, where every process sees it; `word` is the shared word the span
    /// was taken from.
    fn try_read_mark(
        &self,
        snapshot: WalSnapshot,
        span: &ReadSpan,
        word: u64,
    ) -> Option<ReadGuardKind> {
        turso_assert!(
            snapshot.max_frame <= u32::MAX as u64,
            "max_frame exceeds u32 read mark range"
        );
        let segment = span.current();
        let shared = self.log.segment(segment).read();
        let read_locks = &shared.runtime.read_locks;

        // See the in-process coordination: a checkpoint holding read-mark 0
        // must not make readers wait, so fall through to the other marks; and
        // a read that counts on a closing segment never takes it.
        if snapshot.max_frame == snapshot.nbackfills
            && span.closing().is_none()
            && read_locks[0].read()
        {
            if self.load_snapshot() != snapshot {
                read_locks[0].unlock();
                return None;
            }
            if !self.publish_shared_reader(read_locks, snapshot, 0, span, word) {
                return None;
            }
            return Some(ReadGuardKind::DbFile(segment));
        }

        let mut best_idx: i64 = -1;
        let mut best_mark: u32 = 0;
        for (idx, lock) in read_locks.iter().enumerate().take(5).skip(1) {
            let mark = lock.get_value();
            // See the in-process scan: a mark pinned at frame 0 must be
            // shareable, so "found" is tracked explicitly.
            if mark != READMARK_NOT_USED
                && mark <= snapshot.max_frame as u32
                && (best_idx == -1 || mark > best_mark)
            {
                best_mark = mark;
                best_idx = idx as i64;
            }
        }

        if best_idx == -1 || (best_mark as u64) < snapshot.max_frame {
            for (idx, lock) in read_locks.iter().enumerate().take(5).skip(1) {
                if !lock.write() {
                    continue;
                }
                lock.set_value_exclusive(snapshot.max_frame as u32);
                best_idx = idx as i64;
                best_mark = snapshot.max_frame as u32;
                read_locks[idx].unlock();
                break;
            }
        }

        if best_idx == -1 || !read_locks[best_idx as usize].read() {
            return None;
        }

        let current_slot_mark = read_locks[best_idx as usize].get_value();
        if current_slot_mark != best_mark || self.load_snapshot() != snapshot {
            read_locks[best_idx as usize].unlock();
            return None;
        }

        let read_mark_index = NonZeroUsize::new(best_idx as usize)?;
        if !self.publish_shared_reader(read_locks, snapshot, best_idx as usize, span, word) {
            return None;
        }
        Some(ReadGuardKind::ReadMark(segment, read_mark_index))
    }

    fn overflow_fallback_covers(
        &self,
        snapshot: SharedWalCoordinationHeader,
        max_frame: u64,
    ) -> bool {
        self.log
            .current()
            .read()
            .runtime
            .overflow_fallback_coverage
            .lock()
            .covers(snapshot, max_frame)
    }

    fn clear_overflow_fallback_coverage(&self) {
        self.log
            .current()
            .read()
            .runtime
            .overflow_fallback_coverage
            .lock()
            .clear();
    }

    fn local_authority_snapshot_from_shared(
        shared: &WalFileShared,
        authority_snapshot: SharedWalCoordinationHeader,
    ) -> SharedWalCoordinationHeader {
        let header = shared.metadata.wal_header.lock();
        SharedWalCoordinationHeader {
            max_frame: shared.metadata.max_frame.load(Ordering::Acquire),
            nbackfills: shared.metadata.nbackfills.load(Ordering::Acquire),
            transaction_count: shared.metadata.transaction_count.load(Ordering::Acquire),
            visibility_generation: authority_snapshot.visibility_generation,
            checkpoint_seq: header.checkpoint_seq,
            checkpoint_epoch: shared.runtime.epoch.load(Ordering::Acquire),
            page_size: header.page_size,
            salt_1: header.salt_1,
            salt_2: header.salt_2,
            checksum_1: shared.metadata.last_checksum.0,
            checksum_2: shared.metadata.last_checksum.1,
            reader_slot_count: authority_snapshot.reader_slot_count,
        }
    }

    fn new(log: Arc<SharedLog>, authority: Arc<MappedSharedWalCoordination>) -> Self {
        let fallback = InProcessWalCoordination::fallback(log.clone());
        let coordination = Self {
            log,
            fallback,
            owner: authority.owner_record(),
            authority,
            active_reader: Mutex::new(None),
        };
        coordination.seed_or_sync_authority();
        coordination
    }

    fn authority_is_uninitialized(snapshot: SharedWalCoordinationHeader) -> bool {
        snapshot.max_frame == 0
            && snapshot.nbackfills == 0
            && snapshot.transaction_count == 0
            && snapshot.visibility_generation == 0
            && snapshot.checkpoint_seq == 0
            && snapshot.checkpoint_epoch == 0
            && snapshot.page_size == 0
            && snapshot.salt_1 == 0
            && snapshot.salt_2 == 0
            && snapshot.checksum_1 == 0
            && snapshot.checksum_2 == 0
    }

    fn local_authority_snapshot(&self) -> SharedWalCoordinationHeader {
        let authority_snapshot = self.authority.snapshot();
        let shared = self.log.current().read();
        Self::local_authority_snapshot_from_shared(&shared, authority_snapshot)
    }

    fn install_local_snapshot(
        shared: &mut WalFileShared,
        snapshot: SharedWalCoordinationHeader,
        install_header: bool,
    ) {
        shared
            .metadata
            .max_frame
            .store(snapshot.max_frame, Ordering::Release);
        shared
            .metadata
            .nbackfills
            .store(snapshot.nbackfills, Ordering::Release);
        shared.metadata.last_checksum = (snapshot.checksum_1, snapshot.checksum_2);
        shared
            .metadata
            .transaction_count
            .store(snapshot.transaction_count, Ordering::Release);
        shared
            .runtime
            .epoch
            .store(snapshot.checkpoint_epoch, Ordering::Release);
        if install_header {
            let mut header = shared.metadata.wal_header.lock();
            header.checkpoint_seq = snapshot.checkpoint_seq;
            header.page_size = snapshot.page_size;
            header.salt_1 = snapshot.salt_1;
            header.salt_2 = snapshot.salt_2;
            header.checksum_1 = snapshot.checksum_1;
            header.checksum_2 = snapshot.checksum_2;
        }
    }

    fn clear_local_frame_state(shared: &mut WalFileShared) {
        shared.runtime.read_index.invalidate();
        {
            let mut records = shared.runtime.records.write();
            let mut frame_cache = shared.runtime.frame_cache.write();
            frame_cache.clear();
            frame_cache.shrink_to_fit();
            records.clear();
        }
        shared
            .runtime
            .frame_cache_high_water
            .store(0, Ordering::Release);
        shared.runtime.changes.lock().reset();
        shared.runtime.overflow_fallback_coverage.lock().clear();
    }

    fn prune_local_for_authority_backfill(&self, shared: &WalFileShared, nbackfills: u64) {
        if nbackfills == 0 {
            return;
        }
        let min_reader = Self::min_reader_frame(shared, &self.authority);
        InProcessWalCoordination::prune_backfilled_state_with_reader(
            shared, nbackfills, min_reader,
        );
    }

    fn local_wal_header(shared: &WalFileShared) -> WalHeader {
        shared
            .metadata
            .wal_header
            .copy()
            .load()
            .unwrap_or_else(|| *shared.metadata.wal_header.lock())
    }

    fn local_header_matches_authority_generation(
        header: &WalHeader,
        snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        header.page_size == snapshot.page_size
            && header.checkpoint_seq == snapshot.checkpoint_seq
            && header.salt_1 == snapshot.salt_1
            && header.salt_2 == snapshot.salt_2
    }

    fn has_active_local_wal_users(&self, shared: &WalFileShared) -> bool {
        self.log.write_lock.is_write_locked()
            || self.log.checkpoint_lock.is_write_locked()
            || shared
                .runtime
                .read_locks
                .iter()
                .any(|lock| lock.is_locked())
    }

    fn apply_authority_snapshot_locked(
        &self,
        shared: &mut WalFileShared,
        snapshot: SharedWalCoordinationHeader,
    ) -> Option<(u32, u64)> {
        let prev_nbackfills = shared.metadata.nbackfills.load(Ordering::Acquire);
        let (prev_initialized_header, same_generation) = {
            let header = shared.metadata.wal_header.lock();
            (
                header.page_size != 0,
                Self::local_header_matches_authority_generation(&header, snapshot),
            )
        };
        let generation_changed =
            snapshot.page_size != 0 && prev_initialized_header && !same_generation;
        Self::install_local_snapshot(shared, snapshot, snapshot.page_size != 0);
        if generation_changed {
            Self::clear_local_frame_state(shared);
            shared
                .metadata
                .initialized
                .store(snapshot.max_frame > 0, Ordering::Release);
        }
        self.prune_local_for_authority_backfill(shared, snapshot.nbackfills);
        (generation_changed || (snapshot.nbackfills > 0 && snapshot.nbackfills > prev_nbackfills))
            .then_some((snapshot.checkpoint_seq, snapshot.nbackfills))
    }

    fn sync_local_backfill_from_authority(&self) {
        let purge = {
            let shared = self.log.current().read();
            let snapshot = self.authority.snapshot();
            if snapshot.nbackfills == 0 {
                return;
            }
            if shared.metadata.wal_header.checkpoint_seq() != snapshot.checkpoint_seq {
                return;
            }
            let header = Self::local_wal_header(&shared);
            if header.checkpoint_seq != snapshot.checkpoint_seq
                || header.salt_1 != snapshot.salt_1
                || header.salt_2 != snapshot.salt_2
            {
                return;
            }
            let prev_nbackfills = shared
                .metadata
                .nbackfills
                .fetch_max(snapshot.nbackfills, Ordering::AcqRel);
            self.prune_local_for_authority_backfill(&shared, snapshot.nbackfills);
            (snapshot.nbackfills > prev_nbackfills)
                .then_some((snapshot.checkpoint_seq, snapshot.nbackfills))
        };
        if let Some((generation, nbackfills)) = purge {
            self.log.purge_after_backfill(generation, nbackfills);
        }
    }

    fn sync_local_from_authority(&self, snapshot: SharedWalCoordinationHeader) {
        let purge = {
            let mut shared = self.log.current().write();
            self.apply_authority_snapshot_locked(&mut shared, snapshot)
        };
        if let Some((generation, nbackfills)) = purge {
            self.log.purge_after_backfill(generation, nbackfills);
        }
    }

    /// Synchronize local WAL generation/header state from SHM authority on a read-only path,
    /// clearing stale prior-generation `frame_cache` & `ChangeLog` only when no local reader,
    /// writer, or checkpointer in this process is active.
    fn sync_local_generation_from_authority_if_idle(&self) {
        let purge = {
            let mut shared = self.log.current().write();
            if self.has_active_local_wal_users(&shared) {
                return;
            }
            let snapshot = self.authority.snapshot();
            if snapshot.page_size == 0 {
                return;
            }
            let local_header = Self::local_wal_header(&shared);
            if Self::local_header_matches_authority_generation(&local_header, snapshot) {
                return;
            }
            self.apply_authority_snapshot_locked(&mut shared, snapshot)
        };
        if let Some((generation, nbackfills)) = purge {
            self.log.purge_after_backfill(generation, nbackfills);
        }
    }

    fn sync_authority_from_local(&self) {
        self.authority
            .install_snapshot(self.local_authority_snapshot());
    }

    fn sync_local_to_zero_frame_authority(&self, snapshot: SharedWalCoordinationHeader) {
        let mut shared = self.log.current().write();
        Self::install_local_snapshot(&mut shared, snapshot, true);
        shared.metadata.initialized.store(false, Ordering::Release);
        Self::clear_local_frame_state(&mut shared);
    }

    fn sync_authority_frames_from_local(&self) {
        let entries = {
            let shared = self.log.current().read();
            let frame_cache = shared.runtime.frame_cache.read();
            let mut entries = Vec::new();
            for (&page_id, frames) in frame_cache.iter() {
                for &frame_id in frames {
                    entries.push((frame_id, page_id));
                }
            }
            entries
        };
        let mut entries = entries;
        entries.sort_unstable();
        for (frame_id, page_id) in entries {
            self.authority.record_frame(page_id, frame_id);
        }
    }

    fn repair_or_reseed_authority_from_local_disk_scan(
        &self,
        mut authority_snapshot: SharedWalCoordinationHeader,
    ) {
        self.authority.repair_transient_state_for_exclusive_open();
        if authority_snapshot.nbackfills != 0 {
            // A local WAL scan can rebuild the visible WAL tail, but it cannot
            // prove that positive checkpoint progress is durable in the main DB
            // file. Stay on the conservative reopen path until we implement a
            // SQLite-equivalent recovery protocol for trusting partial-checkpoint state.
            authority_snapshot.nbackfills = 0;
            self.authority.install_snapshot(authority_snapshot);
        }
        let local_snapshot = self.local_authority_snapshot();
        if Self::local_scan_predates_zero_frame_authority(authority_snapshot, local_snapshot) {
            self.sync_local_to_zero_frame_authority(authority_snapshot);
            return;
        }
        if Self::local_scan_cannot_disprove_zero_frame_authority(authority_snapshot, local_snapshot)
        {
            self.sync_local_from_authority(authority_snapshot);
            return;
        }
        if Self::local_scan_cannot_disprove_positive_authority(authority_snapshot, local_snapshot) {
            self.sync_local_from_authority(authority_snapshot);
            return;
        }
        if Self::authority_matches_local_wal_scan(authority_snapshot, local_snapshot) {
            self.sync_local_from_authority(authority_snapshot);
            // Matching header metadata is not enough to trust the durable
            // frame index. A restart or interrupted reopen can leave stale or
            // empty page->frame mappings behind while max_frame/checksums
            // still match the scanned WAL. When both snapshots describe the
            // same visible WAL generation, compare the latest per-page
            // mappings directly and rebuild if they diverge.
            if self.authority.frame_index_overflowed()
                || (self.authority.open_mode() == SharedWalCoordinationOpenMode::Exclusive
                    && !self.authority_frame_index_matches_local_wal_scan(local_snapshot.max_frame))
            {
                self.authority
                    .discard_durable_frame_index_for_exclusive_rebuild();
                self.sync_authority_frames_from_local();
            }
            return;
        }
        // The authority and disk scan are from the same generation (matching
        // checkpoint_seq/salts) but disagree on max_frame or checksums. This
        // happens when a concurrent write advances the authority between the
        // snapshot read and the disk scan.  Or the authority is from a strictly
        // newer generation (higher checkpoint_seq) because the WAL was
        // restarted but the on-disk header hasn't been rewritten yet.
        //
        // In both cases the authority's header fields are at least as current
        // as the disk, so adopt them.  As above, preserve the authority's
        // frame index — it is maintained by writers and must not be replaced
        // with a potentially incomplete reconstruction.
        if Self::authority_is_same_or_newer_generation(authority_snapshot, local_snapshot) {
            self.sync_local_from_authority(authority_snapshot);
            if authority_snapshot.checkpoint_seq == local_snapshot.checkpoint_seq
                && self.authority.frame_index_overflowed()
            {
                self.authority
                    .discard_durable_frame_index_for_exclusive_rebuild();
                self.sync_authority_frames_from_local();
            }
            return;
        }

        self.authority
            .discard_durable_frame_index_for_exclusive_rebuild();
        self.sync_authority_from_local();
        self.sync_authority_frames_from_local();
    }

    fn local_scan_cannot_disprove_zero_frame_authority(
        authority_snapshot: SharedWalCoordinationHeader,
        local_snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        !Self::authority_is_uninitialized(authority_snapshot)
            && authority_snapshot.max_frame == 0
            && local_snapshot.max_frame == 0
    }

    fn local_scan_predates_zero_frame_authority(
        authority_snapshot: SharedWalCoordinationHeader,
        local_snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        !Self::authority_is_uninitialized(authority_snapshot)
            && authority_snapshot.max_frame == 0
            && local_snapshot.max_frame > 0
            && local_snapshot.checkpoint_seq < authority_snapshot.checkpoint_seq
    }

    fn local_scan_cannot_disprove_positive_authority(
        authority_snapshot: SharedWalCoordinationHeader,
        local_snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        authority_snapshot.max_frame > 0
            && local_snapshot.max_frame == 0
            && local_snapshot.checkpoint_seq == authority_snapshot.checkpoint_seq
            && local_snapshot.page_size == authority_snapshot.page_size
            && local_snapshot.salt_1 == authority_snapshot.salt_1
            && local_snapshot.salt_2 == authority_snapshot.salt_2
    }

    /// The authority is from a strictly newer WAL generation (higher
    /// checkpoint_seq), OR from the same generation with at least as many
    /// frames.  In either case the authority's header fields were updated
    /// atomically by writers and are at least as current as a point-in-time
    /// disk scan of the WAL file.
    ///
    /// When the generations match but the authority has a *lower* max_frame,
    /// the authority was likely rolled back or corrupted; the disk scan's
    /// higher max_frame is more accurate, so we must NOT match here.
    fn authority_is_same_or_newer_generation(
        authority_snapshot: SharedWalCoordinationHeader,
        local_snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        if Self::authority_is_uninitialized(authority_snapshot) {
            return false;
        }
        // Strictly newer generation — always trust authority.
        if authority_snapshot.checkpoint_seq > local_snapshot.checkpoint_seq {
            return true;
        }
        // Same generation: the authority is atomically updated by writers,
        // so its max_frame is at least as current as what the disk scan
        // observed.  Only match when authority.max_frame >= local to
        // avoid masking a genuinely rolled-back authority.
        authority_snapshot.checkpoint_seq == local_snapshot.checkpoint_seq
            && authority_snapshot.salt_1 == local_snapshot.salt_1
            && authority_snapshot.salt_2 == local_snapshot.salt_2
            && authority_snapshot.max_frame >= local_snapshot.max_frame
    }

    fn authority_matches_local_wal_scan(
        authority_snapshot: SharedWalCoordinationHeader,
        local_snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        authority_snapshot.max_frame == local_snapshot.max_frame
            && authority_snapshot.checkpoint_seq == local_snapshot.checkpoint_seq
            && authority_snapshot.page_size == local_snapshot.page_size
            && authority_snapshot.salt_1 == local_snapshot.salt_1
            && authority_snapshot.salt_2 == local_snapshot.salt_2
            && authority_snapshot.checksum_1 == local_snapshot.checksum_1
            && authority_snapshot.checksum_2 == local_snapshot.checksum_2
    }

    fn authority_frame_index_matches_local_wal_scan(&self, max_frame: u64) -> bool {
        self.authority.iter_latest_frames(0, max_frame)
            == self.fallback.iter_latest_frames(0, max_frame)
    }

    fn local_zero_frame_generation_is_initialized(
        &self,
        authority_snapshot: SharedWalCoordinationHeader,
    ) -> bool {
        let shared = self.log.current().read();
        if !shared.metadata.initialized.load(Ordering::Acquire) {
            return false;
        }
        Self::local_zero_frame_generation_matches_authority_snapshot(authority_snapshot, &shared)
    }

    fn local_zero_frame_generation_matches_authority_snapshot(
        authority_snapshot: SharedWalCoordinationHeader,
        shared: &WalFileShared,
    ) -> bool {
        let header = shared.metadata.wal_header.lock();
        header.checkpoint_seq == authority_snapshot.checkpoint_seq
            && header.page_size == authority_snapshot.page_size
            && header.salt_1 == authority_snapshot.salt_1
            && header.salt_2 == authority_snapshot.salt_2
    }

    fn authority_needs_local_header_seed(snapshot: SharedWalCoordinationHeader) -> bool {
        Self::authority_is_uninitialized(snapshot) || snapshot.page_size == 0
    }

    /// Called once at `ShmWalCoordination` construction to reconcile the
    /// process-local WAL view (built from a WAL file scan or inherited from
    /// a previous connection) with the shared tshm authority.
    ///
    /// Three cases:
    ///
    /// 1. **Authority uninitialized** (fresh tshm): seed it from our local
    ///    WAL scan — we are the first process.
    ///
    /// 2. **Authority initialized and we opened from a local disk scan**
    ///    (no writer/checkpoint is active): repair transient owner/reader
    ///    state first. If the scan only sees an empty WAL and the durable
    ///    authority is already at frame 0, keep the durable authority because
    ///    the scan cannot prove newer header metadata. Otherwise, if the
    ///    local scan agrees with the WAL-provable subset of the durable
    ///    snapshot, keep the durable authority. If not, discard the durable
    ///    frame index and rebuild it from the local scan.
    ///
    /// 3. **Authority initialized and trustworthy**: adopt the authority's
    ///    snapshot as our local state. If our local view also came from a
    ///    disk scan and the authority's frame index is empty, backfill it
    ///    from our local frame cache.
    fn seed_or_sync_authority(&self) {
        let snapshot = self.authority.snapshot();
        let local_wal_view_loaded_from_disk = self
            .log
            .current()
            .read()
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire);
        if Self::authority_is_uninitialized(snapshot) {
            self.sync_authority_from_local();
            self.sync_authority_frames_from_local();
            self.seed_segments_from_local();
        } else if local_wal_view_loaded_from_disk
            && !self.authority.writer_or_checkpoint_lock_active()
        {
            self.repair_or_reseed_authority_from_local_disk_scan(snapshot);
            self.seed_segments_from_local();
        } else {
            let needs_zero_frame_header_rewrite = snapshot.max_frame == 0 && {
                let shared = self.log.current().read();
                !shared.metadata.initialized.load(Ordering::Acquire)
                    || !Self::local_zero_frame_generation_matches_authority_snapshot(
                        snapshot, &shared,
                    )
            };
            self.sync_local_from_authority(snapshot);
            if needs_zero_frame_header_rewrite {
                self.log
                    .current()
                    .read()
                    .metadata
                    .initialized
                    .store(false, Ordering::Release);
            }
            if local_wal_view_loaded_from_disk
                && !self.authority.writer_or_checkpoint_lock_active()
                && self.authority.iter_latest_frames(0, u64::MAX).is_empty()
            {
                self.sync_authority_frames_from_local();
            }
        }
    }

    /// Publish the log's segments as this process recovered them at open, and the header of
    /// the one not current (decision 45).
    fn seed_segments_from_local(&self) {
        let segments = self.log.segments.load();
        self.authority.seed_segments(segments);
        let other = self.log.segment(segments.current().other()).read();
        let header = other.metadata.wal_header.lock();
        self.authority.install_other_segment(SharedSegmentHeader {
            max_frame: other.metadata.max_frame.load(Ordering::Acquire),
            nbackfills: other.metadata.nbackfills.load(Ordering::Acquire),
            checkpoint_seq: header.checkpoint_seq,
            page_size: header.page_size,
            salt_1: header.salt_1,
            salt_2: header.salt_2,
            checksum_1: other.metadata.last_checksum.0,
            checksum_2: other.metadata.last_checksum.1,
        });
    }

    fn restart_snapshot_from_authority(
        &self,
        snapshot: SharedWalCoordinationHeader,
        io: &dyn IO,
    ) -> WalSnapshot {
        let checkpoint_seq = snapshot.checkpoint_seq.wrapping_add(1);
        let salt_1 = snapshot.salt_1.wrapping_add(1);
        let salt_2 = io.generate_random_number() as u32;
        let restarted = SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: snapshot.transaction_count,
            visibility_generation: snapshot.visibility_generation,
            checkpoint_seq,
            checkpoint_epoch: snapshot.checkpoint_epoch,
            page_size: snapshot.page_size,
            salt_1,
            salt_2,
            checksum_1: snapshot.checksum_1,
            checksum_2: snapshot.checksum_2,
            reader_slot_count: snapshot.reader_slot_count,
        };

        {
            let mut shared = self.log.current().write();
            Self::install_local_snapshot(&mut shared, restarted, true);
            shared.metadata.initialized.store(false, Ordering::Release);
            Self::clear_local_frame_state(&mut shared);
            shared.runtime.read_locks[0].set_value_exclusive(0);
            shared.runtime.read_locks[1].set_value_exclusive(0);
            for lock in &shared.runtime.read_locks[2..] {
                lock.set_value_exclusive(READMARK_NOT_USED);
            }
        }

        self.authority.rollback_frames(0);
        self.authority.install_snapshot(restarted);

        WalSnapshot {
            max_frame: restarted.max_frame,
            nbackfills: restarted.nbackfills,
            last_checksum: (restarted.checksum_1, restarted.checksum_2),
            checkpoint_seq: restarted.checkpoint_seq,
            transaction_count: restarted.transaction_count,
        }
    }

    fn min_reader_frame(
        shared: &WalFileShared,
        authority: &MappedSharedWalCoordination,
    ) -> Option<u64> {
        let local = InProcessWalCoordination::min_held_read_frame(shared);
        match (local, authority.min_active_reader_frame()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, b) => b,
        }
    }

    fn ensure_local_frame_cache_covers_snapshot(
        &self,
        io: &Arc<dyn IO>,
        required_snapshot: WalSnapshot,
    ) -> Result<()> {
        if required_snapshot.max_frame == 0 || !self.authority.frame_index_overflowed() {
            return Ok(());
        }

        let authority_snapshot = self.authority.snapshot();
        if authority_snapshot.checkpoint_seq != required_snapshot.checkpoint_seq {
            return Err(LimboError::Busy);
        }
        if self.overflow_fallback_covers(authority_snapshot, required_snapshot.max_frame) {
            return Ok(());
        }

        let _ = io;
        tracing::debug!(
            required_max_frame = required_snapshot.max_frame,
            authority_max_frame = authority_snapshot.max_frame,
            authority_checkpoint_seq = authority_snapshot.checkpoint_seq,
            "refusing live overflow fallback refresh on a read path because it would require blocking WAL scan I/O"
        );
        Err(LimboError::Busy)
    }
}

#[cfg(host_shared_wal)]
impl WalCoordination for ShmWalCoordination {
    fn load_snapshot(&self) -> WalSnapshot {
        let snapshot = self.authority.snapshot();
        WalSnapshot {
            max_frame: snapshot.max_frame,
            nbackfills: snapshot.nbackfills,
            last_checksum: (snapshot.checksum_1, snapshot.checksum_2),
            checkpoint_seq: snapshot.checkpoint_seq,
            transaction_count: snapshot.transaction_count,
        }
    }

    fn fills_local_frame_cache(&self) -> bool {
        true
    }

    fn ensure_local_frame_cache_covers(
        &self,
        io: &Arc<dyn IO>,
        snapshot: WalSnapshot,
    ) -> Result<()> {
        self.ensure_local_frame_cache_covers_snapshot(io, snapshot)
    }

    fn publish_commit(&self, commit: WalCommitState) {
        let purge = {
            let mut shared = self.log.current().write();
            shared
                .metadata
                .max_frame
                .store(commit.max_frame, Ordering::Release);
            shared.metadata.last_checksum = commit.last_checksum;
            shared
                .metadata
                .transaction_count
                .store(commit.transaction_count, Ordering::Release);
            let local_gen = {
                let mut header = shared.metadata.wal_header.lock();
                header.checksum_1 = commit.last_checksum.0;
                header.checksum_2 = commit.last_checksum.1;
                (header.checkpoint_seq, header.salt_1, header.salt_2)
            };
            let authority_snapshot = self.authority.snapshot();
            if authority_snapshot.nbackfills > 0
                && (
                    authority_snapshot.checkpoint_seq,
                    authority_snapshot.salt_1,
                    authority_snapshot.salt_2,
                ) == local_gen
            {
                let prev_nbackfills = shared
                    .metadata
                    .nbackfills
                    .fetch_max(authority_snapshot.nbackfills, Ordering::AcqRel);
                self.prune_local_for_authority_backfill(&shared, authority_snapshot.nbackfills);
                (authority_snapshot.nbackfills > prev_nbackfills).then_some((
                    authority_snapshot.checkpoint_seq,
                    authority_snapshot.nbackfills,
                ))
            } else {
                None
            }
        };
        self.authority.publish_commit(
            commit.max_frame,
            commit.last_checksum.0,
            commit.last_checksum.1,
            commit.transaction_count,
        );
        if let Some((generation, nbackfills)) = purge {
            self.log.purge_after_backfill(generation, nbackfills);
        }
        if self.authority.frame_index_overflowed() {
            let snapshot = self.authority.snapshot();
            let shared = self.log.current().read();
            let mut coverage = shared.runtime.overflow_fallback_coverage.lock();
            if coverage.covers(snapshot, commit.max_frame.saturating_sub(1)) {
                coverage.record_snapshot(snapshot, commit.max_frame);
            }
        }
    }

    fn publish_backfill(&self, max_frame: u64) {
        self.authority.publish_backfill(max_frame);
        let generation = {
            let shared = self.log.current().write();
            shared
                .metadata
                .nbackfills
                .store(max_frame, Ordering::Release);
            self.prune_local_for_authority_backfill(&shared, max_frame);
            shared.metadata.wal_header.checkpoint_seq()
        };
        self.log.purge_after_backfill(generation, max_frame);
    }

    fn install_durable_backfill_proof(
        &self,
        nbackfills: u64,
        db_size_pages: u32,
        db_header_crc32c: u32,
        sync_type: FileSyncType,
    ) -> Result<Option<Completion>> {
        let snapshot = self.authority.snapshot();
        turso_assert!(
            (snapshot.nbackfills..=snapshot.max_frame).contains(&nbackfills),
            "durable backfill proof requires nbackfills within the authoritative WAL range",
            {
                "nbackfills": nbackfills,
                "authority_nbackfills": snapshot.nbackfills,
                "authority_max_frame": snapshot.max_frame
            }
        );
        let proof_snapshot = SharedWalCoordinationHeader {
            nbackfills,
            ..snapshot
        };
        self.authority
            .install_backfill_proof(proof_snapshot, db_size_pages, db_header_crc32c);
        Ok(Some(self.authority.begin_sync(sync_type)?))
    }

    fn find_frame(
        &self,
        segment: SegmentId,
        page_id: u64,
        min_frame: u64,
        max_frame: u64,
        frame_watermark: Option<u64>,
    ) -> Option<u64> {
        // Exhausting the reserved shared index space leaves the authority
        // incomplete. Fall back to the local scanned cache rather than trusting
        // a truncated shared index. The authority holds the current segment's frames only: a
        // closing segment is answered from this process's scan of its file, complete because no
        // process appends to it (decision 45).
        if self.authority.frame_index_overflowed() || segment != self.current_segment() {
            return self.fallback.find_frame(
                segment,
                page_id,
                min_frame,
                max_frame,
                frame_watermark,
            );
        }
        self.authority
            .find_frame(page_id, min_frame, max_frame, frame_watermark)
    }

    fn iter_latest_frames(&self, min_frame: u64, max_frame: u64) -> Vec<(u64, u64)> {
        // Same trade-off as find_frame(): if the reserved shared index space is
        // exhausted, keep correctness by consulting the local scanned cache.
        if self.authority.frame_index_overflowed() {
            return self.fallback.iter_latest_frames(min_frame, max_frame);
        }
        self.authority.iter_latest_frames(min_frame, max_frame)
    }

    /// The authority holds the current segment's frames only (decision 45): a closing segment
    /// exists from recovery alone until the switch, and each process's scan of it is complete.
    fn iter_segment_frames(
        &self,
        segment: SegmentId,
        min_frame: u64,
        max_frame: u64,
    ) -> Vec<(u64, u64)> {
        if segment == self.current_segment() {
            return self.iter_latest_frames(min_frame, max_frame);
        }
        self.fallback
            .iter_segment_frames(segment, min_frame, max_frame)
    }

    fn segments(&self) -> Segments {
        self.authority.segments()
    }

    fn segment_snapshot(&self, segment: SegmentId) -> WalSnapshot {
        if segment == self.current_segment() {
            return self.load_snapshot();
        }
        self.fallback.segment_snapshot(segment)
    }

    fn segment_header(&self, segment: SegmentId) -> WalHeader {
        if segment == self.current_segment() {
            return self.wal_header();
        }
        self.fallback.segment_header(segment)
    }

    fn publish_segment_backfill(&self, segment: SegmentId, max_frame: u64) {
        if segment == self.current_segment() {
            self.publish_backfill(max_frame);
        } else {
            self.fallback.publish_segment_backfill(segment, max_frame);
        }
    }

    fn closing_copied(&self) {
        let _ = self.authority.copied();
    }

    fn checkpoint_epoch(&self) -> u32 {
        self.authority.checkpoint_epoch()
    }

    fn bump_checkpoint_epoch(&self) -> u32 {
        let prev = self.authority.bump_checkpoint_epoch();
        self.log
            .current()
            .write()
            .runtime
            .epoch
            .store(prev + 1, Ordering::Release);
        prev
    }

    /// The span comes from the shared memory's word, where every process's switch, copy and
    /// reset is, and the read is counted only there (decision 45).
    fn try_begin_read_tx(&self, snapshot: WalSnapshot) -> Option<(ReadGuardKind, ReadSpan)> {
        let (span, word) = self.authority.begin_span();
        let guard = self.try_read_mark(snapshot, &span, word)?;
        Some((guard, span))
    }

    fn end_read_tx(&self, guard: ReadGuardKind, span: ReadSpan) {
        if let Some(reader) = self.active_reader.lock().take() {
            self.authority.uncount_read(reader, &span);
            self.authority.unregister_reader_for_snapshot(reader);
            self.authority.reset_if_unread();
        }
        if let Some((segment, slot)) = guard.read_mark() {
            self.fallback.unlock_segment_read_mark(segment, slot);
        }
        let released_wal_reader = matches!(guard, ReadGuardKind::ReadMark(_, _));
        let snapshot = self.authority.snapshot();
        let (local_nbackfills, generation_differs, can_sync_generation) = {
            let shared = self.log.current().read();
            let local_nbackfills = shared.metadata.nbackfills.load(Ordering::Acquire);
            let generation_differs = snapshot.page_size != 0 && {
                let header = Self::local_wal_header(&shared);
                !Self::local_header_matches_authority_generation(&header, snapshot)
            };
            let can_sync_generation =
                generation_differs && !self.has_active_local_wal_users(&shared);
            (local_nbackfills, generation_differs, can_sync_generation)
        };
        if can_sync_generation {
            self.sync_local_generation_from_authority_if_idle();
        } else if !generation_differs
            && snapshot.nbackfills > 0
            && (snapshot.nbackfills > local_nbackfills || released_wal_reader)
        {
            self.sync_local_backfill_from_authority();
        }
    }

    fn try_begin_write_tx(&self) -> bool {
        if !self.authority.try_acquire_writer(self.owner) {
            return false;
        }
        if !self.fallback.try_write_lock() {
            self.authority.release_writer(self.owner);
            return false;
        }
        self.sync_local_backfill_from_authority();
        true
    }

    fn end_write_tx(&self) {
        self.fallback.unlock_write_lock();
        self.authority.release_writer(self.owner);
    }

    fn acquire_checkpoint_guard(
        &self,
        mode: CheckpointMode,
        segment: SegmentId,
    ) -> Result<CoordinationCheckpointGuardKind> {
        if !self.authority.try_acquire_checkpoint(self.owner) {
            return Err(LimboError::Busy);
        }
        let needs_writer = !matches!(mode, CheckpointMode::Passive { .. });
        if needs_writer && !self.authority.try_acquire_writer(self.owner) {
            self.authority.release_checkpoint(self.owner);
            return Err(LimboError::Busy);
        }
        if !self.fallback.try_checkpoint_lock() {
            if needs_writer {
                self.authority.release_writer(self.owner);
            }
            self.authority.release_checkpoint(self.owner);
            return Err(LimboError::Busy);
        }
        match mode {
            CheckpointMode::Passive { .. } => {
                if !self.fallback.try_segment_read_mark_exclusive(segment, 0) {
                    self.fallback.unlock_checkpoint_lock();
                    if needs_writer {
                        self.authority.release_writer(self.owner);
                    }
                    self.authority.release_checkpoint(self.owner);
                    return Err(LimboError::Busy);
                }
                Ok(CoordinationCheckpointGuardKind::Read0)
            }
            CheckpointMode::Full | CheckpointMode::Restart | CheckpointMode::Truncate { .. } => {
                if !self.fallback.try_segment_read_mark_exclusive(segment, 0) {
                    self.fallback.unlock_checkpoint_lock();
                    self.authority.release_writer(self.owner);
                    self.authority.release_checkpoint(self.owner);
                    return Err(LimboError::Busy);
                }
                if !self.fallback.try_write_lock() {
                    self.fallback.unlock_segment_read_mark(segment, 0);
                    self.fallback.unlock_checkpoint_lock();
                    self.authority.release_writer(self.owner);
                    self.authority.release_checkpoint(self.owner);
                    return Err(LimboError::Busy);
                }
                Ok(CoordinationCheckpointGuardKind::Writer)
            }
        }
    }

    fn acquire_vacuum_checkpoint_guard_from_held_lock(
        &self,
        segment: SegmentId,
    ) -> Result<CoordinationCheckpointGuardKind> {
        if !self.authority.try_acquire_checkpoint(self.owner) {
            self.fallback.unlock_checkpoint_lock();
            return Err(LimboError::Busy);
        }
        if !self.authority.try_acquire_writer(self.owner) {
            self.authority.release_checkpoint(self.owner);
            self.fallback.unlock_checkpoint_lock();
            return Err(LimboError::Busy);
        }
        if !self.fallback.try_segment_read_mark_exclusive(segment, 0) {
            self.fallback.unlock_checkpoint_lock();
            self.authority.release_writer(self.owner);
            self.authority.release_checkpoint(self.owner);
            return Err(LimboError::Busy);
        }
        if !self.fallback.try_write_lock() {
            self.fallback.unlock_segment_read_mark(segment, 0);
            self.fallback.unlock_checkpoint_lock();
            self.authority.release_writer(self.owner);
            self.authority.release_checkpoint(self.owner);
            return Err(LimboError::Busy);
        }
        Ok(CoordinationCheckpointGuardKind::Writer)
    }

    fn release_checkpoint_guard(&self, guard: CoordinationCheckpointGuardKind, segment: SegmentId) {
        match guard {
            CoordinationCheckpointGuardKind::Writer => {
                self.fallback.unlock_write_lock();
                self.fallback.unlock_segment_read_mark(segment, 0);
                self.fallback.unlock_checkpoint_lock();
                self.authority.release_writer(self.owner);
                self.authority.release_checkpoint(self.owner);
            }
            CoordinationCheckpointGuardKind::WriterBesideFileReads => {
                self.fallback.unlock_write_lock();
                self.fallback.unlock_checkpoint_lock();
                self.authority.release_writer(self.owner);
                self.authority.release_checkpoint(self.owner);
            }
            CoordinationCheckpointGuardKind::Read0 => {
                self.fallback.unlock_segment_read_mark(segment, 0);
                self.fallback.unlock_checkpoint_lock();
                self.authority.release_checkpoint(self.owner);
            }
        }
    }

    #[aristo::intent(
        "The returned frame is at most the snapshot frame of every active reader in \
         every process: the read marks held in this process, every WAL reader in the \
         shared reader table, and the current backfill point while any process has a \
         database file reader registered. Dropping the database file reader term lets \
         a checkpoint copy past a reader in another process that holds only read lock \
         0, which is invisible outside its process.",
        verify = "test",
        id = "checkpoint_safe_frame_below_every_reader",
        parent = "wal_protocol_correctness"
    )]
    fn determine_max_safe_checkpoint_frame(&self, segment: SegmentId, max_frame: u64) -> u64 {
        let mut max_safe_frame = self
            .fallback
            .determine_max_safe_checkpoint_frame(segment, max_frame);
        if self.authority.has_active_db_file_reader() {
            max_safe_frame = max_safe_frame.min(self.segment_snapshot(segment).nbackfills);
        }
        match self.authority.min_active_reader_frame() {
            Some(shared_min) => max_safe_frame.min(shared_min),
            None => max_safe_frame,
        }
    }

    fn min_pinned_read_frame(&self) -> Option<u64> {
        let shared = self.log.current().read();
        Self::min_reader_frame(&shared, &self.authority)
    }

    #[aristo::intent(
        "A restart is blocked by WAL readers in any process and never by database file \
         readers, including the writer's own registration. This is intentional, not \
         incomplete: counting database file readers here makes the restart impossible, \
         because the writer that restarts is itself one, and the WAL then grows without \
         bound.",
        verify = "test",
        id = "restart_ignores_db_file_readers",
        parent = "wal_protocol_correctness"
    )]
    fn switch_unread(&self, io: &dyn IO) -> Result<Option<SegmentId>> {
        let current = self.current_segment();
        // A log another process left in two segments: a restart of one would take its sequence two
        // past the header the other's file holds, a pair recovery refuses.
        if self
            .log
            .segment(current.other())
            .read()
            .metadata
            .initialized
            .load(Ordering::Acquire)
        {
            return Err(LimboError::Busy);
        }
        for idx in 1..READ_MARKS {
            if !self.fallback.try_read_mark_exclusive(idx) {
                for held_idx in 1..idx {
                    self.fallback.unlock_read_mark(held_idx);
                }
                return Err(LimboError::Busy);
            }
        }
        // In multi-process mode, readers register with the authority (tshm shared
        // memory), not with fallback OFD byte-range locks. We must also check for
        // active cross-process readers before proceeding with the WAL restart,
        // otherwise we reset the shared WAL state while another process still has
        // an active read transaction that reads from the WAL, leading to data loss.
        let read = self.authority.min_active_reader_frame().is_some();
        if !read {
            self.restart_snapshot_from_authority(self.authority.snapshot(), io);
        }
        for idx in 1..READ_MARKS {
            self.fallback.unlock_read_mark(idx);
        }
        if read {
            return Err(LimboError::Busy);
        }
        Ok(Some(current))
    }

    fn switch(&self, io: &dyn IO, held: ReadGuardKind) -> Result<Option<SegmentId>> {
        if !matches!(held, ReadGuardKind::DbFile(_)) || !self.fallback.try_upgrade_read_mark(0) {
            return Ok(None);
        }
        let switched = self.switch_unread(io);
        self.fallback.downgrade_read_mark(0);
        match switched {
            Err(LimboError::Busy) => Ok(None),
            switched => switched,
        }
    }

    fn start_first(&self, _io: &dyn IO) -> Result<()> {
        Ok(())
    }

    fn move_checkpoint_guard(&self, from: SegmentId, to: SegmentId) -> Result<()> {
        self.fallback.move_checkpoint_guard(from, to)
    }

    fn prepare_truncate(&self) -> Result<Arc<dyn File>> {
        self.fallback.prepare_truncate()
    }

    fn truncates_orphans(&self) -> bool {
        true
    }

    fn durable_through(&self, _frame: u64) -> bool {
        // Other processes write this log: what this one flushed says nothing of their frames.
        false
    }

    fn wal_header(&self) -> WalHeader {
        let snapshot = self.authority.snapshot();
        let mut header = self.fallback.wal_header();
        if snapshot.page_size == 0 {
            return header;
        }
        header.page_size = snapshot.page_size;
        header.checkpoint_seq = snapshot.checkpoint_seq;
        header.salt_1 = snapshot.salt_1;
        header.salt_2 = snapshot.salt_2;
        header.checksum_1 = snapshot.checksum_1;
        header.checksum_2 = snapshot.checksum_2;
        header
    }

    fn wal_file(&self) -> Result<Arc<dyn File>> {
        self.fallback.wal_file()
    }

    fn segment_file(&self, segment: SegmentId) -> Result<Arc<dyn File>> {
        self.fallback.segment_file(segment)
    }

    fn current_segment(&self) -> SegmentId {
        self.fallback.current_segment()
    }

    fn shared_wal_state(&self) -> Arc<SharedLog> {
        self.log.clone()
    }

    fn wal_is_initialized(&self) -> bool {
        let authority_snapshot = self.authority.snapshot();
        if Self::authority_needs_local_header_seed(authority_snapshot) {
            return self.fallback.wal_is_initialized();
        }
        if authority_snapshot.max_frame > 0 {
            self.sync_local_from_authority(authority_snapshot);
            self.fallback.mark_initialized();
            return true;
        }
        if self.local_zero_frame_generation_is_initialized(authority_snapshot) {
            return true;
        }

        self.sync_local_from_authority(authority_snapshot);
        self.log
            .current()
            .read()
            .metadata
            .initialized
            .store(false, Ordering::Release);
        false
    }

    fn prepare_wal_header(&self, io: &dyn IO, page_size: PageSize) -> Option<WalHeader> {
        let authority_snapshot = self.authority.snapshot();
        // A zero-frame authority snapshot after RESTART/TRUNCATE is still
        // authoritative: it carries the latest transaction_count,
        // checkpoint_seq, salts, and checksums for readers. Sync from it
        // before preparing the header so the bytes written to disk belong to
        // the same generation as the authority snapshot.
        if Self::authority_needs_local_header_seed(authority_snapshot) {
            let header = self.fallback.prepare_wal_header(io, page_size);
            if header.is_some() {
                self.sync_authority_from_local();
            }
            return header;
        }
        self.sync_local_from_authority(authority_snapshot);
        let header = self.fallback.prepare_wal_header(io, page_size);
        if header.is_some() {
            self.sync_authority_from_local();
        }
        header
    }

    fn mark_initialized(&self) {
        self.fallback.mark_initialized();
    }

    fn cache_frame(&self, page_id: u64, frame_id: u64) {
        self.fallback.cache_frame(page_id, frame_id);
        self.authority.record_frame(page_id, frame_id);
    }

    fn cache_record(&self, head: u64, slots: u32, pages: &mut dyn Iterator<Item = u64>) {
        // A packed log is refused under this authority (`Database::build_wal`): other processes
        // can't read its records. Kept whole here all the same.
        let pages: Vec<u64> = pages.collect();
        self.fallback
            .cache_record(head, slots, &mut pages.iter().copied());
        for page_id in pages {
            self.authority.record_frame(page_id, head);
        }
    }

    fn latest_frame(&self, page_id: u64, upto: u64) -> Option<u64> {
        self.fallback.latest_frame(page_id, upto)
    }

    fn page_frames(&self, segment: SegmentId, page_id: u64, upto: u64, most: usize) -> Vec<u64> {
        self.fallback.page_frames(segment, page_id, upto, most)
    }

    fn rollback_cache(&self, max_frame: u64) {
        self.fallback.rollback_cache(max_frame);
        self.authority.rollback_frames(max_frame);
        self.clear_overflow_fallback_coverage();
    }

    fn should_checkpoint_on_close(&self) -> bool {
        self.authority.is_last_process_mapping()
    }

    fn wal_prune_epoch(&self) -> u64 {
        let snap = self.authority.snapshot();
        let seg_bits = self.authority.segments().pack();
        u64::from(snap.checkpoint_seq).rotate_left(32)
            ^ snap.nbackfills
            ^ seg_bits
            ^ self.log.wal_prune_epoch()
    }

    #[cfg(test)]
    fn backend_name(&self) -> &'static str {
        "tshm"
    }

    #[cfg(test)]
    fn shared_ptr(&self) -> usize {
        Arc::as_ptr(&self.log) as usize
    }

    #[cfg(test)]
    fn open_mode_name(&self) -> Option<&'static str> {
        Some(match self.authority.open_mode() {
            SharedWalCoordinationOpenMode::Exclusive => "exclusive",
            SharedWalCoordinationOpenMode::MultiProcess => "multiprocess",
        })
    }
}

#[cfg(host_shared_wal)]
impl ShmWalCoordination {
    /// Register this connection's snapshot in the shared reader table so a
    /// checkpoint in another process never backfills frames past it. This
    /// covers readers that bypass the WAL as well: the local read locks they
    /// hold are invisible to other processes. A fully backfilled reader —
    /// including one that fell through to marks 1-4 because a checkpoint
    /// holds mark 0 — is registered as a database file reader instead of at
    /// its snapshot frame: it stops every backfill but lets the WAL restart,
    /// and after a restart a frame number from the old WAL would mean
    /// nothing. Frame 0 in the shared table is that database-file sentinel,
    /// so a mark pinned at frame 0 must use the same registration. The
    /// snapshot is checked again after the registration because a commit in
    /// between could have let a checkpoint pick its safe frame before the
    /// slot was visible. On failure the local read lock at `read_lock_idx`
    /// is released and the caller retries.
    fn publish_shared_reader(
        &self,
        read_locks: &[PaddedLock; 5],
        snapshot: WalSnapshot,
        read_lock_idx: usize,
        span: &ReadSpan,
        word: u64,
    ) -> bool {
        aristo::intent_stmt!(
            "A reader that reads only the database file registers in the shared reader \
             table before its read begins, even though it holds no WAL frame. Read lock \
             0 is local to the process, so without the registration a checkpoint in \
             another process is free to copy past its snapshot. Removing the \
             registration to save reader slots reintroduces that race.",
            verify = "test",
            id = "db_file_reader_registers_in_shared_table",
            parent = "checkpoint_safe_frame_below_every_reader"
        );
        let reader = if snapshot.max_frame == snapshot.nbackfills {
            self.authority.register_db_file_reader(self.owner)
        } else {
            turso_assert!(
                snapshot.max_frame > snapshot.nbackfills,
                "a reader that uses the WAL must see at least one frame that is not backfilled"
            );
            self.authority
                .register_reader_for_snapshot(self.owner, snapshot.max_frame)
        };
        let Some(reader) = reader else {
            read_locks[read_lock_idx].unlock();
            return false;
        };
        // Decision 45: the read counts on its segments in its slot, where every process's
        // checkpointer sees it, then checks that no reset took a segment of its span meanwhile
        // (`span_holds`), before the snapshot's check below.
        let counted = self.authority.count_read(reader, span);
        aristo::intent_stmt!(
            "After the slot is registered, the shared snapshot is compared again, and any \
             difference releases both the slot and the local read lock. A checkpoint that \
             chose its safe frame before the slot was visible is not stopped by that \
             slot, so a reader whose snapshot moved must start over. The earlier check \
             before the local lock does not make this one redundant.",
            verify = "neural",
            id = "reader_rechecks_snapshot_after_registration",
            parent = "checkpoint_safe_frame_below_every_reader"
        );
        if !counted || !self.authority.span_holds(word) || self.load_snapshot() != snapshot {
            if counted {
                self.authority.uncount_read(reader, span);
                self.authority.reset_if_unread();
            }
            self.authority.unregister_reader_for_snapshot(reader);
            read_locks[read_lock_idx].unlock();
            return false;
        }
        let mut active_reader = self.active_reader.lock();
        turso_assert!(active_reader.is_none(), "shared reader registration leaked");
        *active_reader = Some(reader);
        true
    }
}

#[derive(Debug, Clone)]
pub enum CheckpointState {
    Start,
    /// Fsync the WAL before backfilling any frame into the database file.
    /// Under `synchronous=NORMAL` commits do not fsync the WAL, so without
    /// this durability barrier a crash mid-backfill could persist some
    /// backfilled DB pages while recovery drops the unsynced WAL tail,
    /// leaving a torn database that matches no committed prefix.
    SyncWal,
    Processing,
    /// Determine the checkpoint result: the closing segment's, or the whole log's.
    DetermineResult,
    /// The closing segment is copied, in a checkpoint of the whole log: the file is synced, the copy
    /// published, and the current segment's pass begins (decision 45's rule 1).
    ClosingCopied {
        backfilled: u64,
        synced: bool,
    },
    /// Final cleanup: release locks, clear internal state, return result.
    /// WAL truncation (if needed) is handled by pager.rs via truncate_wal() AFTER the DB is synced.
    Finalize {
        checkpoint_result: Option<CheckpointResult>,
    },
}

/// IOV_MAX is 1024 on most systems, lets use 512 to be safe
pub const CKPT_BATCH_PAGES: usize = 512;

/// TODO: *ALL* of these need to be tuned for perf. It is tricky
/// trying to figure out the ideal numbers here to work together concurrently
const MIN_AVG_RUN_FOR_FLUSH: f32 = 32.0;
const MIN_BATCH_LEN_FOR_FLUSH: usize = 512;
const MAX_INFLIGHT_WRITES: usize = 64;
pub const MAX_INFLIGHT_READS: usize = 512;
pub const IOV_MAX: usize = 1024;

type PageId = usize;
struct InflightRead {
    completion: Completion,
    page_id: PageId,
    /// Buffer slot to contain the page content from the WAL read.
    buf: Arc<SpinLock<Option<Arc<Buffer>>>>,
}

/// WriteBatch is a collection of pages that are being checkpointed together. It is used to
/// aggregate contiguous pages into a single write operation to the database file.
#[derive(Default)]
struct WriteBatch {
    /// BTreeMap for sorting during insertion, helps create more efficient `writev` operations.
    items: BTreeMap<PageId, Arc<Buffer>>,
    /// total number of `runs`, each representing a contiguous group of `PageId`s
    run_count: usize,
}

impl WriteBatch {
    fn new() -> Self {
        Self {
            items: BTreeMap::new(),
            run_count: 0,
        }
    }

    #[inline]
    /// Add a pageId + Buffer to the batch of Writes to be submitted.
    fn insert(&mut self, page_id: PageId, buf: Arc<Buffer>) {
        if let std::collections::btree_map::Entry::Occupied(mut e) = self.items.entry(page_id) {
            e.insert(buf);
            return;
        }
        // Single range query to check neighbors
        let start = page_id.saturating_sub(1);
        let end = page_id.saturating_add(1);
        let mut has_left = false;
        let mut has_right = false;

        for (k, _) in self.items.range(start..=end) {
            if *k == page_id.wrapping_sub(1) {
                has_left = true;
            }
            if *k == page_id.wrapping_add(1) {
                has_right = true;
            }
        }
        match (has_left, has_right) {
            (false, false) => self.run_count += 1,
            (true, true) => self.run_count = self.run_count.saturating_sub(1),
            _ => {}
        }
        self.items.insert(page_id, buf);
    }

    #[inline]
    fn len(&self) -> usize {
        self.items.len()
    }
    #[inline]
    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
    #[inline]
    fn is_full(&self) -> bool {
        self.items.len() >= CKPT_BATCH_PAGES
    }

    #[inline]
    fn avg_run_len(&self) -> f32 {
        if self.run_count == 0 {
            0.0
        } else {
            self.items.len() as f32 / self.run_count as f32
        }
    }

    #[inline]
    fn take(&mut self) -> BTreeMap<PageId, Arc<Buffer>> {
        self.run_count = 0;
        std::mem::take(&mut self.items)
    }

    #[inline]
    fn clear(&mut self) {
        self.items.clear();
        self.run_count = 0;
    }
}

impl std::ops::Deref for WriteBatch {
    type Target = BTreeMap<PageId, Arc<Buffer>>;
    fn deref(&self) -> &Self::Target {
        &self.items
    }
}
impl std::ops::DerefMut for WriteBatch {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.items
    }
}

/// Information and structures for processing a checkpoint operation.
struct OngoingCheckpoint {
    /// Used for benchmarking/debugging a checkpoint operation.
    time: MonotonicInstant,
    /// minimum frame number to be backfilled by this checkpoint operation.
    min_frame: u64,
    /// maximum safe frame number that will be backfilled by this checkpoint operation.
    max_frame: u64,
    /// cursor used to iterate through all the pages that might have a frame in the safe range
    current_page: u64,
    /// State of the checkpoint
    state: CheckpointState,
    /// Batch repreesnts a collection of pages to be backfilled to the DB file.
    pending_writes: WriteBatch,
    /// Read operations currently ongoing.
    inflight_reads: Vec<InflightRead>,
    /// Array of atomic counters representing write operations that are currently in flight.
    inflight_writes: Vec<InflightWriteBatch>,
    /// List of all page_id + frame_id combinations to be backfilled
    pages_to_checkpoint: Vec<(u64, u64)>,
    /// The segment this pass copies, chosen once at its start (decision 45's rule 1).
    segment: SegmentId,
    /// `segment` when it is the closing one rather than the current one.
    closing: Option<SegmentId>,
}

struct InflightWriteBatch {
    done: Arc<AtomicBool>,
    err: Arc<crate::sync::OnceLock<CompletionError>>,
}

impl OngoingCheckpoint {
    fn reset(&mut self) {
        self.min_frame = 0;
        self.max_frame = 0;
        self.current_page = 0;
        self.pages_to_checkpoint.clear();
        self.pending_writes.clear();
        self.inflight_reads.clear();
        self.inflight_writes.clear();
        self.state = CheckpointState::Start;
    }

    #[inline]
    /// Whether or not new reads should be issued during checkpoint processing.
    fn should_issue_reads(&self) -> bool {
        (self.current_page as usize) < self.pages_to_checkpoint.len()
            && !self.pending_writes.is_full()
            && self.inflight_reads.len() < MAX_INFLIGHT_READS
    }

    #[inline]
    /// Whether the backfilling/IO process is entirely completed during checkpoint processing.
    fn complete(&self) -> bool {
        (self.current_page as usize) >= self.pages_to_checkpoint.len()
            && self.inflight_reads.is_empty()
            && self.pending_writes.is_empty()
            && self.inflight_writes.is_empty()
    }

    #[inline]
    /// Whether we should flush an exisitng batch of writes and begin concurrently aggregating a new one.
    fn should_flush_batch(&self) -> bool {
        self.pending_writes.is_full()
            || (self.pending_writes.len() >= MIN_BATCH_LEN_FOR_FLUSH
                && self.pending_writes.avg_run_len() >= MIN_AVG_RUN_FOR_FLUSH)
            || ((self.current_page as usize) >= self.pages_to_checkpoint.len()
                && self.inflight_reads.is_empty()
                && !self.pending_writes.is_empty())
    }

    #[inline]
    /// Remove any completed write operations from `inflight_writes`,
    /// returns whether any progress was made.
    fn process_inflight_writes(&mut self) -> bool {
        let before_len = self.inflight_writes.len();
        self.inflight_writes
            .retain(|w| !w.done.load(Ordering::Acquire));
        before_len > self.inflight_writes.len()
    }

    #[inline]
    /// Remove any completed read operations from `inflight_reads`
    /// returns whether any progress was made.
    fn process_pending_reads(&mut self) -> Result<bool> {
        let mut moved = false;
        let mut err: Option<CompletionError> = None;

        self.inflight_reads.retain(|slot| {
            if !slot.completion.finished() {
                return true;
            }
            if slot.completion.succeeded() {
                if let Some(buf) = slot.buf.lock().take() {
                    self.pending_writes.insert(slot.page_id, buf);
                    moved = true;
                } else {
                    err = Some(CompletionError::IOError(std::io::ErrorKind::Other, "read"));
                }
            } else {
                err = Some(
                    slot.completion
                        .get_error()
                        .unwrap_or(CompletionError::IOError(std::io::ErrorKind::Other, "read")),
                );
            }
            false
        });
        if let Some(e) = err {
            return Err(LimboError::CompletionError(e));
        }
        Ok(moved)
    }

    fn first_write_error(&self) -> Option<CompletionError>
    where
        CompletionError: Clone,
    {
        self.inflight_writes
            .iter()
            .find_map(|w| w.err.get().cloned())
    }
}

impl InflightWriteBatch {
    #[inline]
    fn new() -> InflightWriteBatch {
        InflightWriteBatch {
            done: Arc::new(AtomicBool::new(false)),
            err: Arc::new(OnceLock::new()),
        }
    }
}

impl fmt::Debug for OngoingCheckpoint {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("OngoingCheckpoint")
            .field("state", &self.state)
            .field("min_frame", &self.min_frame)
            .field("max_frame", &self.max_frame)
            .field("current_page", &self.current_page)
            .finish()
    }
}

pub struct WalFile {
    io: Arc<dyn IO>,
    buffer_pool: Arc<BufferPool>,
    coordination: Arc<dyn WalCoordination>,

    syncing: Arc<AtomicBool>,
    write_lock_held: AtomicBool,
    /// Amphora: the log's committed end when this connection's write transaction began (after any
    /// restart it made): every frame past it is the transaction's own until it commits (decision 27).
    write_base: AtomicU64,

    ongoing_checkpoint: RwLock<OngoingCheckpoint>,
    /// This is the index to the read_lock in WalFileShared that we are holding. This lock contains
    /// the max frame for this connection. It names the lock's segment too ([`ReadGuardKind`]).
    max_frame_read_lock_index: AtomicUsize,
    /// What the read under way holds of the log: its mark and the segments it counts on (decision
    /// 45), given back at its end, or by the log's owner ([`SharedLog::end_closing_reads`]).
    hold: Arc<ReadHold>,
    /// The last frame of the closing segment the read under way counts on, 0 when it counts on
    /// none: a page its own segment lacks is looked up there before the file (decision 45).
    closing_max_frame: AtomicU64,
    /// Max frame allowed to lookup range=(minframe..max_frame)
    max_frame: AtomicU64,
    /// Start of range to look for frames range=(minframe..max_frame)
    min_frame: AtomicU64,
    /// Check of last frame in WAL, this is a cumulative checksum over all frames in the WAL.
    /// Both halves packed into one word, high half first, so the connection
    /// reads and writes it without a lock.
    last_checksum: AtomicU64,
    checkpoint_seq: AtomicU32,
    transaction_count: AtomicU64,

    /// Manages locks needed for checkpointing
    checkpoint_guard: RwLock<Option<CheckpointLocks>>,
    /// Manages locks needed for VACUUM. This is very much similar to `checkpoint_guard`
    /// This lock is to be held by all readers before they can begin. And VACUUM holds it
    /// exclusively. See `install_vacuum_lock_guard` for its lifecycle.
    vacuum_lock_guard: RwLock<Option<VacuumLockGuard>>,

    io_ctx: RwLock<IOContext>,

    /// The WAL file is dirty: frames were appended that no successful fsync
    /// has covered yet. Set whenever a frame is recorded via
    /// `complete_append_frame`, cleared when a WAL fsync completes
    /// successfully. A dirty WAL owes an fsync before a commit may be
    /// reported durable under synchronous=FULL.
    /// Shared with the fsync completion callback, hence the Arc.
    dirty: Arc<AtomicBool>,
    /// Amphora: the first frame past the log's committed end that this write transaction wrote a
    /// page back over (0: none). The frames' checksums no longer chain from it; the commit chains
    /// them again before it appends (`Wal::rechain`; Amphora's `docs/design/store.md`, decision 30).
    rewritten: AtomicU64,
    /// Amphora: the commit's re-chaining under way.
    rechaining: Mutex<Option<Rechain>>,
    #[cfg(test)]
    layout_wal_frame_allocs: AtomicU64,
}

/// Amphora: a commit chaining again the checksums of the frames its transaction wrote over, and of
/// every frame after them (`Wal::rechain`), read back and written back [`IOV_MAX`] frames at a time
/// (as many as a spill writes at once, 4 MiB of 4 KiB pages: what it holds in memory at most).
struct Rechain {
    /// The first frame of the next batch.
    next: u64,
    /// The transaction's last frame.
    last: u64,
    /// What frame `next - 1` chains to. None until the first batch is read: that batch begins one
    /// frame early, at a frame never written over, whose checksum seeds the chain.
    checksum: Option<(u32, u32)>,
    batch: Option<RechainBatch>,
}

/// Amphora: a batch of frames from [`Rechain::next`] in flight: how many, read into the buffer, then
/// written back with their checksums chained again.
enum RechainBatch {
    Read(u64, Arc<Buffer>, Completion),
    Written(u64, Completion),
}

impl fmt::Debug for WalFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WalFile")
            .field("syncing", &self.syncing.load(Ordering::Relaxed))
            .field("page_size", &self.page_size())
            .field("ongoing_checkpoint", &*self.ongoing_checkpoint.read())
            .field("max_frame_read_lock_index", &self.max_frame_read_lock_index)
            .field("max_frame", &self.max_frame)
            .field("min_frame", &self.min_frame)
            // Excluding other fields
            .finish()
    }
}

/*
* sqlite3/src/wal.c
*
** nBackfill is the number of frames in the WAL that have been written
** back into the database. (We call the act of moving content from WAL to
** database "backfilling".)  The nBackfill number is never greater than
** WalIndexHdr.mxFrame.  nBackfill can only be increased by threads
** holding the WAL_CKPT_LOCK lock (which includes a recovery thread).
** However, a WAL_WRITE_LOCK thread can move the value of nBackfill from
** mxFrame back to zero when the WAL is reset.
**
** nBackfillAttempted is the largest value of nBackfill that a checkpoint
** has attempted to achieve.  Normally nBackfill==nBackfillAtempted, however
** the nBackfillAttempted is set before any backfilling is done and the
** nBackfill is only set after all backfilling completes.  So if a checkpoint
** crashes, nBackfillAttempted might be larger than nBackfill.  The
** WalIndexHdr.mxFrame must never be less than nBackfillAttempted.
**
** The aLock[] field is a set of bytes used for locking.  These bytes should
** never be read or written.
**
** There is one entry in aReadMark[] for each reader lock.  If a reader
** holds read-lock K, then the value in aReadMark[K] is no greater than
** the mxFrame for that reader.  The value READMARK_NOT_USED (0xffffffff)
** for any aReadMark[] means that entry is unused.  aReadMark[0] is
** a special case; its value is never used and it exists as a place-holder
** to avoid having to offset aReadMark[] indexes by one.  Readers holding
** WAL_READ_LOCK(0) always ignore the entire WAL and read all content
** directly from the database.
**
** The value of aReadMark[K] may only be changed by a thread that
** is holding an exclusive lock on WAL_READ_LOCK(K).  Thus, the value of
** aReadMark[K] cannot changed while there is a reader is using that mark
** since the reader will be holding a shared lock on WAL_READ_LOCK(K).
**
** The checkpointer may only transfer frames from WAL to database where
** the frame numbers are less than or equal to every aReadMark[] that is
** in use (that is, every aReadMark[j] for which there is a corresponding
** WAL_READ_LOCK(j)).  New readers (usually) pick the aReadMark[] with the
** largest value and will increase an unused aReadMark[] to mxFrame if there
** is not already an aReadMark[] equal to mxFrame.  The exception to the
** previous sentence is when nBackfill equals mxFrame (meaning that everything
** in the WAL has been backfilled into the database) then new readers
** will choose aReadMark[0] which has value 0 and hence such reader will
** get all their all content directly from the database file and ignore
** the WAL.
**
** Writers normally append new frames to the end of the WAL.  However,
** if nBackfill equals mxFrame (meaning that all WAL content has been
** written back into the database) and if no readers are using the WAL
** (in other words, if there are no WAL_READ_LOCK(i) where i>0) then
** the writer will first "reset" the WAL back to the beginning and start
** writing new content beginning at frame 1.
*/

/// Amphora: the log's header, with its generation (`checkpoint_seq`) readable without its lock. A
/// reader's snapshot takes the generation at every transaction it begins; taken under the header's
/// lock, that lock took nearly a fifth of 32 point readers' time (store.md, decision 28). Every
/// guard refreshes the copy before it lets the lock go, so no write to the header leaves it stale.
pub struct HeaderCell {
    header: SpinLock<WalHeader>,
    checkpoint_seq: AtomicU32,
    /// Amphora: the whole header, readable without the lock (G3 step 2, decision 40).
    copy: super::log_index::HeaderCopy,
}

impl HeaderCell {
    pub fn new(header: WalHeader) -> Self {
        let checkpoint_seq = AtomicU32::new(header.checkpoint_seq);
        let copy = super::log_index::HeaderCopy::new(&header);
        Self {
            header: SpinLock::new(header),
            checkpoint_seq,
            copy,
        }
    }

    pub fn lock(&self) -> HeaderGuard<'_> {
        HeaderGuard {
            locked: self.header.lock(),
            copy: &self.checkpoint_seq,
            whole: &self.copy,
            written: false,
        }
    }

    pub(crate) fn copy(&self) -> &super::log_index::HeaderCopy {
        &self.copy
    }

    /// The header's `checkpoint_seq` as its last guard left it.
    pub fn checkpoint_seq(&self) -> u32 {
        self.checkpoint_seq.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for HeaderCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeaderCell")
            .field("checkpoint_seq", &self.checkpoint_seq())
            .finish_non_exhaustive()
    }
}

/// The header, locked; dropped after a write, it leaves its `checkpoint_seq` and the whole header
/// readable without the lock. Its fields are named unlike any of the header's: a field of the guard
/// would hide the header's of the same name from code reaching it through `Deref`.
pub struct HeaderGuard<'a> {
    locked: crate::fast_lock::SpinLockGuard<'a, WalHeader>,
    copy: &'a AtomicU32,
    whole: &'a super::log_index::HeaderCopy,
    /// Amphora (AUDIT 2.1): set by `DerefMut`, the only way to change the header through the
    /// guard. A guard only read leaves the copies as the last writing guard left them, which is the
    /// header still, so its drop publishes nothing: a reader's drop wrote the seqlock's line every
    /// read, and every other reader of the copy then missed in its cache.
    written: bool,
}

impl std::ops::Deref for HeaderGuard<'_> {
    type Target = WalHeader;

    fn deref(&self) -> &WalHeader {
        &self.locked
    }
}

impl std::ops::DerefMut for HeaderGuard<'_> {
    fn deref_mut(&mut self) -> &mut WalHeader {
        self.written = true;
        &mut self.locked
    }
}

impl Drop for HeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.written {
            return;
        }
        self.copy
            .store(self.locked.checkpoint_seq, Ordering::Release);
        self.whole.store(&self.locked);
    }
}

/// Authoritative WAL metadata currently shared by all connections in a process.
pub struct WalSharedMetadata {
    pub enabled: AtomicBool,
    pub wal_header: Arc<HeaderCell>,
    pub min_frame: AtomicU64,
    pub max_frame: AtomicU64,
    pub nbackfills: AtomicU64,
    pub transaction_count: AtomicU64,
    pub last_checksum: (u32, u32), // Check of last frame in WAL, this is a cumulative checksum over all frames in the WAL
    pub loaded: AtomicBool,
    pub loaded_from_disk_scan: AtomicBool,
    pub initialized: AtomicBool,
}

/// Frame numbers for one page in the active WAL generation, in ascending order.
/// Holds a single frame inline on the common path and promotes to a `Vec` only when
/// multiple versions of the page coexist in the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageFrames {
    One(u64),
    Many(Vec<u64>),
}

impl Default for PageFrames {
    fn default() -> Self {
        Self::Many(Vec::new())
    }
}

#[cfg(test)]
thread_local! {
    static PRUNE_BEFORE_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn take_prune_before_calls() -> u64 {
    PRUNE_BEFORE_CALLS.with(|c| c.replace(0))
}

impl PageFrames {
    pub fn as_slice(&self) -> &[u64] {
        match self {
            Self::One(frame) => std::slice::from_ref(frame),
            Self::Many(list) => list.as_slice(),
        }
    }

    pub fn push(&mut self, frame: u64) {
        match self {
            Self::One(first) => {
                let first = *first;
                *self = Self::Many(vec![first, frame]);
            }
            Self::Many(list) if list.is_empty() => {
                *self = Self::One(frame);
            }
            Self::Many(list) => {
                list.push(frame);
            }
        }
    }

    pub fn pop(&mut self) -> Option<u64> {
        match self {
            Self::One(frame) => {
                let frame = *frame;
                *self = Self::Many(Vec::new());
                Some(frame)
            }
            Self::Many(list) => {
                let popped = list.pop();
                self.collapse_if_single();
                popped
            }
        }
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&u64) -> bool) {
        match self {
            Self::One(frame) => {
                if !keep(frame) {
                    *self = Self::Many(Vec::new());
                }
            }
            Self::Many(list) => {
                list.retain(|f| keep(f));
                self.collapse_if_single();
            }
        }
    }

    /// Drops frames strictly older than the latest frame `<= horizon`, keeping that covering frame
    /// and every frame `> horizon`. Valid only for `LogFormat::Pages` (full page images, never
    /// delta chains).
    pub(crate) fn prune_before(&mut self, horizon: u64) {
        #[cfg(test)]
        PRUNE_BEFORE_CALLS.with(|c| c.set(c.get().saturating_add(1)));
        let Self::Many(list) = self else {
            return;
        };
        let at_or_below = list.partition_point(|&frame| frame <= horizon);
        let drop_count = at_or_below.saturating_sub(1);
        if drop_count > 0 {
            list.drain(..drop_count);
            self.collapse_if_single();
        }
    }

    fn collapse_if_single(&mut self) {
        if let Self::Many(list) = self {
            match list.as_slice() {
                [] => *self = Self::Many(Vec::new()),
                [only] => *self = Self::One(*only),
                _ => {
                    if list.len().saturating_mul(4) <= list.capacity() {
                        list.shrink_to(list.len().saturating_mul(2));
                    }
                }
            }
        }
    }
}

impl std::ops::Deref for PageFrames {
    type Target = [u64];

    fn deref(&self) -> &[u64] {
        self.as_slice()
    }
}

impl Extend<u64> for PageFrames {
    fn extend<T: IntoIterator<Item = u64>>(&mut self, iter: T) {
        for frame in iter {
            self.push(frame);
        }
    }
}

impl<'a> IntoIterator for &'a PageFrames {
    type Item = &'a u64;
    type IntoIter = std::slice::Iter<'a, u64>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

impl From<u64> for PageFrames {
    fn from(frame: u64) -> Self {
        Self::One(frame)
    }
}

impl From<Vec<u64>> for PageFrames {
    fn from(list: Vec<u64>) -> Self {
        match list.as_slice() {
            [] => Self::Many(Vec::new()),
            [only] => Self::One(*only),
            _ => Self::Many(list),
        }
    }
}

/// Process-local coordination and caches layered around the shared WAL metadata.
pub struct WalSharedRuntime {
    /// Maps each page number to its frame numbers in the active WAL generation, in ascending order.
    pub frame_cache: Arc<RwLock<FxHashMap<u64, PageFrames>>>,
    /// Highest frame number currently recorded in `frame_cache` for the active
    /// WAL generation. Used to detect frame-slot reuse / append-position
    /// rewinds: within a generation frames are appended with strictly
    /// increasing numbers, so caching a frame that is not above this watermark
    /// means the slots from that frame upward are being overwritten and any
    /// stale `page -> frame` mappings for them must be purged (otherwise
    /// `find_frame` can return a frame slot that now holds a different page).
    /// Only read/written while holding the `frame_cache` lock.
    pub frame_cache_high_water: AtomicU64,
    pub file: Option<Arc<dyn File>>,
    /// Read locks advertise the maximum WAL frame a reader may access.
    /// Slot 0 is special, when it is held (shared) the reader bypasses the WAL and uses the main DB file.
    /// When checkpointing, we must acquire the exclusive read lock 0 to ensure that no readers read
    /// from a partially checkpointed db file.
    /// Slots 1‑4 carry a frame‑number in value and may be shared by many readers. Slot 1 is the
    /// default read lock and is to contain the max_frame in WAL.
    pub read_locks: [PaddedLock; READ_MARKS],
    /// Increments on each checkpoint, used to prevent stale cached pages being used for
    /// backfilling.
    pub epoch: AtomicU32,
    /// Tracks how far the process-local `frame_cache` is known to be complete
    /// for overflow fallback in the current WAL generation.
    pub overflow_fallback_coverage: Arc<SpinLock<OverflowFallbackCoverage>>,
    /// Amphora: the log known durable, as (its generation, the header's `checkpoint_seq`; the last
    /// frame): every frame up to it was in the file when a flush of the file began, and that flush
    /// ended. A checkpoint of frames within it flushes no log of its own. None until a flush says.
    pub durable: SpinLock<Option<(u32, u64)>>,
    /// Legacy generation/frame tuples cannot distinguish an external replacement or generation
    /// wrap. Once either occurs, only identity-bearing prefixes can publish durability. Accessed
    /// under the shared WAL guard; no additional admission-path synchronization is needed.
    pub(crate) legacy_durable_allowed: bool,
    /// Amphora: the file format new generations of the log take (`packed::LogFormat`'s,
    /// decisions 16 and 37).
    pub(crate) format: AtomicU32,
    /// Amphora: the packed records of the log's generation, and those decoded (`packed::Records`).
    /// Never held across IO; while it is held for a write, the frame cache may be locked (after
    /// it, as `cache_record` takes them), and nothing else of the shared state's.
    pub(crate) records: Arc<RwLock<Records>>,
    /// Amphora: the pages the generation's recent frames hold, in frame order, for readers to
    /// forget only those (`changes::ChangeLog`, decision 18). Taken after `frame_cache`'s lock
    /// when both are held; a leaf lock.
    pub(crate) changes: SpinLock<ChangeLog>,
    /// Amphora: the frame index and header as page reads find them without the locks above (G3
    /// step 2, decision 40). Never replaced: a connection holds it outside the shared state's lock.
    pub(crate) read_index: Arc<ReadIndex>,
    #[cfg(test)]
    pub(crate) frames_compared: AtomicU64,
}

impl WalSharedRuntime {
    /// Each page with a frame in `min_frame ..= max_frame`, and the latest such frame, by page:
    /// found among every page the log holds.
    fn scan_latest_frames(&self, min_frame: u64, max_frame: u64) -> Vec<(u64, u64)> {
        let frame_cache = self.frame_cache.read();
        let mut list = Vec::with_capacity(frame_cache.len());
        let range = min_frame..=max_frame;
        for (&page_id, frames) in frame_cache.iter() {
            if let Some(frame_id) = self.latest_frame_in_range(frames, &range) {
                list.push((page_id, frame_id));
            }
        }
        drop(frame_cache);
        list.sort_unstable_by_key(|&(page_id, _)| page_id);
        list
    }

    fn latest_frame_in_range(
        &self,
        frames: &[u64],
        range: &std::ops::RangeInclusive<u64>,
    ) -> Option<u64> {
        let end = frames.partition_point(|&frame| {
            #[cfg(test)]
            self.frames_compared.fetch_add(1, Ordering::Relaxed);
            frame <= *range.end()
        });
        let frame = *frames[..end].last()?;
        range.contains(&frame).then_some(frame)
    }

    #[cfg(test)]
    pub(crate) fn take_frames_compared_for_tests(&self) -> u64 {
        self.frames_compared.swap(0, Ordering::Relaxed)
    }
}

/// Drivable result of [`WalFileShared::open_shared_if_exists_begin`]. Either an
/// immediate no-op WAL (readonly, file absent) or an in-progress recovery scan
/// to be pumped via [`OpenSharedWal::poll`] until it returns `Done`.
pub enum OpenSharedWal {
    Noop(Arc<RwLock<WalFileShared>>),
    Build(sqlite3_ondisk::BuildSharedWal),
}

impl OpenSharedWal {
    pub fn poll(&mut self) -> IOResultOr<Arc<RwLock<WalFileShared>>> {
        match self {
            OpenSharedWal::Noop(wal) => Ok(IOResult::Done(wal.clone())),
            OpenSharedWal::Build(driver) => driver.poll(),
        }
    }
}

/// WalFileShared holds process-wide WAL metadata plus process-local coordination state.
pub struct WalFileShared {
    pub metadata: WalSharedMetadata,
    pub runtime: WalSharedRuntime,
}

/// Decision 45: the log, two segments (`-wal` and `-wal2`). Each segment is one of today's
/// one-log states whole (header, file, frame index, read marks, backfill); the log holds which
/// segment is current and which closing ([`Segments`]), and the locks that span both.
pub struct SharedLog {
    first: Arc<RwLock<WalFileShared>>,
    second: Arc<RwLock<WalFileShared>>,
    /// Each segment's lock-free frame index (decision 40), the `Arc` its runtime holds and never
    /// replaces, kept here so a lookup reaches it without the segment's lock: first, then second.
    read_indexes: [Arc<ReadIndex>; 2],
    pub(crate) segments: SegmentsCell,
    /// Whether `segments` says the second segment is current, published so that every access to
    /// the current segment's state reads it without unpacking that word. Written only with
    /// `segments`.
    second_current: AtomicBool,
    /// The second segment's file (`<db>-wal2`), made by the writer's first switch into it when the
    /// open found none. None for a log with no path (tests'): its switch into a segment with no
    /// file fails.
    second_path: Option<String>,
    /// Lock used by in-place VACUUM to keep new read/write transactions out
    /// while VACUUM is in progress.
    /// Normal WAL transactions hold this shared for the lifetime of their
    /// transaction. VACUUM holds it exclusively until its final truncate
    /// checkpoint has completed.
    pub vacuum_lock: PaddedLock,
    /// There is only one write allowed in WAL mode. This lock takes care of ensuring there is only
    /// one used.
    pub write_lock: PaddedLock,

    /// Serialises checkpointer threads, only one checkpoint can be in flight at any time. Blocking and exclusive only
    pub checkpoint_lock: PaddedLock,
    /// Amphora (lane constants-22): each release of the locks above in this process, and each
    /// commit published, for the statements busy on them to wake on ([`LockRelease`]).
    pub released: Arc<LockRelease>,
    /// The reads of this process's connections, one entry a connection, gone as it is dropped
    /// ([`Self::end_closing_reads`]).
    reads: Mutex<Vec<Weak<ReadHold>>>,
    /// Where the versions that keep plain SQLite out are. Changed under `write_lock`, or as the
    /// database is opened or its first page made.
    mark: Mutex<Mark>,
    /// Amphora: where the log's writes are kept until a sync of its file, once its owner asks
    /// ([`Self::keep_writes`]): the IO its files wait on and the room both segments' files share.
    /// Set once.
    write_back: OnceLock<(Arc<dyn crate::IO>, Arc<super::write_back::Room>)>,
    /// The files [`Self::kept_file`] made, one a segment's file at most each, for an external
    /// restore to let go of what they keep ([`Self::abandon_kept`]).
    kept_files: Mutex<Vec<Weak<super::write_back::WriteBackFile>>>,
    /// Amphora (W3E): non-owning handle to this database's `SharedFile` for purging retired WAL
    /// generations and backfilled frames without holding `Member` alive between purges.
    shared_pages: OnceLock<WeakSharedFile>,
    /// Amphora (W3E): monotonic sequence counter bumped on backfill advance, segment
    /// switch/restart, and closing-segment reset so `Pager::end_read_tx` checks for WAL-frame
    /// pruning with one lock-free `Acquire` load.
    wal_prune_epoch: AtomicU64,
}

/// Where a database's mark is, page 1's versions 3 (decision 45, What plain SQLite sees): SQLite
/// knows no `-wal2`, so the second segment is written only once the file itself refuses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mark {
    /// Not kept: memory's database, or a log that never has a second segment.
    NotKept,
    /// The file's page 1 may say versions SQLite reads.
    Absent,
    /// A committed frame of the current segment, this one, holds page 1 with the mark: it reaches
    /// the file with that frame's copy. Every later frame of page 1 carries it too.
    InLog(u64),
    /// The file's page 1 has it.
    InFile,
}

/// A connection's read under way, as the log's owner can end it (decision 45): its read mark and
/// the segments it counts on, given back once, by the read's own end or by
/// [`SharedLog::end_closing_reads`]. One to a connection, empty between its reads. The numbers
/// change under `held`'s lock alone.
#[derive(Default)]
pub struct ReadHold {
    held: Mutex<Option<(ReadGuardKind, ReadSpan)>>,
    /// The reads this connection has begun: the last one's number, the first's 1.
    begun: AtomicU64,
    /// The number of the read under way, 0 between reads.
    under_way: AtomicU64,
    /// The number of the last read the log's owner ended, 0 for none.
    ended: AtomicU64,
    /// Amphora (W3E): non-owning link to this connection's private `PageCache`, swept only while
    /// idle (`under_way == 0`) via non-blocking `try_write` on WAL generation switch / backfill.
    page_cache: OnceLock<Weak<RwLock<PageCache>>>,
}

impl fmt::Debug for ReadHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadHold")
            .field("begun", &self.begun.load(Ordering::Relaxed))
            .field("under_way", &self.under_way.load(Ordering::Relaxed))
            .field("ended", &self.ended.load(Ordering::Relaxed))
            .finish()
    }
}

impl ReadHold {
    fn register_page_cache(&self, cache: Weak<RwLock<PageCache>>) {
        let _ = self.page_cache.set(cache);
    }

    fn is_active(&self) -> bool {
        self.under_way.load(Ordering::Acquire) != 0
    }

    fn page_cache(&self) -> Option<Arc<RwLock<PageCache>>> {
        self.page_cache.get().and_then(Weak::upgrade)
    }

    fn begin(&self, guard: ReadGuardKind, span: ReadSpan) {
        let mut held = self.held.lock();
        let number = self.begun.load(Ordering::Relaxed).wrapping_add(1);
        self.begun.store(number, Ordering::Release);
        self.under_way.store(number, Ordering::Release);
        *held = Some((guard, span));
    }

    /// The read under way goes on with `guard` and `span`: what it held until now, to give back.
    fn move_to(&self, guard: ReadGuardKind, span: ReadSpan) -> Option<(ReadGuardKind, ReadSpan)> {
        self.held.lock().replace((guard, span))
    }

    /// The read's own end, its hold given back already or not.
    fn end(&self) -> Option<(ReadGuardKind, ReadSpan)> {
        let mut held = self.held.lock();
        self.under_way.store(0, Ordering::Release);
        held.take()
    }

    /// Whether the read under way was ended: what it looks up from here on may be another
    /// generation's. What memory shared with other reads gave is asked after it was given, under
    /// the lock whoever wrote it there held since the end.
    pub(crate) fn is_ended(&self) -> bool {
        let read = self.under_way.load(Ordering::Acquire);
        read != 0 && self.ended.load(Ordering::Acquire) == read
    }

    /// Whether the last read was ended so: asked once it ended, until the next begins.
    pub(crate) fn was_ended(&self) -> bool {
        let read = self.begun.load(Ordering::Acquire);
        read != 0 && self.ended.load(Ordering::Acquire) == read
    }

    /// Runs `f`, which takes in the bytes a read of the log or the file brought for the read
    /// `asked`: not run, and None, once the log's owner ended that read. The owner ends a read
    /// under the same lock, so its end comes wholly before `f`, which then isn't run, or wholly
    /// after it: the bytes were read, and what `f` gave other reads of them (the shared pages, the
    /// records kept decoded) was given, before the read's segments were. A page asked for outside
    /// a read (`asked` 0) is always taken in.
    fn admit<T>(&self, asked: u64, f: impl FnOnce() -> T) -> Option<T> {
        let _held = self.held.lock();
        let ended = asked != 0 && self.ended.load(Ordering::Acquire) >= asked;
        (!ended).then(f)
    }
}

/// The read a page was asked for in, kept with its I/O, so that its bytes, whenever they arrive, are
/// taken in only while that read's segments are its own (decision 45). A page read in flight as its
/// read ends is checked against its own read, not the connection's next.
#[derive(Debug, Clone)]
pub(crate) struct Asked {
    hold: Arc<ReadHold>,
    read: u64,
}

impl Asked {
    /// Asked before the bytes are.
    pub(crate) fn now(hold: &Arc<ReadHold>) -> Self {
        Self {
            hold: hold.clone(),
            read: hold.under_way.load(Ordering::Acquire),
        }
    }

    /// [`ReadHold::admit`] for this read.
    pub(crate) fn admit<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        self.hold.admit(self.read, f)
    }

    /// Whether the log's owner ended this read: what failed as it was read may have failed for that.
    pub(crate) fn is_ended(&self) -> bool {
        self.admit(|| ()).is_none()
    }

    /// `err`, or, where the read was ended, that.
    fn or_ended(&self, err: CompletionError) -> CompletionError {
        if self.is_ended() {
            CompletionError::SnapshotTooOld
        } else {
            err
        }
    }
}

impl SharedLog {
    /// The log whose first segment is `first`, the second free and empty: a log with no valid
    /// `-wal2` is this state (decision 45, on disk).
    pub fn new(first: Arc<RwLock<WalFileShared>>) -> Arc<Self> {
        Self::with_segments(
            first,
            WalFileShared::new_noop(),
            Segments::new(SegmentId::First),
            None,
        )
    }

    /// The log recovered at open from its two segments' files: of two valid segments, the one
    /// whose checkpoint sequence follows the other's is current and the other closing, nothing of
    /// it copied since the crash (decision 45, [`Segments::recover`]). A closing segment is taken
    /// as shipped: the engine knows of no backup still waiting on its frames. Corrupt for two
    /// valid segments neither of which follows the other, a pair no switch leaves.
    pub fn recover(
        first: Arc<RwLock<WalFileShared>>,
        second: Arc<RwLock<WalFileShared>>,
        second_path: Option<String>,
    ) -> Result<Arc<Self>> {
        let sequence = |segment: &Arc<RwLock<WalFileShared>>| {
            let shared = segment.read();
            shared
                .metadata
                .initialized
                .load(Ordering::Acquire)
                .then(|| shared.metadata.wal_header.lock().checkpoint_seq)
        };
        let (first_seq, second_seq) = (sequence(&first), sequence(&second));
        let segments = Segments::recover(first_seq, second_seq, true).ok_or_else(|| {
            LimboError::Corrupt(format!(
                "the log's segments have checkpoint sequences {first_seq:?} and {second_seq:?}, \
                 neither one past the other: no switch leaves such a pair"
            ))
        })?;
        Ok(Self::with_segments(first, second, segments, second_path))
    }

    fn with_segments(
        first: Arc<RwLock<WalFileShared>>,
        second: Arc<RwLock<WalFileShared>>,
        segments: Segments,
        second_path: Option<String>,
    ) -> Arc<Self> {
        let read_index = |segment: &Arc<RwLock<WalFileShared>>| {
            let guard = segment.read();
            let read_index = guard.runtime.read_index.clone();
            read_index.set_header(guard.metadata.wal_header.clone());
            read_index
        };
        let read_indexes = [read_index(&first), read_index(&second)];
        Arc::new(Self {
            first,
            second,
            read_indexes,
            second_current: AtomicBool::new(segments.current() == SegmentId::Second),
            segments: SegmentsCell::new(segments),
            second_path,
            vacuum_lock: PaddedLock::new(TursoRwLock::new()),
            write_lock: PaddedLock::new(TursoRwLock::new()),
            checkpoint_lock: PaddedLock::new(TursoRwLock::new()),
            released: Arc::default(),
            reads: Mutex::default(),
            mark: Mutex::new(Mark::NotKept),
            write_back: OnceLock::new(),
            kept_files: Mutex::default(),
            shared_pages: OnceLock::new(),
            wal_prune_epoch: AtomicU64::new(0),
        })
    }

    /// Amphora (W3E): attaches this database's `SharedFile` weakly so WAL switches, restarts, and
    /// backfills purge retired WAL frames without holding `Member` alive between purges.
    pub(crate) fn register_shared_pages(&self, shared: &SharedFile) {
        if self.shared_pages.get().is_none() {
            let _ = self.shared_pages.set(shared.downgrade());
        }
    }

    /// Amphora (W3E): lock-free monotonic counter bumped when a backfill, segment switch/restart,
    /// or closing-segment reset makes reader-cached WAL frames eligible for pruning.
    #[inline]
    pub(crate) fn wal_prune_epoch(&self) -> u64 {
        self.wal_prune_epoch.load(Ordering::Acquire)
    }

    #[inline]
    fn bump_wal_prune_epoch(&self) {
        self.wal_prune_epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (W3E): purges WAL frames strictly older than `keep_from` from `SharedPages` and
    /// sweeps stale WAL/orphaned shared buffers from idle readers' private caches.
    fn purge_generations_before(&self, keep_from: u32) {
        self.bump_wal_prune_epoch();
        if let Some(shared) = self.shared_pages.get().and_then(WeakSharedFile::upgrade) {
            shared.forget_older_generations(keep_from);
        }
        self.prune_idle_reader_caches(|cache| {
            cache.evict_wal_frames_where(|_, gen, _| generation_is_older(gen, keep_from));
            cache.evict_orphaned_shared_pages();
        });
    }

    /// Amphora (W3E): purges frames strictly older than all currently live segments (current and
    /// closing, if any).
    fn purge_older_than_live(&self) {
        let segments = self.segments.load();
        let current_gen = self
            .segment(segments.current())
            .read()
            .metadata
            .wal_header
            .checkpoint_seq();
        let min_live = match segments.closing() {
            Some(closing) => {
                let closing_gen = self
                    .segment(closing)
                    .read()
                    .metadata
                    .wal_header
                    .checkpoint_seq();
                if generation_is_older(closing_gen, current_gen) {
                    closing_gen
                } else {
                    current_gen
                }
            }
            None => current_gen,
        };
        self.purge_generations_before(min_live);
    }

    /// Amphora (W3E): purges WAL frames backfilled up to `max_frame` in `generation` from
    /// `SharedPages` and sweeps backfilled/orphaned shared buffers from idle readers.
    fn purge_after_backfill(&self, generation: u32, max_frame: u64) {
        self.bump_wal_prune_epoch();
        if let Some(shared) = self.shared_pages.get().and_then(WeakSharedFile::upgrade) {
            shared.forget_frames_upto(generation, max_frame);
        }
        self.prune_idle_reader_caches(|cache| {
            cache.evict_wal_frames_where(|_, gen, frame| {
                (gen == generation && frame <= max_frame) || generation_is_older(gen, generation)
            });
            cache.evict_orphaned_shared_pages();
        });
    }

    /// Amphora (W3E): non-blockingly sweeps idle connections' `PageCache`s without touching any
    /// connection currently inside a read transaction or holding a cache lock.
    fn prune_idle_reader_caches(&self, mut prune: impl FnMut(&mut PageCache)) {
        let holds: Vec<Arc<ReadHold>> =
            self.reads.lock().iter().filter_map(Weak::upgrade).collect();
        for hold in holds {
            if hold.is_active() {
                continue;
            }
            let Some(page_cache) = hold.page_cache() else {
                continue;
            };
            let Some(mut cache) = page_cache.try_write() else {
                continue;
            };
            if hold.is_active() {
                continue;
            }
            prune(&mut cache);
        }
    }

    /// Amphora: every write the log's files keep dropped unwritten, their files refusing writes
    /// from now on: the caller replaced the files under them (an external restore, whose bytes the
    /// kept ones would overwrite) and opens new ones.
    pub fn abandon_kept(&self) {
        let files = std::mem::take(&mut *self.kept_files.lock());
        for file in files.iter().filter_map(Weak::upgrade) {
            file.abandon();
        }
    }

    /// Amphora: the log's kept files still in use ([`Self::keep_writes`]), taken out from under the
    /// lock on them: the caller may come to hold the last handle on one, whose drop writes what it
    /// kept, so it drops them holding no lock of the log's.
    pub(crate) fn kept_in_use(&self) -> Vec<Arc<super::write_back::WriteBackFile>> {
        self.kept_files
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    /// Amphora: the log's kept file `file` is, if it is one ([`Self::keep_writes`]).
    pub(crate) fn kept_of(
        &self,
        file: &Arc<dyn File>,
    ) -> Option<Arc<super::write_back::WriteBackFile>> {
        self.kept_in_use()
            .into_iter()
            .find(|kept| std::ptr::addr_eq(Arc::as_ptr(kept), Arc::as_ptr(file)))
    }

    /// Amphora: a write to the log made while a flush of its file runs kept in memory until a sync
    /// writes it, up to `bound` bytes across its two segments' files together and within
    /// `memory`'s room, each kept byte charged to it (docs/design/store.md, decision 47). Both
    /// segments' files are wrapped before this returns, for every caller, and a file a switch
    /// opens as it opens it. A later call leaves the first one's bound and budget as they are
    /// ([`Self::set_kept_bound`] changes the bound). The caller owns the log in one process:
    /// another reading its files would not see what is kept.
    pub fn keep_writes(
        &self,
        io: &Arc<dyn crate::IO>,
        bound: u64,
        memory: Arc<dyn super::versioned::memory::Source>,
    ) {
        let (io, room) = self.write_back.get_or_init(|| {
            (
                Arc::clone(io),
                Arc::new(super::write_back::Room::new(bound, memory)),
            )
        });
        for id in [SegmentId::First, SegmentId::Second] {
            let mut shared = self.segment(id).write();
            if let Some(file) = shared.runtime.file.take() {
                shared.runtime.file = Some(self.wrapped(file, io, room));
            }
        }
    }

    /// Amphora: the most bytes the log's files keep from now on ([`Self::keep_writes`]): whether
    /// they keep any.
    pub fn set_kept_bound(&self, bound: u64) -> bool {
        match self.write_back.get() {
            Some((_, room)) => {
                room.set_bound(bound);
                true
            }
            None => false,
        }
    }

    /// `file`, its writes kept when the owner asked for that ([`Self::keep_writes`]).
    pub(crate) fn kept_file(&self, file: Arc<dyn File>) -> Arc<dyn File> {
        match self.write_back.get() {
            Some((io, room)) => self.wrapped(file, io, room),
            None => file,
        }
    }

    /// `file` wrapped to keep its writes in `room`, once: a file this log already wrapped, still in
    /// use, is returned as it is.
    fn wrapped(
        &self,
        file: Arc<dyn File>,
        io: &Arc<dyn crate::IO>,
        room: &Arc<super::write_back::Room>,
    ) -> Arc<dyn File> {
        let mut files = self.kept_files.lock();
        files.retain(|f| f.strong_count() > 0);
        // Each one left is alive, so an address it shares is the same file.
        if files
            .iter()
            .any(|f| std::ptr::addr_eq(f.as_ptr(), Arc::as_ptr(&file)))
        {
            return file;
        }
        let kept = Arc::new(super::write_back::WriteBackFile::new(
            file,
            Arc::clone(io),
            Arc::clone(room),
        ));
        files.push(Arc::downgrade(&kept));
        kept
    }

    pub(crate) fn mark(&self) -> Mark {
        *self.mark.lock()
    }

    /// The database keeps the mark, and this is where it is.
    pub(crate) fn set_mark(&self, mark: Mark) {
        *self.mark.lock() = mark;
    }

    /// A commit's page 1, in `frame` of the current segment, says `version`. A frame without the mark
    /// may reach the file: the mark is to be set again.
    fn page1_committed(&self, version: RawVersion, frame: u64) {
        let mut mark = self.mark.lock();
        *mark = match (*mark, version.sqlite_reads()) {
            (Mark::NotKept, _) => Mark::NotKept,
            (_, true) => Mark::Absent,
            (Mark::Absent, false) => Mark::InLog(frame),
            (held, false) => held,
        };
    }

    /// Whether the log may have a second segment: the file itself keeps plain SQLite out, its page 1
    /// copied with the mark and synced. The caller holds `write_lock`.
    fn file_is_marked(&self) -> bool {
        let mut mark = self.mark.lock();
        if let Mark::InLog(frame) = *mark {
            let copied = self
                .current()
                .read()
                .metadata
                .nbackfills
                .load(Ordering::Acquire);
            if copied >= frame {
                *mark = Mark::InFile;
            }
        }
        matches!(*mark, Mark::NotKept | Mark::InFile)
    }

    /// The first segment from its first frame again, in place, in a log that may have no second one
    /// ([`Self::file_is_marked`]): what SQLite's TRUNCATE does to its one log. The caller holds
    /// `write_lock` and every read mark of the segment, every frame of it in the synced file.
    fn restart_first(&self, io: &dyn IO) {
        let next_gen = {
            let mut first = self.segment(SegmentId::First).write();
            let header = *first.metadata.wal_header.lock();
            let epoch = first.runtime.epoch.load(Ordering::Acquire);
            let transactions = first.metadata.transaction_count.load(Ordering::Acquire);
            first.start_after(io, header, epoch, transactions);
            first.metadata.wal_header.checkpoint_seq()
        };
        self.purge_generations_before(next_gen);
    }

    /// A connection's hold, kept here while the connection is.
    fn register_read(&self) -> Arc<ReadHold> {
        let hold = Arc::<ReadHold>::default();
        let mut reads = self.reads.lock();
        reads.retain(|read| read.strong_count() > 0);
        reads.push(Arc::downgrade(&hold));
        hold
    }

    /// Ends each read under way in this process that counts on the closing segment, and says how
    /// many: nothing but that segment's copy and a backup then holds its reset. Its marks and
    /// counts are given back for it here, so that the segment's copy may go past its snapshot and
    /// the writer may write its file over; the read finds it at its next page ([`LimboError::
    /// SnapshotTooOld`]) and its own end gives back nothing more. A read that counts on the current
    /// segment alone is not ended. Asked by the log's owner, which holds no read itself, when the
    /// writes need the room those reads keep (decision 45).
    pub fn end_closing_reads(&self) -> usize {
        let Some(closing) = self.segments.load().closing() else {
            return 0;
        };
        let holds: Vec<Arc<ReadHold>> =
            self.reads.lock().iter().filter_map(Weak::upgrade).collect();
        let mut ended: usize = 0;
        for hold in holds {
            let mut held = hold.held.lock();
            let on_closing = held
                .as_ref()
                .is_some_and(|(_, span)| span.lookup_order().any(|segment| segment == closing));
            if !on_closing {
                continue;
            }
            let Some((guard, span)) = held.take() else {
                continue;
            };
            // Before anything is given back, and under the lock a page is taken in under
            // ([`ReadHold::admit`]): whoever sees the segment free sees this.
            hold.ended
                .store(hold.under_way.load(Ordering::Relaxed), Ordering::Release);
            if let Some((segment, slot)) = guard.read_mark() {
                if let Some(mark) = self.segment(segment).read().runtime.read_locks.get(slot) {
                    mark.unlock();
                }
            }
            self.end_read(span);
            ended = ended.saturating_add(1);
        }
        self.released.notify();
        ended
    }

    /// The reads that count on the closing segment, none when no segment closes.
    pub fn closing_reads(&self) -> u64 {
        let segments = self.segments.load();
        segments
            .closing()
            .map_or(0, |closing| match segments.state(closing) {
                Segment::Closing(closing) => closing.reads,
                Segment::Current { .. } | Segment::Free => 0,
            })
    }

    pub fn segment(&self, id: SegmentId) -> &Arc<RwLock<WalFileShared>> {
        match id {
            SegmentId::First => &self.first,
            SegmentId::Second => &self.second,
        }
    }

    /// The segment the writer appends to.
    pub fn current(&self) -> &Arc<RwLock<WalFileShared>> {
        self.segment(self.current_id())
    }

    pub fn current_id(&self) -> SegmentId {
        if self.second_current.load(Ordering::Acquire) {
            SegmentId::Second
        } else {
            SegmentId::First
        }
    }

    /// Whether the other segment's file holds anything: the log is then two files. A file whose
    /// length can't be read is taken to.
    fn has_other(&self) -> bool {
        let other = self.segment(self.current_id().other()).read();
        let file = other.runtime.file.as_ref();
        file.is_some_and(|file| file.size().map_or(true, |bytes| bytes > 0))
    }

    pub(crate) fn read_index(&self, id: SegmentId) -> &Arc<ReadIndex> {
        let [first, second] = &self.read_indexes;
        match id {
            SegmentId::First => first,
            SegmentId::Second => second,
        }
    }

    /// The segment a switch left, until its reset: copied first by the checkpointer.
    pub fn closing(&self) -> Option<&Arc<RwLock<WalFileShared>>> {
        let closing = self.segments.load().closing();
        closing.map(|id| self.segment(id))
    }

    /// A read begins: the segments it counts on, given back to [`Self::end_read`] at its end. None
    /// when a segment counts as many reads as its word holds: the read is refused and tried again.
    pub(crate) fn begin_read(&self) -> Option<ReadSpan> {
        self.segments.begin_read()
    }

    /// The read that began with `span` is done. A segment this resets needs no I/O: the writer's
    /// next switch writes its header over it.
    pub(crate) fn end_read(&self, span: ReadSpan) {
        let closing_gen = self
            .segments
            .load()
            .closing()
            .filter(|&id| span.lookup_order().any(|s| s == id))
            .map(|id| {
                (
                    id,
                    self.segment(id).read().metadata.wal_header.checkpoint_seq(),
                )
            });
        if let Some(reset) = self.segments.end_read(span) {
            if let Some((_, gen)) = closing_gen.filter(|(id, _)| *id == reset) {
                self.purge_generations_before(gen.wrapping_add(1));
            } else {
                self.purge_older_than_live();
            }
        }
    }

    /// The writer's switch (decision 45), made where a restart started the log again: the current
    /// segment closes, uncopied frames and the reads on it kept, and the free one becomes current,
    /// its header one checkpoint sequence past the closing one's and written and synced by the
    /// next commit before any frame. It takes no read mark and waits for no read: the segment
    /// switched to is free, so no read counts on it. The caller holds `write_lock`. The segment
    /// now current, or None while the other one is still closing (the writer appends on and asks
    /// again at its next turn), while the file's page 1 isn't marked yet ([`Self::file_is_marked`])
    /// or while the current one holds no frame. A free segment's file
    /// longer than `cut_past` bytes is cut to nothing first: nothing in it is needed (decision
    /// 31's bound, kept at each segment's reuse).
    ///
    /// A segment with no frame has no header of its own on disk: its first commit writes it. A
    /// switch from it would give the other segment a sequence two past the header its file still
    /// holds, three past once that one's first commit lands, a pair recovery refuses as corrupt
    /// (lane B19: tests/crash.rs's power cut at seed 45 reopened to sequences 4 and 1). Its log is
    /// at its start already, so there is nothing to switch from.
    pub fn switch(&self, io: &dyn IO, cut_past: Option<u64>) -> Result<Option<SegmentId>> {
        if self
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::Acquire)
            == 0
            || !self.file_is_marked()
        {
            return Ok(None);
        }
        self.switch_to_free(io, cut_past, false)
    }

    /// [`Self::switch`] from a segment whose every frame is in the synced file: the writer's before a
    /// write, RESTART's and TRUNCATE's. It is closed copied, so free as the last read on it ends:
    /// with none, in the switch's own change. An owner's switch leaves that to the next pass, which
    /// reports what it copied.
    fn switch_copied(&self, io: &dyn IO) -> Result<Option<SegmentId>> {
        if self
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::Acquire)
            == 0
            || !self.file_is_marked()
        {
            return Ok(None);
        }
        self.switch_to_free(io, None, true)
    }

    /// Both of the log's files are cut to nothing (TRUNCATE's end): no header is on disk, and the log
    /// is a new database's again, as recovery takes two empty files, its first segment current. Not
    /// while a read counts on that segment: the second one then stays current. The caller holds
    /// `write_lock`.
    fn start_first(&self, io: &dyn IO) -> Result<()> {
        if self.current_id() == SegmentId::Second {
            let _ = self.switch_to_free(io, None, true)?;
        }
        Ok(())
    }

    fn switch_to_free(
        &self,
        io: &dyn IO,
        cut_past: Option<u64>,
        copied: bool,
    ) -> Result<Option<SegmentId>> {
        let segments = self.segments.load();
        if segments.closing().is_some() {
            return Ok(None);
        }
        let from = segments.current();
        let to = from.other();
        let (header, epoch, transaction_count) = {
            let closing = self.segment(from).read();
            let frames = closing.metadata.max_frame.load(Ordering::Acquire);
            let mut header = *closing.metadata.wal_header.lock();
            if frames == 0 {
                // Never written: the segment that follows it takes its place in the sequence.
                header.checkpoint_seq = header.checkpoint_seq.wrapping_sub(1);
                header.salt_1 = header.salt_1.wrapping_sub(1);
            }
            (
                header,
                closing.runtime.epoch.load(Ordering::Acquire),
                closing.metadata.transaction_count.load(Ordering::Acquire),
            )
        };
        let new_gen = {
            let mut free = self.segment(to).write();
            if free.runtime.file.is_none() {
                let path = self.second_path.as_deref().ok_or_else(|| {
                    LimboError::InternalError(
                        "the log's free segment has no file and no path to make one".into(),
                    )
                })?;
                free.runtime.file =
                    Some(self.kept_file(io.open_file(path, crate::OpenFlags::Create, false)?));
            }
            if let (Some(limit), Some(file)) = (cut_past, free.runtime.file.as_ref()) {
                if file.size()? > limit {
                    let cut = file.truncate(0, Completion::new_trunc(|_| {}))?;
                    io.wait_for_completion(cut)?;
                }
            }
            free.metadata.enabled.store(true, Ordering::Release);
            // Its read marks are set under their exclusive locks. No read holds one of a free
            // segment's, but the checkpoint whose pass reset it does until it lets its locks go:
            // not now, then, as while the segment closes.
            let held = free
                .runtime
                .read_locks
                .iter()
                .take_while(|lock| lock.write())
                .count();
            if held < free.runtime.read_locks.len() {
                free.runtime
                    .read_locks
                    .iter()
                    .take(held)
                    .for_each(|lock| lock.unlock());
                return Ok(None);
            }
            free.start_after(io, header, epoch, transaction_count);
            let gen = free.metadata.wal_header.checkpoint_seq();
            free.runtime
                .read_locks
                .iter()
                .for_each(|lock| lock.unlock());
            gen
        };
        let switched_result = self.segments.update(|segments| {
            let switched = segments.switch(false);
            let reset = copied && segments.copied().is_some();
            (switched, reset)
        });
        let Some((Some(switched_to), reset_now)) = switched_result.filter(|(s, _)| *s == Some(to))
        else {
            return Err(LimboError::InternalError(format!(
                "the log's switch to {to:?} found {switched_result:?}: only the writer switches"
            )));
        };
        let _ = switched_to;
        self.second_current
            .store(to == SegmentId::Second, Ordering::Release);
        let min_live = if reset_now {
            new_gen
        } else {
            header.checkpoint_seq
        };
        self.purge_generations_before(min_live);
        Ok(Some(to))
    }
}

impl fmt::Debug for SharedLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedLog")
            .field("segments", &self.segments.load())
            .field("current", &**self.current())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OverflowFallbackCoverage {
    checkpoint_seq: u32,
    salt_1: u32,
    salt_2: u32,
    max_frame: u64,
    valid: bool,
}

impl OverflowFallbackCoverage {
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn record(&mut self, checkpoint_seq: u32, salt_1: u32, salt_2: u32, max_frame: u64) {
        if max_frame == 0 {
            self.clear();
            return;
        }
        self.checkpoint_seq = checkpoint_seq;
        self.salt_1 = salt_1;
        self.salt_2 = salt_2;
        self.max_frame = max_frame;
        self.valid = true;
    }

    #[cfg(host_shared_wal)]
    pub(crate) fn record_snapshot(
        &mut self,
        snapshot: SharedWalCoordinationHeader,
        max_frame: u64,
    ) {
        self.record(
            snapshot.checkpoint_seq,
            snapshot.salt_1,
            snapshot.salt_2,
            max_frame,
        );
    }

    #[cfg(host_shared_wal)]
    pub(crate) fn same_generation(&self, snapshot: SharedWalCoordinationHeader) -> bool {
        self.valid
            && self.checkpoint_seq == snapshot.checkpoint_seq
            && self.salt_1 == snapshot.salt_1
            && self.salt_2 == snapshot.salt_2
    }

    #[cfg(host_shared_wal)]
    pub(crate) fn covers(&self, snapshot: SharedWalCoordinationHeader, max_frame: u64) -> bool {
        self.same_generation(snapshot) && self.max_frame >= max_frame
    }
}

impl fmt::Debug for WalFileShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WalFileShared")
            .field("enabled", &self.metadata.enabled.load(Ordering::Relaxed))
            .field("wal_header", &self.metadata.wal_header)
            .field("min_frame", &self.metadata.min_frame)
            .field("max_frame", &self.metadata.max_frame)
            .field("nbackfills", &self.metadata.nbackfills)
            .field("frame_cache", &self.runtime.frame_cache)
            .field("last_checksum", &self.metadata.last_checksum)
            // Excluding `file`, `read_locks`, and `write_lock`
            .finish()
    }
}

#[derive(Debug)]
enum VacuumLockGuard {
    Read { ptr: Arc<SharedLog> },
    Write { ptr: Arc<SharedLog> },
}

impl VacuumLockGuard {
    fn try_read(ptr: Arc<SharedLog>) -> Option<Self> {
        if ptr.vacuum_lock.read() {
            Some(Self::Read { ptr })
        } else {
            None
        }
    }

    fn try_write(ptr: Arc<SharedLog>) -> Option<Self> {
        if ptr.vacuum_lock.write() {
            Some(Self::Write { ptr })
        } else {
            None
        }
    }

    const fn is_read(&self) -> bool {
        matches!(self, Self::Read { .. })
    }

    const fn is_write(&self) -> bool {
        matches!(self, Self::Write { .. })
    }
}

impl Drop for VacuumLockGuard {
    fn drop(&mut self) {
        match self {
            Self::Read { ptr } | Self::Write { ptr } => {
                ptr.vacuum_lock.unlock();
                ptr.released.notify();
            }
        }
    }
}

#[derive(Clone, Debug)]
/// To manage and ensure that no locks are leaked during checkpointing in
/// the case of errors. It is held by the WalFile while checkpoint is ongoing
/// then transferred to the CheckpointResult if necessary.
struct CheckpointLocks {
    coordination: Arc<dyn WalCoordination>,
    kind: CoordinationCheckpointGuardKind,
    /// The segment whose read mark 0 is held: its checkpoint pass's (decision 45).
    segment: SegmentId,
}

/// CheckpointLockSource says whether the checkpoint state machine should acquire checkpoint_lock
/// itself or consume checkpoint_lock already held by the caller.
/// Most of the time, the default `Acquire` is used, except for VACUUM.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum CheckpointLockSource {
    #[default]
    Acquire,
    HeldByCaller,
}

/// Database checkpointers takes the following locks, in order:
/// The exclusive CHECKPOINTER lock.
/// The exclusive WRITER lock (FULL, RESTART and TRUNCATE only).
/// Exclusive lock on read-mark slots 1-N. These are immediately released after being taken.
/// Exclusive lock on read-mark 0.
/// Exclusive lock on read-mark slots 1-N again. These are immediately released after being taken (RESTART and TRUNCATE only).
/// All of the above use blocking locks.
impl CheckpointLocks {
    fn new(
        coordination: Arc<dyn WalCoordination>,
        mode: CheckpointMode,
        segment: SegmentId,
    ) -> Result<Self> {
        let kind = coordination.acquire_checkpoint_guard(mode, segment)?;
        Ok(Self {
            coordination,
            kind,
            segment,
        })
    }

    /// Whether these locks keep every writer out.
    const fn holds_writer(&self) -> bool {
        match self.kind {
            CoordinationCheckpointGuardKind::Writer
            | CoordinationCheckpointGuardKind::WriterBesideFileReads => true,
            CoordinationCheckpointGuardKind::Read0 => false,
        }
    }

    /// The read mark 0, where it is held, moved to `to`, the segment the checkpoint goes on in, the
    /// other locks kept: no writer and no other checkpoint comes between.
    fn move_to(&mut self, to: SegmentId) -> Result<()> {
        let holds_mark = self.kind != CoordinationCheckpointGuardKind::WriterBesideFileReads;
        if holds_mark && self.segment != to {
            self.coordination.move_checkpoint_guard(self.segment, to)?;
            self.segment = to;
        }
        Ok(())
    }

    /// Build checkpoint ownership from a checkpoint_lock that VACUUM already
    /// holds. This consumes that raw lock ownership: on success the
    /// returned guard owns checkpoint/read0/write as appropriate, and on error
    /// the coordination backend releases the held checkpoint lock before
    /// returning.
    fn from_held_vacuum_checkpoint_lock(
        coordination: Arc<dyn WalCoordination>,
        segment: SegmentId,
    ) -> Result<Self> {
        let kind = coordination.acquire_vacuum_checkpoint_guard_from_held_lock(segment)?;
        Ok(Self {
            coordination,
            kind,
            segment,
        })
    }
}

impl Drop for CheckpointLocks {
    fn drop(&mut self) {
        self.coordination
            .release_checkpoint_guard(self.kind, self.segment);
    }
}

/// Result of try_begin_read_tx - either success or a retriable condition.
/// What of the database changed since a connection's last read transaction (`Wal::begin_read_tx`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadChange {
    /// Nothing any page reads as.
    Unchanged,
    /// These pages, each written by a frame committed since: the connection forgets them alone.
    Pages(Vec<u64>),
    /// More than the log can say, or more pages than are worth forgetting one by one: the
    /// connection forgets every page it cached.
    Everything,
}

enum TryBeginReadResult {
    /// Successfully started read transaction, returns what changed since the last one
    Ok(ReadChange),
    /// Transient condition, caller should retry immediately (like SQLite's WAL_RETRY)
    Retry,
    /// Non-retriable failure while preparing the local WAL view.
    Err(LimboError),
    /// We could get a lock / source snapshot for readers because WAL is exclusively held by
    /// other transaction.
    /// This usually happens during VACUUM when it holds the vacuum lock exclusively.
    /// Retrying will not help until VACUUM releases; caller should surface Busy
    /// to the client rather than spin.
    Busy,
}

fn pack_checksum(checksum: (u32, u32)) -> u64 {
    ((checksum.0 as u64) << 32) | checksum.1 as u64
}

impl WalFile {
    /// Amphora: a frame of `page` with its checksum left at zero, for a spill writing it back over
    /// a frame of its own transaction. The commit computes the checksum of every frame from the
    /// first one written over (`Wal::rechain`), so one computed here would be thrown away, and a
    /// transaction that spills heavily writes its pages over again many times (Amphora's
    /// `docs/design/store.md`, decision 30).
    fn prepare_unchained_frame(
        buffer_pool: &Arc<BufferPool>,
        wal_header: &WalHeader,
        page_number: u32,
        page: &[u8],
        page_transform: &PageTransform,
    ) -> Result<Arc<Buffer>> {
        let frame = prepare_wal_frame_header(buffer_pool, wal_header, page_number, 0);
        let bytes = frame.as_mut_slice();
        let short = || LimboError::InternalError("a log frame shorter than its header".into());
        bytes
            .get_mut(16..WAL_FRAME_HEADER_SIZE)
            .ok_or_else(short)?
            .fill(0);
        let body = bytes.get_mut(WAL_FRAME_HEADER_SIZE..).ok_or_else(short)?;
        Self::transform_page(page_transform, page_number, page, body)?;
        Ok(frame)
    }

    fn prepare_transformed_frame(
        buffer_pool: &Arc<BufferPool>,
        wal_header: &WalHeader,
        previous_checksums: (u32, u32),
        page_number: u32,
        db_size: u32,
        page: &[u8],
        page_transform: &PageTransform,
    ) -> Result<((u32, u32), Arc<Buffer>)> {
        turso_assert!(
            page_number > 0,
            "WAL page number must be one-based",
            { "page_number": page_number }
        );
        let page_size = wal_header.page_size as usize;
        turso_assert!(
            PageSize::new(wal_header.page_size).is_some(),
            "WAL header must contain a valid page size",
            { "page_size": wal_header.page_size }
        );
        turso_assert!(
            page.len() == page_size,
            "WAL input page size must match the WAL header",
            { "input_len": page.len(), "page_size": page_size }
        );

        let frame = prepare_wal_frame_header(buffer_pool, wal_header, page_number, db_size);
        turso_assert!(
            frame.len() == WAL_FRAME_HEADER_SIZE + page_size,
            "WAL frame buffer size must match its header and page body",
            {
                "frame_len": frame.len(),
                "expected_len": WAL_FRAME_HEADER_SIZE + page_size
            }
        );
        let frame_body = &mut frame.as_mut_slice()[WAL_FRAME_HEADER_SIZE..];
        turso_assert!(
            frame_body.len() == page.len(),
            "WAL frame body size must match the input page",
            { "frame_body_len": frame_body.len(), "input_len": page.len() }
        );

        Self::transform_page(page_transform, page_number, page, frame_body)?;

        let checksum =
            recompute_wal_frame_checksum(frame.as_mut_slice(), wal_header, previous_checksums);
        Ok((checksum, frame))
    }

    /// `page` as the log holds it, into `out` (a page long): encoded by the codec, or stamped
    /// with its checksum.
    fn transform_page(
        page_transform: &PageTransform,
        page_number: u32,
        page: &[u8],
        out: &mut [u8],
    ) -> Result<()> {
        if out.len() != page.len() {
            return Err(LimboError::InternalError(format!(
                "a log page body of {} bytes for a page of {}",
                out.len(),
                page.len()
            )));
        }
        match page_transform {
            PageTransform::Codec(codec) => codec.encode_page(
                PageCodecContext::new(page_number, PageLocation::Wal),
                page,
                out,
            )?,
            PageTransform::Checksum(checksum) => {
                out.copy_from_slice(page);
                let id = usize::try_from(page_number).map_err(|_| LimboError::IntegerOverflow)?;
                checksum.add_checksum_to_page(out, id)?;
            }
            PageTransform::None => out.copy_from_slice(page),
        }
        Ok(())
    }

    /// Amphora: the format of the log's generation of `header` (`packed::LogFormat`): one page a
    /// frame where the header names none of Amphora's (SQLite's own, or one not yet written).
    fn format(header: &WalHeader) -> LogFormat {
        LogFormat::of(header.file_format).unwrap_or(LogFormat::Pages)
    }

    /// Amphora: whether `frame` of the log's generation of `header` is a record's first slot: every
    /// frame of a packed generation, the frames the record registry holds of a mixed one, no frame
    /// of one a page a frame (decision 37).
    fn holds_record(&self, header: &WalHeader, frame: u64) -> bool {
        self.holds_segment_record(self.coordination.current_segment(), header, frame)
    }

    /// [`Self::holds_record`] for a frame of `segment`, whose header is `header` (decision 45).
    fn holds_segment_record(&self, segment: SegmentId, header: &WalHeader, frame: u64) -> bool {
        match Self::format(header) {
            LogFormat::Pages => false,
            LogFormat::Packed => true,
            LogFormat::Mixed => self
                .segment_records(segment)
                .read()
                .slots_of(frame)
                .is_some(),
        }
    }

    /// `segment`'s record registry, the segment's lock not held past the clone.
    fn segment_records(&self, segment: SegmentId) -> Arc<RwLock<Records>> {
        let log = self.coordination.shared_wal_state();
        let shared = log.segment(segment).read();
        shared.runtime.records.clone()
    }

    /// Amphora: refuses what reads or writes `frame` as a page frame where it is a record's slot:
    /// every frame of a packed generation, and of a mixed one the slots of its records (its page
    /// frames, a spill's or a raw write's, are read and written as ever; decision 37).
    fn refuse_record_slot(&self, what: &str, frame: u64) -> Result<()> {
        let in_record = match Self::format(&self.coordination.wal_header()) {
            LogFormat::Pages => false,
            LogFormat::Packed => true,
            LogFormat::Mixed => self
                .with_shared(|shared| shared.runtime.records.clone())
                .read()
                .covering(frame)
                .is_some(),
        };
        if in_record {
            return Err(LimboError::InvalidArgument(format!(
                "{what} reads or writes frame {frame} as a page, and it is a record's slot"
            )));
        }
        Ok(())
    }

    /// Amphora: refuses what reads or writes the log a page a frame when its generation holds
    /// records.
    fn refuse_records(&self, what: &str) -> Result<()> {
        if Self::format(&self.coordination.wal_header()).holds_records() {
            return Err(LimboError::InvalidArgument(format!(
                "{what} reads or writes the log a page a frame, and this log holds records"
            )));
        }
        Ok(())
    }

    /// Amphora: `pages` as packed records for `prepare_frames` and `append_frames_vectored`: each
    /// page's entry (a delta where its base is its latest version in this generation of the log,
    /// else its image), cut into records of up to `packed::RECORD_BYTES`, each laid in the slots
    /// it takes from frame `first`, the slots' checksums chained from `checksum`; the last slot
    /// carries `db_size` (0 when no commit ends here). A generation that writes pages new to a
    /// chain as page frames (`packed::images_as_frames`) is laid out by `lay_out`.
    fn prepare_records(
        &self,
        pages: &[PageRef],
        header: &WalHeader,
        mut checksum: (u32, u32),
        first: u64,
        db_size: u32,
        epoch: u32,
    ) -> Result<PreparedFrames> {
        if packed::images_as_frames(header.file_format) {
            return self.lay_out(pages, header, (first, checksum), db_size, epoch);
        }
        let page_size =
            usize::try_from(header.page_size).map_err(|_| LimboError::IntegerOverflow)?;
        let page_transform = self.io_ctx.read().page_transform().clone();
        // A delta compares the page's buffer with what the log holds, which differ in the page's
        // checksum at most; a codec's output can't be compared.
        let tail = match &page_transform {
            PageTransform::None => Some(0),
            PageTransform::Checksum(_) => Some(usize::from(CHECKSUM_REQUIRED_RESERVED_BYTES)),
            PageTransform::Codec(_) => None,
        };
        let against = Against {
            generation: header.checkpoint_seq,
            upto: self.max_frame.load(Ordering::Acquire),
            most: page_size,
            deepest: packed::most_deltas(header.file_format),
        };
        let len = pages
            .len()
            .checked_mul(page_size)
            .ok_or(LimboError::IntegerOverflow)?;
        let mut images = vec![0u8; len];
        let mut numbers = Vec::with_capacity(pages.len());
        let mut logging = Vec::with_capacity(pages.len());
        let mut scratch = Vec::new();
        for (page, image) in pages.iter().zip(images.chunks_exact_mut(page_size)) {
            let number = u32::try_from(page.get().id()).map_err(|_| LimboError::IntegerOverflow)?;
            Self::transform_page(&page_transform, number, page.get_contents().as_ptr(), image)?;
            numbers.push(number);
            // The base is used up whatever is written, and the buffer holds no version of the log
            // until this one is published.
            let base = page.take_log_base();
            let logged = page.logged();
            page.clear_logged();
            let how = match (tail, base.as_deref(), logged) {
                (Some(tail), Some(base), _) => self.delta(
                    number,
                    base.version,
                    &base.image,
                    image,
                    tail,
                    &against,
                    &mut scratch,
                ),
                // Spilled and unchanged since: the buffer is its base.
                (Some(tail), None, Some(version)) => {
                    let buffer = page.get_contents().as_ptr();
                    self.delta(number, version, buffer, image, tail, &against, &mut scratch)
                }
                _ => Logging::New,
            };
            logging.push(how);
        }
        let entries: Vec<(u32, packed::Body<'_>)> = numbers
            .iter()
            .zip(images.chunks_exact(page_size))
            .zip(&logging)
            .map(|((number, image), how)| {
                let body = match how {
                    Logging::Delta(depth, _, runs) => packed::Body::Delta {
                        depth: *depth,
                        runs,
                    },
                    Logging::Ends | Logging::New => packed::Body::Image(image),
                };
                (*number, body)
            })
            .collect();
        // Records end where the next entry would take one past its bound.
        let mut cuts = Vec::new();
        let (mut from, mut size) = (0usize, 0usize);
        for (index, (_, body)) in entries.iter().enumerate() {
            let take = body.raw_len();
            if index > from && size.saturating_add(take) > packed::RECORD_BYTES {
                cuts.push(from..index);
                (from, size) = (index, 0);
            }
            size = size.saturating_add(take);
        }
        cuts.push(from..entries.len());
        let count = cuts.len();
        let mut bufs = Vec::new();
        let mut metadata = Vec::with_capacity(pages.len());
        let mut depths = Vec::with_capacity(pages.len());
        let mut records = Vec::with_capacity(count);
        let mut decoded = Vec::with_capacity(count);
        let mut next = first;
        let chains: Vec<u32> = logging
            .iter()
            .map(|how| match how {
                Logging::Delta(_, chain, _) => *chain,
                Logging::Ends | Logging::New => 0,
            })
            .collect();
        for (index, cut) in cuts.into_iter().enumerate() {
            let held = entries
                .get(cut.clone())
                .ok_or_else(|| LimboError::InternalError("a record past its entries".into()))?;
            // A mixed generation stores a record of images alone as it is: its pages are new to
            // the generation (a big transaction's, mostly), and compressing them costs the commit
            // more than writing them (decision 37). Packed records are compressed as ever.
            let compress = Self::format(header) != LogFormat::Mixed
                || held
                    .iter()
                    .any(|(_, body)| matches!(body, packed::Body::Delta { .. }));
            let (payload, record) = packed::encode(held, page_size, compress)?;
            let slots = packed::slots(payload.len(), page_size)?;
            // A packed generation's first slot carries the count, a mixed one's marks it apart
            // from page numbers (decision 37).
            let head_field = Self::format(header).head_field(slots)?;
            let ends = index.checked_add(1) == Some(count);
            for slot in 0..slots {
                let field = if slot == 0 {
                    head_field
                } else {
                    packed::CONTINUATION
                };
                let last = slot.checked_add(1) == Some(slots);
                let frame_db_size = if ends && last { db_size } else { 0 };
                let frame =
                    prepare_wal_frame_header(&self.buffer_pool, header, field, frame_db_size);
                let body = frame
                    .as_mut_slice()
                    .get_mut(WAL_FRAME_HEADER_SIZE..)
                    .ok_or_else(|| {
                        LimboError::InternalError("a log frame shorter than its header".into())
                    })?;
                let at = usize::try_from(slot).map_err(|_| LimboError::IntegerOverflow)?;
                packed::fill_slot(&payload, at, body)?;
                checksum = recompute_wal_frame_checksum(frame.as_mut_slice(), header, checksum);
                bufs.push(frame);
            }
            let held_chains = chains
                .get(cut.clone())
                .ok_or_else(|| LimboError::InternalError("a record past its pages".into()))?;
            let held_pages = pages
                .get(cut)
                .ok_or_else(|| LimboError::InternalError("a record past its pages".into()))?;
            for ((page, (_, body)), chain) in held_pages.iter().zip(held).zip(held_chains) {
                metadata.push((page.clone(), next, checksum));
                depths.push((body.depth(), *chain));
            }
            records.push((next, slots));
            decoded.push(Arc::new(record));
            next = next
                .checked_add(u64::from(slots))
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let final_max_frame = next.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
        Ok(PreparedFrames {
            offset: self.frame_offset(first),
            bufs,
            metadata,
            final_checksum: checksum,
            final_max_frame,
            epoch,
            records,
            depths,
            decoded,
            generation: against.generation,
        })
    }

    /// Amphora: how a commit logs `version` of a page (`base`, its bytes as the page's buffer held
    /// them) now that it is `image` (as the log will hold it): the delta that turns one into the
    /// other while `version` is of this generation of the log and the page's latest in it
    /// (`chains_from`), within the chain's bounds (`extend`, decision 17); its image ending the
    /// chain where the delta would pass them; else its image, the page new to the log's chains.
    #[allow(clippy::too_many_arguments)]
    fn delta(
        &self,
        page: u32,
        version: Logged,
        base: &[u8],
        image: &[u8],
        tail: usize,
        against: &Against,
        scratch: &mut Vec<u8>,
    ) -> Logging {
        if !self.chains_from(page, version, against) {
            return Logging::New;
        }
        Self::extend(version, base, image, tail, against, scratch)
    }

    /// Amphora: whether a commit can chain from `version` of `page`: it is of this generation of
    /// the log and the page's latest frame in it (decision 17).
    fn chains_from(&self, page: u32, version: Logged, against: &Against) -> bool {
        version.generation == against.generation
            && self
                .coordination
                .latest_frame(u64::from(page), against.upto)
                == Some(version.frame)
    }

    /// Amphora: the entry of a page whose `version` the commit chains from (`base`, its bytes as
    /// the page's buffer held them) now that it is `image`: the delta between them, with its depth
    /// and its chain's delta bytes, while the chain's deltas, this one included, take less than the
    /// page (`against.most`, decision 17); else its image, ending the chain. Past that the image
    /// costs the log less than the deltas a read would apply; within it a read applies less than a
    /// page of deltas to the image, so it decodes under twice an image's bytes. The generation's
    /// format bounds the depth besides (`against.deepest`, `packed::most_deltas`: 8 in a generation
    /// begun before 2026-11-11, which older binaries read, else the depth field's width).
    fn extend(
        version: Logged,
        base: &[u8],
        image: &[u8],
        tail: usize,
        against: &Against,
        scratch: &mut Vec<u8>,
    ) -> Logging {
        if version.depth >= against.deepest {
            return Logging::Ends;
        }
        // What the chain's deltas so far leave of the page: a chain past it holds no more.
        let Some(left) = usize::try_from(version.chain)
            .ok()
            .and_then(|chain| against.most.checked_sub(chain))
        else {
            return Logging::Ends;
        };
        // The runs found in the commit's buffer (`scratch`), kept at their own length.
        if packed::diff_into(base, image, tail, left, scratch).is_none() {
            return Logging::Ends;
        }
        let runs = scratch.as_slice().to_vec();
        let chain = u32::try_from(runs.len())
            .ok()
            .and_then(|bytes| bytes.checked_add(version.chain));
        match (version.depth.checked_add(1), chain) {
            (Some(depth), Some(chain)) => Logging::Delta(depth, chain, runs),
            _ => Logging::Ends,
        }
    }

    /// Amphora: `pages` laid out from `at`'s frame as decision 39 has it, the checksums chained
    /// from `at`'s checksum: a page new to the log's chains (`Logging::New`) transformed straight
    /// into its page frame, as page-a-frame writes it; the entries of chains (a delta, or the image
    /// that ends a chain) packed into records of one slot (`packed::one_slot_records`), an image
    /// too large for a slot a page frame too. Page frames come first, in the commit's order, then
    /// the records; the last frame carries `db_size` (0 when no commit ends here).
    fn lay_out(
        &self,
        pages: &[PageRef],
        header: &WalHeader,
        at: (u64, (u32, u32)),
        db_size: u32,
        epoch: u32,
    ) -> Result<PreparedFrames> {
        let (first, mut checksum) = at;
        let page_size =
            usize::try_from(header.page_size).map_err(|_| LimboError::IntegerOverflow)?;
        let page_transform = self.io_ctx.read().page_transform().clone();
        // As `prepare_records`: a codec's output can't be compared, so under one no page chains.
        let tail = match &page_transform {
            PageTransform::None => Some(0),
            PageTransform::Checksum(_) => Some(usize::from(CHECKSUM_REQUIRED_RESERVED_BYTES)),
            PageTransform::Codec(_) => None,
        };
        let against = Against {
            generation: header.checkpoint_seq,
            upto: self.max_frame.load(Ordering::Acquire),
            most: page_size,
            deepest: packed::most_deltas(header.file_format),
        };
        let past = || LimboError::InternalError("an entry past the commit's pages".into());
        let unframed = || LimboError::InternalError("a log frame unlike its page's size".into());
        // A page frame's page field tells it from a record's first slot (decision 37).
        let frame_of = |number: u32| -> Result<Arc<Buffer>> {
            if number >= packed::RECORD_HEAD {
                return Err(LimboError::InvalidArgument(format!(
                    "page {number} is past the pages a mixed log can hold"
                )));
            }
            #[cfg(test)]
            self.layout_wal_frame_allocs.fetch_add(1, Ordering::Relaxed);
            Ok(prepare_wal_frame_header(
                &self.buffer_pool,
                header,
                number,
                0,
            ))
        };
        // Delta entries diff directly against the page buffer (or a single reusable transform
        // scratch buffer when a page transform is active) and allocate no 4,120 B WAL frame;
        // only full-image entries (`Logging::Ends | Logging::New`) allocate a pool frame.
        let mut framed: Vec<(usize, Arc<Buffer>)> = Vec::with_capacity(pages.len());
        let mut chained: Vec<(usize, u32, Logging, Option<Arc<Buffer>>)> = Vec::new();
        let mut scratch = Vec::new();
        let mut transform_scratch = Vec::new();
        for (index, page) in pages.iter().enumerate() {
            let number = u32::try_from(page.get().id()).map_err(|_| LimboError::IntegerOverflow)?;
            if number >= packed::RECORD_HEAD {
                return Err(LimboError::InvalidArgument(format!(
                    "page {number} is past the pages a mixed log can hold"
                )));
            }
            // The base is used up whatever is written, and the buffer holds no version of the log
            // until this one is published.
            let base = page.take_log_base();
            let logged = page.logged();
            page.clear_logged();
            let chain = match (tail, base.as_deref(), logged) {
                (Some(tail), Some(base), _) => Some((tail, base.version)),
                // Spilled and unchanged since: the buffer is its base.
                (Some(tail), None, Some(version)) => Some((tail, version)),
                _ => None,
            }
            .filter(|&(_, version)| self.chains_from(number, version, &against));
            let Some((tail, version)) = chain else {
                let frame = frame_of(number)?;
                let body = frame
                    .as_mut_slice()
                    .get_mut(WAL_FRAME_HEADER_SIZE..)
                    .ok_or_else(unframed)?;
                Self::transform_page(&page_transform, number, page.get_contents().as_ptr(), body)?;
                framed.push((index, frame));
                continue;
            };
            let raw_page: &[u8] = page.get_contents().as_ptr();
            if raw_page.len() != page_size {
                return Err(LimboError::InternalError(format!(
                    "a log page body of {page_size} bytes for a page of {}",
                    raw_page.len()
                )));
            }
            let image_slice: &[u8] = if matches!(page_transform, PageTransform::None) {
                raw_page
            } else {
                if transform_scratch.len() != page_size {
                    transform_scratch.resize(page_size, 0);
                }
                Self::transform_page(&page_transform, number, raw_page, &mut transform_scratch)?;
                transform_scratch.as_slice()
            };
            let how = match base.as_deref() {
                Some(base) => Self::extend(
                    version,
                    &base.image,
                    image_slice,
                    tail,
                    &against,
                    &mut scratch,
                ),
                None => Self::extend(version, raw_page, image_slice, tail, &against, &mut scratch),
            };
            let frame = match &how {
                Logging::Delta(..) => None,
                Logging::Ends | Logging::New => {
                    let frame = frame_of(number)?;
                    let body = frame
                        .as_mut_slice()
                        .get_mut(WAL_FRAME_HEADER_SIZE..)
                        .filter(|body| body.len() == page_size)
                        .ok_or_else(unframed)?;
                    body.copy_from_slice(image_slice);
                    Some(frame)
                }
            };
            chained.push((index, number, how, frame));
        }
        // The entries borrow their frames' images only while they are packed: the frames are
        // written to (their checksums) after.
        let packing = {
            let chain = chained
                .iter()
                .map(|(_, number, how, frame)| {
                    let body = match how {
                        Logging::Delta(depth, _, runs) => packed::Body::Delta {
                            depth: *depth,
                            runs,
                        },
                        Logging::Ends | Logging::New => packed::Body::Image(
                            frame
                                .as_ref()
                                .ok_or_else(unframed)?
                                .as_slice()
                                .get(WAL_FRAME_HEADER_SIZE..)
                                .ok_or_else(unframed)?,
                        ),
                    };
                    Ok((*number, body))
                })
                .collect::<Result<Vec<_>>>()?;
            packed::one_slot_records(&chain, page_size)?
        };
        for &at in &packing.frames {
            let (index, _, how, frame) = chained.get(at).ok_or_else(past)?;
            if matches!(how, Logging::Delta(..)) {
                return Err(LimboError::InternalError(
                    "a delta laid out as a page frame".into(),
                ));
            }
            let frame = frame.as_ref().ok_or_else(unframed)?;
            framed.push((*index, frame.clone()));
        }
        framed.sort_unstable_by_key(|&(index, _)| index);
        let mut bufs = Vec::with_capacity(pages.len());
        let mut metadata = Vec::with_capacity(pages.len());
        let mut depths = Vec::with_capacity(pages.len());
        let mut records = Vec::with_capacity(packing.records.len());
        let mut decoded = Vec::with_capacity(packing.records.len());
        let mut next = first;
        let count = packing.records.len();
        let frames = framed.len();
        for (at, (index, frame)) in framed.into_iter().enumerate() {
            if count == 0 && at.checked_add(1) == Some(frames) {
                frame
                    .as_mut_slice()
                    .get_mut(4..8)
                    .ok_or_else(unframed)?
                    .copy_from_slice(&db_size.to_be_bytes());
            }
            checksum = recompute_wal_frame_checksum(frame.as_mut_slice(), header, checksum);
            bufs.push(frame);
            metadata.push((pages.get(index).ok_or_else(past)?.clone(), next, checksum));
            // A page frame is an image: no deltas since it.
            depths.push((0, 0));
            next = next.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        }
        for (at, (held, payload, record)) in packing.records.into_iter().enumerate() {
            let slots = packed::slots(payload.len(), page_size)?;
            let head_field = LogFormat::Mixed.head_field(slots)?;
            let ends = at.checked_add(1) == Some(count);
            for slot in 0..slots {
                let field = if slot == 0 {
                    head_field
                } else {
                    packed::CONTINUATION
                };
                let last = slot.checked_add(1) == Some(slots);
                let frame_db_size = if ends && last { db_size } else { 0 };
                #[cfg(test)]
                self.layout_wal_frame_allocs.fetch_add(1, Ordering::Relaxed);
                let frame =
                    prepare_wal_frame_header(&self.buffer_pool, header, field, frame_db_size);
                let body = frame
                    .as_mut_slice()
                    .get_mut(WAL_FRAME_HEADER_SIZE..)
                    .ok_or_else(|| {
                        LimboError::InternalError("a log frame shorter than its header".into())
                    })?;
                let slot = usize::try_from(slot).map_err(|_| LimboError::IntegerOverflow)?;
                packed::fill_slot(&payload, slot, body)?;
                checksum = recompute_wal_frame_checksum(frame.as_mut_slice(), header, checksum);
                bufs.push(frame);
            }
            for &k in &held {
                let (index, _, how, _) = chained.get(k).ok_or_else(past)?;
                metadata.push((pages.get(*index).ok_or_else(past)?.clone(), next, checksum));
                depths.push(match how {
                    Logging::Delta(depth, bytes, _) => (*depth, *bytes),
                    Logging::Ends | Logging::New => (0, 0),
                });
            }
            records.push((next, slots));
            decoded.push(Arc::new(record));
            next = next
                .checked_add(u64::from(slots))
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let final_max_frame = next.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
        Ok(PreparedFrames {
            offset: self.frame_offset(first),
            bufs,
            metadata,
            final_checksum: checksum,
            final_max_frame,
            epoch,
            records,
            depths,
            decoded,
            generation: header.checkpoint_seq,
        })
    }

    /// Amphora: reads `readers`' pages as of the packed record at `head`, each a page the record
    /// holds and what to give its image (as the log holds it) to: each page rebuilt from its
    /// chain (its entry there, back through its deltas to its last image, a record's entry or, in
    /// a generation of decision 39, a page frame), every frame of it read once, records kept
    /// decoded. Every reader is given its page, or an error: a read's, or a record's when one
    /// doesn't decode or a chain doesn't hold. What it returns finishes once all have been.
    fn begin_read_record(
        &self,
        segment: SegmentId,
        head: u64,
        readers: Vec<(u32, Box<ReadComplete>)>,
        header: &WalHeader,
        buffer_pool: &Arc<BufferPool>,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Completion> {
        let page_size =
            usize::try_from(header.page_size).map_err(|_| LimboError::IntegerOverflow)?;
        let page_len = i32::try_from(page_size).map_err(|_| LimboError::IntegerOverflow)?;
        let frame_len = WAL_FRAME_HEADER_SIZE
            .checked_add(page_size)
            .ok_or(LimboError::IntegerOverflow)?;
        let most = usize::from(packed::MOST_DELTAS).saturating_add(1);
        let readers = readers
            .into_iter()
            .map(|(page, complete)| {
                // A chain is the last of the page's frames up to `head`.
                let mut frames =
                    self.coordination
                        .page_frames(segment, u64::from(page), head, most);
                if frames.last() != Some(&head) {
                    frames = vec![head];
                }
                PageReader {
                    page,
                    frames,
                    complete,
                    image: Arc::new(buffer_pool.get_page()),
                }
            })
            .collect();
        let read = Arc::new(RecordRead {
            head,
            generation: header.checkpoint_seq,
            frames_begin_chains: packed::images_as_frames(header.file_format),
            page_size,
            page_len,
            frame_len,
            file: self.coordination.segment_file(segment)?,
            records: self.segment_records(segment),
            asked: Asked::now(&self.hold),
            readers,
            state: SpinLock::new(ReadState::default()),
            done: SpinLock::new(None),
        });
        let job = read.clone();
        // Finished by hand once the records are in: a read like any other to those who wait on it
        // (a statement's reset drains it).
        let done = Completion::new_read(Arc::new(Buffer::new_temporary(0)), move |res| {
            job.deliver(res)
        });
        *read.done.lock() = Some(done.clone());
        if let Some(group) = group {
            group.add(&done);
        }
        read.drive();
        Ok(done)
    }

    /// Amphora: publishes a packed or mixed batch: its page frames (decision 39's images new to a
    /// chain, laid before its records), then its records, kept decoded.
    fn cache_records(&self, batch: &PreparedFrames) {
        let first_record = batch.records.first().map(|&(head, _)| head);
        for (page, frame, _) in &batch.metadata {
            if first_record.is_some_and(|head| *frame < head) {
                self.coordination
                    .cache_frame(page.get().id() as u64, *frame);
            }
        }
        let records = self.with_shared(|shared| shared.runtime.records.clone());
        Self::publish_records(
            self.coordination.as_ref(),
            &records,
            batch.generation,
            &batch.records,
            &batch.decoded,
            &batch.metadata,
            self.page_size() as usize,
        );
    }

    /// Amphora: publishes `records`, each with the pages of `metadata` that map to its first slot,
    /// then keeps them decoded (`decoded`, as `records`; pages of `page_size`). The pages are found
    /// in one pass over `metadata` ordered by frame, not a pass for each record: a commit of decision
    /// 39 has a record for every slot of its chains' entries (Decision (lane wal-read)).
    fn publish_records(
        coordination: &dyn WalCoordination,
        registry: &RwLock<Records>,
        generation: u32,
        records: &[(u64, u32)],
        decoded: &[Arc<Record>],
        metadata: &[(PageRef, u64, (u32, u32))],
        page_size: usize,
    ) {
        // Stable, so a record's pages keep the commit's order.
        let mut by_frame: Vec<(u64, u64)> = metadata
            .iter()
            .map(|(page, frame, _)| (*frame, page.get().id() as u64))
            .collect();
        by_frame.sort_by_key(|&(frame, _)| frame);
        for (&(head, slots), record) in records.iter().zip(decoded) {
            let from = by_frame.partition_point(|&(frame, _)| frame < head);
            let to = by_frame.partition_point(|&(frame, _)| frame <= head);
            let mut pages = by_frame
                .get(from..to)
                .unwrap_or_default()
                .iter()
                .map(|&(_, page)| page);
            coordination.cache_record(head, slots, &mut pages);
            registry
                .write()
                .keep(generation, head, record.clone(), page_size);
        }
    }

    /// Amphora: `append_frames_vectored` for a packed generation: `pages` as records after the
    /// connection's last frame, published (their pages' WAL tags and logged versions, their
    /// slots, then their pages) once their write has succeeded.
    fn append_records(
        &self,
        pages: &[PageRef],
        header: &WalHeader,
        epoch: u32,
    ) -> Result<Completion> {
        let first = self
            .max_frame
            .load(Ordering::Acquire)
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let checksum = if first == 1 {
            (header.checksum_1, header.checksum_2)
        } else {
            self.last_checksum()
        };
        let prepared = self.prepare_records(pages, header, checksum, first, 0, epoch)?;
        let total = prepared
            .bufs
            .iter()
            .try_fold(0usize, |sum, buf| sum.checked_add(buf.len()))
            .ok_or(LimboError::IntegerOverflow)?;
        let records = prepared.records.clone();
        let decoded = prepared.decoded.clone();
        let metadata = prepared.metadata.clone();
        let depths = prepared.depths.clone();
        let generation = prepared.generation;
        let page_size =
            usize::try_from(header.page_size).map_err(|_| LimboError::IntegerOverflow)?;
        let coordination = self.coordination.clone();
        let registry = self.with_shared(|shared| shared.runtime.records.clone());
        let c = Completion::new_write(move |res| {
            let Ok(written) = res else {
                return;
            };
            if usize::try_from(written).ok() != Some(total) {
                // The backends finish a write or fail it. Unpublished, the pages keep no WAL tag,
                // so they stay dirty in the cache (`Pager::spill_append_frames_to_wal`).
                mark_unlikely();
                tracing::error!("packed log: a spill wrote {written} of {total} bytes");
                return;
            }
            for ((page, frame, _), &(depth, chain)) in metadata.iter().zip(&depths) {
                // A page changed while its write was under way holds what it wrote no longer.
                let kept = !page.changed_since_write_began();
                page.set_wal_tag(*frame, epoch);
                if kept {
                    page.set_logged(Logged {
                        frame: *frame,
                        generation,
                        depth,
                        chain,
                    });
                }
            }
            Self::publish_records(
                coordination.as_ref(),
                &registry,
                generation,
                &records,
                &decoded,
                &metadata,
                page_size,
            );
        });
        let file = self.coordination.wal_file()?;
        let c = file.pwritev(prepared.offset, prepared.bufs, c)?;
        // As `append_frames_vectored`: the connection's write position moves at once.
        self.dirty.store(true, Ordering::Release);
        self.set_last_checksum(prepared.final_checksum);
        self.max_frame
            .store(prepared.final_max_frame, Ordering::Release);
        Ok(c)
    }

    /// Amphora: the checkpoint's reads of `page_ids`, all of the packed record at `head`: one read
    /// of the record, each page's image given to a buffer slot of its own.
    fn issue_record_reads(
        &self,
        segment: SegmentId,
        head: u64,
        page_ids: &[usize],
        header: &WalHeader,
        group: &mut CompletionGroup,
    ) -> Result<Vec<InflightRead>> {
        let mut readers = Vec::with_capacity(page_ids.len());
        let mut slots = Vec::with_capacity(page_ids.len());
        {
            let io_ctx = self.io_ctx.read();
            for &page_id in page_ids {
                let buf: Arc<SpinLock<Option<Arc<Buffer>>>> = Arc::new(SpinLock::new(None));
                let slot = buf.clone();
                let complete: Box<ReadComplete> = Box::new(move |res| {
                    if let Ok((page, _)) = res {
                        *slot.lock() = Some(page);
                    }
                    None
                });
                let number = u32::try_from(page_id).map_err(|_| LimboError::IntegerOverflow)?;
                let complete =
                    sqlite3_ondisk::wal_page_reader(complete, &self.buffer_pool, page_id, &io_ctx)?;
                readers.push((number, complete));
                slots.push((page_id, buf));
            }
        }
        let c = self.begin_read_record(
            segment,
            head,
            readers,
            header,
            &self.buffer_pool,
            Some(group),
        )?;
        Ok(slots
            .into_iter()
            .map(|(page_id, buf)| InflightRead {
                completion: c.clone(),
                page_id,
                buf,
            })
            .collect())
    }

    /// Load the authoritative WAL snapshot through the coordination backend.
    fn load_coordination_snapshot(&self) -> WalSnapshot {
        self.coordination.load_snapshot()
    }

    fn last_checksum(&self) -> (u32, u32) {
        let packed = self.last_checksum.load(Ordering::Acquire);
        ((packed >> 32) as u32, packed as u32)
    }

    fn set_last_checksum(&self, checksum: (u32, u32)) {
        self.last_checksum
            .store(pack_checksum(checksum), Ordering::Release);
    }

    /// Reconstruct the connection-local WAL state stored on this `WalFile`.
    fn connection_state(&self) -> WalConnectionState {
        WalConnectionState::new(
            WalSnapshot {
                max_frame: self.max_frame.load(Ordering::Acquire),
                nbackfills: self.min_frame.load(Ordering::Acquire).saturating_sub(1),
                last_checksum: self.last_checksum(),
                checkpoint_seq: self.checkpoint_seq.load(Ordering::Acquire),
                transaction_count: self.transaction_count.load(Ordering::Acquire),
            },
            ReadGuardKind::from_lock_index(self.max_frame_read_lock_index.load(Ordering::Acquire)),
        )
    }

    /// The epoch a page read from `segment`'s frames is labelled with for the checkpoint's cache
    /// lookup, or None: the cache keys a page by its frame in the current segment (decision 45),
    /// and frame numbers start again in each, so a page read from a closing segment is not
    /// labelled (lane B20). The epoch is read first: a switch stores the free segment's epoch,
    /// one past, before it makes that segment current, so a read that sees `segment` current
    /// after it labels with an epoch no frame of the next segment is copied under.
    fn label_epoch(&self, segment: SegmentId) -> Option<u32> {
        let epoch = self.coordination.checkpoint_epoch();
        if segment == self.coordination.current_segment() {
            Some(epoch)
        } else {
            None
        }
    }

    /// A page the read's own segment lacks, in the closing segment the read counts on (decision
    /// 45): the file lacks that segment's frames until its copy. Every frame of it was committed
    /// before any of the read's own segment, so the newest there is the read's version.
    fn find_closing_frame(&self, segment: SegmentId, page_id: u64) -> Option<FrameRef> {
        let max_frame = self.closing_max_frame.load(Ordering::Acquire);
        if max_frame == 0 {
            return None;
        }
        let closing = segment.other();
        self.coordination
            .find_frame(closing, page_id, 1, max_frame, None)
            .map(|frame| FrameRef {
                segment: closing,
                frame,
            })
    }

    /// The segment this connection's read looks its pages up in: the one current when the read
    /// began, whose read mark guards it (decision 45). With no read mark held (VACUUM's exclusive
    /// transaction), the current one.
    fn read_segment(&self) -> SegmentId {
        match ReadGuardKind::from_lock_index(self.max_frame_read_lock_index.load(Ordering::Acquire))
            .read_mark()
        {
            Some((segment, _)) => segment,
            None => self.coordination.current_segment(),
        }
    }

    /// Persist a connection-local WAL snapshot bundle back into the legacy fields on `WalFile`.
    fn install_connection_state(&self, state: WalConnectionState) {
        self.max_frame
            .store(state.snapshot.max_frame, Ordering::Release);
        self.min_frame
            .store(state.snapshot.min_frame(), Ordering::Release);
        self.set_last_checksum(state.snapshot.last_checksum);
        self.checkpoint_seq
            .store(state.snapshot.checkpoint_seq, Ordering::Release);
        self.transaction_count
            .store(state.snapshot.transaction_count, Ordering::Release);
        self.max_frame_read_lock_index
            .store(state.read_guard.lock_index(), Ordering::Release);
    }

    /// Compare a freshly loaded shared snapshot against the connection's current snapshot.
    fn db_changed_against(&self, snapshot: WalSnapshot, local_state: WalConnectionState) -> bool {
        snapshot != local_state.snapshot
    }

    fn has_vacuum_read_lock_guard(&self) -> bool {
        self.vacuum_lock_guard
            .read()
            .as_ref()
            .is_some_and(VacuumLockGuard::is_read)
    }

    // VACUUM lock guard lifecycle:
    // - Normal readers install a read guard in `try_begin_read_tx` after the
    //   read-mark slot is selected; `end_read_tx` releases that guard through
    //   `release_vacuum_read_lock_guard`.
    // - Normal writers do not install their own VACUUM guard. They are an
    //   upgrade of an existing read transaction, so their guard is still the
    //   read guard owned by the read transaction.
    // - In-place VACUUM installs a write guard and takes the WAL write lock in
    //   `begin_vacuum_blocking_tx`. `end_write_tx` releases the WAL write lock, and
    //   `release_vacuum_lock` releases the write guard.
    fn install_vacuum_lock_guard(&self, guard: VacuumLockGuard) {
        let mut slot = self.vacuum_lock_guard.write();
        turso_assert!(slot.is_none(), "VACUUM lock guard is already installed");
        *slot = Some(guard);
    }

    fn release_vacuum_read_lock_guard(&self) {
        let guard = {
            let mut slot = self.vacuum_lock_guard.write();
            turso_assert!(
                slot.as_ref().is_some_and(VacuumLockGuard::is_read),
                "VACUUM read lock guard is not held"
            );
            slot.take()
                .expect("VACUUM read lock guard should be present after kind check")
        };
        drop(guard);
    }

    fn release_vacuum_write_lock_guard(&self) {
        let guard = {
            let mut slot = self.vacuum_lock_guard.write();
            turso_assert!(
                slot.as_ref().is_some_and(VacuumLockGuard::is_write),
                "VACUUM write lock guard is not held"
            );
            slot.take()
                .expect("VACUUM write lock guard should be present after kind check")
        };
        drop(guard);
    }

    /// Try to begin a read transaction. Returns Retry for transient conditions
    /// that should be retried immediately, Ok for success.
    fn try_begin_read_tx(&self, most: usize) -> TryBeginReadResult {
        turso_assert!(
            self.max_frame_read_lock_index
                .load(Ordering::Acquire)
                .eq(&NO_LOCK_HELD),
            "cannot start a new read tx without ending an existing one",
            { "lock_value": self.max_frame_read_lock_index.load(Ordering::Acquire), "expected": NO_LOCK_HELD }
        );
        turso_assert!(
            self.vacuum_lock_guard.read().is_none(),
            "VACUUM lock guard already held"
        );

        // Before we can start the txn, we must first take read lock on the vacuum. If we cannot,
        // then vacuum is already in progress. Once we acquire a read lock, this would prevent
        // vacuum to run till the lock is released.
        let Some(vacuum_lock_guard) =
            VacuumLockGuard::try_read(self.coordination.shared_wal_state())
        else {
            tracing::debug!("begin_read_tx: VACUUM holds the vacuum lock, returning Busy");
            return TryBeginReadResult::Busy;
        };

        // Snapshot the shared WAL state. We haven't taken a read lock yet, so we need
        // to validate these values later.
        let shared_snapshot = self.load_coordination_snapshot();
        turso_assert!(
            shared_snapshot.nbackfills <= shared_snapshot.max_frame,
            "WAL snapshot cannot have backfills beyond max frame",
            {
                "nbackfills": shared_snapshot.nbackfills,
                "max_frame": shared_snapshot.max_frame,
                "checkpoint_seq": shared_snapshot.checkpoint_seq
            }
        );
        tracing::debug!(
            "try_begin_read_tx: shared_max={}, nbackfills={}, last_checksum={:?}, checkpoint_seq={:?}, transaction_count={}",
            shared_snapshot.max_frame,
            shared_snapshot.nbackfills,
            shared_snapshot.last_checksum,
            shared_snapshot.checkpoint_seq,
            shared_snapshot.transaction_count
        );
        if let Err(err) = self
            .coordination
            .ensure_local_frame_cache_covers(&self.io, shared_snapshot)
        {
            return match err {
                LimboError::Busy => TryBeginReadResult::Retry,
                other => TryBeginReadResult::Err(other),
            };
        }

        // What changed since this connection's last read transaction, for its page cache to
        // forget (Amphora: the pages written since, where the log can say; decision 18).
        let change = self.read_change(shared_snapshot, self.connection_state().snapshot, most);

        tracing::debug!("try_begin_read_tx: change={:?}", change);

        // If WAL is fully checkpointed (shared_max == nbackfills), readers can ignore
        // the WAL and read directly from the DB file by holding read_locks[0].
        if shared_snapshot.max_frame == shared_snapshot.nbackfills {
            tracing::debug!(
                "begin_read_tx: WAL fully checkpointed, shared_max={}, nbackfills={}",
                shared_snapshot.max_frame,
                shared_snapshot.nbackfills
            );
        }

        let Some((read_guard, span)) = self.coordination.try_begin_read_tx(shared_snapshot) else {
            return TryBeginReadResult::Retry;
        };
        // A closing segment takes no frame after the switch, so its last frame holds for the read.
        let closing_max_frame = span.closing().map_or(0, |closing| {
            self.coordination.segment_snapshot(closing).max_frame
        });
        self.closing_max_frame
            .store(closing_max_frame, Ordering::Release);
        self.hold.begin(read_guard, span);
        self.install_vacuum_lock_guard(vacuum_lock_guard);
        self.install_connection_state(WalConnectionState::new(shared_snapshot, read_guard));
        tracing::debug!(
            "begin_read_tx(min={}, max={}, slot={}, max_frame_in_wal={})",
            self.min_frame.load(Ordering::Acquire),
            self.max_frame.load(Ordering::Acquire),
            read_guard.lock_index(),
            shared_snapshot.max_frame
        );
        TryBeginReadResult::Ok(change)
    }

    /// Amphora: what a connection whose last read transaction saw `local` forgets to read at
    /// `snapshot`: nothing when no frame was committed since (a checkpoint's backfill alone
    /// changes no page's contents); the pages the frames since hold, in the same generation of the
    /// log, when the coordination lists them all and they are at most `most`; else everything
    /// (decision 18).
    fn read_change(&self, snapshot: WalSnapshot, local: WalSnapshot, most: usize) -> ReadChange {
        if snapshot == local {
            return ReadChange::Unchanged;
        }
        let same_generation = snapshot.checkpoint_seq == local.checkpoint_seq;
        if same_generation
            && snapshot.max_frame == local.max_frame
            && snapshot.last_checksum == local.last_checksum
            && snapshot.transaction_count == local.transaction_count
        {
            return ReadChange::Unchanged;
        }
        if !same_generation || snapshot.max_frame <= local.max_frame {
            return ReadChange::Everything;
        }
        match self
            .coordination
            .changed_pages(local.max_frame, snapshot.max_frame, most)
        {
            Some(pages) => ReadChange::Pages(pages),
            None => ReadChange::Everything,
        }
    }
}

impl Wal for WalFile {
    fn lock_release(&self) -> Option<Arc<LockRelease>> {
        self.coordination.lock_release()
    }

    fn begin_read_tx(&self, most: usize) -> Result<ReadChange> {
        // Implement progressive backoff because transient lock contention
        // should resolve quickly, but under heavy contention busy-spinning wastes
        // CPU. SQLite uses quadratic backoff after 5 retries, with total delay
        // up to ~10 seconds before giving up, so we just mirror SQLite's implementation
        // here.
        let mut cnt = 0u32;
        loop {
            tracing::trace!("begin_read_tx: cnt={cnt}");
            match self.try_begin_read_tx(most) {
                TryBeginReadResult::Ok(changed) => return Ok(changed),
                TryBeginReadResult::Err(err) => return Err(err),
                TryBeginReadResult::Busy => return Err(LimboError::Busy),
                TryBeginReadResult::Retry => {
                    cnt += 1;
                    if cnt > 100 {
                        return Err(LimboError::Busy);
                    }
                    // Progressive backoff: first 5 retries are immediate, then we
                    // start yielding/sleeping with increasing delays.
                    if cnt > 5 {
                        if cnt < 10 {
                            // Retries 6-9: yield to scheduler (minimal delay)
                            self.io.yield_now();
                        } else {
                            // Retries 10+: quadratic backoff in microseconds
                            // Formula matches SQLite: (cnt-9)^2 * 39 microseconds
                            let delay_us = ((cnt - 9) * (cnt - 9) * 39) as u64;
                            self.io.sleep(std::time::Duration::from_micros(delay_us));
                        }
                    }
                    continue;
                }
            }
        }
    }

    fn mvcc_refresh_if_db_changed(&self) -> bool {
        WalFile::mvcc_refresh_if_db_changed(self)
    }

    /// End a read transaction.
    #[inline(always)]
    #[cfg_attr(debug_assertions, instrument(skip_all, level = Level::DEBUG))]
    fn end_read_tx(&self) {
        let slot = self.max_frame_read_lock_index.load(Ordering::Acquire);
        if slot != NO_LOCK_HELD {
            // A read guard is installed only with its span (`try_begin_read_tx`).
            // A read the log's owner ended gave back its mark and its count then.
            if let Some((guard, span)) = self.hold.end() {
                self.coordination.end_read_tx(guard, span);
            }
            self.closing_max_frame.store(0, Ordering::Release);
            self.max_frame_read_lock_index
                .store(NO_LOCK_HELD, Ordering::Release);
            self.release_vacuum_read_lock_guard();
            tracing::debug!("end_read_tx(slot={slot})");
        } else {
            // if NO_LOCK_HELD, then we must not have vacuum lock either.
            turso_assert!(
                !self.has_vacuum_read_lock_guard(),
                "vacuum read lock guard held without setting lock slot NO_LOCK_HELD"
            );
            tracing::debug!("end_read_tx(slot=no_lock)");
        }
    }

    /// Begin a write transaction
    #[instrument(skip_all, level = Level::DEBUG)]
    fn begin_write_tx(&self, allowed_auto_actions: WalAutoActions) -> Result<()> {
        tracing::debug!("begin_write_tx");
        let begin_write_result: Result<()> = {
            // sqlite/src/wal.c 3702
            // Cannot start a write transaction without first holding a read
            // transaction.
            // assert(pWal->readLock >= 0);
            // assert(pWal->writeLock == 0 && pWal->iReCksum == 0);
            turso_assert!(
                self.max_frame_read_lock_index.load(Ordering::Acquire) != NO_LOCK_HELD,
                "must have a read transaction to begin a write transaction"
            );
            turso_assert!(
                !self.holds_write_lock(),
                "write lock already held by this connection"
            );
            if !self.coordination.try_begin_write_tx() {
                return Err(LimboError::Busy);
            }
            // Amphora: only what a reader sees makes its snapshot stale for a write, as in
            // SQLite, whose upgrade compares the WAL-index header alone (wal.c,
            // walBeginWriteTransaction), which holds no backfill count. A checkpoint's backfill
            // since the read changes none of it, and the write takes up the backfill as it found
            // it (a replica's apply beside its flushing thread's passive pass, T-T1.8.W1).
            let shared = self.load_coordination_snapshot();
            let local = self.connection_state();
            let db_changed = self.db_changed_against(
                WalSnapshot {
                    nbackfills: local.snapshot.nbackfills,
                    ..shared
                },
                local,
            );
            if !db_changed && shared.nbackfills != local.snapshot.nbackfills {
                self.install_connection_state(local.with_snapshot(shared));
            }
            if db_changed {
                // Snapshot is stale, give up and let caller retry from scratch.
                // Return BusySnapshot instead of Busy so the caller knows it must
                // restart the read transaction to get a fresh snapshot.
                // Retrying with busy_timeout will NEVER HELP.
                tracing::debug!(
                    "unable to upgrade transaction from read to write: snapshot is stale, give up and let caller retry from scratch, self.max_frame={}, shared_max={}",
                    self.max_frame.load(Ordering::Acquire),
                    self.load_coordination_snapshot().max_frame
                );
                self.coordination.end_write_tx();
                return Err(LimboError::BusySnapshot);
            }

            Ok(())
        };
        begin_write_result?;
        if self
            .write_lock_held
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            self.coordination.end_write_tx();
            turso_assert!(
                false,
                "begin_write_tx called while write lock already held according to connection state"
            );
        }
        // Amphora: nothing past the committed end is this transaction's yet (decision 30).
        self.rewritten.store(0, Ordering::Release);
        *self.rechaining.lock() = None;

        if !allowed_auto_actions.contains(WalAutoActions::Restart) {
            self.write_base
                .store(self.max_frame.load(Ordering::Acquire), Ordering::Release);
            return Ok(());
        }

        let result = self.switch_before_write();
        if let Err(LimboError::Busy) | Ok(()) = &result {
            // it's fine if we were unable to switch the log due to Busy errors
            // Amphora: taken after a switch, whose segment starts from frame 0.
            self.write_base
                .store(self.max_frame.load(Ordering::Acquire), Ordering::Release);
            return Ok(());
        }

        // don't forget to release the write-lock if
        self.coordination.end_write_tx();
        turso_assert!(
            self.write_lock_held
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "end_write_tx called while write lock not held according to connection state"
        );

        Err(result.expect_err("Ok case handled above"))
    }

    /// End a write transaction
    #[instrument(skip_all, level = Level::DEBUG)]
    fn end_write_tx(&self) {
        turso_assert!(
            self.write_lock_held
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "end_write_tx called while write lock not held according to connection state"
        );
        self.coordination.end_write_tx();
    }

    fn mark_wanted(&self) -> bool {
        self.coordination.shared_wal_state().mark() == Mark::Absent
    }

    fn page1_in_file(&self, version: RawVersion) {
        let log = self.coordination.shared_wal_state();
        if log.mark() != Mark::NotKept {
            log.set_mark(if version.sqlite_reads() {
                Mark::Absent
            } else {
                Mark::InFile
            });
        }
    }

    fn may_unmark(&self) -> Result<bool> {
        let log = self.coordination.shared_wal_state();
        if log.mark() != Mark::InFile || log.current_id() != SegmentId::First {
            return Ok(false);
        }
        for segment in [SegmentId::First, SegmentId::Second] {
            let file = log.segment(segment).read().runtime.file.clone();
            let Some(file) = file else { continue };
            if file.size()? > 0 {
                return Ok(false);
            }
            let synced = file.sync(Completion::new_sync(|_| {}), FileSyncType::Fsync)?;
            self.io.wait_for_completion(synced)?;
        }
        Ok(true)
    }

    /// Returns true if this WAL instance currently holds a read lock.
    fn holds_read_lock(&self) -> bool {
        self.max_frame_read_lock_index.load(Ordering::Acquire) != NO_LOCK_HELD
    }

    /// Returns true if this WAL instance currently holds the write lock.
    fn holds_write_lock(&self) -> bool {
        self.write_lock_held.load(Ordering::Acquire)
    }

    fn write_base(&self) -> Option<u64> {
        self.holds_write_lock()
            .then(|| self.write_base.load(Ordering::Acquire))
    }

    fn should_checkpoint_on_close(&self) -> bool {
        self.coordination.should_checkpoint_on_close()
    }

    /// Find the latest frame containing a page.
    #[instrument(skip_all, level = Level::DEBUG)]
    #[aristo::intent(
        "find_frame never reads outside the live frame range [nbackfills, max_frame]\n",
        id = "aristos:wal_find_frame_range_invariant",
        verify = "full",
        parent = "wal_protocol_correctness"
    )]
    fn find_frame(&self, page_id: u64, frame_watermark: Option<u64>) -> Result<Option<FrameRef>> {
        #[cfg(not(feature = "conn_raw_api"))]
        turso_assert!(
            frame_watermark.is_none(),
            "unexpected use of frame_watermark optional argument"
        );

        if self.hold.is_ended() {
            return Err(LimboError::SnapshotTooOld);
        }
        let max_frame = self.max_frame.load(Ordering::Acquire);
        if frame_watermark.is_some_and(|watermark| watermark > max_frame) {
            return Err(LimboError::InvalidArgument(format!(
                "frame_watermark {frame_watermark:?} is larger than WAL max_frame {max_frame}"
            )));
        }

        // we can guarantee correctness of the method, only if frame_watermark is strictly after the current checkpointed prefix
        //
        // if it's not, than pages from WAL range [frame_watermark..nBackfill] are already in the DB file,
        // and in case if page first occurrence in WAL was after frame_watermark - we will be unable to read proper previous version of the page
        //
        // Amphora: the shared snapshot is loaded only to check a watermark: loaded for every page
        // a reader looked up, its header lock was the most contended lock of 32 readers.
        if let Some(watermark) = frame_watermark {
            let nbackfills = self.load_coordination_snapshot().nbackfills;
            if watermark < nbackfills {
                return Err(LimboError::InvalidArgument(format!(
                    "frame_watermark {frame_watermark:?} is smaller than WAL backfill amount {nbackfills}"
                )));
            }
        }

        // A fully backfilled snapshot (max_frame < min_frame, that is
        // max_frame == nbackfills) has nothing visible in the WAL: read
        // straight from the database file. This holds for any read mark,
        // not only slot 0: a reader that fell through to marks 1-4 while
        // a checkpoint held slot 0 reads the same fully backfilled
        // snapshot.
        //
        // by default, SQLite tries to restart log file in this case - but for now let's keep it simple in the turso-db
        let segment = self.read_segment();
        if self.max_frame.load(Ordering::Acquire) < self.min_frame.load(Ordering::Acquire) {
            tracing::debug!(
                "find_frame(page_id={}, frame_watermark={:?}): fully backfilled - read from DB file",
                page_id,
                frame_watermark,
            );
            return Ok(self.find_closing_frame(segment, page_id));
        }
        let min_frame = self.min_frame.load(Ordering::Acquire);
        let max_frame = self.max_frame.load(Ordering::Acquire);
        if self.coordination.fills_local_frame_cache() {
            self.coordination.ensure_local_frame_cache_covers(
                &self.io,
                WalSnapshot {
                    max_frame,
                    nbackfills: self.min_frame.load(Ordering::Acquire).saturating_sub(1),
                    last_checksum: self.last_checksum(),
                    checkpoint_seq: self.coordination.wal_header().checkpoint_seq,
                    transaction_count: self.transaction_count.load(Ordering::Acquire),
                },
            )?;
        }
        tracing::debug!(
            "find_frame(page_id={}, frame_watermark={:?}): min_frame={}, max_frame={}",
            page_id,
            frame_watermark,
            min_frame,
            max_frame
        );
        let frame =
            self.coordination
                .find_frame(segment, page_id, min_frame, max_frame, frame_watermark);
        if let Some(frame) = frame {
            tracing::debug!(
                "find_frame(page_id={}, frame_watermark={:?}): found frame={}",
                page_id,
                frame_watermark,
                frame
            );
            return Ok(Some(FrameRef { segment, frame }));
        }
        Ok(self.find_closing_frame(segment, page_id))
    }

    fn read_hold(&self) -> Option<&Arc<ReadHold>> {
        Some(&self.hold)
    }

    fn frame_generation(&self, frame: FrameRef) -> u32 {
        let current = self.checkpoint_seq.load(Ordering::Acquire);
        // A switch writes the other segment's header with the current one's sequence plus one
        // (decision 45), and the sequence wraps.
        if frame.segment == self.read_segment() {
            current
        } else {
            current.wrapping_sub(1)
        }
    }

    /// Read a frame from the WAL.
    #[instrument(skip_all, level = Level::DEBUG)]
    fn read_frame(
        &self,
        at: FrameRef,
        page: PageRef,
        buffer_pool: Arc<BufferPool>,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Completion> {
        let frame_id = at.frame;
        let offset = self.frame_offset(frame_id);
        page.set_locked();
        let frame = page.clone();
        let page_idx = page.get().id();
        let label = self.label_epoch(at.segment);
        tracing::debug!(
            "read_frame(page_idx = {}, frame_id = {}, segment = {:?}, label epoch = {:?})",
            page_idx,
            frame_id,
            at.segment,
            label
        );
        let asked = Asked::now(&self.hold);
        let complete = Box::new(move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
            let Ok((buf, bytes_read)) = res else {
                tracing::debug!(err = ?res.unwrap_err());
                drop(frame.take_publish());
                page.clear_locked();
                page.clear_wal_tag();
                page.clear_shared_wal_version();
                return None; // IO error already captured in completion
            };
            let buf_len = buf.len();
            if bytes_read != buf_len as i32 {
                tracing::debug!(
                    "WAL short read at offset {offset}, page {page_idx}, frame_id={frame_id}: expected {buf_len} bytes, got {bytes_read}"
                );
                drop(frame.take_publish());
                page.clear_locked();
                page.clear_wal_tag();
                page.clear_shared_wal_version();
                return Some(asked.or_ended(CompletionError::ShortReadWalFrame {
                    offset,
                    expected: buf_len,
                    actual: bytes_read as usize,
                }));
            }
            // The segment may have been given to another generation since (decision 45).
            let taken = asked.admit(|| {
                finish_read_page(page.get().id(), buf, frame.clone());
                match label {
                    Some(epoch) => frame.set_wal_tag(frame_id, epoch),
                    None => frame.clear_wal_tag(),
                }
            });
            if taken.is_none() {
                drop(frame.take_publish());
                page.clear_locked();
                page.clear_wal_tag();
                page.clear_shared_wal_version();
                return Some(CompletionError::SnapshotTooOld);
            }
            None
        });
        // Amphora: a page a record holds is read from the record, in the frame's own segment
        // (decision 45). The current segment's header is read without a lock (decision 40), a
        // closing one's under its segment's.
        let header = if at.segment == self.coordination.current_segment() {
            self.coordination.wal_header()
        } else {
            self.coordination.segment_header(at.segment)
        };
        if self.holds_segment_record(at.segment, &header, frame_id) {
            let number = u32::try_from(page_idx).map_err(|_| LimboError::IntegerOverflow)?;
            let complete = sqlite3_ondisk::wal_page_reader(
                complete,
                &buffer_pool,
                page_idx,
                &self.io_ctx.read(),
            )?;
            return self.begin_read_record(
                at.segment,
                frame_id,
                vec![(number, complete)],
                &header,
                &buffer_pool,
                group,
            );
        }
        // important not to hold shared state locks beyond this point to avoid deadlock with
        // completions that re-enter WAL state while a writer is waiting.
        let file = self.coordination.segment_file(at.segment)?;
        begin_read_wal_frame(
            file.as_ref(),
            offset + WAL_FRAME_HEADER_SIZE as u64,
            buffer_pool,
            complete,
            page_idx,
            &self.io_ctx.read(),
            group,
        )
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn read_frames_batch(
        &self,
        start: FrameRef,
        pages: &[PageRef],
        buffer_pool: Arc<BufferPool>,
        scratch_buf: Option<Arc<Buffer>>,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Completion> {
        let start_frame = start.frame;
        self.refuse_records("read_frames_batch")?;
        turso_assert!(
            !pages.is_empty(),
            "read_frames_batch requires at least one page"
        );
        let page_size = self.page_size() as usize;
        turso_assert!(page_size > 0, "WAL page size must be initialized");
        let frame_size = WAL_FRAME_HEADER_SIZE + page_size;
        let count = pages.len();
        let total = frame_size * count;
        let offset = self.frame_offset(start_frame);
        if let Some(buf) = &scratch_buf {
            turso_assert!(
                buf.len() == total,
                "read_frames_batch scratch_buf size must match expected pread length",
                { "buf_len": buf.len(), "expected": total }
            );
        }

        // Lock each target page and pre-allocate its destination buffer so the
        // completion callback only parses headers, decrypts/verifies, and copies.
        let mut slots: Vec<(PageRef, Arc<Buffer>)> = Vec::with_capacity(count);
        for page in pages.iter() {
            #[cfg(debug_assertions)]
            {
                turso_assert!(
                    !page.is_locked(), "read_frames_batch target page must not already be locked",
                    { "page_id": page.get().id() }
                );
                turso_assert!(
                    !page.is_loaded(), "read_frames_batch target page must be an unloaded scratch page",
                    { "page_id": page.get().id() }
                );
                turso_assert!(
                    page.get().buffer().is_none(),
                    "read_frames_batch target page must not already retain a buffer",
                    { "page_id": page.get().id() }
                );
            }
            page.set_locked();
            slots.push((page.clone(), Arc::new(buffer_pool.get_page())));
        }

        let label = self.label_epoch(start.segment);
        let page_transform = self.io_ctx.read().page_transform().clone();
        let raw_buf = scratch_buf.unwrap_or_else(|| Arc::new(Buffer::new_temporary(total)));

        let complete = Box::new(move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
            let clear_slots_on_err = |slots: &[(PageRef, Arc<Buffer>)]| {
                for (page, _) in slots {
                    page.clear_locked();
                    page.clear_wal_tag();
                }
            };

            let Ok((buf, bytes_read)) = res else {
                tracing::debug!(err = ?res.unwrap_err());
                clear_slots_on_err(&slots);
                return None;
            };
            if bytes_read != total as i32 {
                tracing::debug!(
                    "short read on WAL batch at offset {offset}: expected {total} bytes, got {bytes_read}"
                );
                clear_slots_on_err(&slots);
                return Some(CompletionError::ShortReadWalFrame {
                    offset,
                    expected: total,
                    actual: bytes_read as usize,
                });
            }
            let raw = buf.as_slice();
            for (i, (page, page_buf)) in slots.iter().enumerate() {
                let frame_start = i * frame_size;
                let frame = &raw[frame_start..frame_start + frame_size];
                let (header, page_body) = sqlite3_ondisk::parse_wal_frame_header(frame);
                let expected_page_id = page.get().id();
                if header.page_number as usize != expected_page_id {
                    mark_unlikely();
                    tracing::error!(
                        frame_id = start_frame + i as u64,
                        expected = expected_page_id,
                        got = header.page_number,
                        "WAL batch frame page_no mismatch"
                    );
                    clear_slots_on_err(&slots);
                    return Some(CompletionError::WalFramePageMismatch {
                        frame_id: start_frame + i as u64,
                        expected: expected_page_id,
                        actual: header.page_number,
                    });
                }

                let body_slice = page_buf.as_mut_slice();
                turso_assert!(
                    body_slice.len() == page_size,
                    "read_frames_batch buffer size must match WAL page size",
                    { "buffer_len": body_slice.len(), "page_size": page_size }
                );
                match &page_transform {
                    PageTransform::Codec(ctx) => {
                        let codec_context =
                            PageCodecContext::from_page_idx(expected_page_id, PageLocation::Wal)
                                .expect("WAL page numbers fit in u32");
                        match ctx.decode_page(codec_context, page_body, body_slice) {
                            Ok(()) => {}
                            Err(e) => {
                                mark_unlikely();
                                tracing::error!(
                                    "Failed to decode WAL batch frame for page_idx={expected_page_id}: {e}"
                                );
                                clear_slots_on_err(&slots);
                                return Some(page_codec_completion_error(
                                    ctx.as_ref(),
                                    expected_page_id,
                                ));
                            }
                        }
                    }
                    PageTransform::Checksum(ctx) => {
                        body_slice.copy_from_slice(page_body);
                        if let Err(e) = ctx.verify_checksum(body_slice, expected_page_id) {
                            mark_unlikely();
                            tracing::error!(
                                "Failed to verify checksum for page_id={expected_page_id}: {e}"
                            );
                            clear_slots_on_err(&slots);
                            return Some(e);
                        }
                    }
                    PageTransform::None => body_slice.copy_from_slice(page_body),
                }
            }

            for (i, (page, page_buf)) in slots.iter().enumerate() {
                let page_id = page.get().id();
                finish_read_page(page_id, page_buf.clone(), page.clone());
                match label {
                    Some(epoch) => page.set_wal_tag(start_frame + i as u64, epoch),
                    None => page.clear_wal_tag(),
                }
            }
            None
        });

        let c = Completion::new_read(raw_buf, complete);
        if let Some(group) = group {
            group.add(&c);
        }
        let file = self.coordination.segment_file(start.segment)?;
        file.pread(offset, c)
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    // todo(sivukhin): change API to accept Buffer or some other owned type
    // this method involves IO and cross "async" boundary - so juggling with references is bad and dangerous
    fn read_frame_raw(&self, frame_id: u64, frame: &mut [u8]) -> Result<Completion> {
        tracing::debug!("read_frame_raw({})", frame_id);
        self.refuse_record_slot("read_frame_raw", frame_id)?;
        let offset = self.frame_offset(frame_id);
        let expected_frame_len = WAL_FRAME_HEADER_SIZE + self.page_size() as usize;
        if frame.len() != expected_frame_len {
            return Err(LimboError::InvalidArgument(format!(
                "unexpected WAL frame buffer size: got={}, expected={expected_frame_len}",
                frame.len()
            )));
        }

        // HACK: *mut u8 can't be Sent between threads safely, cast it to usize then
        // for the time of writing this comment - this is *safe* as all callers immediately call synchronous method wait_for_completion and hold necessary references
        let (frame_ptr, frame_len) = (frame.as_mut_ptr() as usize, frame.len());

        let page_transform = self.io_ctx.read().page_transform().clone();
        let complete = Box::new(move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
            let Ok((buf, bytes_read)) = res else {
                return None; // IO error already captured in completion
            };
            let buf_len = buf.len();
            if bytes_read != buf_len as i32 {
                tracing::debug!(
                    "short read on WAL frame {frame_id} at offset {offset}: expected {buf_len} bytes, got {bytes_read}"
                );
                return Some(CompletionError::ShortReadWalFrame {
                    offset,
                    expected: buf_len,
                    actual: bytes_read as usize,
                });
            }
            let frame_ptr = frame_ptr as *mut u8;
            let frame_ref: &mut [u8] =
                unsafe { std::slice::from_raw_parts_mut(frame_ptr, frame_len) };

            frame_ref[..WAL_FRAME_HEADER_SIZE]
                .copy_from_slice(&buf.as_slice()[..WAL_FRAME_HEADER_SIZE]);
            let (header, raw_page) = sqlite3_ondisk::parse_wal_frame_header(buf.as_slice());

            match &page_transform {
                PageTransform::Codec(ctx) => {
                    let codec_context =
                        PageCodecContext::new(header.page_number, PageLocation::Wal);
                    let output = &mut frame_ref[WAL_FRAME_HEADER_SIZE..];
                    turso_assert!(
                        output.len() == raw_page.len(),
                        "decoded WAL page buffer size must match encoded page size",
                        { "output_len": output.len(), "input_len": raw_page.len() }
                    );
                    match ctx.decode_page(codec_context, raw_page, output) {
                        Ok(()) => {}
                        Err(e) => {
                            tracing::debug!(
                                "Failed to decode page data for frame_id={frame_id}: {e}"
                            );
                            return Some(page_codec_completion_error(
                                ctx.as_ref(),
                                header.page_number as usize,
                            ));
                        }
                    }
                }
                PageTransform::Checksum(_) | PageTransform::None => {
                    frame_ref[WAL_FRAME_HEADER_SIZE..].copy_from_slice(raw_page);
                }
            }
            None
        });
        let file = self.coordination.wal_file()?;
        let c = begin_read_wal_frame_raw(&self.buffer_pool, file.as_ref(), offset, complete)?;
        Ok(c)
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    // todo(sivukhin): change API to accept Buffer or some other owned type
    // this method involves IO and cross "async" boundary - so juggling with references is bad and dangerous
    fn write_frame_raw(
        &self,
        buffer_pool: Arc<BufferPool>,
        frame_id: u64,
        page_id: u64,
        db_size: u64,
        page: &[u8],
        sync_type: FileSyncType,
    ) -> Result<()> {
        let Some(page_size) = PageSize::new(page.len() as u32) else {
            bail_corrupt_error!("invalid page size: {}", page.len());
        };
        self.ensure_header_if_needed(page_size, sync_type)?;
        self.refuse_record_slot("write_frame_raw", frame_id)?;
        if Self::format(&self.coordination.wal_header()) == LogFormat::Mixed
            && page_id >= u64::from(packed::RECORD_HEAD)
        {
            return Err(LimboError::InvalidArgument(format!(
                "page {page_id} is past the pages a mixed log can hold"
            )));
        }
        // Amphora: frames this write transaction wrote over don't chain until its commit chains
        // them again (decision 30); a raw frame, which may commit them, can't follow them.
        if self.rewritten.load(Ordering::Acquire) != 0 {
            return Err(LimboError::TxError(
                "a raw frame can't follow frames this transaction wrote over before its commit"
                    .into(),
            ));
        }
        tracing::debug!("write_raw_frame({})", frame_id);
        // if page_size wasn't initialized before - we will initialize it during that raw write
        if self.page_size() != 0 && page.len() != self.page_size() as usize {
            return Err(LimboError::InvalidArgument(format!(
                "unexpected page size in frame: got={}, expected={}",
                page.len(),
                self.page_size(),
            )));
        }
        if frame_id > self.max_frame.load(Ordering::Acquire) + 1 {
            // attempt to write frame out of sequential order - error out
            return Err(LimboError::InvalidArgument(format!(
                "frame_id is beyond next frame in the WAL: frame_id={}, max_frame={}",
                frame_id,
                self.max_frame.load(Ordering::Acquire)
            )));
        }
        if frame_id <= self.max_frame.load(Ordering::Acquire) {
            // just validate if page content from the frame matches frame in the WAL
            let offset = self.frame_offset(frame_id);
            let conflict = Arc::new(Mutex::new(false));

            // HACK: *mut u8 can't be shared between threads safely, cast it to usize then
            // for the time of writing this comment - this is *safe* as the function immediately call synchronous method wait_for_completion and hold necessary references
            let (page_ptr, page_len) = (page.as_ptr() as usize, page.len());

            let complete = Box::new({
                let conflict = conflict.clone();
                move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
                    let Ok((buf, bytes_read)) = res else {
                        return None; // IO error already captured in completion
                    };
                    let buf_len = buf.len();
                    if bytes_read != buf_len as i32 {
                        tracing::debug!(
                            "short read on WAL frame validation at offset {offset}, page_id={page_id}: expected {buf_len} bytes, got {bytes_read}"
                        );
                        return Some(CompletionError::ShortReadWalFrame {
                            offset,
                            expected: buf_len,
                            actual: bytes_read as usize,
                        });
                    }
                    let page = unsafe { std::slice::from_raw_parts(page_ptr as *mut u8, page_len) };
                    if buf.as_slice() != page {
                        *conflict.lock() = true;
                    }
                    None
                }
            });
            let file = self.coordination.wal_file()?;
            let c = begin_read_wal_frame(
                file.as_ref(),
                offset + WAL_FRAME_HEADER_SIZE as u64,
                buffer_pool,
                complete,
                page_id as usize,
                &self.io_ctx.read(),
                None,
            )?;
            self.io.wait_for_completion(c)?;
            return if *conflict.lock() {
                Err(LimboError::Conflict(format!(
                    "frame content differs from the WAL: frame_id={frame_id}"
                )))
            } else {
                Ok(())
            };
        }

        // perform actual write
        let offset = self.frame_offset(frame_id);
        let header = self.coordination.wal_header();
        let file = self.coordination.wal_file()?;
        let previous_checksums = self.last_checksum();
        let page_number = u32::try_from(page_id).map_err(|_| LimboError::IntegerOverflow)?;
        let db_size = u32::try_from(db_size).map_err(|_| LimboError::IntegerOverflow)?;
        let page_transform = self.io_ctx.read().page_transform().clone();
        let (checksums, frame_bytes) = Self::prepare_transformed_frame(
            &buffer_pool,
            &header,
            previous_checksums,
            page_number,
            db_size,
            page,
            &page_transform,
        )?;
        let c = Completion::new_write(|_| {});
        let c = file.pwrite(offset, frame_bytes, c)?;
        self.io.wait_for_completion(c)?;
        self.complete_append_frame(page_id, frame_id, checksums);
        if page_id == DatabaseHeader::PAGE_ID as u64 && page1_version(page).sqlite_reads() {
            // Committed by a later frame or not at all: the mark is set again either way.
            let log = self.coordination.shared_wal_state();
            log.page1_committed(page1_version(page), frame_id);
        }
        if db_size > 0 {
            self.finish_append_frames_commit()?;
        }
        Ok(())
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn should_checkpoint(&self, checkpoint_threshold: u32) -> bool {
        if checkpoint_threshold == 0 {
            return false;
        }
        let snapshot = self.load_coordination_snapshot();
        snapshot.max_frame > u64::from(checkpoint_threshold) + snapshot.nbackfills
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn checkpoint(
        &self,
        pager: &Pager,
        mode: CheckpointMode,
        sync_mode: SyncMode,
    ) -> IOResultOr<CheckpointResult> {
        self.checkpoint_inner(pager, mode, CheckpointLockSource::Acquire, sync_mode)
            .inspect_err(|e| {
                tracing::debug!("WAL checkpoint failed: {e}");
                let _ = self.checkpoint_guard.write().take();
                self.ongoing_checkpoint.write().state = CheckpointState::Start;
            })
    }

    fn vacuum_checkpoint_with_held_lock(
        &self,
        pager: &Pager,
        sync_mode: SyncMode,
    ) -> IOResultOr<CheckpointResult> {
        self.checkpoint_inner(
            pager,
            CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            },
            CheckpointLockSource::HeldByCaller,
            sync_mode,
        )
        .inspect_err(|e| {
            tracing::debug!("WAL checkpoint failed: {e}");
            let _ = self.checkpoint_guard.write().take();
            self.ongoing_checkpoint.write().state = CheckpointState::Start;
        })
    }

    fn install_durable_backfill_proof(
        &self,
        max_frame: u64,
        db_size_pages: u32,
        db_header_crc32c: u32,
        sync_type: FileSyncType,
    ) -> Result<Option<Completion>> {
        // The proof is the current segment's backfill: a closing one is copied again whole after
        // a crash (decision 45, Crash recovery).
        if self.ongoing_checkpoint.read().closing.is_some() {
            return Ok(None);
        }
        self.coordination.install_durable_backfill_proof(
            max_frame,
            db_size_pages,
            db_header_crc32c,
            sync_type,
        )
    }

    /// Published on the segment the checkpoint pass copied, after the database file's sync: a
    /// pass that copied the closing segment to its last frame reports the copy (decision 45).
    fn publish_backfill(&self, max_frame: u64) {
        let (segment, closing) = {
            let oc = self.ongoing_checkpoint.read();
            (oc.segment, oc.closing)
        };
        let snapshot = self.coordination.segment_snapshot(segment);
        turso_assert!(
            (snapshot.nbackfills..=snapshot.max_frame).contains(&max_frame),
            "published backfill must stay within the current WAL generation",
            {
                "publish_backfill": max_frame,
                "current_nbackfills": snapshot.nbackfills,
                "current_max_frame": snapshot.max_frame
            }
        );
        self.coordination
            .publish_segment_backfill(segment, max_frame);
        if closing.is_some() && max_frame == snapshot.max_frame {
            self.coordination.closing_copied();
        }
    }

    #[instrument(err, skip_all, level = Level::DEBUG)]
    fn sync(&self, sync_type: FileSyncType) -> Result<Completion> {
        tracing::debug!("wal_sync");
        let syncing = self.syncing.clone();
        let dirty = self.dirty.clone();
        let completion = Completion::new_sync(move |result| {
            tracing::debug!("wal_sync finish");
            if let Err(err) = result {
                tracing::debug!("wal_sync failed: {err}");
            } else {
                dirty.store(false, Ordering::Release);
            }
            syncing.store(false, Ordering::Release);
        });
        let file = self.coordination.wal_file()?;
        self.syncing.store(true, Ordering::Release);
        let c = file.sync(completion, sync_type)?;
        Ok(c)
    }

    // Currently used for assertion purposes
    fn is_syncing(&self) -> bool {
        self.syncing.load(Ordering::Acquire)
    }

    fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    fn get_max_frame_in_wal(&self) -> u64 {
        self.load_coordination_snapshot().max_frame
    }

    fn get_checkpoint_seq(&self) -> u32 {
        self.load_coordination_snapshot().checkpoint_seq
    }

    fn get_max_frame(&self) -> u64 {
        self.max_frame.load(Ordering::Acquire)
    }

    fn connection_wal_pos(&self) -> (u32, u64) {
        (
            self.checkpoint_seq.load(Ordering::Acquire),
            self.max_frame.load(Ordering::Acquire),
        )
    }

    fn min_pinned_read_frame(&self) -> Option<u64> {
        self.coordination.min_pinned_read_frame()
    }

    fn get_min_frame(&self) -> u64 {
        self.min_frame.load(Ordering::Acquire)
    }

    fn backfill_frame(&self) -> u64 {
        self.load_coordination_snapshot().nbackfills
    }

    fn get_last_checksum(&self) -> (u32, u32) {
        self.last_checksum()
    }
    #[instrument(skip_all, level = Level::DEBUG)]

    fn rollback(&self, rollback_to: Option<RollbackTo>) {
        let is_savepoint = rollback_to.is_some();
        let snapshot = self.load_coordination_snapshot();
        if let Some(r) = &rollback_to {
            // Savepoint WAL positions are captured under the write lock
            // (still held here), and no restart can happen while it is
            // held: the writer-upgrade restart runs before positions
            // materialize, and checkpoint RESTART/TRUNCATE takes the writer
            // lock. A cross-generation position is therefore impossible.
            // (SQLite must clamp instead — sqlite3WalSavepointUndo resets
            // aWalData on an nCkpt mismatch — because it captures at
            // write-tx begin but restarts later, at the first frame write.)
            turso_assert!(
                r.checkpoint_seq == snapshot.checkpoint_seq,
                "savepoint WAL position must be from the current WAL generation",
                {
                    "savepoint_checkpoint_seq": r.checkpoint_seq,
                    "authority_checkpoint_seq": snapshot.checkpoint_seq,
                    "savepoint_frame": r.frame,
                    "authority_max_frame": snapshot.max_frame
                }
            );
            // The committed mark cannot advance while the write lock is
            // held, so the position can never be behind it.
            turso_assert!(
                r.frame >= snapshot.max_frame,
                "savepoint WAL position must not be behind the committed high-water mark",
                { "savepoint_frame": r.frame, "authority_max_frame": snapshot.max_frame }
            );
        }
        // Restored verbatim, like SQLite's aWalData. A checksum captured at
        // frame 0 of a freshly restarted generation predates the new WAL
        // header; that is harmless because prepare_frames seeds frame 1
        // from the header itself.
        let max_frame = rollback_to
            .as_ref()
            .map(|r| r.frame)
            .unwrap_or(snapshot.max_frame);
        let last_checksum = rollback_to
            .as_ref()
            .map(|r| r.checksum)
            .unwrap_or(snapshot.last_checksum);
        self.coordination.rollback_cache(max_frame);
        self.set_last_checksum(last_checksum);
        self.max_frame.store(max_frame, Ordering::Release);
        // Amphora: a frame written over past the position rolled back to goes with it, as SQLite's
        // `sqlite3WalSavepointUndo` forgets `iReCksum` (decision 30).
        if self.rewritten.load(Ordering::Acquire) > max_frame {
            self.rewritten.store(0, Ordering::Release);
        }
        *self.rechaining.lock() = None;
        if !is_savepoint {
            self.reset_internal_states();
        }
    }

    fn abort_checkpoint(&self) {
        let _ = self.checkpoint_guard.write().take();
        self.reset_internal_states();
    }

    fn try_begin_vacuum_checkpoint_lock(&self) -> Result<()> {
        if !self.coordination.shared_wal_state().checkpoint_lock.write() {
            return Err(LimboError::Busy);
        }
        Ok(())
    }

    fn release_vacuum_checkpoint_lock(&self) {
        let log = self.coordination.shared_wal_state();
        log.checkpoint_lock.unlock();
        log.released.notify();
    }

    fn begin_vacuum_blocking_tx(&self) -> Result<()> {
        turso_assert!(
            self.max_frame_read_lock_index.load(Ordering::Acquire) == NO_LOCK_HELD,
            "begin_vacuum_blocking_tx: must not already hold a read lock"
        );
        turso_assert!(
            !self.holds_write_lock(),
            "begin_vacuum_blocking_tx: must not already hold the write lock"
        );
        turso_assert!(
            self.vacuum_lock_guard.read().is_none(),
            "VACUUM lock guard already held"
        );

        let Some(vacuum_lock_guard) =
            VacuumLockGuard::try_write(self.coordination.shared_wal_state())
        else {
            return Err(LimboError::Busy);
        };

        // This block is purely an invariant check. The exclusive VACUUM lock can be held
        // only if we don't have any other active locks.
        self.with_shared(|shared| {
            for idx in 0..shared.runtime.read_locks.len() {
                // iff there are no read locks active, only then we should be able to
                // acquire the write lock
                turso_assert!(
                    shared.runtime.read_locks[idx].write(),
                    "begin_vacuum_blocking_tx: read lock held after VACUUM lock acquired",
                    { "read_lock_idx": idx }
                );
                shared.runtime.read_locks[idx].unlock();
            }
        });
        self.coordination.shared_wal_state().released.notify();

        // Install connection state with a fresh snapshot.
        let snapshot = self.load_coordination_snapshot();
        self.install_connection_state(WalConnectionState::new(snapshot, ReadGuardKind::None));
        // What the closing segment holds is in no file until its copy (decision 45).
        let closing_max_frame = self.coordination.segments().closing().map_or(0, |closing| {
            self.coordination.segment_snapshot(closing).max_frame
        });
        self.closing_max_frame
            .store(closing_max_frame, Ordering::Release);
        turso_assert!(
            self.coordination.shared_wal_state().write_lock.write(),
            "begin_vacuum_blocking_tx: write lock held after VACUUM lock acquired"
        );
        if self
            .write_lock_held
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            turso_assert!(
                false,
                "begin_vacuum_blocking_tx: write_lock_held already set"
            );
        }
        self.install_vacuum_lock_guard(vacuum_lock_guard);
        Ok(())
    }

    fn release_vacuum_lock(&self) {
        // This drops the stop-the-world gate after VACUUM is one.
        // Only after this new readers can proceed.
        turso_assert!(
            !self.holds_write_lock(),
            "release_vacuum_lock called while source write lock is still held"
        );
        self.release_vacuum_write_lock_guard();
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn finish_append_frames_commit(&self) -> Result<()> {
        let max_frame = self.max_frame.load(Ordering::Acquire);
        let last_checksum = self.last_checksum();
        tracing::trace!(max_frame, ?last_checksum);
        let transaction_count = self.transaction_count.fetch_add(1, Ordering::AcqRel) + 1;
        self.coordination.publish_commit(WalCommitState {
            max_frame,
            last_checksum,
            transaction_count,
        });
        Ok(())
    }

    fn changed_pages_after(&self, frame_watermark: u64) -> Result<Vec<u32>> {
        self.refuse_records("changed_pages_after")?;
        let frame_count = self.get_max_frame();
        let page_size = self.page_size();
        let mut frame = vec![0u8; page_size as usize + WAL_FRAME_HEADER_SIZE];
        let mut seen = FxHashSet::default();
        turso_assert!(
            frame_count >= frame_watermark,
            "frame_count must be not less than frame_watermark",
            { "frame_count": frame_count, "frame_watermark": frame_watermark }
        );
        let mut pages = Vec::with_capacity((frame_count - frame_watermark) as usize);
        for frame_no in frame_watermark + 1..=frame_count {
            let c = self.read_frame_raw(frame_no, &mut frame)?;
            self.io.wait_for_completion(c)?;
            let (header, _) = sqlite3_ondisk::parse_wal_frame_header(&frame);
            if seen.insert(header.page_number) {
                pages.push(header.page_number);
            }
        }
        Ok(pages)
    }

    fn prepare_wal_start(&self, page_size: PageSize) -> Result<Option<Completion>> {
        if self.coordination.wal_is_initialized() {
            return Ok(None);
        }
        tracing::debug!("ensure_header_if_needed");
        let Some(header) = self
            .coordination
            .prepare_wal_header(self.io.as_ref(), page_size)
        else {
            return Ok(None);
        };
        self.set_last_checksum((header.checksum_1, header.checksum_2));

        self.max_frame.store(0, Ordering::Release);
        let file = self.coordination.wal_file()?;
        let mut group = CompletionGroup::new(|_| {});
        let _header_c =
            sqlite3_ondisk::begin_write_wal_header(file.as_ref(), &header, Some(&mut group))?;

        // After a RESTART or switch_before_write the WAL file may
        // still contain orphaned frames from the previous epoch. Truncate
        // them so that classify_authority_snapshot_against_wal does not see a
        // length mismatch and unnecessarily fall back to a full disk scan
        // (which can race with concurrent writers and corrupt the authority).
        // Amphora: only for that authority. In one process they stay, to be overwritten in place
        // (a flush then writes no metadata): a recovery stops at the first frame whose salts or
        // checksum don't hold, and this header, synced before any frame is written after it
        // (prepare_wal_finish), changed the salts.
        let should_skip_truncate = !self.coordination.truncates_orphans()
            || match file.size() {
                Ok(size) => size <= WAL_HEADER_SIZE as u64,
                Err(_) => {
                    tracing::warn!("Failed to get WAL file size");
                    true
                }
            };
        if !should_skip_truncate {
            let c = Completion::new_trunc(|res| {
                if let Err(err) = res {
                    tracing::warn!("WAL truncate of orphaned frames failed: {err}");
                }
            });
            group.add(&c);
            let _trunc_c = file.truncate(WAL_HEADER_SIZE as u64, c)?;
        }
        Ok(Some(group.build()))
    }

    #[aristo::intent(
        "The WAL initialized flag is set true only after a successful sync of the wal-header\n",
        id = "aristos:wal_initialized_reflects_sync_outcome",
        verify = "full",
        parent = "wal_protocol_correctness"
    )]
    fn prepare_wal_finish(&self, sync_type: FileSyncType) -> Result<Completion> {
        let file = self.coordination.wal_file()?;
        let coordination = self.coordination.clone();
        let c = file.sync(
            Completion::new_sync(move |res| {
                // Only mark the WAL header durable once its sync has actually
                // succeeded. A failed sync must leave the WAL uninitialized so
                // the header is re-issued before the next append, keeping the
                // in-memory initialized state consistent with what is on disk.
                if res.is_ok() {
                    coordination.mark_initialized();
                }
            }),
            sync_type,
        )?;
        Ok(c)
    }

    /// Prepares a batch of dirty pages as WAL frames without modifying WAL state.
    ///
    /// This is the first phase of a three-phase commit protocol:
    /// 1. prepare (`prepare_frames`) - serialize frames, compute checksums
    /// 2. write + fsync - caller submits I/O and waits for durability
    /// 3. commit/finalize (`commit_prepared_frames`) - update WAL index and page metadata
    ///
    /// WAL frames form a checksum chain for corruption detection. When writing
    /// multiple batches in a single transaction, pass the previous batch via `prev`
    /// to continue the chain. For the first batch, pass `None` to start from
    /// the committed WAL state.
    fn prepare_frames(
        &self,
        pages: &[PageRef],
        page_sz: PageSize,
        db_size_on_commit: Option<u32>,
        prev: Option<&PreparedFrames>,
    ) -> Result<PreparedFrames> {
        turso_assert!(
            !pages.is_empty(),
            "prepare_frames requires at least one page"
        );
        turso_assert!(
            pages.len() <= IOV_MAX,
            "supported up to IOV_MAX pages at once"
        );
        turso_assert!(
            self.coordination.wal_is_initialized(),
            "WAL must be initialized"
        );

        let header = self.coordination.wal_header();
        let epoch = self.coordination.checkpoint_epoch();

        turso_assert!(
            header.page_size == page_sz.get(),
            "page size mismatch between header and requested",
            { "header_page_size": header.page_size, "requested_page_size": page_sz.get() }
        );

        // Either chain from previous batch of PreparedFrames or use committed WAL state.
        // For the first batch, also check the authority's max_frame to handle
        // cross-process WAL restarts where our local max_frame is stale.
        let (mut rolling_checksum, mut next_frame_id) = match prev {
            Some(p) => (p.final_checksum, p.final_max_frame + 1),
            None => {
                let snapshot = self.load_coordination_snapshot();
                let local_state = self.connection_state();
                if local_state.snapshot.max_frame > snapshot.max_frame {
                    // The local position is past the committed high-water
                    // mark exactly when this connection has spilled or
                    // raw-inserted frames that carry no commit marker yet.
                    // Chain from local state so we don't overwrite them.
                    (
                        local_state.snapshot.last_checksum,
                        local_state.snapshot.max_frame + 1,
                    )
                } else {
                    // Inside a write transaction the local position can
                    // never be behind the committed mark: the upgrade
                    // requires a fresh snapshot, and the mark cannot advance
                    // while the write lock is held.
                    turso_assert!(
                        local_state.snapshot.max_frame == snapshot.max_frame,
                        "connection WAL position must not be behind the committed high-water mark",
                        {
                            "local_max_frame": local_state.snapshot.max_frame,
                            "authority_max_frame": snapshot.max_frame
                        }
                    );
                    // At the mark the authority owns the seed; re-sync local
                    // state if it drifted (e.g. a savepoint rollback
                    // reinstalled a pre-header checksum at frame 0, or a
                    // concurrent checkpoint advanced nbackfills).
                    if snapshot != local_state.snapshot {
                        self.install_connection_state(local_state.with_snapshot(snapshot));
                    }
                    (snapshot.last_checksum, snapshot.max_frame + 1)
                }
            }
        };

        // The first frame of a generation always chains from the WAL header
        // checksum, like SQLite's walFrames at mxFrame == 0. Connection and
        // authority state may still carry the pre-header checksum here: a
        // restart resets the position before the next append writes the new
        // header, and a savepoint rollback can reinstall a position captured
        // in that window. The wal_is_initialized assert above guarantees
        // `header` is the current generation's synced header.
        if next_frame_id == 1 {
            rolling_checksum = (header.checksum_1, header.checksum_2);
        }

        // Amphora: a packed or mixed generation's commit writes records (decision 37).
        if Self::format(&header).holds_records() {
            return self.prepare_records(
                pages,
                &header,
                rolling_checksum,
                next_frame_id,
                db_size_on_commit.unwrap_or(0),
                epoch,
            );
        }

        let first_frame_id = next_frame_id;

        let mut bufs: Vec<Arc<Buffer>> = Vec::with_capacity(pages.len());
        let mut metadata = Vec::with_capacity(pages.len());
        let page_transform = self.io_ctx.read().page_transform().clone();

        for (idx, page) in pages.iter().enumerate() {
            let page_id = page.get().id();
            let plain = page.get_contents().as_ptr();

            // if DB size is included for commit frame, it will need to be included only in the last frame of the batch.
            // however it might not be present in this batch so we cannot assert its presence
            let frame_db_size = if idx + 1 == pages.len() {
                db_size_on_commit.unwrap_or(0)
            } else {
                0
            };
            let page_number = u32::try_from(page_id).map_err(|_| LimboError::IntegerOverflow)?;
            let (checksum, frame_buf) = Self::prepare_transformed_frame(
                &self.buffer_pool,
                &header,
                rolling_checksum,
                page_number,
                frame_db_size,
                plain,
                &page_transform,
            )?;
            bufs.push(frame_buf);
            metadata.push((page.clone(), next_frame_id, checksum));
            rolling_checksum = checksum;
            next_frame_id += 1;
        }
        let offset = self.frame_offset(first_frame_id);
        Ok(PreparedFrames {
            offset,
            bufs,
            metadata,
            final_checksum: rolling_checksum,
            final_max_frame: next_frame_id - 1,
            epoch,
            records: Vec::new(),
            depths: Vec::new(),
            decoded: Vec::new(),
            generation: header.checkpoint_seq,
        })
    }

    /// For each prepared frame, update in-memory WAL index and rolling checksum.
    /// and advance max_frame to make frames visible to readers.
    fn commit_prepared_frames(&self, batches: &[PreparedFrames]) {
        for batch in batches {
            let page1 = batch
                .metadata
                .iter()
                .find(|(page, _, _)| page.get().id() == DatabaseHeader::PAGE_ID);
            if let Some((page, _, _)) = page1 {
                let version = page1_version(page.get_contents().as_ptr());
                self.coordination
                    .shared_wal_state()
                    .page1_committed(version, batch.final_max_frame);
            }
            if batch.records.is_empty() {
                for (page, frame_id, checksum) in &batch.metadata {
                    // Update WAL index mapping page -> frame
                    self.complete_append_frame(page.get().id() as u64, *frame_id, *checksum);
                }
            } else {
                // Amphora: a packed batch, its pages published record by record.
                self.dirty.store(true, Ordering::Release);
                self.cache_records(batch);
            }
            // Update rolling checksum
            self.set_last_checksum(batch.final_checksum);
            // Advance max_frame and make frames visible to readers
            self.max_frame
                .store(batch.final_max_frame, Ordering::Release);
        }
    }

    /// Mark pages clean and set WAL tags after durable commit.
    fn finalize_committed_pages(&self, prepared: &[PreparedFrames]) {
        for batch in prepared {
            for (page, frame_id, _) in &batch.metadata {
                page.clear_dirty();
                page.set_wal_tag(*frame_id, batch.epoch);
            }
            // Amphora: a packed batch's pages hold what the log now holds.
            for ((page, frame, _), &(depth, chain)) in batch.metadata.iter().zip(&batch.depths) {
                page.set_logged(Logged {
                    frame: *frame,
                    generation: batch.generation,
                    depth,
                    chain,
                });
            }
        }
    }

    /// Get WAL file for durable writes.
    fn wal_file(&self) -> Result<Arc<dyn File>> {
        self.coordination.wal_file()
    }

    /// Use pwritev to append many frames to the log at once.
    ///
    /// # Safety:
    /// this method should only be used for cacheflush/spilling,
    /// the commit path should use prepare_frames + commit_prepared_frames instead,
    /// as it prevents prematurely modifing WAL state before durability is ensured.
    fn append_frames_vectored(&self, pages: Vec<PageRef>, page_sz: PageSize) -> Result<Completion> {
        turso_assert!(
            pages.len() <= IOV_MAX,
            "we limit number of iovecs to IOV_MAX"
        );
        turso_assert!(
            self.coordination.wal_is_initialized(),
            "WAL must be prepared with prepare_wal_start/prepare_wal_finish method"
        );

        let header = self.coordination.wal_header();
        let shared_page_size = header.page_size;
        let epoch = self.coordination.checkpoint_epoch();
        turso_assert!(
            shared_page_size == page_sz.get(),
            "page size mismatch, tried to change page size after WAL header was already initialized",
            { "shared_page_size": shared_page_size, "page_size": page_sz.get() }
        );
        // Amphora: a packed generation's spills are records; a mixed one's are page frames,
        // written over the transaction's own as below (decision 37).
        let format = Self::format(&header);
        if format == LogFormat::Packed {
            return self.append_records(&pages, &header, epoch);
        }
        let page_transform = self.io_ctx.read().page_transform().clone();
        let file = self.coordination.wal_file()?;

        // Amphora: a page this write transaction already wrote past the log's committed end is
        // written back over that frame, as SQLite's `walFrames` does, not appended again: the log
        // holds one frame for each page the transaction dirtied, however often its spills write the
        // page (Amphora's docs/design/store.md, decision 30).
        let committed = self.load_coordination_snapshot().max_frame;
        let local = self.max_frame.load(Ordering::Acquire);
        let mut group = CompletionGroup::new(|_| {});
        let mut over = Vec::new();
        let mut appended = Vec::with_capacity(pages.len());
        for page in pages {
            let page_id =
                u64::try_from(page.get().id()).map_err(|_| LimboError::IntegerOverflow)?;
            // Amphora: a mixed generation tells a record's first slot by its page field's high
            // bit, which no page frame's page may carry (decision 37).
            if format == LogFormat::Mixed && page_id >= u64::from(packed::RECORD_HEAD) {
                return Err(LimboError::InvalidArgument(format!(
                    "page {page_id} is past the pages a mixed log can hold"
                )));
            }
            match self
                .coordination
                .latest_frame(page_id, local)
                .filter(|&frame| frame > committed)
            {
                // Only a spill writes past the committed end, and in a mixed generation a spill
                // writes page frames: a record there is a bookkeeping fault, never written over.
                Some(frame) if self.holds_record(&header, frame) => {
                    return Err(LimboError::InternalError(format!(
                        "frame {frame} past the committed end holds a record"
                    )));
                }
                Some(frame) => over.push((frame, page)),
                None => appended.push(page),
            }
        }
        self.write_over(&file, &header, &page_transform, over, &mut group)?;
        if appended.is_empty() {
            return Ok(group.build());
        }
        let pages = appended;

        // Prepare write buffers and bookkeeping
        let mut iovecs: Vec<Arc<Buffer>> = Vec::with_capacity(pages.len());
        let mut page_frame_and_checksum: Vec<(PageRef, u64, (u32, u32))> =
            Vec::with_capacity(pages.len());

        // Rolling checksum input to each frame build
        let first_frame_id = self.max_frame.load(Ordering::Acquire) + 1;
        let mut rolling_checksum = if first_frame_id == 1 {
            (header.checksum_1, header.checksum_2)
        } else {
            self.last_checksum()
        };
        // Build every frame in order, updating the rolling checksum
        for (next_frame_id, page) in (first_frame_id..).zip(pages.iter()) {
            tracing::debug!("append_frames_vectored: page_id={}", page.get().id());
            let page_id = page.get().id();
            let plain = page.get_contents().as_ptr();

            let frame_db_size = 0; // this method is not used for the commit path
            let page_number = u32::try_from(page_id).map_err(|_| LimboError::IntegerOverflow)?;
            let (new_checksum, frame_bytes) = Self::prepare_transformed_frame(
                &self.buffer_pool,
                &header,
                rolling_checksum,
                page_number,
                frame_db_size,
                plain,
                &page_transform,
            )?;
            iovecs.push(frame_bytes);

            // (page, assigned_frame_id, cumulative_checksum_at_this_frame)
            page_frame_and_checksum.push((page.clone(), next_frame_id, new_checksum));

            // Advance for the next frame
            rolling_checksum = new_checksum;
        }

        let first_frame_id = self.max_frame.load(Ordering::Acquire) + 1;
        let start_off = self.frame_offset(first_frame_id);

        // single completion for the whole batch
        let total_len: i32 = iovecs.iter().map(|b| b.len() as i32).sum();
        let page_frame_for_cb = page_frame_and_checksum.clone();
        // Make the frames readable only once the write is durable. `find_frame`
        // (reads) and `iter_latest_frames` (checkpoint) resolve a page->frame
        // only through the frame cache, so populating it here — from the write
        // completion callback — is what publishes the frames. Doing it before
        // durability would let a reader or a checkpoint pick up a frame whose
        // bytes are not on disk yet. On write failure `res` is `Err`, so we
        // publish nothing.
        let coordination = self.coordination.clone();
        let on_complete = move |res: Result<i32, CompletionError>| {
            let Ok(bytes_written) = res else {
                return;
            };
            turso_assert!(
                bytes_written == total_len,
                "pwritev wrote unexpected number of bytes",
                { "bytes_written": bytes_written, "expected": total_len }
            );

            for (page, fid, _csum) in &page_frame_for_cb {
                page.set_wal_tag(*fid, epoch);
                coordination.cache_frame(page.get().id() as u64, *fid);
            }
        };

        let c = Completion::new_write(on_complete);
        group.add(&c);
        let _appended = file.pwritev(start_off, iovecs, c)?;

        // Advance the connection-private write cursor (max_frame / rolling
        // checksum / dirty) synchronously so a following batch in the same
        // flush chains onto the correct frame ids and checksum.
        //
        // These are optimistic in-memory bookkeeping fields, not durable state,
        // and they do not make the frame visible (visibility is the frame
        // cache, published from the completion callback above only after the
        // write succeeds). So advancing them before the write lands is safe:
        // if the write fails the transaction unwinds and `rollback()` restores
        // max_frame / last_checksum from the committed watermark and drops
        // cached frames above it; nothing is durable until a commit frame is
        // fsynced, and crash recovery rebuilds max_frame by scanning only
        // committed, checksum-valid frames. `dirty` is conservative — it only
        // forces an fsync before the next commit is reported durable.
        //
        // Must NOT block for durability here: the returned completion is awaited
        // by the caller's state machine (spill: `SpillState::WritingToWal`;
        // cacheflush: the collected completions). A synchronous drain would
        // deadlock a caller that drives I/O from a single-threaded event loop.
        if let Some((_, last_frame_id, last_checksum)) = page_frame_and_checksum.last() {
            self.dirty.store(true, Ordering::Release);
            self.set_last_checksum(*last_checksum);
            self.max_frame.store(*last_frame_id, Ordering::Release);
        }

        Ok(group.build())
    }

    fn rechain(&self) -> IOResultOr<()> {
        let mut rechaining = self.rechaining.lock();
        loop {
            let Some(r) = rechaining.as_mut() else {
                let from = self.rewritten.load(Ordering::Acquire);
                if from == 0 {
                    return Ok(IOResult::Done(()));
                }
                let before = from.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
                let snapshot = self.load_coordination_snapshot();
                let header = self.coordination.wal_header();
                // Frame 1 chains from the log's header and the frame after the last commit from
                // that commit; a frame between them holds its own checksum, read with the first
                // batch (frames before `from` were never written over, so theirs still chain).
                let (next, checksum) = if before == 0 {
                    (from, Some((header.checksum_1, header.checksum_2)))
                } else if before == snapshot.max_frame {
                    (from, Some(snapshot.last_checksum))
                } else {
                    (before, None)
                };
                *rechaining = Some(Rechain {
                    next,
                    last: self.max_frame.load(Ordering::Acquire),
                    checksum,
                    batch: None,
                });
                continue;
            };
            let frame_len = usize::try_from(self.page_size())
                .ok()
                .and_then(|page| page.checked_add(WAL_FRAME_HEADER_SIZE))
                .ok_or(LimboError::IntegerOverflow)?;
            match r.batch.take() {
                None if r.next > r.last => {
                    let checksum = r.checksum.ok_or_else(|| {
                        LimboError::InternalError("the log's frames were left unchained".into())
                    })?;
                    self.set_last_checksum(checksum);
                    self.rewritten.store(0, Ordering::Release);
                    *rechaining = None;
                    return Ok(IOResult::Done(()));
                }
                None => {
                    let frames = r
                        .last
                        .checked_sub(r.next)
                        .and_then(|n| n.checked_add(1))
                        .zip(u64::try_from(IOV_MAX).ok())
                        .map(|(left, most)| left.min(most))
                        .ok_or(LimboError::IntegerOverflow)?;
                    let len = usize::try_from(frames)
                        .ok()
                        .and_then(|frames| frames.checked_mul(frame_len))
                        .ok_or(LimboError::IntegerOverflow)?;
                    let offset = self.frame_offset(r.next);
                    let buf = Arc::new(Buffer::new_temporary(len));
                    let read = Completion::new_read(buf.clone(), move |res| match res {
                        Ok((_, n)) if usize::try_from(n).is_ok_and(|n| n == len) => None,
                        Ok((_, n)) => Some(CompletionError::ShortReadWalFrame {
                            offset,
                            expected: len,
                            actual: usize::try_from(n).unwrap_or(0),
                        }),
                        Err(_) => None,
                    });
                    let read = self.coordination.wal_file()?.pread(offset, read)?;
                    r.batch = Some(RechainBatch::Read(frames, buf, read));
                }
                Some(RechainBatch::Read(frames, buf, c)) => {
                    if !c.finished() {
                        r.batch = Some(RechainBatch::Read(frames, buf, c.clone()));
                        io_yield_one!(c);
                    }
                    if let Some(e) = c.get_error() {
                        *rechaining = None;
                        return Err(LimboError::CompletionError(e).into());
                    }
                    let header = self.coordination.wal_header();
                    for frame in buf.as_mut_slice().chunks_exact_mut(frame_len) {
                        r.checksum = Some(match r.checksum {
                            Some(prev) => recompute_wal_frame_checksum(frame, &header, prev),
                            None => {
                                let (held, _) = sqlite3_ondisk::parse_wal_frame_header(frame);
                                (held.checksum_1, held.checksum_2)
                            }
                        });
                    }
                    let write = self.coordination.wal_file()?.pwrite(
                        self.frame_offset(r.next),
                        buf,
                        Completion::new_write(|_| {}),
                    )?;
                    r.batch = Some(RechainBatch::Written(frames, write));
                }
                Some(RechainBatch::Written(frames, c)) => {
                    if !c.finished() {
                        r.batch = Some(RechainBatch::Written(frames, c.clone()));
                        io_yield_one!(c);
                    }
                    if let Some(e) = c.get_error() {
                        *rechaining = None;
                        return Err(LimboError::CompletionError(e).into());
                    }
                    r.next = r
                        .next
                        .checked_add(frames)
                        .ok_or(LimboError::IntegerOverflow)?;
                }
            }
        }
    }

    #[cfg(any(test, debug_assertions))]
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn set_io_context(&self, ctx: IOContext) {
        *self.io_ctx.write() = ctx;
    }

    fn update_max_frame(&self) {
        let new_max_frame = self.load_coordination_snapshot().max_frame;
        self.max_frame.store(new_max_frame, Ordering::Release);
    }

    fn frames_and_copied(&self) -> (u64, u64) {
        let segments = self.coordination.segments();
        std::iter::once(segments.current())
            .chain(segments.closing())
            .map(|segment| self.coordination.segment_snapshot(segment))
            .fold((0, 0), |(frames, copied), held| {
                (
                    held.max_frame.saturating_add(frames),
                    held.nbackfills.saturating_add(copied),
                )
            })
    }

    fn restart_wal(&self, result: &CheckpointResult) -> Result<()> {
        self.start_log_again(result)
    }

    fn truncate_wal(
        &self,
        result: &mut CheckpointResult,
        sync_type: FileSyncType,
    ) -> IOResultOr<()> {
        self.truncate_log(result, sync_type)
    }

    fn register_shared_pages(&self, shared: &SharedFile) {
        self.coordination.register_shared_pages(shared);
    }

    fn register_page_cache(&self, cache: Weak<RwLock<PageCache>>) {
        self.hold.register_page_cache(cache);
    }

    fn local_min_frame(&self) -> u64 {
        self.min_frame.load(Ordering::Acquire)
    }

    fn wal_prune_epoch(&self) -> u64 {
        self.coordination.wal_prune_epoch()
    }

    fn live_wal_state(&self) -> LiveWalState {
        Self::live_wal_state_in(self.coordination.as_ref())
    }

    fn is_frame_superseded(&self, page_id: u64, frame: FrameRef) -> bool {
        Self::is_frame_superseded_in(self.coordination.as_ref(), page_id, frame)
    }

    fn is_version_superseded_in_state(
        &self,
        state: &LiveWalState,
        page_id: u64,
        generation: u32,
        frame: u64,
    ) -> bool {
        Self::is_version_superseded_against(
            self.coordination.as_ref(),
            state,
            page_id,
            generation,
            frame,
        )
    }

    fn is_version_superseded(&self, page_id: u64, generation: u32, frame: u64) -> bool {
        let state = self.live_wal_state();
        self.is_version_superseded_in_state(&state, page_id, generation, frame)
    }

    fn is_file_page_superseded(&self, page_id: u64) -> bool {
        let state = Self::live_wal_state_in(self.coordination.as_ref());
        let has_unbackfilled = |seg: LiveSegmentState| {
            seg.max_frame > seg.nbackfills
                && self
                    .coordination
                    .find_frame(
                        seg.segment,
                        page_id,
                        seg.nbackfills.saturating_add(1),
                        seg.max_frame,
                        None,
                    )
                    .is_some()
        };
        has_unbackfilled(state.current) || state.closing.is_some_and(has_unbackfilled)
    }
}

impl WalFile {
    fn snapshot_live_wal_once(coordination: &dyn WalCoordination) -> (SegmentId, LiveWalState) {
        let segments = coordination.segments();
        let current_id = segments.current();
        let current_snap = coordination.segment_snapshot(current_id);
        let current = LiveSegmentState {
            segment: current_id,
            generation: current_snap.checkpoint_seq,
            max_frame: current_snap.max_frame,
            nbackfills: current_snap.nbackfills,
        };
        let closing = segments.closing().and_then(|closing_id| {
            let closing_snap = coordination.segment_snapshot(closing_id);
            if generation_is_older(current.generation, closing_snap.checkpoint_seq) {
                return None;
            }
            Some(LiveSegmentState {
                segment: closing_id,
                generation: closing_snap.checkpoint_seq,
                max_frame: closing_snap.max_frame,
                nbackfills: closing_snap.nbackfills,
            })
        });
        (current_id, LiveWalState { current, closing })
    }

    /// Snapshots the live WAL segments (current + optional closing, Decision 45) once for batch
    /// cache pruning without re-acquiring segment locks per page.
    fn live_wal_state_in(coordination: &dyn WalCoordination) -> LiveWalState {
        let (current_id, state) = Self::snapshot_live_wal_once(coordination);
        if coordination.segments().current() != current_id {
            Self::snapshot_live_wal_once(coordination).1
        } else {
            state
        }
    }

    /// Checks whether WAL version `(generation, frame)` for `page_id` is superseded against a
    /// pre-taken [`LiveWalState`] snapshot, checking both the current segment and any live closing
    /// segment (matching [`Self::is_frame_superseded_in`]).
    fn is_version_superseded_against(
        coordination: &dyn WalCoordination,
        state: &LiveWalState,
        page_id: u64,
        generation: u32,
        frame: u64,
    ) -> bool {
        if generation == state.current.generation {
            if frame <= state.current.nbackfills {
                return true;
            }
            if frame >= state.current.max_frame {
                return false;
            }
            return coordination
                .find_frame(
                    state.current.segment,
                    page_id,
                    frame.saturating_add(1),
                    state.current.max_frame,
                    None,
                )
                .is_some();
        }
        if let Some(closing) = state.closing {
            if generation == closing.generation {
                if frame <= closing.nbackfills {
                    return true;
                }
                if frame < closing.max_frame
                    && coordination
                        .find_frame(
                            closing.segment,
                            page_id,
                            frame.saturating_add(1),
                            closing.max_frame,
                            None,
                        )
                        .is_some()
                {
                    return true;
                }
                return state.current.max_frame > 0
                    && coordination
                        .find_frame(
                            state.current.segment,
                            page_id,
                            1,
                            state.current.max_frame,
                            None,
                        )
                        .is_some();
            }
        }
        !generation_is_older(state.current.generation, generation)
    }

    /// Checks whether committed frame `at` for `page_id` is already superseded by a newer
    /// committed frame or already backfilled into the database file.
    fn is_frame_superseded_in(
        coordination: &dyn WalCoordination,
        page_id: u64,
        at: FrameRef,
    ) -> bool {
        let current = coordination.current_segment();
        let current_snap = coordination.segment_snapshot(current);
        if at.segment != current {
            let closing_snap = coordination.segment_snapshot(at.segment);
            if at.frame <= closing_snap.nbackfills {
                return true;
            }
            if at.frame < closing_snap.max_frame
                && coordination
                    .find_frame(
                        at.segment,
                        page_id,
                        at.frame.saturating_add(1),
                        closing_snap.max_frame,
                        None,
                    )
                    .is_some()
            {
                return true;
            }
            return current_snap.max_frame > 0
                && coordination
                    .find_frame(current, page_id, 1, current_snap.max_frame, None)
                    .is_some();
        }
        if at.frame <= current_snap.nbackfills {
            return true;
        }
        if at.frame >= current_snap.max_frame {
            return false;
        }
        coordination
            .find_frame(
                current,
                page_id,
                at.frame.saturating_add(1),
                current_snap.max_frame,
                None,
            )
            .is_some()
    }
}

impl WalFile {
    #[cfg(host_shared_wal)]
    pub(crate) fn new_with_shared_coordination(
        io: Arc<dyn IO>,
        shared: Arc<SharedLog>,
        authority: Arc<MappedSharedWalCoordination>,
        _last_checksum_and_max_frame: ((u32, u32), u64),
        buffer_pool: Arc<BufferPool>,
    ) -> Self {
        let coordination: Arc<dyn WalCoordination> =
            Arc::new(ShmWalCoordination::new(shared, authority));
        let snapshot = coordination.load_snapshot();
        Self::new_with_coordination(
            io,
            coordination,
            (snapshot.last_checksum, snapshot.max_frame),
            buffer_pool,
        )
    }

    pub fn new(
        io: Arc<dyn IO>,
        shared: Arc<SharedLog>,
        (last_checksum, max_frame): ((u32, u32), u64),
        buffer_pool: Arc<BufferPool>,
    ) -> Self {
        let coordination: Arc<dyn WalCoordination> =
            Arc::new(InProcessWalCoordination::new(shared));
        Self::new_with_coordination(io, coordination, (last_checksum, max_frame), buffer_pool)
    }

    /// Construct a WAL using an explicit coordination backend.
    fn new_with_coordination(
        io: Arc<dyn IO>,
        coordination: Arc<dyn WalCoordination>,
        (last_checksum, max_frame): ((u32, u32), u64),
        buffer_pool: Arc<BufferPool>,
    ) -> Self {
        let now = io.current_time_monotonic();
        let hold = coordination.shared_wal_state().register_read();
        Self {
            io,
            coordination,
            // default to max frame in WAL, so that when we read schema we can read from WAL too if it's there.
            max_frame: AtomicU64::new(max_frame),
            ongoing_checkpoint: RwLock::new(OngoingCheckpoint {
                time: now,
                pending_writes: WriteBatch::new(),
                inflight_writes: Vec::new(),
                state: CheckpointState::Start,
                min_frame: 0,
                max_frame: 0,
                current_page: 0,
                pages_to_checkpoint: Vec::new(),
                inflight_reads: Vec::with_capacity(MAX_INFLIGHT_READS),
                segment: SegmentId::First,
                closing: None,
            }),
            buffer_pool,
            checkpoint_seq: AtomicU32::new(0),
            syncing: Arc::new(AtomicBool::new(false)),
            write_lock_held: AtomicBool::new(false),
            write_base: AtomicU64::new(0),
            vacuum_lock_guard: RwLock::new(None),
            min_frame: AtomicU64::new(0),
            transaction_count: AtomicU64::new(0),
            max_frame_read_lock_index: AtomicUsize::new(NO_LOCK_HELD),
            hold,
            closing_max_frame: AtomicU64::new(0),
            last_checksum: AtomicU64::new(pack_checksum(last_checksum)),
            checkpoint_guard: RwLock::new(None),
            io_ctx: RwLock::new(IOContext::default()),
            dirty: Arc::new(AtomicBool::new(false)),
            rewritten: AtomicU64::new(0),
            rechaining: Mutex::new(None),
            #[cfg(test)]
            layout_wal_frame_allocs: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn shared_ptr(&self) -> usize {
        self.coordination.shared_ptr()
    }

    #[cfg(all(
        test,
        feature = "fs",
        host_shared_wal,
        any(not(target_os = "windows"), feature = "experimental_win_iocp")
    ))]
    pub(crate) fn coordination_backend_name(&self) -> &'static str {
        self.coordination.backend_name()
    }

    #[cfg(all(
        test,
        feature = "fs",
        host_shared_wal,
        any(not(target_os = "windows"), feature = "experimental_win_iocp")
    ))]
    pub(crate) fn coordination_open_mode_name(&self) -> Option<&'static str> {
        self.coordination.open_mode_name()
    }

    fn with_shared<F, R>(&self, func: F) -> R
    where
        F: FnOnce(&WalFileShared) -> R,
    {
        let log = self.coordination.shared_wal_state();
        let guard = log.current().read();
        func(&guard)
    }

    fn page_size(&self) -> u32 {
        self.coordination.wal_header().page_size
    }

    fn frame_offset(&self, frame_id: u64) -> u64 {
        turso_assert_greater_than!(frame_id, 0, "Frame ID must be 1-based");
        let page_offset = (frame_id - 1) * (self.page_size() + WAL_FRAME_HEADER_SIZE as u32) as u64;
        WAL_HEADER_SIZE as u64 + page_offset
    }

    fn increment_checkpoint_epoch(&self) {
        let prev = self.coordination.bump_checkpoint_epoch();
        tracing::debug!("increment checkpoint epoch: prev={}", prev);
    }

    fn complete_append_frame(&self, page_id: u64, frame_id: u64, checksums: (u32, u32)) {
        self.dirty.store(true, Ordering::Release);
        self.set_last_checksum(checksums);
        self.max_frame.store(frame_id, Ordering::Release);
        self.coordination.cache_frame(page_id, frame_id);
    }

    /// Amphora: writes each page of `over` back over its frame, the frame this write transaction
    /// last wrote it to past the log's committed end (Amphora's `docs/design/store.md`, decision
    /// 30), frames next to each other in one write: a frame keeps its page, so the frame cache stays
    /// as it is. Their checksums no longer chain until the commit chains the frames again
    /// (`Wal::rechain`). The writes join `group`.
    fn write_over(
        &self,
        file: &Arc<dyn File>,
        header: &WalHeader,
        page_transform: &PageTransform,
        mut over: Vec<(u64, PageRef)>,
        group: &mut CompletionGroup,
    ) -> Result<()> {
        over.sort_unstable_by_key(|&(frame, _)| frame);
        let Some(&(first, _)) = over.first() else {
            return Ok(());
        };
        let epoch = self.coordination.checkpoint_epoch();
        let mut over = over.into_iter().peekable();
        while let Some((start, page)) = over.next() {
            let mut run = vec![(start, page)];
            let mut end = start;
            while let Some((frame, page)) =
                over.next_if(|&(frame, _)| end.checked_add(1) == Some(frame))
            {
                run.push((frame, page));
                end = frame;
            }
            let mut bufs = Vec::with_capacity(run.len());
            let mut len = 0usize;
            for (_, page) in &run {
                let page_number =
                    u32::try_from(page.get().id()).map_err(|_| LimboError::IntegerOverflow)?;
                let bytes = Self::prepare_unchained_frame(
                    &self.buffer_pool,
                    header,
                    page_number,
                    page.get_contents().as_ptr(),
                    page_transform,
                )?;
                len = len
                    .checked_add(bytes.len())
                    .ok_or(LimboError::IntegerOverflow)?;
                bufs.push(bytes);
            }
            // The pages are in the log again once their frames are written whole, as appended
            // frames' are.
            let c = Completion::new_write(move |res| {
                if res.is_ok_and(|n| usize::try_from(n).is_ok_and(|n| n == len)) {
                    for (frame, page) in &run {
                        page.set_wal_tag(*frame, epoch);
                    }
                }
            });
            group.add(&c);
            let _written = file.pwritev(self.frame_offset(start), bufs, c)?;
        }
        self.dirty.store(true, Ordering::Release);
        let was = self.rewritten.load(Ordering::Acquire);
        if was == 0 || first < was {
            self.rewritten.store(first, Ordering::Release);
        }
        Ok(())
    }

    /// Reset connection-private WAL state.
    fn reset_internal_states(&self) {
        self.ongoing_checkpoint.write().reset();
        self.syncing.store(false, Ordering::Release);
    }

    /// the WAL file has been truncated and we are writing the first
    /// frame since then. We need to ensure that the header is initialized.
    fn ensure_header_if_needed(&self, page_size: PageSize, sync_type: FileSyncType) -> Result<()> {
        let Some(c) = self.prepare_wal_start(page_size)? else {
            return Ok(());
        };
        self.io.wait_for_completion(c)?;
        let c = self.prepare_wal_finish(sync_type)?;
        self.io.wait_for_completion(c)?;
        Ok(())
    }

    #[aristo::intent("Checkpoint backfill copies a log frame into the main database file only after that frame is durable in the log, so a crash can never recover a database torn between persisted backfill pages and dropped log frames", id = "aristos:wal_checkpoint_backfill_crash_atomic", verify = "full", parent = "wal_protocol_correctness")]
    fn checkpoint_inner(
        &self,
        pager: &Pager,
        mode: CheckpointMode,
        lock_source: CheckpointLockSource,
        sync_mode: SyncMode,
    ) -> IOResultOr<CheckpointResult> {
        loop {
            let state = self.ongoing_checkpoint.read().state.clone();
            tracing::debug!(?state);
            match state {
                // Acquire the relevant exclusive locks and checkpoint_lock
                // so no other checkpointer can run. fsync WAL if there are unapplied frames.
                // Decide the largest frame we are allowed to back‑fill.
                CheckpointState::Start => {
                    // Decision 45's rule 1: the closing segment while there is one, the current
                    // one only once the closing one is reset.
                    let segments = self.coordination.segments();
                    let segment = segments.to_copy();
                    let closing = segments.closing();
                    {
                        let mut oc = self.ongoing_checkpoint.write();
                        oc.segment = segment;
                        oc.closing = closing;
                    }
                    let snapshot = self.coordination.segment_snapshot(segment);
                    let max_frame = snapshot.max_frame;
                    let nbackfills = snapshot.nbackfills;
                    tracing::debug!("shared_wal: max_frame={max_frame}, nbackfills={nbackfills}");
                    let needs_backfill = max_frame > nbackfills;
                    if closing.is_some() && !needs_backfill {
                        // Every frame of it is in a flushed file already (a backfill is published
                        // only after the file's sync), or it holds none.
                        self.coordination.closing_copied();
                        if mode.require_all_backfilled() {
                            match self.after_closing(mode)? {
                                Some(result) => return Ok(IOResult::Done(result)),
                                None => continue,
                            }
                        }
                    }
                    if matches!(lock_source, CheckpointLockSource::HeldByCaller)
                        && closing.is_none()
                    {
                        turso_assert!(
                            needs_backfill,
                            "held checkpoint-lock path requires WAL frames to backfill",
                            { "max_frame": max_frame, "nbackfills": nbackfills }
                        );
                    }
                    if !needs_backfill && !mode.should_restart_log() {
                        // there are no frames to copy over and we don't need to reset
                        // the log so we can return early success.
                        let mut result = CheckpointResult::new(max_frame, nbackfills, 0);
                        result.closing = closing;
                        return Ok(IOResult::Done(result));
                    }
                    // acquire the appropriate exclusive locks depending on the checkpoint mode
                    self.acquire_proper_checkpoint_guard(mode, lock_source, segment)?;
                    // The closing segment may have been reset, and the current one copied by
                    // another pass, while this one waited for its locks: a pass copies the
                    // segment rule 1 names with them held, or none.
                    let held = self.coordination.segments();
                    if held.to_copy() != segment || held.closing() != closing {
                        return Err(LimboError::Busy.into());
                    }
                    let mut max_frame = self.determine_max_safe_checkpoint_frame(segment);
                    let nbackfills = self.coordination.segment_snapshot(segment).nbackfills;

                    if let CheckpointMode::Truncate {
                        upper_bound_inclusive: Some(upper_bound),
                    } = mode
                    {
                        if closing.is_none() && max_frame > upper_bound {
                            tracing::debug!(
                                "abort checkpoint because latest frame in WAL is greater than upper_bound in TRUNCATE mode: {max_frame} != {upper_bound}"
                            );
                            return Err(LimboError::Busy.into());
                        }
                    }
                    // The bound is the current segment's flushes: a closing segment's frames are
                    // all durable, flushed before its switch (decision 45).
                    if let CheckpointMode::Passive {
                        upper_bound_inclusive: Some(upper_bound),
                    } = mode
                    {
                        if closing.is_none() {
                            max_frame = max_frame.min(upper_bound);
                        }
                    }

                    {
                        let mut oc = self.ongoing_checkpoint.write();
                        oc.max_frame = max_frame;
                        oc.min_frame = nbackfills + 1;
                    }
                    let (oc_min_frame, oc_max_frame) = {
                        let oc = self.ongoing_checkpoint.read();
                        (oc.min_frame, oc.max_frame)
                    };
                    // A closing segment's frames are in this process's own scan of its file: no
                    // process appends to it.
                    if closing.is_none() {
                        self.coordination.ensure_local_frame_cache_covers(
                            &self.io,
                            WalSnapshot {
                                max_frame: oc_max_frame,
                                ..self.load_coordination_snapshot()
                            },
                        )?;
                    }
                    tracing::debug!(
                        "checkpoint_inner::Start: min_frame={oc_min_frame}, max_frame={oc_max_frame}"
                    );
                    let mut to_checkpoint = if oc_max_frame < oc_min_frame {
                        Vec::new()
                    } else {
                        self.coordination
                            .iter_segment_frames(segment, oc_min_frame, oc_max_frame)
                    };
                    // sort by frame_id for read locality
                    to_checkpoint.sort_unstable_by_key(|a| (a.1, a.0));
                    // Every frame we are about to backfill must be durable in
                    // the WAL before it may be copied into the database file:
                    // commits under synchronous=NORMAL do not fsync the WAL,
                    // so the checkpoint owes that fsync itself. The barrier is
                    // issued after the frame range is fixed (under the
                    // checkpoint locks), so it covers exactly the frames that
                    // will be backfilled. Skipped only under synchronous=OFF,
                    // which forgoes crash durability entirely.
                    // Amphora: and for frames a flush already made durable (`durable_through`).
                    let needs_wal_sync = !to_checkpoint.is_empty()
                        && sync_mode != SyncMode::Off
                        && (closing.is_some() || !self.coordination.durable_through(oc_max_frame));
                    {
                        let mut oc = self.ongoing_checkpoint.write();
                        oc.pages_to_checkpoint = to_checkpoint;
                        oc.current_page = 0;
                        oc.inflight_writes.clear();
                        oc.inflight_reads.clear();
                        oc.state = if needs_wal_sync {
                            CheckpointState::SyncWal
                        } else {
                            CheckpointState::Processing
                        };
                        oc.time = self.io.current_time_monotonic();
                    }
                    tracing::trace!(
                        "checkpoint_start(min_frame={}, max_frame={})",
                        oc_min_frame,
                        oc_max_frame,
                    );
                }
                // Durability barrier: fsync the WAL so every frame selected
                // for backfill is on stable storage before any of them is
                // copied into the database file. Without it, a crash during
                // the backfill could persist some DB pages while recovery
                // drops the unsynced WAL tail — a torn database that matches
                // no committed prefix.
                CheckpointState::SyncWal => {
                    let (segment, closing) = {
                        let oc = self.ongoing_checkpoint.read();
                        (oc.segment, oc.closing)
                    };
                    let c = if closing.is_some() {
                        self.coordination
                            .segment_file(segment)?
                            .sync(Completion::new_sync(|_| {}), pager.get_sync_type())?
                    } else {
                        self.sync(pager.get_sync_type())?
                    };
                    self.ongoing_checkpoint.write().state = CheckpointState::Processing;
                    io_yield_one!(c);
                }
                // For locality, reading is ordered by frame ID, and writing ordered by page ID.
                // the more consecutive page ID's that we submit together, the fewer overall
                // write/writev syscalls made. All I/O during checkpointing is now in a single step
                // to prevent serialization, and we try to issue reads and flush batches concurrently
                // if at all possible, at the cost of some batching potential.
                CheckpointState::Processing => {
                    // Gather I/O completions using a completion group
                    let mut nr_completions: usize = 0;
                    let mut group = CompletionGroup::new(|_| {});
                    let mut ongoing_chkpt = self.ongoing_checkpoint.write();

                    // Check and clean any completed writes from pending flush
                    if ongoing_chkpt.process_inflight_writes() {
                        tracing::trace!("Completed a write batch");
                    }
                    // Process completed reads into current batch
                    if ongoing_chkpt.process_pending_reads()? {
                        tracing::trace!("Drained reads into batch");
                    }
                    if let Some(e) = ongoing_chkpt.first_write_error() {
                        mark_unlikely();
                        // cancel everything still in-flight to avoid leaks
                        let to_cancel: Vec<Completion> = ongoing_chkpt
                            .inflight_reads
                            .iter()
                            .map(|r| r.completion.clone())
                            .collect();
                        pager.io.cancel(&to_cancel)?;
                        pager.io.drain_completions(&to_cancel)?;
                        return Err(LimboError::CompletionError(e).into());
                    }
                    let (segment, closing) = (ongoing_chkpt.segment, ongoing_chkpt.closing);
                    let epoch = self.coordination.checkpoint_epoch();
                    let header = self.coordination.segment_header(segment);
                    // Issue reads until we hit limits
                    'inner: while ongoing_chkpt.should_issue_reads() {
                        let (page_id, target_frame) = {
                            ongoing_chkpt.pages_to_checkpoint[ongoing_chkpt.current_page as usize]
                        };
                        // The page cache keys a page by its frame in the current segment: frame
                        // numbers start again in each, so a closing pass reads its own frames.
                        let cached = if closing.is_some() {
                            None
                        } else {
                            pager.cache_get_for_checkpoint(page_id as usize, target_frame, epoch)?
                        };
                        if let Some(cached_page) = cached {
                            let buffer = cached_page
                                .get_contents()
                                .buffer()
                                .expect("buffer missing")
                                .clone();
                            {
                                ongoing_chkpt
                                    .pending_writes
                                    .insert(page_id as usize, buffer);
                                // signify that a cached page was used, so it can be unpinned
                                let current = ongoing_chkpt.current_page as usize;
                                ongoing_chkpt.pages_to_checkpoint[current] =
                                    (page_id, target_frame);
                                ongoing_chkpt.current_page += 1;
                            }
                            continue 'inner;
                        }
                        // Amphora: the pages of a record (in order, as sorted by frame) are read
                        // with one read of it.
                        if self.holds_segment_record(segment, &header, target_frame) {
                            let current = usize::try_from(ongoing_chkpt.current_page)
                                .map_err(|_| LimboError::IntegerOverflow)?;
                            let room = MAX_INFLIGHT_READS
                                .saturating_sub(ongoing_chkpt.inflight_reads.len())
                                .max(1);
                            let run = ongoing_chkpt
                                .pages_to_checkpoint
                                .get(current..)
                                .unwrap_or_default()
                                .iter()
                                .take_while(|(_, frame)| *frame == target_frame)
                                .take(room)
                                .map(|(page, _)| {
                                    usize::try_from(*page).map_err(|_| LimboError::IntegerOverflow)
                                })
                                .collect::<Result<Vec<usize>>>()?;
                            let reads = self.issue_record_reads(
                                segment,
                                target_frame,
                                &run,
                                &header,
                                &mut group,
                            )?;
                            nr_completions = nr_completions
                                .checked_add(1)
                                .ok_or(LimboError::IntegerOverflow)?;
                            let taken = u64::try_from(reads.len())
                                .map_err(|_| LimboError::IntegerOverflow)?;
                            ongoing_chkpt.current_page = ongoing_chkpt
                                .current_page
                                .checked_add(taken)
                                .ok_or(LimboError::IntegerOverflow)?;
                            ongoing_chkpt.inflight_reads.extend(reads);
                            continue 'inner;
                        }
                        // Issue read if page wasn't found in the page cache or doesnt meet
                        // the frame requirements
                        let inflight = self.issue_wal_read_into_buffer(
                            segment,
                            page_id as usize,
                            target_frame,
                            &mut group,
                        )?;
                        nr_completions += 1;
                        ongoing_chkpt.inflight_reads.push(inflight);
                        ongoing_chkpt.current_page += 1;
                    }

                    // Start a write if batch is ready and we're not at write limit
                    let should_flush = ongoing_chkpt.inflight_writes.len() < MAX_INFLIGHT_WRITES
                        && ongoing_chkpt.should_flush_batch();
                    if should_flush {
                        let batch_map = ongoing_chkpt.pending_writes.take();
                        if !batch_map.is_empty() {
                            let new_write = InflightWriteBatch::new();
                            nr_completions += write_pages_vectored(
                                pager,
                                batch_map,
                                new_write.done.clone(),
                                new_write.err.clone(),
                                &mut group,
                            )?;
                            ongoing_chkpt.inflight_writes.push(new_write);
                        }
                    }
                    if nr_completions > 0 {
                        io_yield_one!(group.build());
                    } else if ongoing_chkpt.complete() {
                        ongoing_chkpt.state = CheckpointState::DetermineResult;
                    } else {
                        // This should be impossible now so we treat it as logic error.
                        mark_unlikely();
                        return Err(LimboError::InternalError(
                            "checkpoint stuck: no inflight completions but not complete".into(),
                        )
                        .into());
                    }
                }
                // All eligible frames copied to the db file.
                // Compute checkpoint result.
                CheckpointState::DetermineResult => {
                    let mut ongoing_chkpt = self.ongoing_checkpoint.write();
                    turso_assert!(
                        ongoing_chkpt.complete(),
                        "checkpoint pending flush must have finished"
                    );
                    let (segment, closing) = (ongoing_chkpt.segment, ongoing_chkpt.closing);
                    let wal_max_frame = self.coordination.segment_snapshot(segment).max_frame;
                    let wal_total_backfilled = ongoing_chkpt.max_frame;
                    // Record two num pages fields to return as checkpoint result to caller.
                    // Ref: pnLog, pnCkpt on https://www.sqlite.org/c3ref/wal_checkpoint_v2.html

                    // the total # of frames we actually backfilled
                    let wal_checkpoint_backfilled =
                        wal_total_backfilled.saturating_sub(ongoing_chkpt.min_frame - 1);

                    let mut checkpoint_result = CheckpointResult::new(
                        wal_max_frame,
                        wal_total_backfilled,
                        wal_checkpoint_backfilled,
                    );
                    checkpoint_result.closing = closing;
                    tracing::debug!("checkpoint_result={:?}, mode={:?}", checkpoint_result, mode);
                    if mode.require_all_backfilled() && !checkpoint_result.everything_backfilled() {
                        return Err(LimboError::Busy.into());
                    }
                    // The closing segment's frames are a part of the log, the older one: the rest
                    // is the current segment's, copied once the file that holds these is synced
                    // (decision 45's rule 1).
                    if closing.is_some() && mode.require_all_backfilled() {
                        ongoing_chkpt.state = CheckpointState::ClosingCopied {
                            backfilled: wal_total_backfilled,
                            synced: wal_checkpoint_backfilled == 0 || sync_mode == SyncMode::Off,
                        };
                        continue;
                    }
                    if mode.should_restart_log() {
                        turso_assert!(
                            self.checkpoint_guard
                                .read()
                                .as_ref()
                                .is_some_and(CheckpointLocks::holds_writer),
                            "We must hold writer and checkpoint locks to restart the log",
                            { "checkpoint_guard": *self.checkpoint_guard.read() }
                        );
                        self.read_from_file();
                    }
                    ongoing_chkpt.state = CheckpointState::Finalize {
                        checkpoint_result: Some(checkpoint_result),
                    };
                }
                CheckpointState::ClosingCopied { backfilled, synced } => {
                    if !synced {
                        let c = pager
                            .db_file
                            .sync(Completion::new_sync(|_| {}), pager.get_sync_type())?;
                        self.ongoing_checkpoint.write().state = CheckpointState::ClosingCopied {
                            backfilled,
                            synced: true,
                        };
                        io_yield_one!(c);
                    }
                    self.publish_backfill(backfilled);
                    self.increment_checkpoint_epoch();
                    self.ongoing_checkpoint.write().reset();
                    if let Some(result) = self.after_closing(mode)? {
                        return Ok(IOResult::Done(result));
                    }
                }
                CheckpointState::Finalize { .. } => {
                    // NOTE: For TRUNCATE mode, WAL truncation is NOT done here.
                    // It is deferred to pager.rs after the DB file has been synced,
                    // at which point it calls truncate_wal().
                    // This ensures data durability: if a crash occurs after WAL truncation
                    // but before DB sync, the data would be lost. By truncating the WAL
                    // only after the DB is safely synced, we guarantee recoverability.
                    let mut checkpoint_result = {
                        let mut oc = self.ongoing_checkpoint.write();
                        let CheckpointState::Finalize {
                            checkpoint_result, ..
                        } = &mut oc.state
                        else {
                            panic!("unexpected state");
                        };
                        checkpoint_result.take().unwrap()
                    };
                    // increment wal epoch to ensure no stale pages are used for backfilling
                    self.increment_checkpoint_epoch();

                    tracing::debug!("checkpoint_result={:?}", checkpoint_result);
                    // we cannot truncate the db file here because we are currently inside a
                    // mut borrow of pager.wal, and accessing the header will attempt a borrow
                    // during 'read_page', so the caller will use the result to determine if:
                    // a. the max frame == num wal frames (everything backfilled)
                    // b. the max frame > 0 (we have something to truncate)
                    if checkpoint_result.should_truncate()
                        || checkpoint_result.wal_checkpoint_backfilled > 0
                    {
                        // Backfilled frames are not globally durable until
                        // the pager syncs the DB file and publishes
                        // nbackfills. Keep the checkpoint guard through that
                        // tail so another writer cannot restart the WAL
                        // generation underneath a pending publish.
                        checkpoint_result.maybe_guard = self.checkpoint_guard.write().take();
                    } else {
                        let _ = self.checkpoint_guard.write().take();
                    }
                    {
                        let mut oc = self.ongoing_checkpoint.write();
                        oc.inflight_writes.clear();
                        oc.pending_writes.clear();
                        oc.pages_to_checkpoint.clear();
                        oc.current_page = 0;
                    }
                    let oc_time = self.ongoing_checkpoint.read().time;
                    tracing::debug!(
                        "total time spent checkpointing: {:?}",
                        self.io
                            .current_time_monotonic()
                            .duration_since(oc_time)
                            .as_millis()
                    );
                    self.ongoing_checkpoint.write().state = CheckpointState::Start;
                    return Ok(IOResult::Done(checkpoint_result));
                }
            }
        }
    }

    /// The closing segment is copied, in a checkpoint of the whole log: None when it is reset and
    /// the current one's pass is next. A read that counts on it yet looked into the log before the
    /// switch, so no frame after it may reach the file ([`Segments::to_copy`]): Busy where one waits
    /// there, or where the log can't start again for that read. A FULL with none after it has the
    /// whole log in the file.
    fn after_closing(&self, mode: CheckpointMode) -> Result<Option<CheckpointResult>> {
        let segments = self.coordination.segments();
        if segments.closing().is_none() {
            return Ok(None);
        }
        let current = self.coordination.segment_snapshot(segments.current());
        let copied = current.max_frame == current.nbackfills;
        if !copied || mode.should_restart_log() {
            return Err(LimboError::Busy);
        }
        let _ = self.checkpoint_guard.write().take();
        Ok(Some(CheckpointResult::new(
            current.max_frame,
            current.nbackfills,
            0,
        )))
    }

    /// Coordinate what the maximum safe frame is for us to backfill when checkpointing.
    /// We can never backfill a frame with a higher number than any reader's read mark,
    /// because we might overwrite content the reader is reading from the database file.
    ///
    /// A checkpoint must never overwrite a page in the main DB file if some
    /// active reader might still need to read that page from the WAL.
    /// Concretely: the checkpoint may only copy frames `<= aReadMark[k]` for
    /// every in-use reader slot `k > 0`.
    ///
    /// `read_locks[0]` is special: readers holding slot 0 ignore the WAL entirely
    /// (they read only the DB file). Its value is a placeholder and does not
    /// constrain `mxSafeFrame`.
    ///
    /// For each slot 1..N:
    /// - If we can acquire the write lock (slot is free):
    ///   - Slot 1: Set to mxSafeFrame (allowing new readers to see up to this point)
    ///   - Slots 2+: Set to READMARK_NOT_USED (freeing the slot)
    /// - If we cannot acquire the lock (SQLITE_BUSY):
    ///   - Lower mxSafeFrame to that reader's mark
    ///   - In PASSIVE mode: Already have no busy handler, continue scanning
    ///   - In FULL/RESTART/TRUNCATE: Disable busy handler for remaining slots
    ///
    /// Locking behavior:
    /// - PASSIVE: Never waits, no busy handler (xBusy==NULL)
    /// - FULL/RESTART/TRUNCATE: May wait via busy handler, but after first BUSY,
    ///   switches to non-blocking for remaining slots
    ///
    /// We never modify slot values while a reader holds that slot's lock.
    /// TOOD: implement proper BUSY handling behavior
    fn determine_max_safe_checkpoint_frame(&self, segment: SegmentId) -> u64 {
        self.coordination.determine_max_safe_checkpoint_frame(
            segment,
            self.coordination.segment_snapshot(segment).max_frame,
        )
    }

    /// The writer's switch before its first frame (decision 45), where SQLite's writer restarts the
    /// log ("the next writer will restart the log file from the beginning"): once every frame of the
    /// current segment is in the file, the writer appends to the free one, and no read waits or is
    /// waited for. The caller holds the write lock and reads the log's last commit, all of it in the
    /// file, so its read goes on from the file and counts on the segment it writes. Nothing while the
    /// other segment closes: the writer appends on.
    fn switch_before_write(&self) -> Result<()> {
        let snapshot = self.load_coordination_snapshot();
        if snapshot.nbackfills == 0 || snapshot.max_frame != snapshot.nbackfills {
            return Ok(());
        }
        let held = self.connection_state().read_guard;
        let Some(segment) = self.coordination.switch(self.io.as_ref(), held)? else {
            return Ok(());
        };
        let snapshot = self.load_coordination_snapshot();
        if held.read_mark().is_some_and(|(read, _)| read == segment) {
            // A multi-process log is its one segment: the read's mark is on it already.
            self.install_connection_state(WalConnectionState::new(snapshot, held));
            self.increment_checkpoint_epoch();
            return Ok(());
        }
        let Some((guard, span)) = self.coordination.try_begin_read_tx(snapshot) else {
            return Err(LimboError::BusySnapshot);
        };
        let left = self.hold.move_to(guard, span);
        self.closing_max_frame.store(0, Ordering::Release);
        self.install_connection_state(WalConnectionState::new(snapshot, guard));
        if let Some((guard, span)) = left {
            self.coordination.end_read_tx(guard, span);
        }
        Ok(())
    }

    /// Every frame of the log is in the file, where this connection now reads (a checkpoint's, with
    /// no read of its own under way, or VACUUM's): a view of its own from before would read pages
    /// older than the file's.
    fn read_from_file(&self) {
        let snapshot = self.load_coordination_snapshot();
        self.set_last_checksum(snapshot.last_checksum);
        self.max_frame.store(snapshot.max_frame, Ordering::Release);
        self.min_frame
            .store(snapshot.max_frame.saturating_add(1), Ordering::Release);
        self.closing_max_frame.store(0, Ordering::Release);
        self.checkpoint_seq
            .store(snapshot.checkpoint_seq, Ordering::Release);
    }

    /// The end of a RESTART's or TRUNCATE's copy, the file synced: its backfill is published, and
    /// the log switches to its free segment (decision 45), so that the next writer starts a segment
    /// from its first frame. Busy while a read is in the log, as SQLite answers one ("blocks (calls
    /// the busy-handler callback) until all readers are reading from the database file only",
    /// sqlite.org/c3ref/wal_checkpoint_v2.html); what was copied stays copied.
    fn start_log_again(&self, result: &CheckpointResult) -> Result<()> {
        if result.wal_max_frame == 0 {
            return Ok(());
        }
        self.coordination
            .publish_backfill(result.wal_total_backfilled);
        if self.coordination.switch_unread(self.io.as_ref())?.is_none() {
            return Err(LimboError::Busy);
        }
        self.read_from_file();
        Ok(())
    }

    /// TRUNCATE's end, after the DB file's sync: the log starts again, then both its files are cut to
    /// nothing ("it also truncates the log file to zero bytes just prior to a successful return"),
    /// each cut synced, the file with the older header first ([`LogCut`]).
    #[aristo::intent("WAL truncate is atomic: no committed frame can be observed lost across the truncate operation\n", id = "aristos:wal_truncate_atomic_under_concurrent_writers", verify = "full", parent = "wal_protocol_correctness")]
    fn truncate_log(
        &self,
        result: &mut CheckpointResult,
        sync_type: FileSyncType,
    ) -> IOResultOr<()> {
        loop {
            match result.cut {
                LogCut::Asked => {
                    if result.wal_max_frame > 0 {
                        self.coordination
                            .publish_backfill(result.wal_total_backfilled);
                    }
                    if result.wal_max_frame > 0
                        && self.coordination.restart_unmarked(self.io.as_ref())?
                    {
                        self.read_from_file();
                    } else {
                        self.start_log_again(result)?;
                    }
                    // A segment switched to has its header written by its first commit: until then
                    // its file holds the older one, of its life before.
                    let current = self.coordination.current_segment();
                    let older = if self.coordination.wal_is_initialized() {
                        current.other()
                    } else {
                        current
                    };
                    let _current_file = self.coordination.prepare_truncate()?;
                    // after truncation - there will be nothing in the WAL
                    result.wal_max_frame = 0;
                    result.wal_total_backfilled = 0;
                    result.cut = LogCut::Truncate {
                        segment: older,
                        last: false,
                    };
                }
                LogCut::Truncate { segment, last } => {
                    let file = self
                        .coordination
                        .shared_wal_state()
                        .segment(segment)
                        .read()
                        .runtime
                        .file
                        .clone();
                    // Nothing to cut in a segment never switched to, nor in one cut already.
                    let file =
                        file.filter(|file| last || file.size().map_or(true, |size| size > 0));
                    let Some(file) = file else {
                        result.cut = Self::after_cut(segment, last);
                        continue;
                    };
                    let c = file.truncate(
                        0,
                        Completion::new_trunc(move |res| match res {
                            Err(err) => tracing::debug!("WAL truncate failed: {err}"),
                            Ok(_) => tracing::trace!("WAL file truncated to 0 B"),
                        }),
                    )?;
                    result.cut = LogCut::Sync { segment, last };
                    io_yield_one!(c);
                }
                LogCut::Sync { segment, last } => {
                    let c = self.coordination.segment_file(segment)?.sync(
                        Completion::new_sync(move |res| match res {
                            Err(err) => tracing::debug!("WAL sync failed: {err}"),
                            Ok(_) => tracing::trace!("WAL file synced after truncation"),
                        }),
                        sync_type,
                    )?;
                    result.cut = Self::after_cut(segment, last);
                    io_yield_one!(c);
                }
                LogCut::Cut => {
                    // This checkpoint's own read mark 0 is on the segment it copied: it goes where the
                    // log is now, unless a read of the file alone began there, and the log stays there.
                    let current = self.coordination.current_segment();
                    let unread = result
                        .maybe_guard
                        .as_mut()
                        .is_none_or(|guard| guard.move_to(current).is_ok());
                    if unread {
                        self.coordination.start_first(self.io.as_ref())?;
                        self.read_from_file();
                    }
                    result.cut = LogCut::Done;
                }
                LogCut::Done => return Ok(IOResult::Done(())),
            }
        }
    }

    fn after_cut(segment: SegmentId, last: bool) -> LogCut {
        if last {
            LogCut::Cut
        } else {
            LogCut::Truncate {
                segment: segment.other(),
                last: true,
            }
        }
    }

    fn acquire_proper_checkpoint_guard(
        &self,
        mode: CheckpointMode,
        lock_source: CheckpointLockSource,
        segment: SegmentId,
    ) -> Result<()> {
        let needs_new_guard = {
            let mut guard = self.checkpoint_guard.write();
            let fits = guard
                .as_ref()
                .is_some_and(|held| held.holds_writer() == mode.require_all_backfilled());
            match &mut *guard {
                Some(held) if fits && held.segment != segment => {
                    held.move_to(segment)?;
                    false
                }
                _ => !fits,
            }
        };
        if needs_new_guard {
            // Drop any existing guard
            if self.checkpoint_guard.read().is_some() {
                let _ = self.checkpoint_guard.write().take();
            }
            let guard = match lock_source {
                CheckpointLockSource::Acquire => {
                    CheckpointLocks::new(self.coordination.clone(), mode, segment)?
                }
                CheckpointLockSource::HeldByCaller => {
                    CheckpointLocks::from_held_vacuum_checkpoint_lock(
                        self.coordination.clone(),
                        segment,
                    )?
                }
            };
            *self.checkpoint_guard.write() = Some(guard);
        }
        Ok(())
    }

    /// Starts reading a frame's page body for the checkpoint. The read is
    /// added to `group` before it is submitted.
    fn issue_wal_read_into_buffer(
        &self,
        segment: SegmentId,
        page_id: usize,
        frame_id: u64,
        group: &mut CompletionGroup,
    ) -> Result<InflightRead> {
        let offset = self.frame_offset(frame_id);
        let buf_slot = Arc::new(SpinLock::new(None));
        tracing::debug!(
            "Issuing WAL read: page_id={}, frame_id={}, offset={}",
            page_id,
            frame_id,
            offset
        );

        let complete = {
            let buf_slot = buf_slot.clone();
            Box::new(move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
                let Ok((buf, read)) = res else {
                    return None;
                };
                let buf_len = buf.len();
                turso_assert!(
                    read == buf_len as i32,
                    "read bytes does not match expected buffer length",
                    { "read": read, "expected": buf_len, "frame_id": frame_id }
                );
                *buf_slot.lock() = Some(buf);
                None
            })
        };
        // schedule read of the page payload
        let file = self.coordination.segment_file(segment)?;
        let c = begin_read_wal_frame(
            file.as_ref(),
            offset + WAL_FRAME_HEADER_SIZE as u64,
            self.buffer_pool.clone(),
            complete,
            page_id,
            &self.io_ctx.read(),
            Some(group),
        )?;

        Ok(InflightRead {
            completion: c,
            page_id,
            buf: buf_slot,
        })
    }

    /// MVCC helper: check if WAL state changed and refresh local snapshot without starting a read tx.
    /// FIXME: this isn't TOCTOU safe because we're not taking WAL read locks.
    ///
    /// No-op while this connection holds a read guard: an active read tx pinned the
    /// connection's WAL view, and an MVCC transaction's `read_mark` was captured from it.
    /// Advancing `max_frame` here would let the transaction's B-tree reads see pages a
    /// passive checkpoint materialized after its snapshot, leaking later commits into it.
    /// The guard also keeps everything at-or-below the pinned view immutable, so the page
    /// cache stays valid and needs no invalidation.
    pub fn mvcc_refresh_if_db_changed(&self) -> bool {
        if self.max_frame_read_lock_index.load(Ordering::Acquire) != NO_LOCK_HELD {
            return false;
        }
        let snapshot = self.load_coordination_snapshot();
        let local_state = self.connection_state();
        let changed = self.db_changed_against(snapshot, local_state);
        if changed {
            self.install_connection_state(local_state.with_snapshot(snapshot));
        }
        changed
    }
}

#[cfg(host_shared_wal)]
fn read_exact_bytes_from_file(
    io: &Arc<dyn IO>,
    file: &Arc<dyn File>,
    offset: u64,
    len: usize,
) -> Result<Option<Vec<u8>>> {
    let read_buf = Arc::new(Buffer::new_temporary(len));
    let bytes_read = Arc::new(AtomicUsize::new(usize::MAX));
    let c = file.pread(
        offset,
        Completion::new_read(read_buf.clone(), {
            let bytes_read = bytes_read.clone();
            Box::new(move |res| {
                if let Ok((_buf, count)) = res {
                    bytes_read.store(count as usize, Ordering::Release);
                }
                None
            })
        }),
    )?;
    io.wait_for_completion(c)?;
    if bytes_read.load(Ordering::Acquire) != len {
        return Ok(None);
    }
    Ok(Some(read_buf.as_slice()[..len].to_vec()))
}

#[cfg(host_shared_wal)]
fn read_validated_wal_header_from_file(
    io: &Arc<dyn IO>,
    file: &Arc<dyn File>,
) -> Result<Option<WalHeader>> {
    let Some(bytes) = read_exact_bytes_from_file(io, file, 0, WAL_HEADER_SIZE)? else {
        return Ok(None);
    };
    let header = WalHeader {
        magic: u32::from_be_bytes(bytes[0..4].try_into().unwrap()),
        file_format: u32::from_be_bytes(bytes[4..8].try_into().unwrap()),
        page_size: u32::from_be_bytes(bytes[8..12].try_into().unwrap()),
        checkpoint_seq: u32::from_be_bytes(bytes[12..16].try_into().unwrap()),
        salt_1: u32::from_be_bytes(bytes[16..20].try_into().unwrap()),
        salt_2: u32::from_be_bytes(bytes[20..24].try_into().unwrap()),
        checksum_1: u32::from_be_bytes(bytes[24..28].try_into().unwrap()),
        checksum_2: u32::from_be_bytes(bytes[28..32].try_into().unwrap()),
    };
    if !matches!(header.magic, WAL_MAGIC_LE | WAL_MAGIC_BE) {
        return Ok(None);
    }
    if PageSize::new(header.page_size).is_none() {
        return Ok(None);
    }
    let use_native_endian = cfg!(target_endian = "big") == ((header.magic & 1) != 0);
    let calc = checksum_wal(
        &bytes[..WAL_HEADER_SIZE - 8],
        &header,
        (0, 0),
        use_native_endian,
    );
    if calc != (header.checksum_1, header.checksum_2) {
        return Ok(None);
    }
    Ok(Some(header))
}

#[cfg(host_shared_wal)]
fn wal_header_matches_authority_snapshot(
    wal_header: WalHeader,
    snapshot: SharedWalCoordinationHeader,
) -> bool {
    wal_header.page_size == snapshot.page_size
        && wal_header.checkpoint_seq == snapshot.checkpoint_seq
        && wal_header.salt_1 == snapshot.salt_1
        && wal_header.salt_2 == snapshot.salt_2
}

pub(crate) fn database_identity_from_header_bytes(header_bytes: &[u8]) -> Result<(u32, u32)> {
    if header_bytes.len() < DatabaseHeader::SIZE {
        return Err(LimboError::Corrupt(format!(
            "database header must be at least {} bytes, got {}",
            DatabaseHeader::SIZE,
            header_bytes.len()
        )));
    }
    if header_bytes[0..16] != *b"SQLite format 3\0" {
        return Err(LimboError::Corrupt("database header magic mismatch".into()));
    }
    let db_size_pages = u32::from_be_bytes(header_bytes[28..32].try_into().unwrap());
    let header_crc32c = crc32c::crc32c(&header_bytes[..DatabaseHeader::SIZE]);
    Ok((db_size_pages, header_crc32c))
}

fn read_database_identity_from_storage(
    io: &Arc<dyn IO>,
    db_file: &Arc<dyn DatabaseStorage>,
) -> Result<Option<(u32, u32)>> {
    let read_buf = Arc::new(Buffer::new_temporary(PageSize::MIN as usize));
    let bytes_read = Arc::new(AtomicUsize::new(usize::MAX));
    let c = db_file.read_header(Completion::new_read(read_buf.clone(), {
        let bytes_read = bytes_read.clone();
        Box::new(move |res| {
            if let Ok((_buf, count)) = res {
                bytes_read.store(count as usize, Ordering::Release);
            }
            None
        })
    }))?;
    io.wait_for_completion(c)?;
    if bytes_read.load(Ordering::Acquire) < DatabaseHeader::SIZE {
        return Ok(None);
    }
    Ok(Some(database_identity_from_header_bytes(
        &read_buf.as_slice()[..DatabaseHeader::SIZE],
    )?))
}

#[cfg(all(test, host_shared_wal))]
fn read_database_identity_from_file_path(
    io: &Arc<dyn IO>,
    wal_path: &str,
) -> Result<Option<(u32, u32)>> {
    let db_path = wal_path
        .strip_suffix("-wal")
        .unwrap_or(wal_path)
        .to_string();
    let file = match io.open_file(&db_path, crate::OpenFlags::None, false) {
        Ok(file) => file,
        Err(LimboError::CompletionError(CompletionError::IOError(
            std::io::ErrorKind::NotFound,
            _,
        ))) => return Ok(None),
        Err(err) => return Err(err),
    };
    let Some(bytes) = read_exact_bytes_from_file(io, &file, 0, DatabaseHeader::SIZE)? else {
        return Ok(None);
    };
    Ok(Some(database_identity_from_header_bytes(&bytes)?))
}

#[cfg(host_shared_wal)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthoritySnapshotValidation {
    Trusted,
    RebuildFromDisk(AuthoritySnapshotRebuildReason),
}

#[cfg(host_shared_wal)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthoritySnapshotRebuildReason {
    WalHeaderUnreadable,
    WalHeaderMismatch,
    WalTooShortForSnapshot,
    WalLengthMismatch,
    LastFrameMissing,
    LastFrameNotCommit,
    LastFrameSaltMismatch,
    LastFrameChecksumMismatch,
}

#[cfg(host_shared_wal)]
fn classify_authority_snapshot_against_wal(
    io: &Arc<dyn IO>,
    file: &Arc<dyn File>,
    snapshot: SharedWalCoordinationHeader,
) -> Result<AuthoritySnapshotValidation> {
    let wal_size = file.size()?;
    if snapshot.max_frame == 0 {
        if wal_size == 0 {
            return Ok(AuthoritySnapshotValidation::Trusted);
        }
        if wal_size == WAL_HEADER_SIZE as u64 {
            let Some(wal_header) = read_validated_wal_header_from_file(io, file)? else {
                return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
                    AuthoritySnapshotRebuildReason::WalHeaderUnreadable,
                ));
            };
            return Ok(
                if wal_header_matches_authority_snapshot(wal_header, snapshot) {
                    AuthoritySnapshotValidation::Trusted
                } else {
                    AuthoritySnapshotValidation::RebuildFromDisk(
                        AuthoritySnapshotRebuildReason::WalHeaderMismatch,
                    )
                },
            );
        }
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::WalLengthMismatch,
        ));
    }

    if wal_size < WAL_HEADER_SIZE as u64 {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::WalTooShortForSnapshot,
        ));
    }

    let Some(wal_header) = read_validated_wal_header_from_file(io, file)? else {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::WalHeaderUnreadable,
        ));
    };
    if !wal_header_matches_authority_snapshot(wal_header, snapshot) {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::WalHeaderMismatch,
        ));
    }

    let frame_size = WAL_FRAME_HEADER_SIZE as u64 + wal_header.page_size as u64;
    let expected_wal_len = WAL_HEADER_SIZE as u64 + snapshot.max_frame * frame_size;
    if wal_size != expected_wal_len {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::WalLengthMismatch,
        ));
    }

    let last_frame_offset = WAL_HEADER_SIZE as u64 + (snapshot.max_frame - 1) * frame_size;
    let Some(frame_bytes) =
        read_exact_bytes_from_file(io, file, last_frame_offset, frame_size as usize)?
    else {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::LastFrameMissing,
        ));
    };
    let (frame_header, _) = sqlite3_ondisk::parse_wal_frame_header(&frame_bytes);
    if !frame_header.is_commit_frame() {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::LastFrameNotCommit,
        ));
    }
    if frame_header.salt_1 != snapshot.salt_1 || frame_header.salt_2 != snapshot.salt_2 {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::LastFrameSaltMismatch,
        ));
    }
    if frame_header.checksum_1 != snapshot.checksum_1
        || frame_header.checksum_2 != snapshot.checksum_2
    {
        return Ok(AuthoritySnapshotValidation::RebuildFromDisk(
            AuthoritySnapshotRebuildReason::LastFrameChecksumMismatch,
        ));
    }
    Ok(AuthoritySnapshotValidation::Trusted)
}

impl WalFileShared {
    pub fn last_checksum_and_max_frame(&self) -> ((u32, u32), u64) {
        (
            self.metadata.last_checksum,
            self.metadata.max_frame.load(Ordering::Acquire),
        )
    }

    #[cfg(host_shared_wal)]
    pub(crate) fn open_shared_from_authority_if_exists(
        io: &Arc<dyn IO>,
        path: &str,
        flags: crate::OpenFlags,
        authority: &Arc<MappedSharedWalCoordination>,
        db_file: &Arc<dyn DatabaseStorage>,
    ) -> Result<Arc<RwLock<WalFileShared>>> {
        let snapshot = authority.snapshot();
        let file = match io.open_file(path, flags, false) {
            Ok(file) => file,
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _,
            ))) if flags.contains(crate::OpenFlags::ReadOnly) => {
                return Ok(WalFileShared::new_noop());
            }
            Err(e) => return Err(e),
        };
        let wal_size = file.size()?;

        match classify_authority_snapshot_against_wal(io, &file, snapshot)? {
            AuthoritySnapshotValidation::Trusted => {}
            AuthoritySnapshotValidation::RebuildFromDisk(reason) => {
                tracing::debug!(
                    ?reason,
                    "rebuilding WAL state from disk because persisted authority is not provably reusable"
                );
                return sqlite3_ondisk::build_shared_wal(&file, io);
            }
        }
        if authority.frame_index_overflowed() {
            tracing::debug!(
                "rebuilding WAL state from disk because the persisted tshm frame index is marked overflowed"
            );
            return sqlite3_ondisk::build_shared_wal(&file, io);
        }
        if snapshot.nbackfills != 0
            && authority.open_mode() == SharedWalCoordinationOpenMode::Exclusive
        {
            tracing::debug!(
                nbackfills = snapshot.nbackfills,
                max_frame = snapshot.max_frame,
                "rebuilding WAL state from disk because an exclusive reopen must conservatively clear published backfill progress"
            );
            return sqlite3_ondisk::build_shared_wal(&file, io);
        }
        if snapshot.max_frame > snapshot.nbackfills
            && authority
                .iter_latest_frames(0, snapshot.max_frame)
                .is_empty()
        {
            tracing::debug!(
                max_frame = snapshot.max_frame,
                nbackfills = snapshot.nbackfills,
                "rebuilding WAL state from disk because the persisted tshm frame index has no entries for a visible WAL tail"
            );
            return sqlite3_ondisk::build_shared_wal(&file, io);
        }
        if snapshot.nbackfills != 0 {
            let Some((db_size_pages, db_header_crc32c)) =
                read_database_identity_from_storage(io, db_file)?
            else {
                tracing::debug!(
                    nbackfills = snapshot.nbackfills,
                    "rebuilding WAL state from disk because the main database header is unavailable for backfill-proof validation"
                );
                return sqlite3_ondisk::build_shared_wal(&file, io);
            };
            if !authority.validate_backfill_proof(snapshot, db_size_pages, db_header_crc32c) {
                tracing::debug!(
                    nbackfills = snapshot.nbackfills,
                    "rebuilding WAL state from disk because persisted tshm backfill proof is not valid for the current database header"
                );
                return sqlite3_ondisk::build_shared_wal(&file, io);
            }
        }
        let wal_is_initialized = wal_size >= WAL_HEADER_SIZE as u64;

        let wal_header = WalHeader {
            page_size: snapshot.page_size,
            checkpoint_seq: snapshot.checkpoint_seq,
            salt_1: snapshot.salt_1,
            salt_2: snapshot.salt_2,
            checksum_1: snapshot.checksum_1,
            checksum_2: snapshot.checksum_2,
            ..WalHeader::new()
        };
        let read_locks = array::from_fn(|_| PaddedLock::new(TursoRwLock::new()));
        for (i, lock) in read_locks.iter().enumerate() {
            lock.write();
            lock.set_value_exclusive(if i < 2 { 0 } else { READMARK_NOT_USED });
            lock.unlock();
        }

        let shared = WalFileShared {
            metadata: WalSharedMetadata {
                enabled: AtomicBool::new(true),
                wal_header: Arc::new(HeaderCell::new(wal_header)),
                min_frame: AtomicU64::new(0),
                max_frame: AtomicU64::new(snapshot.max_frame),
                nbackfills: AtomicU64::new(snapshot.nbackfills),
                transaction_count: AtomicU64::new(snapshot.transaction_count),
                last_checksum: (snapshot.checksum_1, snapshot.checksum_2),
                loaded: AtomicBool::new(true),
                loaded_from_disk_scan: AtomicBool::new(false),
                initialized: AtomicBool::new(wal_is_initialized),
            },
            runtime: WalSharedRuntime {
                frame_cache: Arc::new(RwLock::new(FxHashMap::default())),
                frame_cache_high_water: AtomicU64::new(0),
                file: Some(file),
                read_locks,
                epoch: AtomicU32::new(snapshot.checkpoint_epoch),
                overflow_fallback_coverage: Arc::new(SpinLock::new(
                    OverflowFallbackCoverage::default(),
                )),
                durable: SpinLock::new(None),
                legacy_durable_allowed: true,
                format: AtomicU32::new(packed::PAGE_FORMAT),
                records: Arc::new(RwLock::new(Records::default())),
                changes: SpinLock::new(ChangeLog::default()),
                #[cfg(test)]
                frames_compared: AtomicU64::new(0),
                read_index: Arc::new(ReadIndex::default()),
            },
        };
        Ok(Arc::new(RwLock::new(shared)))
    }

    pub fn open_shared_if_exists(
        io: &Arc<dyn IO>,
        path: &str,
        flags: crate::OpenFlags,
    ) -> Result<Arc<RwLock<WalFileShared>>> {
        let mut driver = Self::open_shared_if_exists_begin(io, path, flags)?;
        io.block(|| driver.poll())
    }

    /// The log's second segment (decision 45) recovered from its file at `path` if the file
    /// exists, else free and empty: the writer's first switch makes the file, never an open.
    pub fn open_second_segment_if_exists(
        io: &Arc<dyn IO>,
        path: &str,
        flags: crate::OpenFlags,
    ) -> Result<Arc<RwLock<WalFileShared>>> {
        match Self::open_shared_if_exists(io, path, flags.difference(crate::OpenFlags::Create)) {
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _,
            ))) => Ok(Self::new_noop()),
            opened => opened,
        }
    }

    /// Non-blocking entry point for [`WalFileShared::open_shared_if_exists`].
    /// Performs only the synchronous file open (and readonly/NotFound noop
    /// handling); the WAL recovery scan is driven via `OpenSharedWal::poll`.
    pub fn open_shared_if_exists_begin(
        io: &Arc<dyn IO>,
        path: &str,
        flags: crate::OpenFlags,
    ) -> Result<OpenSharedWal> {
        let file = match io.open_file(path, flags, false) {
            Ok(file) => file,
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _,
            ))) if flags.contains(crate::OpenFlags::ReadOnly) => {
                // In readonly mode, if the WAL file doesn't exist, we just return a noop WAL
                // since there's nothing to read from.
                return Ok(OpenSharedWal::Noop(WalFileShared::new_noop()));
            }
            Err(e) => return Err(e),
        };
        Ok(OpenSharedWal::Build(sqlite3_ondisk::BuildSharedWal::begin(
            &file,
        )?))
    }

    pub fn is_initialized(&self) -> Result<bool> {
        Ok(self.metadata.initialized.load(Ordering::Acquire))
    }

    pub fn new_noop() -> Arc<RwLock<WalFileShared>> {
        let wal_header = WalHeader::new();
        let read_locks = array::from_fn(|_| PaddedLock::new(TursoRwLock::new()));
        for (i, lock) in read_locks.iter().enumerate() {
            lock.write();
            lock.set_value_exclusive(if i < 2 { 0 } else { READMARK_NOT_USED });
            lock.unlock();
        }
        let shared = WalFileShared {
            metadata: WalSharedMetadata {
                enabled: AtomicBool::new(false),
                wal_header: Arc::new(HeaderCell::new(wal_header)),
                min_frame: AtomicU64::new(0),
                max_frame: AtomicU64::new(0),
                nbackfills: AtomicU64::new(0),
                transaction_count: AtomicU64::new(0),
                last_checksum: (0, 0),
                loaded: AtomicBool::new(true),
                loaded_from_disk_scan: AtomicBool::new(false),
                initialized: AtomicBool::new(false),
            },
            runtime: WalSharedRuntime {
                frame_cache: Arc::new(RwLock::new(FxHashMap::default())),
                frame_cache_high_water: AtomicU64::new(0),
                file: None,
                read_locks,
                epoch: AtomicU32::new(0),
                overflow_fallback_coverage: Arc::new(SpinLock::new(
                    OverflowFallbackCoverage::default(),
                )),
                durable: SpinLock::new(None),
                legacy_durable_allowed: true,
                format: AtomicU32::new(packed::PAGE_FORMAT),
                records: Arc::new(RwLock::new(Records::default())),
                changes: SpinLock::new(ChangeLog::default()),
                #[cfg(test)]
                frames_compared: AtomicU64::new(0),
                read_index: Arc::new(ReadIndex::default()),
            },
        };
        Arc::new(RwLock::new(shared))
    }

    #[cfg(test)]
    pub(super) fn new_shared(file: Arc<dyn File>) -> Result<Arc<SharedLog>> {
        let wal_header = WalHeader::new();
        let read_locks = array::from_fn(|_| PaddedLock::new(TursoRwLock::new()));
        // slot zero is always zero as it signifies that reads can be done from the db file
        // directly, and slot 1 is the default read mark containing the max frame. in this case
        // our max frame is zero so both slots 0 and 1 begin at 0
        for (i, lock) in read_locks.iter().enumerate() {
            lock.write();
            lock.set_value_exclusive(if i < 2 { 0 } else { READMARK_NOT_USED });
            lock.unlock();
        }
        let shared = WalFileShared {
            metadata: WalSharedMetadata {
                enabled: AtomicBool::new(true),
                wal_header: Arc::new(HeaderCell::new(wal_header)),
                min_frame: AtomicU64::new(0),
                max_frame: AtomicU64::new(0),
                nbackfills: AtomicU64::new(0),
                transaction_count: AtomicU64::new(0),
                last_checksum: (0, 0),
                loaded: AtomicBool::new(true),
                loaded_from_disk_scan: AtomicBool::new(false),
                initialized: AtomicBool::new(false),
            },
            runtime: WalSharedRuntime {
                frame_cache: Arc::new(RwLock::new(FxHashMap::default())),
                frame_cache_high_water: AtomicU64::new(0),
                file: Some(file),
                read_locks,
                epoch: AtomicU32::new(0),
                overflow_fallback_coverage: Arc::new(SpinLock::new(
                    OverflowFallbackCoverage::default(),
                )),
                durable: SpinLock::new(None),
                legacy_durable_allowed: true,
                format: AtomicU32::new(packed::PAGE_FORMAT),
                records: Arc::new(RwLock::new(Records::default())),
                changes: SpinLock::new(ChangeLog::default()),
                #[cfg(test)]
                frames_compared: AtomicU64::new(0),
                read_index: Arc::new(ReadIndex::default()),
            },
        };
        Ok(SharedLog::new(Arc::new(RwLock::new(shared))))
    }

    pub fn page_size(&self) -> u32 {
        self.metadata.wal_header.lock().page_size
    }

    /// Called after a successful RESTART/TRUNCATE mode checkpoint
    /// when all frames are back‑filled.
    ///
    /// sqlite3/src/wal.c
    /// The following is guaranteed when this function is called:
    ///
    ///   a) the WRITER lock is held,
    ///   b) the entire log file has been checkpointed, and
    ///   c) any existing readers are reading exclusively from the database
    ///      file - there are no readers that may attempt to read a frame from
    ///      the log file.
    ///
    /// This function updates the shared-memory structures so that the next
    /// client to write to the database (which may be this one) does so by
    /// writing frames into the start of the log file.
    /// Make this free segment the one that follows `closing`'s header (decision 45): the same
    /// format and page size, its sequence one past and its salts new ([`Self::restart_wal_header`]),
    /// the transaction count carried on so that it never comes back to a value a connection took
    /// from the closing segment, and the epoch one past the closing one's `epoch`, as a restart
    /// bumps it: frame numbers start again here, so no page labelled from the closing segment's
    /// frames passes for this one's (lane B20).
    fn start_after(&mut self, io: &dyn IO, closing: WalHeader, epoch: u32, transaction_count: u64) {
        *self.metadata.wal_header.lock() = closing;
        self.metadata.loaded.store(true, Ordering::Release);
        self.metadata
            .transaction_count
            .store(transaction_count, Ordering::Release);
        self.runtime
            .epoch
            .store(epoch.wrapping_add(1), Ordering::Release);
        self.restart_wal_header(io);
    }

    fn restart_wal_header(&mut self, io: &dyn IO) {
        {
            let mut hdr = self.metadata.wal_header.lock();
            hdr.checkpoint_seq = hdr.checkpoint_seq.wrapping_add(1);
            // keep hdr.magic, hdr.file_format, hdr.page_size as-is
            hdr.salt_1 = hdr.salt_1.wrapping_add(1);
            hdr.salt_2 = io.generate_random_number() as u32;

            self.metadata.max_frame.store(0, Ordering::Release);
            self.metadata.nbackfills.store(0, Ordering::Release);
            self.metadata.last_checksum = (hdr.checksum_1, hdr.checksum_2);
            // `prepare_wal_start` (used in the `commit_wal_inner`) do the work only if WAL is not initialized yet (so, self.initialized is false)
            // we change WAL state here, so on next write attempt `prepare_wal_start` will update WAL header
            self.metadata.initialized.store(false, Ordering::Release);
        }

        // Invalidate the preceding generation's proof, including when its u32 sequence wraps.
        *self.runtime.durable.lock() = None;
        if self.metadata.wal_header.checkpoint_seq() == 0 {
            // Keep an old opaque prefix from matching again after sequence reuse. Only wrap
            // needs a new header identity; ordinary restarts allocate nothing.
            let header = *self.metadata.wal_header.lock();
            self.metadata.wal_header = Arc::new(HeaderCell::new(header));
            self.runtime.legacy_durable_allowed = false;
        }
        self.runtime
            .read_index
            .set_header(self.metadata.wal_header.clone());
        self.runtime.read_index.invalidate();
        {
            let mut frame_cache = self.runtime.frame_cache.write();
            frame_cache.clear();
            frame_cache.shrink_to_fit();
        }
        self.runtime
            .frame_cache_high_water
            .store(0, Ordering::Release);
        self.runtime.records.write().clear();
        self.runtime.changes.lock().reset();
        // read-marks
        self.runtime.read_locks[0].set_value_exclusive(0);
        self.runtime.read_locks[1].set_value_exclusive(0);
        for lock in &self.runtime.read_locks[2..] {
            lock.set_value_exclusive(READMARK_NOT_USED);
        }
    }

    /// Replace restored WAL state while preserving process-local locks owned by
    /// existing connections.
    ///
    /// External restore paths rebuild metadata/cache/file state from disk while
    /// other connections may still hold read guards. Those guards are tied to
    /// the process-local lock objects, not to the restored on-disk WAL view, so
    /// replacing the lock objects would make normal `end_read_tx` unlock a
    /// fresh empty lock. Keep lock identity stable and refresh only state
    /// derived from storage.
    #[cfg(feature = "conn_raw_api")]
    pub fn replace_after_external_restore(&mut self, restored: WalFileShared) {
        // The restored bytes can reuse both the generation and frame numbers. Old tuple proofs
        // must never cover them, including a pre-restore sync publishing after this replacement.
        *self.runtime.durable.lock() = None;
        self.runtime.legacy_durable_allowed = false;
        self.metadata = restored.metadata;
        // Also reject a caller-supplied restored state that happened to retain the old header Arc.
        let header = *self.metadata.wal_header.lock();
        self.metadata.wal_header = Arc::new(HeaderCell::new(header));
        self.runtime
            .read_index
            .set_header(self.metadata.wal_header.clone());
        self.runtime.read_index.invalidate();
        let cache_max = restored
            .runtime
            .frame_cache
            .read()
            .values()
            .filter_map(|frames| frames.last().copied())
            .max()
            .unwrap_or(0);
        let restored_high_water = restored
            .runtime
            .frame_cache_high_water
            .load(Ordering::Acquire)
            .max(cache_max);
        self.runtime.frame_cache = restored.runtime.frame_cache;
        self.runtime
            .frame_cache_high_water
            .store(restored_high_water, Ordering::Release);
        // Amphora: in place, as connections hold the registry's `Arc`.
        *self.runtime.records.write() = std::mem::take(&mut *restored.runtime.records.write());
        self.runtime.changes.lock().reset();
        self.runtime.file = restored.runtime.file;
        self.runtime.epoch.store(
            restored.runtime.epoch.load(Ordering::Acquire),
            Ordering::Release,
        );
        self.runtime.overflow_fallback_coverage = restored.runtime.overflow_fallback_coverage;
    }
}

#[cfg(test)]
pub mod test {
    #[cfg(host_shared_wal)]
    use super::{
        classify_authority_snapshot_against_wal, AuthoritySnapshotRebuildReason,
        AuthoritySnapshotValidation, ShmWalCoordination,
    };
    use super::{
        CheckpointLocks, FrameRef, InProcessWalCoordination, PageFrames, ReadGuardKind, RollbackTo,
        SharedLog, TryBeginReadResult, Wal, WalAutoActions, WalCommitState, WalConnectionState,
        WalCoordination, WalFile, WalSnapshot, NO_LOCK_HELD,
    };
    use crate::storage::log_segments::{SegmentId, Segments};
    #[cfg(host_shared_wal)]
    use crate::storage::shared_wal_coordination::{
        MappedSharedWalCoordination, SharedWalCoordinationHeader, SharedWalCoordinationOpenMode,
    };
    use crate::sync::Mutex;
    use crate::sync::{atomic::Ordering, Arc};
    use crate::SqliteDialect;
    use crate::{
        io::FileSyncType,
        storage::{
            buffer_pool::BufferPool,
            database::{DatabaseFile, DatabaseStorage},
            encryption::{CipherMode, EncryptionContext, EncryptionKey},
            page_transform::{PageCodec, PageCodecContext, PageCodecId},
            pager::{allocate_new_page, PageRef},
            sqlite3_ondisk::{self, PageSize, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE},
            wal::READMARK_NOT_USED,
        },
        types::IOResult,
        util::IOExt,
        Buffer, CheckpointMode, CheckpointResult, Completion, CompletionError, ConnectOpts,
        Connection, Database, File, IOContext, LimboError, MemoryIO, OpenFlags, PlatformIO, Result,
        SyncMode, WalFileShared, IO,
    };
    use std::num::NonZeroUsize;

    fn first(frame: u64) -> FrameRef {
        FrameRef {
            segment: SegmentId::First,
            frame,
        }
    }
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    /// Returns an IO backend that supports shared WAL coordination on the host.
    /// Both Windows backends support coordination; enabling `experimental_win_iocp`
    /// exercises IOCP while the default configuration exercises `PlatformIO`.
    fn shared_wal_test_io() -> Arc<dyn IO> {
        #[cfg(all(target_os = "windows", feature = "experimental_win_iocp"))]
        {
            Arc::new(crate::WindowsIOCP::new().unwrap())
        }
        #[cfg(not(all(target_os = "windows", feature = "experimental_win_iocp")))]
        {
            Arc::new(PlatformIO::new().unwrap())
        }
    }

    /// The returned `TempDir` deletes the database directory when it drops, so
    /// callers must hold it for as long as they use the database.
    #[allow(clippy::arc_with_non_send_sync)]
    pub(crate) fn get_database() -> (Arc<Database>, tempfile::TempDir) {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test.db");
        crate::storage::new_wal_database(&path);
        let io = shared_wal_test_io();
        let db = Database::open_file_with_flags(
            io.clone(),
            path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new().with_multiprocess_wal(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        // db + tmp directory
        (db, temp_dir)
    }

    struct DeferredReadFile {
        inner: Arc<dyn File>,
        pending_reads: Mutex<Vec<(u64, Completion)>>,
        defer_reads: bool,
        reject_sync: crate::sync::atomic::AtomicBool,
        syncs: crate::sync::atomic::AtomicUsize,
    }

    impl DeferredReadFile {
        fn new(inner: Arc<dyn File>) -> Self {
            Self {
                inner,
                pending_reads: Mutex::new(Vec::new()),
                defer_reads: true,
                reject_sync: crate::sync::atomic::AtomicBool::new(false),
                syncs: crate::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn complete_pending_reads(&self) {
            let pending_reads = std::mem::take(&mut *self.pending_reads.lock());
            for (pos, completion) in pending_reads {
                std::mem::drop(self.inner.pread(pos, completion).unwrap());
            }
        }
    }

    impl File for DeferredReadFile {
        fn lock_file(&self, exclusive: bool) -> crate::Result<()> {
            self.inner.lock_file(exclusive)
        }

        fn unlock_file(&self) -> crate::Result<()> {
            self.inner.unlock_file()
        }

        fn pread(&self, pos: u64, c: Completion) -> crate::Result<Completion> {
            if !self.defer_reads {
                return self.inner.pread(pos, c);
            }
            self.pending_reads.lock().push((pos, c.clone()));
            Ok(c)
        }

        fn pwrite(
            &self,
            pos: u64,
            buffer: Arc<Buffer>,
            c: Completion,
        ) -> crate::Result<Completion> {
            self.inner.pwrite(pos, buffer, c)
        }

        fn sync(
            &self,
            c: Completion,
            sync_type: crate::io::FileSyncType,
        ) -> crate::Result<Completion> {
            self.syncs.fetch_add(1, Ordering::Relaxed);
            if self.reject_sync.load(Ordering::Relaxed) {
                return Err(LimboError::InternalError("test WAL sync refused".into()));
            }
            self.inner.sync(c, sync_type)
        }

        fn size(&self) -> crate::Result<u64> {
            self.inner.size()
        }

        fn truncate(&self, len: u64, c: Completion) -> crate::Result<Completion> {
            self.inner.truncate(len, c)
        }
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn replace_after_external_restore_preserves_lock_identity() {
        let shared = SharedLog::new(WalFileShared::new_noop());
        let restored = WalFileShared::new_noop();

        let read_lock_ptrs = {
            let shared = shared.current().read();
            shared
                .runtime
                .read_locks
                .iter()
                .map(std::ptr::from_ref)
                .collect::<Vec<_>>()
        };
        {
            let shared = shared.current().read();
            assert!(shared.runtime.read_locks[1].write());
            shared.runtime.read_locks[1].set_value_exclusive(7);
            shared.runtime.read_locks[1].unlock();
        }
        {
            let restored = restored.read();
            restored.metadata.max_frame.store(42, Ordering::Release);
            assert!(restored.runtime.read_locks[1].write());
            restored.runtime.read_locks[1].set_value_exclusive(99);
            restored.runtime.read_locks[1].unlock();
        }

        let restored = match Arc::try_unwrap(restored) {
            Ok(restored) => restored.into_inner(),
            Err(_) => panic!("restored WAL test state should not be shared"),
        };
        shared
            .current()
            .write()
            .replace_after_external_restore(restored);

        let shared = shared.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 42);
        assert_eq!(shared.runtime.read_locks[1].get_value(), 7);
        for (idx, lock) in shared.runtime.read_locks.iter().enumerate() {
            assert_eq!(std::ptr::from_ref(lock), read_lock_ptrs[idx]);
        }
    }

    /// AC-T1.4.4 / store.md decision 15: a restored WAL can reuse every numeric prefix field while
    /// containing different bytes. An old/foreign proof must not remove checkpoint's barrier;
    /// a fresh completed sync may.
    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn restored_wal_requires_a_fresh_proof_before_checkpoint_can_omit_sync() {
        let temp_dir = tempfile::tempdir().unwrap();
        let io = shared_wal_test_io();
        let path = temp_dir.path().join("restore-proof.db");
        let donor_path = temp_dir.path().join("restore-donor.db");
        let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))
            .unwrap();
        let donor = Database::open_file(
            io.clone(),
            donor_path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let donor_conn = donor.connect(ConnectOpts::new()).unwrap();
        for (connection, value) in [(&conn, "old"), (&donor_conn, "new")] {
            connection.execute("pragma synchronous=NORMAL").unwrap();
            connection.execute("pragma wal_autocheckpoint=0").unwrap();
            connection
                .execute("create table test(id integer primary key, value text)")
                .unwrap();
            connection
                .execute(format!("insert into test values(1, '{value}')"))
                .unwrap();
        }
        let initial = db.wal_prefix();
        let stale = db.wal_prefix();
        let legacy = db.wal_end();
        assert_eq!(
            legacy,
            donor.wal_end(),
            "fixture must reuse the numeric prefix"
        );
        let file = db
            .shared_wal
            .current()
            .read()
            .runtime
            .file
            .as_ref()
            .unwrap()
            .clone();
        io.wait_for_completion(
            file.sync(Completion::new_sync(|_| {}), FileSyncType::Fsync)
                .unwrap(),
        )
        .unwrap();
        db.wal_prefix_durable(initial);
        assert!(db.wal_prefix().is_durable());

        let restored = WalFileShared::open_shared_if_exists(
            &io,
            &format!("{}-wal", donor_path.display()),
            OpenFlags::default(),
        )
        .unwrap();
        let mut restored = match Arc::try_unwrap(restored) {
            Ok(restored) => restored.into_inner(),
            Err(_) => panic!("restored fixture should own its WAL view"),
        };
        let mut observed = DeferredReadFile::new(restored.runtime.file.take().unwrap());
        observed.defer_reads = false;
        observed.reject_sync.store(true, Ordering::Relaxed);
        let observed = Arc::new(observed);
        restored.runtime.file = Some(observed.clone());
        db.shared_wal
            .current()
            .write()
            .replace_after_external_restore(restored);
        db.wal_prefix_durable(stale);
        db.wal_prefix_durable(donor.wal_prefix());
        db.wal_durable(legacy.0, legacy.1);
        assert!(!db.wal_prefix().is_durable());
        assert_eq!(db.wal_durable_frame(), None);

        let pager = conn.pager.load();
        pager.clear_page_cache(false);
        let wal = pager.wal.as_ref().unwrap();
        let failed = io.block(|| wal.checkpoint(&pager, CheckpointMode::Full, SyncMode::Full));
        assert!(failed
            .unwrap_err()
            .to_string()
            .contains("test WAL sync refused"));
        assert_eq!(observed.syncs.load(Ordering::Relaxed), 1);
        assert_eq!(
            db.shared_wal
                .current()
                .read()
                .metadata
                .nbackfills
                .load(Ordering::Acquire),
            0
        );

        observed.reject_sync.store(false, Ordering::Relaxed);
        let fresh = db.wal_prefix();
        io.wait_for_completion(
            observed
                .sync(Completion::new_sync(|_| {}), FileSyncType::Fsync)
                .unwrap(),
        )
        .unwrap();
        db.wal_prefix_durable(fresh);
        assert!(db.wal_prefix().is_durable());
        observed.reject_sync.store(true, Ordering::Relaxed);
        observed.syncs.store(0, Ordering::Relaxed);
        let result = run_wal_checkpoint_until_done(&db, &pager, CheckpointMode::Full);
        assert!(result.wal_total_backfilled > 0);
        assert_eq!(observed.syncs.load(Ordering::Relaxed), 0);
        observed.reject_sync.store(false, Ordering::Relaxed);
    }

    #[test]
    fn test_truncate_file() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test (id integer primary key, value text)")
            .unwrap();
        let _ = conn.execute("insert into test (value) values ('test1'), ('test2'), ('test3')");
        let wal = db.shared_wal.current().write();
        let wal_file = wal.runtime.file.as_ref().unwrap().clone();
        let done = Arc::new(Mutex::new(false));
        let _done = done.clone();
        let _ = wal_file.truncate(
            WAL_HEADER_SIZE as u64,
            Completion::new_trunc(move |_| {
                *_done.lock() = true;
            }),
        );
        assert!(wal_file.size().unwrap() == WAL_HEADER_SIZE as u64);
        assert!(*done.lock());
    }

    #[test]
    fn test_wal_truncate_checkpoint() {
        let (db, path) = get_database();
        let walpath = path.path().join("test.db-wal");

        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test (id integer primary key, value text)")
            .unwrap();
        for _i in 0..25 {
            let _ = conn.execute("insert into test (value) values (randomblob(1024)), (randomblob(1024)), (randomblob(1024))");
        }
        let pager = conn.pager.load();
        let _ = pager.cacheflush();

        let stat = std::fs::metadata(&walpath).unwrap();
        let meta_before = std::fs::metadata(&walpath).unwrap();
        let bytes_before = meta_before.len();
        run_checkpoint_until_done(
            &pager,
            CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            },
        );

        assert_eq!(pager.wal_state().unwrap().max_frame, 0);

        tracing::debug!("wal filepath: {walpath:?}, size: {}", stat.len());
        let meta_after = std::fs::metadata(&walpath).unwrap();
        let bytes_after = meta_after.len();
        assert_ne!(
            bytes_before, bytes_after,
            "WAL file should not have been empty before checkpoint"
        );
        assert_eq!(
            bytes_after, 0,
            "WAL file should be truncated to 0 bytes, but is {bytes_after} bytes",
        );
    }

    #[test]
    fn test_shutdown_checkpoint_truncates_after_restart() {
        let (db, path) = get_database();
        let walpath = path.path().join("test.db-wal");

        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test (id integer primary key, value text)")
            .unwrap();
        conn.execute("insert into test (value) values ('v1'), ('v2')")
            .unwrap();

        let pager = conn.pager.load();
        run_checkpoint_until_done(&pager, CheckpointMode::Restart);

        let bytes_before = std::fs::metadata(&walpath).unwrap().len();
        assert!(
            bytes_before > 0,
            "WAL should still have data after RESTART checkpoint"
        );

        conn.close().unwrap();

        let bytes_after = std::fs::metadata(&walpath).unwrap().len();
        assert_eq!(
            bytes_after, 0,
            "Shutdown checkpoint should truncate WAL after RESTART, but WAL is {bytes_after} bytes",
        );
    }

    fn bulk_inserts(conn: &Arc<Connection>, n_txns: usize, rows_per_txn: usize) {
        for _ in 0..n_txns {
            conn.execute("begin transaction").unwrap();
            for i in 0..rows_per_txn {
                conn.execute(format!("insert into test(value) values ('v{i}')"))
                    .unwrap();
            }
            conn.execute("commit").unwrap();
        }
    }

    fn count_test_table(conn: &Arc<Connection>) -> i64 {
        let mut stmt = conn.prepare("select count(*) from test").unwrap();
        let mut count: i64 = 0;
        stmt.run_with_row_callback(|row| {
            count = row.get(0).unwrap();
            Ok(())
        })
        .unwrap();
        count
    }

    fn run_checkpoint_until_done(pager: &crate::Pager, mode: CheckpointMode) -> CheckpointResult {
        // Use pager.checkpoint() instead of wal.checkpoint() directly because
        // WAL truncation (for TRUNCATE mode) now happens in pager's TruncateWalFile phase.
        pager
            .io
            .block(|| pager.checkpoint(mode, crate::SyncMode::Full, true))
            .unwrap()
    }

    fn run_wal_checkpoint_until_done(
        db: &Database,
        pager: &crate::Pager,
        mode: CheckpointMode,
    ) -> CheckpointResult {
        let wal = pager.wal.as_ref().expect("wal should be present");
        loop {
            match wal.checkpoint(pager, mode, SyncMode::Full) {
                Ok(IOResult::IO(io)) => io.wait(db.io.as_ref()).unwrap(),
                Ok(IOResult::Done(result)) => return result,
                Err(err) => panic!("checkpoint should succeed: {err:?}"),
            }
        }
    }

    #[test]
    fn test_wal_checkpoint_defers_backfill_publication_until_db_sync() {
        let (db, _path) = get_database();
        let wal_shared = db.shared_wal.clone();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 8, 2);

        let pager = conn.pager.load();
        let result = run_wal_checkpoint_until_done(&db, &pager, CheckpointMode::Full);
        assert!(
            result.wal_total_backfilled > 0,
            "checkpoint setup should backfill frames before DB sync"
        );
        assert_eq!(
            wal_shared
                .current()
                .read()
                .metadata
                .nbackfills
                .load(Ordering::SeqCst),
            0,
            "wal.checkpoint() must not publish positive nbackfills before DB sync completes"
        );
    }

    #[test]
    fn test_checkpoint_sync_mode_off_leaves_backfill_unpublished() {
        let (db, _path) = get_database();
        let wal_shared = db.shared_wal.clone();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 8, 2);

        let pager = conn.pager.load();
        let result = pager
            .io
            .block(|| pager.checkpoint(CheckpointMode::Full, SyncMode::Off, true))
            .unwrap();
        assert!(
            result.wal_total_backfilled > 0,
            "sync-mode-off checkpoint setup should still backfill frames into the DB file"
        );
        assert_eq!(
            wal_shared
                .current()
                .read()
                .metadata
                .nbackfills
                .load(Ordering::SeqCst),
            0,
            "SyncMode::Off must not publish positive nbackfills as durable shared state"
        );
    }

    #[test]
    fn in_process_checkpoint_with_no_frames_to_backfill_compares_no_frames() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("late-reader.db");
        let db = Database::open_file(
            shared_wal_test_io(),
            path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let writer = db.connect(ConnectOpts::new()).unwrap();
        writer
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&writer, 20, 10);
        let reader = db.connect(ConnectOpts::new()).unwrap();
        reader.execute("begin").unwrap();
        let reader_rows = count_test_table(&reader);
        let pager = writer.pager.load();
        let wal = pager.wal.as_ref().unwrap();
        let held_frame = wal.get_max_frame_in_wal();
        bulk_inserts(&writer, 20, 10);
        assert!(wal.get_max_frame_in_wal() > held_frame);
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        let frames_compared = || {
            db.shared_wal
                .current()
                .read()
                .runtime
                .take_frames_compared_for_tests()
        };
        frames_compared();
        let checkpoint = run_checkpoint_until_done(&pager, passive);
        assert_eq!(checkpoint.wal_total_backfilled, held_frame);
        assert!(checkpoint.wal_checkpoint_backfilled > 0);
        // Amphora: its pages listed from the frames' own list, no page's frames searched
        // (docs/design/store.md, decision 24).
        assert_eq!(frames_compared(), 0);

        let checkpoint = run_checkpoint_until_done(&pager, passive);
        assert_eq!(checkpoint.wal_total_backfilled, held_frame);
        assert_eq!(checkpoint.wal_checkpoint_backfilled, 0);
        assert_eq!(frames_compared(), 0);
        assert_eq!(count_test_table(&reader), reader_rows);
        reader.execute("commit").unwrap();
    }

    fn make_test_wal() -> (Arc<SharedLog>, WalFile) {
        let io = shared_wal_test_io();
        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination: Arc<dyn WalCoordination> =
            Arc::new(InProcessWalCoordination::new(shared.clone()));
        let wal = WalFile::new_with_coordination(io, coordination, ((0, 0), 0), buffer_pool);
        (shared, wal)
    }

    fn make_test_wal_from_shared(shared: Arc<SharedLog>) -> WalFile {
        let io = shared_wal_test_io();
        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        let snapshot = shared.current().read().last_checksum_and_max_frame();
        WalFile::new(io, shared, snapshot, buffer_pool)
    }

    fn make_initialized_memory_wal(page_size: u32) -> (Arc<dyn IO>, Arc<BufferPool>, WalFile) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        buffer_pool
            .finalize_with_page_size(page_size as usize)
            .unwrap();
        let file = io
            .open_file("direct-batch-read.db-wal", OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let wal = WalFile::new(io.clone(), shared, ((0, 0), 0), buffer_pool.clone());
        let page_size = PageSize::new(page_size).unwrap();

        if let Some(c) = wal.prepare_wal_start(page_size).unwrap() {
            io.wait_for_completion(c).unwrap();
        }
        let c = wal.prepare_wal_finish(FileSyncType::Fsync).unwrap();
        io.wait_for_completion(c).unwrap();

        (io, buffer_pool, wal)
    }

    /// Like `make_initialized_memory_wal`, but backed by `MemoryYieldIO`, which
    /// writes bytes synchronously yet defers every I/O *completion* until the
    /// next `io.step()`. That makes the "write submitted but not yet durable"
    /// window observable in a single-threaded test.
    #[cfg(feature = "io_memory_yield")]
    fn make_initialized_memory_yield_wal(
        page_size: u32,
    ) -> (Arc<dyn IO>, Arc<BufferPool>, WalFile) {
        let io: Arc<dyn IO> = Arc::new(crate::io::MemoryYieldIO::new());
        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        buffer_pool
            .finalize_with_page_size(page_size as usize)
            .unwrap();
        let file = io
            .open_file("spill-visibility.db-wal", OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let wal = WalFile::new(io.clone(), shared, ((0, 0), 0), buffer_pool.clone());
        let page_size = PageSize::new(page_size).unwrap();

        if let Some(c) = wal.prepare_wal_start(page_size).unwrap() {
            io.wait_for_completion(c).unwrap();
        }
        let c = wal.prepare_wal_finish(FileSyncType::Fsync).unwrap();
        io.wait_for_completion(c).unwrap();

        (io, buffer_pool, wal)
    }

    /// Regression test for the cache-spill WAL append path: a frame appended via
    /// `append_frames_vectored` must not become resolvable by `find_frame`
    /// (reads) or `iter_latest_frames` (checkpoint) until its write is durable.
    ///
    /// An earlier version of the async spill fix published the page->frame
    /// mapping (`cache_frame`) synchronously at submission, before the write
    /// landed on disk — so a reader or a concurrent checkpoint could resolve a
    /// frame whose bytes were not yet written. `MemoryYieldIO` defers the write
    /// completion until `io.step()`, so this test can observe the frame while
    /// the write is still in flight: the mapping must not be visible yet.
    #[cfg(feature = "io_memory_yield")]
    #[test]
    fn append_frames_vectored_frame_hidden_until_write_is_durable() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_yield_wal(page_size);
        let page = page_with_pattern(7, 0x70, &buffer_pool);

        let completion = wal
            .append_frames_vectored(vec![page], PageSize::new(page_size).unwrap())
            .unwrap();

        // The write cursor advances synchronously (so a following batch chains
        // correctly), but the completion has not fired: the write is not durable.
        assert!(
            !completion.succeeded(),
            "MemoryYieldIO must defer the write completion until io.step()"
        );
        assert_eq!(
            wal.get_max_frame(),
            1,
            "write cursor advances synchronously"
        );

        // The frame must NOT be resolvable before the write is durable. The
        // buggy version cached the mapping at submission and returned Some(1)
        // here, exposing bytes that were not on disk yet.
        assert_eq!(
            wal.find_frame(7, None).unwrap().map(|found| found.frame),
            None,
            "frame must not be visible to readers before its write is durable"
        );

        // Drive the deferred completion: the write is now durable and the
        // completion callback publishes the page->frame mapping.
        io.step().unwrap();
        assert!(completion.succeeded());

        assert_eq!(
            wal.find_frame(7, None).unwrap().map(|found| found.frame),
            Some(1),
            "frame must be visible once its write is durable"
        );
    }

    fn page_with_pattern(page_id: i64, seed: u8, buffer_pool: &Arc<BufferPool>) -> PageRef {
        let page = allocate_new_page(page_id, buffer_pool);
        for (idx, byte) in page.get_contents().as_ptr().iter_mut().enumerate() {
            *byte = seed.wrapping_add(idx as u8).wrapping_add(page_id as u8);
        }
        page
    }

    #[derive(Debug)]
    enum TestPageCodec {
        Xor(u8),
        ErrorEncode,
        ErrorDecode,
    }

    impl PageCodec for TestPageCodec {
        fn codec_id(&self) -> PageCodecId {
            let mut id = *b"wal-test-codec--";
            id[15] = match self {
                Self::Xor(mask) => *mask,
                Self::ErrorEncode => 1,
                Self::ErrorDecode => 2,
            };
            PageCodecId::new(id)
        }

        fn required_reserved_bytes(&self) -> u8 {
            0
        }

        fn encode_page(
            &self,
            _context: PageCodecContext,
            input: &[u8],
            output: &mut [u8],
        ) -> Result<()> {
            match self {
                Self::Xor(mask) => {
                    for (input, output) in input.iter().zip(output) {
                        *output = input ^ mask;
                    }
                    Ok(())
                }
                Self::ErrorEncode => Err(LimboError::InternalError("codec encode failed".into())),
                Self::ErrorDecode => {
                    output.copy_from_slice(input);
                    Ok(())
                }
            }
        }

        fn decode_page(
            &self,
            context: PageCodecContext,
            input: &[u8],
            output: &mut [u8],
        ) -> Result<()> {
            match self {
                Self::Xor(_) => self.encode_page(context, input, output),
                Self::ErrorEncode => {
                    output.copy_from_slice(input);
                    Ok(())
                }
                Self::ErrorDecode => Err(LimboError::InternalError("codec decode failed".into())),
            }
        }
    }

    #[derive(Debug)]
    struct XorFailOnPageCodec {
        mask: u8,
        fail_encode_page: Option<u32>,
        fail_decode_page: Option<u32>,
    }

    impl XorFailOnPageCodec {
        fn transform(&self, input: &[u8], output: &mut [u8]) {
            for (input, output) in input.iter().zip(output) {
                *output = input ^ self.mask;
            }
        }
    }

    impl PageCodec for XorFailOnPageCodec {
        fn codec_id(&self) -> PageCodecId {
            PageCodecId::new(*b"wal-fail-page---")
        }

        fn required_reserved_bytes(&self) -> u8 {
            0
        }

        fn encode_page(
            &self,
            context: PageCodecContext,
            input: &[u8],
            output: &mut [u8],
        ) -> Result<()> {
            if self.fail_encode_page == Some(context.page_no) {
                return Err(LimboError::InternalError("codec encode failed".into()));
            }
            self.transform(input, output);
            Ok(())
        }

        fn decode_page(
            &self,
            context: PageCodecContext,
            input: &[u8],
            output: &mut [u8],
        ) -> Result<()> {
            if self.fail_decode_page == Some(context.page_no) {
                return Err(LimboError::InternalError("codec decode failed".into()));
            }
            self.transform(input, output);
            Ok(())
        }
    }

    fn set_test_page_codec(wal: &WalFile, codec: Arc<dyn PageCodec>) {
        let mut io_ctx = IOContext::default();
        io_ctx.set_page_codec(codec);
        wal.set_io_context(io_ctx);
    }

    fn set_test_encryption(wal: &WalFile, page_size: usize) {
        let key = EncryptionKey::from_hex_string("000102030405060708090a0b0c0d0e0f").unwrap();
        let mut io_ctx = IOContext::default();
        io_ctx.set_encryption(
            EncryptionContext::new(CipherMode::Aes128Gcm, &key, page_size).unwrap(),
        );
        wal.set_io_context(io_ctx);
    }

    fn append_test_pages(
        io: &Arc<dyn IO>,
        wal: &WalFile,
        page_size: u32,
        pages: &[PageRef],
    ) -> Vec<Vec<u8>> {
        let prepared = wal
            .prepare_frames(pages, PageSize::new(page_size).unwrap(), Some(99), None)
            .unwrap();
        let expected = pages
            .iter()
            .map(|page| page.get_contents().as_ptr().to_vec())
            .collect::<Vec<_>>();

        let file = wal.wal_file().unwrap();
        let c = file
            .pwritev(
                prepared.offset,
                prepared.bufs.clone(),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();
        wal.commit_prepared_frames(&[prepared]);
        wal.finish_append_frames_commit().unwrap();
        expected
    }

    #[test]
    fn append_frames_vectored_spill_frames_are_not_reused_by_next_prepare() {
        let page_size = 512;
        let (_io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let spill_page = page_with_pattern(7, 0x70, &buffer_pool);

        let completion = wal
            .append_frames_vectored(vec![spill_page], PageSize::new(page_size).unwrap())
            .unwrap();
        assert!(completion.succeeded());
        assert_eq!(wal.get_max_frame(), 1);
        assert_eq!(wal.get_max_frame_in_wal(), 0);

        let commit_page = page_with_pattern(9, 0x90, &buffer_pool);
        let prepared = wal
            .prepare_frames(
                &[commit_page],
                PageSize::new(page_size).unwrap(),
                Some(99),
                None,
            )
            .unwrap();

        assert_eq!(
            prepared.metadata[0].1, 2,
            "prepare_frames must chain after unpublished spill frames"
        );
        assert_eq!(prepared.final_max_frame, 2);
    }

    fn wait_for_completion_error(io: &Arc<dyn IO>, completion: Completion) -> CompletionError {
        match io.wait_for_completion(completion) {
            Err(LimboError::CompletionError(err)) => err,
            other => panic!("expected completion error, got {other:?}"),
        }
    }

    #[test]
    fn read_frames_batch_reads_contiguous_wal_frames_directly() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let source_pages = vec![
            page_with_pattern(2, 0x10, &buffer_pool),
            page_with_pattern(3, 0x20, &buffer_pool),
            page_with_pattern(4, 0x30, &buffer_pool),
            page_with_pattern(5, 0x40, &buffer_pool),
        ];
        let expected = append_test_pages(&io, &wal, page_size, &source_pages);

        let target_pages = vec![
            Arc::new(crate::Page::new(2)),
            Arc::new(crate::Page::new(3)),
            Arc::new(crate::Page::new(4)),
            Arc::new(crate::Page::new(5)),
        ];
        let c = wal
            .read_frames_batch(first(1), &target_pages, buffer_pool, None, None)
            .unwrap();
        io.wait_for_completion(c).unwrap();

        for (idx, page) in target_pages.iter().enumerate() {
            assert!(
                page.is_loaded(),
                "page {} should be loaded",
                page.get().id()
            );
            assert!(!page.is_locked(), "page {} lock leaked", page.get().id());
            assert_eq!(page.wal_tag_pair(), ((idx + 1) as u64, 0));
            assert_eq!(page.get_contents().as_ptr(), expected[idx].as_slice());
        }
    }

    #[test]
    fn page_codec_round_trips_wal_batch_reads() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let source_pages = vec![
            page_with_pattern(32, 0x10, &buffer_pool),
            page_with_pattern(33, 0x20, &buffer_pool),
        ];
        let expected = append_test_pages(&io, &wal, page_size, &source_pages);

        let target_pages = vec![
            Arc::new(crate::Page::new(32)),
            Arc::new(crate::Page::new(33)),
        ];
        let c = wal
            .read_frames_batch(first(1), &target_pages, buffer_pool, None, None)
            .unwrap();
        io.wait_for_completion(c).unwrap();

        for (idx, page) in target_pages.iter().enumerate() {
            assert_eq!(page.get_contents().as_ptr(), expected[idx].as_slice());
        }
    }

    #[test]
    fn page_codec_missing_wal_frame_reports_short_read() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let target_page = Arc::new(crate::Page::new(43));

        let completion = wal
            .read_frame(first(1), target_page, buffer_pool, None)
            .unwrap();
        let error = wait_for_completion_error(&io, completion);

        assert!(matches!(
            error,
            CompletionError::ShortReadWalFrame {
                expected: 512,
                actual: 0,
                ..
            }
        ));
    }

    #[test]
    fn page_codec_round_trips_vectored_wal_spill_frames() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let source_page = page_with_pattern(32, 0x10, &buffer_pool);
        let expected = source_page.get_contents().as_ptr().to_vec();

        let completion = wal
            .append_frames_vectored(vec![source_page], PageSize::new(page_size).unwrap())
            .unwrap();
        io.wait_for_completion(completion).unwrap();

        let target_page = Arc::new(crate::Page::new(32));
        let completion = wal
            .read_frames_batch(
                first(1),
                std::slice::from_ref(&target_page),
                buffer_pool,
                None,
                None,
            )
            .unwrap();
        io.wait_for_completion(completion).unwrap();
        assert_eq!(target_page.get_contents().as_ptr(), expected.as_slice());
    }

    #[test]
    fn page_codec_vectored_spill_encode_error_does_not_advance_wal() {
        let page_size = 512;
        let (_io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(
            &wal,
            Arc::new(XorFailOnPageCodec {
                mask: 0xa5,
                fail_encode_page: Some(33),
                fail_decode_page: None,
            }),
        );
        let pages = vec![
            page_with_pattern(32, 0x10, &buffer_pool),
            page_with_pattern(33, 0x20, &buffer_pool),
        ];

        let err = wal
            .append_frames_vectored(pages, PageSize::new(page_size).unwrap())
            .unwrap_err();

        assert!(err.to_string().contains("codec encode failed"));
        assert_eq!(wal.get_max_frame(), 0);
        assert_eq!(
            wal.find_frame(32, None).unwrap().map(|found| found.frame),
            None
        );
        assert_eq!(
            wal.find_frame(33, None).unwrap().map(|found| found.frame),
            None
        );
    }

    #[test]
    fn page_codec_round_trips_raw_wal_frames() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let expected = (0..page_size).map(|i| i as u8).collect::<Vec<_>>();

        wal.write_frame_raw(buffer_pool, 1, 44, 0, &expected, FileSyncType::Fsync)
            .unwrap();

        let mut frame = vec![0; WAL_FRAME_HEADER_SIZE + page_size as usize];
        let completion = wal.read_frame_raw(1, &mut frame).unwrap();
        io.wait_for_completion(completion).unwrap();
        assert_eq!(&frame[WAL_FRAME_HEADER_SIZE..], expected.as_slice());
    }

    #[test]
    fn page_codec_raw_wal_encode_error_does_not_advance_wal() {
        let page_size = 512;
        let (_io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::ErrorEncode));
        let page = vec![0; page_size as usize];

        let err = wal
            .write_frame_raw(buffer_pool, 1, 44, 0, &page, FileSyncType::Fsync)
            .unwrap_err();

        assert!(err.to_string().contains("codec encode failed"));
        assert_eq!(wal.get_max_frame(), 0);
        assert_eq!(
            wal.find_frame(44, None).unwrap().map(|found| found.frame),
            None
        );
    }

    #[test]
    fn page_codec_raw_wal_duplicate_is_idempotent_and_detects_conflict() {
        let page_size = 512;
        let (_io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let page = (0..page_size).map(|i| i as u8).collect::<Vec<_>>();

        wal.write_frame_raw(buffer_pool.clone(), 1, 44, 0, &page, FileSyncType::Fsync)
            .unwrap();
        wal.write_frame_raw(buffer_pool.clone(), 1, 44, 0, &page, FileSyncType::Fsync)
            .unwrap();

        let mut different_page = page;
        different_page[0] ^= 1;
        let err = wal
            .write_frame_raw(buffer_pool, 1, 44, 0, &different_page, FileSyncType::Fsync)
            .unwrap_err();
        assert!(matches!(err, LimboError::Conflict(_)));
        assert_eq!(wal.get_max_frame(), 1);
        assert_eq!(
            wal.find_frame(44, None).unwrap().map(|found| found.frame),
            Some(1)
        );
    }

    #[test]
    fn page_codec_raw_wal_read_rejects_wrong_buffer_size() {
        let page_size = 512;
        let (_io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let page = vec![0; page_size as usize];
        wal.write_frame_raw(buffer_pool, 1, 44, 0, &page, FileSyncType::Fsync)
            .unwrap();

        let expected_frame_len = WAL_FRAME_HEADER_SIZE + page_size as usize;
        for frame_len in [expected_frame_len - 1, expected_frame_len + 1] {
            let mut frame = vec![0; frame_len];
            match wal.read_frame_raw(1, &mut frame) {
                Err(LimboError::InvalidArgument(message)) => assert_eq!(
                    message,
                    format!(
                        "unexpected WAL frame buffer size: got={frame_len}, expected={expected_frame_len}"
                    )
                ),
                Err(error) => panic!("expected invalid argument, got {error:?}"),
                Ok(_) => panic!("expected frame size {frame_len} to be rejected"),
            }
        }
    }

    #[test]
    fn page_codec_encode_error_does_not_publish_wal_frames() {
        let page_size = 512;
        let (_io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::ErrorEncode));
        let source_page = page_with_pattern(43, 0x43, &buffer_pool);

        assert!(wal
            .prepare_frames(
                &[source_page],
                PageSize::new(page_size).unwrap(),
                Some(1),
                None,
            )
            .is_err());
        assert_eq!(wal.get_max_frame(), 0);
        assert_eq!(
            wal.find_frame(43, None).unwrap().map(|found| found.frame),
            None
        );
    }

    #[test]
    fn encryption_round_trips_raw_wal_frames() {
        let page_size = 4096;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_encryption(&wal, page_size as usize);
        let mut expected = (0..page_size).map(|i| i as u8).collect::<Vec<_>>();
        expected[page_size as usize - 64..].fill(0);

        wal.write_frame_raw(buffer_pool, 1, 44, 0, &expected, FileSyncType::Fsync)
            .unwrap();

        let mut frame = vec![0; WAL_FRAME_HEADER_SIZE + page_size as usize];
        let completion = wal.read_frame_raw(1, &mut frame).unwrap();
        io.wait_for_completion(completion).unwrap();
        assert_eq!(&frame[WAL_FRAME_HEADER_SIZE..], expected.as_slice());
    }

    #[cfg(feature = "checksum")]
    #[test]
    fn checksum_is_applied_to_raw_wal_frames() {
        let page_size = 4096;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let mut source = (0..page_size).map(|i| i as u8).collect::<Vec<_>>();
        source[page_size as usize - 8..].fill(0);

        wal.write_frame_raw(buffer_pool.clone(), 1, 44, 0, &source, FileSyncType::Fsync)
            .unwrap();

        let target = Arc::new(crate::Page::new(44));
        let completion = wal
            .read_frame(first(1), target.clone(), buffer_pool, None)
            .unwrap();
        io.wait_for_completion(completion).unwrap();
        assert_eq!(
            &target.get_contents().as_ptr()[..page_size as usize - 8],
            &source[..page_size as usize - 8]
        );
    }

    #[test]
    fn page_codec_raw_wal_read_propagates_decode_error() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::ErrorDecode));
        let source_pages = vec![page_with_pattern(43, 0x43, &buffer_pool)];
        append_test_pages(&io, &wal, page_size, &source_pages);

        let mut frame = vec![0; WAL_FRAME_HEADER_SIZE + page_size as usize];
        let c = wal.read_frame_raw(1, &mut frame).unwrap();
        let err = wait_for_completion_error(&io, c);

        assert!(matches!(
            err,
            CompletionError::PageCodecError { page_idx: 43 }
        ));
    }

    #[test]
    fn page_codec_wal_batch_read_reports_codec_error() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::ErrorDecode));
        let source_pages = vec![page_with_pattern(43, 0x43, &buffer_pool)];
        append_test_pages(&io, &wal, page_size, &source_pages);

        let target_page = Arc::new(crate::Page::new(43));
        let c = wal
            .read_frames_batch(first(1), &[target_page], buffer_pool, None, None)
            .unwrap();
        let err = wait_for_completion_error(&io, c);

        assert!(matches!(
            err,
            CompletionError::PageCodecError { page_idx: 43 }
        ));
    }

    #[test]
    fn page_codec_wal_batch_decode_failure_does_not_publish_earlier_pages() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        set_test_page_codec(&wal, Arc::new(TestPageCodec::Xor(0xa5)));
        let source_pages = vec![
            page_with_pattern(32, 0x10, &buffer_pool),
            page_with_pattern(33, 0x20, &buffer_pool),
            page_with_pattern(34, 0x30, &buffer_pool),
        ];
        append_test_pages(&io, &wal, page_size, &source_pages);
        set_test_page_codec(
            &wal,
            Arc::new(XorFailOnPageCodec {
                mask: 0xa5,
                fail_encode_page: None,
                fail_decode_page: Some(33),
            }),
        );
        let target_pages = vec![
            Arc::new(crate::Page::new(32)),
            Arc::new(crate::Page::new(33)),
            Arc::new(crate::Page::new(34)),
        ];

        let completion = wal
            .read_frames_batch(first(1), &target_pages, buffer_pool, None, None)
            .unwrap();
        let err = wait_for_completion_error(&io, completion);

        assert!(matches!(
            err,
            CompletionError::PageCodecError { page_idx: 33 }
        ));
        for page in target_pages {
            assert!(!page.is_locked());
            assert!(!page.is_loaded());
            assert!(!page.has_wal_tag());
        }
    }

    #[test]
    fn read_frames_batch_can_start_from_middle_frame() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let source_pages = vec![
            page_with_pattern(10, 0x01, &buffer_pool),
            page_with_pattern(11, 0x02, &buffer_pool),
            page_with_pattern(12, 0x03, &buffer_pool),
            page_with_pattern(13, 0x04, &buffer_pool),
        ];
        let expected = append_test_pages(&io, &wal, page_size, &source_pages);

        let target_pages = vec![
            Arc::new(crate::Page::new(11)),
            Arc::new(crate::Page::new(12)),
            Arc::new(crate::Page::new(13)),
        ];
        let c = wal
            .read_frames_batch(first(2), &target_pages, buffer_pool, None, None)
            .unwrap();
        io.wait_for_completion(c).unwrap();

        for (idx, page) in target_pages.iter().enumerate() {
            assert!(
                page.is_loaded(),
                "page {} should be loaded",
                page.get().id()
            );
            assert!(!page.is_locked(), "page {} lock leaked", page.get().id());
            assert_eq!(page.wal_tag_pair(), ((idx + 2) as u64, 0));
            assert_eq!(page.get_contents().as_ptr(), expected[idx + 1].as_slice());
        }
    }

    #[test]
    fn read_frames_batch_follows_physical_frame_order_not_page_id_order() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let source_pages = vec![
            page_with_pattern(7, 0x71, &buffer_pool),
            page_with_pattern(2, 0x22, &buffer_pool),
            page_with_pattern(5, 0x55, &buffer_pool),
            page_with_pattern(9, 0x99, &buffer_pool),
        ];
        let expected = append_test_pages(&io, &wal, page_size, &source_pages);

        let target_pages = vec![
            Arc::new(crate::Page::new(7)),
            Arc::new(crate::Page::new(2)),
            Arc::new(crate::Page::new(5)),
            Arc::new(crate::Page::new(9)),
        ];
        let c = wal
            .read_frames_batch(first(1), &target_pages, buffer_pool, None, None)
            .unwrap();
        io.wait_for_completion(c).unwrap();

        for (idx, page) in target_pages.iter().enumerate() {
            assert_eq!(
                page.get_contents().as_ptr(),
                expected[idx].as_slice(),
                "frame-order read should preserve page {} contents",
                page.get().id()
            );
            assert_eq!(page.wal_tag_pair(), ((idx + 1) as u64, 0));
        }
    }

    #[test]
    fn read_frames_batch_short_read_errors_and_clears_page_locks() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let source_pages = vec![
            page_with_pattern(20, 0x20, &buffer_pool),
            page_with_pattern(21, 0x21, &buffer_pool),
        ];
        append_test_pages(&io, &wal, page_size, &source_pages);

        let target_pages = vec![
            Arc::new(crate::Page::new(20)),
            Arc::new(crate::Page::new(21)),
            Arc::new(crate::Page::new(22)),
        ];
        let c = wal
            .read_frames_batch(first(1), &target_pages, buffer_pool, None, None)
            .unwrap();
        let err = wait_for_completion_error(&io, c);

        assert!(
            matches!(err, CompletionError::ShortReadWalFrame { .. }),
            "unexpected error: {err:?}"
        );
        for page in &target_pages {
            assert!(!page.is_locked(), "page {} lock leaked", page.get().id());
            assert!(
                !page.is_loaded(),
                "page {} should not be loaded",
                page.get().id()
            );
            assert!(
                !page.has_wal_tag(),
                "page {} should not be tagged",
                page.get().id()
            );
        }
    }

    #[test]
    fn read_frames_batch_page_number_mismatch_returns_error_not_panic() {
        let page_size = 512;
        let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size);
        let source_pages = vec![
            page_with_pattern(30, 0x30, &buffer_pool),
            page_with_pattern(31, 0x31, &buffer_pool),
        ];
        append_test_pages(&io, &wal, page_size, &source_pages);

        let target_pages = vec![
            Arc::new(crate::Page::new(30)),
            Arc::new(crate::Page::new(99)),
        ];
        let c = wal
            .read_frames_batch(first(1), &target_pages, buffer_pool, None, None)
            .unwrap();
        let err = wait_for_completion_error(&io, c);

        assert!(
            matches!(
                err,
                CompletionError::WalFramePageMismatch {
                    frame_id: 2,
                    expected: 99,
                    actual: 31
                }
            ),
            "unexpected error: {err:?}"
        );
        for page in &target_pages {
            assert!(!page.is_locked(), "page {} lock leaked", page.get().id());
            assert!(
                !page.is_loaded(),
                "page {} should not be loaded",
                page.get().id()
            );
            assert!(
                !page.has_wal_tag(),
                "page {} should not be tagged",
                page.get().id()
            );
            assert!(
                page.get().buffer().is_none(),
                "page {} should not retain a buffer",
                page.get().id()
            );
        }
    }

    fn set_shared_snapshot(shared: &Arc<SharedLog>, snapshot: WalSnapshot) {
        let mut guard = shared.current().write();
        guard
            .metadata
            .max_frame
            .store(snapshot.max_frame, Ordering::Release);
        guard
            .metadata
            .nbackfills
            .store(snapshot.nbackfills, Ordering::Release);
        guard.metadata.last_checksum = snapshot.last_checksum;
        guard.metadata.wal_header.lock().checkpoint_seq = snapshot.checkpoint_seq;
        guard
            .metadata
            .transaction_count
            .store(snapshot.transaction_count, Ordering::Release);
    }

    fn make_test_coordination(shared: &Arc<SharedLog>) -> InProcessWalCoordination {
        InProcessWalCoordination::new(shared.clone())
    }

    #[cfg(host_shared_wal)]
    fn make_test_shm_coordination(
        shared: &Arc<SharedLog>,
        path: &std::path::Path,
    ) -> (Arc<MappedSharedWalCoordination>, ShmWalCoordination) {
        let io = shared_wal_test_io();
        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, path, 64).unwrap());
        let coordination = ShmWalCoordination::new(shared.clone(), authority.clone());
        (authority, coordination)
    }

    #[cfg(host_shared_wal)]
    fn active_shared_reader_slot_count(authority: &MappedSharedWalCoordination) -> usize {
        let reader_slot_count = authority.snapshot().reader_slot_count;
        (0..reader_slot_count)
            .filter(|&slot_index| authority.reader_owner(slot_index).is_some())
            .count()
    }

    #[cfg(host_shared_wal)]
    fn write_test_wal_with_single_commit_frame(
        io: &Arc<dyn IO>,
        wal_path: &std::path::Path,
    ) -> SharedWalCoordinationHeader {
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let mut wal_header = sqlite3_ondisk::WalHeader {
            page_size: 4096,
            checkpoint_seq: 5,
            salt_1: 17,
            salt_2: 23,
            ..sqlite3_ondisk::WalHeader::new()
        };
        let use_native_endian = cfg!(target_endian = "big") == ((wal_header.magic & 1) != 0);
        let mut header_prefix = [0u8; WAL_HEADER_SIZE - 8];
        header_prefix[0..4].copy_from_slice(&wal_header.magic.to_be_bytes());
        header_prefix[4..8].copy_from_slice(&wal_header.file_format.to_be_bytes());
        header_prefix[8..12].copy_from_slice(&wal_header.page_size.to_be_bytes());
        header_prefix[12..16].copy_from_slice(&wal_header.checkpoint_seq.to_be_bytes());
        header_prefix[16..20].copy_from_slice(&wal_header.salt_1.to_be_bytes());
        header_prefix[20..24].copy_from_slice(&wal_header.salt_2.to_be_bytes());
        let header_checksum =
            sqlite3_ondisk::checksum_wal(&header_prefix, &wal_header, (0, 0), use_native_endian);
        wal_header.checksum_1 = header_checksum.0;
        wal_header.checksum_2 = header_checksum.1;

        io.wait_for_completion(
            sqlite3_ondisk::begin_write_wal_header(file.as_ref(), &wal_header, None).unwrap(),
        )
        .unwrap();

        let buffer_pool = BufferPool::begin_init(io, BufferPool::TEST_ARENA_SIZE);
        buffer_pool
            .finalize_with_page_size(wal_header.page_size as usize)
            .unwrap();
        #[allow(unused_mut)]
        let mut page = vec![0x5a; wal_header.page_size as usize];
        #[cfg(feature = "checksum")]
        crate::storage::checksum::ChecksumContext::new()
            .add_checksum_to_page(&mut page, 7)
            .unwrap();
        let (frame_checksum, frame_buf) = sqlite3_ondisk::prepare_wal_frame(
            &buffer_pool,
            &wal_header,
            header_checksum,
            wal_header.page_size,
            7,
            1,
            &page,
        );
        let c = file
            .pwrite(
                WAL_HEADER_SIZE as u64,
                frame_buf,
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();
        let c = file
            .sync(Completion::new_sync(|_| {}), crate::io::FileSyncType::Fsync)
            .unwrap();
        io.wait_for_completion(c).unwrap();

        SharedWalCoordinationHeader {
            max_frame: 1,
            nbackfills: 0,
            transaction_count: 9,
            visibility_generation: 3,
            checkpoint_seq: wal_header.checkpoint_seq,
            checkpoint_epoch: 7,
            page_size: wal_header.page_size,
            salt_1: wal_header.salt_1,
            salt_2: wal_header.salt_2,
            checksum_1: frame_checksum.0,
            checksum_2: frame_checksum.1,
            reader_slot_count: 64,
        }
    }

    #[cfg(host_shared_wal)]
    fn open_test_db_file_for_wal(
        io: &Arc<dyn IO>,
        wal_path: &std::path::Path,
    ) -> Arc<dyn DatabaseStorage> {
        let db_path = wal_path.with_extension("db");
        Arc::new(DatabaseFile::new(
            io.open_file(db_path.to_str().unwrap(), crate::OpenFlags::Create, false)
                .unwrap(),
        ))
    }

    #[test]
    #[cfg(host_shared_wal)]
    fn test_read_frame_keeps_epoch_from_issue_time() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("epoch-race.db-wal");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);

        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file.clone()).unwrap();
        let deferred_file = Arc::new(DeferredReadFile::new(file));
        {
            let mut shared = shared.current().write();
            shared.runtime.file = Some(deferred_file.clone());
            shared
                .runtime
                .epoch
                .store(snapshot.checkpoint_epoch, Ordering::Release);
        }

        let coordination: Arc<dyn WalCoordination> = Arc::new(make_test_coordination(&shared));
        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        buffer_pool
            .finalize_with_page_size(snapshot.page_size as usize)
            .unwrap();
        let wal = WalFile::new_with_coordination(
            io.clone(),
            coordination,
            (
                (snapshot.checksum_1, snapshot.checksum_2),
                snapshot.max_frame,
            ),
            buffer_pool.clone(),
        );

        let page = Arc::new(crate::storage::pager::Page::new(7));
        let issued_epoch = wal.coordination.checkpoint_epoch();
        let completion = wal
            .read_frame(first(1), page.clone(), buffer_pool, None)
            .unwrap();

        wal.increment_checkpoint_epoch();
        deferred_file.complete_pending_reads();
        io.wait_for_completion(completion).unwrap();

        assert_eq!(
            page.wal_tag_pair(),
            (1, issued_epoch),
            "WAL reads must retain the epoch from when the read was issued"
        );
    }

    #[cfg(test)]
    fn read_slots_with_readers(shared: &WalFileShared) -> Vec<usize> {
        shared
            .runtime
            .read_locks
            .iter()
            .enumerate()
            .filter_map(|(slot, lock)| {
                let state = lock.0.load(Ordering::Acquire);
                let has_readers = (state & super::TursoRwLock::READER_COUNT_MASK) != 0;
                has_readers.then_some(slot)
            })
            .collect()
    }

    fn wal_header_snapshot(shared: &Arc<SharedLog>) -> (u32, u32, u32, u32) {
        // (checkpoint_seq, salt1, salt2, page_size)
        let shared_guard = shared.current().read();
        let hdr = shared_guard.metadata.wal_header.lock();
        (hdr.checkpoint_seq, hdr.salt_1, hdr.salt_2, hdr.page_size)
    }

    #[test]
    fn test_wal_connection_state_round_trip() {
        let (_shared, wal) = make_test_wal();
        let state = WalConnectionState::new(
            WalSnapshot {
                max_frame: 11,
                nbackfills: 7,
                last_checksum: (31, 47),
                checkpoint_seq: 5,
                transaction_count: 13,
            },
            ReadGuardKind::ReadMark(SegmentId::Second, NonZeroUsize::new(3).unwrap()),
        );

        wal.install_connection_state(state);

        assert_eq!(wal.connection_state(), state);
        assert_eq!(wal.connection_state().snapshot.min_frame(), 8);
    }

    #[test]
    fn test_wal_explicit_backend_constructor_does_not_keep_shared_handle() {
        let io = shared_wal_test_io();
        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination: Arc<dyn WalCoordination> =
            Arc::new(InProcessWalCoordination::new(shared.clone()));

        assert_eq!(Arc::strong_count(&shared), 2);

        let _wal = WalFile::new_with_coordination(io, coordination, ((0, 0), 0), buffer_pool);

        assert_eq!(Arc::strong_count(&shared), 2);
    }

    #[test]
    fn test_mvcc_refresh_updates_snapshot_only_when_no_read_guard_is_held() {
        let (shared, wal) = make_test_wal();
        let initial = WalSnapshot {
            max_frame: 4,
            nbackfills: 2,
            last_checksum: (9, 10),
            checkpoint_seq: 1,
            transaction_count: 3,
        };
        set_shared_snapshot(&shared, initial);
        wal.install_connection_state(WalConnectionState::new(
            initial,
            ReadGuardKind::ReadMark(SegmentId::First, NonZeroUsize::new(2).unwrap()),
        ));

        assert!(!wal.mvcc_refresh_if_db_changed());

        let updated = WalSnapshot {
            max_frame: 8,
            nbackfills: 5,
            last_checksum: (21, 34),
            checkpoint_seq: 7,
            transaction_count: 4,
        };
        set_shared_snapshot(&shared, updated);

        // A held read guard pins this connection's WAL view; the refresh must not
        // advance it past the snapshot an active transaction captured.
        assert!(!wal.mvcc_refresh_if_db_changed());
        assert_eq!(
            wal.connection_state(),
            WalConnectionState::new(
                initial,
                ReadGuardKind::ReadMark(SegmentId::First, NonZeroUsize::new(2).unwrap())
            )
        );

        // With no read guard held the refresh picks up the new shared snapshot.
        wal.install_connection_state(WalConnectionState::new(initial, ReadGuardKind::None));
        assert!(wal.mvcc_refresh_if_db_changed());
        assert_eq!(
            wal.connection_state(),
            WalConnectionState::new(updated, ReadGuardKind::None)
        );
    }

    /// Do: make a header cell, write the header's generation through a guard, then replace the
    /// whole header through another. Expect: the generation read without the lock is the
    /// header's each time (store.md decision 28: a reader's snapshot takes it lock-free).
    #[test]
    fn a_header_cells_generation_follows_every_write() {
        use super::{HeaderCell, WalHeader};
        let cell = HeaderCell::new(WalHeader {
            checkpoint_seq: 3,
            ..WalHeader::new()
        });
        assert_eq!(cell.checkpoint_seq(), 3);
        cell.lock().checkpoint_seq = 7;
        assert_eq!(cell.checkpoint_seq(), 7);
        *cell.lock() = WalHeader {
            checkpoint_seq: 9,
            salt_1: 1,
            ..WalHeader::new()
        };
        assert_eq!(cell.checkpoint_seq(), 9);
        assert_eq!(cell.lock().salt_1, 1);
        assert_eq!(cell.checkpoint_seq(), cell.lock().checkpoint_seq);
    }

    #[test]
    fn latest_frame_in_range_returns_the_newest_frame_inside_the_range() {
        let shared = SharedLog::new(WalFileShared::new_noop());
        let shared = shared.current().read();
        let latest_frame_in_range = |frames: &[u64], range: &std::ops::RangeInclusive<u64>| {
            shared.runtime.latest_frame_in_range(frames, range)
        };
        let frames = [2, 5, 9, 14];
        assert_eq!(latest_frame_in_range(&frames, &(0..=20)), Some(14));
        assert_eq!(latest_frame_in_range(&frames, &(0..=13)), Some(9));
        assert_eq!(latest_frame_in_range(&frames, &(5..=8)), Some(5));
        assert_eq!(latest_frame_in_range(&frames, &(9..=9)), Some(9));
        assert_eq!(latest_frame_in_range(&frames, &(6..=8)), None);
        assert_eq!(latest_frame_in_range(&frames, &(15..=20)), None);
        assert_eq!(latest_frame_in_range(&frames, &(0..=1)), None);
        let empty_range = std::ops::RangeInclusive::new(9, 5);
        assert_eq!(latest_frame_in_range(&frames, &empty_range), None);
        assert_eq!(latest_frame_in_range(&[], &(0..=20)), None);
    }

    #[test]
    fn in_process_frame_lookups_compare_few_frames_when_a_page_has_many_frames() {
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination = make_test_coordination(&shared);
        let frame_count = 1000u64;
        for frame_id in 1..=frame_count {
            coordination.cache_frame(7, frame_id);
        }
        let max_frames_compared = 2 * u64::from(frame_count.ilog2() + 1);
        let frames_compared = || {
            shared
                .current()
                .read()
                .runtime
                .take_frames_compared_for_tests()
        };
        frames_compared();

        for (min_frame, max_frame) in [(1, 10), (500, 990)] {
            assert_eq!(
                coordination.find_frame_locked(SegmentId::First, 7, min_frame, max_frame, None),
                Some(max_frame)
            );
            assert!((1..=max_frames_compared).contains(&frames_compared()));
            // Amphora: the checkpointer's list comes from the frames' own list (decision 24); the
            // scan of every page it falls back on compares as few frames.
            assert_eq!(
                coordination.iter_latest_frames(min_frame, max_frame),
                vec![(7, max_frame)]
            );
            assert_eq!(frames_compared(), 0);
            assert_eq!(
                shared
                    .current()
                    .read()
                    .runtime
                    .scan_latest_frames(min_frame, max_frame),
                vec![(7, max_frame)]
            );
            assert!((1..=max_frames_compared).contains(&frames_compared()));
        }
    }

    /// Do: one reader holds the shared log's record registry, which a read of a packed or mixed
    /// generation consults twice a page, while another reader asks it for a published record's
    /// slots. Expect: the second answers while the first still holds it, so a reader taken off
    /// its CPU mid-lookup holds up no other read (`docs/design/store.md`, decision of lane
    /// perf-Q6). The wait on the answer is a hang guard, not a measure.
    #[test]
    fn q6_reads_of_the_record_registry_do_not_wait_for_each_other() {
        let shared = WalFileShared::new_noop();
        let records = shared.read().runtime.records.clone();
        records.write().publish(9, 2);
        let held = records.read();
        let (tx, rx) = std::sync::mpsc::channel();
        let other = records.clone();
        let reader = std::thread::spawn(move || {
            let answer = other.read().slots_of(9);
            tx.send(answer).unwrap();
        });
        let answer = rx.recv_timeout(std::time::Duration::from_secs(600));
        assert_eq!(held.slots_of(9), Some(2));
        drop(held);
        reader.join().unwrap();
        assert_eq!(
            answer,
            Ok(Some(2)),
            "a read of the registry waited for another read"
        );
    }

    /// Do: one reader holds the frame cache, as a read of a packed record's pages holds it while it
    /// copies a page's frames, while another reader asks for the page's frames and its latest one.
    /// Expect: both answer while the first still holds the cache, so a reader taken off its CPU
    /// mid-lookup holds up no other read, and the frames a writer appends once the first lets go are
    /// in the next answer (`docs/design/store.md`, decision of lane perf-Q8). The wait on the answer
    /// is a hang guard, not a measure.
    #[test]
    fn q8_reads_of_the_frame_cache_do_not_wait_for_each_other() {
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination = Arc::new(make_test_coordination(&shared));
        coordination.cache_frame(7, 3);
        coordination.cache_frame(7, 5);
        let log = shared.current().read();
        let held = log.runtime.frame_cache.read();
        let (tx, rx) = std::sync::mpsc::channel();
        let other = Arc::clone(&coordination);
        let reader = std::thread::spawn(move || {
            let frames = other.page_frames(SegmentId::First, 7, 5, 4);
            let latest = other.latest_frame(7, 4);
            tx.send((frames, latest)).unwrap();
        });
        let answer = rx.recv_timeout(std::time::Duration::from_secs(600));
        assert_eq!(held.get(&7).map(PageFrames::as_slice), Some(&[3u64, 5][..]));
        drop(held);
        drop(log);
        reader.join().unwrap();
        assert_eq!(
            answer,
            Ok((vec![3, 5], Some(3))),
            "a read of the frame cache waited for another read"
        );
        coordination.cache_frame(7, 9);
        assert_eq!(
            coordination.page_frames(SegmentId::First, 7, 9, 2),
            vec![5, 9],
            "a read after an append misses its frame"
        );
    }

    /// Do: random appends of frames and of packed records, rewinds into frames and records,
    /// rollbacks and restarts, and after each the latest frames of random ranges. Expect: what a
    /// scan of every page the log holds finds, the frames' own list answering most of the ranges
    /// (Amphora's `docs/design/store.md`, decision 24).
    #[test]
    fn the_checkpointers_list_is_what_a_scan_of_every_page_finds() {
        use rand_chacha::{
            rand_core::{RngCore, SeedableRng},
            ChaCha8Rng,
        };
        let mut listed = 0u64;
        for seed in 0..20u64 {
            let shared = SharedLog::new(WalFileShared::new_noop());
            let coordination = make_test_coordination(&shared);
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            // The frame the next append goes to.
            let mut next = 1u64;
            for _ in 0..400 {
                match rng.next_u64() % 10 {
                    0..=5 => {
                        coordination.cache_frame(rng.next_u64() % 40, next);
                        next += 1;
                    }
                    6 => {
                        let slots = u32::try_from(1 + rng.next_u64() % 3).unwrap();
                        let pages: Vec<u64> = (0..1 + rng.next_u64() % 4)
                            .map(|_| rng.next_u64() % 40)
                            .collect();
                        let mut pages = pages.into_iter();
                        coordination.cache_record(next, slots, &mut pages);
                        next += u64::from(slots);
                    }
                    7 if next > 2 => {
                        // Slots written again from below the end, by a frame or a record: a
                        // rewind, which may cut into a record.
                        next = 1 + rng.next_u64() % (next - 1);
                        if rng.next_u64() % 2 == 0 {
                            coordination.cache_frame(rng.next_u64() % 40, next);
                            next += 1;
                        } else {
                            let slots = u32::try_from(1 + rng.next_u64() % 3).unwrap();
                            let mut pages = [rng.next_u64() % 40, rng.next_u64() % 40].into_iter();
                            coordination.cache_record(next, slots, &mut pages);
                            next += u64::from(slots);
                        }
                    }
                    8 if next > 2 => {
                        let to = rng.next_u64() % (next - 1);
                        coordination.rollback_cache(to);
                        next = to + 1;
                    }
                    9 if rng.next_u64() % 8 == 0 => {
                        shared.current().read().runtime.read_index.invalidate();
                        shared.current().write().runtime.frame_cache.write().clear();
                        shared
                            .current()
                            .read()
                            .runtime
                            .frame_cache_high_water
                            .store(0, Ordering::Release);
                        shared.current().read().runtime.records.write().clear();
                        shared.current().read().runtime.changes.lock().reset();
                        next = 1;
                    }
                    _ => {}
                }
                for _ in 0..3 {
                    let max_frame = rng.next_u64() % (next + 1);
                    let min_frame = 1 + rng.next_u64() % (max_frame + 1);
                    let scanned = shared
                        .current()
                        .read()
                        .runtime
                        .scan_latest_frames(min_frame, max_frame);
                    if shared
                        .current()
                        .read()
                        .runtime
                        .changes
                        .lock()
                        .entries(min_frame - 1, max_frame)
                        .is_some()
                    {
                        listed += 1;
                    }
                    assert_eq!(
                        coordination.iter_latest_frames(min_frame, max_frame),
                        scanned,
                        "seed {seed}, frames {min_frame}..={max_frame}"
                    );
                }
            }
        }
        assert!(listed > 10_000, "the list answered {listed} ranges");
    }

    /// Do (T-G3.2.1): random appends of frames and records, rewinds into them, rollbacks,
    /// checkpoints (the snapshot's first frame moved on) and log restarts, and after each, every
    /// page read at random snapshots through the lock-free lookup. Expect: the frame the index read
    /// under its lock gives, or none, for every read; most reads answered without the lock.
    #[test]
    fn g3_2_lock_free_page_reads_find_the_frame_the_locked_index_finds() {
        use super::super::log_index::Lookup;
        use rand_chacha::{
            rand_core::{RngCore, SeedableRng},
            ChaCha8Rng,
        };
        let mut answered = 0u64;
        let mut reads = 0u64;
        for seed in 0..12u64 {
            let shared = SharedLog::new(WalFileShared::new_noop());
            let coordination = make_test_coordination(&shared);
            let read_index = shared.current().read().runtime.read_index.clone();
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            let mut next = 1u64;
            // The first frame a snapshot reads: past what a checkpoint copied.
            let mut first = 1u64;
            for _ in 0..300 {
                match rng.next_u64() % 12 {
                    0..=5 => {
                        coordination.cache_frame(rng.next_u64() % 40, next);
                        next += 1;
                    }
                    6 => {
                        let slots = u32::try_from(1 + rng.next_u64() % 3).unwrap();
                        let pages: Vec<u64> = (0..1 + rng.next_u64() % 4)
                            .map(|_| rng.next_u64() % 40)
                            .collect();
                        coordination.cache_record(next, slots, &mut pages.into_iter());
                        next += u64::from(slots);
                    }
                    7 if next > 2 => {
                        next = 1 + rng.next_u64() % (next - 1);
                        first = first.min(next);
                        coordination.cache_frame(rng.next_u64() % 40, next);
                        next += 1;
                    }
                    8 if next > 2 => {
                        let to = rng.next_u64() % (next - 1);
                        coordination.rollback_cache(to);
                        next = to + 1;
                        first = first.min(next);
                    }
                    9 => first = 1 + rng.next_u64() % next,
                    10 if rng.next_u64() % 4 == 0 => {
                        // The log restarted: its frames gone, the next one frame 1.
                        let guard = shared.current().write();
                        guard.runtime.read_index.invalidate();
                        guard.runtime.frame_cache.write().clear();
                        guard
                            .runtime
                            .frame_cache_high_water
                            .store(0, Ordering::Release);
                        guard.runtime.records.write().clear();
                        guard.runtime.changes.lock().reset();
                        drop(guard);
                        next = 1;
                        first = 1;
                    }
                    _ => {}
                }
                for _ in 0..4 {
                    let max_frame = rng.next_u64() % next;
                    let min_frame = first.min(max_frame.max(1));
                    // Past the bitmap's words too: 64 and up are past every page written.
                    for page in (0..48u64).chain([64, 200, 1 << 40]) {
                        let locked = coordination.find_frame_locked(
                            shared.current_id(),
                            page,
                            min_frame,
                            max_frame,
                            None,
                        );
                        let index = |build: &mut super::super::log_index::FromIndex<'_>| {
                            let guard = shared.current().read();
                            build(&guard.runtime.frame_cache.read());
                        };
                        reads += 1;
                        match read_index.find(page, min_frame, max_frame, &index) {
                            Lookup::Ask => {}
                            Lookup::Absent => {
                                answered += 1;
                                assert_eq!(
                                    locked, None,
                                    "seed {seed} page {page} {min_frame}..={max_frame}"
                                );
                            }
                            Lookup::Frame(frame) => {
                                answered += 1;
                                assert_eq!(
                                    locked,
                                    Some(frame),
                                    "seed {seed} page {page} {min_frame}..={max_frame}"
                                );
                            }
                        }
                        assert_eq!(
                            coordination.find_frame(
                                SegmentId::First,
                                page,
                                min_frame,
                                max_frame,
                                None
                            ),
                            locked,
                            "seed {seed} page {page} {min_frame}..={max_frame}"
                        );
                    }
                }
            }
        }
        // Non-vacuity: the way answers most reads itself (the filter alone answers the pages
        // the log doesn't hold, 8 of every 48 at least).
        assert!(answered * 6 > reads, "answered {answered} of {reads}");
    }

    /// AUDIT 2.1 (perf-B4): a page past every page the log holds, past the bitmap's words, is
    /// answered absent by the lock-free lookup itself, not asked under the lock; one the log holds
    /// still finds its frame.
    #[test]
    fn audit_2_1_a_page_past_the_logs_highest_is_absent_without_the_lock() {
        use super::super::log_index::Lookup;
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination = make_test_coordination(&shared);
        for page in 1..=100u64 {
            coordination.cache_frame(page, page);
        }
        let read_index = shared.current().read().runtime.read_index.clone();
        let index = |build: &mut super::super::log_index::FromIndex<'_>| {
            let guard = shared.current().read();
            build(&guard.runtime.frame_cache.read());
        };
        for page in [101, 128, 4096, 1 << 40] {
            assert_eq!(
                read_index.find(page, 1, 100, &index),
                Lookup::Absent,
                "page {page}"
            );
            assert_eq!(
                coordination.find_frame(SegmentId::First, page, 1, 100, None),
                None,
                "page {page}"
            );
        }
        let held = read_index.find(100, 1, 100, &index);
        assert!(matches!(held, Lookup::Frame(100) | Lookup::Ask), "{held:?}");
        assert_eq!(
            coordination.find_frame(SegmentId::First, 100, 1, 100, None),
            Some(100)
        );
    }

    /// Do (T-G3.2.1): one writer appends frames in commits (some appended and rolled back), while
    /// four readers read every page at random committed snapshots through the lock-free lookup.
    /// Expect: the frame the index read under its lock gives, or none, for every read.
    #[test]
    fn g3_2_readers_beside_a_writer_find_the_frame_the_locked_index_finds() {
        use crate::sync::atomic::{AtomicBool, AtomicU64};
        use rand_chacha::{
            rand_core::{RngCore, SeedableRng},
            ChaCha8Rng,
        };
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination = make_test_coordination(&shared);
        let committed = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for reader in 0..4u64 {
                let (coordination, committed, done) = (&coordination, &committed, &done);
                scope.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(reader);
                    let mut rounds = 0u64;
                    while !done.load(Ordering::Acquire) || rounds < 10 {
                        rounds += 1;
                        let upto = committed.load(Ordering::Acquire);
                        let max_frame = rng.next_u64() % (upto + 1);
                        let min_frame = 1 + rng.next_u64() % (max_frame + 1);
                        for page in 0..48u64 {
                            let fast = coordination.find_frame(
                                SegmentId::First,
                                page,
                                min_frame,
                                max_frame,
                                None,
                            );
                            let locked = coordination.find_frame_locked(
                                coordination.log.current_id(),
                                page,
                                min_frame,
                                max_frame,
                                None,
                            );
                            assert_eq!(fast, locked, "page {page} {min_frame}..={max_frame}");
                        }
                    }
                });
            }
            let mut rng = ChaCha8Rng::seed_from_u64(99);
            let mut next = 1u64;
            for _ in 0..2_000 {
                let frames = 1 + rng.next_u64() % 4;
                for _ in 0..frames {
                    coordination.cache_frame(rng.next_u64() % 40, next);
                    next += 1;
                }
                if rng.next_u64() % 5 == 0 {
                    let to = committed.load(Ordering::Acquire);
                    coordination.rollback_cache(to);
                    next = to + 1;
                } else {
                    committed.store(next - 1, Ordering::Release);
                }
            }
            done.store(true, Ordering::Release);
        });
    }

    /// Do (T-G3.2.1): change the log's header through its lock, then read it through the
    /// coordination's lock-free copy. Expect: the header as last written, each time.
    #[test]
    fn g3_2_the_header_read_without_its_lock_is_the_last_one_written() {
        let shared = SharedLog::new(WalFileShared::new_noop());
        let coordination = make_test_coordination(&shared);
        for round in 1..50u32 {
            {
                let guard = shared.current().read();
                let mut header = guard.metadata.wal_header.lock();
                header.checkpoint_seq = round;
                header.salt_1 = round * 3;
                header.salt_2 = round * 7;
                header.checksum_1 = round * 11;
                header.checksum_2 = round * 13;
            }
            let header = coordination.wal_header();
            assert_eq!(
                (
                    header.checkpoint_seq,
                    header.salt_1,
                    header.salt_2,
                    header.checksum_1,
                    header.checksum_2
                ),
                (round, round * 3, round * 7, round * 11, round * 13)
            );
        }
    }

    /// AUDIT 2.1 (decision 40): what a page read's frame lookup costs with the log full,
    /// at one reader and at every thread the machine runs. The suite's reads can't show it: its
    /// settle truncates the log, so `find_frame` is reached with no frames. Run it, release:
    /// `cargo test -p amphora-engine --release --lib g3_2_log_lookup_bench -- --ignored --nocapture`
    /// (`AMPHORA_LOOKUP_BENCH_PAGES`, the database's pages the log holds, default the suite's
    /// 200,000-item database: 32,612 pages; `_LOOKUPS`, a thread's). Half the pages read aren't in
    /// the log (the filter's case). It prints lookups a second; it asserts nothing about
    /// time, only that the lookup answers as the index does.
    #[test]
    #[ignore = "micro-benchmark: run on a quiet machine, release"]
    fn g3_2_log_lookup_bench() {
        use rand_chacha::{
            rand_core::{RngCore, SeedableRng},
            ChaCha8Rng,
        };
        let size = |name: &str, default: u64| {
            std::env::var(name)
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(default)
        };
        let pages = size("AMPHORA_LOOKUP_BENCH_PAGES", 32_612);
        let lookups = size("AMPHORA_LOOKUP_BENCH_LOOKUPS", 2_000_000);
        let cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        for threads in [1, cores] {
            let shared = SharedLog::new(WalFileShared::new_noop());
            let coordination = make_test_coordination(&shared);
            // Every page written twice, as a run of commits does: 2 x pages frames.
            let mut frame = 0u64;
            for _ in 0..2 {
                for page in 1..=pages {
                    frame += 1;
                    coordination.cache_frame(page, frame);
                }
            }
            let max_frame = frame;
            let began = std::time::Instant::now();
            std::thread::scope(|scope| {
                for reader in 0..threads {
                    let coordination = &coordination;
                    scope.spawn(move || {
                        let mut rng = ChaCha8Rng::seed_from_u64(reader as u64);
                        for _ in 0..lookups {
                            let page = 1 + rng.next_u64() % (2 * pages);
                            let found =
                                coordination.find_frame(SegmentId::First, page, 1, max_frame, None);
                            let expected = (page <= pages).then_some(page + pages);
                            assert_eq!(found, expected, "page {page}");
                        }
                    });
                }
            });
            let seconds = began.elapsed().as_secs_f64();
            let total = lookups as f64 * threads as f64;
            println!(
                "g3_2_log_lookup_bench threads={threads} lookups_per_s={:.0} ns_per_lookup_per_thread={:.1}",
                total / seconds,
                seconds * 1e9 / lookups as f64
            );
        }
    }

    #[test]
    fn test_in_process_coordination_uses_shared_authority() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);
        let snapshot = WalSnapshot {
            max_frame: 9,
            nbackfills: 3,
            last_checksum: (55, 89),
            checkpoint_seq: 7,
            transaction_count: 11,
        };
        set_shared_snapshot(&shared, snapshot);
        {
            let guard = shared.current().write();
            guard.runtime.epoch.store(5, Ordering::Release);
            guard.runtime.frame_cache.write().extend([
                (1, PageFrames::from(vec![1, 4, 8])),
                (2, PageFrames::from(vec![2, 6])),
                (3, PageFrames::One(3)),
            ]);
        }

        assert_eq!(coordination.load_snapshot(), snapshot);
        assert_eq!(coordination.checkpoint_epoch(), 5);
        assert_eq!(
            coordination.find_frame(SegmentId::First, 1, 4, 9, None),
            Some(8)
        );
        assert_eq!(
            coordination.find_frame(SegmentId::First, 2, 4, 9, Some(5)),
            Some(2)
        );
        assert_eq!(coordination.iter_latest_frames(4, 9), vec![(1, 8), (2, 6)]);

        coordination.publish_commit(WalCommitState {
            max_frame: 12,
            last_checksum: (144, 233),
            transaction_count: 12,
        });
        let published = coordination.load_snapshot();
        assert_eq!(published.max_frame, 12);
        assert_eq!(published.last_checksum, (144, 233));
        assert_eq!(published.transaction_count, 12);
        assert_eq!(published.nbackfills, snapshot.nbackfills);
        assert_eq!(published.checkpoint_seq, snapshot.checkpoint_seq);
    }

    #[test]
    fn test_in_process_coordination_publishes_checkpoint_and_switch_state() {
        let dir = tempfile::tempdir().unwrap();
        let second = dir.path().join("test.db-wal2");
        let shared = SharedLog::with_segments(
            WalFileShared::new_noop(),
            WalFileShared::new_noop(),
            Segments::new(SegmentId::First),
            Some(second.to_str().unwrap().to_owned()),
        );
        let coordination = make_test_coordination(&shared);
        let io = PlatformIO::new().unwrap();
        let snapshot = WalSnapshot {
            max_frame: 9,
            nbackfills: 3,
            last_checksum: (55, 89),
            checkpoint_seq: 7,
            transaction_count: 11,
        };
        set_shared_snapshot(&shared, snapshot);
        {
            let guard = shared.current().write();
            let mut header = guard.metadata.wal_header.lock();
            header.page_size = 4096;
            header.checksum_1 = 144;
            header.checksum_2 = 233;
            guard.metadata.initialized.store(true, Ordering::Release);
            guard.runtime.epoch.store(5, Ordering::Release);
            guard.runtime.frame_cache.write().extend([
                (1, PageFrames::from(vec![1, 4, 8])),
                (2, PageFrames::from(vec![2, 6])),
            ]);
        }

        coordination.publish_backfill(8);
        assert_eq!(coordination.load_snapshot().nbackfills, 8);
        assert_eq!(coordination.bump_checkpoint_epoch(), 5);
        assert_eq!(coordination.checkpoint_epoch(), 6);

        // A read on a mark of the current segment keeps the log from starting again, and no more
        // once it ends.
        assert!(coordination.try_read_mark_shared(1));
        assert!(matches!(
            coordination.switch_unread(&io),
            Err(LimboError::Busy)
        ));
        coordination.unlock_read_mark(1);
        assert_eq!(
            coordination.switch_unread(&io).unwrap(),
            Some(SegmentId::Second)
        );
        let restarted = coordination.load_snapshot();

        assert_eq!(restarted.max_frame, 0);
        assert_eq!(restarted.nbackfills, 0);
        assert_eq!(restarted.last_checksum, (144, 233));
        assert_eq!(restarted.checkpoint_seq, 8);
        assert_eq!(restarted.transaction_count, 11);

        let guard = shared.current().read();
        assert_eq!(guard.runtime.read_locks[0].get_value(), 0);
        assert_eq!(guard.runtime.read_locks[1].get_value(), 0);
        for lock in &guard.runtime.read_locks[2..] {
            assert_eq!(lock.get_value(), READMARK_NOT_USED);
        }
        assert!(guard.runtime.frame_cache.read().is_empty());
        assert!(!guard.metadata.initialized.load(Ordering::Acquire));
    }

    #[test]
    fn test_in_process_coordination_manages_frame_cache() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);

        // Frames are cached in WAL append order (globally ascending): page 7 at
        // frame 2, page 9 at frame 4, page 7 again at frame 5.
        coordination.cache_frame(7, 2);
        coordination.cache_frame(9, 4);
        coordination.cache_frame(7, 5);

        assert_eq!(
            coordination.find_frame(SegmentId::First, 7, 0, 5, None),
            Some(5)
        );
        assert_eq!(coordination.iter_latest_frames(0, 5), vec![(7, 5), (9, 4)]);

        coordination.rollback_cache(4);

        assert_eq!(
            coordination.find_frame(SegmentId::First, 7, 0, 5, None),
            Some(2)
        );
        assert_eq!(coordination.iter_latest_frames(0, 5), vec![(7, 2), (9, 4)]);
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&7)
                .map(PageFrames::as_slice),
            Some(&[2u64][..])
        );
    }

    /// Regression test for WAL frame-index aliasing corruption: when a WAL
    /// frame slot is reused for a different page (the append position rewinds
    /// to an already-cached frame — e.g. an aborted/uncommitted append's slots
    /// being overwritten, or a different connection reusing the slots), the
    /// stale `page -> frame` mapping for that slot must be purged. Otherwise
    /// `find_frame` can hand a page a frame number whose slot now physically
    /// holds a different page, and the reader gets the wrong page's bytes
    /// (surfacing as "non-index page" / "Invalid page type" / corruption).
    #[test]
    fn cache_frame_purges_stale_mapping_on_frame_slot_reuse() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);

        // Ascending append: page 7 @3, page 9 @4, page 7 @5.
        coordination.cache_frame(7, 3);
        coordination.cache_frame(9, 4);
        coordination.cache_frame(7, 5);
        assert_eq!(
            coordination.find_frame(SegmentId::First, 9, 0, 10, None),
            Some(4)
        );

        // The append position rewinds and frame slots 4 and 5 are overwritten,
        // now belonging to page 11 (@4) and page 13 (@5). The earlier owners of
        // those slots (page 9 @4, page 7 @5) must no longer be reachable.
        coordination.cache_frame(11, 4);
        coordination.cache_frame(13, 5);

        assert_eq!(
            coordination.find_frame(SegmentId::First, 9, 0, 10, None),
            None,
            "stale page 9 -> frame 4 mapping must be purged once slot 4 is reused"
        );
        assert_eq!(
            coordination.find_frame(SegmentId::First, 11, 0, 10, None),
            Some(4),
            "page 11 now owns frame slot 4"
        );
        assert_eq!(
            coordination.find_frame(SegmentId::First, 13, 0, 10, None),
            Some(5),
            "page 13 now owns frame slot 5"
        );
        // Page 7's still-valid lower frame (3) survives; its stale 5 is gone.
        assert_eq!(
            coordination.find_frame(SegmentId::First, 7, 0, 10, None),
            Some(3)
        );
    }

    #[test]
    fn test_savepoint_rollback_discards_frame_cache_past_rollback_point() {
        let (shared, wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);
        set_shared_snapshot(
            &shared,
            WalSnapshot {
                max_frame: 25,
                nbackfills: 0,
                last_checksum: (55, 89),
                checkpoint_seq: 1,
                transaction_count: 3,
            },
        );

        // The connection spilled uncommitted frames past the committed
        // high-water mark (25); a savepoint opened mid-transaction recorded
        // frame 27.
        coordination.cache_frame(7, 10);
        coordination.cache_frame(9, 26);
        coordination.cache_frame(11, 28);
        wal.max_frame.store(30, Ordering::Release);

        wal.rollback(Some(RollbackTo {
            frame: 27,
            checksum: (13, 21),
            checkpoint_seq: 1,
        }));

        // Mappings at or below the rollback point survive, later ones are
        // discarded; frames 26..=27 remain as unpublished spills.
        assert_eq!(
            coordination.find_frame(SegmentId::First, 7, 0, 30, None),
            Some(10)
        );
        assert_eq!(
            coordination.find_frame(SegmentId::First, 9, 0, 30, None),
            Some(26)
        );
        assert_eq!(
            coordination.find_frame(SegmentId::First, 11, 0, 30, None),
            None
        );
        assert_eq!(wal.get_max_frame(), 27);
        assert_eq!(wal.last_checksum(), (13, 21));

        // Rolling back to the committed high-water mark discards every
        // spill.
        wal.rollback(Some(RollbackTo {
            frame: 25,
            checksum: (55, 89),
            checkpoint_seq: 1,
        }));
        assert_eq!(
            coordination.find_frame(SegmentId::First, 9, 0, 30, None),
            None
        );
        assert_eq!(wal.get_max_frame(), 25);
    }

    /// Do: begin a read on the first segment, switch the log so the second is current, begin two
    /// reads there (one on a fully backfilled snapshot), then end the first read. Expect: its
    /// slot is released on the first segment while the second segment's reads keep theirs, the
    /// closing segment's count falls to zero, and no read that counts on the closing segment took
    /// read mark 0 (docs/design/store.md, decision 45: unit 2 and rule 2).
    #[test]
    fn d45_a_read_guard_unlocks_the_slot_of_the_segment_it_locked() {
        use crate::storage::log_segments::{Closing, Segment};
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);
        let snapshot = WalSnapshot {
            max_frame: 5,
            nbackfills: 2,
            last_checksum: (11, 13),
            checkpoint_seq: 1,
            transaction_count: 2,
        };
        set_shared_snapshot(&shared, snapshot);
        let (before, before_span) = coordination.try_begin_read_tx(snapshot).unwrap();
        let ReadGuardKind::ReadMark(SegmentId::First, before_slot) = before else {
            panic!("expected a read mark on the first segment, got {before:?}");
        };

        assert_eq!(
            shared.segments.update(|segments| segments.switch(false)),
            Some(Some(SegmentId::Second))
        );
        shared.second_current.store(true, Ordering::Release);
        set_shared_snapshot(&shared, snapshot);
        let (after, after_span) = coordination.try_begin_read_tx(snapshot).unwrap();
        let ReadGuardKind::ReadMark(SegmentId::Second, after_slot) = after else {
            panic!("expected a read mark on the second segment, got {after:?}");
        };
        let backfilled = WalSnapshot {
            max_frame: 0,
            nbackfills: 0,
            ..snapshot
        };
        set_shared_snapshot(&shared, backfilled);
        let (rule_2, rule_2_span) = coordination.try_begin_read_tx(backfilled).unwrap();
        assert!(
            matches!(rule_2, ReadGuardKind::ReadMark(SegmentId::Second, _)),
            "a read that counts on a closing segment never takes read mark 0, got {rule_2:?}"
        );

        coordination.end_read_tx(before, before_span);
        let first = shared.segment(SegmentId::First).read();
        assert!(
            first.runtime.read_locks[before_slot.get()].write(),
            "the first read's slot is released on the segment it locked"
        );
        first.runtime.read_locks[before_slot.get()].unlock();
        drop(first);
        assert!(
            !shared.segment(SegmentId::Second).read().runtime.read_locks[after_slot.get()].write(),
            "the reads on the second segment keep their slot"
        );

        coordination.end_read_tx(rule_2, rule_2_span);
        coordination.end_read_tx(after, after_span);
        let segments = shared.segments.load();
        assert_eq!(
            segments.state(SegmentId::First),
            Segment::Closing(Closing {
                reads: 0,
                copied: false,
                shipped: true,
            }),
            "every read that counted on the closing segment gave its span back"
        );
        assert_eq!(
            segments.state(SegmentId::Second),
            Segment::Current { reads: 0 }
        );
    }

    /// Do: keep a database and its `-wal` from before a TRUNCATE checkpoint, write again, and put
    /// the new `-wal` (its checkpoint sequence one higher) beside the kept one as `-wal2`; open
    /// that copy. Expect: the second segment current and the first closing with nothing of it
    /// copied, and each segment's last commit frame the one its file had.
    #[test]
    fn d45_open_recovers_both_segments_of_the_log() {
        use crate::storage::log_segments::{Closing, Segment};
        let dir = tempfile::tempdir().unwrap();
        let io = shared_wal_test_io();
        let source = dir.path().join("source.db");
        let copy = dir.path().join("copy.db");
        let (source_path, copy_path) = (source.to_str().unwrap(), copy.to_str().unwrap());
        let db = Database::open_file(io.clone(), source_path, Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("pragma wal_autocheckpoint=0").unwrap();
        conn.execute("create table t(id integer primary key, v text)")
            .unwrap();
        conn.execute("insert into t values(1, 'closing')").unwrap();
        let segment_end = |db: &Database| {
            let segment = db.shared_wal.current().read();
            let sequence = segment.metadata.wal_header.lock().checkpoint_seq;
            (sequence, segment.metadata.max_frame.load(Ordering::Acquire))
        };
        let (closing_seq, closing_frames) = segment_end(&db);
        std::fs::copy(&source, &copy).unwrap();
        std::fs::copy(format!("{source_path}-wal"), format!("{copy_path}-wal")).unwrap();
        conn.execute("pragma wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("insert into t values(2, 'current')").unwrap();
        let (current_seq, current_frames) = segment_end(&db);
        assert_eq!(
            current_seq,
            closing_seq.wrapping_add(1),
            "the log restarted after the checkpoint writes the next sequence"
        );
        assert!(closing_frames > 0 && current_frames > 0);
        std::fs::copy(format!("{source_path}-wal"), format!("{copy_path}-wal2")).unwrap();

        let reopened = Database::open_file(io.clone(), copy_path, Arc::new(SqliteDialect)).unwrap();
        let log = &reopened.shared_wal;
        assert_eq!(log.current_id(), SegmentId::Second);
        let segments = log.segments.load();
        assert_eq!(segments.closing(), Some(SegmentId::First));
        assert_eq!(
            segments.state(SegmentId::First),
            Segment::Closing(Closing {
                reads: 0,
                copied: false,
                shipped: true
            })
        );
        let frames = |id| {
            log.segment(id)
                .read()
                .metadata
                .max_frame
                .load(Ordering::Acquire)
        };
        assert_eq!(frames(SegmentId::First), closing_frames);
        assert_eq!(frames(SegmentId::Second), current_frames);
    }

    /// Decision 45 (lane B25): frames left in a second segment beside a database file with no pages
    /// are a removed database's, as the first segment's are. Do: put a log's file beside no database
    /// as `-wal2`; open a database there and checkpoint it. Expect: the log opens empty, in its first
    /// segment, the file is gone, and the database holds no table.
    #[test]
    fn d45_open_discards_a_second_segment_beside_a_database_with_no_pages() {
        let dir = tempfile::tempdir().unwrap();
        let io = shared_wal_test_io();
        let source = dir.path().join("source.db");
        let left = dir.path().join("left.db");
        let (source_path, left_path) = (source.to_str().unwrap(), left.to_str().unwrap());
        let db = Database::open_file(io.clone(), source_path, Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("pragma wal_autocheckpoint=0").unwrap();
        conn.execute("create table t(id integer primary key, v text)")
            .unwrap();
        conn.execute("insert into t values(1, 'removed')").unwrap();
        std::fs::copy(format!("{source_path}-wal"), format!("{left_path}-wal2")).unwrap();

        let opened = Database::open_file(io, left_path, Arc::new(SqliteDialect)).unwrap();
        assert_eq!(opened.wal_segment(), SegmentId::First);
        assert_eq!(opened.wal_end().1, 0, "no frame of the removed database");
        assert!(!std::path::Path::new(&format!("{left_path}-wal2")).exists());
        let conn = opened.connect(ConnectOpts::new()).unwrap();
        conn.execute("pragma wal_checkpoint(TRUNCATE)").unwrap();
        assert_eq!(count_rows(&conn, "sqlite_schema"), 0);
    }

    fn count_rows(conn: &Arc<Connection>, table: &str) -> i64 {
        let mut stmt = conn
            .prepare(format!("select count(*) from {table}"))
            .unwrap();
        let mut count: i64 = 0;
        stmt.run_with_row_callback(|row| {
            count = row.get(0).unwrap();
            Ok(())
        })
        .unwrap();
        count
    }

    /// A database whose log opens in two segments (the recovery test's copy): its file holds both
    /// tables and their first rows; `-wal`, closing, 10 more rows of `test` and 10 of `other`;
    /// `-wal2`, current, 10 more rows of `test`. `other`'s page is in the closing segment alone.
    fn two_segment_database(dir: &std::path::Path) -> Arc<Database> {
        let io = shared_wal_test_io();
        let source = dir.join("source.db");
        let copy = dir.join("copy.db");
        let (source_path, copy_path) = (source.to_str().unwrap(), copy.to_str().unwrap());
        let db = Database::open_file(io.clone(), source_path, Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("pragma wal_autocheckpoint=0").unwrap();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        conn.execute("create table other(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 1, 10);
        conn.execute("insert into other(value) values ('in the file')")
            .unwrap();
        conn.execute("pragma wal_checkpoint(TRUNCATE)").unwrap();
        bulk_inserts(&conn, 1, 10);
        for _ in 0..10 {
            conn.execute("insert into other(value) values ('closing')")
                .unwrap();
        }
        std::fs::copy(&source, &copy).unwrap();
        std::fs::copy(format!("{source_path}-wal"), format!("{copy_path}-wal")).unwrap();
        conn.execute("pragma wal_checkpoint(TRUNCATE)").unwrap();
        bulk_inserts(&conn, 1, 10);
        std::fs::copy(format!("{source_path}-wal"), format!("{copy_path}-wal2")).unwrap();
        let reopened = Database::open_file(io, copy_path, Arc::new(SqliteDialect)).unwrap();
        assert_eq!(
            reopened.shared_wal.segments.load().closing(),
            Some(SegmentId::First)
        );
        reopened
    }

    /// Do: open a log in two segments; hold a read; checkpoint (PASSIVE), checkpoint again, ask
    /// for a TRUNCATE; end the read; checkpoint again. Expect: the first copies the closing
    /// segment whole and reports it, which leaves it to the read; the second copies nothing of
    /// the current segment while the closing one is unreset, and the TRUNCATE is refused without
    /// restarting the log; the read's end resets the closing segment, and only then is the
    /// current segment copied (decision 45's rules 1 and 2, unit 4).
    #[test]
    fn d45_the_current_segment_is_not_copied_while_the_closing_one_is_unreset() {
        use crate::storage::log_segments::{Closing, Segment};
        let dir = tempfile::tempdir().unwrap();
        let db = two_segment_database(dir.path());
        let log = db.shared_wal.clone();
        let frames = |id| {
            let segment = log.segment(id).read();
            (
                segment.metadata.max_frame.load(Ordering::Acquire),
                segment.metadata.nbackfills.load(Ordering::Acquire),
            )
        };
        let (closing_frames, _) = frames(SegmentId::First);
        let (current_frames, _) = frames(SegmentId::Second);
        let reader = db.connect(ConnectOpts::new()).unwrap();
        reader.execute("begin").unwrap();
        assert_eq!(count_test_table(&reader), 30);

        let conn = db.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load();
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        let copy = run_checkpoint_until_done(&pager, passive);
        assert_eq!(copy.closing, Some(SegmentId::First));
        assert_eq!(copy.wal_total_backfilled, closing_frames);
        assert_eq!(frames(SegmentId::First), (closing_frames, closing_frames));
        assert_eq!(
            log.segments.load().state(SegmentId::First),
            Segment::Closing(Closing {
                reads: 1,
                copied: true,
                shipped: true,
            }),
            "copied and reported, the read keeps it from its reset"
        );

        let held = run_checkpoint_until_done(&pager, passive);
        assert_eq!(held.closing, Some(SegmentId::First));
        assert_eq!(held.wal_checkpoint_backfilled, 0);
        let truncate = CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        };
        let refused = pager
            .io
            .block(|| pager.checkpoint(truncate, crate::SyncMode::Full, true));
        assert!(
            matches!(refused, Err(LimboError::Busy)),
            "a TRUNCATE whose pass copied the closing segment doesn't restart the log: {refused:?}"
        );
        assert_eq!(
            frames(SegmentId::Second),
            (current_frames, 0),
            "the current segment isn't copied while the closing one is unreset"
        );

        assert_eq!(count_test_table(&reader), 30);
        reader.execute("commit").unwrap();
        assert_eq!(log.segments.load().state(SegmentId::First), Segment::Free);
        let current = run_checkpoint_until_done(&pager, passive);
        assert_eq!(current.closing, None);
        assert_eq!(frames(SegmentId::Second), (current_frames, current_frames));
        assert_eq!(count_test_table(&conn), 30);
        assert_eq!(count_rows(&conn, "other"), 11);
    }

    /// Do: open a log in two segments; hold a read; copy the closing segment, whose reset then
    /// waits on that read alone; begin a query's read; end the held read, which resets the
    /// segment; cut the reset segment's file to nothing; read a table whose page only the reset
    /// segment had. Expect: the read counted during the reset counts on the current segment alone
    /// and answers from the current segment and the file, where the copy put that page, never
    /// from the reset segment (decision 45, unit 4).
    #[test]
    fn d45_a_query_read_counted_during_a_checkpoints_reset_never_reads_the_reset_segment() {
        let dir = tempfile::tempdir().unwrap();
        let db = two_segment_database(dir.path());
        let held = db.connect(ConnectOpts::new()).unwrap();
        held.execute("begin").unwrap();
        assert_eq!(count_test_table(&held), 30);
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load();
        let copy = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Passive {
                upper_bound_inclusive: None,
            },
        );
        assert_eq!(copy.closing, Some(SegmentId::First));

        let during = db.connect(ConnectOpts::new()).unwrap();
        during.execute("begin").unwrap();
        assert_eq!(count_test_table(&during), 30);
        held.execute("commit").unwrap();
        assert_eq!(db.shared_wal.segments.load().closing(), None);
        let closing_file = dir.path().join("copy.db-wal");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&closing_file)
            .unwrap()
            .set_len(0)
            .unwrap();
        assert_eq!(count_rows(&during, "other"), 11);
        during.execute("commit").unwrap();
    }

    /// Do: open a log in two segments and, before any checkpoint, read the table whose page only
    /// the closing segment holds, and the one the current segment changed. Expect: every row of
    /// each, the closing segment's page found there and not in the file, which lacks it until
    /// the closing segment's copy (decision 45, unit 5).
    #[test]
    fn d45_a_read_finds_a_page_only_the_closing_segment_holds() {
        let dir = tempfile::tempdir().unwrap();
        let db = two_segment_database(dir.path());
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("begin").unwrap();
        assert_eq!(count_rows(&conn, "other"), 11);
        assert_eq!(count_test_table(&conn), 30);
        conn.execute("commit").unwrap();
        let closing = db.shared_wal.segment(SegmentId::First).read();
        assert_eq!(
            closing.metadata.nbackfills.load(Ordering::Acquire),
            0,
            "nothing of the closing segment was copied"
        );
    }

    /// Do: copy the log whole; with the read mark 0 of the free segment held as a checkpoint whose
    /// pass reset that segment holds it until it lets its locks go, write; let the mark go, and write
    /// again. Expect: the first write taken, in the segment it would have left, and the second in the
    /// other one: a write never fails for a switch it can't make yet.
    #[test]
    fn d45_a_write_beside_a_checkpoint_letting_go_of_the_free_segment_is_taken() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let db = Database::open_file(
            shared_wal_test_io(),
            path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("pragma wal_autocheckpoint=0").unwrap();
        conn.execute("create table t(id integer primary key)")
            .unwrap();
        assert!(db.switch_log(None).unwrap());
        conn.execute("insert into t values(1)").unwrap();
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        for _ in 0..2 {
            run_checkpoint_until_done(&conn.pager.load(), passive);
        }
        assert_eq!(db.wal_segment(), SegmentId::Second);
        let mark = |held: bool| {
            let free = db.shared_wal.segment(SegmentId::First).read();
            if held {
                assert!(free.runtime.read_locks[0].write());
            } else {
                free.runtime.read_locks[0].unlock();
            }
        };
        mark(true);
        conn.execute("insert into t values(2)").unwrap();
        assert_eq!(db.wal_segment(), SegmentId::Second);
        mark(false);
        run_checkpoint_until_done(&conn.pager.load(), passive);
        conn.execute("insert into t values(3)").unwrap();
        assert_eq!(db.wal_segment(), SegmentId::First);
        assert_eq!(count_rows(&conn, "t"), 3);
    }

    /// Do (lane B19, tests/crash.rs's power cut at seed 45): write, switch, write, copy the closing
    /// segment, switch, copy it again, ask for a third switch with nothing written since the
    /// second, write; open a copy of the database and both log files. Expect: the copy opens and
    /// holds every row; the third switch was refused, its segment holding no frame (so no header
    /// of its own on disk), and the log's two headers are one sequence apart.
    #[test]
    fn d45_a_switch_never_leaves_two_headers_recovery_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let io = shared_wal_test_io();
        let source = dir.path().join("source.db");
        let copy = dir.path().join("copy.db");
        let (source_path, copy_path) = (source.to_str().unwrap(), copy.to_str().unwrap());
        let db = Database::open_file(io.clone(), source_path, Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("pragma wal_autocheckpoint=0").unwrap();
        conn.execute("create table t(id integer primary key, v text)")
            .unwrap();
        conn.execute("insert into t values(1, 'first segment')")
            .unwrap();
        let pager = conn.pager.load();
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        assert!(db.switch_log(None).unwrap());
        conn.execute("insert into t values(2, 'second segment')")
            .unwrap();
        run_checkpoint_until_done(&pager, passive);
        assert_eq!(db.shared_wal.segments.load().closing(), None);
        assert!(db.switch_log(None).unwrap());
        run_checkpoint_until_done(&pager, passive);
        assert_eq!(db.shared_wal.segments.load().closing(), None);
        let third = db.switch_log(None).unwrap();
        conn.execute("insert into t values(3, 'after the third ask')")
            .unwrap();

        std::fs::copy(&source, &copy).unwrap();
        for suffix in ["-wal", "-wal2"] {
            std::fs::copy(
                format!("{source_path}{suffix}"),
                format!("{copy_path}{suffix}"),
            )
            .unwrap();
        }
        let reopened = Database::open_file(io, copy_path, Arc::new(SqliteDialect));
        let reopened = match reopened {
            Ok(db) => db,
            Err(e) => panic!("the copy doesn't open (third switch made: {third}): {e}"),
        };
        let conn = reopened.connect(ConnectOpts::new()).unwrap();
        assert_eq!(count_rows(&conn, "t"), 3);
        assert!(!third, "a segment with no frame is not switched from");
        let sequence = |id| {
            reopened
                .shared_wal
                .segment(id)
                .read()
                .metadata
                .wal_header
                .lock()
                .checkpoint_seq
        };
        assert_eq!(
            sequence(SegmentId::First),
            sequence(SegmentId::Second).wrapping_add(1)
        );
    }

    /// A database holding `t` (row 1, 'base'), its log's frames copied into the file, then
    /// switched to its second segment, the first reset: the next commit is the second segment's
    /// frame 1. The connection that wrote it, autocheckpoint off.
    fn switched_database(dir: &std::path::Path) -> (Arc<Database>, Arc<Connection>) {
        let path = dir.join("cached.db");
        let db = Database::open_file(
            shared_wal_test_io(),
            path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let writer = db.connect(ConnectOpts::new()).unwrap();
        writer.execute("pragma wal_autocheckpoint=0").unwrap();
        writer
            .execute("create table t(id integer primary key, v text)")
            .unwrap();
        writer.execute("insert into t values(1, 'base')").unwrap();
        assert!(db.switch_log(None).unwrap());
        run_checkpoint_until_done(
            &writer.pager.load(),
            CheckpointMode::Passive {
                upper_bound_inclusive: None,
            },
        );
        assert_eq!(db.shared_wal.segments.load().closing(), None);
        assert_eq!(db.shared_wal.current_id(), SegmentId::Second);
        (db, writer)
    }

    /// `t`'s rows whose `v` is `value`, in a copy of `db`'s file alone: what its checkpoints put
    /// there.
    fn rows_in_the_file(dir: &std::path::Path, value: &str) -> i64 {
        let alone = dir.join("alone.db");
        std::fs::copy(dir.join("cached.db"), &alone).unwrap();
        let db = Database::open_file(
            shared_wal_test_io(),
            alone.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        count_rows(&conn, &format!("t where v = '{value}'"))
    }

    /// Passes on `conn` that keep its page cache, as a checkpoint after a commit does, until the
    /// closing segment is reset and the current one copied whole.
    fn copy_everything_keeping_the_cache(db: &Database, conn: &Arc<Connection>) {
        let pager = conn.pager.load();
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        for _ in 0..4 {
            let pass = pager
                .io
                .block(|| pager.checkpoint(passive, crate::SyncMode::Full, false))
                .unwrap();
            if pass.closing.is_none() && pass.everything_backfilled() {
                break;
            }
        }
        let (log, copied) = db.wal_backfill();
        assert_eq!(db.shared_wal.segments.load().closing(), None);
        assert!(log > 0 && copied == log, "{copied} of {log} frames copied");
    }

    /// Do (decision 45, lane B19): row 1 set to 'A' as the second segment's frame 1, copied; a
    /// switch to the first segment; a new connection reads row 1, its page from the closing
    /// segment; row 1 set to 'B' as the first segment's frame 1 by the writer; the reader's
    /// connection checkpoints both segments, its page cache kept; the file read alone. Expect:
    /// the file holds 'B': the page the reader cached from the closing segment's frame 1 never
    /// passes for the current segment's frame 1.
    #[test_log::test]
    fn d45_a_page_cached_from_the_closing_segment_never_passes_for_the_current_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (db, writer) = switched_database(dir.path());
        let checkpointer = db.connect(ConnectOpts::new()).unwrap();
        writer.execute("update t set v = 'A' where id = 1").unwrap();
        let frames = |id| {
            db.shared_wal
                .segment(id)
                .read()
                .metadata
                .max_frame
                .load(Ordering::Acquire)
        };
        let a_frames = frames(SegmentId::Second);
        run_checkpoint_until_done(
            &checkpointer.pager.load(),
            CheckpointMode::Passive {
                upper_bound_inclusive: None,
            },
        );
        assert!(db.switch_log(None).unwrap());

        let reader = db.connect(ConnectOpts::new()).unwrap();
        assert_eq!(count_rows(&reader, "t where v = 'A'"), 1);
        writer.execute("update t set v = 'B' where id = 1").unwrap();
        assert_eq!(
            frames(SegmentId::First),
            a_frames,
            "the two commits' frames line up"
        );
        copy_everything_keeping_the_cache(&db, &reader);
        assert_eq!(rows_in_the_file(dir.path(), "B"), 1);
    }

    /// Do (decision 45, lane B19): row 1 set to 'A' as the second segment's frame 1, copied; a
    /// switch to the first segment; a new connection reads row 1 from the closing segment; that
    /// segment reset; a switch asked with nothing written; then row 1 set to 'X' (the first
    /// segment's frame 1), a switch back to the second segment, row 1 set to 'B' as its frame 1
    /// again; the reader's connection checkpoints both segments, its page cache kept; the file
    /// read alone. Expect: the empty segment isn't switched from; the file holds 'B': the page
    /// the reader cached from the second segment's frame 1 never passes for that frame after the
    /// segment's reuse.
    #[test_log::test]
    fn d45_a_page_cached_from_a_segment_never_passes_for_its_frames_after_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let (db, writer) = switched_database(dir.path());
        let checkpointer = db.connect(ConnectOpts::new()).unwrap();
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        writer.execute("update t set v = 'A' where id = 1").unwrap();
        run_checkpoint_until_done(&checkpointer.pager.load(), passive);
        assert!(db.switch_log(None).unwrap());
        let reader = db.connect(ConnectOpts::new()).unwrap();
        assert_eq!(count_rows(&reader, "t where v = 'A'"), 1);
        run_checkpoint_until_done(&checkpointer.pager.load(), passive);
        assert_eq!(db.shared_wal.segments.load().closing(), None);
        assert!(
            !db.switch_log(None).unwrap(),
            "no switch from an empty segment"
        );

        writer.execute("update t set v = 'X' where id = 1").unwrap();
        assert!(db.switch_log(None).unwrap());
        assert_eq!(db.shared_wal.current_id(), SegmentId::Second);
        writer.execute("update t set v = 'B' where id = 1").unwrap();
        copy_everything_keeping_the_cache(&db, &reader);
        assert_eq!(rows_in_the_file(dir.path(), "B"), 1);
    }

    /// Do (decision 45): a read that counts on the closing segment; a page asked for in it taken
    /// in, held there by the test, while the log's owner ends the closing segment's reads on another
    /// thread; then that page's bytes given again once the read ended, once it rolled back, and in
    /// the connection's next read; a page asked for in that next read. Expect: the owner gives the
    /// segment back only once the page was taken in whole; the bytes given after refused, whichever
    /// read the connection is in by then; the next read's taken in.
    #[test]
    fn d45_a_page_is_taken_in_wholly_before_its_read_ends_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let db = two_segment_database(dir.path());
        let reader = db.connect(ConnectOpts::new()).unwrap();
        reader.execute("begin").unwrap();
        assert_eq!(count_test_table(&reader), 30);
        let hold = {
            let pager = reader.pager.load();
            pager.wal.as_ref().unwrap().read_hold().unwrap().clone()
        };
        assert_eq!(db.closing_reads(), 1);
        let asked = super::Asked::now(&hold);
        let (ending, owner_is) = std::sync::mpsc::channel();
        let (counted, owner) = asked
            .admit(|| {
                let owner = {
                    let db = db.clone();
                    std::thread::spawn(move || {
                        ending.send(()).unwrap();
                        db.end_closing_reads()
                    })
                };
                owner_is.recv().unwrap();
                // It is at its end from here on: it has every chance to give the segment back.
                for _ in 0..10_000 {
                    std::thread::yield_now();
                }
                (db.closing_reads(), owner)
            })
            .unwrap();
        assert_eq!(counted, 1, "the segment was given back under its page");
        assert_eq!(owner.join().unwrap(), 1);
        assert_eq!(db.closing_reads(), 0);
        assert!(hold.is_ended());
        assert!(asked.admit(|| ()).is_none(), "once the read was ended");
        reader.execute("rollback").unwrap();
        assert!(!hold.is_ended() && hold.was_ended());
        assert!(asked.admit(|| ()).is_none(), "once the read rolled back");
        reader.execute("begin").unwrap();
        assert_eq!(count_test_table(&reader), 30);
        assert!(!hold.is_ended() && !hold.was_ended());
        assert!(asked.admit(|| ()).is_none(), "in the next read");
        assert!(super::Asked::now(&hold).admit(|| ()).is_some());
    }

    /// Do (decisions 20 and 45): pages shared among the connections; row 1 'file', its page in the
    /// file alone; a read begun, that page not read yet; the log switched, so the segment it counts
    /// on closes; row 1 set to 'new' in the segment now current; the page read, and between its
    /// lookup in the log, which says the file, and its lookup in the shared pages: the read ended by
    /// the log's owner, both segments copied into the file, and the row read by another connection,
    /// which shares the file's page as it now is. On each page path. Expect: the read refused as a
    /// snapshot too old, the shared page not its snapshot's; 'new' once it is asked again.
    #[test]
    fn d45_a_shared_page_found_as_its_read_ends_is_never_taken_in() {
        use crate::storage::pager::PagePath;
        for path in [PagePath::Today, PagePath::Plain] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("shared.db");
            let io = shared_wal_test_io();
            let db =
                Database::open_file(io, file.to_str().unwrap(), Arc::new(SqliteDialect)).unwrap();
            db.share_pages(4096).unwrap();
            let writer = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "pragma wal_autocheckpoint=0",
                "create table a(x)",
                "insert into a values(0)",
                "create table t(id integer primary key, v text)",
                "insert into t values(1, 'file')",
                "pragma wal_checkpoint(TRUNCATE)",
                "update a set x = 1",
            ] {
                writer.execute(sql).unwrap();
            }
            let reader = db.connect(ConnectOpts::new()).unwrap();
            reader.pager.load().set_page_path(path);
            reader.execute("begin").unwrap();
            assert_eq!(count_rows(&reader, "a"), 1);
            assert!(db.switch_log(None).unwrap());
            writer.execute("update t set v = 'new'").unwrap();
            let owner = db.clone();
            *reader.pager.load().within_shared_lookup.lock() = Some(Box::new(move || {
                assert_eq!(owner.end_closing_reads(), 1);
                let copier = owner.connect(ConnectOpts::new()).unwrap();
                for _ in 0..2 {
                    run_checkpoint_until_done(
                        &copier.pager.load(),
                        CheckpointMode::Passive {
                            upper_bound_inclusive: None,
                        },
                    );
                }
                let other = owner.connect(ConnectOpts::new()).unwrap();
                other.pager.load().set_page_path(path);
                assert_eq!(count_rows(&other, "t where v = 'new'"), 1);
            }));
            let mut read = reader.prepare("select v from t where id = 1").unwrap();
            let answer = read.run_collect_rows();
            assert!(
                reader.pager.load().within_shared_lookup.lock().is_none(),
                "the page was not looked up among the shared ones: {path:?}"
            );
            assert!(
                matches!(answer, Err(LimboError::SnapshotTooOld)),
                "{path:?}: {answer:?}"
            );
            drop(read);
            assert!(
                reader.get_auto_commit(),
                "the refused read's transaction is open: {path:?}"
            );
            assert_eq!(count_rows(&reader, "t where v = 'new'"), 1, "{path:?}");
        }
    }

    /// W3E-2 D1 (decisions 20, 27 and 45; AC-MB.1.2, CLAUDE.md §2): a page rewritten many times
    /// with no checkpoint keeps one image in the shared pages, and a read on an older snapshot
    /// still reads that snapshot's bytes. Do, on each page path: pages shared in a pool of our
    /// own; row 1 'v0' in table t's page; a read begun on table a alone, its snapshot set before
    /// any update; then 200 commits each setting row 1 anew, a third connection reading row 1
    /// after each, so each new version is read in. Expect: what the pool keeps after the 200th is
    /// what it kept after the first (no superseded image left, no checkpoint run); the old read
    /// counts row 1 as 'v0' and not as the last value; a read begun after counts the last value.
    #[test]
    fn w3e2_a_rewritten_page_keeps_one_shared_image_and_an_older_snapshot_reads_its_own() {
        use crate::storage::pager::PagePath;
        use crate::storage::shared_pages::SharedPages;
        const UPDATES: u32 = 200;
        for path in [PagePath::Today, PagePath::Plain] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("rewrite.db");
            let io = shared_wal_test_io();
            let db =
                Database::open_file(io, file.to_str().unwrap(), Arc::new(SqliteDialect)).unwrap();
            let pool = Arc::new(SharedPages::new(4096));
            db.share_pages_in(&pool).unwrap();
            let writer = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "pragma wal_autocheckpoint=0",
                "create table a(x)",
                "insert into a values(0)",
                "create table t(id integer primary key, v text)",
                "insert into t values(1, 'v0')",
            ] {
                writer.execute(sql).unwrap();
            }
            let old = db.connect(ConnectOpts::new()).unwrap();
            old.pager.load().set_page_path(path);
            old.execute("begin").unwrap();
            assert_eq!(count_rows(&old, "a"), 1);
            let other = db.connect(ConnectOpts::new()).unwrap();
            other.pager.load().set_page_path(path);
            let mut kept_after_first = None;
            for n in 1..=UPDATES {
                writer
                    .execute(format!("update t set v = 'v{n}' where id = 1"))
                    .unwrap();
                assert_eq!(count_rows(&other, &format!("t where v = 'v{n}'")), 1);
                let kept = (pool.len(), pool.bytes());
                assert!(kept.0 > 0, "{path:?}: the pool keeps what was read");
                match kept_after_first {
                    None => kept_after_first = Some(kept),
                    Some(first) => assert!(
                        kept.0 <= first.0 && kept.1 <= first.1,
                        "{path:?}: after commit {n} the pool keeps {kept:?}, after the first {first:?}"
                    ),
                }
            }
            assert_eq!(count_rows(&old, "t where v = 'v0'"), 1, "{path:?}");
            assert_eq!(
                count_rows(&old, &format!("t where v = 'v{UPDATES}'")),
                0,
                "{path:?}"
            );
            old.execute("commit").unwrap();
            assert_eq!(
                count_rows(&old, &format!("t where v = 'v{UPDATES}'")),
                1,
                "{path:?}"
            );
            assert_eq!(count_rows(&old, "t where v = 'v0'"), 0, "{path:?}");
        }
    }

    #[test]
    fn test_in_process_coordination_transaction_guards() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);

        let db_file_snapshot = WalSnapshot {
            max_frame: 0,
            nbackfills: 0,
            last_checksum: (0, 0),
            checkpoint_seq: 0,
            transaction_count: 0,
        };
        set_shared_snapshot(&shared, db_file_snapshot);
        let (read_guard, span) = coordination.try_begin_read_tx(db_file_snapshot).unwrap();
        assert_eq!(read_guard, ReadGuardKind::DbFile(SegmentId::First));
        coordination.end_read_tx(read_guard, span);

        let wal_snapshot = WalSnapshot {
            max_frame: 5,
            nbackfills: 2,
            last_checksum: (11, 13),
            checkpoint_seq: 1,
            transaction_count: 2,
        };
        set_shared_snapshot(&shared, wal_snapshot);
        let (read_guard, span) = coordination.try_begin_read_tx(wal_snapshot).unwrap();
        assert!(matches!(read_guard, ReadGuardKind::ReadMark(..)));
        coordination.end_read_tx(read_guard, span);

        assert!(coordination.try_begin_write_tx());
        assert!(!coordination.try_begin_write_tx());
        coordination.end_write_tx();
    }

    #[test]
    fn reader_does_not_wait_for_a_checkpoint_that_holds_read_mark_0() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);
        let reader_wal = make_test_wal_from_shared(shared.clone());

        // Everything in the WAL is already in the database file, so a reader
        // would normally take read-mark 0 and ignore the WAL.
        let backfilled = WalSnapshot {
            max_frame: 5,
            nbackfills: 5,
            last_checksum: (0, 0),
            checkpoint_seq: 0,
            transaction_count: 1,
        };
        set_shared_snapshot(&shared, backfilled);

        // A passive checkpoint holds read-mark 0 exclusively while it runs.
        let checkpoint_guard = coordination
            .acquire_checkpoint_guard(
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();
        assert_eq!(
            checkpoint_guard,
            super::CoordinationCheckpointGuardKind::Read0
        );

        // The reader must start anyway, pinned by another read mark.
        let (read_guard, span) = coordination
            .try_begin_read_tx(backfilled)
            .expect("reader should not wait for the checkpoint");
        let ReadGuardKind::ReadMark(_, slot) = read_guard else {
            panic!("expected a read mark, got {read_guard:?}");
        };
        assert_eq!(coordination.read_mark_value(slot.get()), 5);
        coordination.end_read_tx(read_guard, span);

        // Same through the WAL front door: no Retry, so no backoff sleeps.
        assert!(
            matches!(reader_wal.try_begin_read_tx(0), TryBeginReadResult::Ok(_)),
            "reader should start while the checkpoint holds read-mark 0"
        );
        assert_eq!(reader_wal.get_max_frame(), 5);
        reader_wal.end_read_tx();

        coordination.release_checkpoint_guard(checkpoint_guard, SegmentId::First);
    }

    /// The tail of a RESTART/TRUNCATE checkpoint: the WAL is reset, the
    /// checkpointer still holds read-mark 0, and every reader sees the
    /// empty snapshot. There are only four fall-through marks, so five
    /// readers can all start only by sharing a mark pinned at frame 0.
    #[test]
    fn readers_share_a_mark_pinned_at_frame_zero() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);

        let empty = WalSnapshot {
            max_frame: 0,
            nbackfills: 0,
            last_checksum: (0, 0),
            checkpoint_seq: 0,
            transaction_count: 1,
        };
        set_shared_snapshot(&shared, empty);

        let checkpoint_guard = coordination
            .acquire_checkpoint_guard(
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();

        let guards: Vec<_> = (0..5)
            .map(|i| {
                coordination
                    .try_begin_read_tx(empty)
                    .unwrap_or_else(|| panic!("reader {i} should share a mark pinned at 0"))
            })
            .collect();
        for (guard, span) in guards {
            let ReadGuardKind::ReadMark(_, slot) = guard else {
                panic!("expected a read mark, got {guard:?}");
            };
            assert_eq!(coordination.read_mark_value(slot.get()), 0);
            coordination.end_read_tx(guard, span);
        }
        coordination.release_checkpoint_guard(checkpoint_guard, SegmentId::First);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn shm_reader_does_not_wait_for_a_checkpoint_that_holds_read_mark_0() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-shm-read-mark-0-fallback.db-wal");
        let shm_path = dir.path().join("test-shm-read-mark-0-fallback.db-tshm");
        let io = shared_wal_test_io();
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let backfilled = WalSnapshot {
            max_frame: 5,
            nbackfills: 5,
            last_checksum: (0, 0),
            checkpoint_seq: 0,
            transaction_count: 1,
        };
        set_shared_snapshot(&shared, backfilled);
        {
            let shared = shared.current().write();
            shared.metadata.wal_header.lock().page_size = 4096;
        }

        let (authority, coordination) = make_test_shm_coordination(&shared, &shm_path);
        let checkpoint_guard = coordination
            .acquire_checkpoint_guard(
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();

        let (read_guard, span) = coordination
            .try_begin_read_tx(backfilled)
            .expect("shm reader should not wait for the checkpoint");
        assert!(
            matches!(read_guard, ReadGuardKind::ReadMark(..)),
            "expected a read mark, got {read_guard:?}"
        );
        assert!(
            authority.has_active_db_file_reader(),
            "fully backfilled fallback readers register as database file readers"
        );
        assert_eq!(authority.min_active_reader_frame(), None);
        coordination.end_read_tx(read_guard, span);
        coordination.release_checkpoint_guard(checkpoint_guard, SegmentId::First);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn shm_readers_share_a_mark_pinned_at_frame_zero() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-shm-share-mark-zero.db-wal");
        let shm_path = dir.path().join("test-shm-share-mark-zero.db-tshm");
        let io = shared_wal_test_io();
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let empty = WalSnapshot {
            max_frame: 0,
            nbackfills: 0,
            last_checksum: (0, 0),
            checkpoint_seq: 0,
            transaction_count: 1,
        };
        set_shared_snapshot(&shared, empty);
        {
            let shared = shared.current().write();
            shared.metadata.wal_header.lock().page_size = 4096;
        }

        let (authority, checkpointer) = make_test_shm_coordination(&shared, &shm_path);
        let checkpoint_guard = checkpointer
            .acquire_checkpoint_guard(
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();

        let mut readers = Vec::new();
        for i in 0..5 {
            let coordination = ShmWalCoordination::new(shared.clone(), authority.clone());
            let (read_guard, span) = coordination
                .try_begin_read_tx(empty)
                .unwrap_or_else(|| panic!("reader {i} should share a mark pinned at 0"));
            assert!(
                matches!(read_guard, ReadGuardKind::ReadMark(..)),
                "expected a read mark, got {read_guard:?}"
            );
            readers.push((coordination, read_guard, span));
        }
        assert!(authority.has_active_db_file_reader());
        assert_eq!(
            active_shared_reader_slot_count(&authority),
            1,
            "fully backfilled fallback readers should share one database-file reader slot"
        );

        for (coordination, read_guard, span) in readers {
            coordination.end_read_tx(read_guard, span);
        }
        checkpointer.release_checkpoint_guard(checkpoint_guard, SegmentId::First);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_uses_shared_authority() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();
        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let snapshot = WalSnapshot {
            max_frame: 14,
            nbackfills: 8,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared_a, snapshot);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = snapshot.last_checksum.0;
            header.checksum_2 = snapshot.last_checksum.1;
        }

        let (_authority_a, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
        let (authority_b, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);
        coordination_a.cache_frame(7, 2);
        coordination_a.cache_frame(9, 4);
        coordination_a.cache_frame(7, 5);

        assert_eq!(coordination_b.load_snapshot(), snapshot);
        assert_eq!(coordination_b.wal_header().page_size, 4096);
        assert_eq!(coordination_b.wal_header().salt_1, 17);
        assert_eq!(coordination_b.wal_header().salt_2, 23);
        assert_eq!(
            coordination_b.find_frame(SegmentId::First, 7, 0, 5, None),
            Some(5)
        );
        assert_eq!(
            coordination_b.iter_latest_frames(0, 5),
            vec![(7, 5), (9, 4)]
        );
        assert_eq!(coordination_a.checkpoint_epoch(), 0);
        assert_eq!(coordination_b.bump_checkpoint_epoch(), 0);
        assert_eq!(coordination_a.checkpoint_epoch(), 1);

        assert!(coordination_a.try_begin_write_tx());
        assert!(!coordination_b.try_begin_write_tx());
        coordination_a.end_write_tx();

        let (read_guard, span) = coordination_a.try_begin_read_tx(snapshot).unwrap();
        assert_eq!(
            authority_b.min_active_reader_frame(),
            Some(snapshot.max_frame)
        );
        coordination_a.end_read_tx(read_guard, span);
        assert_eq!(authority_b.min_active_reader_frame(), None);

        coordination_b.publish_commit(WalCommitState {
            max_frame: 21,
            last_checksum: (55, 89),
            transaction_count: 10,
        });
        assert_eq!(
            coordination_a.load_snapshot(),
            WalSnapshot {
                max_frame: 21,
                nbackfills: 8,
                last_checksum: (55, 89),
                checkpoint_seq: 5,
                transaction_count: 10,
            }
        );

        coordination_b.rollback_cache(4);
        assert_eq!(
            coordination_a.find_frame(SegmentId::First, 7, 0, 5, None),
            Some(2)
        );
        assert_eq!(
            coordination_a.iter_latest_frames(0, 5),
            vec![(7, 2), (9, 4)]
        );
        assert!(shm_path.exists());
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_many_same_snapshot_readers_share_one_published_slot() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-many-same-snapshot-readers.db-wal");
        let shm_path = dir.path().join("test-many-same-snapshot-readers.db-tshm");
        let io = shared_wal_test_io();
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let snapshot = WalSnapshot {
            max_frame: 9,
            nbackfills: 2,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared, snapshot);
        {
            let shared = shared.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = snapshot.last_checksum.0;
            header.checksum_2 = snapshot.last_checksum.1;
        }

        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let mut readers = Vec::new();
        for _ in 0..128 {
            let coordination = ShmWalCoordination::new(shared.clone(), authority.clone());
            let (read_guard, span) = coordination
                .try_begin_read_tx(snapshot)
                .expect("same-snapshot readers should share a published reader barrier");
            readers.push((coordination, read_guard, span));
        }

        assert_eq!(
            authority.min_active_reader_frame(),
            Some(snapshot.max_frame)
        );
        assert_eq!(
            active_shared_reader_slot_count(&authority),
            1,
            "same-snapshot readers should collapse onto one shared reader slot"
        );

        for (coordination, read_guard, span) in readers {
            coordination.end_read_tx(read_guard, span);
        }
        assert_eq!(authority.min_active_reader_frame(), None);
        assert_eq!(active_shared_reader_slot_count(&authority), 0);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_uses_one_published_slot_per_active_snapshot_generation() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-mixed-snapshot-readers.db-wal");
        let shm_path = dir.path().join("test-mixed-snapshot-readers.db-tshm");
        let io = shared_wal_test_io();
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let snapshot_a = WalSnapshot {
            max_frame: 5,
            nbackfills: 2,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared, snapshot_a);
        {
            let shared = shared.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = snapshot_a.last_checksum.0;
            header.checksum_2 = snapshot_a.last_checksum.1;
        }

        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let reader_a1 = ShmWalCoordination::new(shared.clone(), authority.clone());
        let (guard_a1, span_a1) = reader_a1.try_begin_read_tx(snapshot_a).unwrap();
        let reader_a2 = ShmWalCoordination::new(shared.clone(), authority.clone());
        let (guard_a2, span_a2) = reader_a2.try_begin_read_tx(snapshot_a).unwrap();
        assert_eq!(
            authority.min_active_reader_frame(),
            Some(snapshot_a.max_frame)
        );
        assert_eq!(active_shared_reader_slot_count(&authority), 1);

        let snapshot_b = WalSnapshot {
            max_frame: 9,
            nbackfills: 2,
            last_checksum: (41, 43),
            checkpoint_seq: 5,
            transaction_count: 10,
        };
        reader_a1.publish_commit(WalCommitState {
            max_frame: snapshot_b.max_frame,
            last_checksum: snapshot_b.last_checksum,
            transaction_count: snapshot_b.transaction_count,
        });

        let reader_b1 = ShmWalCoordination::new(shared.clone(), authority.clone());
        let (guard_b1, span_b1) = reader_b1.try_begin_read_tx(snapshot_b).unwrap();
        let reader_b2 = ShmWalCoordination::new(shared, authority.clone());
        let (guard_b2, span_b2) = reader_b2.try_begin_read_tx(snapshot_b).unwrap();

        assert_eq!(
            active_shared_reader_slot_count(&authority),
            2,
            "distinct live snapshots should each publish one shared reader slot"
        );
        assert_eq!(
            authority.min_active_reader_frame(),
            Some(snapshot_a.max_frame),
            "checkpoint barrier should stay pinned to the oldest active snapshot"
        );

        reader_a1.end_read_tx(guard_a1, span_a1);
        reader_a2.end_read_tx(guard_a2, span_a2);
        assert_eq!(
            authority.min_active_reader_frame(),
            Some(snapshot_b.max_frame)
        );
        assert_eq!(active_shared_reader_slot_count(&authority), 1);

        reader_b1.end_read_tx(guard_b1, span_b1);
        reader_b2.end_read_tx(guard_b2, span_b2);
        assert_eq!(authority.min_active_reader_frame(), None);
        assert_eq!(active_shared_reader_slot_count(&authority), 0);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_shared_index_grows_past_old_fixed_limit() {
        const OLD_FIXED_LIMIT: u64 = 65_536;

        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();
        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let snapshot = WalSnapshot {
            max_frame: OLD_FIXED_LIMIT + 2,
            nbackfills: 0,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: OLD_FIXED_LIMIT + 2,
        };
        set_shared_snapshot(&shared_a, snapshot);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = snapshot.last_checksum.0;
            header.checksum_2 = snapshot.last_checksum.1;
        }

        let (_authority_a, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
        let (_authority_b, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);

        coordination_a.cache_frame(7, 2);
        for frame_id in 3..=OLD_FIXED_LIMIT + 1 {
            coordination_a.cache_frame(100 + (frame_id % 31), frame_id);
        }
        coordination_a.cache_frame(7, OLD_FIXED_LIMIT + 2);

        assert_eq!(
            coordination_b.find_frame(SegmentId::First, 7, 0, OLD_FIXED_LIMIT + 2, None),
            Some(OLD_FIXED_LIMIT + 2)
        );
        assert_eq!(
            coordination_b.find_frame(
                SegmentId::First,
                7,
                0,
                OLD_FIXED_LIMIT + 2,
                Some(OLD_FIXED_LIMIT + 1)
            ),
            Some(2)
        );
        assert!(coordination_b
            .iter_latest_frames(0, OLD_FIXED_LIMIT + 2)
            .contains(&(7, OLD_FIXED_LIMIT + 2)));
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_restart_uses_authority_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = PlatformIO::new().unwrap();
        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let snapshot = WalSnapshot {
            max_frame: 12,
            nbackfills: 12,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared_a, snapshot);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = snapshot.last_checksum.0;
            header.checksum_2 = snapshot.last_checksum.1;
            shared.metadata.initialized.store(true, Ordering::Release);
            shared.runtime.epoch.store(5, Ordering::Release);
        }

        let (_authority_a, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
        let (_authority_b, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);
        coordination_a.cache_frame(7, 2);
        coordination_a.cache_frame(9, 4);

        {
            let mut shared = shared_b.current().write();
            shared.metadata.max_frame.store(99, Ordering::Release);
            shared.metadata.nbackfills.store(77, Ordering::Release);
            shared.metadata.last_checksum = (1, 2);
            shared
                .metadata
                .transaction_count
                .store(42, Ordering::Release);
            shared.runtime.epoch.store(99, Ordering::Release);
            shared.metadata.initialized.store(true, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.checkpoint_seq = 88;
            header.page_size = 2048;
            header.salt_1 = 91;
            header.salt_2 = 92;
            header.checksum_1 = 93;
            header.checksum_2 = 94;
        }

        assert!(coordination_b.fallback.try_read_mark_exclusive(0));
        let started = coordination_b.switch_unread(&io).unwrap();
        coordination_b.fallback.unlock_read_mark(0);
        assert_eq!(started, Some(SegmentId::First));

        assert_eq!(
            coordination_b.load_snapshot(),
            WalSnapshot {
                max_frame: 0,
                nbackfills: 0,
                last_checksum: snapshot.last_checksum,
                checkpoint_seq: snapshot.checkpoint_seq.wrapping_add(1),
                transaction_count: snapshot.transaction_count,
            }
        );
        assert_eq!(
            coordination_a.load_snapshot(),
            WalSnapshot {
                max_frame: 0,
                nbackfills: 0,
                last_checksum: snapshot.last_checksum,
                checkpoint_seq: snapshot.checkpoint_seq.wrapping_add(1),
                transaction_count: snapshot.transaction_count,
            }
        );
        let header = coordination_a.wal_header();
        assert_eq!(header.page_size, 4096);
        assert_eq!(
            header.checkpoint_seq,
            snapshot.checkpoint_seq.wrapping_add(1)
        );
        assert_eq!(header.salt_1, 18);
        assert_ne!(header.salt_2, 23);
        assert_eq!(header.checksum_1, snapshot.last_checksum.0);
        assert_eq!(header.checksum_2, snapshot.last_checksum.1);
        assert_eq!(coordination_a.iter_latest_frames(0, u64::MAX), Vec::new());
        assert_eq!(coordination_a.checkpoint_epoch(), 5);

        let shared = shared_b.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 0);
        assert_eq!(shared.metadata.nbackfills.load(Ordering::Acquire), 0);
        assert_eq!(shared.metadata.last_checksum, snapshot.last_checksum);
        assert_eq!(
            shared.metadata.transaction_count.load(Ordering::Acquire),
            snapshot.transaction_count
        );
        assert_eq!(shared.runtime.epoch.load(Ordering::Acquire), 5);
        assert!(!shared.metadata.initialized.load(Ordering::Acquire));
        assert!(shared.runtime.frame_cache.read().is_empty());
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_exclusive_reopen_reuses_persisted_authority() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        {
            let file = io
                .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
                .unwrap();
            let shared = WalFileShared::new_shared(file).unwrap();
            let snapshot = WalSnapshot {
                max_frame: 12,
                nbackfills: 8,
                last_checksum: (31, 37),
                checkpoint_seq: 5,
                transaction_count: 9,
            };
            set_shared_snapshot(&shared, snapshot);
            {
                let shared = shared.current().write();
                let mut header = shared.metadata.wal_header.lock();
                header.page_size = 4096;
                header.salt_1 = 17;
                header.salt_2 = 23;
                header.checksum_1 = snapshot.last_checksum.0;
                header.checksum_2 = snapshot.last_checksum.1;
            }

            let (authority, coordination) = make_test_shm_coordination(&shared, &shm_path);
            coordination.cache_frame(7, 2);
            coordination.cache_frame(7, 5);
            assert_eq!(
                authority.open_mode(),
                SharedWalCoordinationOpenMode::Exclusive
            );
            assert_eq!(coordination.load_snapshot(), snapshot);
            assert_eq!(
                coordination.find_frame(SegmentId::First, 7, 0, 5, None),
                Some(5)
            );
        }

        let reopened_file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let reopened_shared = WalFileShared::new_shared(reopened_file).unwrap();
        let (reopened_authority, reopened_coordination) =
            make_test_shm_coordination(&reopened_shared, &shm_path);

        assert_eq!(
            reopened_authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );
        assert_eq!(
            reopened_coordination.load_snapshot(),
            WalSnapshot {
                max_frame: 12,
                nbackfills: 8,
                last_checksum: (31, 37),
                checkpoint_seq: 5,
                transaction_count: 9,
            }
        );
        assert_eq!(
            reopened_coordination.iter_latest_frames(0, u64::MAX),
            vec![(7, 5)]
        );
        assert_eq!(reopened_authority.min_active_reader_frame(), None);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_reuses_trusted_snapshot_after_exclusive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);
        {
            let authority =
                Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
            authority.install_snapshot(snapshot);
            authority.record_frame(7, 1);
        }
        let reopened_authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        assert_eq!(
            reopened_authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );

        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &reopened_authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);

        let shared = shared.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 1);
        assert_eq!(shared.metadata.nbackfills.load(Ordering::Acquire), 0);
        assert_eq!(
            shared.metadata.transaction_count.load(Ordering::Acquire),
            snapshot.transaction_count
        );
        assert_eq!(
            shared.metadata.last_checksum,
            (snapshot.checksum_1, snapshot.checksum_2)
        );
        assert_eq!(
            shared.runtime.epoch.load(Ordering::Acquire),
            snapshot.checkpoint_epoch
        );
        assert!(shared.metadata.initialized.load(Ordering::Acquire));
        assert!(!shared
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
        assert!(shared.runtime.frame_cache.read().is_empty());
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_live_overflow_returns_busy_without_runtime_disk_scan() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-live-overflow.db-wal");
        let shm_path = dir.path().join("test-live-overflow.db-tshm");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);
        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        authority.install_snapshot(snapshot);
        authority.record_frame(7, 1);

        let reopened_authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &reopened_authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);
        assert!(shared
            .current()
            .read()
            .runtime
            .frame_cache
            .read()
            .is_empty());

        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        buffer_pool.finalize_with_page_size(4096).unwrap();
        let wal = WalFile::new_with_shared_coordination(
            io.clone(),
            shared.clone(),
            reopened_authority.clone(),
            ((0, 0), 0),
            buffer_pool,
        );

        wal.begin_read_tx(0).unwrap();
        reopened_authority.mark_frame_index_overflowed_for_tests();

        assert!(
            matches!(wal.find_frame(7, None), Err(LimboError::Busy)),
            "page lookup must refuse the overflowed path instead of rescanning the WAL synchronously"
        );
        assert!(
            shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .is_empty(),
            "refusing the overflow refresh must leave the local fallback cache untouched"
        );

        wal.end_read_tx();
        assert!(
            matches!(wal.begin_read_tx(0), Err(LimboError::Busy)),
            "new readers must also refuse an uncovered overflowed frame index without blocking"
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_exclusive_rebuilds_positive_snapshot_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-exclusive-positive.db-wal");
        let shm_path = dir.path().join("test-exclusive-positive.db-tshm");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);
        {
            let authority =
                Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
            authority.install_snapshot(SharedWalCoordinationHeader {
                nbackfills: snapshot.max_frame,
                ..snapshot
            });
            authority.record_frame(7, 1);
            assert_eq!(
                authority.open_mode(),
                SharedWalCoordinationOpenMode::Exclusive
            );
        }

        let reopened_authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        assert_eq!(
            reopened_authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );

        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &reopened_authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);

        let shared = shared.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 1);
        assert_eq!(shared.metadata.nbackfills.load(Ordering::Acquire), 0);
        assert!(shared
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
        assert_eq!(
            shared
                .runtime
                .frame_cache
                .read()
                .get(&7)
                .map(PageFrames::as_slice),
            Some(&[1u64][..])
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shared_coordination_open_uses_reconciled_snapshot_for_local_wal_state() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();

        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let snapshot = SharedWalCoordinationHeader {
            max_frame: 1,
            nbackfills: 0,
            transaction_count: 9,
            visibility_generation: 3,
            checkpoint_seq: 5,
            checkpoint_epoch: 7,
            page_size: 4096,
            salt_1: 17,
            salt_2: 23,
            checksum_1: 31,
            checksum_2: 37,
            reader_slot_count: 64,
        };
        authority.install_snapshot(snapshot);
        authority.record_frame(7, 1);

        let buffer_pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        buffer_pool.finalize_with_page_size(4096).unwrap();
        let wal =
            WalFile::new_with_shared_coordination(io, shared, authority, ((0, 0), 0), buffer_pool);

        assert_eq!(wal.get_max_frame(), 1);
        assert_eq!(wal.get_last_checksum(), (31, 37));
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_rebuilds_from_disk_when_snapshot_is_stale() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-stale.db-wal");
        let shm_path = dir.path().join("test-stale.db-tshm");
        let io = shared_wal_test_io();
        let valid_snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);
        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        authority.install_snapshot(SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: 0,
            visibility_generation: 0,
            checkpoint_seq: valid_snapshot.checkpoint_seq,
            checkpoint_epoch: 0,
            page_size: valid_snapshot.page_size,
            salt_1: valid_snapshot.salt_1,
            salt_2: valid_snapshot.salt_2,
            checksum_1: 0,
            checksum_2: 0,
            reader_slot_count: 64,
        });

        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);

        let shared = shared.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 1);
        assert_eq!(
            shared.metadata.last_checksum,
            (valid_snapshot.checksum_1, valid_snapshot.checksum_2)
        );
        assert!(shared
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
        assert_eq!(
            shared
                .runtime
                .frame_cache
                .read()
                .get(&7)
                .map(PageFrames::as_slice),
            Some(&[1u64][..])
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_rebuilt_authority_persists_across_exclusive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-republish.db-wal");
        let shm_path = dir.path().join("test-republish.db-tshm");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);
        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        authority.install_snapshot(snapshot);

        let exclusive = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        assert!(exclusive
            .read()
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
        assert!(
            authority.iter_latest_frames(0, u64::MAX).is_empty(),
            "open_shared_from_authority_if_exists should not republish authority before coordination reconciliation"
        );

        let exclusive_coordination =
            ShmWalCoordination::new(SharedLog::new(exclusive), authority.clone());
        assert_eq!(authority.iter_latest_frames(0, u64::MAX), vec![(7, 1)]);
        assert_eq!(
            exclusive_coordination.find_frame(SegmentId::First, 7, 0, 1, None),
            Some(1)
        );

        drop(exclusive_coordination);
        drop(authority);

        let reopened_authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        assert_eq!(
            reopened_authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );

        let reopened_shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &reopened_authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let reopened_shared = SharedLog::new(reopened_shared);
        assert!(!reopened_shared
            .current()
            .read()
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
        let reopened_coordination = ShmWalCoordination::new(reopened_shared, reopened_authority);
        assert_eq!(
            reopened_coordination.find_frame(SegmentId::First, 7, 0, 1, None),
            Some(1)
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_exclusive_disk_scan_does_not_downgrade_newer_zero_frame_generation(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-zero-frame-reopen.db-wal");
        let shm_path = dir.path().join("test-zero-frame-reopen.db-tshm");
        let io = shared_wal_test_io();
        let prior_generation = write_test_wal_with_single_commit_frame(&io, &wal_path);
        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let restarted_generation = SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: prior_generation.transaction_count,
            visibility_generation: prior_generation.visibility_generation,
            checkpoint_seq: prior_generation.checkpoint_seq.wrapping_add(1),
            checkpoint_epoch: prior_generation.checkpoint_epoch,
            page_size: prior_generation.page_size,
            salt_1: prior_generation.salt_1.wrapping_add(1),
            salt_2: prior_generation.salt_2.wrapping_add(1),
            checksum_1: prior_generation.checksum_1,
            checksum_2: prior_generation.checksum_2,
            reader_slot_count: prior_generation.reader_slot_count,
        };
        authority.install_snapshot(restarted_generation);

        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);
        assert!(shared
            .current()
            .read()
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));

        let coordination = ShmWalCoordination::new(shared.clone(), authority.clone());
        let reopened = coordination.load_snapshot();
        assert_eq!(reopened.max_frame, 0);
        assert_eq!(reopened.nbackfills, 0);
        assert_eq!(reopened.checkpoint_seq, restarted_generation.checkpoint_seq);
        assert_eq!(
            authority.snapshot().checkpoint_seq,
            restarted_generation.checkpoint_seq
        );
        assert!(
            !coordination.wal_is_initialized(),
            "preserving a newer zero-frame generation must require the first append to rewrite the WAL header"
        );
        assert!(
            shared.current().read().runtime.frame_cache.read().is_empty(),
            "older WAL frames from a prior generation must not survive zero-frame authority recovery"
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_ignores_unpublished_backfill_proof_after_exclusive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-unpublished-proof.db-wal");
        let shm_path = dir.path().join("test-unpublished-proof.db-tshm");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);
        {
            let authority =
                Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
            authority.install_snapshot(snapshot);
            authority.install_backfill_proof(
                SharedWalCoordinationHeader {
                    nbackfills: snapshot.max_frame,
                    ..snapshot
                },
                11,
                0xAABB_CCDD,
            );
        }
        let reopened_authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        assert_eq!(
            reopened_authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );

        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &reopened_authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);

        let shared = shared.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 1);
        assert_eq!(shared.metadata.nbackfills.load(Ordering::Acquire), 0);
        assert!(shared
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_restart_checkpoint_clears_backfill_proof_and_later_replaces_it() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, path) = get_database();
        let wal_path = path.path().join("test.db-wal");
        let wal_path_str = wal_path.to_str().unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.wal_auto_actions_disable();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 8, 2);

        let pager = conn.pager.load();
        let partial = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Passive {
                upper_bound_inclusive: Some(1),
            },
        );
        assert!(
            partial.wal_total_backfilled > 0 && !partial.everything_backfilled(),
            "setup must create a partial checkpoint with a positive durable backfill proof"
        );

        let authority = db.shared_wal_coordination().unwrap().unwrap();
        let snapshot_before_restart = authority.snapshot();
        let (db_size_before, db_crc_before) =
            super::read_database_identity_from_file_path(&db.io, wal_path_str)
                .unwrap()
                .unwrap();
        assert!(
            authority.validate_backfill_proof(
                snapshot_before_restart,
                db_size_before,
                db_crc_before
            ),
            "setup must install a valid proof before RESTART"
        );

        let restart = run_checkpoint_until_done(&pager, CheckpointMode::Restart);
        assert!(
            restart.everything_backfilled(),
            "RESTART should fully backfill before resetting the WAL generation"
        );

        let snapshot_after_restart = authority.snapshot();
        assert_eq!(snapshot_after_restart.max_frame, 0);
        assert_eq!(snapshot_after_restart.nbackfills, 0);
        assert!(
            !authority.validate_backfill_proof(
                snapshot_before_restart,
                db_size_before,
                db_crc_before
            ),
            "RESTART must clear the proof for the old WAL generation"
        );

        bulk_inserts(&conn, 6, 2);
        let replacement = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Passive {
                upper_bound_inclusive: Some(1),
            },
        );
        assert!(
            replacement.wal_total_backfilled > 0 && !replacement.everything_backfilled(),
            "replacement setup must create a new partial checkpoint after RESTART"
        );

        let snapshot_after_replacement = authority.snapshot();
        let (db_size_after, db_crc_after) =
            super::read_database_identity_from_file_path(&db.io, wal_path_str)
                .unwrap()
                .unwrap();
        assert!(
            authority.validate_backfill_proof(
                snapshot_after_replacement,
                db_size_after,
                db_crc_after
            ),
            "partial checkpoint after RESTART must install a replacement proof for the new generation"
        );
        assert_ne!(
            snapshot_after_replacement.checkpoint_seq, snapshot_before_restart.checkpoint_seq,
            "replacement proof must belong to the restarted WAL generation"
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_truncate_checkpoint_clears_backfill_proof_and_later_replaces_it() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, path) = get_database();
        let wal_path = path.path().join("test.db-wal");
        let wal_path_str = wal_path.to_str().unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.wal_auto_actions_disable();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 8, 2);

        let pager = conn.pager.load();
        let partial = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Passive {
                upper_bound_inclusive: Some(1),
            },
        );
        assert!(
            partial.wal_total_backfilled > 0 && !partial.everything_backfilled(),
            "setup must create a partial checkpoint with a positive durable backfill proof"
        );

        let authority = db.shared_wal_coordination().unwrap().unwrap();
        let snapshot_before_truncate = authority.snapshot();
        let (db_size_before, db_crc_before) =
            super::read_database_identity_from_file_path(&db.io, wal_path_str)
                .unwrap()
                .unwrap();
        assert!(
            authority.validate_backfill_proof(
                snapshot_before_truncate,
                db_size_before,
                db_crc_before
            ),
            "setup must install a valid proof before TRUNCATE"
        );

        let truncate = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            },
        );
        assert!(
            truncate.everything_backfilled(),
            "TRUNCATE should fully backfill before truncating the WAL"
        );

        let snapshot_after_truncate = authority.snapshot();
        assert_eq!(snapshot_after_truncate.max_frame, 0);
        assert_eq!(snapshot_after_truncate.nbackfills, 0);
        assert!(
            !authority.validate_backfill_proof(
                snapshot_before_truncate,
                db_size_before,
                db_crc_before
            ),
            "TRUNCATE must clear the proof for the truncated WAL generation"
        );
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(),
            0,
            "TRUNCATE must leave the WAL file empty before the new generation begins"
        );

        bulk_inserts(&conn, 6, 2);
        let replacement = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Passive {
                upper_bound_inclusive: Some(1),
            },
        );
        assert!(
            replacement.wal_total_backfilled > 0 && !replacement.everything_backfilled(),
            "replacement setup must create a new partial checkpoint after TRUNCATE"
        );

        let snapshot_after_replacement = authority.snapshot();
        let (db_size_after, db_crc_after) =
            super::read_database_identity_from_file_path(&db.io, wal_path_str)
                .unwrap()
                .unwrap();
        assert!(
            authority.validate_backfill_proof(
                snapshot_after_replacement,
                db_size_after,
                db_crc_after
            ),
            "partial checkpoint after TRUNCATE must install a replacement proof for the new generation"
        );
        assert_ne!(
            snapshot_after_replacement.checkpoint_seq, snapshot_before_truncate.checkpoint_seq,
            "replacement proof must belong to the truncated WAL generation"
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_classify_authority_snapshot_marks_truncated_wal_for_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-truncated.db-wal");
        let io = shared_wal_test_io();
        let snapshot = write_test_wal_with_single_commit_frame(&io, &wal_path);

        let wal_len = std::fs::metadata(&wal_path).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&wal_path)
            .unwrap()
            .set_len(wal_len - 1)
            .unwrap();

        assert_eq!(
            classify_authority_snapshot_against_wal(
                &io,
                &io.open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
                    .unwrap(),
                snapshot,
            )
            .unwrap(),
            AuthoritySnapshotValidation::RebuildFromDisk(
                AuthoritySnapshotRebuildReason::WalLengthMismatch
            )
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_classify_authority_snapshot_marks_corrupt_header_for_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-corrupt-header.db-wal");
        let io = shared_wal_test_io();
        std::fs::write(&wal_path, [0u8; WAL_HEADER_SIZE]).unwrap();

        let snapshot = SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: 9,
            visibility_generation: 1,
            checkpoint_seq: 5,
            checkpoint_epoch: 7,
            page_size: 4096,
            salt_1: 17,
            salt_2: 23,
            checksum_1: 31,
            checksum_2: 37,
            reader_slot_count: 64,
        };

        assert_eq!(
            classify_authority_snapshot_against_wal(
                &io,
                &io.open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
                    .unwrap(),
                snapshot,
            )
            .unwrap(),
            AuthoritySnapshotValidation::RebuildFromDisk(
                AuthoritySnapshotRebuildReason::WalHeaderUnreadable
            )
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_open_shared_from_authority_keeps_zero_length_wal_uninitialized_after_exclusive_reopen()
    {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test-empty.db-wal");
        let shm_path = dir.path().join("test-empty.db-tshm");
        let io = shared_wal_test_io();

        io.open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        {
            let authority =
                Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
            authority.install_snapshot(SharedWalCoordinationHeader {
                max_frame: 0,
                nbackfills: 0,
                transaction_count: 9,
                visibility_generation: 1,
                checkpoint_seq: 5,
                checkpoint_epoch: 7,
                page_size: 4096,
                salt_1: 17,
                salt_2: 23,
                checksum_1: 31,
                checksum_2: 37,
                reader_slot_count: 64,
            });
        }
        let reopened_authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        assert_eq!(
            reopened_authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );

        let shared = WalFileShared::open_shared_from_authority_if_exists(
            &io,
            wal_path.to_str().unwrap(),
            crate::OpenFlags::Create,
            &reopened_authority,
            &open_test_db_file_for_wal(&io, &wal_path),
        )
        .unwrap();
        let shared = SharedLog::new(shared);

        let shared = shared.current().read();
        assert_eq!(shared.metadata.max_frame.load(Ordering::Acquire), 0);
        assert_eq!(shared.metadata.last_checksum, (31, 37));
        assert!(!shared.metadata.initialized.load(Ordering::Acquire));
        assert!(!shared
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire));
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_secondary_disk_scan_does_not_reseed_authority_while_writer_active() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let authoritative = WalSnapshot {
            max_frame: 5,
            nbackfills: 0,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared_a, authoritative);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = authoritative.last_checksum.0;
            header.checksum_2 = authoritative.last_checksum.1;
        }
        let (authority, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
        coordination_a.cache_frame(7, 2);
        coordination_a.cache_frame(7, 5);
        assert!(authority.try_acquire_writer(authority.owner_record()));

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let stale = WalSnapshot {
            max_frame: 2,
            nbackfills: 0,
            last_checksum: (11, 13),
            checkpoint_seq: 4,
            transaction_count: 3,
        };
        set_shared_snapshot(&shared_b, stale);
        {
            let shared = shared_b.current().write();
            shared
                .metadata
                .loaded_from_disk_scan
                .store(true, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = stale.last_checksum.0;
            header.checksum_2 = stale.last_checksum.1;
            shared
                .runtime
                .frame_cache
                .write()
                .insert(7, PageFrames::One(2));
        }

        let (_authority_b, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);

        assert_eq!(coordination_b.load_snapshot(), authoritative);
        assert_eq!(authority.snapshot().max_frame, authoritative.max_frame);
        assert_eq!(
            authority.snapshot().transaction_count,
            authoritative.transaction_count
        );
        assert_eq!(
            coordination_b.find_frame(SegmentId::First, 7, 0, 5, None),
            Some(5)
        );
        authority.release_writer(authority.owner_record());
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_disk_scan_matching_authority_keeps_frame_index() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let authoritative = WalSnapshot {
            max_frame: 5,
            nbackfills: 2,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared_a, authoritative);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = authoritative.last_checksum.0;
            header.checksum_2 = authoritative.last_checksum.1;
        }
        let (authority, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
        coordination_a.cache_frame(7, 2);
        coordination_a.cache_frame(9, 5);

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        set_shared_snapshot(&shared_b, authoritative);
        {
            let shared = shared_b.current().write();
            shared
                .metadata
                .loaded_from_disk_scan
                .store(true, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = authoritative.last_checksum.0;
            header.checksum_2 = authoritative.last_checksum.1;
            let mut frame_cache = shared.runtime.frame_cache.write();
            frame_cache.insert(7, PageFrames::One(2));
            frame_cache.insert(9, PageFrames::One(5));
        }

        let (_authority_b, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);

        let reopened = coordination_b.load_snapshot();
        assert_eq!(reopened.max_frame, authoritative.max_frame);
        assert_eq!(reopened.last_checksum, authoritative.last_checksum);
        assert_eq!(reopened.checkpoint_seq, authoritative.checkpoint_seq);
        assert_eq!(reopened.transaction_count, authoritative.transaction_count);
        assert_eq!(
            reopened.nbackfills, 0,
            "disk-scan reconciliation must preserve the frame index without reviving positive nbackfills"
        );
        assert_eq!(authority.find_frame(7, 0, 5, None), Some(2));
        assert_eq!(authority.find_frame(9, 0, 5, None), Some(5));
        assert_eq!(
            authority.iter_latest_frames(0, authoritative.max_frame),
            vec![(7, 2), (9, 5)]
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_disk_scan_matching_snapshot_rebuilds_stale_frame_index() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let authoritative = WalSnapshot {
            max_frame: 5,
            nbackfills: 0,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared_a, authoritative);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = authoritative.last_checksum.0;
            header.checksum_2 = authoritative.last_checksum.1;
        }
        {
            let (_authority, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
            coordination_a.cache_frame(7, 2);
            coordination_a.cache_frame(9, 4);
        }

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        set_shared_snapshot(&shared_b, authoritative);
        {
            let shared = shared_b.current().write();
            shared
                .metadata
                .loaded_from_disk_scan
                .store(true, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = authoritative.last_checksum.0;
            header.checksum_2 = authoritative.last_checksum.1;
            shared
                .runtime
                .frame_cache
                .write()
                .insert(7, PageFrames::One(2));
            shared
                .runtime
                .frame_cache
                .write()
                .insert(9, PageFrames::One(5));
        }

        let (authority, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);
        assert_eq!(
            authority.open_mode(),
            SharedWalCoordinationOpenMode::Exclusive
        );

        let reopened = coordination_b.load_snapshot();
        assert_eq!(reopened.max_frame, authoritative.max_frame);
        assert_eq!(reopened.last_checksum, authoritative.last_checksum);
        assert_eq!(reopened.checkpoint_seq, authoritative.checkpoint_seq);
        assert_eq!(reopened.transaction_count, authoritative.transaction_count);
        assert_eq!(authority.find_frame(7, 0, 5, None), Some(2));
        assert_eq!(
            authority.find_frame(9, 0, 5, None),
            Some(5),
            "matching snapshot metadata must not preserve a stale shared frame index across restart recovery"
        );
        assert_eq!(
            authority.iter_latest_frames(0, authoritative.max_frame),
            vec![(7, 2), (9, 5)]
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_empty_disk_scan_keeps_zero_frame_authority_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let authoritative = SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: 9,
            visibility_generation: 3,
            checkpoint_seq: 5,
            checkpoint_epoch: 7,
            page_size: 4096,
            salt_1: 17,
            salt_2: 23,
            checksum_1: 31,
            checksum_2: 37,
            reader_slot_count: 64,
        };
        authority.install_snapshot(authoritative);

        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        {
            let shared = shared.current().write();
            shared
                .metadata
                .loaded_from_disk_scan
                .store(true, Ordering::Release);
        }

        let coordination = ShmWalCoordination::new(shared, authority.clone());
        let snapshot = authority.snapshot();
        assert_eq!(snapshot, authoritative);
        let header = coordination.wal_header();
        assert_eq!(header.page_size, 4096);
        assert_eq!(header.checkpoint_seq, authoritative.checkpoint_seq);
        assert_eq!(header.salt_1, authoritative.salt_1);
        assert_eq!(header.salt_2, authoritative.salt_2);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_coordination_empty_disk_scan_does_not_clobber_positive_authority() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let authoritative = WalSnapshot {
            max_frame: 5,
            nbackfills: 0,
            last_checksum: (31, 37),
            checkpoint_seq: 5,
            transaction_count: 9,
        };
        set_shared_snapshot(&shared_a, authoritative);
        {
            let shared = shared_a.current().write();
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = authoritative.last_checksum.0;
            header.checksum_2 = authoritative.last_checksum.1;
        }
        let (authority, coordination_a) = make_test_shm_coordination(&shared_a, &shm_path);
        coordination_a.cache_frame(7, 2);
        coordination_a.cache_frame(9, 5);

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        {
            let shared = shared_b.current().write();
            shared
                .metadata
                .loaded_from_disk_scan
                .store(true, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.page_size = 4096;
            header.checkpoint_seq = authoritative.checkpoint_seq;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = 11;
            header.checksum_2 = 13;
        }

        let (_authority_b, coordination_b) = make_test_shm_coordination(&shared_b, &shm_path);
        let reopened = coordination_b.load_snapshot();
        assert_eq!(reopened.max_frame, authoritative.max_frame);
        assert_eq!(reopened.checkpoint_seq, authoritative.checkpoint_seq);
        assert_eq!(reopened.transaction_count, authoritative.transaction_count);
        assert_eq!(
            authority.find_frame(7, 0, authoritative.max_frame, None),
            Some(2)
        );
        assert_eq!(
            authority.find_frame(9, 0, authoritative.max_frame, None),
            Some(5)
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_zero_frame_authority_invalidates_stale_local_initialized_state() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let authoritative = SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: 9,
            visibility_generation: 3,
            checkpoint_seq: 5,
            checkpoint_epoch: 7,
            page_size: 4096,
            salt_1: 17,
            salt_2: 23,
            checksum_1: 31,
            checksum_2: 37,
            reader_slot_count: 64,
        };
        authority.install_snapshot(authoritative);

        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        {
            let mut shared = shared.current().write();
            shared.metadata.max_frame.store(11, Ordering::Release);
            shared.metadata.nbackfills.store(11, Ordering::Release);
            shared.metadata.last_checksum = (11, 13);
            shared
                .metadata
                .transaction_count
                .store(3, Ordering::Release);
            shared.metadata.initialized.store(true, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.checkpoint_seq = 2;
            header.page_size = 4096;
            header.salt_1 = 7;
            header.salt_2 = 13;
            header.checksum_1 = 11;
            header.checksum_2 = 13;
            shared.runtime.epoch.store(1, Ordering::Release);
        }

        let coordination = ShmWalCoordination::new(shared.clone(), authority);
        assert!(
            !coordination.wal_is_initialized(),
            "a stale local initialized bit must not suppress the first header rewrite after RESTART/TRUNCATE"
        );
        {
            let shared = shared.current().read();
            assert!(
                !shared.metadata.initialized.load(Ordering::Acquire),
                "stale local initialized state must be cleared"
            );
            let header = shared.metadata.wal_header.lock();
            assert_eq!(header.checkpoint_seq, authoritative.checkpoint_seq);
            assert_eq!(header.page_size, authoritative.page_size);
            assert_eq!(header.salt_1, authoritative.salt_1);
            assert_eq!(header.salt_2, authoritative.salt_2);
            assert_eq!(header.checksum_1, authoritative.checksum_1);
            assert_eq!(header.checksum_2, authoritative.checksum_2);
        }

        let prepared = coordination
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .expect("zero-frame authority should force a header rewrite");
        assert_eq!(prepared.checkpoint_seq, authoritative.checkpoint_seq);
        coordination.mark_initialized();
        assert!(
            coordination.wal_is_initialized(),
            "once the current-generation header is durably rewritten, wal_is_initialized should succeed"
        );
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_prepare_wal_header_seeds_uninitialized_authority_from_prepared_header() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let coordination = ShmWalCoordination::new(shared, authority.clone());

        let prepared = coordination
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .expect("fresh authority should accept the first prepared header");

        let snapshot = authority.snapshot();
        assert_eq!(
            snapshot.page_size, prepared.page_size,
            "authority must publish the prepared page size for later writers and checkpointers"
        );
        assert_eq!(
            snapshot.checkpoint_seq, prepared.checkpoint_seq,
            "authority must publish the prepared checkpoint generation"
        );
        assert_eq!(snapshot.salt_1, prepared.salt_1);
        assert_eq!(snapshot.salt_2, prepared.salt_2);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn test_shm_prepare_wal_header_does_not_clobber_zero_frame_authority_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.db-wal");
        let shm_path = dir.path().join("test.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        let authoritative = SharedWalCoordinationHeader {
            max_frame: 0,
            nbackfills: 0,
            transaction_count: 9,
            visibility_generation: 3,
            checkpoint_seq: 5,
            checkpoint_epoch: 7,
            page_size: 4096,
            salt_1: 17,
            salt_2: 23,
            checksum_1: 31,
            checksum_2: 37,
            reader_slot_count: 64,
        };
        {
            let mut shared = shared_a.current().write();
            shared.metadata.max_frame.store(0, Ordering::Release);
            shared.metadata.nbackfills.store(0, Ordering::Release);
            shared
                .metadata
                .transaction_count
                .store(authoritative.transaction_count, Ordering::Release);
            shared.metadata.last_checksum = (31, 37);
            let mut header = shared.metadata.wal_header.lock();
            header.checkpoint_seq = authoritative.checkpoint_seq;
            header.page_size = authoritative.page_size;
            header.salt_1 = authoritative.salt_1;
            header.salt_2 = authoritative.salt_2;
            header.checksum_1 = authoritative.checksum_1;
            header.checksum_2 = authoritative.checksum_2;
            shared
                .runtime
                .epoch
                .store(authoritative.checkpoint_epoch, Ordering::Release);
            shared.metadata.initialized.store(false, Ordering::Release);
        }
        let authority =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        authority.install_snapshot(authoritative);

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let coordination_b = ShmWalCoordination::new(shared_b.clone(), authority.clone());
        // Simulate a long-lived process whose process-wide shared WAL metadata
        // fell behind the authority after another process checkpointed and
        // restarted the WAL back to frame 0.
        {
            let mut shared = shared_b.current().write();
            shared.metadata.max_frame.store(0, Ordering::Release);
            shared.metadata.nbackfills.store(0, Ordering::Release);
            shared.metadata.last_checksum = (11, 13);
            shared
                .metadata
                .transaction_count
                .store(3, Ordering::Release);
            let mut header = shared.metadata.wal_header.lock();
            header.checkpoint_seq = 2;
            header.page_size = 4096;
            header.salt_1 = 17;
            header.salt_2 = 23;
            header.checksum_1 = 11;
            header.checksum_2 = 13;
            shared.runtime.epoch.store(1, Ordering::Release);
            shared.metadata.initialized.store(false, Ordering::Release);
        }

        let page_size = PageSize::new(4096).unwrap();
        let prepared = coordination_b
            .prepare_wal_header(io.as_ref(), page_size)
            .expect("prepare_wal_header should produce a header");

        let snapshot = authority.snapshot();
        assert_eq!(
            snapshot.transaction_count, authoritative.transaction_count,
            "first writer after restart must not downgrade authority transaction_count"
        );
        assert_eq!(
            snapshot.checkpoint_seq, authoritative.checkpoint_seq,
            "first writer after restart must not downgrade checkpoint metadata"
        );
        assert_eq!(
            prepared.checkpoint_seq, authoritative.checkpoint_seq,
            "header written after restart must use authority checkpoint metadata"
        );
        assert_eq!(prepared.page_size, authoritative.page_size);
        assert_eq!(prepared.salt_1, authoritative.salt_1);
        assert_eq!(prepared.salt_2, authoritative.salt_2);
        let refreshed = authority.snapshot();
        assert_eq!(
            refreshed.checksum_1, prepared.checksum_1,
            "preparing the first zero-frame header must refresh the authoritative checksum seed"
        );
        assert_eq!(
            refreshed.checksum_2, prepared.checksum_2,
            "preparing the first zero-frame header must refresh the authoritative checksum seed"
        );
    }

    #[test]
    fn test_in_process_coordination_lock_primitives() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);

        assert!(coordination.try_checkpoint_lock());
        coordination.unlock_checkpoint_lock();

        assert!(coordination.try_write_lock());
        assert!(!coordination.try_write_lock());
        coordination.unlock_write_lock();

        assert!(coordination.try_read_mark_exclusive(1));
        shared.current().read().runtime.read_locks[1].set_value_exclusive(42);
        assert_eq!(coordination.read_mark_value(1), 42);
        coordination.unlock_read_mark(1);

        assert!(coordination.try_read_mark_shared(1));
        assert!(coordination.try_upgrade_read_mark(1));
        coordination.downgrade_read_mark(1);
        coordination.unlock_read_mark(1);

        // The coordination backend should still observe the shared state underneath.
        assert_eq!(
            shared.current().read().runtime.read_locks[1].get_value(),
            42
        );
    }

    #[test]
    fn test_in_process_coordination_prepare_truncate_marks_wal_uninitialized() {
        let io = shared_wal_test_io();
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.wal");
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let coordination = make_test_coordination(&shared);

        shared
            .current()
            .read()
            .metadata
            .initialized
            .store(true, Ordering::Release);
        let file = coordination.prepare_truncate().unwrap();

        assert!(file.size().is_ok());
        assert!(!shared
            .current()
            .read()
            .metadata
            .initialized
            .load(Ordering::Acquire));
    }

    #[test]
    fn test_in_process_coordination_exposes_wal_io_state() {
        let io = shared_wal_test_io();
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("test.wal");
        let file = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        let coordination = make_test_coordination(&shared);

        assert!(!coordination.wal_is_initialized());
        assert_eq!(coordination.wal_header().page_size, 0);
        assert!(coordination.wal_file().unwrap().size().is_ok());

        let header = coordination
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .unwrap();
        assert_eq!(header.page_size, 4096);
        assert_eq!(
            coordination.load_snapshot().last_checksum,
            (header.checksum_1, header.checksum_2)
        );
        assert!(!coordination.wal_is_initialized());

        coordination.mark_initialized();
        assert!(coordination.wal_is_initialized());
        assert!(coordination
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .is_none());
    }

    #[test]
    fn test_vacuum_lock_blocks_new_read_transactions_until_release() {
        let (shared, vacuum_wal) = make_test_wal();
        let reader_wal = make_test_wal_from_shared(shared);

        vacuum_wal.try_begin_vacuum_checkpoint_lock().unwrap();
        vacuum_wal.begin_vacuum_blocking_tx().unwrap();

        assert!(
            matches!(reader_wal.try_begin_read_tx(0), TryBeginReadResult::Busy),
            "VACUUM lock should block new WAL readers before they take a read-mark slot"
        );
        assert!(
            !vacuum_wal.holds_read_lock(),
            "exclusive VACUUM snapshot must not masquerade as a read-mark lock"
        );
        assert!(
            vacuum_wal.holds_write_lock(),
            "begin_vacuum_blocking_tx should acquire the source write lock"
        );

        vacuum_wal.end_write_tx();
        vacuum_wal.release_vacuum_lock();
        vacuum_wal.release_vacuum_checkpoint_lock();

        assert!(
            matches!(reader_wal.try_begin_read_tx(0), TryBeginReadResult::Ok(_)),
            "reader should start after VACUUM releases the lock"
        );
        reader_wal.end_read_tx();
    }

    #[test]
    fn test_active_reader_blocks_vacuum_exclusive_tx() {
        let (shared, reader_wal) = make_test_wal();
        let vacuum_wal = make_test_wal_from_shared(shared);

        assert!(matches!(
            reader_wal.try_begin_read_tx(0),
            TryBeginReadResult::Ok(_)
        ));
        vacuum_wal.try_begin_vacuum_checkpoint_lock().unwrap();

        assert!(
            matches!(vacuum_wal.begin_vacuum_blocking_tx(), Err(LimboError::Busy)),
            "active reader should prevent VACUUM from acquiring its exclusive lock"
        );

        reader_wal.end_read_tx();
        vacuum_wal.begin_vacuum_blocking_tx().unwrap();
        vacuum_wal.end_write_tx();
        vacuum_wal.release_vacuum_lock();
        vacuum_wal.release_vacuum_checkpoint_lock();
    }

    #[test]
    fn test_read_retry_does_not_leak_vacuum_guard_or_block_vacuum() {
        let (shared, _) = make_test_wal();
        let retry_reader = make_test_wal_from_shared(shared.clone());
        let vacuum_wal = make_test_wal_from_shared(shared.clone());

        set_shared_snapshot(
            &shared,
            WalSnapshot {
                max_frame: 5,
                nbackfills: 0,
                last_checksum: (0, 0),
                checkpoint_seq: 0,
                transaction_count: 1,
            },
        );

        for idx in 1..5 {
            assert!(
                shared.current().read().runtime.read_locks[idx].write(),
                "expected setup to occupy read-mark slot {idx}"
            );
        }

        assert!(
            matches!(retry_reader.try_begin_read_tx(0), TryBeginReadResult::Retry),
            "reader should retry when all read-mark slots are transiently unavailable"
        );
        assert!(
            !retry_reader.has_vacuum_read_lock_guard(),
            "retry path must not retain a shared VACUUM lock guard"
        );
        assert_eq!(
            retry_reader
                .max_frame_read_lock_index
                .load(Ordering::Acquire),
            NO_LOCK_HELD,
            "retry path must not retain a read-mark slot"
        );

        for idx in 1..5 {
            shared.current().read().runtime.read_locks[idx].unlock();
        }

        vacuum_wal.try_begin_vacuum_checkpoint_lock().unwrap();
        vacuum_wal.begin_vacuum_blocking_tx().unwrap();
        vacuum_wal.end_write_tx();
        vacuum_wal.release_vacuum_lock();
        vacuum_wal.release_vacuum_checkpoint_lock();
    }

    #[test]
    fn test_held_vacuum_checkpoint_locks_do_not_release_vacuum_lock() {
        let (shared, vacuum_wal) = make_test_wal();
        let contender_wal = make_test_wal_from_shared(shared);

        vacuum_wal.try_begin_vacuum_checkpoint_lock().unwrap();
        vacuum_wal.begin_vacuum_blocking_tx().unwrap();

        assert!(vacuum_wal.holds_write_lock());
        assert!(!vacuum_wal.holds_read_lock());
        assert!(
            matches!(
                contender_wal.try_begin_vacuum_checkpoint_lock(),
                Err(LimboError::Busy)
            ),
            "held checkpoint lock should block other checkpointers"
        );

        vacuum_wal.end_write_tx();
        assert!(!vacuum_wal.holds_write_lock());

        let guard = CheckpointLocks::from_held_vacuum_checkpoint_lock(
            vacuum_wal.coordination.clone(),
            SegmentId::First,
        )
        .unwrap();
        assert!(
            matches!(contender_wal.try_begin_read_tx(0), TryBeginReadResult::Busy),
            "VACUUM lock should continue blocking readers during final checkpoint"
        );

        drop(guard);
        assert!(
            contender_wal.try_begin_vacuum_checkpoint_lock().is_ok(),
            "checkpoint cleanup should release the checkpoint lock"
        );
        contender_wal.release_vacuum_checkpoint_lock();
        assert!(
            matches!(contender_wal.try_begin_read_tx(0), TryBeginReadResult::Busy),
            "checkpoint cleanup must not release the VACUUM lock"
        );

        vacuum_wal.release_vacuum_lock();
        assert!(matches!(
            contender_wal.try_begin_read_tx(0),
            TryBeginReadResult::Ok(_)
        ));
        contender_wal.end_read_tx();
    }

    #[test]
    fn restart_checkpoint_reset_wal_state_handling() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, path) = get_database();

        let walpath = path.path().join("test.db-wal");

        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 20, 3);
        let IOResult::Done(completions) = conn.pager.load().cacheflush().unwrap() else {
            panic!()
        };
        for c in completions {
            db.io.wait_for_completion(c).unwrap();
        }

        // Snapshot header & counters before the RESTART checkpoint.
        let wal_shared = db.shared_wal.clone();
        let (seq_before, salt1_before, salt2_before, _ps_before) = wal_header_snapshot(&wal_shared);
        let (mx_before, backfill_before) = {
            let s = wal_shared.current().read();
            (
                s.metadata.max_frame.load(Ordering::SeqCst),
                s.metadata.nbackfills.load(Ordering::SeqCst),
            )
        };
        assert!(mx_before > 0);
        assert_eq!(backfill_before, 0);

        let meta_before = std::fs::metadata(&walpath).unwrap();
        #[cfg(unix)]
        let size_before = meta_before.blocks();
        #[cfg(not(unix))]
        let size_before = meta_before.len();
        // Run a RESTART checkpoint, should backfill everything and reset WAL counters,
        // but NOT truncate the file.
        {
            let pager = conn.pager.load();
            let res = run_checkpoint_until_done(&pager, CheckpointMode::Restart);
            assert_eq!(res.wal_max_frame, mx_before);
            assert_eq!(res.wal_total_backfilled, mx_before);
            assert_eq!(res.wal_checkpoint_backfilled, mx_before);
        }

        // Validate post‑RESTART header & counters.
        let (seq_after, salt1_after, salt2_after, _ps_after) = wal_header_snapshot(&wal_shared);
        assert_eq!(
            seq_after,
            seq_before.wrapping_add(1),
            "checkpoint_seq must increment on RESTART"
        );
        assert_eq!(
            salt1_after,
            salt1_before.wrapping_add(1),
            "salt_1 is incremented"
        );
        assert_ne!(salt2_after, salt2_before, "salt_2 is randomized");

        let (mx_after, backfill_after) = {
            let s = wal_shared.current().read();
            (
                s.metadata.max_frame.load(Ordering::SeqCst),
                s.metadata.nbackfills.load(Ordering::SeqCst),
            )
        };
        assert_eq!(mx_after, 0, "mxFrame reset to 0 after RESTART");
        assert_eq!(backfill_after, 0, "nBackfill reset to 0 after RESTART");

        // File size should be unchanged for RESTART (no truncate).
        let meta_after = std::fs::metadata(&walpath).unwrap();
        #[cfg(unix)]
        let size_after = meta_after.blocks();
        #[cfg(not(unix))]
        let size_after = meta_after.len();
        assert_eq!(
            size_before, size_after,
            "RESTART must not change WAL file size"
        );

        // Next write should start a new sequence at frame 1.
        conn.execute("insert into test(value) values ('post_restart')")
            .unwrap();
        conn.pager
            .load()
            .wal
            .as_ref()
            .unwrap()
            .finish_append_frames_commit()
            .unwrap();
        let new_max = wal_shared
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::SeqCst);
        assert_eq!(new_max, 1, "first append after RESTART starts at frame 1");
    }

    #[test]
    fn test_wal_passive_partial_then_complete() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, _tmp) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        conn1
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn1, 15, 2);
        let IOResult::Done(completions) = conn1.pager.load().cacheflush().unwrap() else {
            panic!()
        };
        for c in completions {
            db.io.wait_for_completion(c).unwrap();
        }

        // Force a read transaction that will freeze a lower read mark
        let readmark = {
            let pager = conn2.pager.load();
            let wal2 = pager.wal.as_ref().unwrap();
            wal2.begin_read_tx(0).unwrap();
            wal2.get_max_frame()
        };

        // generate more frames that the reader will not see.
        bulk_inserts(&conn1, 15, 2);
        let IOResult::Done(completions) = conn1.pager.load().cacheflush().unwrap() else {
            panic!()
        };
        for c in completions {
            db.io.wait_for_completion(c).unwrap();
        }

        // Run passive checkpoint, expect partial
        let (res1, max_before) = {
            let pager = conn1.pager.load();
            let res = run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            );
            let maxf = db
                .shared_wal
                .current()
                .read()
                .metadata
                .max_frame
                .load(Ordering::SeqCst);
            (res, maxf)
        };
        assert_eq!(res1.wal_max_frame, max_before);
        assert!(
            res1.wal_total_backfilled < res1.wal_max_frame,
            "Partial backfill expected, {} : {}",
            res1.wal_total_backfilled,
            res1.wal_max_frame
        );
        assert_eq!(
            res1.wal_total_backfilled, readmark,
            "Checkpointed frames should match read mark"
        );
        // Release reader
        {
            let pager = conn2.pager.load();
            let wal2 = pager.wal.as_ref().unwrap();
            wal2.end_read_tx();
        }

        // Second passive checkpoint should finish
        let pager = conn1.pager.load();
        let res2 = run_checkpoint_until_done(
            &pager,
            CheckpointMode::Passive {
                upper_bound_inclusive: None,
            },
        );
        assert_eq!(
            res2.wal_total_backfilled, res2.wal_max_frame,
            "Second checkpoint completes remaining frames"
        );
    }

    #[test]
    fn test_wal_restart_blocks_readers() {
        let (db, _temp_dir) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        // Start a read transaction
        conn2
            .pager
            .load()
            .wal
            .as_ref()
            .unwrap()
            .begin_read_tx(0)
            .unwrap();

        // checkpoint should succeed here because the wal is fully checkpointed (empty)
        // so the reader is using readmark0 to read directly from the db file.
        let p = conn1.pager.load();
        let w = p.wal.as_ref().unwrap();
        loop {
            match w.checkpoint(&p, CheckpointMode::Restart, SyncMode::Full) {
                Ok(IOResult::IO(io)) => {
                    io.wait(db.io.as_ref()).unwrap();
                }
                e => {
                    assert!(
                        matches!(&e, Err(err) if matches!(**err, LimboError::Busy)),
                        "reader is holding readmark0 we should return Busy"
                    );
                    break;
                }
            }
        }
        conn2.pager.load().end_read_tx();

        conn1
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        for i in 0..10 {
            conn1
                .execute(format!("insert into test(value) values ('value{i}')"))
                .unwrap();
        }
        // now that we have some frames to checkpoint, try again
        conn2.pager.load().begin_read_tx().unwrap();
        let p = conn1.pager.load();
        loop {
            match p.checkpoint(CheckpointMode::Restart, SyncMode::Full, true) {
                Ok(IOResult::IO(io)) => {
                    io.wait(db.io.as_ref()).unwrap();
                }
                Ok(IOResult::Done(_)) => {
                    panic!("Checkpoint should not have succeeded");
                }
                Err(e) => {
                    assert!(
                        matches!(*e, LimboError::Busy),
                        "should return busy if we have readers"
                    );
                    break;
                }
            }
        }
    }

    #[test]
    fn test_wal_read_marks_after_restart() {
        let (db, _path) = get_database();
        let wal_shared = db.shared_wal.clone();

        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 10, 5);
        // Checkpoint with restart
        {
            let pager = conn.pager.load();
            let result = run_checkpoint_until_done(&pager, CheckpointMode::Restart);
            assert!(result.everything_backfilled());
        }

        // Verify read marks after restart
        let read_marks_after: Vec<_> = {
            let s = wal_shared.current().read();
            (0..5)
                .map(|i| s.runtime.read_locks[i].get_value())
                .collect()
        };

        assert_eq!(read_marks_after[0], 0, "Slot 0 should remain 0");
        assert_eq!(
            read_marks_after[1], 0,
            "Slot 1 (default reader) should be reset to 0"
        );
        for (i, item) in read_marks_after.iter().take(5).skip(2).enumerate() {
            assert_eq!(
                *item, READMARK_NOT_USED,
                "Slot {i} should be READMARK_NOT_USED after restart",
            );
        }
    }

    #[test]
    fn test_wal_concurrent_readers_during_checkpoint() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, _path) = get_database();
        let conn_writer = db.connect(ConnectOpts::new()).unwrap();

        conn_writer
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn_writer, 5, 10);

        // Start multiple readers at different points
        let conn_r1 = db.connect(ConnectOpts::new()).unwrap();
        let conn_r2 = db.connect(ConnectOpts::new()).unwrap();

        // R1 starts reading
        let r1_max_frame = {
            let pager = conn_r1.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_read_tx(0).unwrap();
            wal.get_max_frame()
        };
        bulk_inserts(&conn_writer, 5, 10);

        // R2 starts reading, sees more frames than R1
        let r2_max_frame = {
            let pager = conn_r2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_read_tx(0).unwrap();
            wal.get_max_frame()
        };

        // try passive checkpoint, should only checkpoint up to R1's position
        let checkpoint_result = {
            let pager = conn_writer.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            )
        };

        assert!(
            checkpoint_result.wal_total_backfilled < checkpoint_result.wal_max_frame,
            "Should not checkpoint all frames when readers are active"
        );
        assert_eq!(
            checkpoint_result.wal_total_backfilled, r1_max_frame,
            "Should have checkpointed up to R1's max frame"
        );

        // Verify R2 still sees its frames
        assert_eq!(
            conn_r2.pager.load().wal.as_ref().unwrap().get_max_frame(),
            r2_max_frame,
            "Reader should maintain its snapshot"
        );
    }

    #[test]
    fn test_wal_checkpoint_updates_read_marks() {
        let (db, _path) = get_database();
        let wal_shared = db.shared_wal.clone();

        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 10, 5);

        // get max frame before checkpoint
        let max_frame_before = wal_shared
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::SeqCst);

        {
            let pager = conn.pager.load();
            let _result = run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            );
        }

        // check that read mark 1 (default reader) was updated to max_frame
        let read_mark_1 = wal_shared.current().read().runtime.read_locks[1].get_value();

        assert_eq!(
            read_mark_1 as u64, max_frame_before,
            "Read mark 1 should be updated to max frame during checkpoint"
        );
    }

    #[test]
    fn test_wal_writer_blocks_restart_checkpoint() {
        let (db, _path) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        conn1
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn1, 5, 5);

        // start a write transaction
        {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            let _ = wal.begin_read_tx(0).unwrap();
            wal.begin_write_tx(WalAutoActions::all_enabled()).unwrap();
        }

        // should fail because writer lock is held
        let result = {
            let pager = conn1.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.checkpoint(&pager, CheckpointMode::Restart, SyncMode::Full)
        };

        assert!(
            matches!(&result, Err(err) if matches!(**err, LimboError::Busy)),
            "Restart checkpoint should fail when write lock is held"
        );

        conn2.pager.load().wal.as_ref().unwrap().end_read_tx();
        // release write lock
        conn2.pager.load().wal.as_ref().unwrap().end_write_tx();

        // now restart should succeed
        let result = {
            let pager = conn1.pager.load();
            run_checkpoint_until_done(&pager, CheckpointMode::Restart)
        };

        assert!(result.everything_backfilled());
    }

    #[test]
    #[should_panic(expected = "must have a read transaction to begin a write transaction")]
    fn test_wal_read_transaction_required_before_write() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();

        // Attempt to start a write transaction without a read transaction
        let pager = conn.pager.load();
        let wal = pager.wal.as_ref().unwrap();
        let _ = wal.begin_write_tx(WalAutoActions::all_enabled());
    }

    fn check_read_lock_slot(conn: &Arc<Connection>, _expected_slot: usize) -> bool {
        let pager = conn.pager.load();
        let _wal = pager.wal.as_ref().unwrap();
        #[cfg(debug_assertions)]
        {
            let wal_any = _wal.as_any();
            if let Some(wal_file) = wal_any.downcast_ref::<crate::WalFile>() {
                return wal_file.max_frame_read_lock_index.load(Ordering::Acquire)
                    == _expected_slot;
            }
        }

        false
    }

    #[test]
    fn test_wal_multiple_readers_at_different_frames() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, _path) = get_database();
        let conn_writer = db.connect(ConnectOpts::new()).unwrap();

        conn_writer
            .execute("CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();

        fn start_reader(conn: &Arc<Connection>) -> (u64, crate::Statement) {
            conn.execute("BEGIN").unwrap();
            let mut stmt = conn.prepare("SELECT * FROM test").unwrap();
            stmt.step().unwrap();
            let frame = conn.pager.load().wal.as_ref().unwrap().get_max_frame();
            (frame, stmt)
        }

        bulk_inserts(&conn_writer, 3, 5);

        let conn1 = &db.connect(ConnectOpts::new()).unwrap();
        let (r1_frame, _stmt) = start_reader(conn1); // reader 1

        bulk_inserts(&conn_writer, 3, 5);

        let conn_r2 = db.connect(ConnectOpts::new()).unwrap();
        let (r2_frame, _stmt2) = start_reader(&conn_r2); // reader 2

        bulk_inserts(&conn_writer, 3, 5);

        let conn_r3 = db.connect(ConnectOpts::new()).unwrap();
        let (r3_frame, _stmt3) = start_reader(&conn_r3); // reader 3

        assert!(r1_frame < r2_frame && r2_frame < r3_frame);

        // passive checkpoint #1
        let result1 = {
            let pager = conn_writer.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            )
        };
        assert_eq!(result1.wal_total_backfilled, r1_frame);

        // finish reader‑1
        conn1.execute("COMMIT").unwrap();

        // passive checkpoint #2
        let result2 = {
            let pager = conn_writer.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            )
        };
        assert_eq!(
            result1.wal_checkpoint_backfilled + result2.wal_checkpoint_backfilled,
            r2_frame
        );

        // verify visible rows
        let r2_cnt = count_test_table(&conn_r2);
        let r3_cnt = count_test_table(&conn_r3);

        assert_eq!(r2_cnt, 30);
        assert_eq!(r3_cnt, 45);
    }

    #[test]
    fn test_checkpoint_truncate_reset_handling() {
        let (db, path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        let walpath = path.path().join("test.db-wal");

        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 10, 10);

        // Get size before checkpoint
        let size_before = std::fs::metadata(&walpath).unwrap().len();
        assert!(size_before > 0, "WAL file should have content");

        // Do a TRUNCATE checkpoint
        {
            let pager = conn.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
            );
        }

        // Check file size after truncate
        let size_after = std::fs::metadata(&walpath).unwrap().len();
        assert_eq!(size_after, 0, "WAL file should be truncated to 0 bytes");

        // Verify we can still write to the database
        conn.execute("INSERT INTO test VALUES (1001, 'after-truncate')")
            .unwrap();

        // Check WAL has new content
        let new_size = std::fs::metadata(&walpath).unwrap().len();
        assert!(new_size >= 32, "WAL file too small");
        let hdr = read_wal_header(&walpath);
        let expected_magic = if cfg!(target_endian = "big") {
            sqlite3_ondisk::WAL_MAGIC_BE
        } else {
            sqlite3_ondisk::WAL_MAGIC_LE
        };
        assert!(
            hdr.magic == expected_magic,
            "bad WAL magic: {:#X}, expected: {:#X}",
            hdr.magic,
            sqlite3_ondisk::WAL_MAGIC_BE
        );
        assert_eq!(hdr.file_format, 3007000);
        assert_eq!(hdr.page_size, 4096, "invalid page size");
        assert_eq!(hdr.checkpoint_seq, 1, "invalid checkpoint_seq");
    }

    #[test]
    fn test_wal_checkpoint_truncate_db_file_contains_data() {
        let (db, path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        let walpath = path.path().join("test.db-wal");

        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 10, 100);

        // Get size before checkpoint
        let size_before = std::fs::metadata(&walpath).unwrap().len();
        assert!(size_before > 0, "WAL file should have content");

        // Do a TRUNCATE checkpoint
        {
            let pager = conn.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
            );
        }

        // Check file size after truncate
        let size_after = std::fs::metadata(&walpath).unwrap().len();
        assert_eq!(size_after, 0, "WAL file should be truncated to 0 bytes");

        // Verify we can still write to the database
        conn.execute("INSERT INTO test VALUES (1001, 'after-truncate')")
            .unwrap();

        // Check WAL has new content
        let new_size = std::fs::metadata(&walpath).unwrap().len();
        assert!(new_size >= 32, "WAL file too small");
        let hdr = read_wal_header(&walpath);
        let expected_magic = if cfg!(target_endian = "big") {
            sqlite3_ondisk::WAL_MAGIC_BE
        } else {
            sqlite3_ondisk::WAL_MAGIC_LE
        };
        assert!(
            hdr.magic == expected_magic,
            "bad WAL magic: {:#X}, expected: {:#X}",
            hdr.magic,
            sqlite3_ondisk::WAL_MAGIC_BE
        );
        assert_eq!(hdr.file_format, 3007000);
        assert_eq!(hdr.page_size, 4096, "invalid page size");
        assert_eq!(hdr.checkpoint_seq, 1, "invalid checkpoint_seq");
        {
            let pager = conn.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            );
        }
        // delete the WAL file so we can read right from db and assert
        // that everything was backfilled properly
        std::fs::remove_file(&walpath).unwrap();

        let count = count_test_table(&conn);
        assert_eq!(
            count, 1001,
            "we should have 1001 rows in the table all together"
        );
    }

    fn read_wal_header(path: &std::path::Path) -> sqlite3_ondisk::WalHeader {
        use std::{fs::File, io::Read};
        let mut hdr = [0u8; 32];
        File::open(path).unwrap().read_exact(&mut hdr).unwrap();
        let be = |i| u32::from_be_bytes(hdr[i..i + 4].try_into().unwrap());
        sqlite3_ondisk::WalHeader {
            magic: be(0x00),
            file_format: be(0x04),
            page_size: be(0x08),
            checkpoint_seq: be(0x0C),
            salt_1: be(0x10),
            salt_2: be(0x14),
            checksum_1: be(0x18),
            checksum_2: be(0x1C),
        }
    }

    #[test]
    fn test_wal_stale_snapshot_in_write_transaction() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, _path) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        conn1
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        // Start a read transaction on conn2
        {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_read_tx(0).unwrap();
        }
        // Make changes using conn1
        bulk_inserts(&conn1, 5, 5);
        // Try to start a write transaction on conn2 with a stale snapshot
        let result = {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_write_tx(WalAutoActions::all_enabled())
        };
        // Should get BusySnapShot due to stale snapshot
        assert!(matches!(result, Err(LimboError::BusySnapshot)));

        // End read transaction and start a fresh one
        {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.end_read_tx();
            wal.begin_read_tx(0).unwrap();
        }
        // Now write transaction should work
        let result = {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_write_tx(WalAutoActions::all_enabled())
        };
        assert!(matches!(result, Ok(())));
    }

    /// Amphora (a replica's apply fenced "Database snapshot is stale" beside its flushing thread's
    /// checkpoint pass, T-T1.8.W1 on Linux): do begin a read on one connection, then let a
    /// passive checkpoint on another backfill the WAL, which changes nothing a reader sees;
    /// expect the reader's upgrade to a write to succeed, as SQLite's does (wal.c,
    /// walBeginWriteTransaction, compares only the WAL-index header, which holds no backfill
    /// count), and a write made after it still to refuse it.
    #[test]
    fn test_wal_backfill_alone_leaves_a_read_snapshot_writable() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, _path) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();
        conn1
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn1, 5, 5);
        {
            let pager = conn2.pager.load();
            pager.wal.as_ref().unwrap().begin_read_tx(0).unwrap();
        }
        {
            let pager = conn1.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            );
        }
        let result = {
            let pager = conn2.pager.load();
            pager
                .wal
                .as_ref()
                .unwrap()
                .begin_write_tx(WalAutoActions::all_enabled())
        };
        assert!(matches!(result, Ok(())), "{result:?}");
        {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.end_write_tx();
            wal.end_read_tx();
            wal.begin_read_tx(0).unwrap();
        }
        bulk_inserts(&conn1, 1, 1);
        let result = {
            let pager = conn2.pager.load();
            pager
                .wal
                .as_ref()
                .unwrap()
                .begin_write_tx(WalAutoActions::all_enabled())
        };
        assert!(
            matches!(result, Err(LimboError::BusySnapshot)),
            "a write after the read still makes it stale: {result:?}"
        );
    }

    #[test]
    fn test_wal_readlock0_optimization_behavior() {
        let (db, _path) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        conn1
            .execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn1, 5, 5);
        // Do a full checkpoint to move all data to DB file
        {
            let pager = conn1.pager.load();
            run_checkpoint_until_done(
                &pager,
                CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                },
            );
        }

        // Start a read transaction on conn2
        {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_read_tx(0).unwrap();
        }
        // should use slot 0, as everything is backfilled
        assert!(check_read_lock_slot(&conn2, 0));
        {
            let pager = conn1.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            let frame = wal.find_frame(5, None);
            // since we hold readlock0, we should ignore the db file and find_frame should return none
            assert!(frame.is_ok_and(|f| f.is_none()));
        }
        // Try checkpoint, should fail because reader has slot 0
        {
            let pager = conn1.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            let result = wal.checkpoint(&pager, CheckpointMode::Restart, SyncMode::Full);

            assert!(
                matches!(&result, Err(err) if matches!(**err, LimboError::Busy)),
                "RESTART checkpoint should fail when a reader is using slot 0"
            );
        }
        // End the read transaction
        {
            let pager = conn2.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.end_read_tx();
        }
        {
            let pager = conn1.pager.load();
            let result = run_checkpoint_until_done(&pager, CheckpointMode::Restart);
            assert!(
                result.everything_backfilled(),
                "RESTART checkpoint should succeed after reader releases slot 0"
            );
        }
    }

    #[test]
    fn test_wal_full_backfills_all() {
        let (db, _tmp) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        // Write some data to put frames in the WAL
        conn.execute("create table test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 8, 4);

        // Ensure frames are flushed to the WAL
        let IOResult::Done(completions) = conn.pager.load().cacheflush().unwrap() else {
            panic!()
        };
        for c in completions {
            db.io.wait_for_completion(c).unwrap();
        }

        // Snapshot the current mxFrame before running FULL
        let wal_shared = db.shared_wal.clone();
        let mx_before = wal_shared
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::SeqCst);
        assert!(mx_before > 0, "expected frames in WAL before FULL");

        // Run FULL checkpoint - must backfill *all* frames up to mx_before
        let result = {
            let pager = conn.pager.load();
            run_checkpoint_until_done(&pager, CheckpointMode::Full)
        };

        assert_eq!(result.wal_checkpoint_backfilled, mx_before);
        assert_eq!(result.wal_total_backfilled, mx_before);
    }

    #[test]
    fn test_wal_full_waits_for_old_reader_then_succeeds() {
        if crate::storage::versioned::switch::pager_only(
            "this test exercises the pager's write-ahead log; the versioned storage writes its own redo log",
        ) {
            return;
        }
        let (db, _tmp) = get_database();
        let writer = db.connect(ConnectOpts::new()).unwrap();
        let reader = db.connect(ConnectOpts::new()).unwrap();

        writer
            .execute("create table test(id integer primary key, value text)")
            .unwrap();

        // First commit some data and flush (reader will snapshot here)
        bulk_inserts(&writer, 2, 3);
        let IOResult::Done(completions) = writer.pager.load().cacheflush().unwrap() else {
            panic!()
        };
        for c in completions {
            db.io.wait_for_completion(c).unwrap();
        }

        // Start a read transaction pinned at the current snapshot
        {
            let pager = reader.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.begin_read_tx(0).unwrap();
        }
        let r_snapshot = {
            let pager = reader.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.get_max_frame()
        };

        // Advance WAL beyond the reader's snapshot
        bulk_inserts(&writer, 3, 4);
        let IOResult::Done(completions) = writer.pager.load().cacheflush().unwrap() else {
            panic!()
        };
        for c in completions {
            db.io.wait_for_completion(c).unwrap();
        }
        let mx_now = db
            .shared_wal
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::SeqCst);
        assert!(mx_now > r_snapshot);

        // FULL must return Busy while a reader is stuck behind
        {
            let pager = writer.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            loop {
                match wal.checkpoint(&pager, CheckpointMode::Full, SyncMode::Full) {
                    Ok(IOResult::IO(io)) => {
                        // Drive any pending IO (should quickly become Busy or Done)
                        io.wait(db.io.as_ref()).unwrap();
                    }
                    Err(err) if matches!(*err, LimboError::Busy) => {
                        break;
                    }
                    other => panic!("expected Busy from FULL with old reader, got {other:?}"),
                }
            }
        }
        assert_eq!(
            db.shared_wal
                .current()
                .read()
                .metadata
                .nbackfills
                .load(Ordering::SeqCst),
            0,
            "a FULL checkpoint that returns Busy must not publish positive nbackfills before DB sync"
        );

        // Release the reader, now full mode should succeed and backfill everything
        {
            let pager = reader.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            wal.end_read_tx();
        }

        let result = {
            let pager = writer.pager.load();
            run_checkpoint_until_done(&pager, CheckpointMode::Full)
        };

        assert_eq!(
            result.wal_checkpoint_backfilled, mx_now,
            "the successful FULL reruns from the last durable backfill point because the Busy attempt did not publish progress"
        );
        assert!(result.everything_backfilled());
    }

    #[test]
    fn test_rollback_releases_read_lock() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES(1)").unwrap();

        {
            let pager = conn.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            assert!(
                wal.holds_read_lock(),
                "read lock must be held during write tx"
            );
        }

        conn.execute("ROLLBACK").unwrap();

        {
            let pager = conn.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            assert!(
                !wal.holds_read_lock(),
                "read lock must be released after ROLLBACK"
            );
        }
    }

    #[test]
    fn test_rollback_releases_shared_read_lock_slot() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES(1)").unwrap();

        let locked_slots_before = {
            let shared = db.shared_wal.current().read();
            read_slots_with_readers(&shared)
        };
        assert_eq!(
            locked_slots_before.len(),
            1,
            "expected exactly one shared read-lock slot while transaction is active"
        );

        conn.execute("ROLLBACK").unwrap();

        let locked_slots_after = {
            let shared = db.shared_wal.current().read();
            read_slots_with_readers(&shared)
        };
        assert!(
            locked_slots_after.is_empty(),
            "ROLLBACK must release the shared read-lock slot"
        );
    }

    #[test]
    fn test_rollback_releases_slot_zero_read_lock() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("CREATE TABLE test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 3, 3);
        {
            let pager = conn.pager.load();
            let result = run_checkpoint_until_done(&pager, CheckpointMode::Restart);
            assert!(
                result.everything_backfilled(),
                "restart checkpoint setup must fully backfill WAL"
            );
        }

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO test(value) VALUES('slot0')")
            .unwrap();

        let locked_slots_before = {
            let shared = db.shared_wal.current().read();
            read_slots_with_readers(&shared)
        };
        assert_eq!(
            locked_slots_before,
            vec![0],
            "writer should use slot 0 when WAL is fully checkpointed"
        );

        conn.execute("ROLLBACK").unwrap();

        let locked_slots_after = {
            let shared = db.shared_wal.current().read();
            read_slots_with_readers(&shared)
        };
        assert!(
            locked_slots_after.is_empty(),
            "ROLLBACK must release slot 0 shared read-lock as well"
        );
    }

    #[test]
    fn test_savepoint_rollback_preserves_read_lock() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("CREATE TABLE t(x INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES(1)").unwrap();

        // Trigger a statement failure that causes savepoint rollback.
        // A duplicate primary key on the second INSERT will fail the
        // statement, rolling back to the anonymous savepoint while
        // keeping the write transaction open.
        let res = conn.execute("INSERT INTO t VALUES(1)");
        assert!(res.is_err(), "duplicate PK insert must fail");

        {
            let pager = conn.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            assert!(
                wal.holds_read_lock(),
                "read lock must still be held after savepoint rollback"
            );
            assert!(
                wal.holds_write_lock(),
                "write lock must still be held after savepoint rollback"
            );
        }

        // The transaction should still be usable: commit succeeds and
        // the first insert is preserved.
        conn.execute("COMMIT").unwrap();

        let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
        let mut count: i64 = 0;
        stmt.run_with_row_callback(|row| {
            count = row.get(0).unwrap();
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 1, "first insert should survive savepoint rollback");
    }

    #[test]
    fn test_savepoint_then_tx_rollback_allows_restart_checkpoint_from_other_connection() {
        let (db, _path) = get_database();
        let conn1 = db.connect(ConnectOpts::new()).unwrap();
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        conn1
            .execute("CREATE TABLE test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn1, 2, 2);
        let count_before = count_test_table(&conn1);

        conn1.execute("BEGIN").unwrap();
        conn1
            .execute("INSERT INTO test(id, value) VALUES(1000, 'first')")
            .unwrap();
        let duplicate = conn1.execute("INSERT INTO test(id, value) VALUES(1000, 'dup')");
        assert!(duplicate.is_err(), "duplicate PK insert must fail");

        {
            let pager = conn1.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            assert!(
                wal.holds_read_lock(),
                "read lock must still be held after savepoint rollback"
            );
            assert!(
                wal.holds_write_lock(),
                "write lock must still be held after savepoint rollback"
            );
        }

        conn1.execute("ROLLBACK").unwrap();

        {
            let pager = conn1.pager.load();
            let wal = pager.wal.as_ref().unwrap();
            assert!(
                !wal.holds_read_lock(),
                "read lock must be released after transaction rollback"
            );
            assert!(
                !wal.holds_write_lock(),
                "write lock must be released after transaction rollback"
            );
        }

        let locked_slots_after_rollback = {
            let shared = db.shared_wal.current().read();
            read_slots_with_readers(&shared)
        };
        assert!(
            locked_slots_after_rollback.is_empty(),
            "transaction rollback after savepoint failure must not leak shared read locks"
        );
        assert_eq!(
            count_test_table(&conn1),
            count_before,
            "transaction rollback should remove writes made before savepoint failure"
        );

        let result = {
            let pager = conn2.pager.load();
            run_checkpoint_until_done(&pager, CheckpointMode::Restart)
        };
        assert!(
            result.everything_backfilled(),
            "restart checkpoint from another connection must succeed after full rollback"
        );
    }

    #[test]
    fn test_checkpoint_succeeds_after_rollback() {
        let (db, _path) = get_database();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("CREATE TABLE test(id integer primary key, value text)")
            .unwrap();
        bulk_inserts(&conn, 5, 3);

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO test(value) VALUES('rollback_me')")
            .unwrap();
        conn.execute("ROLLBACK").unwrap();

        let pager = conn.pager.load();
        let result = run_checkpoint_until_done(&pager, CheckpointMode::Restart);
        assert!(
            result.everything_backfilled(),
            "checkpoint must succeed after rollback, not return Busy"
        );
    }

    /// Do: switch the log with unbackfilled frames for tables `a` and `b` in the closing segment
    /// (decision 45), then overwrite only `b` in the new current segment. Expect: the still-live
    /// closing-segment frame for `a` is NOT treated as superseded, while `b`'s overwritten closing
    /// frame and any retired generation ARE superseded; once the closing segment is backfilled and
    /// reset, `a`'s old frame becomes superseded too.
    #[test]
    fn w3e_live_closing_segment_frame_is_not_superseded_while_retired_generation_is() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("closing_superseded.db");
        let db = Database::open_file(
            shared_wal_test_io(),
            path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let pool = Arc::new(crate::storage::shared_pages::SharedPages::new(1024));
        db.share_pages_in(&pool).unwrap();

        let writer = db.connect(ConnectOpts::new()).unwrap();
        let reader = db.connect(ConnectOpts::new()).unwrap();
        writer.execute("pragma wal_autocheckpoint=0").unwrap();
        writer
            .execute("create table a(id integer primary key, v integer)")
            .unwrap();
        writer
            .execute("create table b(id integer primary key, v integer)")
            .unwrap();
        writer.execute("insert into a values(1, 1)").unwrap();
        writer.execute("insert into b values(1, 1)").unwrap();

        // Mark page 1 in the file so `switch_log` can leave an uncopied closing segment.
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        run_checkpoint_until_done(&writer.pager.load(), passive);

        let root_page = |table: &str| -> u64 {
            let mut stmt = reader
                .prepare(format!(
                    "select rootpage from sqlite_schema where name = '{table}'"
                ))
                .unwrap();
            let mut root = 0i64;
            stmt.run_with_row_callback(|row| {
                root = row.get(0).unwrap();
                Ok(())
            })
            .unwrap();
            u64::try_from(root).unwrap()
        };
        let a_root = root_page("a");
        let b_root = root_page("b");

        // Write unbackfilled frames for both `a` and `b` in the current segment (the first write
        // after a full checkpoint switches segments via `switch_before_write`; subsequent commits
        // in the same generation must not bump `wal_prune_epoch`), then switch so it becomes a
        // live closing segment (decision 45).
        writer.execute("update a set v = 2 where id = 1").unwrap();
        let epoch_after_first_write = db.shared_wal.wal_prune_epoch();
        writer.execute("update b set v = 2 where id = 1").unwrap();
        assert_eq!(
            db.shared_wal.wal_prune_epoch(),
            epoch_after_first_write,
            "same-generation commits must not bump wal_prune_epoch"
        );
        let closing_id = db.shared_wal.current_id();
        let (closing_gen, a_closing_frame, b_closing_frame) = {
            let shared = db.shared_wal.segment(closing_id).read();
            let gen = shared.metadata.wal_header.checkpoint_seq();
            let fc = shared.runtime.frame_cache.read();
            let a_fr = *fc.get(&a_root).and_then(|v| v.last()).unwrap();
            let b_fr = *fc.get(&b_root).and_then(|v| v.last()).unwrap();
            (gen, a_fr, b_fr)
        };
        assert!(db.switch_log(None).unwrap());
        assert_eq!(db.shared_wal.segments.load().closing(), Some(closing_id));
        let epoch_after_switch = db.shared_wal.wal_prune_epoch();
        assert!(
            epoch_after_switch > epoch_after_first_write,
            "segment switch must advance wal_prune_epoch"
        );

        // Overwrite only `b` in the new current segment; `a` remains live in the closing segment.
        writer.execute("update b set v = 3 where id = 1").unwrap();
        assert_eq!(
            db.shared_wal.wal_prune_epoch(),
            epoch_after_switch,
            "commit on current segment must not bump wal_prune_epoch"
        );
        let current_id = db.shared_wal.current_id();
        let (current_gen, b_current_frame) = {
            let shared = db.shared_wal.segment(current_id).read();
            let gen = shared.metadata.wal_header.checkpoint_seq();
            let fc = shared.runtime.frame_cache.read();
            let b_fr = *fc.get(&b_root).and_then(|v| v.last()).unwrap();
            (gen, b_fr)
        };
        assert_ne!(closing_gen, current_gen);

        // Reader reads `a` from the still-live closing segment; pure reads must not bump epoch and
        // `a_root` must remain cached in `reader`'s PageCache across read end/re-begin.
        let query_a = || -> i64 {
            let mut stmt = reader.prepare("select v from a where id = 1").unwrap();
            let mut v = 0i64;
            stmt.run_with_row_callback(|row| {
                v = row.get(0).unwrap();
                Ok(())
            })
            .unwrap();
            v
        };
        assert_eq!(query_a(), 2);
        assert_eq!(db.shared_wal.wal_prune_epoch(), epoch_after_switch);
        assert_eq!(query_a(), 2);
        let reader_pager = reader.pager.load();
        assert!(
            reader_pager
                .cache_get(usize::try_from(a_root).unwrap())
                .unwrap()
                .is_some(),
            "still-live closing-segment frame must remain cached across reader transactions"
        );

        let wal = reader_pager.wal.as_ref().unwrap();
        let state = wal.live_wal_state();
        let retired_gen = closing_gen.wrapping_sub(1);

        assert!(
            !state.is_version_backfilled_or_retired(closing_gen, a_closing_frame),
            "still-live closing-segment frame must not be classified backfilled/retired"
        );
        assert!(
            state.is_version_backfilled_or_retired(retired_gen, 1),
            "retired generation strictly older than closing must be classified retired"
        );
        assert!(
            !wal.is_version_superseded(a_root, closing_gen, a_closing_frame),
            "still-live closing-segment frame must not be treated as superseded"
        );
        assert!(
            wal.is_version_superseded(b_root, closing_gen, b_closing_frame),
            "closing-segment frame overwritten in current segment must be superseded"
        );
        assert!(
            !wal.is_version_superseded(b_root, current_gen, b_current_frame),
            "latest current-segment frame must not be superseded"
        );
        assert!(
            wal.is_version_superseded(a_root, retired_gen, 1),
            "retired generation strictly older than closing must be superseded"
        );

        // Once the closing segment is copied and reset, epoch advances and its old frame becomes superseded.
        copy_everything_keeping_the_cache(&db, &writer);
        assert!(
            db.shared_wal.wal_prune_epoch() > epoch_after_switch,
            "backfill/reset must advance wal_prune_epoch"
        );
        assert!(
            wal.is_version_superseded(a_root, closing_gen, a_closing_frame),
            "closing-segment frame must be superseded once backfilled and reset"
        );
        assert!(
            wal.live_wal_state()
                .is_version_backfilled_or_retired(closing_gen, a_closing_frame),
            "closing-segment frame must be retired once backfilled and reset"
        );

        // RFC 1982 wrap-around boundary check on LiveWalState::is_version_backfilled_or_retired.
        let wrapped = super::LiveWalState {
            current: super::LiveSegmentState {
                segment: SegmentId::Second,
                generation: 0,
                max_frame: 4,
                nbackfills: 2,
            },
            closing: Some(super::LiveSegmentState {
                segment: SegmentId::First,
                generation: u32::MAX,
                max_frame: 8,
                nbackfills: 3,
            }),
        };
        assert!(!wrapped.is_version_backfilled_or_retired(u32::MAX, 4));
        assert!(wrapped.is_version_backfilled_or_retired(u32::MAX, 3));
        assert!(wrapped.is_version_backfilled_or_retired(u32::MAX - 1, 1));
        assert!(!wrapped.is_version_backfilled_or_retired(0, 3));
        assert!(wrapped.is_version_backfilled_or_retired(0, 2));
        assert!(!wrapped.is_version_backfilled_or_retired(1, 1));
    }

    /// Do: build a pager without a WAL and attach one via `Pager::set_wal` (as header validation
    /// and ATTACH do), load a WAL-frame page into its cache, then leave it idle while another
    /// connection backfills the WAL. Expect: the idle-reader sweep reaches the `set_wal` pager and
    /// drops the backfilled WAL buffer.
    #[test]
    fn w3e_set_wal_pager_is_swept_by_idle_reader_backfill_purge() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("set_wal_sweep.db");
        let db = Database::open_file(
            shared_wal_test_io(),
            path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let pool = Arc::new(crate::storage::shared_pages::SharedPages::new(1024));
        db.share_pages_in(&pool).unwrap();

        let writer = db.connect(ConnectOpts::new()).unwrap();
        writer.execute("pragma wal_autocheckpoint=0").unwrap();
        writer
            .execute("create table t(id integer primary key, v integer)")
            .unwrap();
        writer.execute("insert into t values(1, 1)").unwrap();
        let passive = CheckpointMode::Passive {
            upper_bound_inclusive: None,
        };
        run_checkpoint_until_done(&writer.pager.load(), passive);

        let t_root = {
            let mut stmt = writer
                .prepare("select rootpage from sqlite_schema where name = 't'")
                .unwrap();
            let mut root = 0i64;
            stmt.run_with_row_callback(|row| {
                root = row.get(0).unwrap();
                Ok(())
            })
            .unwrap();
            usize::try_from(root).unwrap()
        };

        // Write a fresh WAL frame for `t_root`.
        writer.execute("update t set v = 2 where id = 1").unwrap();

        let writer_pager = writer.pager.load();
        let last_checksum_and_max_frame =
            db.shared_wal.current().read().last_checksum_and_max_frame();
        let wal: Arc<dyn Wal> = Arc::new(WalFile::new(
            db.io.clone(),
            db.shared_wal.clone(),
            last_checksum_and_max_frame,
            db.buffer_pool.clone(),
        ));
        let mut attached_pager = crate::Pager::new(
            writer_pager.db_file.clone(),
            None,
            db.io.clone(),
            crate::storage::page_cache::PageCache::new(64),
            db.buffer_pool.clone(),
            Arc::new(crate::storage::pager::SharedPagerState::new(None)),
        )
        .unwrap();
        attached_pager.set_wal(wal);

        attached_pager.begin_read_tx().unwrap();
        let (page, io) = db
            .io
            .block(|| attached_pager.read_page(i64::try_from(t_root).unwrap()))
            .unwrap();
        if let Some(c) = io {
            db.io.wait_for_completion(c).unwrap();
        }
        assert!(page.has_shared_wal_version());
        let weak_buf = Arc::downgrade(page.get().buffer().unwrap());
        drop(page);
        attached_pager.end_read_tx();
        assert!(attached_pager.cache_get(t_root).unwrap().is_some());
        assert!(weak_buf.upgrade().is_some());

        // Checkpoint backfills `t_root`'s frame and sweeps all idle registered reader caches.
        run_checkpoint_until_done(&writer_pager, passive);
        assert!(
            attached_pager.cache_get(t_root).unwrap().is_none(),
            "set_wal pager must be swept by SharedLog::prune_idle_reader_caches"
        );
        assert!(
            weak_buf.upgrade().is_none(),
            "backfilled WAL buffer pinned only by set_wal pager must drop"
        );
    }

    #[test]
    fn w3e_3c_lay_out_allocates_zero_throwaway_wal_frames_for_deltas() {
        use crate::storage::packed;
        let page_size = 4096usize;
        for with_checksum in [false, true] {
            let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size as u32);
            let mut io_ctx = IOContext::default();
            if with_checksum {
                io_ctx.restore_checksum();
            } else {
                io_ctx.reset_checksum();
            }
            wal.set_io_context(io_ctx);
            // Force a mixed-frames header so `lay_out` runs.
            let mut header = wal.coordination.wal_header();
            header.file_format = packed::MIXED_FRAMES_FORMAT;
            wal.with_shared(|shared| {
                shared
                    .runtime
                    .format
                    .store(packed::MIXED_FRAMES_FORMAT, Ordering::Release);
                *shared.metadata.wal_header.lock() = header;
            });

            wal.begin_read_tx(0).unwrap();
            wal.begin_write_tx(WalAutoActions::empty()).unwrap();

            // Commit 8 initial pages (page frames, new to the log).
            let pages: Vec<PageRef> = (2..10i64)
                .map(|id| page_with_pattern(id, id as u8, &buffer_pool))
                .collect();
            let base_images: Vec<Vec<u8>> = pages
                .iter()
                .map(|p| p.get_contents().as_ptr().to_vec())
                .collect();
            let first_batch = wal
                .prepare_frames(
                    &pages,
                    PageSize::new(page_size as u32).unwrap(),
                    Some(9),
                    None,
                )
                .unwrap();
            let file = wal.wal_file().unwrap();
            let c = file
                .pwritev(
                    first_batch.offset,
                    first_batch.bufs.clone(),
                    Completion::new_write(|_| {}),
                )
                .unwrap();
            io.wait_for_completion(c).unwrap();
            let committed = [first_batch];
            wal.commit_prepared_frames(&committed);
            wal.finish_append_frames_commit().unwrap();
            wal.finalize_committed_pages(&committed);
            wal.end_write_tx();
            wal.end_read_tx();

            // Modify 4 bytes on each page with its base captured so `lay_out` emits deltas.
            wal.begin_read_tx(0).unwrap();
            wal.begin_write_tx(WalAutoActions::empty()).unwrap();
            for (i, page) in pages.iter().enumerate() {
                page.keep_log_base();
                let buf = page.get_contents().as_ptr();
                buf[100 + i] ^= 0x5a;
                buf[101 + i] ^= 0xa5;
            }
            wal.layout_wal_frame_allocs.store(0, Ordering::Relaxed);
            let prepared = wal
                .prepare_frames(
                    &pages,
                    PageSize::new(page_size as u32).unwrap(),
                    Some(9),
                    None,
                )
                .unwrap();
            let allocs = wal.layout_wal_frame_allocs.load(Ordering::Relaxed);
            assert_eq!(
                prepared.bufs.len(),
                1,
                "8 small deltas must pack into 1 WAL record slot (with_checksum={with_checksum})"
            );
            assert_eq!(
                allocs,
                prepared.bufs.len() as u64,
                "lay_out must allocate zero throwaway 4,120 B frames for Logging::Delta entries (with_checksum={with_checksum})"
            );

            // Verify every delta decodes and rebuilds the exact expected page (including checksum tail).
            let slot_bytes = prepared.bufs[0].as_slice();
            let payload = packed::gather(slot_bytes, page_size).unwrap();
            let decoded = packed::Record::decode(&payload, page_size).unwrap();
            let page_transform = wal.io_ctx.read().page_transform().clone();
            for (i, page) in pages.iter().enumerate() {
                let page_no = u32::try_from(page.get().id()).unwrap();
                let mut rebuilt = base_images[i].clone();
                match decoded.body(page_no).unwrap() {
                    packed::Body::Delta { depth, runs } => {
                        assert_eq!(depth, 1);
                        packed::apply(runs, &mut rebuilt).unwrap();
                    }
                    packed::Body::Image(_) => panic!("expected delta for page {page_no}"),
                }
                let mut expected = vec![0u8; page_size];
                WalFile::transform_page(
                    &page_transform,
                    page_no,
                    page.get_contents().as_ptr(),
                    &mut expected,
                )
                .unwrap();
                assert_eq!(
                    rebuilt, expected,
                    "delta round-trip mismatch on page {page_no} (with_checksum={with_checksum})"
                );
            }
            wal.end_write_tx();
            wal.end_read_tx();
        }
    }

    #[test]
    fn w3e_3c_lay_out_codec_and_ends_round_trip() {
        use crate::storage::packed;
        let page_size = 4096usize;

        // 1. Encrypted (`PageTransform::Codec` AES-128-GCM) mixed-frames WAL commit + read-back.
        {
            let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size as u32);
            set_test_encryption(&wal, page_size);
            let mut header = wal.coordination.wal_header();
            header.file_format = packed::MIXED_FRAMES_FORMAT;
            wal.with_shared(|shared| {
                shared
                    .runtime
                    .format
                    .store(packed::MIXED_FRAMES_FORMAT, Ordering::Release);
                *shared.metadata.wal_header.lock() = header;
            });

            wal.begin_read_tx(0).unwrap();
            wal.begin_write_tx(WalAutoActions::empty()).unwrap();
            let pages: Vec<PageRef> = (2..6i64)
                .map(|id| {
                    let p = page_with_pattern(id, (id as u8).wrapping_mul(17), &buffer_pool);
                    // Clear reserved tail bytes for AES-128-GCM encryption.
                    let buf = p.get_contents().as_ptr();
                    let reserved = wal.io_ctx.read().get_reserved_space_bytes() as usize;
                    let len = buf.len();
                    buf[len - reserved..].fill(0);
                    p
                })
                .collect();
            let expected: Vec<Vec<u8>> = pages
                .iter()
                .map(|p| p.get_contents().as_ptr().to_vec())
                .collect();
            wal.layout_wal_frame_allocs.store(0, Ordering::Relaxed);
            let batch = wal
                .prepare_frames(
                    &pages,
                    PageSize::new(page_size as u32).unwrap(),
                    Some(5),
                    None,
                )
                .unwrap();
            assert_eq!(
                wal.layout_wal_frame_allocs.load(Ordering::Relaxed),
                batch.bufs.len() as u64,
                "encrypted lay_out must allocate exactly one frame per emitted page frame"
            );
            let file = wal.wal_file().unwrap();
            let c = file
                .pwritev(
                    batch.offset,
                    batch.bufs.clone(),
                    Completion::new_write(|_| {}),
                )
                .unwrap();
            io.wait_for_completion(c).unwrap();
            let committed = [batch];
            wal.commit_prepared_frames(&committed);
            wal.finish_append_frames_commit().unwrap();
            wal.finalize_committed_pages(&committed);
            wal.end_write_tx();
            wal.end_read_tx();

            // Read back every encrypted page through `Wal::read_frame` and verify plaintext matches.
            wal.begin_read_tx(0).unwrap();
            for (i, page) in pages.iter().enumerate() {
                let page_id = page.get().id() as u64;
                let frame_ref = wal.find_frame(page_id, None).unwrap().unwrap();
                let dst = Arc::new(crate::Page::new(page.get().id() as i64));
                dst.get().set_buffer(Arc::new(buffer_pool.get_page()));
                let c = wal
                    .read_frame(frame_ref, dst.clone(), buffer_pool.clone(), None)
                    .unwrap();
                io.wait_for_completion(c).unwrap();
                assert_eq!(
                    dst.get_contents().as_ptr(),
                    expected[i].as_slice(),
                    "encrypted page {page_id} must round-trip identically"
                );
            }
            wal.end_read_tx();
        }

        // 2. Mixed commit containing BOTH deltas and `Logging::Ends` (compressible + incompressible).
        {
            let (io, buffer_pool, wal) = make_initialized_memory_wal(page_size as u32);
            let mut io_ctx = IOContext::default();
            io_ctx.reset_checksum();
            wal.set_io_context(io_ctx);
            let mut header = wal.coordination.wal_header();
            header.file_format = packed::MIXED_FRAMES_FORMAT;
            wal.with_shared(|shared| {
                shared
                    .runtime
                    .format
                    .store(packed::MIXED_FRAMES_FORMAT, Ordering::Release);
                *shared.metadata.wal_header.lock() = header;
            });

            wal.begin_read_tx(0).unwrap();
            wal.begin_write_tx(WalAutoActions::empty()).unwrap();
            let p_delta = page_with_pattern(2, 0x11, &buffer_pool);
            let p_ends_comp = page_with_pattern(3, 0x22, &buffer_pool);
            let p_ends_noise = page_with_pattern(4, 0x33, &buffer_pool);
            let pages = vec![p_delta.clone(), p_ends_comp.clone(), p_ends_noise.clone()];
            let first = wal
                .prepare_frames(
                    &pages,
                    PageSize::new(page_size as u32).unwrap(),
                    Some(4),
                    None,
                )
                .unwrap();
            let file = wal.wal_file().unwrap();
            let c = file
                .pwritev(
                    first.offset,
                    first.bufs.clone(),
                    Completion::new_write(|_| {}),
                )
                .unwrap();
            io.wait_for_completion(c).unwrap();
            let committed = [first];
            wal.commit_prepared_frames(&committed);
            wal.finish_append_frames_commit().unwrap();
            wal.finalize_committed_pages(&committed);
            wal.end_write_tx();
            wal.end_read_tx();

            wal.begin_read_tx(0).unwrap();
            wal.begin_write_tx(WalAutoActions::empty()).unwrap();
            for p in &pages {
                p.keep_log_base();
            }
            // Page 2: tiny 2-byte delta.
            p_delta.get_contents().as_ptr()[16] ^= 0xff;
            // Page 3: full rewrite of compressible pattern -> Logging::Ends, fits 1-slot record.
            p_ends_comp.get_contents().as_ptr().fill(0x77);
            // Page 4: full rewrite with xorshift noise -> Logging::Ends, spills to page frame.
            let mut x = 0x9e37_79b9_7f4a_7c15u64;
            for b in p_ends_noise.get_contents().as_ptr().iter_mut() {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *b = x as u8;
            }
            let expected: Vec<Vec<u8>> = pages
                .iter()
                .map(|p| p.get_contents().as_ptr().to_vec())
                .collect();
            wal.layout_wal_frame_allocs.store(0, Ordering::Relaxed);
            let second = wal
                .prepare_frames(
                    &pages,
                    PageSize::new(page_size as u32).unwrap(),
                    Some(4),
                    None,
                )
                .unwrap();
            // 2 `Logging::Ends` frames (pages 3 & 4) + 1 packed record slot = 3 (0 for delta page 2).
            assert_eq!(wal.layout_wal_frame_allocs.load(Ordering::Relaxed), 3);
            let c = file
                .pwritev(
                    second.offset,
                    second.bufs.clone(),
                    Completion::new_write(|_| {}),
                )
                .unwrap();
            io.wait_for_completion(c).unwrap();
            let committed = [second];
            wal.commit_prepared_frames(&committed);
            wal.finish_append_frames_commit().unwrap();
            wal.finalize_committed_pages(&committed);
            wal.end_write_tx();
            wal.end_read_tx();

            // Read back all 3 pages through `Wal::read_frame` (including delta + record + page frame).
            wal.begin_read_tx(0).unwrap();
            for (i, page) in pages.iter().enumerate() {
                let page_id = page.get().id() as u64;
                let frame_ref = wal.find_frame(page_id, None).unwrap().unwrap();
                let dst = Arc::new(crate::Page::new(page.get().id() as i64));
                dst.get().set_buffer(Arc::new(buffer_pool.get_page()));
                let c = wal
                    .read_frame(frame_ref, dst.clone(), buffer_pool.clone(), None)
                    .unwrap();
                io.wait_for_completion(c).unwrap();
                assert_eq!(
                    dst.get_contents().as_ptr(),
                    expected[i].as_slice(),
                    "page {page_id} must rebuild identically across delta/ends/frame"
                );
            }
            wal.end_read_tx();
        }
    }

    #[test]
    fn w3e_3c_older_snapshot_reads_evicted_packed_record_from_disk() {
        use crate::{ConnectOpts, Database, DatabaseOpts, LogFormat, OpenOptions, SqliteDialect};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("evicted_snapshot.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new()),
        )
        .unwrap();
        db.wal_format(LogFormat::Packed).unwrap();

        let writer = db.connect(ConnectOpts::new()).unwrap();
        writer.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
        writer
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        let after_create = db
            .shared_wal
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::Acquire);
        // Insert 100 3 KiB rows (~300 KiB > RECORD_BYTES=256 KiB) so the commit spans >=2 packed
        // records and the later record(s) hold pure table leaf pages (without page 1).
        writer.execute("BEGIN").unwrap();
        for id in 1..=100u32 {
            let body = format!("v0-{id}-{}", "a".repeat(3000));
            writer
                .execute(format!("INSERT INTO t VALUES ({id}, '{body}')"))
                .unwrap();
        }
        writer.execute("COMMIT").unwrap();
        let v0_max = db
            .shared_wal
            .current()
            .read()
            .metadata
            .max_frame
            .load(Ordering::Acquire);
        let v0_heads: Vec<u64> = {
            let shared = db.shared_wal.current().read();
            let gen = shared.metadata.wal_header.checkpoint_seq();
            let records = shared.runtime.records.read();
            ((after_create + 1)..=v0_max)
                .filter(|&head| records.decoded(gen, head).is_some())
                .collect()
        };
        assert!(
            v0_heads.len() >= 2,
            "v0 commit must span at least 2 packed records (got {v0_heads:?})"
        );
        let v0_tail_head = *v0_heads.last().unwrap();

        // Reader begins a snapshot at v0 without reading `t` yet (so its PageCache has no `t` page).
        let snap_reader = db.connect(ConnectOpts::new()).unwrap();
        snap_reader.execute("BEGIN DEFERRED").unwrap();
        snap_reader
            .prepare("SELECT count(*) FROM sqlite_schema")
            .unwrap()
            .run_collect_rows()
            .unwrap();

        // Two rounds of 3 KiB updates per row exceed one page of deltas per leaf, emitting full
        // `Body::Image` records that supersession-evict `v0_tail_head` immediately.
        for round in 1..=2u32 {
            writer.execute("BEGIN").unwrap();
            let ch = char::from(b'b' + (round as u8 % 20));
            for id in 1..=100u32 {
                let payload = format!("round-{round}-{id}-{}", ch.to_string().repeat(3000));
                writer
                    .execute(format!("UPDATE t SET body = '{payload}' WHERE id = {id}"))
                    .unwrap();
            }
            writer.execute("COMMIT").unwrap();
        }

        // Verify the superseded v0 leaf record is evicted from `Records::decoded`.
        {
            let shared = db.shared_wal.current().read();
            let gen = shared.metadata.wal_header.checkpoint_seq();
            let records = shared.runtime.records.read();
            assert!(
                records.decoded(gen, v0_tail_head).is_none(),
                "superseded v0 packed record at head {v0_tail_head} must be evicted from Records::decoded"
            );
        }

        // The older snapshot reader MUST still read every v0 row (including rows from the evicted
        // tail record) cleanly from disk!
        for id in [1u32, 50, 95, 100] {
            let rows = snap_reader
                .prepare(format!("SELECT body FROM t WHERE id = {id}"))
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert!(
                rows[0][0].to_string().starts_with(&format!("v0-{id}-")),
                "snapshot reader must read v0 row {id} from disk, got {}",
                rows[0][0]
            );
        }
        snap_reader.execute("COMMIT").unwrap();

        // A fresh reader sees the latest committed round.
        let fresh = db.connect(ConnectOpts::new()).unwrap();
        let latest = fresh
            .prepare("SELECT body FROM t WHERE id = 100")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert!(latest[0][0].to_string().starts_with("round-2-100-"));
    }

    #[test]
    fn w3e_3c_page_frames_inline_promote_collapse_and_horizon_prune() {
        use crate::storage::packed;

        // 1. Inline `One`, promotion to `Many`, rollback collapse back to `One`.
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);
        coordination.cache_frame(7, 2);
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&7),
            Some(PageFrames::One(2))
        ));
        coordination.cache_frame(7, 5);
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&7),
            Some(PageFrames::Many(v)) if v.as_slice() == [2, 5]
        ));
        coordination.rollback_cache(4);
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&7),
            Some(PageFrames::One(2))
        ));

        // 2. `LogFormat::Pages` horizon pruning respects active reader marks and collapses to `One`.
        coordination.cache_frame(7, 5);
        coordination.cache_frame(7, 8);
        coordination.cache_frame(7, 11);
        // Active reader holds read mark 5 in slot 2.
        {
            let guard = shared.current().write();
            assert!(guard.runtime.read_locks[2].write());
            guard.runtime.read_locks[2].set_value_exclusive(5);
            guard.runtime.read_locks[2].downgrade();
        }
        coordination.publish_backfill(8);
        // Horizon is min(8, 5) = 5: frame 2 (< latest<=5 which is 5) drops; [5, 8, 11] stay!
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&7)
                .map(PageFrames::as_slice),
            Some(&[5u64, 8, 11][..])
        );
        // Release reader mark and backfill through 11 -> collapses all the way to `One(11)`.
        shared.current().read().runtime.read_locks[2].unlock();
        coordination.publish_backfill(11);
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&7),
            Some(PageFrames::One(11))
        ));

        // 3. `LogFormat::Mixed` MUST NOT prune pre-backfill delta-chain frames!
        let (mixed_shared, _mixed_wal) = make_test_wal();
        {
            let guard = mixed_shared.current().write();
            guard.metadata.wal_header.lock().file_format = packed::MIXED_FRAMES_FORMAT;
        }
        let mixed_coord = make_test_coordination(&mixed_shared);
        mixed_coord.cache_frame(4, 1);
        mixed_coord.cache_record(2, 1, &mut std::iter::once(4));
        mixed_coord.cache_record(3, 1, &mut std::iter::once(4));
        mixed_coord.publish_backfill(2);
        assert_eq!(
            mixed_shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&4)
                .map(PageFrames::as_slice),
            Some(&[1u64, 2, 3][..]),
            "mixed/packed WAL must keep delta-chain base frames across backfill"
        );
    }

    #[test]
    fn w3e_3c_publish_backfill_prunes_changelog_respecting_active_readers() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);
        for frame in 1..=200u64 {
            coordination.cache_frame(frame, frame);
        }
        // Hold active read mark at frame 150 in slot 2.
        {
            let guard = shared.current().write();
            assert!(guard.runtime.read_locks[2].write());
            guard.runtime.read_locks[2].set_value_exclusive(150);
            guard.runtime.read_locks[2].downgrade();
        }
        coordination.publish_backfill(180);
        // Reader pinned at 150 can still ask ChangeLog for changes after 150..=200.
        assert_eq!(
            coordination.changed_pages(150, 152, 100),
            Some(vec![151, 152])
        );
        // Frames strictly before 150 were pruned.
        assert_eq!(coordination.changed_pages(140, 152, 100), None);

        // Once reader releases and backfill reaches 200, ChangeLog empties completely.
        shared.current().read().runtime.read_locks[2].unlock();
        coordination.publish_backfill(200);
        assert_eq!(coordination.changed_pages(200, 200, 100), Some(vec![]));
        assert_eq!(coordination.changed_pages(199, 200, 100), None);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn w3e_3c_r2_mapped_pages_publish_backfill_prunes_and_respects_readers() {
        use crate::{
            CheckpointMode, ConnectOpts, Database, DatabaseOpts, LogFormat, OpenOptions,
            SqliteDialect,
        };

        // 1. Real mapped Database (`LogFormat::Pages`): passive checkpoint without pinned readers
        //    prunes frame_cache from 67 -> 2 and drops frame 1 from ChangeLog.
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("mapped_prune.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            db_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_multiprocess_wal(true)),
        )
        .unwrap();
        assert!(db.shared_wal_coordination().unwrap().is_some());
        db.wal_format(LogFormat::Pages).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
        conn.wal_auto_restart_disable();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 0)").unwrap();

        // Pin a reader at v=0 before 64 updates.
        let pinned = db.connect(ConnectOpts::new()).unwrap();
        pinned.execute("BEGIN DEFERRED").unwrap();
        let pinned_before = pinned
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(pinned_before[0][0].to_string(), "0");

        for i in 1..=64u32 {
            conn.execute(format!("UPDATE t SET v = {i} WHERE id = 1"))
                .unwrap();
        }
        let (pages_before, frames_before, lists_first_before) = {
            let s = db.shared_wal.current().read();
            let fc = s.runtime.frame_cache.read();
            let total: usize = fc.values().map(|f| f.len()).sum();
            let first = s.runtime.changes.lock().pages(0, 1, usize::MAX).is_some();
            (fc.len(), total, first)
        };
        assert_eq!(pages_before, 2);
        assert!(frames_before >= 66);
        assert!(lists_first_before);

        // Passive checkpoint while reader is pinned must preserve the pinned snapshot.
        let ckpt_pinned = conn
            .checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            })
            .unwrap();
        assert!(ckpt_pinned.wal_total_backfilled < ckpt_pinned.wal_max_frame);
        let pinned_after_ckpt = pinned
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(pinned_after_ckpt[0][0].to_string(), "0");

        // Release pinned reader and checkpoint again: must reach tip and prune 67 -> 2 frames and
        // drop frame 1 from ChangeLog.
        pinned.execute("COMMIT").unwrap();
        let ckpt_unpinned = conn
            .checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            })
            .unwrap();
        assert_eq!(
            ckpt_unpinned.wal_total_backfilled,
            ckpt_unpinned.wal_max_frame
        );
        let (pages_after, frames_after, lists_first_after) = {
            let s = db.shared_wal.current().read();
            let fc = s.runtime.frame_cache.read();
            let total: usize = fc.values().map(|f| f.len()).sum();
            let first = s.runtime.changes.lock().pages(0, 1, usize::MAX).is_some();
            (fc.len(), total, first)
        };
        assert_eq!(
            pages_after, frames_after,
            "fully backfilled mapped Pages WAL must retain at most one frame per page (pages={pages_after}, frames={frames_after})"
        );
        assert!(
            !lists_first_after,
            "fully backfilled mapped ChangeLog must drop frame 1"
        );
        let latest = conn
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(latest[0][0].to_string(), "64");

        // 2. Cross-process reader recorded only in SHM authority (no local read_locks held in
        //    this process): ShmWalCoordination::publish_backfill must NOT prune past its frame.
        let wal_path = dir.path().join("cross_proc.db-wal");
        let shm_path = dir.path().join("cross_proc.db-tshm");
        let test_io = shared_wal_test_io();
        let file = test_io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared = WalFileShared::new_shared(file).unwrap();
        {
            let guard = shared.current().write();
            guard.metadata.wal_header.lock().page_size = 4096;
        }
        let (authority_a, coord_a) = make_test_shm_coordination(&shared, &shm_path);
        for (page, frame) in [(7u64, 1u64), (7, 2), (7, 3), (7, 4), (7, 5), (7, 6)] {
            coord_a.cache_frame(page, frame);
        }
        coord_a.publish_commit(WalCommitState {
            max_frame: 6,
            last_checksum: (11, 22),
            transaction_count: 1,
        });
        // Register a reader directly on a second mapping (simulating another process; zero local
        // read_locks held on `shared`).
        let authority_b =
            Arc::new(MappedSharedWalCoordination::create_or_open(&test_io, &shm_path, 64).unwrap());
        let peer_owner = authority_b.owner_record();
        let peer_slot = authority_b
            .register_reader_for_snapshot(peer_owner, 3)
            .expect("peer reader slot");
        assert_eq!(authority_a.min_active_reader_frame(), Some(3));

        coord_a.publish_backfill(6);
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&7)
                .map(PageFrames::as_slice),
            Some(&[3u64, 4, 5, 6][..]),
            "cross-process reader at frame 3 must keep frame 3 and newer frames intact"
        );
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .changes
                .lock()
                .pages(3, 6, 100),
            Some(vec![7])
        );
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .changes
                .lock()
                .pages(2, 6, 100),
            None
        );

        // Once the cross-process reader unregisters, a subsequent publish collapses to `One(6)`.
        authority_b.unregister_reader_for_snapshot(peer_slot);
        assert_eq!(authority_a.min_active_reader_frame(), None);
        coord_a.publish_backfill(6);
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&7),
            Some(PageFrames::One(6))
        ));
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .changes
                .lock()
                .pages(5, 6, 100),
            None
        );

        // 3. Mixed format under ShmWalCoordination must keep delta-chain frames intact.
        let mixed_wal_path = dir.path().join("cross_proc_mixed.db-wal");
        let mixed_shm_path = dir.path().join("cross_proc_mixed.db-tshm");
        let mixed_file = test_io
            .open_file(
                mixed_wal_path.to_str().unwrap(),
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let mixed_shared = WalFileShared::new_shared(mixed_file).unwrap();
        {
            let guard = mixed_shared.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.file_format = crate::storage::packed::MIXED_FRAMES_FORMAT;
        }
        let (_mixed_auth, mixed_coord) = make_test_shm_coordination(&mixed_shared, &mixed_shm_path);
        mixed_coord.cache_frame(4, 1);
        mixed_coord.cache_record(2, 1, &mut std::iter::once(4));
        mixed_coord.cache_record(3, 1, &mut std::iter::once(4));
        mixed_coord.publish_backfill(2);
        assert_eq!(
            mixed_shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&4)
                .map(PageFrames::as_slice),
            Some(&[1u64, 2, 3][..]),
            "mapped Mixed WAL must never prune delta-chain frames"
        );

        // 4. Four single-frame checkpoints on a 258-page mapped WAL visit <= 4 page histories.
        let wide_wal_path = dir.path().join("mapped_wide.db-wal");
        let wide_shm_path = dir.path().join("mapped_wide.db-tshm");
        let wide_file = test_io
            .open_file(
                wide_wal_path.to_str().unwrap(),
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let wide_shared = WalFileShared::new_shared(wide_file).unwrap();
        {
            let guard = wide_shared.current().write();
            guard.metadata.wal_header.lock().page_size = 4096;
        }
        let (_wide_auth, wide_coord) = make_test_shm_coordination(&wide_shared, &wide_shm_path);
        for page in 1..=258u64 {
            wide_coord.cache_frame(page, page);
        }
        wide_coord.publish_backfill(258);
        let _ = super::take_prune_before_calls();
        for round in 1..=4u64 {
            let frame = 258 + round;
            wide_coord.cache_frame(round, frame);
            wide_coord.publish_backfill(frame);
            assert!(matches!(
                wide_shared
                    .current()
                    .read()
                    .runtime
                    .frame_cache
                    .read()
                    .get(&round),
                Some(PageFrames::One(f)) if *f == frame
            ));
        }
        let mapped_visits = super::take_prune_before_calls();
        assert!(
            mapped_visits <= 4,
            "four one-frame mapped checkpoints on 258 pages must visit <= 4 pages, visited {mapped_visits}"
        );
    }

    #[test]
    fn w3e_3c_r2_pages_checkpoint_prunes_only_changed_pages_in_new_horizon() {
        let (shared, _wal) = make_test_wal();
        let coordination = make_test_coordination(&shared);

        // Seed 258 pages (matching check_checkpoint_work.py width=256) and do initial backfill.
        for page in 1..=258u64 {
            coordination.cache_frame(page, page);
        }
        coordination.publish_backfill(258);

        // Four single-frame checkpoints must visit only the 1 changed page per checkpoint (<= 4
        // total calls to `prune_before`), NOT scan all 258 pages (1,032 calls).
        let _ = super::take_prune_before_calls();
        for round in 1..=4u64 {
            let frame = 258 + round;
            coordination.cache_frame(round, frame);
            coordination.publish_backfill(frame);
            assert!(matches!(
                shared.current().read().runtime.frame_cache.read().get(&round),
                Some(PageFrames::One(f)) if *f == frame
            ));
        }
        let visits = super::take_prune_before_calls();
        assert!(
            visits <= 4,
            "four one-frame checkpoints on 258 pages must visit at most 4 pages, visited {visits}"
        );

        // Pinned reader holds back horizon -> releasing reader + next checkpoint still prunes
        // pages modified in `(prev_horizon, new_horizon]` without a full scan.
        coordination.cache_frame(10, 263);
        coordination.cache_frame(11, 264);
        {
            let guard = shared.current().write();
            assert!(guard.runtime.read_locks[2].write());
            guard.runtime.read_locks[2].set_value_exclusive(262);
            guard.runtime.read_locks[2].downgrade();
        }
        let _ = super::take_prune_before_calls();
        coordination.publish_backfill(264);
        // Horizon stayed at 262 (== prev_pruned_horizon): zero pruning work needed and frames
        // 263/264 stay beside their earlier covering frames.
        assert_eq!(super::take_prune_before_calls(), 0);
        assert_eq!(
            shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&10)
                .map(PageFrames::as_slice),
            Some(&[10u64, 263][..])
        );
        shared.current().read().runtime.read_locks[2].unlock();
        coordination.publish_backfill(264);
        let release_visits = super::take_prune_before_calls();
        assert!(
            release_visits <= 2,
            "releasing reader over 2 newly eligible frames must visit <= 2 pages, visited {release_visits}"
        );
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&10),
            Some(PageFrames::One(263))
        ));
        assert!(matches!(
            shared.current().read().runtime.frame_cache.read().get(&11),
            Some(PageFrames::One(264))
        ));

        // Incomplete ChangeLog (simulated recovery: frame_cache populated directly without
        // ChangeLog) falls back ONCE to full scan, then returns to O(changed pages).
        let (rec_shared, _rec_wal) = make_test_wal();
        let rec_coord = make_test_coordination(&rec_shared);
        {
            let guard = rec_shared.current().write();
            let mut fc = guard.runtime.frame_cache.write();
            for page in 1..=64u64 {
                fc.insert(page, PageFrames::from(vec![page, page + 64]));
            }
            guard
                .runtime
                .frame_cache_high_water
                .store(128, Ordering::Release);
        }
        let _ = super::take_prune_before_calls();
        rec_coord.publish_backfill(128);
        assert_eq!(super::take_prune_before_calls(), 64);
        for page in 1..=64u64 {
            assert!(matches!(
                rec_shared.current().read().runtime.frame_cache.read().get(&page),
                Some(PageFrames::One(f)) if *f == page + 64
            ));
        }
        rec_coord.cache_frame(5, 129);
        let _ = super::take_prune_before_calls();
        rec_coord.publish_backfill(129);
        assert_eq!(super::take_prune_before_calls(), 1);
        assert!(matches!(
            rec_shared
                .current()
                .read()
                .runtime
                .frame_cache
                .read()
                .get(&5),
            Some(PageFrames::One(129))
        ));
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn w3e_3c_r3_remote_checkpointer_prunes_writer_cache_and_respects_pinned_peers() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("remote_ckpt.db-wal");
        let shm_path = dir.path().join("remote_ckpt.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        {
            let guard = shared_a.current().write();
            guard.metadata.wal_header.lock().page_size = 4096;
        }
        let (_auth_a, coord_a) = make_test_shm_coordination(&shared_a, &shm_path);

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let (_auth_b, coord_b) = make_test_shm_coordination(&shared_b, &shm_path);

        // Seed 2 initial frames across 2 pages, then 3 rounds of 64 updates by A checkpointed by B.
        coord_a.cache_frame(1, 1);
        coord_a.cache_frame(2, 2);
        coord_a.cache_frame(2, 3);
        coord_a.publish_commit(WalCommitState {
            max_frame: 3,
            last_checksum: (1, 2),
            transaction_count: 1,
        });

        let mut next_frame = 4u64;
        let mut tx = 2u64;
        for _round in 0..3 {
            for _ in 0..64 {
                coord_a.cache_frame(2, next_frame);
                coord_a.publish_commit(WalCommitState {
                    max_frame: next_frame,
                    last_checksum: (tx as u32, next_frame as u32),
                    transaction_count: tx,
                });
                next_frame += 1;
                tx += 1;
            }
            let tip = next_frame - 1;
            // Process B checkpoints through tip without Process A calling publish_backfill.
            coord_b.publish_backfill(tip);

            // Process A runs its next normal write cycle (begin_write -> wal_is_initialized -> cache -> commit).
            assert!(coord_a.try_begin_write_tx());
            assert!(coord_a.wal_is_initialized());
            coord_a.cache_frame(2, next_frame);
            coord_a.publish_commit(WalCommitState {
                max_frame: next_frame,
                last_checksum: (tx as u32, next_frame as u32),
                transaction_count: tx,
            });
            coord_a.end_write_tx();
            next_frame += 1;
            tx += 1;

            let (pages, frames, pruned, lists_first) = {
                let s = shared_a.current().read();
                let fc = s.runtime.frame_cache.read();
                let total: usize = fc.values().map(|f| f.len()).sum();
                let changes = s.runtime.changes.lock();
                let pruned = changes.pruned_horizon();
                let first = changes.pages(0, 1, usize::MAX).is_some();
                (fc.len(), total, pruned, first)
            };
            assert!(
                frames <= pages + 1,
                "writer retained {frames} entries across {pages} pages after peer backfilled through {tip}"
            );
            assert!(
                pruned >= tip,
                "writer pruned_horizon ({pruned}) must catch up to peer backfill ({tip})"
            );
            assert!(
                !lists_first,
                "writer ChangeLog must drop backfilled frame 1 after peer backfill through {tip}"
            );
        }

        // Pinned peer reader in Process C must hold back Process A's pruning cleanly until released.
        let base = next_frame;
        for offset in 0..6u64 {
            let f = base + offset;
            coord_a.cache_frame(2, f);
            coord_a.publish_commit(WalCommitState {
                max_frame: f,
                last_checksum: (tx as u32, f as u32),
                transaction_count: tx,
            });
            tx += 1;
        }
        let pin_frame = base + 2;
        let tip = base + 5;
        let auth_c =
            Arc::new(MappedSharedWalCoordination::create_or_open(&io, &shm_path, 64).unwrap());
        let peer_slot = auth_c
            .register_reader_for_snapshot(auth_c.owner_record(), pin_frame)
            .expect("peer reader slot");

        coord_b.publish_backfill(tip);
        assert!(coord_a.try_begin_write_tx());
        assert!(coord_a.wal_is_initialized());
        coord_a.end_write_tx();

        {
            let s = shared_a.current().read();
            let fc = s.runtime.frame_cache.read();
            let p2 = fc.get(&2).map(PageFrames::as_slice).unwrap();
            assert_eq!(
                p2,
                &[pin_frame, pin_frame + 1, pin_frame + 2, pin_frame + 3][..],
                "pinned peer reader at frame {pin_frame} must hold back writer cache pruning"
            );
            let changes = s.runtime.changes.lock();
            assert_eq!(changes.pruned_horizon(), pin_frame);
            assert_eq!(changes.pages(pin_frame, tip, 100), Some(vec![2]));
            assert_eq!(changes.pages(pin_frame - 1, tip, 100), None);
        }

        // Releasing the pinned peer lets Process A's next sync collapse page 2 to One(tip).
        auth_c.unregister_reader_for_snapshot(peer_slot);
        assert!(coord_a.try_begin_write_tx());
        coord_a.end_write_tx();
        {
            let s = shared_a.current().read();
            assert!(matches!(
                s.runtime.frame_cache.read().get(&2),
                Some(PageFrames::One(f)) if *f == tip
            ));
            let changes = s.runtime.changes.lock();
            assert_eq!(changes.pruned_horizon(), tip);
            assert_eq!(changes.pages(tip - 1, tip, 100), None);
        }

        // Mixed format under remote checkpointer preserves Process A's delta-chain frames while
        // still pruning ChangeLog.
        let mixed_wal_path = dir.path().join("remote_mixed.db-wal");
        let mixed_shm_path = dir.path().join("remote_mixed.db-tshm");
        let mixed_file_a = io
            .open_file(
                mixed_wal_path.to_str().unwrap(),
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let mixed_shared_a = WalFileShared::new_shared(mixed_file_a).unwrap();
        {
            let guard = mixed_shared_a.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.file_format = crate::storage::packed::MIXED_FRAMES_FORMAT;
        }
        let (_ma, mixed_coord_a) = make_test_shm_coordination(&mixed_shared_a, &mixed_shm_path);
        let mixed_file_b = io
            .open_file(
                mixed_wal_path.to_str().unwrap(),
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let mixed_shared_b = WalFileShared::new_shared(mixed_file_b).unwrap();
        let (_mb, mixed_coord_b) = make_test_shm_coordination(&mixed_shared_b, &mixed_shm_path);
        mixed_coord_a.cache_frame(4, 1);
        mixed_coord_a.cache_record(2, 1, &mut std::iter::once(4));
        mixed_coord_a.cache_record(3, 1, &mut std::iter::once(4));
        mixed_coord_a.publish_commit(WalCommitState {
            max_frame: 3,
            last_checksum: (7, 8),
            transaction_count: 1,
        });
        mixed_coord_b.publish_backfill(2);
        assert!(mixed_coord_a.try_begin_write_tx());
        mixed_coord_a.end_write_tx();
        {
            let s = mixed_shared_a.current().read();
            assert_eq!(
                s.runtime
                    .frame_cache
                    .read()
                    .get(&4)
                    .map(PageFrames::as_slice),
                Some(&[1u64, 2, 3][..]),
                "remote checkpointer must never prune Mixed WAL delta-chain frames"
            );
            assert_eq!(s.runtime.changes.lock().pages(0, 2, 100), None);
        }

        // Read-only refresh (end_read_tx) after a remote checkpoint also prunes Process A's local
        // frame_cache and ChangeLog even without another write transaction.
        let ro_base = tip + 1;
        for offset in 0..4u64 {
            let f = ro_base + offset;
            coord_a.cache_frame(2, f);
            coord_a.publish_commit(WalCommitState {
                max_frame: f,
                last_checksum: (tx as u32, f as u32),
                transaction_count: tx,
            });
            tx += 1;
        }
        let ro_tip = ro_base + 3;
        coord_b.publish_backfill(ro_tip);
        let ro_snap = coord_a.load_snapshot();
        let (ro_guard, ro_span) = coord_a.try_begin_read_tx(ro_snap).expect("read guard");
        coord_a.end_read_tx(ro_guard, ro_span);
        {
            let s = shared_a.current().read();
            assert!(matches!(
                s.runtime.frame_cache.read().get(&2),
                Some(PageFrames::One(f)) if *f == ro_tip
            ));
            let changes = s.runtime.changes.lock();
            assert_eq!(changes.pruned_horizon(), ro_tip);
            assert_eq!(changes.pages(ro_tip - 1, ro_tip, 100), None);
        }

        // Remote RESTART checkpoint by Process B clears Process A's prior-generation frame_cache
        // and resets frame_cache_high_water when Process A next syncs via wal_is_initialized.
        let ckpt_guard = coord_b
            .acquire_checkpoint_guard(CheckpointMode::Restart, SegmentId::First)
            .unwrap();
        let _ = coord_b.switch_unread(io.as_ref()).unwrap();
        coord_b.release_checkpoint_guard(ckpt_guard, SegmentId::First);
        assert!(!coord_a.wal_is_initialized());
        {
            let s = shared_a.current().read();
            assert!(s.runtime.frame_cache.read().is_empty());
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 0);
            assert_eq!(s.runtime.changes.lock().pruned_horizon(), 0);
        }
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn w3e_3c_r3_external_restore_syncs_frame_cache_high_water_and_pruned_horizon() {
        use crate::{
            CheckpointMode, ConnectOpts, Database, DatabaseOpts, LogFormat, OpenOptions,
            SqliteDialect,
        };

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        let target = dir.path().join("target.db");
        let io = Arc::new(PlatformIO::new().unwrap());

        let open_db = |path: &std::path::Path| {
            let db = Database::open(
                io.clone(),
                path.to_str().unwrap(),
                OpenOptions::new(Arc::new(SqliteDialect))
                    .db_opts(DatabaseOpts::new().with_multiprocess_wal(false)),
            )
            .unwrap();
            db.wal_format(LogFormat::Pages).unwrap();
            let c = db.connect(ConnectOpts::new()).unwrap();
            c.execute("PRAGMA wal_autocheckpoint=0").unwrap();
            c.wal_auto_restart_disable();
            (db, c)
        };
        let counts = |db: &Database| {
            let wal = db.shared_wal.current().read();
            let cache = wal.runtime.frame_cache.read();
            let entries: usize = cache.values().map(|v| v.len()).sum();
            let highest_cached = cache
                .values()
                .filter_map(|v| v.last())
                .max()
                .copied()
                .unwrap_or(0);
            let high_water = wal.runtime.frame_cache_high_water.load(Ordering::Acquire);
            let horizon = wal.runtime.changes.lock().pruned_horizon();
            (cache.len(), entries, highest_cached, high_water, horizon)
        };

        let (donor, donor_conn) = open_db(&source);
        donor_conn
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        donor_conn.execute("INSERT INTO t VALUES (1, 0)").unwrap();
        for i in 1..=64u32 {
            donor_conn
                .execute(format!("UPDATE t SET v = {i} WHERE id = 1"))
                .unwrap();
        }
        let donor_counts = counts(&donor);
        assert_eq!(donor_counts.2, donor_counts.3);
        assert!(donor_counts.2 >= 67);

        let (target_db, target_conn) = open_db(&target);
        target_conn
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        target_conn
            .execute("INSERT INTO t VALUES (1, 999)")
            .unwrap();
        assert_eq!(counts(&target_db).3, 3);

        for suffix in ["", "-wal"] {
            std::fs::copy(
                format!("{}{suffix}", source.display()),
                format!("{}{suffix}", target.display()),
            )
            .unwrap();
        }
        target_conn.reload_wal_after_external_restore().unwrap();

        let (pages, retained, highest, high_water, pruned) = counts(&target_db);
        assert_eq!(highest, donor_counts.2);
        assert_eq!(
            high_water, highest,
            "reload after external restore must sync frame_cache_high_water to restored WAL tip"
        );
        assert_eq!(pruned, 0);
        assert!(retained > pages);

        let ckpt_conn = target_db.connect(ConnectOpts::new()).unwrap();
        ckpt_conn.execute("PRAGMA wal_autocheckpoint=0").unwrap();
        ckpt_conn.wal_auto_restart_disable();
        for end in [20u64, 40, 60, highest] {
            let res = ckpt_conn
                .checkpoint(CheckpointMode::Passive {
                    upper_bound_inclusive: Some(end),
                })
                .unwrap();
            assert_eq!(res.wal_total_backfilled, end);
            let (_, _, _, hw, p) = counts(&target_db);
            assert_eq!(hw, highest);
            assert_eq!(p, end);
        }
        let (pages_after, retained_after, highest_after, recorded, pruned_after) =
            counts(&target_db);
        assert_eq!(pages_after, retained_after);
        assert_eq!((recorded, pruned_after), (highest_after, highest_after));

        // One more commit + checkpoint after full backfill must prune O(changed) pages.
        ckpt_conn
            .execute("UPDATE t SET v = 65 WHERE id = 1")
            .unwrap();
        let _ = super::take_prune_before_calls();
        let res = ckpt_conn
            .checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            })
            .unwrap();
        assert_eq!(res.wal_total_backfilled, res.wal_max_frame);
        assert!(res.wal_max_frame > highest);
        let new_frames = res.wal_max_frame - highest;
        assert!(
            super::take_prune_before_calls() <= new_frames,
            "post-restore checkpoint must prune at most O(new frames={new_frames})"
        );
        let (_, _, final_highest, final_hw, final_pruned) = counts(&target_db);
        assert_eq!((final_hw, final_pruned), (final_highest, final_highest));
        let rows = ckpt_conn
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows[0][0].to_string(), "65");

        // Reverse direction: restoring a smaller 3-frame WAL lowers frame_cache_high_water from 68
        // back to 3 and resets pruned_horizon to 0.
        let small = dir.path().join("small.db");
        let (_small_db, small_conn) = open_db(&small);
        small_conn
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        small_conn.execute("INSERT INTO t VALUES (1, 7)").unwrap();
        for suffix in ["", "-wal"] {
            std::fs::copy(
                format!("{}{suffix}", small.display()),
                format!("{}{suffix}", target.display()),
            )
            .unwrap();
        }
        target_conn.reload_wal_after_external_restore().unwrap();
        let (_, _, small_highest, small_hw, small_pruned) = counts(&target_db);
        assert_eq!(small_highest, 3);
        assert_eq!(small_hw, 3);
        assert_eq!(small_pruned, 0);
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn w3e_3c_r3_recovered_shm_peer_avoids_repeated_full_scans_on_remote_commits() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("peer_work.db-wal");
        let shm_path = dir.path().join("peer_work.db-tshm");
        let io = shared_wal_test_io();

        // Simulate Process B cold-recovering a 258-page WAL from disk (populated frame_cache,
        // empty ChangeLog, high_water = 258).
        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        {
            let guard = shared_b.current().write();
            guard.metadata.wal_header.lock().page_size = 4096;
            guard.metadata.max_frame.store(258, Ordering::Release);
            let mut fc = guard.runtime.frame_cache.write();
            for page in 1..=258u64 {
                fc.insert(page, PageFrames::One(page));
            }
            guard
                .runtime
                .frame_cache_high_water
                .store(258, Ordering::Release);
        }
        let (_auth_b, coord_b) = make_test_shm_coordination(&shared_b, &shm_path);

        // Process C joins live SHM.
        let file_c = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_c = WalFileShared::new_shared(file_c).unwrap();
        let (_auth_c, coord_c) = make_test_shm_coordination(&shared_c, &shm_path);

        // Initial backfill scans B's 258 recovered pages once and records pruned_horizon == 258.
        let _ = super::take_prune_before_calls();
        coord_b.publish_backfill(258);
        assert_eq!(super::take_prune_before_calls(), 258);
        assert_eq!(
            shared_b
                .current()
                .read()
                .runtime
                .changes
                .lock()
                .pruned_horizon(),
            258
        );

        // Four remote commits by C checkpointed by B must add 0 visits to B's unchanged local
        // frame_cache (NOT 4 * 258 = 1,032 visits).
        let _ = super::take_prune_before_calls();
        for round in 1..=4u64 {
            let frame = 258 + round;
            coord_c.cache_frame(round, frame);
            coord_c.publish_commit(WalCommitState {
                max_frame: frame,
                last_checksum: (round as u32, frame as u32),
                transaction_count: round,
            });
            coord_b.publish_backfill(frame);
        }
        let added_visits = super::take_prune_before_calls();
        assert!(
            added_visits <= 4,
            "recovered peer with unchanged local cache must not re-scan 258 pages across 4 remote checkpoints; visited {added_visits}"
        );
        assert_eq!(
            shared_b
                .current()
                .read()
                .runtime
                .frame_cache_high_water
                .load(Ordering::Acquire),
            258
        );
        assert_eq!(
            shared_b
                .current()
                .read()
                .runtime
                .changes
                .lock()
                .pruned_horizon(),
            258
        );

        // Incomplete recovered peer gap (`check_peers.py incomplete`): B recovers frames 1..=66
        // with multi-version history, C commits 67..=70, B backfills 70 -> pruned_horizon clamps
        // to high_water (66) while pruning B's recovered cache to 1 entry/page; then B writes 71
        // and backfills 71 -> high_water == pruned_horizon == 71, 1 entry/page.
        let inc_wal = dir.path().join("inc.db-wal");
        let inc_shm = dir.path().join("inc.db-tshm");
        let inc_file_b = io
            .open_file(inc_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let inc_shared_b = WalFileShared::new_shared(inc_file_b).unwrap();
        {
            let guard = inc_shared_b.current().write();
            guard.metadata.wal_header.lock().page_size = 4096;
            guard.metadata.max_frame.store(66, Ordering::Release);
            let mut fc = guard.runtime.frame_cache.write();
            fc.insert(1, PageFrames::One(1));
            fc.insert(2, PageFrames::from((2..=66u64).collect::<Vec<_>>()));
            guard
                .runtime
                .frame_cache_high_water
                .store(66, Ordering::Release);
        }
        let (_ia_b, inc_coord_b) = make_test_shm_coordination(&inc_shared_b, &inc_shm);
        let inc_file_c = io
            .open_file(inc_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let inc_shared_c = WalFileShared::new_shared(inc_file_c).unwrap();
        let (_ia_c, inc_coord_c) = make_test_shm_coordination(&inc_shared_c, &inc_shm);

        for f in 67..=70u64 {
            inc_coord_c.cache_frame(2, f);
            inc_coord_c.publish_commit(WalCommitState {
                max_frame: f,
                last_checksum: (1, f as u32),
                transaction_count: f,
            });
        }
        inc_coord_b.publish_backfill(70);
        {
            let s = inc_shared_b.current().read();
            let fc = s.runtime.frame_cache.read();
            let entries: usize = fc.values().map(|v| v.len()).sum();
            assert_eq!(entries, fc.len());
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 66);
            assert_eq!(s.runtime.changes.lock().pruned_horizon(), 66);
        }
        inc_coord_b.cache_frame(2, 71);
        inc_coord_b.publish_commit(WalCommitState {
            max_frame: 71,
            last_checksum: (1, 71),
            transaction_count: 71,
        });
        inc_coord_b.publish_backfill(71);
        {
            let s = inc_shared_b.current().read();
            let fc = s.runtime.frame_cache.read();
            let entries: usize = fc.values().map(|v| v.len()).sum();
            assert_eq!(entries, fc.len());
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 71);
            assert_eq!(s.runtime.changes.lock().pruned_horizon(), 71);
        }
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn w3e_3c_r4_read_only_tx_clears_stale_prior_gen_after_remote_reset() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("remote_reset_ro.db-wal");
        let shm_path = dir.path().join("remote_reset_ro.db-tshm");
        let io = shared_wal_test_io();

        let file_a = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        {
            let guard = shared_a.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.salt_1 = 101;
            hdr.salt_2 = 202;
            guard.metadata.initialized.store(true, Ordering::Release);
        }
        let (_auth_a, coord_a) = make_test_shm_coordination(&shared_a, &shm_path);

        let file_b = io
            .open_file(wal_path.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let (_auth_b, coord_b) = make_test_shm_coordination(&shared_b, &shm_path);

        // Process A writes 67 frames across 2 pages in gen 0 (matching `seams.py reset`).
        coord_a.cache_frame(1, 1);
        coord_a.cache_frame(2, 2);
        coord_a.cache_frame(2, 3);
        coord_a.publish_commit(WalCommitState {
            max_frame: 3,
            last_checksum: (1, 2),
            transaction_count: 1,
        });
        for i in 1..=64u64 {
            let frame = 3 + i;
            coord_a.cache_frame(2, frame);
            coord_a.publish_commit(WalCommitState {
                max_frame: frame,
                last_checksum: (i as u32, frame as u32),
                transaction_count: 1 + i,
            });
        }
        let gen0 = {
            let s = shared_a.current().read();
            let fc = s.runtime.frame_cache.read();
            let entries: usize = fc.values().map(|v| v.len()).sum();
            assert_eq!((fc.len(), entries), (2, 67));
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 67);
            assert_eq!(
                s.runtime.changes.lock().pages(0, 1, usize::MAX),
                Some(vec![1])
            );
            let hdr = s.metadata.wal_header.lock();
            (hdr.checkpoint_seq, hdr.salt_1, hdr.salt_2)
        };

        // Process B runs TRUNCATE checkpoint (advancing authority to gen 1), writes frame 1,
        // and runs a full backfill (`nbackfills == max_frame == 1`).
        let ckpt_guard = coord_b
            .acquire_checkpoint_guard(
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();
        coord_b.publish_backfill(67);
        assert!(coord_b.switch_unread(io.as_ref()).unwrap().is_some());
        coord_b.release_checkpoint_guard(ckpt_guard, SegmentId::First);

        assert!(coord_b.try_begin_write_tx());
        assert!(!coord_b.wal_is_initialized());
        let prepared = coord_b
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .expect("gen 1 header");
        coord_b.mark_initialized();
        coord_b.cache_frame(2, 1);
        coord_b.publish_commit(WalCommitState {
            max_frame: 1,
            last_checksum: (prepared.checksum_1, prepared.checksum_2),
            transaction_count: 66,
        });
        coord_b.end_write_tx();
        coord_b.publish_backfill(1);

        let gen1 = (prepared.checkpoint_seq, prepared.salt_1, prepared.salt_2);
        assert_ne!(gen1, gen0);

        // Process A executes three read-only transactions observing gen 1 (`nbackfills = max_frame = 1`).
        for _ in 0..3 {
            let snap = coord_a.load_snapshot();
            assert_eq!(
                (snap.checkpoint_seq, snap.max_frame, snap.nbackfills),
                (gen1.0, 1, 1)
            );
            let (guard, span) = coord_a.try_begin_read_tx(snap).expect("read guard");
            coord_a.end_read_tx(guard, span);
        }

        // Process A must have adopted gen 1 and cleared all 67 stale gen-0 frames & ChangeLog.
        {
            let s = shared_a.current().read();
            let fc = s.runtime.frame_cache.read();
            let entries: usize = fc.values().map(|v| v.len()).sum();
            assert_eq!(
                entries, 0,
                "stale gen-0 frame_cache entries must be cleared on read-only tx after remote reset"
            );
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 0);
            assert_eq!(s.runtime.changes.lock().pages(0, 1, usize::MAX), None);
            assert_eq!(s.runtime.changes.lock().pruned_horizon(), 0);
            let hdr = s.metadata.wal_header.lock();
            assert_eq!((hdr.checkpoint_seq, hdr.salt_1, hdr.salt_2), gen1);
            assert_eq!(s.metadata.max_frame.load(Ordering::Acquire), 1);
            assert_eq!(s.metadata.nbackfills.load(Ordering::Acquire), 1);
            assert!(s.metadata.initialized.load(Ordering::Acquire));
        }

        // Subsequent local write by Process A appends frame 2 cleanly in gen 1 and keeps O(1) idle reads.
        assert!(coord_a.try_begin_write_tx());
        assert!(coord_a.wal_is_initialized());
        coord_a.cache_frame(2, 2);
        coord_a.publish_commit(WalCommitState {
            max_frame: 2,
            last_checksum: (71, 2),
            transaction_count: 67,
        });
        coord_a.end_write_tx();
        {
            let s = shared_a.current().read();
            let fc = s.runtime.frame_cache.read();
            let entries: usize = fc.values().map(|v| v.len()).sum();
            assert_eq!((fc.len(), entries), (1, 1));
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 2);
            assert_eq!(s.runtime.changes.lock().pruned_horizon(), 1);
        }
        assert_eq!(
            (
                coord_b.load_snapshot().checkpoint_seq,
                coord_b.load_snapshot().max_frame
            ),
            (gen1.0, 2)
        );

        // Eight idle read-only transactions on gen 1 (unchanged backfill) perform zero prune work.
        let _ = super::take_prune_before_calls();
        for _ in 0..8 {
            let snap = coord_a.load_snapshot();
            let (guard, span) = coord_a.try_begin_read_tx(snap).expect("idle read guard");
            coord_a.end_read_tx(guard, span);
        }
        assert_eq!(super::take_prune_before_calls(), 0);
        {
            let s = shared_a.current().read();
            let fc = s.runtime.frame_cache.read();
            assert_eq!(fc.get(&2).map(PageFrames::as_slice), Some(&[2u64][..]));
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 2);
        }
    }

    #[cfg(host_shared_wal)]
    #[test]
    fn w3e_3c_r4_reset_pinned_and_concurrent_local_reader_and_zero_frame_reset() {
        let dir = tempfile::tempdir().unwrap();
        let io = shared_wal_test_io();

        // 1. Mirror `seams.py reset-pinned`: pinned gen-0 reader blocks TRUNCATE with Busy;
        //    once released, B truncates + writes + backfills gen 1; A's read-only txs clear gen 0.
        let pinned_wal = dir.path().join("reset_pinned.db-wal");
        let pinned_shm = dir.path().join("reset_pinned.db-tshm");
        let file_a = io
            .open_file(
                pinned_wal.to_str().unwrap(),
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let shared_a = WalFileShared::new_shared(file_a).unwrap();
        {
            let guard = shared_a.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.salt_1 = 301;
            hdr.salt_2 = 402;
            guard.metadata.initialized.store(true, Ordering::Release);
        }
        let (_auth_a, coord_a) = make_test_shm_coordination(&shared_a, &pinned_shm);
        let file_b = io
            .open_file(
                pinned_wal.to_str().unwrap(),
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let shared_b = WalFileShared::new_shared(file_b).unwrap();
        let (_auth_b, coord_b) = make_test_shm_coordination(&shared_b, &pinned_shm);

        coord_a.cache_frame(1, 1);
        for f in 2..=67u64 {
            coord_a.cache_frame(2, f);
            coord_a.publish_commit(WalCommitState {
                max_frame: f,
                last_checksum: (1, f as u32),
                transaction_count: f,
            });
        }
        let gen0_snap = coord_a.load_snapshot();
        let (pin_guard, pin_span) = coord_a.try_begin_read_tx(gen0_snap).expect("pin gen 0");

        // B commits frame 68 in gen 0 and attempts TRUNCATE: must be refused Busy.
        coord_b.cache_frame(2, 68);
        coord_b.publish_commit(WalCommitState {
            max_frame: 68,
            last_checksum: (1, 68),
            transaction_count: 68,
        });
        let ckpt_try = coord_b
            .acquire_checkpoint_guard(
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();
        assert!(matches!(
            coord_b.switch_unread(io.as_ref()),
            Err(LimboError::Busy)
        ));
        coord_b.release_checkpoint_guard(ckpt_try, SegmentId::First);

        // Release pinned reader; now TRUNCATE succeeds and B writes + checkpoints gen 1.
        coord_a.end_read_tx(pin_guard, pin_span);
        let ckpt_ok = coord_b
            .acquire_checkpoint_guard(
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();
        coord_b.publish_backfill(68);
        assert!(coord_b.switch_unread(io.as_ref()).unwrap().is_some());
        coord_b.release_checkpoint_guard(ckpt_ok, SegmentId::First);

        assert!(coord_b.try_begin_write_tx());
        assert!(!coord_b.wal_is_initialized());
        let gen1_hdr = coord_b
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .expect("gen 1 header");
        coord_b.mark_initialized();
        coord_b.cache_frame(2, 1);
        coord_b.publish_commit(WalCommitState {
            max_frame: 1,
            last_checksum: (gen1_hdr.checksum_1, gen1_hdr.checksum_2),
            transaction_count: 69,
        });
        coord_b.end_write_tx();
        coord_b.publish_backfill(1);

        for _ in 0..3 {
            let snap = coord_a.load_snapshot();
            assert_eq!(snap.checkpoint_seq, gen1_hdr.checkpoint_seq);
            let (guard, span) = coord_a.try_begin_read_tx(snap).expect("read gen 1");
            coord_a.end_read_tx(guard, span);
        }
        {
            let s = shared_a.current().read();
            let fc = s.runtime.frame_cache.read();
            assert!(
                fc.is_empty(),
                "reset-pinned must clear stale gen-0 frame_cache"
            );
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 0);
            assert_eq!(s.runtime.changes.lock().pages(0, 1, usize::MAX), None);
            assert_eq!(
                s.metadata.wal_header.checkpoint_seq(),
                gen1_hdr.checkpoint_seq
            );
        }

        // 2. Concurrent local reader pinned on gen 0 in Process A: stale gen-0 frames & ChangeLog
        //    must stay intact while the local reader is active, and clear once it ends.
        let conc_wal = dir.path().join("conc_local_pin.db-wal");
        let conc_shm = dir.path().join("conc_local_pin.db-tshm");
        let conc_file = io
            .open_file(conc_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let conc_shared = WalFileShared::new_shared(conc_file).unwrap();
        {
            let guard = conc_shared.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.salt_1 = 501;
            hdr.salt_2 = 602;
            guard.metadata.initialized.store(true, Ordering::Release);
        }
        let (conc_auth, conc_a1) = make_test_shm_coordination(&conc_shared, &conc_shm);
        let conc_a2 = ShmWalCoordination::new(conc_shared.clone(), conc_auth.clone());

        conc_a1.cache_frame(1, 1);
        for f in 2..=67u64 {
            conc_a1.cache_frame(2, f);
            conc_a1.publish_commit(WalCommitState {
                max_frame: f,
                last_checksum: (2, f as u32),
                transaction_count: f,
            });
        }

        // Pin a local WAL reader on slot 2 at gen 0 while authority advances to gen 1.
        {
            let guard = conc_shared.current().write();
            assert!(guard.runtime.read_locks[2].write());
            guard.runtime.read_locks[2].set_value_exclusive(67);
            guard.runtime.read_locks[2].downgrade();
        }
        let mut next_gen = conc_auth.snapshot();
        next_gen.checkpoint_seq = 1;
        next_gen.salt_1 = 777;
        next_gen.salt_2 = 888;
        next_gen.max_frame = 1;
        next_gen.nbackfills = 1;
        next_gen.transaction_count = 68;
        conc_auth.install_snapshot(next_gen);

        // Second connection in Process A completes a gen-1 read while local reader slot 2 is held.
        let snap1 = conc_a2.load_snapshot();
        let (g2, s2) = conc_a2.try_begin_read_tx(snap1).expect("a2 read gen 1");
        conc_a2.end_read_tx(g2, s2);
        {
            let s = conc_shared.current().read();
            let fc = s.runtime.frame_cache.read();
            let entries: usize = fc.values().map(|v| v.len()).sum();
            assert_eq!(
                entries, 67,
                "active local reader on gen 0 must keep local gen-0 frame_cache intact"
            );
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 67);
            assert_eq!(
                s.runtime.changes.lock().pages(0, 1, usize::MAX),
                Some(vec![1])
            );
            assert_eq!(s.metadata.wal_header.checkpoint_seq(), 0);
        }

        // Release local reader slot 2, then complete another gen-1 read: now gen 0 clears.
        conc_shared.current().read().runtime.read_locks[2].unlock();
        let (g3, s3) = conc_a2.try_begin_read_tx(snap1).expect("a2 second read");
        conc_a2.end_read_tx(g3, s3);
        {
            let s = conc_shared.current().read();
            assert!(s.runtime.frame_cache.read().is_empty());
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 0);
            assert_eq!(s.runtime.changes.lock().pages(0, 1, usize::MAX), None);
            assert_eq!(s.metadata.wal_header.checkpoint_seq(), 1);
            assert!(s.metadata.initialized.load(Ordering::Acquire));
        }

        // 3. Real concurrent DB-file reader on gen 0 (allowed across remote TRUNCATE) also blocks
        //    clearing until it ends, then its own end_read_tx clears stale gen 0 immediately.
        let dbf_wal = dir.path().join("dbf_pin.db-wal");
        let dbf_shm = dir.path().join("dbf_pin.db-tshm");
        let dbf_file_a = io
            .open_file(dbf_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let dbf_shared_a = WalFileShared::new_shared(dbf_file_a).unwrap();
        {
            let guard = dbf_shared_a.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.salt_1 = 901;
            hdr.salt_2 = 902;
            guard.metadata.initialized.store(true, Ordering::Release);
        }
        let (dbf_auth_a, dbf_a1) = make_test_shm_coordination(&dbf_shared_a, &dbf_shm);
        let dbf_a2 = ShmWalCoordination::new(dbf_shared_a.clone(), dbf_auth_a);
        let dbf_file_b = io
            .open_file(dbf_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let dbf_shared_b = WalFileShared::new_shared(dbf_file_b).unwrap();
        let (_dbf_auth_b, dbf_b) = make_test_shm_coordination(&dbf_shared_b, &dbf_shm);

        dbf_a1.cache_frame(1, 1);
        dbf_a1.cache_frame(2, 2);
        dbf_a1.publish_commit(WalCommitState {
            max_frame: 2,
            last_checksum: (3, 2),
            transaction_count: 1,
        });
        dbf_b.publish_backfill(2);

        // A1 starts a DB-file read on gen 0 (`max_frame == nbackfills == 2`).
        let dbf_gen0_snap = dbf_a1.load_snapshot();
        let (dbf_g1, dbf_s1) = dbf_a1
            .try_begin_read_tx(dbf_gen0_snap)
            .expect("db-file read");
        assert!(matches!(dbf_g1, ReadGuardKind::DbFile(_)));

        // B runs TRUNCATE (allowed beside DB-file reader) -> gen 1 with max_frame == 0.
        let ckpt_dbf = dbf_b
            .acquire_checkpoint_guard(
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();
        assert!(dbf_b.switch_unread(io.as_ref()).unwrap().is_some());
        dbf_b.release_checkpoint_guard(ckpt_dbf, SegmentId::First);

        // A2 completes a gen-1 read while A1 is still active: gen 0 stays intact.
        let dbf_gen1_snap = dbf_a2.load_snapshot();
        assert_eq!(
            (dbf_gen1_snap.checkpoint_seq, dbf_gen1_snap.max_frame),
            (1, 0)
        );
        let (dbf_g2, dbf_s2) = dbf_a2.try_begin_read_tx(dbf_gen1_snap).expect("a2 gen 1");
        dbf_a2.end_read_tx(dbf_g2, dbf_s2);
        {
            let s = dbf_shared_a.current().read();
            assert!(!s.runtime.frame_cache.read().is_empty());
            assert_eq!(s.metadata.wal_header.checkpoint_seq(), 0);
        }

        // A1 finishes: zero local readers remain -> immediately syncs to zero-frame gen 1,
        // clears stale gen-0 cache, and clears `initialized` so the next write rewrites header.
        dbf_a1.end_read_tx(dbf_g1, dbf_s1);
        {
            let s = dbf_shared_a.current().read();
            assert!(s.runtime.frame_cache.read().is_empty());
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 0);
            assert_eq!(s.runtime.changes.lock().pages(0, 1, usize::MAX), None);
            assert_eq!(s.metadata.wal_header.checkpoint_seq(), 1);
            assert!(
                !s.metadata.initialized.load(Ordering::Acquire),
                "zero-frame gen-1 sync must clear stale local initialized flag"
            );
        }
        assert!(
            !dbf_a1.wal_is_initialized(),
            "first writer after zero-frame gen-1 read sync must rewrite the WAL header"
        );
        let rewritten = dbf_a1
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .expect("zero-frame gen-1 must yield header to rewrite");
        assert_eq!(rewritten.checkpoint_seq, 1);

        // 4. Unbackfilled new generation (max_frame == 1, nbackfills == 0) still clears stale
        //    gen-0 state on read-only tx and leaves `initialized == true`, while an active local
        //    writer holding `write_lock` prevents `end_read_tx` from clobbering local state.
        let nb_wal = dir.path().join("unbackfilled_gen1.db-wal");
        let nb_shm = dir.path().join("unbackfilled_gen1.db-tshm");
        let nb_file_a = io
            .open_file(nb_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let nb_shared_a = WalFileShared::new_shared(nb_file_a).unwrap();
        {
            let guard = nb_shared_a.current().write();
            let mut hdr = guard.metadata.wal_header.lock();
            hdr.page_size = 4096;
            hdr.salt_1 = 1101;
            hdr.salt_2 = 1202;
            guard.metadata.initialized.store(true, Ordering::Release);
        }
        let (nb_auth_a, nb_a1) = make_test_shm_coordination(&nb_shared_a, &nb_shm);
        let nb_a2 = ShmWalCoordination::new(nb_shared_a.clone(), nb_auth_a);
        let nb_file_b = io
            .open_file(nb_wal.to_str().unwrap(), crate::OpenFlags::Create, false)
            .unwrap();
        let nb_shared_b = WalFileShared::new_shared(nb_file_b).unwrap();
        let (_nb_auth_b, nb_b) = make_test_shm_coordination(&nb_shared_b, &nb_shm);

        nb_a1.cache_frame(1, 1);
        nb_a1.cache_frame(2, 2);
        nb_a1.publish_commit(WalCommitState {
            max_frame: 2,
            last_checksum: (4, 2),
            transaction_count: 1,
        });

        let ckpt_nb = nb_b
            .acquire_checkpoint_guard(
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                },
                SegmentId::First,
            )
            .unwrap();
        nb_b.publish_backfill(2);
        assert!(nb_b.switch_unread(io.as_ref()).unwrap().is_some());
        nb_b.release_checkpoint_guard(ckpt_nb, SegmentId::First);

        assert!(nb_b.try_begin_write_tx());
        let nb_hdr1 = nb_b
            .prepare_wal_header(io.as_ref(), PageSize::new(4096).unwrap())
            .expect("gen 1 header");
        nb_b.mark_initialized();
        nb_b.cache_frame(2, 1);
        nb_b.publish_commit(WalCommitState {
            max_frame: 1,
            last_checksum: (nb_hdr1.checksum_1, nb_hdr1.checksum_2),
            transaction_count: 2,
        });
        nb_b.end_write_tx();

        // Active local writer (simulating mid-restart where local header is ahead of authority)
        // must stop a concurrent `end_read_tx` from overwriting local state back from authority.
        let nb_snap1 = nb_a2.load_snapshot();
        assert_eq!(
            (
                nb_snap1.checkpoint_seq,
                nb_snap1.max_frame,
                nb_snap1.nbackfills
            ),
            (1, 1, 0)
        );
        let (nb_g_w, nb_s_w) = nb_a2
            .try_begin_read_tx(nb_snap1)
            .expect("read beside writer");
        assert!(nb_a1.try_begin_write_tx());
        nb_a2.end_read_tx(nb_g_w, nb_s_w);
        {
            let s = nb_shared_a.current().read();
            assert_eq!(
                s.metadata.wal_header.checkpoint_seq(),
                0,
                "active local write_lock must prevent end_read_tx from mutating local generation"
            );
            assert!(!s.runtime.frame_cache.read().is_empty());
        }
        nb_a1.end_write_tx();

        // Once the local writer finishes, a read-only tx on unbackfilled gen 1 clears stale gen 0.
        let (nb_g_ok, nb_s_ok) = nb_a2
            .try_begin_read_tx(nb_snap1)
            .expect("read unbackfilled gen 1");
        nb_a2.end_read_tx(nb_g_ok, nb_s_ok);
        {
            let s = nb_shared_a.current().read();
            assert!(s.runtime.frame_cache.read().is_empty());
            assert_eq!(s.runtime.frame_cache_high_water.load(Ordering::Acquire), 0);
            assert_eq!(s.runtime.changes.lock().pages(0, 1, usize::MAX), None);
            assert_eq!(s.metadata.wal_header.checkpoint_seq(), 1);
            assert_eq!(s.metadata.max_frame.load(Ordering::Acquire), 1);
            assert_eq!(s.metadata.nbackfills.load(Ordering::Acquire), 0);
            assert!(s.metadata.initialized.load(Ordering::Acquire));
        }
    }
}
