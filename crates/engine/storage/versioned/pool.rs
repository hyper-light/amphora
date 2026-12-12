//! Amphora: the versioned storage's buffer pool (Amphora's `docs/design/engine.md`, decisions 2
//! and 15; G7 step 4).
//!
//! Frames made as pages need them, a run at a time, within a fixed count ([`Room::Frames`]) or
//! from the memory source the shell gives it ([`Room::Shared`], `super::memory`): a run's frames
//! take their state from it, and each frame its page's bytes as it first holds a page (none for
//! the frames of a run no page reached yet), given back as [`Pool::reclaim`] lets a clean page
//! no one reads go. Each frame holds one page behind a latch (shared to read, exclusive to write)
//! and a version counter that every exclusive hold bumps as it ends. Readers that keep a copy of a page (the inner pages a
//! B-link descent reads, decision 3) know it is current while the version [`Pool::version`] gives
//! for the page still matches the one they copied it under.
//!
//! Page numbers reach their frames by a direct array, one slot per page (G7 step 3's design (c),
//! vmcache's translation without the virtual memory): the copy-on-update below needs a few bytes
//! of state for every page, resident or not, so the frame's index rides in the same slot at no
//! extra lookup. A pool given a disk ([`Pool::backed`]) evicts by CLOCK: a page that isn't
//! resident is read in, into a frame whose reference bit is clear and which no one latches; a
//! clean frame is reused at once, a dirty one first written to the spill file. The data file
//! changes only by checkpoints (decision 7), so the spill file is never read by recovery and
//! writing it needs no ordering against the redo log: recovery starts from the last checkpoint's
//! pages and replays the log, whatever was evicted. A page read in is verified once, as it enters
//! the pool, against the checksum taken when it was last written out (to the spill file) or when
//! the pool was opened (from the data file). Every frame latched, or a pool without a disk full,
//! is refused with a typed error.
//!
//! A pool given a disk grows only on evidence that its pages are used again (W3C-2a,
//! `AC-NS.2.1`): a miss takes a clean frame CLOCK finds cold before a frame its room would grant,
//! so a page read once (a scan, a rebuild, an index build) takes the frame of one read before it
//! rather than memory, unless every frame was used since the pool last grew, or the page
//! missed is a ghost hit: one put out of its frame within as many evictions as the pool has
//! frames, ARC's evidence that a larger cache would have kept it (Megiddo and Modha, "ARC: A
//! Self-Tuning, Low Overhead Replacement Cache", FAST 2003, whose ghost lists remember the last
//! `c` pages put out of a cache of `c`).
//!
//! Checkpoints copy pages by copy-on-update (decision 7): writes fall in epochs, a checkpoint's
//! pause ends one ([`Pool::begin_copy`]), and the checkpoint then copies the pages written in it as
//! they were at the pause ([`Pool::copy_owed`]), each under its shared latch or from the spill file,
//! while writers go on: a writer that reaches such a page first keeps its bytes as they were
//! before it changes them.

use super::disk::{Disk, File};
use super::memory::Source;
use super::page::PAGE_SIZE;
use super::seqlock_pool::{
    FrameId, FrameSlab, OptimisticFrame, PageId, ReadRefused, ReadSnapshot, WriteLatch,
};
use super::sieve_page::{EvictDecision, EvictStats, EvictionPolicy, EvictionRing, FrameMetaView};
use super::version::{contention_shard_count, thread_stripe_index, CachePadded};
use crate::error::LimboError;
use crate::storage::machine_profile::MachineProfile;
use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use crate::sync::{Arc, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};
use crate::Result;
use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::time::Instant;

/// A frame's metadata and latch; its page bytes live in `Pool::slab` as an [`OptimisticFrame`].
struct Frame {
    /// `Some(id)` (an [`OptimisticFrame`] index in `Pool::slab`) while it holds a page or is being
    /// loaded; `None` (nothing charged to the source) until first used and after [`Pool::reclaim`]
    /// lets its page go. Hot optimistic reads never touch this latch.
    page: RwLock<Option<FrameId>>,
    /// Lock-free mirror of `page` (`id.index() + 1`, or `0` when `None`), updated under
    /// `page.write()` so optimistic readers reach `Pool::slab` with zero locks.
    slab_id: AtomicU32,
    /// The page held; 0: none. Changed only under the exclusive latch.
    tag: AtomicU64,
    /// Working-set growth window and reclaim reference bit (CAR's second-chance bit lives in
    /// `OptimisticFrame::referenced`).
    referenced: AtomicBool,
    /// Changed since read in: written to the spill file before the frame is reused.
    dirty: AtomicBool,
}

impl Frame {
    fn slab_id(&self) -> Option<FrameId> {
        let raw = self.slab_id.load(Ordering::Acquire);
        raw.checked_sub(1).map(FrameId::from_index)
    }

    fn touch(&self) {
        // A load first: a hot frame's line isn't written on every hit.
        if !self.referenced.load(Ordering::Relaxed) {
            self.referenced.store(true, Ordering::Relaxed);
        }
    }
}

/// `Slot::flags`: the page's newest bytes out of the pool are the spill file's, not the data
/// file's.
const SPILLED: u32 = 1;

/// A page's state, resident or not: 24 bytes a page, 0.6% of the data.
#[derive(Default)]
struct Slot {
    /// Its frame's index plus one; 0: not resident.
    frame: AtomicU32,
    flags: AtomicU32,
    /// The low 32 bits of the epoch of its last write (0: none since it was opened). Two epochs
    /// 2^32 checkpoints apart look alike, which only makes a checkpoint copy a page it needn't.
    written: AtomicU32,
    /// The low 32 bits of the last epoch a checkpoint has its bytes of. A false match would skip
    /// a page; [`Pool::copy_owed`] refuses then rather than copy nothing.
    copied: AtomicU32,
    /// The low 32 bits of XXH3 of its bytes where it was last written out: checked once as it is
    /// read in. PostgreSQL's data checksums keep 16 bits a page (`src/include/storage/checksum_impl.h`).
    sum: AtomicU32,
    /// The low 32 bits of the pool's evictions counted as the page last left its frame (0: it
    /// hasn't since the pool was opened), for [`Pool::reused`].
    left: AtomicU32,
}

impl Slot {
    fn frame(&self) -> Option<usize> {
        let f = self.frame.load(Ordering::Acquire);
        usize::try_from(f).ok()?.checked_sub(1)
    }
}

/// One slot per page number, in buckets that double: bucket `b` holds pages `2^b..2^(b+1)`, made
/// when the first of them is, so the array grows with the database and is never moved.
struct Slots {
    buckets: [OnceLock<Box<[Slot]>>; 64],
}

impl Slots {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| OnceLock::new()),
        }
    }

    fn at(page: u64) -> Option<(usize, usize)> {
        if page == 0 {
            return None;
        }
        let b = 63u32.checked_sub(page.leading_zeros())?;
        let first = 1u64.checked_shl(b)?;
        Some((
            usize::try_from(b).ok()?,
            usize::try_from(page.checked_sub(first)?).ok()?,
        ))
    }

    fn get(&self, page: u64) -> Option<&Slot> {
        let (b, i) = Self::at(page)?;
        self.buckets.get(b)?.get()?.get(i)
    }

    /// Page `page`'s slot, its bucket made if it isn't yet.
    fn make(&self, page: u64) -> Result<&Slot> {
        let (b, i) = Self::at(page).ok_or(LimboError::IntegerOverflow)?;
        let cell = self.buckets.get(b).ok_or(LimboError::IntegerOverflow)?;
        if cell.get().is_none() {
            let len = 1usize
                .checked_shl(u32::try_from(b).map_err(|_| LimboError::IntegerOverflow)?)
                .ok_or(LimboError::IntegerOverflow)?;
            let mut v = Vec::new();
            v.try_reserve_exact(len)
                .map_err(|_| LimboError::OutOfMemory)?;
            v.resize_with(len, Slot::default);
            // Another caller may have made it first: theirs stays.
            let _ = cell.set(v.into_boxed_slice());
        }
        cell.get()
            .and_then(|s| s.get(i))
            .ok_or(LimboError::IntegerOverflow)
    }
}

enum InstallSource<'a> {
    Loaded {
        bytes: &'a [u8; PAGE_SIZE],
        referenced: bool,
    },
    FreshZero {
        needs_zero: bool,
        written_epoch: u32,
    },
}

/// The first frame of run `k`: `2^k - 1` (saturating past the address space).
fn run_start(k: u32) -> usize {
    1usize
        .checked_shl(k)
        .map_or(usize::MAX, |n| n.saturating_sub(1))
}

/// The bytes one frame's state takes, its page buffer apart, with its place in the list of frames
/// holding no page ([`Pool::empty`]): a run of frames takes these, each frame its page's
/// [`page_bytes`] as it first holds one.
fn state_bytes() -> u64 {
    let each = std::mem::size_of::<Frame>().saturating_add(std::mem::size_of::<usize>());
    u64::try_from(each).unwrap_or(u64::MAX)
}

/// The bytes one frame's page buffer takes.
fn page_bytes() -> u64 {
    u64::try_from(PAGE_SIZE).unwrap_or(u64::MAX)
}

/// What a pool holds now, by use (its memory meter).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Held {
    /// The frames made, their state without their pages.
    pub frames: u64,
    /// The page buffers frames hold now.
    pub pages: u64,
}

impl Held {
    /// Both, in bytes.
    pub fn bytes(&self) -> u64 {
        self.frames.saturating_add(self.pages)
    }
}

/// How many frames a pool may make: a fixed count, or as many as a memory source grants it, a run
/// at a time, up to its slots' width (G7 step 2, `AC-NS.2.1`).
#[derive(Clone)]
pub enum Room {
    Frames(usize),
    Shared(Arc<dyn Source>),
}

/// The most frames a pool's slots can name: their frame index is a `u32` less the none mark.
const SLOT_FRAMES: usize = u32::MAX as usize - 1;

/// The pool's counts since it was made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// Pages read in from the files.
    pub misses: u64,
    /// Pages put out of a frame to make room for another.
    pub evictions: u64,
    /// Dirty pages written to the spill file as they were evicted.
    pub spilled: u64,
    /// Reads issued for the pages read in: fewer than `misses` when runs were read ahead.
    pub reads: u64,
    /// Pages read in ahead of being asked for, in a run (query speed step 2).
    pub ahead: u64,
    /// The most pages one read brought in.
    pub longest: u64,
}

/// Read-ahead's switch for the pools a process opens (query speed step 2):
/// `AMPHORA_READ_AHEAD=runs`, read once. Off unless set, until the coordinator's measurements
/// decide; [`Pool::set_read_ahead`] sets one pool's.
fn read_ahead_switch() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("AMPHORA_READ_AHEAD").is_some_and(|v| v == "runs"))
}

/// What a read of a run of pages costs where the pool runs: the least-squares line through each
/// read's time against its pages, `time = fixed + pages * each`: `fixed` what an I/O costs
/// whatever it carries (a system call, the device's latency), `each` what a page more costs (the
/// sequential bandwidth's inverse). Every read in with read-ahead on feeds it, a miss of one page
/// and a run alike, each with the same weight, so it holds what this machine and these files have
/// shown, no rate or window picked.
#[derive(Default)]
struct Fit {
    /// Reads measured, and the sums of their pages, nanoseconds, pages squared and pages times
    /// nanoseconds.
    k: f64,
    n: f64,
    t: f64,
    nn: f64,
    nt: f64,
    /// The most pages one read measured carried.
    largest: u64,
}

impl Fit {
    fn add(&mut self, pages: u64, nanos: f64) {
        let n = pages as f64;
        self.k += 1.0;
        self.n += n;
        self.t += nanos;
        self.nn += n * n;
        self.nt += n * nanos;
        self.largest = self.largest.max(pages);
    }

    /// `(fixed, each)`, once reads of two sizes or more were measured and both come out positive.
    fn line(&self) -> Option<(f64, f64)> {
        let det = self.k * self.nn - self.n * self.n;
        if det.is_nan() || det <= 0.0 {
            return None;
        }
        let each = (self.k * self.nt - self.n * self.t) / det;
        let fixed = (self.t - each * self.n) / self.k;
        if each.is_finite() && fixed.is_finite() && each > 0.0 && fixed > 0.0 {
            Some((fixed, each))
        } else {
            None
        }
    }

    /// The pages a run reads: `ceil(fixed / each)`, the run whose transfer takes as long as the
    /// I/O's fixed cost. There a page costs `fixed / n + each`, twice an endless run's `each`, and
    /// each page more saves less than the page itself costs to read, a page the walk may never
    /// reach (the break-even of Gray and Graefe, "The Five-Minute Rule Ten Years Later", SIGMOD
    /// Record 26(4), 1997, between an access's fixed cost and its transfer). Until the line is
    /// measured (one size read so far, or a slope the noise hides), twice the largest read so far,
    /// so each run measures a size not measured yet: doubling is the search of an unbounded line
    /// whose worst case over the best run is least (Baeza-Yates, Culberson and Rawlins, "Searching
    /// in the plane", Information and Computation 106(2), 1993); a pool bounds it
    /// ([`Pool::read_run`]).
    fn target(&self) -> u64 {
        match self.line() {
            // Both positive and finite, so the quotient is positive: past `u64::MAX` (or
            // infinite), `u64::MAX`, saturating.
            Some((fixed, each)) => {
                let pages = num_traits::ToPrimitive::to_u64(&(fixed / each).ceil());
                pages.unwrap_or(u64::MAX)
            }
            None => self.largest.max(1).saturating_mul(2),
        }
    }
}

/// Cache-line-isolated eviction shard holding a disjoint stripe of frames (`global = (local << shift) | shard`).
#[repr(align(128))]
struct EvictionShard {
    ring: Mutex<EvictionRing>,
    locks: AtomicU64,
}

impl EvictionShard {
    fn new(policy: EvictionPolicy) -> Self {
        Self {
            ring: Mutex::new(EvictionRing::new_growable(policy)),
            locks: AtomicU64::new(0),
        }
    }
}

/// One shard ring's eviction decision ([`Pool::evict_from_shard`]).
enum ShardEviction<'a> {
    /// A clean frame claimed under its exclusive latch (`None` if the claim was lost).
    Clean(Option<Latched<'a>>),
    /// The shard-local index of a dirty frame that must go to the spill file before it is taken.
    Dirty(u32),
    /// Nothing resident, or every frame pinned.
    None,
}

/// Largest power-of-two shard count `<= max_shards` keeping at least `min_shard_bytes` of frames
/// per shard (`no-shared-writes`, `no-picked-constants`).
fn eviction_shard_count(frames: usize, min_shard_bytes: usize, max_shards: usize) -> usize {
    let min_frames_per_shard = min_shard_bytes.checked_div(PAGE_SIZE).unwrap_or(1).max(1);
    let raw = frames
        .checked_div(min_frames_per_shard)
        .unwrap_or(1)
        .clamp(1, max_shards.max(1));
    let shift = usize::BITS
        .saturating_sub(1)
        .saturating_sub(raw.leading_zeros());
    1usize.checked_shl(shift).unwrap_or(1)
}

/// Cache-line-isolated copy-on-update snapshot shard for [`Pool::kept`].
type KeptShard = CachePadded<Mutex<HashMap<u64, Box<[u8]>>>>;

/// Derives eviction shard count from `frames` and hardware topology: shards only when the machine
/// reports a cache size (`l2_bytes` or `l1d_bytes`) or a large-page slab (`> os_page_bytes`) that
/// establishes a minimum per-shard working set; otherwise keeps one global SIEVE ring so tiny
/// pools are never fragmented into 1-frame shards (`no-picked-constants`).
fn eviction_shard_count_for_profile(
    frames: usize,
    profile: Option<MachineProfile>,
    effective_align: usize,
    max_shards: usize,
) -> usize {
    let min_shard_bytes = profile.and_then(|p| {
        if let Some(cache) = p.l2_bytes.or(p.l1d_bytes) {
            Some(cache.get().max(effective_align))
        } else if p.large_page_bytes.is_some() && effective_align > p.os_page_bytes {
            Some(effective_align)
        } else {
            None
        }
    });
    match min_shard_bytes {
        Some(bytes) => eviction_shard_count(frames, bytes, max_shards),
        None => 1,
    }
}

/// The frames, the slots, and the next page number to hand out.
pub struct Pool {
    /// Run `k` holds frames `2^k - 1` to `2^(k+1) - 2` (cut at the capacity), made when its first
    /// frame is first used: frames are used in order ([`Pool::victim`]), so a pool sized from the
    /// machine's memory holds only the frames its pages took, at most twice those (G7 step 2).
    runs: Box<[OnceLock<Box<[Frame]>>]>,
    /// Contiguous slab-aligned [`OptimisticFrame`] segments sized from
    /// [`MachineProfile::slab_align_bytes`], replacing per-page `Box<[u8]>` allocations and
    /// enabling lock-free seqlock reads.
    slab: FrameSlab,
    /// Cache-line-sharded `SIEVE` / `S3-FIFO` eviction rings over resident frames (locked only on
    /// cold miss/evict/reclaim/policy-switch, never on read or write hits; `no-shared-writes`).
    eviction_shards: Box<[EvictionShard]>,
    eviction_shift: u32,
    eviction_mask: usize,
    /// Lock-free mirror of eviction policy (`0 = Sieve`, `1 = S3Fifo`).
    policy_bits: AtomicU8,
    /// The frames the pool may make at most: the room's count, or its slots' width for a shared
    /// room, whose source decides at each run.
    capacity: usize,
    /// The source each run's bytes are taken from (a shared room); None: within `capacity`.
    source: Option<Arc<dyn Source>>,
    /// Frames in runs made: runs are made in order, so frames `0..made`.
    made: CachePadded<AtomicUsize>,
    /// Frames holding a page buffer now.
    buffers: CachePadded<AtomicU64>,
    /// The bytes taken from `source` and not given back yet: given back as page buffers are let
    /// go, and the rest when the pool drops.
    taken: CachePadded<AtomicU64>,
    /// Bitmask of run indices `k` currently being reserved/allocated outside `growing`, paired
    /// with `run_ready` so concurrent misses for the same unmade run wait once instead of each
    /// reserving the run from `source`. Never held across `Source::take`, `Source::give`, or
    /// `reclaim_idle_credits()`.
    growing: parking_lot::Mutex<u64>,
    run_ready: parking_lot::Condvar,
    slots: Slots,
    /// Where evicted pages go and pages not resident come from; None: every page stays resident.
    disk: Option<Arc<dyn Disk>>,
    /// Pages handed out: page numbers `1..=allocated`.
    allocated: CachePadded<AtomicU64>,
    /// Lock-free mirror of `free_pages.len()` padded onto its own cache line so steady-state
    /// `Pool::allocate` avoids both locking and false sharing with `allocated` / `epoch`.
    free_page_count: CachePadded<AtomicUsize>,
    /// The epoch writes fall in now: moved on only by a checkpoint's pause, when no page is
    /// written; isolated onto its own cache line so hot reads never false-share with mutated atomics.
    epoch: CachePadded<AtomicU64>,
    /// The epoch a checkpoint is copying (0: none).
    copying: AtomicU64,
    /// The first epoch whose writes no checkpoint has put in the data file yet: a checkpoint
    /// copies the pages written from it through the epoch it ends, so one refused before its
    /// pages reached the file leaves them to the next ([`Pool::copy_owed`]). Moved on by
    /// [`Pool::settle`].
    settled: AtomicU64,
    /// Highest `allocated` already persisted in a checkpoint or open header: tail rewind of
    /// discarded uncommitted pages never shrinks `allocated` below this floor.
    checkpoint_allocated: AtomicU64,
    /// Reclaimed page numbers from discarded uncommitted provisional trees awaiting reuse.
    free_pages: Mutex<Vec<u64>>,
    /// Uncommitted pages discarded while a checkpoint `copy_owed` pass was active (`copying != 0`),
    /// drained once `copy_owed` clears `copying`.
    deferred_free_pages: Mutex<Vec<u64>>,
    /// The newest epoch in which any page was allocated or written (0: none since open).
    dirty_epoch: CachePadded<AtomicU64>,
    /// The pages' bytes at the pause of the checkpoint copying now, kept by the first write after
    /// it: sharded by page number across hardware-derived cache lines (`no-shared-writes`), taken
    /// by [`Pool::copy_owed`].
    kept: Box<[KeptShard]>,
    kept_mask: usize,
    /// A read-in of page `n` holds stripe `n % len`: two of one page load it once.
    loading: Box<[Mutex<()>]>,
    /// Frames never used yet.
    unused: CachePadded<AtomicUsize>,
    /// Frames used that hold no page buffer: sharded by frame index across hardware-derived cache
    /// lines (`no-shared-writes`), paired with lock-free [`Pool::empty_count`] so steady-state
    /// pool growth skips locking empty shards completely.
    empty: Box<[CachePadded<Mutex<Vec<usize>>>]>,
    empty_mask: usize,
    empty_count: CachePadded<AtomicUsize>,
    /// Times a clean frame may have come to be cold so far: a page read in, or written out by a
    /// checkpoint (moved on before the frame holding it is unlatched), or the window of a frame's
    /// use started again ([`Pool::age_clean`]).
    cleaned: AtomicU64,
    /// One more than [`Pool::cleaned`] as the last sweep for a cold clean frame began that found
    /// no clean frame hot, nor one cold it could latch (0: none yet). While it is one more than
    /// `cleaned`, no clean frame came to be cold since, so a miss grows the pool without sweeping
    /// ([`Pool::reusable`]). Only ever raised, so a sweep that began before a clean frame came to
    /// be cold can't mark the pool past it.
    swept: AtomicU64,
    /// Single-flight guard serializing [`Pool::reusable`] and [`Pool::age_clean`] sweeps so
    /// concurrent allocations do not pile into redundant O(frames) scans on the same cache line.
    reusable_sweeping: AtomicBool,
    /// Amortization credit (CLRS §17.4): dirty frames skipped during [`Pool::age_clean`] grant
    /// an equal number of O(1) skips before the next full clean-frame scan, preventing O(N^2)
    /// sweeps when hot clean inner pages coexist with tens of thousands of dirty frames. Reset
    /// when [`Pool::settle`] cleans checkpointed pages.
    reusable_skip: AtomicUsize,
    /// True once any slab frame has been detached/recycled via `finish_detach`; while false, fresh
    /// `take_unused` frames come straight from OS-zeroed mmap memory and skip 4 KiB `fill_zero`.
    slab_recycled: CachePadded<AtomicBool>,
    hand: AtomicUsize,
    /// The highest version any evicted frame reached: a page read in starts past it, so no copy a
    /// reader kept from an earlier stay of the page matches its frame's version.
    evicted_version: CachePadded<AtomicU64>,
    misses: AtomicU64,
    evictions: CachePadded<AtomicU64>,
    spilled: AtomicU64,
    reads: AtomicU64,
    ahead: AtomicU64,
    longest: AtomicU64,
    /// Pages in the data file when the pool was opened: a page past them never spilled has no
    /// bytes on disk to read ahead.
    opened: u64,
    /// Read-ahead runs on (query speed step 2).
    read_ahead: AtomicBool,
    /// The last page read in (0: none): a miss on the page after it is a sequential walk's.
    last_in: AtomicU64,
    fit: Mutex<Fit>,
    /// Tests' run length, in place of the fit's (0: the fit's).
    #[cfg(test)]
    run_pages: AtomicU64,
    /// Tests' memory refusal of the next page a checkpoint copies.
    #[cfg(test)]
    refuse_copy: AtomicBool,
    /// Frames inspected by [`Pool::cold_victim`] through CLOCK's `hand`.
    #[cfg(test)]
    cold_victim_hand_visits: AtomicUsize,
    /// Frames inspected by [`Pool::cold_victim`]'s fallback `while *looked < n` sweep.
    #[cfg(test)]
    cold_victim_fallback_visits: AtomicUsize,
    /// Tests' event notification right before [`Pool::frame_at`] parks on `run_ready`.
    #[cfg(test)]
    run_wait_notify: Mutex<Option<std::sync::mpsc::Sender<()>>>,
}

/// A frame's index and its exclusive latch.
type Latched<'a> = (usize, RwLockWriteGuard<'a, Option<FrameId>>);

/// What a sweep for a clean frame found ([`Pool::clean_frame`]).
enum Clean<'a> {
    /// A frame holding a clean page whose reference bit is clear, under its exclusive latch.
    Cold(Latched<'a>),
    /// Frames holding clean pages, each used since its bit was last cleared.
    Hot,
    /// No frame holding a clean page but those latched.
    None,
}

/// What a take of a frame holding no page buffer found ([`Pool::take_empty`],
/// [`Pool::take_unused`]).
enum Empty<'a> {
    /// The frame, under its exclusive latch, its page buffer made.
    Taken(Latched<'a>),
    /// No such frame.
    None,
    /// The source's refusal of the frame's page buffer, the frame given back.
    Refused(LimboError),
}

impl Drop for Pool {
    fn drop(&mut self) {
        // Free all frame slices, slab segments, empty list, and checkpoint copies FIRST, then
        // refund the charged bytes to `source`.
        for cell in self.runs.iter_mut() {
            drop(cell.take());
        }
        self.slab.clear();
        for shard in self.empty.iter() {
            drop(std::mem::take(&mut *shard.lock()));
        }
        self.empty_count.store(0, Ordering::Release);
        for shard in self.kept.iter() {
            drop(std::mem::take(&mut *shard.lock()));
        }
        self.free_pages.lock().clear();
        self.free_page_count.store(0, Ordering::Release);
        self.deferred_free_pages.lock().clear();
        if let Some(source) = &self.source {
            let taken = self.taken.swap(0, Ordering::AcqRel);
            if taken > 0 {
                source.give(taken);
            }
        }
    }
}

/// A page read under its frame's shared latch.
pub struct PageRead<'a> {
    _guard: RwLockReadGuard<'a, Option<FrameId>>,
    buf: [u8; PAGE_SIZE],
    version: u64,
}

impl PageRead<'_> {
    /// The page's version while this hold lasts: what a copy taken now is current for.
    pub fn version(&self) -> u64 {
        self.version
    }
}

impl Deref for PageRead<'_> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.buf
    }
}

/// Compact 4-byte non-zero pool frame-index hint (`index + 1`), verified under the frame's
/// exclusive latch against `frame.tag == page` before bypassing page-table/metadata lookups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolFrameHint(std::num::NonZeroU32);

impl PoolFrameHint {
    #[inline]
    pub(crate) fn from_index(index: usize) -> Option<Self> {
        let plus_one = index.checked_add(1)?;
        let raw = u32::try_from(plus_one).ok()?;
        std::num::NonZeroU32::new(raw).map(Self)
    }

    #[inline]
    pub(crate) fn index(self) -> usize {
        usize::try_from(self.0.get().saturating_sub(1)).unwrap_or(0)
    }
}

/// Direct exclusive handle over a resident [`OptimisticFrame`] with zero 4 KiB shadow copy:
/// reads and writes touch only the `AtomicU64` words overlapping the accessed byte ranges,
/// publishing the new even seqlock generation on drop.
pub struct DirectPageWrite<'a> {
    latch: Option<WriteLatch<'a>>,
    frame: &'a Frame,
    slot: &'a Slot,
    dirty_epoch: &'a AtomicU64,
    epoch: u64,
    words_written: usize,
    bytes_written: usize,
    /// Declared last so the exclusive latch drops after `WriteLatch` publishes the new even seq.
    _guard: RwLockWriteGuard<'a, Option<FrameId>>,
}

/// Compact `Copy` error for direct frame read/write loops (zero `Drop` glue in inner loops;
/// converted to [`LimboError`] once at boundary calls).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum DirectErr {
    Released,
    ReadU16(super::seqlock_pool::OutOfFrame),
    ReadU64(super::seqlock_pool::OutOfFrame),
    ReadRange(super::seqlock_pool::OutOfFrame),
    WriteRange(super::seqlock_pool::OutOfFrame),
}

impl DirectErr {
    #[cold]
    #[inline(never)]
    pub(super) fn into_limbo(self) -> LimboError {
        match self {
            Self::Released => {
                LimboError::InternalError("versioned storage: write latch already released".into())
            }
            Self::ReadU16(bad) => LimboError::Corrupt(format!(
                "versioned page: direct u16 read out of frame (at={}, len={})",
                bad.at, bad.len
            )),
            Self::ReadU64(bad) => LimboError::Corrupt(format!(
                "versioned page: direct u64 read out of frame (at={}, len={})",
                bad.at, bad.len
            )),
            Self::ReadRange(bad) => LimboError::Corrupt(format!(
                "versioned page: direct read out of frame (at={}, len={})",
                bad.at, bad.len
            )),
            Self::WriteRange(bad) => LimboError::InvalidArgument(format!(
                "versioned page: direct write out of frame (at={}, len={})",
                bad.at, bad.len
            )),
        }
    }
}

impl<'a> DirectPageWrite<'a> {
    /// Zero-`Drop`-glue `read_u16` for inner B-link search loops.
    #[inline]
    pub(super) fn read_u16_raw(&self, at: usize) -> std::result::Result<u16, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        wl.read_u16_locked(at).map_err(DirectErr::ReadU16)
    }

    /// Zero-`Drop`-glue `read_u64_le` for inner B-link search/inline-writer loops.
    #[inline]
    pub(super) fn read_u64_le_raw(&self, at: usize) -> std::result::Result<u64, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        wl.read_u64_le_locked(at).map_err(DirectErr::ReadU64)
    }

    /// Zero-`Drop`-glue `read_u64_be` for inner B-link search loops.
    #[inline]
    pub(super) fn read_u64_be_raw(&self, at: usize) -> std::result::Result<u64, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        wl.read_u64_be_locked(at).map_err(DirectErr::ReadU64)
    }

    /// Zero-`Drop`-glue `read_at` for inner B-link search/mutation loops.
    #[inline]
    pub(super) fn read_at_raw(
        &self,
        byte_range: std::ops::Range<usize>,
        out: &mut [u8],
    ) -> std::result::Result<usize, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        wl.read_bytes_locked(byte_range, out)
            .map_err(DirectErr::ReadRange)
    }

    /// Zero-`Drop`-glue `write_at` for inner B-link mutation loops.
    #[inline]
    pub(super) fn write_at_raw(
        &mut self,
        offset: usize,
        bytes: &[u8],
    ) -> std::result::Result<usize, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        let words = wl
            .write_byte_range(offset, bytes)
            .map_err(DirectErr::WriteRange)?;
        self.words_written = self.words_written.saturating_add(words);
        self.bytes_written = self.bytes_written.saturating_add(bytes.len());
        Ok(words)
    }

    /// Zero-`Drop`-glue header `(count, content)` store into word 0.
    #[inline]
    pub(super) fn write_header_count_content_raw(
        &mut self,
        count: u16,
        content: u16,
    ) -> std::result::Result<usize, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        let words = wl
            .write_header_count_content(count, content)
            .map_err(DirectErr::WriteRange)?;
        self.words_written = self.words_written.saturating_add(words);
        self.bytes_written = self.bytes_written.saturating_add(4);
        Ok(words)
    }

    /// Zero-`Drop`-glue little-endian `u64` store (1–2 words) for in-place inline-writer stamping.
    #[inline]
    pub(super) fn write_u64_le_raw(
        &mut self,
        offset: usize,
        val: u64,
    ) -> std::result::Result<usize, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        let words = wl
            .write_u64_le(offset, val)
            .map_err(DirectErr::WriteRange)?;
        self.words_written = self.words_written.saturating_add(words);
        self.bytes_written = self.bytes_written.saturating_add(8);
        Ok(words)
    }

    /// Zero-`Drop`-glue in-place right shift of `shift_slots` 2-byte slots plus writing `new_slot`.
    #[inline]
    pub(super) fn shift_u16_slots_right_raw(
        &mut self,
        slot_pos: usize,
        shift_slots: usize,
        new_slot: u16,
    ) -> std::result::Result<usize, DirectErr> {
        let wl = self.latch.as_ref().ok_or(DirectErr::Released)?;
        let words = wl
            .shift_u16_slots_right(slot_pos, shift_slots, new_slot)
            .map_err(DirectErr::WriteRange)?;
        self.words_written = self.words_written.saturating_add(words);
        self.bytes_written = self
            .bytes_written
            .saturating_add(shift_slots.saturating_add(1).saturating_mul(2));
        Ok(words)
    }

    /// Reads a little-endian `u16` at `at` directly from the exclusively latched frame.
    #[inline]
    pub fn read_u16(&self, at: usize) -> Result<u16> {
        self.read_u16_raw(at).map_err(DirectErr::into_limbo)
    }

    /// Reads a big-endian `u64` at `at` directly from the exclusively latched frame.
    #[inline]
    pub fn read_u64_be(&self, at: usize) -> Result<u64> {
        self.read_u64_be_raw(at).map_err(DirectErr::into_limbo)
    }

    /// Reads bytes in `byte_range` directly from the exclusively latched [`OptimisticFrame`]
    /// into the prefix of `out`, loading only the overlapping `AtomicU64` words.
    pub fn read_at(&self, byte_range: std::ops::Range<usize>, out: &mut [u8]) -> Result<usize> {
        self.read_at_raw(byte_range, out)
            .map_err(DirectErr::into_limbo)
    }

    /// Writes `bytes` at `offset` directly into the exclusively latched [`OptimisticFrame`],
    /// touching only the `AtomicU64` words overlapping `[offset .. offset + bytes.len())`.
    /// Returns the number of `AtomicU64` words stored.
    pub fn write_at(&mut self, offset: usize, bytes: &[u8]) -> Result<usize> {
        self.write_at_raw(offset, bytes)
            .map_err(DirectErr::into_limbo)
    }

    /// Total `AtomicU64` words written through this handle so far.
    #[inline]
    #[must_use]
    pub fn words_written(&self) -> usize {
        self.words_written
    }

    /// Total dirty bytes written through this handle so far.
    #[inline]
    #[must_use]
    pub fn bytes_written(&self) -> usize {
        self.bytes_written
    }

    /// Materializes the full 4 KiB page into a [`PageWrite`] shadow buffer without releasing the
    /// exclusive latch (used when a structural B-link mutation needs `&mut [u8]` slice access).
    pub fn materialize(self) -> PageWrite<'a> {
        let mut buf = [0u8; PAGE_SIZE];
        if let Some(wl) = self.latch.as_ref() {
            wl.read_full_locked(&mut buf);
        }
        PageWrite {
            buf,
            dirty_start: PAGE_SIZE,
            dirty_end: 0,
            inner: self,
        }
    }
}

impl Drop for DirectPageWrite<'_> {
    fn drop(&mut self) {
        if let Some(wl) = self.latch.take() {
            if self.bytes_written > 0 {
                if !self.frame.dirty.load(Ordering::Relaxed) {
                    self.frame.dirty.store(true, Ordering::Release);
                }
                let target = low(self.epoch);
                if self.slot.written.load(Ordering::Relaxed) != target {
                    self.slot.written.store(target, Ordering::Release);
                }
                record_dirty_epoch(self.dirty_epoch, self.epoch);
            }
            drop(wl);
        }
    }
}

/// A page written under its frame's exclusive latch; its version moves on as it ends, and it is
/// written in the epoch it began in, for the checkpoint that ends that epoch to copy.
///
/// Tracks the minimal modified byte span `[dirty_start..dirty_end)` so mutations through
/// [`Self::write_range`] / [`Self::write_at`] flush only the dirty bytes to the underlying
/// [`OptimisticFrame`], while [`DerefMut`] marks the full page dirty for whole-slice callers.
pub struct PageWrite<'a> {
    buf: [u8; PAGE_SIZE],
    dirty_start: usize,
    dirty_end: usize,
    inner: DirectPageWrite<'a>,
}

impl PageWrite<'_> {
    /// Writes `bytes` at `offset` in the page buffer and expands the dirty span to cover
    /// `[offset .. offset + bytes.len())` so drop/finish writes only the modified words.
    pub fn write_range(&mut self, offset: usize, bytes: &[u8]) -> Result<()> {
        let end = offset
            .checked_add(bytes.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let dst = self.buf.get_mut(offset..end).ok_or_else(|| {
            LimboError::InvalidArgument(format!(
                "versioned page: write_range out of bounds (offset={offset}, len={})",
                bytes.len()
            ))
        })?;
        if bytes.is_empty() {
            return Ok(());
        }
        dst.copy_from_slice(bytes);
        self.dirty_start = self.dirty_start.min(offset);
        self.dirty_end = self.dirty_end.max(end);
        Ok(())
    }

    /// Alias for [`Self::write_range`]: writes `bytes` at `offset` and tracks the dirty span.
    pub fn write_at(&mut self, offset: usize, bytes: &[u8]) -> Result<()> {
        self.write_range(offset, bytes)
    }

    /// Current minimal dirty byte span `[min_off..max_off)`, or `None` if clean.
    #[inline]
    #[must_use]
    pub fn dirty_range(&self) -> Option<std::ops::Range<usize>> {
        if self.dirty_start < self.dirty_end {
            Some(self.dirty_start..self.dirty_end)
        } else {
            None
        }
    }

    /// Flushes strictly the tracked dirty span to the [`OptimisticFrame`], returning the exact
    /// dirty byte count flushed (0 when clean).
    fn flush_dirty(&mut self) -> usize {
        if self.dirty_start >= self.dirty_end {
            return 0;
        }
        let start = self.dirty_start;
        let end = self.dirty_end;
        self.dirty_start = PAGE_SIZE;
        self.dirty_end = 0;
        if let Some(slice) = self.buf.get(start..end) {
            if self.inner.write_at(start, slice).is_ok() {
                return slice.len();
            }
        }
        0
    }

    /// Flushes strictly the dirty span to the [`OptimisticFrame`], releases the exclusive latch,
    /// and returns `(bytes_flushed, words_written)`.
    pub fn finish(mut self) -> (usize, usize) {
        let bytes = self.flush_dirty();
        let words = self.inner.words_written();
        drop(self);
        (bytes, words)
    }
}

impl Deref for PageWrite<'_> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.buf
    }
}

impl DerefMut for PageWrite<'_> {
    fn deref_mut(&mut self) -> &mut [u8] {
        self.dirty_start = 0;
        self.dirty_end = PAGE_SIZE;
        &mut self.buf
    }
}

impl Drop for PageWrite<'_> {
    fn drop(&mut self) {
        let _ = self.flush_dirty();
    }
}

#[inline]
fn record_dirty_epoch(dirty_epoch: &AtomicU64, epoch: u64) {
    if dirty_epoch.load(Ordering::Relaxed) < epoch {
        dirty_epoch.fetch_max(epoch, Ordering::AcqRel);
    }
}

fn encode_policy(policy: EvictionPolicy) -> u8 {
    match policy {
        EvictionPolicy::Sieve => 0,
        EvictionPolicy::S3Fifo => 1,
    }
}

fn decode_policy(raw: u8) -> EvictionPolicy {
    match raw {
        1 => EvictionPolicy::S3Fifo,
        _ => EvictionPolicy::Sieve,
    }
}

/// [`FrameMetaView`] adapter connecting [`Pool`]'s frames and slab-backed [`OptimisticFrame`]s
/// to [`EvictionRing`], acquiring only non-blocking `try_write` latches under `Pool::eviction`.
struct PoolFrameView<'a> {
    pool: &'a Pool,
    frame_count: usize,
    shard_idx: usize,
    shard_shift: u32,
    claimed: Option<Latched<'a>>,
}

impl<'a> PoolFrameView<'a> {
    fn new(pool: &'a Pool, frame_count: usize, shard_idx: usize) -> Self {
        Self {
            pool,
            frame_count,
            shard_idx,
            shard_shift: pool.eviction_shift,
            claimed: None,
        }
    }

    #[inline]
    fn global_idx(&self, local: u32) -> Option<usize> {
        usize::try_from(local)
            .ok()?
            .checked_shl(self.shard_shift)?
            .checked_add(self.shard_idx)
    }

    fn frame(&self, frame: u32) -> Option<&'a Frame> {
        let i = self.global_idx(frame)?;
        self.pool.frame_loaded(i)
    }

    fn opt(&self, frame: u32) -> Option<&'a OptimisticFrame> {
        let fr = self.frame(frame)?;
        let fid = fr.slab_id()?;
        self.pool.slab.get(fid)
    }
}

impl FrameMetaView for PoolFrameView<'_> {
    fn frame_count(&self) -> usize {
        self.frame_count
    }

    fn reset_on_admit(&mut self, frame: u32) -> Result<()> {
        if let Some(opt) = self.opt(frame) {
            opt.reset_eviction();
        }
        Ok(())
    }

    fn carry_to_sieve(&mut self, frame: u32) -> Result<()> {
        if let Some(opt) = self.opt(frame) {
            opt.carry_to_sieve();
        }
        Ok(())
    }

    fn carry_to_s3fifo(&mut self, frame: u32) -> Result<()> {
        if let Some(opt) = self.opt(frame) {
            opt.carry_to_s3fifo();
        }
        Ok(())
    }

    fn is_pinned(&mut self, frame: u32) -> Result<bool> {
        self.claimed = None;
        let Some(i) = self.global_idx(frame) else {
            return Ok(true);
        };
        let Some(fr) = self.pool.frame_loaded(i) else {
            return Ok(true);
        };
        if fr.tag.load(Ordering::Acquire) == 0 {
            return Ok(true);
        }
        let Some(g) = fr.page.try_write() else {
            return Ok(true);
        };
        if g.is_none() || fr.tag.load(Ordering::Acquire) == 0 {
            return Ok(true);
        }
        self.claimed = Some((i, g));
        Ok(false)
    }

    fn visited(&self, frame: u32) -> Result<bool> {
        Ok(self.opt(frame).is_some_and(OptimisticFrame::is_referenced))
    }

    fn clear_visited(&mut self, frame: u32) -> Result<()> {
        if let Some(opt) = self.opt(frame) {
            opt.clear_referenced();
        }
        self.claimed = None;
        Ok(())
    }

    fn freq(&self, frame: u32) -> Result<u8> {
        Ok(self.opt(frame).map_or(0, OptimisticFrame::freq))
    }

    fn set_freq(&mut self, frame: u32, freq: u8) -> Result<()> {
        if let Some(opt) = self.opt(frame) {
            opt.set_freq(freq);
        }
        self.claimed = None;
        Ok(())
    }

    fn try_claim(&mut self, frame: u32) -> Result<bool> {
        let Some(i) = self.global_idx(frame) else {
            return Ok(false);
        };
        if self.claimed.as_ref().is_some_and(|(idx, _)| *idx == i) {
            return Ok(true);
        }
        self.claimed = None;
        let Some(fr) = self.pool.frame_loaded(i) else {
            return Ok(false);
        };
        let Some(g) = fr.page.try_write() else {
            return Ok(false);
        };
        if g.is_none() || fr.tag.load(Ordering::Acquire) == 0 {
            return Ok(false);
        }
        self.claimed = Some((i, g));
        Ok(true)
    }

    fn release_claim(&mut self, _frame: u32) -> Result<()> {
        self.claimed = None;
        Ok(())
    }

    fn is_dirty(&self, frame: u32) -> Result<bool> {
        Ok(self
            .frame(frame)
            .is_some_and(|fr| fr.dirty.load(Ordering::Acquire)))
    }
}

/// The low 32 bits.
fn low(v: u64) -> u32 {
    u32::try_from(v & u64::from(u32::MAX)).unwrap_or(0)
}

fn page_offset(page: u64) -> Result<u64> {
    let size = u64::try_from(PAGE_SIZE).map_err(|_| LimboError::IntegerOverflow)?;
    page.checked_mul(size).ok_or(LimboError::IntegerOverflow)
}

fn checksum(bytes: &[u8]) -> u32 {
    low(twox_hash::XxHash3_64::oneshot(bytes))
}

impl Pool {
    /// A pool of `frames` pages with no disk: every page stays resident, and a page past the
    /// frames is refused (`DatabaseFull`).
    pub fn new(frames: usize) -> Self {
        Self::make(Room::Frames(frames), None)
    }

    /// A pool with no disk whose frames are taken from `source` as pages need them.
    pub fn shared(source: Arc<dyn Source>) -> Self {
        Self::make(Room::Shared(source), None)
    }

    /// A pool of `frames` frames over `disk`'s data file, whose first `allocated` pages are the
    /// database's: read in as they are asked for, each checked once against the checksum taken
    /// here, and evicted by CLOCK when the frames are full. The spill file starts empty.
    pub fn backed(frames: usize, disk: Arc<dyn Disk>, allocated: u64) -> Result<Self> {
        Self::backed_in(Room::Frames(frames), disk, allocated)
    }

    /// [`Pool::backed`], its frames within `room`.
    pub fn backed_in(room: Room, disk: Arc<dyn Disk>, allocated: u64) -> Result<Self> {
        if let Room::Frames(frames) = room {
            if frames == 0 || frames > SLOT_FRAMES {
                return Err(LimboError::InvalidArgument(format!(
                    "versioned storage: a pool of {frames} frames (1 to 2^32 - 2, its slots' width)"
                )));
            }
        }
        disk.truncate(File::Spill, 0)?;
        let mut pool = Self::make(room, Some(disk.clone()));
        pool.opened = allocated;
        let mut buf = vec![0u8; PAGE_SIZE];
        for page in 1..=allocated {
            if disk.read_at(File::Data, page_offset(page)?, &mut buf)? != PAGE_SIZE {
                return Err(LimboError::Corrupt(
                    "versioned storage: a page past the data file's end".into(),
                ));
            }
            pool.slots
                .make(page)?
                .sum
                .store(checksum(&buf), Ordering::Relaxed);
        }
        pool.allocated.store(allocated, Ordering::Release);
        pool.checkpoint_allocated
            .store(allocated, Ordering::Release);
        Ok(pool)
    }

    fn make(room: Room, disk: Option<Arc<dyn Disk>>) -> Self {
        let (frames, source) = match room {
            Room::Frames(n) => (n, None),
            Room::Shared(source) => (SLOT_FRAMES, Some(source)),
        };
        // Runs until one starts at or past the capacity: `usize::BITS` of them cover any.
        let runs = (0..usize::BITS)
            .take_while(|&k| run_start(k) < frames)
            .map(|_| OnceLock::new())
            .collect();
        // A machine whose profile can't be read aligns slabs to the page: the alignment every
        // frame needs whatever the machine, so the pool still works, without its huge-page slabs.
        let profile = MachineProfile::current().ok();
        let slab_align = profile.map_or(PAGE_SIZE, |profile| profile.slab_align_bytes());
        let (effective_align, shard_frames) = match &source {
            Some(src) => match src.room() {
                Ok(room_bytes) => {
                    let room_usize = usize::try_from(room_bytes).unwrap_or(usize::MAX);
                    let align = slab_align.min(room_usize).max(PAGE_SIZE);
                    let frame_bytes = state_bytes().saturating_add(page_bytes()).max(1);
                    let approx_frames =
                        usize::try_from(room_bytes.checked_div(frame_bytes).unwrap_or(1))
                            .unwrap_or(usize::MAX)
                            .clamp(1, frames);
                    (align, approx_frames)
                }
                Err(_) => (slab_align, 1),
            },
            None => (slab_align, frames),
        };
        let slab_cap = u32::try_from(frames).unwrap_or(u32::MAX);
        let stripes = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .next_power_of_two();
        // A thread evicts from its own shard first ([`Pool::evict_ring`]), so a shard must hold a
        // working set worth sweeping: at least the reported L2 (else L1d) cache size (or a
        // large-page slab when cache sizes are absent), and never less than `effective_align`.
        // Pools under two such shards, or on machines reporting neither cache sizes nor large
        // pages, keep one global ring.
        let shard_count =
            eviction_shard_count_for_profile(shard_frames, profile, effective_align, stripes);
        let pool_shards = contention_shard_count();
        let eviction_shards: Box<[EvictionShard]> = (0..shard_count)
            .map(|_| EvictionShard::new(EvictionPolicy::Sieve))
            .collect();
        let eviction_shift = shard_count.trailing_zeros();
        let eviction_mask = shard_count.saturating_sub(1);
        let kept: Box<[KeptShard]> = (0..pool_shards)
            .map(|_| CachePadded(Mutex::new(HashMap::new())))
            .collect();
        let kept_mask = pool_shards.saturating_sub(1);
        let empty: Box<[CachePadded<Mutex<Vec<usize>>>]> = (0..pool_shards)
            .map(|_| CachePadded(Mutex::new(Vec::new())))
            .collect();
        let empty_mask = pool_shards.saturating_sub(1);
        Self {
            runs,
            slab: FrameSlab::new(effective_align, slab_cap),
            eviction_shards,
            eviction_shift,
            eviction_mask,
            policy_bits: AtomicU8::new(encode_policy(EvictionPolicy::Sieve)),
            capacity: frames,
            source,
            made: CachePadded(AtomicUsize::new(0)),
            buffers: CachePadded(AtomicU64::new(0)),
            taken: CachePadded(AtomicU64::new(0)),
            growing: parking_lot::Mutex::new(0),
            run_ready: parking_lot::Condvar::new(),
            slots: Slots::new(),
            disk,
            allocated: CachePadded(AtomicU64::new(0)),
            free_page_count: CachePadded(AtomicUsize::new(0)),
            epoch: CachePadded(AtomicU64::new(1)),
            copying: AtomicU64::new(0),
            settled: AtomicU64::new(1),
            checkpoint_allocated: AtomicU64::new(0),
            free_pages: Mutex::new(Vec::new()),
            deferred_free_pages: Mutex::new(Vec::new()),
            dirty_epoch: CachePadded(AtomicU64::new(0)),
            kept,
            kept_mask,
            loading: (0..stripes).map(|_| Mutex::new(())).collect(),
            unused: CachePadded(AtomicUsize::new(0)),
            empty,
            empty_mask,
            empty_count: CachePadded(AtomicUsize::new(0)),
            cleaned: AtomicU64::new(0),
            swept: AtomicU64::new(0),
            reusable_sweeping: AtomicBool::new(false),
            reusable_skip: AtomicUsize::new(0),
            slab_recycled: CachePadded(AtomicBool::new(false)),
            hand: AtomicUsize::new(0),
            evicted_version: CachePadded(AtomicU64::new(0)),
            misses: AtomicU64::new(0),
            evictions: CachePadded(AtomicU64::new(0)),
            spilled: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            ahead: AtomicU64::new(0),
            longest: AtomicU64::new(0),
            opened: 0,
            read_ahead: AtomicBool::new(read_ahead_switch()),
            last_in: AtomicU64::new(0),
            fit: Mutex::new(Fit::default()),
            #[cfg(test)]
            run_pages: AtomicU64::new(0),
            #[cfg(test)]
            refuse_copy: AtomicBool::new(false),
            #[cfg(test)]
            cold_victim_hand_visits: AtomicUsize::new(0),
            #[cfg(test)]
            cold_victim_fallback_visits: AtomicUsize::new(0),
            #[cfg(test)]
            run_wait_notify: Mutex::new(None),
        }
    }

    /// The pages the pool holds resident at most: for a shared room, as many as its source grants.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The memory source its frames come from, if shared.
    pub fn source(&self) -> Option<Arc<dyn Source>> {
        self.source.clone()
    }

    /// The frames made so far.
    pub fn frames_made(&self) -> usize {
        self.made.load(Ordering::Acquire)
    }

    /// What it holds now: its frames' state and the page buffers they hold.
    pub fn held(&self) -> Held {
        let frames = u64::try_from(self.frames_made()).unwrap_or(u64::MAX);
        Held {
            frames: frames.saturating_mul(state_bytes()),
            pages: self
                .buffers
                .load(Ordering::Acquire)
                .saturating_mul(page_bytes()),
        }
    }

    /// The pages handed out.
    pub fn allocated(&self) -> u64 {
        self.allocated.load(Ordering::Acquire)
    }

    /// Its counts so far.
    pub fn counts(&self) -> Counts {
        Counts {
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            spilled: self.spilled.load(Ordering::Relaxed),
            reads: self.reads.load(Ordering::Relaxed),
            ahead: self.ahead.load(Ordering::Relaxed),
            longest: self.longest.load(Ordering::Relaxed),
        }
    }

    /// Turns this pool's read-ahead runs on or off ([`read_ahead_switch`] gives where it starts).
    pub fn set_read_ahead(&self, on: bool) {
        self.read_ahead.store(on, Ordering::Relaxed);
    }

    /// Current eviction policy (`Sieve` or `S3Fifo`).
    #[must_use]
    pub fn eviction_policy(&self) -> EvictionPolicy {
        decode_policy(self.policy_bits.load(Ordering::Acquire))
    }

    #[inline]
    fn eviction_shard_of(&self, frame_idx: usize) -> Result<(usize, &EvictionShard, u32)> {
        let shard_idx = frame_idx & self.eviction_mask;
        let local = u32::try_from(frame_idx >> self.eviction_shift)
            .map_err(|_| LimboError::IntegerOverflow)?;
        let shard = self.eviction_shards.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing eviction shard".into())
        })?;
        Ok((shard_idx, shard, local))
    }

    /// Switches eviction policy in place (`Sieve <-> S3Fifo`), keeping all resident frames.
    pub fn set_eviction_policy(&self, policy: EvictionPolicy) -> Result<()> {
        for (shard_idx, shard) in self.eviction_shards.iter().enumerate() {
            let mut ring = shard.ring.lock();
            let mut view = PoolFrameView::new(self, ring.frame_count(), shard_idx);
            ring.switch_policy_with(&mut view, policy)?;
        }
        self.policy_bits
            .store(encode_policy(policy), Ordering::Release);
        Ok(())
    }

    /// Eviction scan statistics summed across all eviction ring shards.
    #[must_use]
    pub fn eviction_stats(&self) -> EvictStats {
        let mut total = EvictStats::default();
        for shard in &self.eviction_shards {
            let s = shard.ring.lock().stats();
            total.scans = total.scans.saturating_add(s.scans);
            total.steps = total.steps.saturating_add(s.steps);
            total.evictions = total.evictions.saturating_add(s.evictions);
            total.dirty_kicks = total.dirty_kicks.saturating_add(s.dirty_kicks);
            total.busy = total.busy.saturating_add(s.busy);
            total.max_scan_steps = total.max_scan_steps.max(s.max_scan_steps);
        }
        total
    }

    /// Total cold-path `Pool::eviction_shards` mutex acquisitions (hot read/write hits acquire zero).
    #[must_use]
    pub fn eviction_lock_acquisitions(&self) -> u64 {
        self.eviction_shards.iter().fold(0u64, |acc, s| {
            acc.saturating_add(s.locks.load(Ordering::Acquire))
        })
    }

    /// A new page's number, its frame zeroed. Without a disk, `DatabaseFull` once every frame
    /// holds a page; each failed exchange means another caller took a page, so the loop ends
    /// within the capacity.
    pub fn allocate(&self) -> Result<u64> {
        // Advisory Relaxed zero check avoids an Acquire barrier on every steady-state allocation;
        // the `free_pages` mutex on the non-zero path supplies full Acquire/Release synchronization.
        if self.free_page_count.load(Ordering::Relaxed) != 0 {
            let popped = {
                let mut free = self.free_pages.lock();
                let page = free.pop();
                self.free_page_count.store(free.len(), Ordering::Release);
                page
            };
            if let Some(page) = popped {
                let slot = match self.slots.make(page) {
                    Ok(slot) => slot,
                    Err(err) => {
                        let mut free = self.free_pages.lock();
                        free.push(page);
                        self.free_page_count.store(free.len(), Ordering::Release);
                        return Err(err);
                    }
                };
                if let Err(err) = self.bring(page, slot, true) {
                    let mut free = self.free_pages.lock();
                    free.push(page);
                    self.free_page_count.store(free.len(), Ordering::Release);
                    return Err(err);
                }
                return Ok(page);
            }
        }
        let page = if self.disk.is_some() {
            self.allocated
                .fetch_add(1, Ordering::AcqRel)
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?
        } else {
            let capacity = u64::try_from(self.capacity).map_err(|_| LimboError::IntegerOverflow)?;
            let mut n = self.allocated.load(Ordering::Acquire);
            loop {
                if n >= capacity {
                    return Err(LimboError::DatabaseFull);
                }
                let next = n.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                match self
                    .allocated
                    .compare_exchange(n, next, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => break next,
                    Err(now) => n = now,
                }
            }
        };
        let slot = match self.slots.make(page) {
            Ok(slot) => slot,
            Err(err) => {
                self.discard_uncommitted_pages(&[page]);
                return Err(err);
            }
        };
        if let Err(err) = self.bring(page, slot, true) {
            self.discard_uncommitted_pages(&[page]);
            return Err(err);
        }
        Ok(page)
    }

    fn slot(&self, page: u64) -> Result<&Slot> {
        if page == 0 || page > self.allocated() {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: page {page} was never handed out"
            )));
        }
        self.slots.get(page).ok_or_else(|| {
            LimboError::Corrupt(format!("versioned storage: page {page} has no slot"))
        })
    }

    #[inline]
    fn frame(&self, i: usize) -> Result<&Frame> {
        if let Some(fr) = self.frame_loaded(i) {
            return Ok(fr);
        }
        self.frame_slow(i)
    }

    #[cold]
    #[inline(never)]
    fn frame_slow(&self, i: usize) -> Result<&Frame> {
        self.frame_at(i)?.ok_or_else(|| {
            LimboError::InternalError(format!(
                "versioned storage: frame {i} past the pool's {}",
                self.capacity
            ))
        })
    }

    /// Reserves `bytes` from `self.source` strictly outside `self.growing`, `self.empty`, and all
    /// frame latches, reclaiming idle version-budget credit once on capacity refusal when the
    /// source itself does not already sweep on refusal.
    fn take_from_source(&self, what: &'static str, bytes: u64) -> Result<bool> {
        let Some(source) = &self.source else {
            return Ok(false);
        };
        match source.take(what, bytes) {
            Ok(()) => Ok(true),
            Err(LimboError::MemoryBudget(err)) => {
                if !source.reclaims_on_refusal() {
                    super::memory::reclaim_idle_credits();
                    match source.take(what, bytes) {
                        Ok(()) => return Ok(true),
                        Err(LimboError::MemoryBudget(_)) => {}
                        Err(other) => return Err(other),
                    }
                }
                if super::memory::reclaim_pressure_for(source.as_ref()) > 0 {
                    source.take(what, bytes).map(|()| true)
                } else {
                    Err(LimboError::MemoryBudget(err))
                }
            }
            Err(err) => Err(err),
        }
    }

    fn give_to_source(&self, bytes: u64) {
        if let Some(source) = &self.source {
            source.give(bytes);
        }
    }

    /// Frame `i`, its run made if it wasn't; None past the capacity. The source's refusal of the
    /// run's bytes (`MemoryBudget`), or the allocator's of the room to list its frames
    /// (`OutOfMemory`), is returned, the run unmade.
    fn frame_at(&self, i: usize) -> Result<Option<&Frame>> {
        struct RunFlight<'a> {
            growing: &'a parking_lot::Mutex<u64>,
            run_ready: &'a parking_lot::Condvar,
            bit: u64,
            active: bool,
        }

        impl RunFlight<'_> {
            fn clear_locked(&mut self, in_flight: &mut u64) {
                if self.active {
                    *in_flight &= !self.bit;
                    self.active = false;
                    self.run_ready.notify_all();
                }
            }
        }

        impl Drop for RunFlight<'_> {
            fn drop(&mut self) {
                if self.active {
                    let mut in_flight = self.growing.lock();
                    self.clear_locked(&mut in_flight);
                }
            }
        }

        if i >= self.capacity {
            return Ok(None);
        }
        let k = i
            .checked_add(1)
            .and_then(usize::checked_ilog2)
            .ok_or(LimboError::IntegerOverflow)?;
        let start = run_start(k);
        let at = i.checked_sub(start).ok_or(LimboError::IntegerOverflow)?;
        let Some(cell) = usize::try_from(k).ok().and_then(|k| self.runs.get(k)) else {
            return Ok(None);
        };
        if let Some(run) = cell.get() {
            return Ok(run.get(at));
        }
        let bit = 1u64.checked_shl(k).ok_or(LimboError::IntegerOverflow)?;
        let mut flight = loop {
            let mut in_flight = self.growing.lock();
            if let Some(run) = cell.get() {
                return Ok(run.get(at));
            }
            if (*in_flight & bit) == 0 {
                *in_flight |= bit;
                break RunFlight {
                    growing: &self.growing,
                    run_ready: &self.run_ready,
                    bit,
                    active: true,
                };
            }
            #[cfg(test)]
            if let Some(tx) = self.run_wait_notify.lock().as_ref() {
                let _ = tx.send(());
            }
            self.run_ready.wait(&mut in_flight);
        };

        let end = run_start(k.saturating_add(1)).min(self.capacity);
        let count = end.checked_sub(start).ok_or(LimboError::IntegerOverflow)?;
        let bytes = state_bytes()
            .saturating_mul(u64::try_from(count).map_err(|_| LimboError::IntegerOverflow)?);
        let reserved = self.take_from_source("a page pool's run of frames", bytes)?;
        let mut run = Vec::new();
        if run.try_reserve_exact(count).is_err() {
            drop(run);
            if reserved {
                self.give_to_source(bytes);
            }
            return Err(LimboError::OutOfMemory);
        }
        run.extend((start..end).map(|_| Frame {
            page: RwLock::new(None),
            slab_id: AtomicU32::new(0),
            tag: AtomicU64::new(0),
            referenced: AtomicBool::new(false),
            dirty: AtomicBool::new(false),
        }));
        let boxed = run.into_boxed_slice();
        let publish_err = {
            let mut in_flight = self.growing.lock();
            if cell.get().is_some() {
                flight.clear_locked(&mut in_flight);
                None
            } else {
                let empty_ok = {
                    let per_shard = end.div_ceil(self.empty.len().max(1));
                    let mut ok = true;
                    for shard in self.empty.iter() {
                        let mut empty = shard.lock();
                        let more = per_shard.saturating_sub(empty.len());
                        if empty.try_reserve_exact(more).is_err() {
                            ok = false;
                            break;
                        }
                    }
                    ok
                };
                if empty_ok {
                    if reserved {
                        self.taken.fetch_add(bytes, Ordering::AcqRel);
                    }
                    let _ = cell.set(boxed);
                    self.made.fetch_max(end, Ordering::AcqRel);
                    flight.clear_locked(&mut in_flight);
                    return Ok(cell.get().and_then(|run| run.get(at)));
                }
                Some(LimboError::OutOfMemory)
            }
        };
        drop(boxed);
        if reserved {
            self.give_to_source(bytes);
        }
        if let Some(err) = publish_err {
            return Err(err);
        }
        Ok(cell.get().and_then(|run| run.get(at)))
    }

    /// Lock-free lookup of frame `i` if its run has already been created.
    #[inline]
    fn frame_loaded(&self, i: usize) -> Option<&Frame> {
        if i >= self.capacity {
            return None;
        }
        let k = i.checked_add(1).and_then(usize::checked_ilog2)?;
        let start = run_start(k);
        let at = i.checked_sub(start)?;
        let cell = usize::try_from(k).ok().and_then(|k| self.runs.get(k))?;
        cell.get()?.get(at)
    }

    #[inline]
    fn slab_frame(&self, fid: FrameId) -> Result<&OptimisticFrame> {
        match self.slab.get(fid) {
            Some(opt) => Ok(opt),
            None => Err(Self::missing_slab_frame(fid)),
        }
    }

    #[cold]
    #[inline(never)]
    fn missing_slab_frame(fid: FrameId) -> LimboError {
        LimboError::InternalError(format!(
            "versioned storage: slab frame {} missing",
            fid.index()
        ))
    }

    /// The refusal of a page that left its frame as often as there are frames while it was asked
    /// for, or of a frame when every one is latched.
    fn refused(&self, what: &'static str) -> LimboError {
        let all = self.held().pages;
        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
            what,
            asked: page_bytes(),
            held: all,
            limit: all,
        }))
    }

    /// Charges and acquires a slab-backed [`OptimisticFrame`] strictly outside `self.growing`,
    /// `self.empty`, and all frame latches.
    fn alloc_page_buf(&self) -> Result<(FrameId, bool)> {
        let reserved = self.take_from_source("a page pool's page", page_bytes())?;
        match self.slab.acquire() {
            Ok(Some(fid)) => Ok((fid, reserved)),
            Ok(None) => {
                if reserved {
                    self.give_to_source(page_bytes());
                }
                Err(self.refused("a page pool's slab frame"))
            }
            Err(err) => {
                if reserved {
                    self.give_to_source(page_bytes());
                }
                Err(err)
            }
        }
    }

    /// Installs `fid` into `fr` under its exclusive latch; returns `Some(fid)` only if the frame
    /// already held a slab frame so the caller releases and refunds it outside the latch.
    fn install_page_buf(
        &self,
        fr: &Frame,
        page: &mut Option<FrameId>,
        fid: FrameId,
        reserved: bool,
    ) -> Option<FrameId> {
        if page.is_some() {
            return Some(fid);
        }
        *page = Some(fid);
        let raw = fid.index().saturating_add(1);
        fr.slab_id.store(raw, Ordering::Release);
        if reserved {
            self.taken.fetch_add(page_bytes(), Ordering::AcqRel);
        }
        self.buffers.fetch_add(1, Ordering::AcqRel);
        None
    }

    /// Installs `fid` into `fr` under its exclusive latch. If `fr` already held a slab frame,
    /// drops the latch, returns `fid` to the slab, and refunds its charge strictly outside the
    /// latch before re-latching `fr`; returns `None` if `reclaim` emptied `fr` in between or if
    /// `fr` now holds a loaded page (`fr.tag != 0`).
    fn install_or_refund<'a>(
        &self,
        fr: &'a Frame,
        fid: FrameId,
        reserved: bool,
    ) -> Option<RwLockWriteGuard<'a, Option<FrameId>>> {
        let mut g = fr.page.write();
        let Some(unused) = self.install_page_buf(fr, &mut g, fid, reserved) else {
            return Some(g);
        };
        drop(g);
        self.slab.release(unused);
        if reserved {
            self.give_to_source(page_bytes());
        }
        let g = fr.page.write();
        if g.is_some() && fr.tag.load(Ordering::Acquire) == 0 {
            Some(g)
        } else {
            None
        }
    }

    /// Detaches the slab frame of a frame holding no page under its exclusive latch; returns the
    /// detached `FrameId` so the caller releases it and refunds `source` outside the latch.
    fn detach_page(&self, fr: &Frame, page: &mut Option<FrameId>) -> Option<FrameId> {
        let fid = page.take()?;
        fr.slab_id.store(0, Ordering::Release);
        if let Some(opt) = self.slab.get(fid) {
            if let Some(wl) = opt.try_write_lock() {
                wl.retag_page(None);
            }
        }
        let _ = self
            .buffers
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        Some(fid)
    }

    /// Returns a detached slab frame to user-space recycling and refunds its charge to `source`.
    fn finish_detach(&self, fid: FrameId) {
        self.slab_recycled.store(true, Ordering::Release);
        self.slab.release(fid);
        if let Some(source) = &self.source {
            let _ = self
                .taken
                .try_update(Ordering::AcqRel, Ordering::Acquire, |t| {
                    Some(t.saturating_sub(page_bytes()))
                });
            source.give(page_bytes());
        }
    }

    #[inline]
    fn push_empty(&self, idx: usize) {
        if let Some(shard) = self
            .empty
            .get(idx & self.empty_mask)
            .or_else(|| self.empty.first())
        {
            shard.lock().push(idx);
            self.empty_count.fetch_add(1, Ordering::Release);
        }
    }

    #[inline]
    fn pop_empty(&self) -> Option<usize> {
        if self.empty_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let n = self.empty.len();
        let start = thread_stripe_index(n);
        for step in 0..n {
            let idx = start.wrapping_add(step) & self.empty_mask;
            if let Some(shard) = self.empty.get(idx) {
                if let Some(frame_idx) = shard.lock().pop() {
                    let _ = self
                        .empty_count
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |c| {
                            Some(c.saturating_sub(1))
                        });
                    return Some(frame_idx);
                }
            }
        }
        None
    }

    #[inline]
    fn kept_shard(&self, page: u64) -> Option<&KeptShard> {
        let idx = usize::try_from(page).unwrap_or(0) & self.kept_mask;
        self.kept.get(idx).or_else(|| self.kept.first())
    }

    /// Releases an empty, un-installed frame (`fr.tag == 0`) back to `self.slab` and `self.empty`
    /// after a failed or truncated disk read so it is never orphaned outside CAR.
    fn release_unused_frame(
        &self,
        i: usize,
        fr: &Frame,
        mut g: RwLockWriteGuard<'_, Option<FrameId>>,
    ) {
        let detached = self.detach_page(fr, &mut g);
        drop(g);
        if let Some(fid) = detached {
            self.finish_detach(fid);
            self.push_empty(i);
        }
    }

    /// Never-used frame `u`, whose page the source refused, made never-used again unless a frame
    /// past it was taken since; if one was, `u` stays empty among the used, for CLOCK/CAR to give
    /// a page when the source has room.
    fn hand_back(&self, u: usize) {
        if self
            .unused
            .compare_exchange(u.saturating_add(1), u, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            self.push_empty(u);
        }
    }

    /// A frame holding no page buffer ([`Pool::empty`]), under its exclusive latch with its slab
    /// frame attached.
    fn take_empty(&self) -> Result<Empty<'_>> {
        let Some(i) = self.pop_empty() else {
            return Ok(Empty::None);
        };
        let (fid, reserved) = match self.alloc_page_buf() {
            Ok(pair) => pair,
            Err(short) => {
                self.push_empty(i);
                return Ok(Empty::Refused(short));
            }
        };
        let fr = match self.frame(i) {
            Ok(fr) => fr,
            Err(err) => {
                self.slab.release(fid);
                if reserved {
                    self.give_to_source(page_bytes());
                }
                self.push_empty(i);
                return Err(err);
            }
        };
        match self.install_or_refund(fr, fid, reserved) {
            Some(g) => Ok(Empty::Taken((i, g))),
            None => Ok(Empty::None),
        }
    }

    /// The next never-used frame, while the room grants its run, under its exclusive latch with
    /// its slab frame attached: frames are used in order.
    fn take_unused(&self) -> Result<Empty<'_>> {
        let mut u = self.unused.load(Ordering::Relaxed);
        while u < self.capacity {
            match self.frame_at(u) {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(short @ (LimboError::MemoryBudget(_) | LimboError::OutOfMemory)) => {
                    return Ok(Empty::Refused(short));
                }
                Err(e) => return Err(e),
            }
            match self.unused.compare_exchange(
                u,
                u.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    let (fid, reserved) = match self.alloc_page_buf() {
                        Ok(pair) => pair,
                        Err(short) => {
                            self.hand_back(u);
                            return Ok(Empty::Refused(short));
                        }
                    };
                    let fr = match self.frame(u) {
                        Ok(fr) => fr,
                        Err(err) => {
                            self.slab.release(fid);
                            if reserved {
                                self.give_to_source(page_bytes());
                            }
                            self.hand_back(u);
                            return Err(err);
                        }
                    };
                    match self.install_or_refund(fr, fid, reserved) {
                        Some(g) => return Ok(Empty::Taken((u, g))),
                        None => {
                            u = self.unused.load(Ordering::Relaxed);
                            continue;
                        }
                    }
                }
                Err(now) => u = now,
            }
        }
        Ok(Empty::None)
    }

    /// One pass over the frames made, letting go of the page buffers of the frames no one latches
    /// that hold no page, or hold a clean page not referenced since the last pass (whose reference
    /// bit the pass clears as it goes by, second chance): their bytes go back to the source, and a
    /// page let go is read in again, and checked, from where it was last written out when it is
    /// next asked for. A dirty frame stays: it leaves only by eviction, written to the spill file
    /// first. A pool without a disk keeps every page. The bytes let go.
    pub fn reclaim(&self) -> Result<u64> {
        if self.disk.is_none() {
            return Ok(0);
        }
        let mut freed = 0u64;
        for i in 0..self.frames_made() {
            let fr = self.frame(i)?;
            let Some(mut g) = fr.page.try_write() else {
                continue;
            };
            if g.is_none() || fr.dirty.load(Ordering::Relaxed) {
                continue;
            }
            if fr.tag.load(Ordering::Acquire) != 0 {
                let opt_ref = g
                    .and_then(|fid| self.slab.get(fid))
                    .is_some_and(OptimisticFrame::take_referenced);
                if fr.referenced.swap(false, Ordering::Relaxed) || opt_ref {
                    continue;
                }
                self.evict(i, fr, &g, false)?;
            }
            let detached = self.detach_page(fr, &mut g);
            drop(g);
            if let Some(fid) = detached {
                self.finish_detach(fid);
                self.push_empty(i);
                freed = freed.saturating_add(page_bytes());
            }
        }
        Ok(freed)
    }

    /// Runs `f` on `page`'s resident [`OptimisticFrame`] under a Boehm-compliant seqlock snapshot
    /// with zero `RwLock` acquisitions, zero shared cache-line writes on hot hits, and zero heap
    /// allocations. Returns `Ok(Some((out, version)))` when resident, unlatched, and unchanged
    /// across `f`; `Ok(None)` on miss, contention, or eviction (caller falls back to [`Pool::read`]).
    pub fn try_read_optimistic<R>(
        &self,
        page: u64,
        f: impl FnOnce(&ReadSnapshot<'_>) -> std::result::Result<R, ReadRefused>,
    ) -> Result<Option<(R, u64)>> {
        let slot = self.slot(page)?;
        let Some(i) = slot.frame() else {
            return Ok(None);
        };
        let Some(fr) = self.frame_loaded(i) else {
            return Ok(None);
        };
        let Some(fid) = fr.slab_id() else {
            return Ok(None);
        };
        let Some(opt) = self.slab.get(fid) else {
            return Ok(None);
        };
        let Some(pid) = PageId::new(page) else {
            return Ok(None);
        };
        let Ok(snap) = opt.begin_read(pid) else {
            return Ok(None);
        };
        let Ok(out) = f(&snap) else {
            return Ok(None);
        };
        let Ok(seq) = snap.finish() else {
            return Ok(None);
        };
        opt.touch();
        fr.touch();
        Ok(Some((out, seq >> 1)))
    }

    /// Like [`Pool::try_read_optimistic`], probing an optional cached [`FrameId`] hint first to
    /// bypass the `Slots` page-table and `Frame` directory lookups on hot hits, and returning the
    /// verified `(result, version, FrameId)` so callers can refresh route-embedded hints.
    #[inline]
    pub fn try_read_optimistic_hinted<R>(
        &self,
        page: u64,
        hint: Option<FrameId>,
        mut f: impl FnMut(&ReadSnapshot<'_>) -> std::result::Result<R, ReadRefused>,
    ) -> Result<Option<(R, u64, FrameId)>> {
        let Some(pid) = PageId::new(page) else {
            return Ok(None);
        };
        if let Some(fid) = hint {
            if let Some(opt) = self.slab.get(fid) {
                if let Ok(snap) = opt.begin_read(pid) {
                    if let Ok(out) = f(&snap) {
                        if let Ok(seq) = snap.finish() {
                            opt.touch();
                            return Ok(Some((out, seq >> 1, fid)));
                        }
                    }
                }
            }
        }
        let slot = self.slot(page)?;
        let Some(i) = slot.frame() else {
            return Ok(None);
        };
        let Some(fr) = self.frame_loaded(i) else {
            return Ok(None);
        };
        let Some(fid) = fr.slab_id() else {
            return Ok(None);
        };
        let Some(opt) = self.slab.get(fid) else {
            return Ok(None);
        };
        let Ok(snap) = opt.begin_read(pid) else {
            return Ok(None);
        };
        let Ok(out) = f(&snap) else {
            return Ok(None);
        };
        let Ok(seq) = snap.finish() else {
            return Ok(None);
        };
        opt.touch();
        fr.touch();
        Ok(Some((out, seq >> 1, fid)))
    }

    /// Copies resident, unlatched `page` into `out` via its [`OptimisticFrame`] seqlock without
    /// acquiring any `RwLock` or allocating: returns `Ok(Some(version))` on a consistent hit,
    /// `Ok(None)` on miss, contention, or eviction (caller falls back to [`Pool::read`]).
    pub fn try_read_page_optimistic(
        &self,
        page: u64,
        out: &mut [u8; PAGE_SIZE],
    ) -> Result<Option<u64>> {
        let slot = self.slot(page)?;
        let Some(i) = slot.frame() else {
            return Ok(None);
        };
        let Some(fr) = self.frame_loaded(i) else {
            return Ok(None);
        };
        let Some(fid) = fr.slab_id() else {
            return Ok(None);
        };
        let Some(opt) = self.slab.get(fid) else {
            return Ok(None);
        };
        let Some(pid) = PageId::new(page) else {
            return Ok(None);
        };
        let Ok(seq) = opt.try_read_page_bytes(pid, out) else {
            return Ok(None);
        };
        opt.touch();
        fr.touch();
        Ok(Some(seq >> 1))
    }

    /// `page`, latched shared; read in first if it isn't resident.
    pub fn read(&self, page: u64) -> Result<PageRead<'_>> {
        let slot = self.slot(page)?;
        // Bounded by the frames made, read again at each try: a pool making its frames lazily has
        // as many tries as frames once they are made.
        let mut tries = 0usize;
        let mut loaded_here = false;
        while tries <= self.frames_made().saturating_add(1) {
            tries = tries.saturating_add(1);
            if let Some(i) = slot.frame() {
                let fr = self.frame(i)?;
                let guard = fr.page.read();
                if fr.tag.load(Ordering::Acquire) == page {
                    if let Some(fid) = *guard {
                        let opt = self.slab_frame(fid)?;
                        let mut buf = [0u8; PAGE_SIZE];
                        opt.read_bytes_locked(&mut buf);
                        let version = opt.generation() >> 1;
                        if !loaded_here {
                            opt.touch();
                        }
                        fr.touch();
                        return Ok(PageRead {
                            _guard: guard,
                            buf,
                            version,
                        });
                    }
                }
                continue;
            }
            self.bring(page, slot, false)?;
            loaded_here = true;
        }
        Err(self.refused("a page that left its frame on every try"))
    }

    /// `page`, latched exclusive directly over its [`OptimisticFrame`] with zero 4 KiB shadow
    /// copy-in; read in first if it isn't resident. The first write to a page the checkpoint
    /// copying now still owes keeps its bytes first, as they were at the checkpoint's pause.
    #[inline]
    pub fn write_direct(&self, page: u64) -> Result<DirectPageWrite<'_>> {
        self.write_direct_hinted(page, None).map(|(w, _)| w)
    }

    /// Like [`Pool::write_direct`], probing an optional [`PoolFrameHint`] first to bypass
    /// `self.allocated()`, `self.frames_made()`, and `Slot::frame()` lookups on hot hits, and
    /// returning `(DirectPageWrite, refreshed_hint)`.
    pub fn write_direct_hinted(
        &self,
        page: u64,
        hint: Option<PoolFrameHint>,
    ) -> Result<(DirectPageWrite<'_>, Option<PoolFrameHint>)> {
        if let Some(h) = hint {
            let i = h.index();
            if let Some(frame) = self.frame_loaded(i) {
                if frame.tag.load(Ordering::Acquire) == page {
                    let guard = frame.page.write();
                    if frame.tag.load(Ordering::Acquire) == page {
                        if let Some(fid) = *guard {
                            if let Some(slot) = self.slots.get(page) {
                                let opt = self.slab_frame(fid)?;
                                let copying = self.copying.load(Ordering::Acquire);
                                if copying != 0
                                    && self.owes(slot.written.load(Ordering::Acquire), copying)
                                    && slot.copied.load(Ordering::Acquire) != low(copying)
                                {
                                    self.keep_cow_image(page, slot, opt, copying);
                                }
                                let wl = opt.write_lock_exclusive().ok_or_else(|| {
                                    LimboError::InternalError(format!(
                                        "versioned storage: slab frame {} already write-latched",
                                        fid.index()
                                    ))
                                })?;
                                opt.touch();
                                frame.touch();
                                return Ok((
                                    DirectPageWrite {
                                        latch: Some(wl),
                                        frame,
                                        slot,
                                        dirty_epoch: &self.dirty_epoch,
                                        epoch: self.epoch.load(Ordering::Acquire),
                                        words_written: 0,
                                        bytes_written: 0,
                                        _guard: guard,
                                    },
                                    Some(h),
                                ));
                            }
                        }
                    }
                }
            }
        }
        let slot = self.slot(page)?;
        // Bounded by the frames made, read again at each try: a pool making its frames lazily has
        // as many tries as frames once they are made.
        let mut tries = 0usize;
        let mut loaded_here = false;
        while tries <= self.frames_made().saturating_add(1) {
            tries = tries.saturating_add(1);
            if let Some(i) = slot.frame() {
                let frame = self.frame(i)?;
                let guard = frame.page.write();
                if frame.tag.load(Ordering::Acquire) != page {
                    continue;
                }
                let Some(fid) = *guard else {
                    continue;
                };
                let opt = self.slab_frame(fid)?;
                let copying = self.copying.load(Ordering::Acquire);
                if copying != 0
                    && self.owes(slot.written.load(Ordering::Acquire), copying)
                    && slot.copied.load(Ordering::Acquire) != low(copying)
                {
                    self.keep_cow_image(page, slot, opt, copying);
                }
                let wl = opt.write_lock_exclusive().ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "versioned storage: slab frame {} already write-latched",
                        fid.index()
                    ))
                })?;
                if !loaded_here {
                    opt.touch();
                }
                frame.touch();
                return Ok((
                    DirectPageWrite {
                        latch: Some(wl),
                        frame,
                        slot,
                        dirty_epoch: &self.dirty_epoch,
                        epoch: self.epoch.load(Ordering::Acquire),
                        words_written: 0,
                        bytes_written: 0,
                        _guard: guard,
                    },
                    PoolFrameHint::from_index(i),
                ));
            }
            self.bring(page, slot, false)?;
            loaded_here = true;
        }
        Err(self.refused("a page that left its frame on every try"))
    }

    /// `page`, latched exclusive with a [`PageWrite`] shadow buffer and dirty-range tracking; read
    /// in first if it isn't resident.
    pub fn write(&self, page: u64) -> Result<PageWrite<'_>> {
        Ok(self.write_direct(page)?.materialize())
    }

    #[cold]
    #[inline(never)]
    fn keep_cow_image(&self, page: u64, slot: &Slot, opt: &OptimisticFrame, copying: u64) {
        let mut copy_buf = [0u8; PAGE_SIZE];
        opt.read_bytes_locked(&mut copy_buf);
        self.keep(page, slot, &copy_buf, copying);
    }

    /// Keeps `bytes`, page `page`'s at the pause of the checkpoint copying epoch `copying`, for
    /// [`Pool::copy_owed`] to take; nothing once that copy has ended, which it does under the
    /// same lock, so no copy is kept past its end.
    fn keep(&self, page: u64, slot: &Slot, bytes: &[u8], copying: u64) {
        let Some(shard) = self.kept_shard(page) else {
            return;
        };
        let mut kept = shard.lock();
        if self.copying.load(Ordering::Acquire) != copying {
            return;
        }
        kept.insert(page, bytes.into());
        slot.copied.store(low(copying), Ordering::Release);
    }

    fn stripe(&self, page: u64) -> Result<&Mutex<()>> {
        self.loading
            .get(self.stripe_of(page)?)
            .ok_or(LimboError::IntegerOverflow)
    }

    fn stripe_of(&self, page: u64) -> Result<usize> {
        let n = u64::try_from(self.loading.len()).map_err(|_| LimboError::IntegerOverflow)?;
        page.checked_rem(n)
            .and_then(|s| usize::try_from(s).ok())
            .ok_or(LimboError::IntegerOverflow)
    }

    /// Re-admits `fr`'s still-resident page into `EvictionRing` if `evict` failed after the frame
    /// had already been popped from the eviction ring, returning any error instead of silently
    /// orphaning a resident frame outside eviction tracking.
    fn restore_eviction_if_resident(&self, i: usize, fr: &Frame) -> Result<()> {
        let page = fr.tag.load(Ordering::Acquire);
        if page == 0 {
            return Ok(());
        }
        let (shard_idx, shard, local) = self.eviction_shard_of(i)?;
        let mut ring = shard.ring.lock();
        shard.locks.fetch_add(1, Ordering::Relaxed);
        if ring.is_resident(local) {
            return Ok(());
        }
        let need = local.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        ring.grow_to(need)?;
        let mut view = PoolFrameView::new(self, ring.frame_count(), shard_idx);
        ring.admit_with(&mut view, local, page)
    }

    /// Page `page` put in a frame unless one holds it by now: zeroed and dirty if `zero` (a new
    /// page), else read in and verified, with the pages after it if a sequential walk reached it
    /// and read-ahead is on ([`Pool::read_run`]).
    fn bring(&self, page: u64, slot: &Slot, zero: bool) -> Result<()> {
        let held = self.stripe_of(page)?;
        // Brand-new page numbers from `Pool::allocate` are not published to any tree before
        // `bring(..., true)` returns, so they cannot race with another loader on `loading[held]`.
        let _loading = if zero {
            None
        } else {
            Some(
                self.loading
                    .get(held)
                    .ok_or(LimboError::IntegerOverflow)?
                    .lock(),
            )
        };
        if slot.frame().is_some() {
            return Ok(());
        }
        let ((i, g), already_unlinked) = self.victim(!zero && self.reused(slot))?;
        let fr = self.frame(i)?;
        let was_resident = fr.tag.load(Ordering::Acquire) != 0;
        if let Err(err) = self.evict(i, fr, &g, already_unlinked) {
            if already_unlinked {
                self.restore_eviction_if_resident(i, fr)?;
            }
            return Err(err);
        }
        if zero {
            fr.dirty.store(true, Ordering::Release);
            let epoch = self.epoch.load(Ordering::Acquire);
            record_dirty_epoch(&self.dirty_epoch, epoch);
            let needs_zero = was_resident || self.slab_recycled.load(Ordering::Acquire);
            return self.install_bytes(
                page,
                slot,
                (i, fr, g),
                InstallSource::FreshZero {
                    needs_zero,
                    written_epoch: low(epoch),
                },
            );
        }
        if self.sequential(page) {
            return self.read_run(page, slot, held, i, g);
        }
        let started = self.read_ahead.load(Ordering::Relaxed).then(Instant::now);
        let mut buf = [0u8; PAGE_SIZE];
        if let Err(err) = self.read_in(page, slot, &mut buf) {
            self.release_unused_frame(i, fr, g);
            return Err(err);
        }
        self.cleaned.fetch_add(1, Ordering::AcqRel);
        let _ = self
            .reusable_skip
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        if let Some(started) = started {
            self.fit.lock().add(1, started.elapsed().as_nanos() as f64);
            self.last_in.store(page, Ordering::Relaxed);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.longest.fetch_max(1, Ordering::Relaxed);
        self.install_bytes(
            page,
            slot,
            (i, fr, g),
            InstallSource::Loaded {
                bytes: &buf,
                referenced: true,
            },
        )
    }

    /// Writes `fr`'s dirty page to `File::Spill` under its exclusive latch (`held`) and marks it
    /// clean; no-op when `fr` is already clean or empty.
    fn spill_frame(&self, fr: &Frame, held: &Option<FrameId>) -> Result<()> {
        let old = fr.tag.load(Ordering::Acquire);
        if old == 0 || !fr.dirty.load(Ordering::Acquire) {
            return Ok(());
        }
        let old_slot = self.slots.get(old).ok_or_else(|| {
            LimboError::InternalError(format!("versioned storage: page {old} has no slot"))
        })?;
        let fid = held.ok_or_else(|| {
            LimboError::InternalError(format!(
                "versioned storage: resident page {old} has no slab frame"
            ))
        })?;
        let opt = self.slab_frame(fid)?;
        let disk = self.disk.as_ref().ok_or(LimboError::DatabaseFull)?;
        let mut bytes = [0u8; PAGE_SIZE];
        opt.read_bytes_locked(&mut bytes);
        disk.write_at(File::Spill, page_offset(old)?, &bytes)?;
        old_slot.sum.store(checksum(&bytes), Ordering::Relaxed);
        old_slot.flags.fetch_or(SPILLED, Ordering::Release);
        self.spilled.fetch_add(1, Ordering::Relaxed);
        fr.dirty.store(false, Ordering::Release);
        self.cleaned.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Frame `fr`'s page put out, under its exclusive latch (`held`): written to the spill file
    /// first if dirty, removed from `EvictionRing` if not already unlinked, and its
    /// `OptimisticFrame` retagged empty.
    fn evict(
        &self,
        i: usize,
        fr: &Frame,
        held: &Option<FrameId>,
        already_unlinked: bool,
    ) -> Result<()> {
        let old = fr.tag.load(Ordering::Acquire);
        if old == 0 {
            return Ok(());
        }
        let old_slot = self.slots.get(old).ok_or_else(|| {
            LimboError::InternalError(format!("versioned storage: page {old} has no slot"))
        })?;
        let fid = held.ok_or_else(|| {
            LimboError::InternalError(format!(
                "versioned storage: resident page {old} has no slab frame"
            ))
        })?;
        let opt = self.slab_frame(fid)?;
        self.spill_frame(fr, held)?;
        let wl = opt.try_write_lock().ok_or_else(|| {
            LimboError::InternalError(format!(
                "versioned storage: evicting latched slab frame {}",
                fid.index()
            ))
        })?;
        if !already_unlinked {
            if let Ok((_, shard, local)) = self.eviction_shard_of(i) {
                let mut ring = shard.ring.lock();
                shard.locks.fetch_add(1, Ordering::Relaxed);
                let _ = ring.remove(local, true)?;
            }
        }
        let evicted_ver = wl.unlock_seq() >> 1;
        wl.retag_page(None);
        drop(wl);
        self.evicted_version
            .fetch_max(evicted_ver, Ordering::AcqRel);
        let evictions = self
            .evictions
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        // Stamped before the slot lets go of its frame, so a miss that sees it gone sees when it
        // left; 0 means it never left, so a stamp that wraps to 0 is 1.
        old_slot
            .left
            .store(low(evictions).max(1), Ordering::Release);
        old_slot.frame.store(0, Ordering::Release);
        fr.tag.store(0, Ordering::Release);
        Ok(())
    }

    /// A miss on a page put out of its frame fewer evictions ago than the pool has frames: ARC's
    /// ghost hit (see the module's comment). The frames made stay within the most the pool held,
    /// as the frames [`Pool::reclaim`] empties are taken again before any is made. Two stamps 2^32
    /// evictions apart look alike, which only grows the pool by a frame its room still grants.
    fn reused(&self, slot: &Slot) -> bool {
        let left = slot.left.load(Ordering::Acquire);
        if left == 0 {
            return false;
        }
        let since = low(self.evictions.load(Ordering::Relaxed)).wrapping_sub(left);
        u32::try_from(self.frames_made()).map_or(true, |frames| since < frames)
    }

    /// Writes `source` into frame `i`'s [`OptimisticFrame`], bumps its generation past
    /// [`Pool::evicted_version`], admits `page` into `EvictionRing`, and publishes `slot`.
    fn install_bytes(
        &self,
        page: u64,
        slot: &Slot,
        target: (usize, &Frame, RwLockWriteGuard<'_, Option<FrameId>>),
        source: InstallSource<'_>,
    ) -> Result<()> {
        let (i, fr, g) = target;
        let Some(fid) = *g else {
            self.release_unused_frame(i, fr, g);
            return Err(LimboError::InternalError(format!(
                "versioned storage: installing page {page} into empty frame {i}"
            )));
        };
        let pid = PageId::new(page).ok_or(LimboError::IntegerOverflow)?;
        let (shard_idx, shard, local) = self.eviction_shard_of(i)?;
        let at = u32::try_from(i.checked_add(1).ok_or(LimboError::IntegerOverflow)?)
            .map_err(|_| LimboError::IntegerOverflow)?;
        let opt = self.slab_frame(fid)?;
        let start = self
            .evicted_version
            .load(Ordering::Acquire)
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let target_seq = start.checked_mul(2).ok_or(LimboError::IntegerOverflow)?;
        let mut wl = opt.try_write_lock().ok_or_else(|| {
            LimboError::InternalError(format!(
                "versioned storage: installing into latched slab frame {}",
                fid.index()
            ))
        })?;
        let (referenced, written_epoch) = match source {
            InstallSource::Loaded { bytes, referenced } => {
                wl.write_bytes(bytes);
                (referenced, None)
            }
            InstallSource::FreshZero {
                needs_zero,
                written_epoch,
            } => {
                if needs_zero {
                    wl.fill_zero();
                }
                (true, Some(written_epoch))
            }
        };
        wl.advance_to_even(target_seq);
        wl.retag_page(Some(pid));
        {
            let mut ring = shard.ring.lock();
            shard.locks.fetch_add(1, Ordering::Relaxed);
            let need = local.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            if let Err(err) = ring.grow_to(need) {
                wl.retag_page(None);
                drop(wl);
                drop(ring);
                self.release_unused_frame(i, fr, g);
                return Err(err);
            }
            let mut view = PoolFrameView::new(self, ring.frame_count(), shard_idx);
            if let Err(err) = ring.admit_with(&mut view, local, page) {
                wl.retag_page(None);
                drop(wl);
                drop(ring);
                self.release_unused_frame(i, fr, g);
                return Err(err);
            }
        }
        fr.tag.store(page, Ordering::Release);
        fr.referenced.store(referenced, Ordering::Relaxed);
        drop(wl);
        if let Some(w) = written_epoch {
            slot.written.store(w, Ordering::Release);
        }
        slot.frame.store(at, Ordering::Release);
        drop(g);
        Ok(())
    }

    /// A miss on the page after the last one read in, with read-ahead on, over a disk that reads
    /// a run in one I/O ([`Disk::reads_runs`]).
    fn sequential(&self, page: u64) -> bool {
        self.read_ahead.load(Ordering::Relaxed)
            && self.disk.as_ref().is_some_and(|d| d.reads_runs())
            && page
                .checked_sub(1)
                .is_some_and(|p| p != 0 && p == self.last_in.load(Ordering::Relaxed))
    }

    /// A sequential walk's miss on `page`: it and the pages after it, as many as the fit's run
    /// ([`Fit::target`]), read in one read into frames found for them.
    fn read_run(
        &self,
        page: u64,
        slot: &Slot,
        held: usize,
        i: usize,
        g: RwLockWriteGuard<'_, Option<FrameId>>,
    ) -> Result<()> {
        let disk = self.disk.as_ref().ok_or_else(|| {
            LimboError::Corrupt(format!("versioned storage: page {page} isn't resident"))
        })?;
        #[cfg(test)]
        let fixed = self.run_pages.load(Ordering::Relaxed);
        #[cfg(not(test))]
        let fixed = 0u64;
        let want = if fixed != 0 {
            fixed
        } else {
            self.fit.lock().target()
        };
        let want = want.min(u64::try_from(self.capacity.saturating_sub(1)).unwrap_or(u64::MAX));
        let spilled = slot.flags.load(Ordering::Acquire) & SPILLED != 0;
        let (file, name) = if spilled {
            (File::Spill, "spill")
        } else {
            (File::Data, "data")
        };
        let allocated = self.allocated();
        let mut run = vec![(page, slot, i, self.frame(i)?, g)];
        let mut stripes: Vec<(usize, _)> = Vec::new();
        let (mut at, mut looked, mut reuse) = (self.hand.load(Ordering::Relaxed), 0usize, true);
        let mut q = page;
        while u64::try_from(run.len()).unwrap_or(u64::MAX) < want {
            q = match q.checked_add(1) {
                Some(next) if next <= allocated => next,
                _ => break,
            };
            let Some(s) = self.slots.get(q) else {
                break;
            };
            let si = self.stripe_of(q)?;
            if si != held && !stripes.iter().any(|(h, _)| *h == si) {
                let Some(guard) = self.loading.get(si).and_then(|m| m.try_lock()) else {
                    break;
                };
                stripes.push((si, guard));
            }
            // Under its stripe, a page not resident stays so, and its flags as they are.
            let theirs = s.flags.load(Ordering::Acquire) & SPILLED != 0;
            if s.frame().is_some() || theirs != spilled || (!spilled && q > self.opened) {
                break;
            }
            let Some((j, gj)) = self.cold_victim(&mut at, &mut looked, &mut reuse)? else {
                break;
            };
            let fj = self.frame(j)?;
            if let Err(err) = self.evict(j, fj, &gj, false) {
                let restore = self.restore_eviction_if_resident(j, fj);
                for (.., idx, frame, guard) in run {
                    self.release_unused_frame(idx, frame, guard);
                }
                restore?;
                return Err(err);
            }
            run.push((q, s, j, fj, gj));
        }
        let pages = u64::try_from(run.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let total_bytes = run
            .len()
            .checked_mul(PAGE_SIZE)
            .ok_or(LimboError::IntegerOverflow)?;
        let mut staging = Vec::new();
        if staging.try_reserve_exact(total_bytes).is_err() {
            for (.., j, fj, gj) in run {
                self.release_unused_frame(j, fj, gj);
            }
            return Err(LimboError::OutOfMemory);
        }
        staging.resize(total_bytes, 0);
        let started = Instant::now();
        let bytes = {
            let mut bufs: Vec<&mut [u8]> = staging
                .as_chunks_mut::<PAGE_SIZE>()
                .0
                .iter_mut()
                .map(<[u8; PAGE_SIZE]>::as_mut_slice)
                .collect();
            match disk.read_run(file, page_offset(page)?, &mut bufs) {
                Ok(bytes) => bytes,
                Err(err) => {
                    for (.., j, fj, gj) in run {
                        self.release_unused_frame(j, fj, gj);
                    }
                    return Err(err);
                }
            }
        };
        self.fit
            .lock()
            .add(pages, started.elapsed().as_nanos() as f64);
        self.reads.fetch_add(1, Ordering::Relaxed);
        let whole = bytes.checked_div(PAGE_SIZE).unwrap_or(0);
        let mut kept = 0u64;
        let mut first_err: Option<LimboError> = None;
        let mut stopped = false;
        for (k, ((q, s, j, fj, gj), chunk)) in run
            .into_iter()
            .zip(staging.as_chunks::<PAGE_SIZE>().0)
            .enumerate()
        {
            if stopped {
                self.release_unused_frame(j, fj, gj);
                continue;
            }
            if k >= whole || checksum(chunk) != s.sum.load(Ordering::Relaxed) {
                self.release_unused_frame(j, fj, gj);
                if k == 0 {
                    first_err = Some(LimboError::Corrupt(if whole == 0 {
                        format!("versioned storage: page {page} past the {name} file's end")
                    } else {
                        format!(
                            "versioned storage: page {page} read from the {name} file fails its \
                             checksum"
                        )
                    }));
                }
                stopped = true;
                continue;
            }
            self.cleaned.fetch_add(1, Ordering::AcqRel);
            let _ = self
                .reusable_skip
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
            if let Err(err) = self.install_bytes(
                q,
                s,
                (j, fj, gj),
                InstallSource::Loaded {
                    bytes: chunk,
                    referenced: k == 0,
                },
            ) {
                if k == 0 {
                    first_err = Some(err);
                }
                stopped = true;
                continue;
            }
            kept = kept.saturating_add(1);
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        self.misses.fetch_add(kept, Ordering::Relaxed);
        self.ahead
            .fetch_add(kept.saturating_sub(1), Ordering::Relaxed);
        self.longest.fetch_max(kept, Ordering::Relaxed);
        self.last_in.store(
            page.saturating_add(kept.saturating_sub(1)),
            Ordering::Relaxed,
        );
        Ok(())
    }

    /// A frame for a page read ahead, as [`Pool::victim`] takes one for a miss.
    fn cold_victim(
        &self,
        at: &mut usize,
        looked: &mut usize,
        reuse: &mut bool,
    ) -> Result<Option<Latched<'_>>> {
        if *reuse {
            #[cfg(test)]
            let hand_before = self.hand.load(Ordering::Relaxed);
            let reusable = self.reusable()?;
            #[cfg(test)]
            self.cold_victim_hand_visits.fetch_add(
                self.hand.load(Ordering::Relaxed).wrapping_sub(hand_before),
                Ordering::Relaxed,
            );
            let hot = match reusable {
                Clean::Cold(cold) => return Ok(Some(cold)),
                Clean::Hot => true,
                Clean::None => false,
            };
            let taken = match self.take_empty()? {
                Empty::Taken(listed) => Some(listed),
                // A source refusing a page to a frame made would refuse one to a frame of a new run;
                // a cold frame holding a page needs none.
                Empty::Refused(_) => None,
                Empty::None => match self.take_unused()? {
                    Empty::Taken(fresh) => Some(fresh),
                    Empty::Refused(_) | Empty::None => None,
                },
            };
            if let Some(taken) = taken {
                if hot {
                    self.age_clean()?;
                }
                return Ok(Some(taken));
            }
            *reuse = false;
        }
        let n = self.frames_made();
        while *looked < n {
            *looked = looked.saturating_add(1);
            #[cfg(test)]
            self.cold_victim_fallback_visits
                .fetch_add(1, Ordering::Relaxed);
            let i = at.checked_rem(n).unwrap_or(0);
            *at = at.wrapping_add(1);
            let fr = self.frame(i)?;
            let hot = |fr: &Frame| {
                fr.referenced.load(Ordering::Relaxed)
                    && fr
                        .slab_id()
                        .and_then(|fid| self.slab.get(fid))
                        .is_some_and(OptimisticFrame::is_referenced)
            };
            if hot(fr) {
                continue;
            }
            let Some(g) = fr.page.try_write() else {
                continue;
            };
            // A frame holding no page buffer is listed ([`Pool::take_empty`]) or never used.
            if hot(fr) || g.is_none() {
                continue;
            }
            return Ok(Some((i, g)));
        }
        Ok(None)
    }

    /// Page `page`'s bytes from where they were last written out, checked against their checksum.
    fn read_in(&self, page: u64, slot: &Slot, into: &mut [u8]) -> Result<()> {
        let disk = self.disk.as_ref().ok_or_else(|| {
            LimboError::Corrupt(format!("versioned storage: page {page} isn't resident"))
        })?;
        let (file, name) = if slot.flags.load(Ordering::Acquire) & SPILLED != 0 {
            (File::Spill, "spill")
        } else {
            (File::Data, "data")
        };
        if disk.read_at(file, page_offset(page)?, into)? != PAGE_SIZE {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: page {page} past the {name} file's end"
            )));
        }
        if checksum(into) != slot.sum.load(Ordering::Relaxed) {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: page {page} read from the {name} file fails its checksum"
            )));
        }
        Ok(())
    }

    /// Evicts one resident frame using `sieve_page::EvictionRing` (`SIEVE` or `S3-FIFO`) with
    /// bounded `<= 2 * frame_count` scan steps, kicking dirty victims via
    /// [`EvictDecision::KickDirtyWriteback`] and writing them to `File::Spill` strictly outside
    /// `Pool::eviction`.
    fn evict_ring(&self) -> Result<Option<Latched<'_>>> {
        let shard_count = self.eviction_shards.len();
        let start_shard = if shard_count == 1 {
            0
        } else {
            thread_stripe_index(shard_count)
        };
        // Each shard's ring names a dirty victim only when it holds no clean one, so every shard
        // is asked for a clean frame before any dirty one goes to the spill file, as one ring
        // over every frame would; the first dirty frame named is the one spilled.
        let mut first_kick: Option<(usize, u32)> = None;
        for off in 0..shard_count {
            let shard_idx = start_shard.wrapping_add(off) & self.eviction_mask;
            match self.evict_from_shard(shard_idx)? {
                ShardEviction::Clean(picked) => return Ok(picked),
                ShardEviction::Dirty(kicked) => {
                    first_kick.get_or_insert((shard_idx, kicked));
                }
                ShardEviction::None => {}
            }
        }
        let Some((kick_shard, kicked)) = first_kick else {
            return Ok(None);
        };
        if let Some(spilled) = self.spill_kicked(kick_shard, kicked)? {
            return Ok(Some(spilled));
        }
        let max_kicks = self.frames_made().max(1);
        for off in 0..shard_count {
            let shard_idx = start_shard.wrapping_add(off) & self.eviction_mask;
            for _ in 0..max_kicks {
                match self.evict_from_shard(shard_idx)? {
                    ShardEviction::Clean(picked) => return Ok(picked),
                    ShardEviction::Dirty(kicked) => {
                        if let Some(spilled) = self.spill_kicked(shard_idx, kicked)? {
                            return Ok(Some(spilled));
                        }
                    }
                    ShardEviction::None => break,
                }
            }
        }
        Ok(None)
    }

    /// One `EvictionRing` decision in shard `shard_idx`.
    fn evict_from_shard(&self, shard_idx: usize) -> Result<ShardEviction<'_>> {
        let Some(shard) = self.eviction_shards.get(shard_idx) else {
            return Ok(ShardEviction::None);
        };
        let mut ring = shard.ring.lock();
        if ring.resident() == 0 {
            return Ok(ShardEviction::None);
        }
        shard.locks.fetch_add(1, Ordering::Relaxed);
        let mut view = PoolFrameView::new(self, ring.frame_count(), shard_idx);
        match ring.evict_with(&mut view) {
            Ok(EvictDecision::Evict { .. }) => Ok(ShardEviction::Clean(view.claimed.take())),
            Ok(EvictDecision::KickDirtyWriteback { frame_idx }) => {
                Ok(ShardEviction::Dirty(frame_idx))
            }
            Err(LimboError::Busy) => Ok(ShardEviction::None),
            Err(err) => Err(err),
        }
    }

    /// Spills shard `shard_idx`'s kicked dirty frame `kicked` and takes it, under its exclusive
    /// latch; `None` when it can no longer be had (latched, emptied or released meanwhile).
    fn spill_kicked(&self, shard_idx: usize, kicked: u32) -> Result<Option<Latched<'_>>> {
        let shard = self
            .eviction_shards
            .get(shard_idx)
            .ok_or(LimboError::IntegerOverflow)?;
        let i = usize::try_from(kicked)
            .ok()
            .and_then(|l| l.checked_shl(self.eviction_shift))
            .and_then(|g| g.checked_add(shard_idx))
            .ok_or(LimboError::IntegerOverflow)?;
        let Some(fr) = self.frame_loaded(i) else {
            return Ok(None);
        };
        let Some(g) = fr.page.try_write() else {
            return Ok(None);
        };
        if g.is_none() || fr.tag.load(Ordering::Acquire) == 0 {
            return Ok(None);
        }
        self.spill_frame(fr, &g)?;
        {
            let mut ring = shard.ring.lock();
            shard.locks.fetch_add(1, Ordering::Relaxed);
            let _ = ring.remove_kicked(kicked)?;
        }
        Ok(Some((i, g)))
    }

    /// A frame to load into, under its exclusive latch, plus whether it has already been unlinked
    /// from `EvictionRing`. Shared pools grow only on working-set evidence ([`Pool::reusable`]);
    /// once at capacity (or fixed-size `Room::Frames` full), backed pools evict via `EvictionRing`.
    fn victim(&self, reused: bool) -> Result<(Latched<'_>, bool)> {
        let mut hot = false;
        if self.disk.is_some() && self.source.is_some() && !reused {
            match self.reusable()? {
                Clean::Cold(cold) => return Ok((cold, false)),
                Clean::Hot => hot = true,
                Clean::None => {}
            }
        }
        let mut empty = self.take_empty()?;
        if let Empty::None = empty {
            empty = self.take_unused()?;
        }
        let short = match empty {
            Empty::Taken(taken) => {
                if hot {
                    self.age_clean()?;
                }
                return Ok((taken, false));
            }
            Empty::Refused(short) => Some(short),
            Empty::None => None,
        };
        if self.disk.is_none() {
            return Err(short.unwrap_or(LimboError::DatabaseFull));
        }
        let n = self.frames_made();
        if n == 0 {
            return Err(short.unwrap_or_else(|| self.refused("a page pool's first frame")));
        }
        if let Some(cold) = self.evict_ring()? {
            return Ok((cold, true));
        }
        Err(short.unwrap_or_else(|| self.refused("a page pool frame while every frame is latched")))
    }

    /// A frame holding a clean page no one used since the pool last grew, under its exclusive
    /// latch ([`Pool::clean_frame`]).
    fn reusable(&self) -> Result<Clean<'_>> {
        let cleaned = self.cleaned.load(Ordering::Acquire);
        let mark = cleaned.saturating_add(1);
        if self.swept.load(Ordering::Acquire) == mark {
            return Ok(Clean::None);
        }
        if self
            .reusable_skip
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
        {
            return Ok(Clean::None);
        }
        if self
            .reusable_sweeping
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(Clean::None);
        }
        struct SweepGuard<'a>(&'a AtomicBool);
        impl Drop for SweepGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = SweepGuard(&self.reusable_sweeping);
        let found = self.clean_frame(false)?;
        if let Clean::None = found {
            self.swept.fetch_max(mark, Ordering::AcqRel);
        }
        Ok(found)
    }

    /// The next frame from CLOCK's hand holding a clean page whose reference bit is clear and
    /// which no one latches, under its exclusive latch; passing frames latched, dirty (they leave
    /// only through the spill file) or holding no page.
    fn clean_frame(&self, age: bool) -> Result<Clean<'_>> {
        let n = self.frames_made();
        if n == 0 {
            return Ok(Clean::None);
        }
        let sweeps = if age { 2 } else { 1 };
        let total = n.saturating_mul(sweeps);
        let start = self.hand.load(Ordering::Relaxed);
        let mut hot = false;
        let mut visited = 0usize;
        for step in 0..total {
            visited = step.saturating_add(1);
            let i = start.wrapping_add(step).checked_rem(n).unwrap_or(0);
            let fr = self.frame(i)?;
            if fr.dirty.load(Ordering::Relaxed) || fr.tag.load(Ordering::Acquire) == 0 {
                continue;
            }
            let opt_ref = fr
                .slab_id()
                .and_then(|fid| self.slab.get(fid))
                .is_some_and(|opt| {
                    if age {
                        opt.take_referenced()
                    } else {
                        opt.is_referenced()
                    }
                });
            if fr.referenced.load(Ordering::Relaxed) || opt_ref {
                hot = true;
                if age {
                    fr.referenced.store(false, Ordering::Relaxed);
                }
                continue;
            }
            let Some(g) = fr.page.try_write() else {
                continue;
            };
            if g.is_none()
                || fr.referenced.load(Ordering::Relaxed)
                || fr.dirty.load(Ordering::Relaxed)
                || fr.tag.load(Ordering::Acquire) == 0
            {
                continue;
            }
            self.hand.fetch_add(visited, Ordering::Relaxed);
            return Ok(Clean::Cold((i, g)));
        }
        self.hand.fetch_add(visited, Ordering::Relaxed);
        Ok(if hot { Clean::Hot } else { Clean::None })
    }

    /// The window of a frame's use started again as the pool grows: every clean frame's
    /// reference bit cleared, a dirty one's left, and the next miss sweeps for the clean frames
    /// now cold.
    fn age_clean(&self) -> Result<()> {
        if self
            .reusable_sweeping
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        struct SweepGuard<'a>(&'a AtomicBool);
        impl Drop for SweepGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = SweepGuard(&self.reusable_sweeping);
        let mut dirty_seen = 0usize;
        for i in 0..self.frames_made() {
            let fr = self.frame(i)?;
            if fr.dirty.load(Ordering::Relaxed) {
                dirty_seen = dirty_seen.saturating_add(1);
            } else if fr.tag.load(Ordering::Acquire) != 0 {
                fr.referenced.store(false, Ordering::Relaxed);
                if let Some(opt) = fr.slab_id().and_then(|fid| self.slab.get(fid)) {
                    let _ = opt.take_referenced();
                }
            }
        }
        if dirty_seen > 0 {
            self.reusable_skip.fetch_max(dirty_seen, Ordering::AcqRel);
        }
        self.cleaned.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Whether any page has been allocated or written since the last settled checkpoint
    /// ([`Pool::settle`]), including resident, spilled, or previously refused checkpoint pages.
    pub fn has_unsettled(&self) -> bool {
        self.dirty_epoch.load(Ordering::Acquire) >= self.settled.load(Ordering::Acquire)
    }

    /// A checkpoint's pause (call while no page can be written): ends the epoch writes fell in, and
    /// returns it, for [`Pool::copy_owed`] to copy the pages written in it as they are now.
    pub fn begin_copy(&self) -> Result<u64> {
        let ending = self.epoch.load(Ordering::Acquire);
        let next = ending.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        self.copying.store(ending, Ordering::Release);
        self.epoch.store(next, Ordering::Release);
        Ok(ending)
    }

    /// Hands `each` the pages written in `epoch` (as [`Pool::begin_copy`] ended it) among the
    /// first `pages` handed out, one at a time, each with its bytes as they were when it ended,
    /// while writers go on: a page none wrote since, copied now under its shared latch or from the
    /// spill file; one written since, as its first writer kept it. The caller holds one page at a
    /// time, not the pages written (a checkpoint's journal, written as they come). The copying
    /// ends with it.
    pub fn copy_owed(
        &self,
        epoch: u64,
        pages: u64,
        each: &mut dyn FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let copied = self.copy_each(epoch, pages, each);
        // Clear `copying` first, then drain each shard under its lock: any writer in [`Pool::keep`]
        // either finishes inserting before we clear its shard or observes `copying == 0` under its
        // shard lock and inserts nothing.
        self.copying.store(0, Ordering::Release);
        for shard in self.kept.iter() {
            shard.lock().clear();
        }
        let deferred = std::mem::take(&mut *self.deferred_free_pages.lock());
        if !deferred.is_empty() {
            self.discard_uncommitted_pages(&deferred);
        }
        copied
    }

    /// Reclaims pages allocated strictly to a discarded uncommitted provisional tree so rolled-back
    /// DDL never leaks frames, memory budget, or `VFile::Data` pages.
    pub(crate) fn discard_uncommitted_pages(&self, pages: &[u64]) {
        if pages.is_empty() {
            return;
        }
        if self.copying.load(Ordering::Acquire) != 0 {
            let mut deferred = self.deferred_free_pages.lock();
            if self.copying.load(Ordering::Acquire) != 0 {
                deferred.extend(pages.iter().copied().filter(|&p| p != 0));
                return;
            }
            drop(deferred);
        }
        let mut sorted: Vec<u64> = pages.iter().copied().filter(|&p| p != 0).collect();
        if sorted.is_empty() {
            return;
        }
        sorted.sort_unstable();
        sorted.dedup();
        sorted.reverse();

        for &page in &sorted {
            let Some(slot) = self.slots.get(page) else {
                continue;
            };
            if let Some(i) = slot.frame() {
                if let Ok(fr) = self.frame(i) {
                    let mut g = fr.page.write();
                    if fr.tag.load(Ordering::Acquire) == page {
                        fr.dirty.store(false, Ordering::Release);
                        if let Some(fid) = *g {
                            if let Ok(opt) = self.slab_frame(fid) {
                                if let Some(wl) = opt.try_write_lock() {
                                    if let Ok((_, shard, local)) = self.eviction_shard_of(i) {
                                        let mut ring = shard.ring.lock();
                                        shard.locks.fetch_add(1, Ordering::Relaxed);
                                        let _ = ring.remove(local, true);
                                    }
                                    let evicted_ver = wl.unlock_seq() >> 1;
                                    wl.retag_page(None);
                                    drop(wl);
                                    self.evicted_version
                                        .fetch_max(evicted_ver, Ordering::AcqRel);
                                }
                            }
                        }
                        slot.frame.store(0, Ordering::Release);
                        fr.tag.store(0, Ordering::Release);
                        let detached = self.detach_page(fr, &mut g);
                        drop(g);
                        if let Some(fid) = detached {
                            self.finish_detach(fid);
                            self.push_empty(i);
                        }
                    }
                }
            }
            slot.written.store(0, Ordering::Release);
            slot.copied.store(0, Ordering::Release);
            slot.flags.fetch_and(!SPILLED, Ordering::Release);
            slot.left.store(0, Ordering::Release);
        }

        let floor = self.checkpoint_allocated.load(Ordering::Acquire);
        let mut free = self.free_pages.lock();
        for &page in &sorted {
            if page > floor
                && self.copying.load(Ordering::Acquire) == 0
                && self
                    .allocated
                    .compare_exchange(
                        page,
                        page.saturating_sub(1),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
            {
                continue;
            }
            free.push(page);
        }
        if !free.is_empty() && self.copying.load(Ordering::Acquire) == 0 {
            free.sort_unstable();
            free.dedup();
            while let Some(&tail) = free.last() {
                if tail > floor
                    && self
                        .allocated
                        .compare_exchange(
                            tail,
                            tail.saturating_sub(1),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                {
                    let _ = free.pop();
                } else {
                    break;
                }
            }
        }
        self.free_page_count.store(free.len(), Ordering::Release);
    }

    /// [`Pool::copy_owed`]'s pages, each handed to `each`.
    fn copy_each(
        &self,
        epoch: u64,
        pages: u64,
        each: &mut dyn FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<()> {
        for page in 1..=pages {
            let Some(slot) = self.slots.get(page) else {
                continue;
            };
            #[cfg(test)]
            if self.refuse_copy.swap(false, Ordering::AcqRel) {
                return Err(self.refused("a page a checkpoint copies (a test's refusal)"));
            }
            if let Some(bytes) = self.owed(page, slot, epoch)? {
                each(page, &bytes)?;
            }
        }
        Ok(())
    }

    /// Refuses the next page a checkpoint copies for memory, as a pool churning past its tries
    /// does.
    #[cfg(test)]
    pub(super) fn refuse_next_copy(&self) {
        self.refuse_copy.store(true, Ordering::Release);
    }

    /// Whether the refusal [`Pool::refuse_next_copy`] set is still to come.
    #[cfg(test)]
    pub(super) fn copy_refusal_pending(&self) -> bool {
        self.refuse_copy.load(Ordering::Acquire)
    }

    /// Whether a page last written in the epoch whose low bits are `written` is one a checkpoint
    /// ending `epoch` copies: written from [`Pool::settled`] through `epoch`.
    fn owes(&self, written: u32, epoch: u64) -> bool {
        let to = low(epoch);
        to.wrapping_sub(written) <= to.wrapping_sub(low(self.settled.load(Ordering::Acquire)))
    }

    /// Call once the checkpoint that ended `epoch` has its copies of the first `pages` over the
    /// data file, flushed: each resident page it copied that no write changed since its pause holds
    /// the data file's bytes, so its frame is made clean, the page read from the data file when
    /// next read in (checked against those bytes' checksum), and [`Pool::reclaim`] can let it go.
    /// Each is judged under its shared latch, which a writer's exclusive one excludes: a page
    /// written since the pause has its write's epoch, not `epoch`, and stays dirty. The pages
    /// made clean.
    pub fn settle(&self, epoch: u64, pages: u64) -> Result<u64> {
        let mut clean = 0u64;
        let mut bytes = [0u8; PAGE_SIZE];
        for page in 1..=pages {
            let Some(slot) = self.slots.get(page) else {
                continue;
            };
            if slot.copied.load(Ordering::Acquire) != low(epoch) {
                continue;
            }
            let Some(i) = slot.frame() else {
                continue;
            };
            let fr = self.frame(i)?;
            let held = fr.page.read();
            if fr.tag.load(Ordering::Acquire) != page
                || !self.owes(slot.written.load(Ordering::Acquire), epoch)
            {
                continue;
            }
            let Some(fid) = *held else {
                continue;
            };
            let opt = self.slab_frame(fid)?;
            opt.read_bytes_locked(&mut bytes);
            slot.sum.store(checksum(&bytes), Ordering::Relaxed);
            slot.flags.fetch_and(!SPILLED, Ordering::Release);
            fr.dirty.store(false, Ordering::Release);
            self.cleaned.fetch_add(1, Ordering::AcqRel);
            clean = clean.saturating_add(1);
        }
        if clean > 0 {
            self.reusable_skip.store(0, Ordering::Release);
        }
        self.checkpoint_allocated.fetch_max(pages, Ordering::AcqRel);
        self.settled.store(
            epoch.checked_add(1).ok_or(LimboError::IntegerOverflow)?,
            Ordering::Release,
        );
        Ok(clean)
    }

    /// Page `page`'s bytes at the pause that ended `epoch`, if it was written in it.
    fn owed(&self, page: u64, slot: &Slot, epoch: u64) -> Result<Option<Vec<u8>>> {
        // Bounded by the frames made, read again at each try: a pool making its frames lazily has
        // as many tries as frames once they are made.
        let mut tries = 0usize;
        while tries <= self.frames_made().saturating_add(1) {
            tries = tries.saturating_add(1);
            let take = |held: &[u8]| -> Result<Option<Vec<u8>>> {
                if slot.copied.load(Ordering::Acquire) == low(epoch) {
                    let removed = self
                        .kept_shard(page)
                        .and_then(|shard| shard.lock().remove(&page));
                    return match removed {
                        Some(kept) => Ok(Some(kept.into_vec())),
                        None if self.owes(slot.written.load(Ordering::Acquire), epoch) => {
                            Err(LimboError::InternalError(format!(
                                "versioned storage: page {page}'s bytes at the checkpoint's pause \
                                 were not kept"
                            )))
                        }
                        None => Ok(None),
                    };
                }
                if self.owes(slot.written.load(Ordering::Acquire), epoch) {
                    slot.copied.store(low(epoch), Ordering::Release);
                    return Ok(Some(held.to_vec()));
                }
                Ok(None)
            };
            if let Some(i) = slot.frame() {
                let fr = self.frame(i)?;
                let held = fr.page.read();
                if fr.tag.load(Ordering::Acquire) == page {
                    if let Some(fid) = *held {
                        let opt = self.slab_frame(fid)?;
                        let mut bytes = [0u8; PAGE_SIZE];
                        opt.read_bytes_locked(&mut bytes);
                        return take(&bytes);
                    }
                }
                continue;
            }
            // Not resident, and under its stripe none can read it in: its bytes are the spill
            // file's if it was written since the pool was opened.
            let _loading = self.stripe(page)?.lock();
            if slot.frame().is_some() {
                continue;
            }
            if slot.copied.load(Ordering::Acquire) != low(epoch)
                && !self.owes(slot.written.load(Ordering::Acquire), epoch)
            {
                return Ok(None);
            }
            let mut buf = vec![0u8; PAGE_SIZE];
            self.read_in(page, slot, &mut buf)?;
            return take(&buf);
        }
        Err(self.refused("a page a checkpoint copies that left its frame on every try"))
    }

    /// `page`'s version now, unlatched: one no copy kept from an earlier stay of the page
    /// matches, and `u64::MAX`, which no version reaches, while it isn't resident or latched.
    pub fn version(&self, page: u64) -> Result<u64> {
        let slot = self.slot(page)?;
        let Some(i) = slot.frame() else {
            return Ok(u64::MAX);
        };
        let Some(fr) = self.frame_loaded(i) else {
            return Ok(u64::MAX);
        };
        let Some(fid) = fr.slab_id() else {
            return Ok(u64::MAX);
        };
        let Some(opt) = self.slab.get(fid) else {
            return Ok(u64::MAX);
        };
        let Some(pid) = PageId::new(page) else {
            return Ok(u64::MAX);
        };
        Ok(opt
            .consistent_generation(pid)
            .map_or(u64::MAX, |seq| seq >> 1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::versioned::disk::Simulated;

    /// Do: hand out every frame and one more; read and write a page. Expect: pages 1 to the
    /// capacity, then `DatabaseFull`; a write's end moves the frame's version, a read's doesn't;
    /// a page never handed out is refused.
    #[test]
    fn pages_are_handed_out_to_the_bound_and_writes_move_versions() {
        let pool = Pool::new(3);
        assert_eq!(
            (1..=3)
                .map(|_| pool.allocate().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert!(matches!(pool.allocate(), Err(LimboError::DatabaseFull)));
        let before = pool.version(2).unwrap();
        {
            let mut w = pool.write(2).unwrap();
            w[0] = 7;
        }
        assert_eq!(pool.version(2).unwrap(), before + 1);
        let r = pool.read(2).unwrap();
        assert_eq!((r[0], r.version()), (7, before + 1));
        drop(r);
        assert_eq!(pool.version(2).unwrap(), before + 1);
        assert!(pool.read(0).is_err() && Pool::new(3).read(1).is_err());
    }

    fn fill(page: u64, round: u8) -> impl Fn(&mut [u8]) {
        move |p: &mut [u8]| {
            for (j, b) in p.iter_mut().enumerate() {
                *b = (page as u8) ^ (j as u8) ^ round;
            }
        }
    }

    fn holds(p: &[u8], page: u64, round: u8) -> bool {
        p.iter()
            .enumerate()
            .all(|(j, b)| *b == (page as u8) ^ (j as u8) ^ round)
    }

    /// Do: a pool of 4 frames over a disk; hand out 40 pages, write each, then read and rewrite
    /// them all twice over. Expect: every page reads as last written; pages went out to the spill
    /// file and came back (evictions, spills and misses counted), and no more than 4 frames
    /// (T-NS.4.2).
    #[test]
    fn g7s4_a_database_ten_times_the_pool_reads_back_what_was_written() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(3, 1).unwrap());
        let pool = Pool::backed(4, disk, 0).unwrap();
        let pages: Vec<u64> = (0..40).map(|_| pool.allocate().unwrap()).collect();
        for round in 0..3u8 {
            for &p in &pages {
                if round > 0 {
                    assert!(holds(&pool.read(p).unwrap(), p, round - 1), "page {p}");
                }
                fill(p, round)(&mut pool.write(p).unwrap());
            }
        }
        for &p in pages.iter().rev() {
            assert!(holds(&pool.read(p).unwrap(), p, 2), "page {p}");
        }
        let c = pool.counts();
        assert!(
            c.evictions >= 100 && c.spilled >= 100 && c.misses >= 80,
            "{c:?}"
        );
        assert_eq!(pool.capacity(), 4);
    }

    /// Do: write a page, push it out to the spill file, damage its bytes there, read it. Expect:
    /// the read refused as corrupt (its checksum checked as it enters the pool); an undamaged page
    /// reads back (T-NS.4.2).
    #[test]
    fn g7s4_a_page_read_in_is_verified_against_its_checksum() {
        let sim = Arc::new(Simulated::new(3, 1).unwrap());
        let disk: Arc<dyn Disk> = sim.clone();
        let pool = Pool::backed(2, disk, 0).unwrap();
        let pages: Vec<u64> = (0..4).map(|_| pool.allocate().unwrap()).collect();
        for &p in &pages {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        // Pages 1 and 2 were evicted to make room for 3 and 4.
        sim.write_at(File::Spill, page_offset(1).unwrap() + 9, &[0xAA])
            .unwrap();
        assert!(matches!(pool.read(1), Err(LimboError::Corrupt(_))));
        assert!(holds(&pool.read(2).unwrap(), 2, 1));
    }

    /// Do: a pool of 2 frames; hold both latched, then ask for a third page. Expect: a typed
    /// refusal (`MemoryBudget`), and the page reads once a latch is let go (AC-NS.4.2's bound).
    #[test]
    fn g7s4_every_frame_latched_is_refused_with_a_typed_error() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(3, 1).unwrap());
        let pool = Pool::backed(2, disk, 0).unwrap();
        let pages: Vec<u64> = (0..3).map(|_| pool.allocate().unwrap()).collect();
        let a = pool.read(pages[0]).unwrap();
        let b = pool.read(pages[1]).unwrap();
        assert!(matches!(
            pool.read(pages[2]),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(matches!(pool.allocate(), Err(LimboError::MemoryBudget(_))));
        drop((a, b));
        assert!(pool.read(pages[2]).is_ok());
    }

    use crate::storage::versioned::memory::Capped;

    /// The source's room for the state of runs of one, two and four frames (seven), and three
    /// pages and a half.
    fn room_for_three_pages() -> u64 {
        state_bytes() * 7 + page_bytes() * 3 + page_bytes() / 2
    }

    /// T-NS.2.10: a pool over a disk whose frames come from a source with room for three pages
    /// (the frames of runs of one, two and four; the fourth page refused), handing out ten pages.
    /// Expect: three pages held, their bytes and the seven frames' state held by the source, the
    /// other pages evicted and read back as written; a source with no room for one page refused
    /// typed; everything given back when the pool drops (`AC-NS.2.1`: no share picked, the
    /// source decides).
    #[test]
    fn ns2_a_shared_pools_frames_are_what_its_source_grants() {
        let _global = super::super::memory::test_global_memory_lock();
        let source = Arc::new(Capped::new(room_for_three_pages()));
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(5, 1).unwrap());
        let pool = Pool::backed_in(Room::Shared(source.clone()), disk, 0).unwrap();
        let pages: Vec<u64> = (0..10).map(|_| pool.allocate().unwrap()).collect();
        for &p in &pages {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        for &p in &pages {
            assert!(holds(&pool.read(p).unwrap(), p, 1), "page {p}");
        }
        assert_eq!(pool.frames_made(), 7);
        let held = Held {
            frames: state_bytes() * 7,
            pages: 3 * 4096,
        };
        assert_eq!(pool.held(), held);
        assert_eq!(source.held(), held.bytes());
        assert!(pool.counts().evictions > 0);
        drop(pool);
        assert_eq!(source.held(), 0);
        let none = Arc::new(Capped::new(state_bytes() + page_bytes() - 1));
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(6, 1).unwrap());
        let pool = Pool::backed_in(Room::Shared(none), disk, 0).unwrap();
        assert!(matches!(pool.allocate(), Err(LimboError::MemoryBudget(_))));
    }

    /// T-NS.2.10: a shared pool without a disk hands out five pages, its frames made in runs of
    /// one, two and four. Expect: the source holds the seven frames' state and the five pages'
    /// bytes, none for the two frames no page reached yet; each page as written; everything given
    /// back when the pool drops (`AC-NS.2.1`).
    #[test]
    fn ns2_a_frame_takes_its_page_bytes_only_as_it_first_holds_a_page() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::shared(source.clone());
        for n in 1..=5u8 {
            let page = pool.allocate().unwrap();
            pool.write(page).unwrap()[0] = n;
        }
        assert_eq!(pool.frames_made(), 7);
        let held = Held {
            frames: state_bytes() * 7,
            pages: 5 * 4096,
        };
        assert_eq!(pool.held(), held);
        assert_eq!(source.held(), held.bytes());
        for n in 1..=5u8 {
            assert_eq!(pool.read(u64::from(n)).unwrap()[0], n);
        }
        drop(pool);
        assert_eq!(source.held(), 0);
    }

    /// T-NS.2.10: read every page of a 16-page data file into a shared pool, write page 2 and keep
    /// a read of page 1 latched, then reclaim twice (the first pass clears the bits the reads set,
    /// the second lets go of what no one touched since). Expect: nothing let go by the first; by
    /// the second every page but the latched and the dirty one, their bytes back to the source,
    /// nothing spilled; then every page reads back as written, the reclaimed ones read in again
    /// from the data file (`AC-NS.2.1`).
    #[test]
    fn ns2_reclaim_lets_go_of_clean_pages_no_one_touched_and_keeps_latched_and_dirty_ones() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(16), 16).unwrap();
        read_until_held(&pool, 1..=16);
        assert_eq!(pool.held().pages, 16 * 4096);
        fill(2, 1)(&mut pool.write(2).unwrap());
        let latched = pool.read(1).unwrap();
        assert_eq!(pool.reclaim().unwrap(), 0);
        assert_eq!(pool.reclaim().unwrap(), 14 * 4096);
        let frames = state_bytes() * u64::try_from(pool.frames_made()).unwrap();
        assert_eq!(pool.held().pages, 2 * 4096);
        assert_eq!(source.held(), frames + 2 * 4096);
        assert_eq!(pool.counts().spilled, 0);
        assert!(holds(&latched, 1, 0));
        drop(latched);
        let misses = pool.counts().misses;
        for p in 1..=16 {
            let round = if p == 2 { 1 } else { 0 };
            assert!(holds(&pool.read(p).unwrap(), p, round), "page {p}");
        }
        assert_eq!(pool.counts().misses, misses + 14);
        assert_eq!(source.held(), frames + 16 * 4096);
    }

    /// T-NS.2.10: four readers read every page of a 64-page data file over and over, checking each
    /// page's bytes, while the pool reclaims its clean pages two hundred times. Expect: every read
    /// returns its page's bytes exactly; once the readers end, two passes let go of every page
    /// (none latched, none dirty), the source holding the frames' state alone, and every page
    /// reads back as written (`AC-NS.2.1`).
    #[test]
    fn ns2_reclaim_beside_concurrent_readers_never_changes_what_they_read() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool =
            Arc::new(Pool::backed_in(Room::Shared(source.clone()), data_disk(64), 64).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (pool, stop) = (pool.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut rounds = 0u64;
                    while rounds == 0 || !stop.load(Ordering::Acquire) {
                        for p in 1..=64 {
                            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
                        }
                        rounds += 1;
                    }
                    rounds
                })
            })
            .collect();
        for _ in 0..200 {
            pool.reclaim().unwrap();
        }
        stop.store(true, Ordering::Release);
        for r in readers {
            assert!(r.join().unwrap() >= 1);
        }
        pool.reclaim().unwrap();
        pool.reclaim().unwrap();
        let frames = state_bytes() * u64::try_from(pool.frames_made()).unwrap();
        assert_eq!(pool.held().pages, 0);
        assert_eq!(source.held(), frames);
        for p in 1..=64 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert_eq!(pool.counts().spilled, 0);
    }

    /// Do: write 12 pages in a pool of 3 frames, end the epoch, write some again (some evicted,
    /// some resident), copy what's owed. Expect: every page written in the ended epoch, with its
    /// bytes as they were at the pause, resident or not; then the version of a page read back in
    /// matches no copy taken before it left.
    #[test]
    fn g7s4_a_checkpoint_copies_evicted_pages_as_they_were_at_its_pause() {
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(3, 1).unwrap());
        let pool = Pool::backed(3, disk, 0).unwrap();
        let pages: Vec<u64> = (0..12).map(|_| pool.allocate().unwrap()).collect();
        for &p in &pages {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        let v1 = pool.read(pages[0]).unwrap().version();
        let epoch = pool.begin_copy().unwrap();
        for &p in pages.iter().step_by(3) {
            fill(p, 2)(&mut pool.write(p).unwrap());
        }
        let mut owed = Vec::new();
        pool.copy_owed(epoch, pool.allocated(), &mut |p, bytes| {
            owed.push((p, bytes.to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(owed.len(), 12);
        for (p, bytes) in &owed {
            assert!(holds(bytes, *p, 1), "page {p}");
        }
        // Under CAR, a scan wider than capacity (`> 3` pages) is scan-resistant and leaves hot
        // `pages[0]` in T2. Re-accessing each replacement page promotes it into T2, displacing
        // `pages[0]` to the spill file so the assertions below exercise post-eviction reload.
        for &p in &pages[1..=5] {
            let _ = pool.write(p).unwrap();
            let _ = pool.write(p).unwrap();
        }
        assert_eq!(pool.version(pages[0]).unwrap(), u64::MAX);
        assert!(holds(&pool.read(pages[0]).unwrap(), pages[0], 2));
        assert_ne!(pool.version(pages[0]).unwrap(), v1);
    }

    /// Do: write 8 pages, end the epoch, write two of them again after the pause, copy what's
    /// owed over the data file, settle, then reclaim twice (the first pass clears the bits the
    /// writes set). Expect: the six pages no one wrote since the pause made clean and let go,
    /// nothing spilled, the two written since kept; every page reads back, the six read in again
    /// from the data file as at the pause, the two as written after it (W3C-2a, `AC-NS.2.1`).
    #[test]
    fn ns2_a_checkpoint_makes_clean_only_the_pages_no_one_wrote_since_its_pause() {
        let sim = Arc::new(Simulated::new(3, 1).unwrap());
        let disk: Arc<dyn Disk> = sim.clone();
        let pool = Pool::backed(8, disk, 0).unwrap();
        let pages: Vec<u64> = (0..8).map(|_| pool.allocate().unwrap()).collect();
        for &p in &pages {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        let epoch = pool.begin_copy().unwrap();
        let later = [pages[1], pages[4]];
        for &p in &later {
            fill(p, 2)(&mut pool.write(p).unwrap());
        }
        pool.copy_owed(epoch, pool.allocated(), &mut |p, bytes| {
            sim.write_at(File::Data, page_offset(p)?, bytes)
        })
        .unwrap();
        assert_eq!(pool.settle(epoch, pool.allocated()).unwrap(), 6);
        assert_eq!(pool.reclaim().unwrap(), 0);
        assert_eq!(pool.reclaim().unwrap(), 6 * 4096);
        assert_eq!(pool.held().pages, 2 * 4096);
        assert_eq!(pool.counts().spilled, 0);
        for &p in &pages {
            let round = if later.contains(&p) { 2 } else { 1 };
            assert!(holds(&pool.read(p).unwrap(), p, round), "page {p}");
        }
        assert_eq!(pool.counts().misses, 6);
    }

    /// Reads `pages` (of a [`data_disk`]) over and over, each checked, until a round of them misses
    /// nothing; the rounds that took. A round of misses grows the pool (a ghost hit, or every
    /// frame used since it last grew), so it ends within as many rounds as pages.
    fn read_until_held(pool: &Pool, pages: std::ops::RangeInclusive<u64>) -> u64 {
        let bound = pages.end() - pages.start() + 1;
        for round in 1..=bound + 1 {
            let misses = pool.counts().misses;
            for p in pages.clone() {
                assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
            }
            if pool.counts().misses == misses {
                return round;
            }
        }
        panic!("{bound} pages still missing after {} rounds", bound + 1)
    }

    /// W3C-2a, `AC-NS.2.1`: read each page of a 1,024-page data file once, in order, through a
    /// shared pool whose source would grant every page. Expect: each page as written, each a miss;
    /// the pool holding the pages of `g` frames with `g (g - 1) / 2` at most the pages read (it
    /// grows only when every frame was used since it last grew, and a page read once is used only
    /// as it is read in, so its `k`th frame waits for `k - 1` misses), not the 1,024 a pool
    /// growing on every miss holds.
    #[test]
    fn w3c2a_a_scan_read_once_takes_the_frames_of_the_pages_before_it() {
        let pages = 1024u64;
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::backed_in(Room::Shared(source), data_disk(pages), pages).unwrap();
        for p in 1..=pages {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert_eq!(pool.counts().misses, pages);
        let frames = pool.held().pages / page_bytes();
        assert!(
            frames >= 1 && frames * (frames - 1) / 2 <= pages,
            "{frames} pages held after reading {pages} once"
        );
    }

    /// W3C-2a, `AC-NS.2.1`: scan the 64 pages of a data file once, then read 16 of them round
    /// after round, through a shared pool whose source would grant every page. Expect: within 16
    /// rounds one that misses nothing, the pool holding those 16 pages but not the scan's 64, and
    /// the next round missing nothing; each page as written.
    #[test]
    fn w3c2a_pages_read_again_and_again_come_to_be_held() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::backed_in(Room::Shared(source), data_disk(64), 64).unwrap();
        for p in 1..=64 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        let rounds = read_until_held(&pool, 17..=32);
        assert!(rounds <= 16, "{rounds} rounds");
        let held = pool.held().pages / page_bytes();
        assert!((16..64).contains(&held), "{held} pages held");
        let misses = pool.counts().misses;
        for p in 17..=32 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert_eq!(pool.counts().misses, misses);
    }

    /// W3C-2a, `AC-NS.2.1`: hand out and write 64 pages through a shared pool over a disk (every
    /// frame dirty), copy them over the data file and settle them as a checkpoint does, then hand
    /// out and write 64 more. Expect: the second 64 take the first 64's frames once they are
    /// clean, the pool holding fewer than the 128 pages' buffers a pool growing on every page
    /// holds; every page reads back as written.
    #[test]
    fn w3c2a_pages_a_checkpoint_made_clean_give_their_frames_to_new_pages() {
        let sim = Arc::new(Simulated::new(3, 1).unwrap());
        let disk: Arc<dyn Disk> = sim.clone();
        let pool = Pool::backed_in(Room::Shared(Arc::new(Capped::new(u64::MAX))), disk, 0).unwrap();
        let first: Vec<u64> = (0..64).map(|_| pool.allocate().unwrap()).collect();
        for &p in &first {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        let epoch = pool.begin_copy().unwrap();
        pool.copy_owed(epoch, pool.allocated(), &mut |p, bytes| {
            sim.write_at(File::Data, page_offset(p)?, bytes)
        })
        .unwrap();
        assert_eq!(pool.settle(epoch, pool.allocated()).unwrap(), 64);
        let second: Vec<u64> = (0..64).map(|_| pool.allocate().unwrap()).collect();
        for &p in &second {
            fill(p, 2)(&mut pool.write(p).unwrap());
        }
        let held = pool.held().pages / page_bytes();
        assert!(held < 128, "{held} pages held");
        for (pages, round) in [(&first, 1), (&second, 2)] {
            for &p in pages {
                assert!(holds(&pool.read(p).unwrap(), p, round), "page {p}");
            }
        }
    }

    /// W3C-2a, `AC-NS.2.1`: four readers each read every page of a 256-page data file four times
    /// over, each from its own starting page, through a shared pool whose frames go to whichever
    /// page misses. Expect: every read returns its page's bytes, none refused; nothing spilled.
    #[test]
    fn w3c2a_readers_sharing_frames_by_reuse_read_every_page_as_written() {
        let pages = 256u64;
        let source = Arc::new(Capped::new(u64::MAX));
        let pool =
            Arc::new(Pool::backed_in(Room::Shared(source), data_disk(pages), pages).unwrap());
        let readers: Vec<_> = (0..4u64)
            .map(|r| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    for _ in 0..4 {
                        for k in 0..pages {
                            let p = (k + r * pages / 4) % pages + 1;
                            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
                        }
                    }
                })
            })
            .collect();
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(pool.counts().spilled, 0);
    }

    /// A disk whose data file holds pages 1 to `pages`, page `n`'s bytes `fill(n, 0)`.
    fn data_disk(pages: u64) -> Arc<Simulated> {
        let sim = Arc::new(Simulated::new(3, 1).unwrap());
        let mut buf = vec![0u8; PAGE_SIZE];
        for p in 1..=pages {
            fill(p, 0)(&mut buf);
            sim.write_at(File::Data, page_offset(p).unwrap(), &buf)
                .unwrap();
        }
        sim
    }

    /// Do: the same reads (sequential, backwards, strided, sequential again, across pages in the
    /// data file, pages written since and spilled, and pages handed out since) with read-ahead off
    /// and on. Expect: the same bytes, each page's as last written; with it off one read a page,
    /// with it on pages read ahead and fewer reads than pages (query speed step 2).
    #[test]
    fn qs2_answers_are_identical_with_read_ahead_on_and_off() {
        let mut order: Vec<u64> = (1..=64).collect();
        order.extend((1..=64).rev());
        order.extend((0..64).map(|k| (k * 7) % 64 + 1));
        order.extend(1..=64);
        let mut seen = Vec::new();
        for on in [false, true] {
            let disk: Arc<dyn Disk> = data_disk(64);
            let pool = Pool::backed(8, disk, 64).unwrap();
            pool.set_read_ahead(on);
            pool.run_pages.store(5, Ordering::Relaxed);
            let extra: Vec<u64> = (0..16).map(|_| pool.allocate().unwrap()).collect();
            for &p in &extra {
                fill(p, 3)(&mut pool.write(p).unwrap());
            }
            for p in (1..=64).step_by(9) {
                fill(p, 5)(&mut pool.write(p).unwrap());
            }
            let round = |p: u64| match p {
                65.. => 3,
                p if (p - 1) % 9 == 0 => 5,
                _ => 0,
            };
            let mut got = Vec::new();
            for &p in order.iter().chain(&extra).chain(&extra) {
                let r = pool.read(p).unwrap();
                assert!(holds(&r, p, round(p)), "page {p}, read-ahead {on}");
                got.push(r.to_vec());
            }
            seen.push((got, pool.counts()));
        }
        assert!(seen[0].0 == seen[1].0);
        let (off, on) = (seen[0].1, seen[1].1);
        assert_eq!(
            (off.reads, off.ahead, off.longest),
            (off.misses, 0, 1),
            "{off:?}"
        );
        assert!(
            on.ahead > 0 && on.reads < on.misses && on.longest > 1,
            "{on:?}"
        );
    }

    /// Do: a pool of 6 frames, one held latched, asked for runs of 1,000 pages over a walk of 100.
    /// Expect: every page as written; runs read, none longer than the frames less one, and no
    /// frame made past the 6 (query speed step 2: read-ahead never reads past the budget).
    #[test]
    fn qs2_read_ahead_never_reads_past_the_budget() {
        let disk: Arc<dyn Disk> = data_disk(200);
        let pool = Pool::backed(6, disk, 200).unwrap();
        pool.set_read_ahead(true);
        pool.run_pages.store(1_000, Ordering::Relaxed);
        let hot = pool.read(150).unwrap();
        for p in 1..=100 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        drop(hot);
        let c = pool.counts();
        assert!(
            c.longest > 1 && c.longest <= 5 && c.reads < c.misses,
            "{c:?}"
        );
        assert!(pool.unused.load(Ordering::Relaxed) <= pool.capacity());
        // A pool of one frame reads no runs.
        let one = Pool::backed(1, data_disk(8), 8).unwrap();
        one.set_read_ahead(true);
        one.run_pages.store(8, Ordering::Relaxed);
        for p in 1..=8 {
            assert!(holds(&one.read(p).unwrap(), p, 0));
        }
        assert_eq!(one.counts().longest, 1);
    }

    /// Do: damage page 6 in the data file after the pool opened, then walk pages 1 to 12 with runs
    /// of 8. Expect: pages 1 to 5 and 7 to 12 as written, page 6 refused as corrupt (a page read
    /// ahead is checked once as it comes in, and one that fails is never served).
    #[test]
    fn qs2_a_page_read_ahead_that_fails_its_checksum_is_not_served() {
        let sim = data_disk(32);
        let disk: Arc<dyn Disk> = sim.clone();
        let pool = Pool::backed(16, disk, 32).unwrap();
        pool.set_read_ahead(true);
        pool.run_pages.store(8, Ordering::Relaxed);
        sim.write_at(File::Data, page_offset(6).unwrap() + 3, &[0xEE])
            .unwrap();
        for p in 1..=5 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert!(matches!(pool.read(6), Err(LimboError::Corrupt(_))));
        for p in 7..=12 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert!(pool.counts().ahead > 0, "{:?}", pool.counts());
    }

    /// Do: a walk over a directory's files (one `preadv` a run on Unix). Expect: every page as
    /// written, in fewer reads than pages where the disk reads runs whole, one a page elsewhere.
    #[test]
    fn qs2_runs_over_files_read_each_page_as_written() {
        let dir = tempfile::tempdir().unwrap();
        let files = super::super::disk::Files::open(dir.path(), 1).unwrap();
        let mut buf = vec![0u8; PAGE_SIZE];
        for p in 1..=40 {
            fill(p, 0)(&mut buf);
            files
                .write_at(File::Data, page_offset(p).unwrap(), &buf)
                .unwrap();
        }
        let whole = files.reads_runs();
        let pool = Pool::backed(16, Arc::new(files), 40).unwrap();
        pool.set_read_ahead(true);
        pool.run_pages.store(8, Ordering::Relaxed);
        for p in 1..=40 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        let c = pool.counts();
        assert_eq!(c.reads < c.misses, whole, "{c:?}");
    }

    /// Do: walk 40 pages with runs of 8 in a pool whose frames come from a source with room for
    /// three pages (CP-T1.3's shared pool). Expect: every page as written, no read refused, no
    /// page held past the three the source grants (a refused page ends a run, never a read).
    #[test]
    fn qs2_read_ahead_takes_only_the_frames_a_shared_source_grants() {
        let _global = super::super::memory::test_global_memory_lock();
        let source = Arc::new(Capped::new(room_for_three_pages()));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(40), 40).unwrap();
        pool.set_read_ahead(true);
        pool.run_pages.store(8, Ordering::Relaxed);
        for p in 1..=40 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert_eq!(pool.frames_made(), 7);
        assert_eq!(pool.held().pages, 3 * 4096);
        assert_eq!(source.held(), state_bytes() * 7 + 3 * 4096);
        let c = pool.counts();
        assert!(
            c.longest > 1 && c.longest <= 3 && c.reads < c.misses,
            "{c:?}"
        );
    }

    /// Do: a run of 2,000 pages read with one `Disk::read_run` over a file (past `IOV_MAX`
    /// buffers, 1,024 on Linux and macOS), and one ending past the file's end. Expect: every page
    /// as written, and the bytes read stop at the file's end.
    #[test]
    fn qs2_a_run_past_iov_max_reads_every_page() {
        let dir = tempfile::tempdir().unwrap();
        let files = super::super::disk::Files::open(dir.path(), 1).unwrap();
        let mut buf = vec![0u8; PAGE_SIZE];
        for p in 1..=2_000 {
            fill(p, 0)(&mut buf);
            files
                .write_at(File::Data, page_offset(p).unwrap(), &buf)
                .unwrap();
        }
        let mut frames = vec![vec![0u8; PAGE_SIZE]; 2_010];
        let mut bufs: Vec<&mut [u8]> = frames.iter_mut().map(|f| &mut f[..]).collect();
        let got = files
            .read_run(File::Data, page_offset(1).unwrap(), &mut bufs)
            .unwrap();
        assert_eq!(got, 2_000 * PAGE_SIZE);
        for (k, f) in frames.iter().take(2_000).enumerate() {
            let p = u64::try_from(k).unwrap() + 1;
            assert!(holds(f, p, 0), "page {p}");
        }
    }

    /// The fit: `ceil(fixed / each)` once two sizes were read, twice the largest read before.
    #[test]
    fn qs2_a_run_is_the_measured_fixed_cost_over_the_cost_of_a_page() {
        let mut f = Fit::default();
        assert_eq!(f.target(), 2);
        f.add(1, 10_100.0);
        assert_eq!(f.target(), 2);
        f.add(2, 10_200.0);
        assert_eq!(f.target(), 100);
        let mut flat = Fit::default();
        flat.add(1, 500.0);
        flat.add(4, 500.0);
        assert_eq!(flat.target(), 8);
    }

    /// T-NS.2.10: a pool whose capacity is far past this machine's memory hands out pages across
    /// several runs of frames. Expect: each page its own frame, its bytes as written.
    #[test]
    fn ns2_frames_are_made_as_pages_are_handed_out() {
        let pool = Pool::new(1 << 40);
        for n in 1..=40u8 {
            let page = pool.allocate().unwrap();
            pool.write(page).unwrap()[0] = n;
        }
        for n in 1..=40u8 {
            assert_eq!(pool.read(u64::from(n)).unwrap()[0], n);
        }
    }

    /// W3C-2a r8, `AC-NS.2.1`, CLAUDE.md §2: a shared pool over a 16-page data file, every page
    /// held, then eight rounds of two reclaim passes (letting every page go) and a read of the 16
    /// pages. Expect: each page as written; the frames made the same after every round, the source
    /// never holding more than before the first, and exactly the frames' state and the pages held:
    /// the frames reclaim emptied are taken again, never new ones.
    #[test]
    fn w3c2a_frames_reclaim_let_go_of_are_taken_again_before_the_pool_grows() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(16), 16).unwrap();
        read_until_held(&pool, 1..=16);
        let made = pool.frames_made();
        let before = source.held();
        for round in 0..8 {
            pool.reclaim().unwrap();
            pool.reclaim().unwrap();
            for p in 1..=16 {
                assert!(
                    holds(&pool.read(p).unwrap(), p, 0),
                    "round {round}, page {p}"
                );
            }
            assert_eq!(pool.frames_made(), made, "round {round}");
            assert!(source.held() <= before, "round {round}");
            let state = state_bytes() * u64::try_from(made).unwrap();
            assert_eq!(source.held(), state + pool.held().pages, "round {round}");
        }
    }

    /// W3C-2a r8, `AC-NS.2.1`: a pool of four frames over a 12-page data file holding three pages
    /// written and one read, the three written again before each of eight misses on the other
    /// pages. Expect: each page as written, and none spilled: with no room to grow, each miss takes
    /// the clean frame, never a dirty one whose page must go to the spill file first.
    #[test]
    fn w3c2a_a_full_pool_takes_its_clean_frame_before_it_spills_a_dirty_one() {
        let pool = Pool::backed(4, data_disk(12), 12).unwrap();
        for p in 4..=12u64 {
            for w in 1..=3u64 {
                fill(w, 1)(&mut pool.write(w).unwrap());
            }
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert_eq!(pool.counts().spilled, 0);
        assert_eq!(pool.counts().misses, 3 + 9);
        for w in 1..=3u64 {
            assert!(holds(&pool.read(w).unwrap(), w, 1), "page {w}");
        }
    }

    /// W3C-2a r8, `AC-NS.2.1`, CLAUDE.md §2: a load of 64 new pages while a reader holds the
    /// latch of the one clean page. Expect: CLOCK's hand moves at most twice the frames made in all,
    /// not a sweep of the frames a miss: a clean frame that can't be had keeps no miss sweeping;
    /// each page as written.
    #[test]
    fn w3c2a_a_load_beside_a_latched_clean_page_sweeps_for_it_at_most_twice() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::backed_in(Room::Shared(source), data_disk(1), 1).unwrap();
        let latched = pool.read(1).unwrap();
        let hand = pool.hand.load(Ordering::Relaxed);
        let mut pages = Vec::new();
        for n in 0..64u8 {
            let p = pool.allocate().unwrap();
            pool.write(p).unwrap()[0] = n;
            pages.push((p, n));
        }
        let looked = pool.hand.load(Ordering::Relaxed) - hand;
        let made = pool.frames_made();
        assert!(looked <= 2 * made, "{looked} frames looked at, {made} made");
        assert!(holds(&latched, 1, 0));
        drop(latched);
        for (p, n) in pages {
            assert_eq!(pool.read(p).unwrap()[0], n, "page {p}");
        }
    }

    /// W3C-2a r9, CLAUDE.md §2, §3: two pages written, a checkpoint's copy of them refused for
    /// memory, then the keep of a writer that saw the copy under way and latched its page before
    /// the copy ended. Expect: nothing kept once the copy ends, nor after the late keep; the next
    /// checkpoint's copy hands both pages as written.
    #[test]
    fn w3c2a_a_writer_keeping_a_page_as_a_refused_copy_ends_keeps_nothing() {
        let pool = Pool::backed(4, data_disk(2), 2).unwrap();
        for p in 1..=2 {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        let epoch = pool.begin_copy().unwrap();
        let copying = pool.copying.load(Ordering::Acquire);
        pool.refuse_next_copy();
        assert!(matches!(
            pool.copy_owed(epoch, 2, &mut |_, _| Ok(())),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(pool.kept.iter().all(|s| s.lock().is_empty()));
        let bytes = pool.read(2).unwrap().to_vec();
        pool.keep(2, pool.slot(2).unwrap(), &bytes, copying);
        assert!(pool.kept.iter().all(|s| s.lock().is_empty()));
        let epoch = pool.begin_copy().unwrap();
        let mut owed = Vec::new();
        pool.copy_owed(epoch, 2, &mut |p, b| {
            owed.push((p, holds(b, p, 1)));
            Ok(())
        })
        .unwrap();
        assert_eq!(owed, vec![(1, true), (2, true)]);
        assert!(pool.kept.iter().all(|s| s.lock().is_empty()));
    }

    /// W3C-2a r9, CLAUDE.md §2: every page of a 4-page data file held and just read (each frame
    /// hot), a sweep marking the pool, the window of a frame's use started again, then the mark of
    /// a sweep that began before it landing after it. Expect: the mark never falls, and the next
    /// miss still sweeps and finds the clean frames the window's start left cold.
    #[test]
    fn w3c2a_a_late_sweep_mark_keeps_no_miss_from_frames_made_cold() {
        let source = Arc::new(Capped::new(u64::MAX));
        let pool = Pool::backed_in(Room::Shared(source), data_disk(4), 4).unwrap();
        read_until_held(&pool, 1..=4);
        let late = pool.cleaned.load(Ordering::Acquire) + 1;
        assert!(matches!(pool.reusable().unwrap(), Clean::Hot));
        let swept = pool.swept.load(Ordering::Acquire);
        pool.age_clean().unwrap();
        assert!(pool.swept.load(Ordering::Acquire) >= swept);
        pool.swept.fetch_max(late, Ordering::AcqRel);
        assert!(matches!(pool.reusable().unwrap(), Clean::Cold(_)));
    }

    /// A shared pool over a 2-page data file, `limit` bytes its source's room, its one frame
    /// emptied by reclaim, then its source left room for the next run of frames' state and not
    /// for a page. The pool and the frames made.
    fn starved(limit: u64) -> (Pool, usize) {
        let source = Arc::new(Capped::new(limit));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(2), 2).unwrap();
        pool.set_read_ahead(false);
        assert!(holds(&pool.read(1).unwrap(), 1, 0));
        pool.reclaim().unwrap();
        pool.reclaim().unwrap();
        assert_eq!(pool.held().pages, 0);
        let made = pool.frames_made();
        let k = (made + 1).ilog2();
        let run = state_bytes() * u64::try_from(run_start(k + 1) - run_start(k)).unwrap();
        assert!(run < page_bytes());
        source
            .take("a test's squeeze", limit - source.held() - run)
            .unwrap();
        (pool, made)
    }

    /// W3C-2a r9, CLAUDE.md §2, §3: a miss, then a read-ahead's frame, in a [`starved`] pool.
    /// Expect: the miss refused for memory by the source (its limit the source's), the read-ahead
    /// given no frame; no run of frames made for either.
    #[test]
    fn w3c2a_a_page_refused_to_an_emptied_frame_makes_no_more_frames() {
        let _global = super::super::memory::test_global_memory_lock();
        let limit = 1 << 20;
        let (pool, made) = starved(limit);
        match pool.read(2) {
            Err(LimboError::MemoryBudget(full)) => assert_eq!(full.limit, limit),
            other => panic!("{:?}", other.map(|r| r.version())),
        }
        assert_eq!(pool.frames_made(), made);
        let (pool, made) = starved(limit);
        let (mut at, mut looked, mut reuse) = (0, 0, true);
        assert!(pool
            .cold_victim(&mut at, &mut looked, &mut reuse)
            .unwrap()
            .is_none());
        assert_eq!(pool.frames_made(), made);
    }

    /// W3C-2c (rev-w3c2a-r3-agy P3), CLAUDE.md §3: a shared pool without a disk whose source has
    /// room for its first frame and page but not for its second run of frames' state, asked for a
    /// second page; and a pool over a disk whose source has no room for its first run's state,
    /// asked for a page. Expect: each refused for memory by the source, the refusal's limit the
    /// source's (neither `DatabaseFull` nor a limit of the pool's own), and no run of frames made.
    #[test]
    fn w3c2c_a_run_of_frames_the_source_refuses_is_refused_for_memory() {
        let _global = super::super::memory::test_global_memory_lock();
        let limit = state_bytes() + page_bytes();
        let pool = Pool::shared(Arc::new(Capped::new(limit)));
        let first = pool.allocate().unwrap();
        pool.write(first).unwrap()[0] = 1;
        match pool.allocate() {
            Err(LimboError::MemoryBudget(full)) => assert_eq!(full.limit, limit),
            other => panic!("{other:?}"),
        }
        assert_eq!(pool.frames_made(), 1);
        assert_eq!(pool.read(first).unwrap()[0], 1);
        let limit = state_bytes() - 1;
        let source = Arc::new(Capped::new(limit));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(1), 1).unwrap();
        match pool.read(1) {
            Err(LimboError::MemoryBudget(full)) => assert_eq!(full.limit, limit),
            other => panic!("{:?}", other.map(|r| r.version())),
        }
        assert_eq!(pool.frames_made(), 0);
        assert_eq!(source.held(), 0);
    }

    /// W3C-2c (rev-w3c2a-r3-agy P4), CLAUDE.md §2: a shared pool over a 2-page data file, both
    /// pages read and let go, page 1 written (its frame dirty, which a sweep for a clean frame
    /// passes) with its reference bit clear, the other frame listed empty, then its source left no
    /// room for a page; a read-ahead asks for a frame. Expect: the frame holding page 1, CLOCK's
    /// cold one, though the listed frame's page was refused, and no run of frames made.
    #[test]
    fn w3c2c_a_read_ahead_refused_a_page_buffer_still_reuses_a_cold_resident_frame() {
        let _global = super::super::memory::test_global_memory_lock();
        let limit = 1 << 20;
        let source = Arc::new(Capped::new(limit));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(2), 2).unwrap();
        pool.set_read_ahead(false);
        assert!(holds(&pool.read(1).unwrap(), 1, 0));
        assert!(holds(&pool.read(2).unwrap(), 2, 0));
        pool.reclaim().unwrap();
        pool.reclaim().unwrap();
        assert_eq!(pool.held().pages, 0);
        fill(1, 1)(&mut pool.write(1).unwrap());
        let i = pool.slots.get(1).and_then(Slot::frame).unwrap();
        pool.frame(i)
            .unwrap()
            .referenced
            .store(false, Ordering::Relaxed);
        assert_eq!(pool.held().pages, page_bytes());
        source
            .take("a test's squeeze", limit - source.held())
            .unwrap();
        let made = pool.frames_made();
        let (mut at, mut looked, mut reuse) = (0, 0, true);
        let Some((j, g)) = pool.cold_victim(&mut at, &mut looked, &mut reuse).unwrap() else {
            panic!("no frame for the read-ahead");
        };
        assert_eq!(j, i);
        let mut bytes = [0u8; PAGE_SIZE];
        pool.slab_frame(g.unwrap())
            .unwrap()
            .read_bytes_locked(&mut bytes);
        assert!(holds(&bytes, 1, 1));
        drop(g);
        assert_eq!(pool.frames_made(), made);
    }

    /// W3C-2c, AC-NS.2.1, CLAUDE.md §2: a sequential walk over a 256-page data file, as a column
    /// copy's rebuild reads a table's rows, its read-ahead runs four pages each, in a pool whose
    /// source has room for every page; then the walk again after a checkpoint's reclaim emptied
    /// the frames. Expect: each page as written; never more pages held than the pool's rule allows
    /// a walk of `pages` (it grows by a run at most each time every clean frame was used since it
    /// last grew, so `pool` frames take `pool² / 2(run + 1)` pages walked: `pool` at most
    /// `√(2(run + 1)·pages)`, and the run under way), never the file.
    #[test]
    fn w3c2c_a_sequential_walk_holds_its_runs_not_the_file() {
        let pages = 256u64;
        let run = 4u64;
        let bound = (2 * (run + 1) * pages).isqrt() + run + 1;
        let pool = Pool::backed_in(
            Room::Shared(Arc::new(Capped::new(u64::MAX))),
            data_disk(pages),
            pages,
        )
        .unwrap();
        pool.set_read_ahead(true);
        pool.run_pages.store(run, Ordering::Relaxed);
        for walk in 0..2 {
            let mut most = 0u64;
            for p in 1..=pages {
                assert!(holds(&pool.read(p).unwrap(), p, 0), "walk {walk} page {p}");
                most = most.max(pool.held().pages);
            }
            assert!(pool.counts().ahead > 0);
            assert!(
                most <= bound * page_bytes(),
                "walk {walk}: {} pages held, {bound} the bound",
                most / page_bytes()
            );
            pool.reclaim().unwrap();
            pool.reclaim().unwrap();
            assert_eq!(pool.held().pages, 0);
        }
    }

    /// W3C-2c (rev-w3c2c-agy P4), CLAUDE.md §2: a shared pool over a 4-page data file, pages 1
    /// and 2 read until each frame is hot, its source then left no room for a page, and a
    /// read-ahead asking for a frame (its sweep finds the clean frames hot and the pool can't
    /// grow: none given); room given back, then pages 3 and 4 read. Expect: page 3's miss grows
    /// the pool and starts the window of a frame's use again, so page 4's reuses a clean frame
    /// CLOCK then finds cold: three page buffers held, not four.
    #[test]
    fn w3c2c_a_read_ahead_refused_room_keeps_no_miss_from_aging_hot_clean_frames() {
        let _global = super::super::memory::test_global_memory_lock();
        let limit = 1 << 20;
        let source = Arc::new(Capped::new(limit));
        let pool = Pool::backed_in(Room::Shared(source.clone()), data_disk(4), 4).unwrap();
        pool.set_read_ahead(false);
        read_until_held(&pool, 1..=2);
        let squeeze = limit - source.held();
        source.take("a test's squeeze", squeeze).unwrap();
        let (mut at, mut looked, mut reuse) = (0, 0, true);
        assert!(pool
            .cold_victim(&mut at, &mut looked, &mut reuse)
            .unwrap()
            .is_none());
        source.give(squeeze);
        for p in 3..=4 {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
        assert_eq!(pool.held().pages, 3 * page_bytes());
    }

    /// W3C-2c (rev-w3c2c-r2-agy P2, rev-w3c2c-r3-codex P4), AC-NS.2.1, CLAUDE.md §2: a 128-frame
    /// backed pool full of cold dirty pages beside one hot clean frame (128 dirty pages written,
    /// page 129 read and pinned, page 130 read with read-ahead on so `last_in == 130` and its
    /// clean frame stays hot, then page 129 unpinned), followed by a 64-page sequential read-ahead
    /// on page 131. Expect: the run reads ahead into the cold dirty frames (`longest == 64`),
    /// every page holds its bytes, CLOCK's hand advances at most `2 * n`, and total `cold_victim`
    /// inspections across BOTH the `hand` sweep and the fallback `while *looked < n` sweep are
    /// at most `2 * n` (never `O(want * n)`).
    #[test]
    fn w3c2c_full_pool_read_run_sweeps_at_most_once_per_run() {
        let n = 128usize;
        let run = 64u64;
        let pool = Pool::backed(n, data_disk(256), 256).unwrap();
        pool.set_read_ahead(false);
        for p in 1..=u64::try_from(n).unwrap() {
            fill(p, 1)(&mut pool.write(p).unwrap());
        }
        assert!(holds(&pool.read(129).unwrap(), 129, 0));
        let pin = pool.read(129).unwrap();
        pool.set_read_ahead(true);
        assert!(holds(&pool.read(130).unwrap(), 130, 0));
        drop(pin);
        pool.run_pages.store(run, Ordering::Relaxed);
        let hand_before = pool.hand.load(Ordering::Relaxed);
        let run_hand_before = pool.cold_victim_hand_visits.load(Ordering::Relaxed);
        let fallback_before = pool.cold_victim_fallback_visits.load(Ordering::Relaxed);
        assert!(holds(&pool.read(131).unwrap(), 131, 0));
        let swept = pool.hand.load(Ordering::Relaxed) - hand_before;
        let run_hand = pool.cold_victim_hand_visits.load(Ordering::Relaxed) - run_hand_before;
        let fallback = pool.cold_victim_fallback_visits.load(Ordering::Relaxed) - fallback_before;
        let run_visits = run_hand + fallback;
        assert_eq!(pool.counts().longest, run);
        assert!(
            swept <= 2 * n,
            "{swept} frames swept across a {run}-page run in a {n}-frame pool"
        );
        assert!(
            run_hand > 0 && run_hand <= n,
            "{run_hand} hand frames inspected by cold_victim across a {run}-page run in a {n}-frame pool"
        );
        assert!(
            fallback >= usize::try_from(run - 1).unwrap() && fallback <= n,
            "{fallback} fallback frames inspected across a {run}-page run in a {n}-frame pool"
        );
        assert!(
            run_visits <= 2 * n,
            "{run_visits} cold_victim inspections ({run_hand} hand + {fallback} fallback) across a {run}-page run in a {n}-frame pool"
        );
        assert!(
            swept + fallback <= 3 * n,
            "{swept} hand + {fallback} fallback frames inspected across a {run}-page run in a {n}-frame pool"
        );
        for p in 131..131 + run {
            assert!(holds(&pool.read(p).unwrap(), p, 0), "page {p}");
        }
    }

    /// W4-C3 R2 (`pool-order`): `Pool::frame_at` and page buffer allocation must NEVER hold
    /// `self.growing`, `self.empty`, or a frame's `page` latch across `Source::take` or any
    /// `reclaim_idle_credits()` callback (including a `Source` like `StorageMemory` that invokes
    /// `reclaim_idle_credits()` directly inside `Source::take`).
    #[test]
    fn w4_c3_r2_frame_at_and_page_alloc_never_hold_pool_locks_during_reclaim() {
        let _global = super::super::memory::test_global_memory_lock();
        struct ReclaimingSource {
            inner: Capped,
        }
        impl Source for ReclaimingSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                match self.inner.take(what, bytes) {
                    Ok(()) => Ok(()),
                    Err(LimboError::MemoryBudget(_)) => {
                        super::super::memory::reclaim_idle_credits();
                        self.inner.take(what, bytes)
                    }
                    Err(other) => Err(other),
                }
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case A: `frame_at` hits `MemoryBudget` inside a reclaiming `Source` (`StorageMemory`-like).
        {
            let cap: u64 = 64 * 1024;
            let src = Arc::new(ReclaimingSource {
                inner: Capped::new(cap),
            });
            let pool = Arc::new(Pool::shared(src.clone()));
            src.inner.take("pin", cap).unwrap();

            let pool_cb = Arc::clone(&pool);
            let hits = Arc::new(AtomicUsize::new(0));
            let hits_cb = Arc::clone(&hits);
            let growing_locked = Arc::new(AtomicUsize::new(0));
            let growing_locked_cb = Arc::clone(&growing_locked);
            let empty_locked = Arc::new(AtomicUsize::new(0));
            let empty_locked_cb = Arc::clone(&empty_locked);
            let _hook = super::super::memory::register_reclaimer(Arc::new(move || {
                hits_cb.fetch_add(1, Ordering::AcqRel);
                if pool_cb.growing.try_lock().is_none() {
                    growing_locked_cb.fetch_add(1, Ordering::AcqRel);
                }
                if pool_cb.empty.iter().any(|s| s.try_lock().is_none()) {
                    empty_locked_cb.fetch_add(1, Ordering::AcqRel);
                }
                0
            }));

            assert!(matches!(pool.allocate(), Err(LimboError::MemoryBudget(_))));
            assert!(
                hits.load(Ordering::Acquire) > 0,
                "expected reclaim callback to fire on tight frame_at"
            );
            assert_eq!(
                growing_locked.load(Ordering::Acquire),
                0,
                "reclaim callback must NEVER fire while Pool::growing is held"
            );
            assert_eq!(
                empty_locked.load(Ordering::Acquire),
                0,
                "reclaim callback must NEVER fire while Pool::empty is held"
            );
            drop(_hook);
            src.give(cap);
        }

        // Case B: `frame_at(0)` succeeds (enough room for 1 frame's state), then page buffer
        // allocation hits `MemoryBudget`: `growing`, `empty`, and `frame(0).page` must all be free!
        {
            let cap: u64 = 64 * 1024;
            let src = Arc::new(ReclaimingSource {
                inner: Capped::new(cap),
            });
            let pool = Arc::new(Pool::shared(src.clone()));
            let pin = cap - state_bytes();
            src.inner.take("pin", pin).unwrap();

            let pool_cb = Arc::clone(&pool);
            let hits = Arc::new(AtomicUsize::new(0));
            let hits_cb = Arc::clone(&hits);
            let growing_locked = Arc::new(AtomicUsize::new(0));
            let growing_locked_cb = Arc::clone(&growing_locked);
            let empty_locked = Arc::new(AtomicUsize::new(0));
            let empty_locked_cb = Arc::clone(&empty_locked);
            let page_locked = Arc::new(AtomicUsize::new(0));
            let page_locked_cb = Arc::clone(&page_locked);
            let _hook = super::super::memory::register_reclaimer(Arc::new(move || {
                hits_cb.fetch_add(1, Ordering::AcqRel);
                if pool_cb.growing.try_lock().is_none() {
                    growing_locked_cb.fetch_add(1, Ordering::AcqRel);
                }
                if pool_cb.empty.iter().any(|s| s.try_lock().is_none()) {
                    empty_locked_cb.fetch_add(1, Ordering::AcqRel);
                }
                if let Some(run) = pool_cb.runs.first().and_then(|c| c.get()) {
                    if let Some(fr) = run.first() {
                        if fr.page.try_write().is_none() {
                            page_locked_cb.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                }
                0
            }));

            assert!(matches!(pool.allocate(), Err(LimboError::MemoryBudget(_))));
            assert!(
                hits.load(Ordering::Acquire) > 0,
                "expected reclaim callback to fire on tight page allocation"
            );
            assert_eq!(growing_locked.load(Ordering::Acquire), 0);
            assert_eq!(empty_locked.load(Ordering::Acquire), 0);
            assert_eq!(
                page_locked.load(Ordering::Acquire),
                0,
                "reclaim callback must NEVER fire while frame.page latch is held"
            );
            drop(_hook);
            src.give(pin);
        }
    }

    /// W4-C3 R3 (`frame_run_race`, P3): two concurrent misses needing the same unmade run (run 8)
    /// under budget for exactly one run + two pages must single-flight run creation so both return
    /// `Ok(256)` / `Ok(257)` while holding zero pool locks (`growing`, `empty`) during `Source::take`
    /// and `reclaim_idle_credits()`.
    #[test]
    fn w4_c3_r3_concurrent_same_run_miss_single_flights_without_holding_locks() {
        use std::sync::{Condvar, Mutex as StdMutex};
        use std::time::Duration;

        let _global = super::super::memory::test_global_memory_lock();

        #[derive(Default)]
        struct GateState {
            a_in_take: bool,
            release_a: bool,
        }

        struct PausedRunSource {
            limit: AtomicU64,
            held: AtomicU64,
            run8_takes: AtomicUsize,
            arm: AtomicBool,
            gate: Arc<(StdMutex<GateState>, Condvar)>,
        }

        impl Source for PausedRunSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                if what == "a page pool's run of frames" && bytes == 256 * state_bytes() {
                    self.run8_takes.fetch_add(1, Ordering::AcqRel);
                }
                let limit = self.limit.load(Ordering::Acquire);
                match self
                    .held
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |h| {
                        h.checked_add(bytes).filter(|after| *after <= limit)
                    }) {
                    Ok(_) => {
                        if what == "a page pool's run of frames"
                            && self.arm.swap(false, Ordering::AcqRel)
                        {
                            // Exercise process-wide reclaim while paused in `Source::take` to verify
                            // zero pool locks are held.
                            super::super::memory::reclaim_idle_credits();
                            let (m, cv) = &*self.gate;
                            let mut g = m.lock().unwrap();
                            g.a_in_take = true;
                            cv.notify_all();
                            let _ = cv
                                .wait_timeout_while(g, Duration::from_secs(5), |s| !s.release_a)
                                .unwrap();
                        }
                        Ok(())
                    }
                    Err(held) => Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                        what,
                        asked: bytes,
                        held,
                        limit,
                    }))),
                }
            }

            fn give(&self, bytes: u64) {
                let res = self
                    .held
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |h| {
                        h.checked_sub(bytes)
                    });
                assert!(res.is_ok(), "give({bytes}) underflowed");
            }

            fn room(&self) -> Result<u64> {
                Ok(self
                    .limit
                    .load(Ordering::Acquire)
                    .saturating_sub(self.held.load(Ordering::Acquire)))
            }
        }

        let gate = Arc::new((StdMutex::new(GateState::default()), Condvar::new()));
        let src = Arc::new(PausedRunSource {
            limit: AtomicU64::new(u64::MAX),
            held: AtomicU64::new(0),
            run8_takes: AtomicUsize::new(0),
            arm: AtomicBool::new(false),
            gate: Arc::clone(&gate),
        });
        let pool = Arc::new(Pool::shared(src.clone()));
        for _ in 0..255 {
            pool.allocate().unwrap();
        }
        assert_eq!(pool.frames_made(), 255);

        let run8_bytes = 256 * state_bytes();
        let held_before = src.held.load(Ordering::Acquire);
        src.limit.store(
            held_before + run8_bytes + 2 * page_bytes(),
            Ordering::Release,
        );

        let pool_cb = Arc::clone(&pool);
        let growing_locked = Arc::new(AtomicUsize::new(0));
        let growing_locked_cb = Arc::clone(&growing_locked);
        let empty_locked = Arc::new(AtomicUsize::new(0));
        let empty_locked_cb = Arc::clone(&empty_locked);
        let _reclaim_hook = super::super::memory::register_reclaimer(Arc::new(move || {
            if pool_cb.growing.try_lock().is_none() {
                growing_locked_cb.fetch_add(1, Ordering::AcqRel);
            }
            if pool_cb.empty.iter().any(|s| s.try_lock().is_none()) {
                empty_locked_cb.fetch_add(1, Ordering::AcqRel);
            }
            0
        }));

        src.arm.store(true, Ordering::Release);
        let pa = Arc::clone(&pool);
        let a = std::thread::spawn(move || pa.allocate());

        {
            let (m, cv) = &*gate;
            let g = m.lock().unwrap();
            let (_g, timeout) = cv
                .wait_timeout_while(g, Duration::from_secs(5), |s| !s.a_in_take)
                .unwrap();
            assert!(
                !timeout.timed_out(),
                "first miss never entered Source::take for run 8"
            );
        }
        assert!(
            pool.growing.try_lock().is_some(),
            "Pool::growing must NOT be held during Source::take"
        );
        assert!(
            pool.empty.iter().all(|s| s.try_lock().is_some()),
            "Pool::empty must NOT be held during Source::take"
        );

        let (wait_tx, wait_rx) = std::sync::mpsc::channel();
        *pool.run_wait_notify.lock() = Some(wait_tx);

        let pb = Arc::clone(&pool);
        let gate_b = Arc::clone(&gate);
        let b = std::thread::spawn(move || {
            let res = pb.allocate();
            let (m, cv) = &*gate_b;
            let mut g = m.lock().unwrap();
            g.release_a = true;
            cv.notify_all();
            res
        });

        // Wait event-driven until the racing second miss reaches `run_ready.wait`, proving it
        // entered single-flight coordination instead of taking run 8 a second time, then unblock A.
        wait_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("second miss must wait on run_ready while first miss builds run 8");
        assert_eq!(
            src.run8_takes.load(Ordering::Acquire),
            1,
            "second miss must NOT ask Source for run 8 while first miss is in flight"
        );
        {
            let (m, cv) = &*gate;
            let mut g = m.lock().unwrap();
            g.release_a = true;
            cv.notify_all();
        }

        let rb = b.join().unwrap();
        let ra = a.join().unwrap();
        *pool.run_wait_notify.lock() = None;
        drop(_reclaim_hook);

        let mut pages = vec![
            ra.expect("first miss on run 8 must succeed"),
            rb.expect("second racing miss on run 8 must succeed without spurious MemoryBudget"),
        ];
        pages.sort_unstable();
        assert_eq!(pages, vec![256, 257]);
        assert_eq!(
            src.run8_takes.load(Ordering::Acquire),
            1,
            "run 8 must be reserved from Source exactly once"
        );
        assert_eq!(growing_locked.load(Ordering::Acquire), 0);
        assert_eq!(empty_locked.load(Ordering::Acquire), 0);
        drop(pool);
        assert_eq!(src.held.load(Ordering::Acquire), 0);
    }

    /// W4-C3 R3/R4 (P5): when `install_or_refund` finds a frame already holding a `PAGE_SIZE`
    /// buffer, it drops the page write latch, frees the unused buffer, and calls `Source::give`
    /// strictly outside the page write latch before re-acquiring; it returns `Some(guard)` only if
    /// the frame still holds a `PAGE_SIZE` buffer and no loaded page (`fr.tag == 0`), and returns
    /// `None` if a page is loaded on `fr` before or during the dropped-latch refund window.
    #[test]
    fn w4_c3_r3_install_or_refund_frees_and_refunds_outside_page_latch() {
        struct LatchCheckSource {
            inner: Capped,
            pool: OnceLock<crate::sync::Weak<Pool>>,
            give_calls: AtomicUsize,
            latch_held_during_give: AtomicUsize,
            load_tag_during_give: AtomicU64,
        }

        impl Source for LatchCheckSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.inner.take(what, bytes)
            }

            fn give(&self, bytes: u64) {
                if bytes == page_bytes() {
                    if let Some(pool) = self.pool.get().and_then(crate::sync::Weak::upgrade) {
                        self.give_calls.fetch_add(1, Ordering::AcqRel);
                        if let Some(run) = pool.runs.first().and_then(|c| c.get()) {
                            if let Some(fr) = run.first() {
                                if let Some(_g) = fr.page.try_write() {
                                    let simulated_tag =
                                        self.load_tag_during_give.swap(0, Ordering::AcqRel);
                                    if simulated_tag != 0 {
                                        fr.tag.store(simulated_tag, Ordering::Release);
                                    }
                                } else {
                                    self.latch_held_during_give.fetch_add(1, Ordering::AcqRel);
                                }
                            }
                        }
                    }
                }
                self.inner.give(bytes);
            }

            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        let src = Arc::new(LatchCheckSource {
            inner: Capped::new(1024 * 1024),
            pool: OnceLock::new(),
            give_calls: AtomicUsize::new(0),
            latch_held_during_give: AtomicUsize::new(0),
            load_tag_during_give: AtomicU64::new(0),
        });
        let pool = Arc::new(Pool::shared(src.clone()));
        let _ = src.pool.set(Arc::downgrade(&pool));

        // Phase 1: seed frame 0 with a `PAGE_SIZE` buffer and no loaded page (`tag == 0`).
        let fr = pool.frame(0).unwrap();
        let (seed_buf, seed_reserved) = pool.alloc_page_buf().unwrap();
        assert!(seed_reserved);
        let seed_guard = pool
            .install_or_refund(fr, seed_buf, seed_reserved)
            .expect("empty frame 0 installs its initial PAGE_SIZE buffer");
        assert!(seed_guard.is_some());
        assert_eq!(fr.tag.load(Ordering::Acquire), 0);
        drop(seed_guard);

        let held_before = src.inner.held();
        let taken_before = pool.taken.load(Ordering::Acquire);
        let buffers_before = pool.buffers.load(Ordering::Acquire);

        let (extra_buf, reserved) = pool.alloc_page_buf().unwrap();
        assert!(reserved);
        let guard = pool
            .install_or_refund(fr, extra_buf, reserved)
            .expect("frame 0 still holds its PAGE_SIZE buffer");
        assert!(guard.is_some());
        drop(guard);

        assert_eq!(
            src.give_calls.load(Ordering::Acquire),
            1,
            "unused buffer charge must be refunded via Source::give"
        );
        assert_eq!(
            src.latch_held_during_give.load(Ordering::Acquire),
            0,
            "Source::give must NOT be called while frame.page write latch is held"
        );
        assert_eq!(src.inner.held(), held_before);
        assert_eq!(pool.taken.load(Ordering::Acquire), taken_before);
        assert_eq!(pool.buffers.load(Ordering::Acquire), buffers_before);

        // Phase 2: once frame 0 holds a loaded page (`tag == 1`), `install_or_refund` still
        // refunds outside the latch and returns `None` rather than handing out a loaded frame.
        let p = pool.allocate().unwrap();
        assert_eq!(p, 1);
        assert_eq!(fr.tag.load(Ordering::Acquire), 1);
        let held_loaded = src.inner.held();
        let taken_loaded = pool.taken.load(Ordering::Acquire);
        let buffers_loaded = pool.buffers.load(Ordering::Acquire);
        let gives_before_loaded = src.give_calls.load(Ordering::Acquire);

        let (loaded_buf, loaded_reserved) = pool.alloc_page_buf().unwrap();
        assert!(loaded_reserved);
        assert!(
            pool.install_or_refund(fr, loaded_buf, loaded_reserved)
                .is_none(),
            "install_or_refund must return None rather than hand out a loaded frame"
        );
        assert_eq!(
            src.give_calls.load(Ordering::Acquire),
            gives_before_loaded + 1
        );
        assert_eq!(src.latch_held_during_give.load(Ordering::Acquire), 0);
        assert_eq!(src.inner.held(), held_loaded);
        assert_eq!(pool.taken.load(Ordering::Acquire), taken_loaded);
        assert_eq!(pool.buffers.load(Ordering::Acquire), buffers_loaded);

        drop(pool);
        assert_eq!(src.inner.held(), 0);

        // Phase 3: if CLOCK loads a page into an initially unloaded (`tag == 0`) frame while
        // `install_or_refund` drops the latch to refund, re-latching sees `tag != 0` and returns
        // `None`.
        let src2 = Arc::new(LatchCheckSource {
            inner: Capped::new(1024 * 1024),
            pool: OnceLock::new(),
            give_calls: AtomicUsize::new(0),
            latch_held_during_give: AtomicUsize::new(0),
            load_tag_during_give: AtomicU64::new(0),
        });
        let pool2 = Arc::new(Pool::shared(src2.clone()));
        let _ = src2.pool.set(Arc::downgrade(&pool2));
        let fr2 = pool2.frame(0).unwrap();
        let (seed2, r2) = pool2.alloc_page_buf().unwrap();
        drop(
            pool2
                .install_or_refund(fr2, seed2, r2)
                .expect("empty frame 0 installs initial buffer"),
        );
        assert_eq!(fr2.tag.load(Ordering::Acquire), 0);
        let held2_before = src2.inner.held();
        let taken2_before = pool2.taken.load(Ordering::Acquire);
        let buffers2_before = pool2.buffers.load(Ordering::Acquire);

        src2.load_tag_during_give.store(7, Ordering::Release);
        let (race_buf, race_reserved) = pool2.alloc_page_buf().unwrap();
        assert!(race_reserved);
        assert!(
            pool2
                .install_or_refund(fr2, race_buf, race_reserved)
                .is_none(),
            "install_or_refund must return None if CLOCK loads a page while the latch is dropped"
        );
        assert_eq!(fr2.tag.load(Ordering::Acquire), 7);
        assert_eq!(src2.give_calls.load(Ordering::Acquire), 1);
        assert_eq!(src2.latch_held_during_give.load(Ordering::Acquire), 0);
        assert_eq!(src2.inner.held(), held2_before);
        assert_eq!(pool2.taken.load(Ordering::Acquire), taken2_before);
        assert_eq!(pool2.buffers.load(Ordering::Acquire), buffers2_before);

        drop(pool2);
        assert_eq!(src2.inner.held(), 0);
    }

    /// Do: (1) unlink a resident frame from `EvictionRing` and call `restore_eviction_if_resident`
    /// twice; (2) fill a 1-frame pool with a dirty page, fail its `File::Spill` write during
    /// eviction, then clear the fault and evict again.
    /// Expect: `restore_eviction_if_resident` re-admits cleanly and returns `Ok(())` when already
    /// resident; the failed spill never orphans the dirty frame outside the eviction ring.
    #[test]
    fn restore_eviction_if_resident_never_orphans_frame_on_failed_spill() {
        let disk = Arc::new(Simulated::new(19, 1).unwrap());
        let mut page1 = [0u8; PAGE_SIZE];
        page1[0] = 0x11;
        let mut page2 = [0u8; PAGE_SIZE];
        page2[0] = 0x7E;
        disk.write_at(File::Data, PAGE_SIZE as u64, &page1).unwrap();
        disk.write_sync(File::Data, 2 * (PAGE_SIZE as u64), &page2)
            .unwrap();
        let pool = Pool::backed(1, disk.clone(), 2).unwrap();
        pool.set_read_ahead(false);

        {
            let mut w = pool.write(1).unwrap();
            w[0] = 0x55;
        }
        let (shard0, _, local0) = pool.eviction_shard_of(0).unwrap();
        assert!(pool.eviction_shards[shard0].ring.lock().is_resident(local0));

        // Direct test of `restore_eviction_if_resident`: idempotent when resident, re-admits when unlinked.
        let fr0 = pool.frame(0).unwrap();
        pool.restore_eviction_if_resident(0, fr0).unwrap();
        assert!(pool.eviction_shards[shard0].ring.lock().is_resident(local0));
        let _ = pool.eviction_shards[shard0]
            .ring
            .lock()
            .remove(local0, false)
            .unwrap();
        assert!(!pool.eviction_shards[shard0].ring.lock().is_resident(local0));
        pool.restore_eviction_if_resident(0, fr0).unwrap();
        assert!(pool.eviction_shards[shard0].ring.lock().is_resident(local0));

        // Fail the next disk operation (spill write for page 1) during eviction for page 2.
        disk.crash_after(0);
        assert!(pool.read(2).is_err());
        assert!(
            pool.eviction_shards[shard0].ring.lock().is_resident(local0),
            "failed spill must keep frame 0 in EvictionRing"
        );
        assert_eq!(pool.read(1).unwrap()[0], 0x55);

        // Once disk recovers, frame 0 is still tracked and evicts cleanly for page 2.
        disk.restart_process();
        assert_eq!(pool.read(2).unwrap()[0], 0x7E);
        assert_eq!(pool.read(1).unwrap()[0], 0x55);
    }

    /// Post-checkpoint amortization: a `Room::Shared` pool holding one hot clean page beside many
    /// dirty pages must NOT perform O(N^2) clean-frame sweeps on every new page allocation, and
    /// must immediately reuse newly-cleaned pages once `settle()` completes.
    #[test]
    fn hot_clean_beside_many_dirty_frames_amortizes_reusable_sweeps_to_linear() {
        let _global = super::super::memory::test_global_memory_lock();
        let src = Arc::new(Capped::new(64 * 1024 * 1024));
        let pool = Pool::backed_in(Room::Shared(src), data_disk(2048), 2048).unwrap();
        pool.set_read_ahead(false);

        // Load 1 clean page and keep it hot.
        assert!(holds(&pool.read(1).unwrap(), 1, 0));
        // Allocate 256 dirty pages.
        for _ in 0..256 {
            let p = pool.allocate().unwrap();
            fill(p, 1)(&mut pool.write(p).unwrap());
        }

        // Keep page 1 hot while allocating 256 more dirty pages. Without CLRS §17.4 dirty-frame
        // amortization, each allocation would sweep all frames (~100k+ hand visits).
        let hand_before = pool.hand.load(Ordering::Relaxed);
        for _ in 0..256 {
            assert!(holds(&pool.read(1).unwrap(), 1, 0));
            let p = pool.allocate().unwrap();
            fill(p, 2)(&mut pool.write(p).unwrap());
        }
        let visits = pool
            .hand
            .load(Ordering::Relaxed)
            .saturating_sub(hand_before);
        let frames = pool.frames_made();
        assert!(
            visits <= frames.saturating_mul(4),
            "expected amortized O(N) sweep visits beside dirty frames, got {visits} visits across {frames} frames"
        );

        // Once a checkpoint settles those dirty pages clean, `reusable_skip` resets so subsequent
        // allocations reclaim newly-cleaned frames without growing indefinitely.
        let epoch = pool.begin_copy().unwrap();
        let pages = pool.allocated.load(Ordering::Acquire);
        pool.copy_owed(epoch, pages, &mut |_, _| Ok(())).unwrap();
        let cleaned = pool.settle(epoch, pages).unwrap();
        assert!(cleaned >= 256);
        let buffers_before = pool.buffers.load(Ordering::Acquire);
        for _ in 0..128 {
            let p = pool.allocate().unwrap();
            fill(p, 3)(&mut pool.write(p).unwrap());
        }
        let buffers_after = pool.buffers.load(Ordering::Acquire);
        assert!(
            buffers_after < buffers_before + 128,
            "expected settled clean frames to be reused (before={buffers_before}, after={buffers_after})"
        );
    }

    #[test]
    fn try_read_optimistic_hinted_uses_valid_hint_and_recovers_from_stale_hint() {
        let pool = Pool::backed(8, data_disk(4), 4).unwrap();
        let p1 = pool.allocate().unwrap();
        let p2 = pool.allocate().unwrap();
        fill(p1, 11)(&mut pool.write(p1).unwrap());
        fill(p2, 22)(&mut pool.write(p2).unwrap());

        let mut read_u64 = |snap: &ReadSnapshot<'_>| {
            let mut w = [0u64; 2];
            snap.read_words(0..2, &mut w)?;
            Ok(w)
        };
        // Cold call (`hint = None`) discovers `fid1`.
        let (w1, v1, fid1) = pool
            .try_read_optimistic_hinted(p1, None, &mut read_u64)
            .unwrap()
            .expect("resident p1");
        let (w2, _, fid2) = pool
            .try_read_optimistic_hinted(p2, None, &mut read_u64)
            .unwrap()
            .expect("resident p2");
        assert_ne!(fid1, fid2);
        // Valid hint hits directly and returns matching words, version, and frame id.
        let (w1_hit, v1_hit, fid1_hit) = pool
            .try_read_optimistic_hinted(p1, Some(fid1), &mut read_u64)
            .unwrap()
            .expect("hinted hit");
        assert_eq!((w1_hit, v1_hit, fid1_hit), (w1, v1, fid1));
        // Wrong/stale hint (`fid2` for `p1`) falls back cleanly and refreshes `fid1`.
        let (w1_stale, v1_stale, fid1_refreshed) = pool
            .try_read_optimistic_hinted(p1, Some(fid2), &mut read_u64)
            .unwrap()
            .expect("stale hint fallback");
        assert_eq!((w1_stale, v1_stale, fid1_refreshed), (w1, v1, fid1));
        assert_ne!(w1, w2);
    }

    #[test]
    fn write_direct_hinted_uses_valid_hint_and_recovers_after_eviction_or_mismatch() {
        let pool = Pool::backed(4, data_disk(2), 2).unwrap();
        let p1 = pool.allocate().unwrap();
        let p2 = pool.allocate().unwrap();

        // Cold hinted write discovers `h1` and `h2`.
        let h1 = {
            let (mut w, h) = pool.write_direct_hinted(p1, None).unwrap();
            w.write_at(0, &0x1122_3344_5566_7788u64.to_le_bytes())
                .unwrap();
            h.expect("allocated page resolves frame hint")
        };
        let h2 = {
            let (mut w, h) = pool.write_direct_hinted(p2, None).unwrap();
            w.write_at(0, &0x8877_6655_4433_2211u64.to_le_bytes())
                .unwrap();
            h.expect("allocated page resolves frame hint")
        };
        assert_ne!(h1, h2);

        // Valid hint hits directly and mutates the exact target page.
        {
            let (mut w, hit) = pool.write_direct_hinted(p1, Some(h1)).unwrap();
            assert_eq!(hit, Some(h1));
            w.write_at(8, &0xaabb_ccdd_eeff_0011u64.to_le_bytes())
                .unwrap();
        }
        // Stale/wrong hint (`h2` for `p1`) and out-of-range hint both fall back cleanly.
        {
            let (w, refreshed) = pool.write_direct_hinted(p1, Some(h2)).unwrap();
            assert_eq!(refreshed, Some(h1));
            assert_eq!(w.read_u64_le_raw(8).unwrap(), 0xaabb_ccdd_eeff_0011u64);
        }
        let oob = PoolFrameHint::from_index(9_999);
        {
            let (w, refreshed) = pool.write_direct_hinted(p1, oob).unwrap();
            assert_eq!(refreshed, Some(h1));
            assert_eq!(w.read_u64_le_raw(0).unwrap(), 0x1122_3344_5566_7788u64);
        }

        // Force eviction of `p1` by allocating more pages than the 4-frame pool holds, then
        // verify `write_direct_hinted(p1, Some(h1))` spills/reloads cleanly and refreshes hint.
        for n in 0..6u64 {
            let px = pool.allocate().unwrap();
            let (mut wx, _) = pool.write_direct_hinted(px, None).unwrap();
            wx.write_at(0, &n.to_le_bytes()).unwrap();
        }
        let (mut w_after, h1_after) = pool.write_direct_hinted(p1, Some(h1)).unwrap();
        assert!(h1_after.is_some());
        assert_eq!(
            w_after.read_u64_le_raw(0).unwrap(),
            0x1122_3344_5566_7788u64
        );
        assert_eq!(
            w_after.read_u64_le_raw(8).unwrap(),
            0xaabb_ccdd_eeff_0011u64
        );
        w_after
            .write_at(16, &0xdead_beef_cafe_babeu64.to_le_bytes())
            .unwrap();
        drop(w_after);
        let read_back = pool.read(p1).unwrap();
        assert_eq!(
            u64::from_le_bytes(read_back[16..24].try_into().unwrap()),
            0xdead_beef_cafe_babeu64
        );
    }

    /// `AC-NS.2.1`. Do: size eviction shards for pools of 8 frames up to a million at a 4 MiB
    /// per-shard minimum (1,024 frames), then open an 8-frame pool, fill it with pages 1 to 8,
    /// read 2 to 8 again and read page 9. Expect: 1 shard below 2,048 frames, 2 at 2,048, all 32
    /// at a million; the 8-frame pool keeps one ring, so page 9 takes page 1's frame, the one page
    /// not read since it came in, whichever thread reads.
    #[test]
    fn small_pools_keep_one_eviction_ring_and_large_pools_shard_per_l2() {
        let four_mib = 4 << 20;
        assert_eq!(eviction_shard_count(8, four_mib, 32), 1);
        assert_eq!(eviction_shard_count(2_047, four_mib, 32), 1);
        assert_eq!(eviction_shard_count(2_048, four_mib, 32), 2);
        assert_eq!(eviction_shard_count(1 << 20, four_mib, 32), 32);
        assert_eq!(eviction_shard_count(1 << 20, four_mib, 1), 1);

        let pool = Pool::backed(8, data_disk(9), 9).unwrap();
        pool.set_read_ahead(false);
        assert_eq!(pool.eviction_shards.len(), 1);
        for p in 1..=8 {
            let _ = pool.read(p).unwrap();
        }
        for p in 2..=8 {
            let _ = pool.read(p).unwrap();
        }
        let _ = pool.read(9).unwrap();
        assert_eq!(pool.version(1).unwrap(), u64::MAX);
        for p in 2..=9 {
            assert_ne!(pool.version(p).unwrap(), u64::MAX, "page {p}");
        }
    }

    /// `AC-NS.2.1` (v2-ring-pool-gate Blockers 4 & 5). Do: size shards for an 8-frame
    /// `Room::Shared` pool and for synthetic `MachineProfile`s missing `l2_bytes`/`l1d_bytes`
    /// (with and without `large_page_bytes`). Expect: an 8-frame `Room::Shared` pool keeps one
    /// global ring and evicts cold page 1 regardless of thread; missing cache info without large
    /// pages defaults to 1 shard (never fragmenting tiny pools), while large-page slabs and
    /// cache-reported profiles still shard large pools cleanly.
    #[test]
    fn shared_small_pool_and_missing_cache_profile_keep_one_eviction_ring() {
        use crate::storage::machine_profile::DurabilityKind;
        use std::num::NonZeroUsize;

        // Missing profile or missing cache sizes with no large-page floor keep one global ring.
        assert_eq!(eviction_shard_count_for_profile(8, None, PAGE_SIZE, 32), 1);
        assert_eq!(
            eviction_shard_count_for_profile(1 << 20, None, PAGE_SIZE, 32),
            1
        );
        let no_cache = MachineProfile {
            cores: 16,
            os_page_bytes: 16_384,
            memory_limit_bytes: 64 << 30,
            l1d_bytes: None,
            l2_bytes: None,
            large_page_bytes: None,
            durability_kind: DurabilityKind::MacOsFullFsync,
        };
        assert_eq!(
            eviction_shard_count_for_profile(8, Some(no_cache), 16_384, 32),
            1
        );
        assert_eq!(
            eviction_shard_count_for_profile(1 << 20, Some(no_cache), 16_384, 32),
            1
        );

        // Large-page floor (`effective_align > os_page_bytes`) still keeps small pools at 1 and
        // shards large pools.
        let with_large = MachineProfile {
            large_page_bytes: NonZeroUsize::new(2 << 20),
            ..no_cache
        };
        assert_eq!(
            eviction_shard_count_for_profile(8, Some(with_large), 2 << 20, 32),
            1
        );
        assert_eq!(
            eviction_shard_count_for_profile(1 << 20, Some(with_large), 2 << 20, 32),
            32
        );

        // `Room::Shared` sized for 8 resident frames derives its shard frame budget from
        // `src.room()` instead of `SLOT_FRAMES`, keeping 1 global SIEVE ring.
        let probe_src = Arc::new(super::super::memory::Capped::new(1 << 20));
        let probe = Pool::backed_in(Room::Shared(probe_src.clone()), data_disk(9), 9).unwrap();
        probe.set_read_ahead(false);
        let pins: Vec<_> = (1..=8).map(|p| probe.read(p).unwrap()).collect();
        let exact_8_bytes = probe_src.held();
        drop(pins);
        drop(probe);

        let shared_src = Arc::new(super::super::memory::Capped::new(exact_8_bytes));
        let shared = Pool::backed_in(Room::Shared(shared_src), data_disk(9), 9).unwrap();
        shared.set_read_ahead(false);
        assert_eq!(shared.eviction_shards.len(), 1);
        {
            let mut held = Vec::with_capacity(8);
            for p in 2..=8 {
                held.push(shared.read(p).unwrap());
            }
            held.push(shared.read(1).unwrap());
            assert_eq!(held.len(), 8);
        }
        for p in 2..=8 {
            let _ = shared.read(p).unwrap();
        }
        let _ = shared.read(9).unwrap();
        assert_eq!(shared.version(1).unwrap(), u64::MAX);
        for p in 2..=9 {
            assert_ne!(shared.version(p).unwrap(), u64::MAX, "shared page {p}");
        }
    }
}
