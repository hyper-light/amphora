//! Amphora: the versioned storage's files (Amphora's `docs/design/engine.md`, decisions 6 to 8;
//! `docs/CONCURRENCY_DESIGN_PT2.md` Item 6.2), behind a seam: positional reads and writes,
//! flushes, lengths and cuts of a database's files ([`File`]): its data file, its two checkpoint
//! journals, two redo files for each of its log's lanes, and its spill file.
//!
//! Both [`Files`] (on macOS `arm64`, Linux `io_uring`, Windows `CreateIoRing`+IOCP, and Posix
//! fallback) and [`Simulated`] execute reads, writes, and linked write+sync barriers through
//! [`super::io_ring::IoRingBackend`] registered slab banks with zero steady-state heap
//! allocations and NVMe FDP [`WriteStreamHint`] stream tagging.

use super::io_ring::{
    self, BackendCapabilities, BarrierCounts, BarrierKind, FaultStage, FileSyncSnapshot,
    FileSyncState, IoCompletion, IoRingBackend, IoRingConfig, IoRingError, ProbeOverride,
    RegisteredSlice, SimulatedIoRing, WriteStreamHint,
};
use super::memory;
use super::page::PAGE_SIZE;
use crate::error::LimboError;
use crate::storage::machine_profile::MachineProfile;
use crate::sync::Mutex;
use crate::Result;
#[cfg(unix)]
use smallvec::SmallVec;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// A database's files.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum File {
    /// The pages, and the header ahead of them.
    Data,
    /// The checkpoint journals, taking turns: each a checkpoint's pages, its list of rows to
    /// correct and its timestamp (decision 7).
    Journal,
    JournalNext,
    /// Lane `lane`'s redo files, `turn` 0 or 1 taking turns at checkpoints (decision 6).
    Redo {
        lane: usize,
        turn: usize,
    },
    /// Pages the buffer pool evicted dirty between checkpoints, page `n` at `n` pages in: emptied
    /// as the pool opens and never read by recovery (G7 step 4).
    Spill,
}

/// The files ahead of the redo files.
const FIXED: usize = 3;

impl File {
    /// Its place among `lanes` lanes' files; refused past them.
    fn index(self, lanes: usize) -> Result<usize> {
        match self {
            File::Data => Ok(0),
            File::Journal => Ok(1),
            File::JournalNext => Ok(2),
            File::Redo { lane, turn } if lane < lanes && turn < 2 => lane
                .checked_mul(2)
                .and_then(|l| l.checked_add(turn))
                .and_then(|l| l.checked_add(FIXED))
                .ok_or(LimboError::IntegerOverflow),
            File::Redo { lane, .. } => Err(LimboError::InternalError(format!(
                "versioned storage: no redo lane {lane} among {lanes}"
            ))),
            // After every lane's redo files.
            File::Spill => lanes
                .checked_mul(2)
                .and_then(|l| l.checked_add(FIXED))
                .ok_or(LimboError::IntegerOverflow),
        }
    }

    /// How many files `lanes` lanes make.
    fn count(lanes: usize) -> Result<usize> {
        lanes
            .checked_mul(2)
            .and_then(|n| n.checked_add(FIXED))
            .and_then(|n| n.checked_add(1))
            .ok_or(LimboError::IntegerOverflow)
    }

    /// NVMe FDP placement hint for writes targeting this database file.
    const fn stream_hint(self) -> WriteStreamHint {
        match self {
            File::Redo { .. } => WriteStreamHint::VirtualLogAppend,
            File::Spill => WriteStreamHint::BufferSpill,
            File::Data | File::Journal | File::JournalNext => WriteStreamHint::CheckpointImage,
        }
    }
}

/// A log of no lanes holds nothing: refused.
fn check_lanes(lanes: usize) -> Result<()> {
    if lanes == 0 {
        return Err(LimboError::InvalidArgument(
            "versioned storage: a redo log needs a lane".into(),
        ));
    }
    Ok(())
}

/// Rejects empty, traversal, or separator-containing namespace entry names (`check-your-boundaries`).
fn validate_namespace_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(LimboError::InvalidArgument(format!(
            "versioned storage: invalid namespace entry name {name:?}"
        )));
    }
    Ok(())
}

/// A database's files, as the storage reads and writes them.
pub trait Disk: Send + Sync {
    /// The redo log's lanes these files hold.
    fn lanes(&self) -> usize;
    /// Reads into `buf` from `offset`: the bytes read, fewer past the file's end.
    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize>;
    /// Writes `data` at `offset`, growing the file if it ends before.
    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()>;
    /// Whether [`Disk::read_run`] reads a run in one I/O: the buffer pool reads runs ahead only
    /// where it does (query speed step 2).
    fn reads_runs(&self) -> bool {
        false
    }
    /// Reads into `bufs`, back to back from `offset`: the bytes read, fewer past the file's end.
    /// Here a read for each buffer, stopping at a short one.
    fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
        let mut done = 0usize;
        for buf in bufs.iter_mut() {
            let at = offset
                .checked_add(u64::try_from(done).map_err(|_| LimboError::IntegerOverflow)?)
                .ok_or(LimboError::IntegerOverflow)?;
            let got = self.read_at(file, at, buf)?;
            done = done.checked_add(got).ok_or(LimboError::IntegerOverflow)?;
            if got < buf.len() {
                break;
            }
        }
        Ok(done)
    }
    /// Makes every write to `file` so far durable.
    fn sync(&self, file: File) -> Result<()>;
    fn len(&self, file: File) -> Result<u64>;
    /// Cuts `file` to `len` bytes, durably once synced.
    fn truncate(&self, file: File, len: u64) -> Result<()>;
    /// Writes `data` at `offset` and makes every write to `file` durable: a log's flush.
    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.write_at(file, offset, data)?;
        self.sync(file)
    }
    /// Writes `slices` contiguously starting at `offset` and makes every write to `file` durable:
    /// avoids copying multi-stripe redo batches into a staging buffer before `pwritev` + sync.
    fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
        match slices {
            [] => self.sync(file),
            [single] => self.write_sync(file, offset, single),
            _ => {
                let mut at = offset;
                for slice in slices {
                    if slice.is_empty() {
                        continue;
                    }
                    self.write_at(file, at, slice)?;
                    let len =
                        u64::try_from(slice.len()).map_err(|_| LimboError::IntegerOverflow)?;
                    at = at.checked_add(len).ok_or(LimboError::IntegerOverflow)?;
                }
                self.sync(file)
            }
        }
    }
    /// Geometrically pre-extends `file` to cover `min_end` bytes (default no-op for in-memory /
    /// simulated disks) so steady-state redo `write_sync` barriers avoid per-flush EOF metadata
    /// updates on APFS/ext4/NTFS while [`Disk::write_sync`] preserves exact file length semantics.
    fn preallocate(&self, _file: File, _min_end: u64) -> Result<()> {
        Ok(())
    }
    /// Pre-allocates and zero-materializes `file` through at least `target_len` bytes (rounded up
    /// to the host OS page size while preserving any existing bytes) and executes a full metadata
    /// durability barrier before returning so subsequent [`Disk::write_sync_in_place`] calls
    /// within the materialized extent avoid allocation and unwritten-extent stalls.
    fn preallocate_materialized(&self, file: File, target_len: u64) -> Result<()> {
        let align = os_page_align();
        let aligned_target = align_up_u64(target_len, align)?;
        if aligned_target == 0 {
            return Ok(());
        }
        let cur = self.len(file)?;
        if cur < aligned_target {
            let chunk_cap = io_chunk_bytes(align);
            let delta = aligned_target.saturating_sub(cur);
            let buf_len = usize::try_from(delta)
                .unwrap_or(chunk_cap)
                .min(chunk_cap)
                .max(1);
            let mut zeros = Vec::new();
            zeros
                .try_reserve_exact(buf_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            zeros.resize(buf_len, 0u8);
            let mut at = cur;
            while at < aligned_target {
                let rem = aligned_target.saturating_sub(at);
                let step = usize::try_from(rem).unwrap_or(buf_len).min(buf_len);
                let slice = zeros.get(..step).ok_or(LimboError::IntegerOverflow)?;
                self.write_at(file, at, slice)?;
                let step_u64 = u64::try_from(step).map_err(|_| LimboError::IntegerOverflow)?;
                at = at
                    .checked_add(step_u64)
                    .ok_or(LimboError::IntegerOverflow)?;
            }
        }
        self.sync(file)
    }
    /// Writes `data` at `offset` and makes every write to `file` durable, using single-operation
    /// in-place data sync (`RWF_DSYNC` on Linux, `FILE_FLUSH_MIN_METADATA` on Windows) only when
    /// file metadata is clean, no prior unflushed `write_at` writes exist, `data` is non-empty,
    /// and `offset + data.len()` lies within the known durable materialized file size; otherwise
    /// executes a full whole-file barrier (and always full `F_FULLFSYNC` on macOS).
    fn write_sync_in_place(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.write_sync(file, offset, data)
    }
    /// Creates an immediate child directory named `name` (idempotent if it already exists).
    fn create_dir(&self, _name: &str) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Opens an existing immediate child directory named `name` as a [`Disk`] with `lanes` lanes.
    fn open_subdir(&self, _name: &str, _lanes: usize) -> Result<Arc<dyn Disk>> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Creates or replaces an immediate child file named `name` with `data` (unsynced until [`Disk::sync_file`]).
    fn write_file(&self, _name: &str, _data: &[u8]) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Reads all bytes of an immediate child file named `name`, or `Ok(None)` when absent.
    fn read_file(&self, _name: &str) -> Result<Option<Vec<u8>>> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Flushes data and metadata for an immediate child file named `name` to durable storage.
    fn sync_file(&self, _name: &str) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Atomically renames immediate child file `from` to `to` within this directory.
    fn rename_file(&self, _from: &str, _to: &str) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Removes immediate child file `name` (idempotent if absent).
    fn remove_file(&self, _name: &str) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Recursively removes immediate child directory `name` (idempotent if absent).
    fn remove_dir_all(&self, _name: &str) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Lists immediate entry names in this directory in sorted lexicographic order.
    fn list_entries(&self) -> Result<Vec<String>> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
    /// Flushes directory metadata entries (creates, renames, unlinks) to durable storage.
    fn sync_dir(&self) -> Result<()> {
        Err(LimboError::InternalError(
            "versioned storage: disk does not support directory namespace operations".into(),
        ))
    }
}

/// Host OS virtual-memory page alignment (at least [`PAGE_SIZE`]), zero picked constants.
pub(crate) fn os_page_align() -> usize {
    memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE)
}

/// Rounds `value` up to a multiple of `align` with checked arithmetic (`0` stays `0`).
fn align_up_u64(value: u64, align: usize) -> Result<u64> {
    if value == 0 {
        return Ok(0);
    }
    let align_u64 = u64::try_from(align.max(1)).map_err(|_| LimboError::IntegerOverflow)?;
    let rem = value.checked_rem(align_u64).unwrap_or(0);
    if rem == 0 {
        Ok(value)
    } else {
        value
            .checked_add(align_u64.saturating_sub(rem))
            .ok_or(LimboError::IntegerOverflow)
    }
}

/// Where `len` bytes written at `offset` end.
fn span_end(offset: u64, len: usize) -> Result<u64> {
    offset
        .checked_add(u64::try_from(len).map_err(|_| LimboError::IntegerOverflow)?)
        .ok_or(LimboError::IntegerOverflow)
}

/// The disk's own failure, typed as one (`Redo::poison` keeps it as `Failure::Disk`).
fn io(what: &'static str, e: std::io::Error) -> LimboError {
    crate::error::io_error(e, what)
}

/// Minimum power-of-two ring depth for one synchronous linked write+sync submission plus one spare
/// slot.
const RING_QUEUE_DEPTH: u32 = 2;

/// Host-derived streaming I/O transfer ceiling aligned to `alignment` (at least `PAGE_SIZE`),
/// derived from [`MachineProfile`] cache/slab topology with zero picked constants.
pub(super) fn io_chunk_bytes(alignment: usize) -> usize {
    let align = alignment.max(PAGE_SIZE);
    let raw = MachineProfile::current()
        .map(|profile| {
            let per_core_l2 = profile
                .l2_bytes
                .map(std::num::NonZeroUsize::get)
                .and_then(|l2| l2.checked_div(profile.cores.max(1)))
                .unwrap_or(0);
            let l1d = profile.l1d_bytes.map_or(0, std::num::NonZeroUsize::get);
            let slab = profile.slab_align_bytes();
            let preferred = per_core_l2.max(l1d).max(slab).max(profile.os_page_bytes);
            match profile.l2_bytes.map(std::num::NonZeroUsize::get) {
                Some(l2) if l2 >= align => preferred.min(l2),
                _ => preferred,
            }
        })
        .unwrap_or(align)
        .max(align);
    let rem = raw.checked_rem(align).unwrap_or(0);
    if rem == 0 {
        raw
    } else {
        raw.saturating_add(align.saturating_sub(rem))
    }
}

/// Number of CLRS §17.4 geometric doubling slab-bank slots needed to grow from `initial` to
/// `max_len` (inclusive of both endpoints).
fn geometric_bank_slots(initial: usize, max_len: usize) -> u16 {
    let mut slots = 1u16;
    let mut cur = initial.max(1);
    while cur < max_len {
        slots = slots.saturating_add(1);
        let Some(next) = cur.checked_mul(2) else {
            break;
        };
        cur = next;
    }
    slots
}

/// Outcome of one [`RingSlot::write_at_with_barrier`] call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SlotWriteOutcome {
    /// `true` when a multi-chunk transfer promoted a planned [`BarrierKind::InPlaceDataSync`]
    /// to [`BarrierKind::WholeFileData`] so earlier chunks become durable together.
    promoted_in_place: bool,
}

/// Explicit sync policy for [`RingChannel::write_bytes`] (`no-implicit-states`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteSyncMode {
    /// Unsynced positional write (`Disk::write_at`).
    NoSync,
    /// Whole-file durability barrier (`Disk::write_sync` / `Disk::write_vectored_sync`),
    /// never selecting range-only [`BarrierKind::InPlaceDataSync`].
    WholeFile,
    /// Opt-in in-place sync (`Disk::write_sync_in_place`), admitting
    /// [`BarrierKind::InPlaceDataSync`] only when clean, materialized, and single-chunk.
    InPlace,
}

/// Registered slab bank state shared by [`Files`] channels and [`Simulated`] for zero-allocation
/// steady-state reads, writes, and linked write+sync barriers through [`IoRingBackend`].
struct RingSlot {
    bank_idx: u16,
    bank_len: usize,
    max_bank_len: usize,
    alignment: usize,
    next_token: u32,
}

impl RingSlot {
    const fn new(bank_idx: u16, bank_len: usize, max_bank_len: usize, alignment: usize) -> Self {
        Self {
            bank_idx,
            bank_len,
            max_bank_len,
            alignment,
            next_token: 1,
        }
    }

    fn maybe_grow_bank<B: IoRingBackend + ?Sized>(&mut self, backend: &mut B, need: usize) {
        if need <= self.bank_len || self.bank_len >= self.max_bank_len {
            return;
        }
        let align = self.alignment.max(PAGE_SIZE);
        let raw = self
            .bank_len
            .saturating_mul(2)
            .max(need)
            .min(self.max_bank_len);
        let rem = raw.checked_rem(align).unwrap_or(0);
        let target = if rem == 0 {
            raw
        } else {
            raw.saturating_add(align.saturating_sub(rem))
                .min(self.max_bank_len)
        };
        if target <= self.bank_len {
            return;
        }
        if let Ok(new_idx) = backend.register_slab_bank(target) {
            self.bank_idx = new_idx;
            self.bank_len = target;
        }
    }

    fn next_token(&mut self) -> u32 {
        let tok = self.next_token;
        self.next_token = tok.wrapping_add(1).max(1);
        tok
    }

    fn await_one<B: IoRingBackend + ?Sized>(
        backend: &mut B,
        expected_token: u32,
    ) -> Result<IoCompletion> {
        let mut out = [IoCompletion::ok(0, 0); 1];
        let n = backend.flush_and_wait(1, &mut out)?;
        if n != 1 {
            return Err(LimboError::InternalError(format!(
                "versioned storage: io_ring returned {n} completions, expected 1"
            )));
        }
        let Some(comp) = out.first().copied() else {
            return Err(LimboError::InternalError(
                "versioned storage: missing io_ring completion".into(),
            ));
        };
        if comp.token != expected_token {
            return Err(LimboError::InternalError(format!(
                "versioned storage: io_ring completion token mismatch ({} != {expected_token})",
                comp.token
            )));
        }
        if let Some(err) = comp.err {
            return Err(LimboError::from(err));
        }
        Ok(comp)
    }

    fn read_at<B: IoRingBackend + ?Sized>(
        &mut self,
        backend: &mut B,
        file_idx: u16,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.maybe_grow_bank(backend, buf.len());
        let chunk_cap = self.bank_len.max(1);
        let mut done = 0usize;
        while done < buf.len() {
            let step = buf.len().saturating_sub(done).min(chunk_cap);
            let len_u32 = u32::try_from(step).map_err(|_| LimboError::IntegerOverflow)?;
            let at = offset
                .checked_add(u64::try_from(done).map_err(|_| LimboError::IntegerOverflow)?)
                .ok_or(LimboError::IntegerOverflow)?;
            let token = self.next_token();
            backend.submit_read(
                token,
                at,
                RegisteredSlice {
                    file_idx,
                    buf_idx: self.bank_idx,
                    buf_offset: 0,
                    len: len_u32,
                },
            )?;
            let comp = Self::await_one(backend, token)?;
            let got = usize::try_from(comp.bytes)
                .map_err(|_| LimboError::IntegerOverflow)?
                .min(step);
            if got == 0 {
                break;
            }
            let end = done.checked_add(got).ok_or(LimboError::IntegerOverflow)?;
            let dst = buf.get_mut(done..end).ok_or(LimboError::IntegerOverflow)?;
            backend
                .slab_registry()
                .read_bytes(self.bank_idx, 0, dst)
                .map_err(LimboError::from)?;
            done = end;
            if got < step {
                break;
            }
        }
        Ok(done)
    }

    fn write_at_with_barrier<B: IoRingBackend + ?Sized>(
        &mut self,
        backend: &mut B,
        file_idx: u16,
        offset: u64,
        data: &[u8],
        hint: WriteStreamHint,
        barrier: Option<BarrierKind>,
    ) -> Result<SlotWriteOutcome> {
        if data.is_empty() {
            let Some(kind) = barrier else {
                return Ok(SlotWriteOutcome {
                    promoted_in_place: false,
                });
            };
            let token = self.next_token();
            backend.submit_write_with_barrier(
                token,
                offset,
                RegisteredSlice {
                    file_idx,
                    buf_idx: self.bank_idx,
                    buf_offset: 0,
                    len: 0,
                },
                hint,
                Some(kind),
            )?;
            let _ = Self::await_one(backend, token)?;
            return Ok(SlotWriteOutcome {
                promoted_in_place: false,
            });
        }

        self.maybe_grow_bank(backend, data.len());
        let chunk_cap = self.bank_len.max(1);
        let multi_chunk = data.len() > chunk_cap;
        let promoted_in_place = multi_chunk && barrier == Some(BarrierKind::InPlaceDataSync);
        let mut done = 0usize;
        while done < data.len() {
            let remaining = data.len().saturating_sub(done);
            let step = remaining.min(chunk_cap);
            let is_last = step == remaining;
            let end = done.checked_add(step).ok_or(LimboError::IntegerOverflow)?;
            let chunk = data.get(done..end).ok_or(LimboError::IntegerOverflow)?;
            backend
                .slab_registry()
                .write_bytes(self.bank_idx, 0, chunk)
                .map_err(LimboError::from)?;
            let len_u32 = u32::try_from(step).map_err(|_| LimboError::IntegerOverflow)?;
            let at = offset
                .checked_add(u64::try_from(done).map_err(|_| LimboError::IntegerOverflow)?)
                .ok_or(LimboError::IntegerOverflow)?;
            let token = self.next_token();
            // Multi-chunk transfers write earlier chunks without sync; never rely on range-only
            // `InPlaceDataSync` on the final chunk because earlier chunks would remain unsynced.
            let step_barrier = if is_last {
                barrier.map(|kind| {
                    if promoted_in_place {
                        BarrierKind::WholeFileData
                    } else {
                        kind
                    }
                })
            } else {
                None
            };
            backend.submit_write_with_barrier(
                token,
                at,
                RegisteredSlice {
                    file_idx,
                    buf_idx: self.bank_idx,
                    buf_offset: 0,
                    len: len_u32,
                },
                hint,
                step_barrier,
            )?;
            let comp = Self::await_one(backend, token)?;
            let wrote = usize::try_from(comp.bytes)
                .map_err(|_| LimboError::IntegerOverflow)?
                .min(step);
            if wrote == 0 {
                return Err(LimboError::from(IoRingError::WriteZero));
            }
            done = done.checked_add(wrote).ok_or(LimboError::IntegerOverflow)?;
        }
        Ok(SlotWriteOutcome { promoted_in_place })
    }
}

/// One registered-buffer [`IoRingBackend`] channel guarding a disjoint subset of database files
/// so parallel redo lanes never serialize on each other or on checkpoint/spill I/O.
struct RingChannel {
    backend: Box<dyn IoRingBackend>,
    slot: RingSlot,
    file_states: Box<[FileSyncState]>,
    direct_barrier_counts: BarrierCounts,
    #[cfg(target_os = "linux")]
    rwf_dsync_supported: bool,
}

impl RingChannel {
    fn open(files: Vec<std::fs::File>, probe: ProbeOverride) -> Result<Self> {
        let max_files = u16::try_from(files.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let mut states = Vec::new();
        states
            .try_reserve_exact(files.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for f in &files {
            let len = f.metadata().map_err(|e| io("a length", e))?.len();
            states.push(FileSyncState::new_opened(len));
        }
        let base_cfg = IoRingConfig::for_host(RING_QUEUE_DEPTH, 1, max_files)?;
        let initial_bank = base_cfg.alignment_bytes.max(PAGE_SIZE);
        let max_bank = io_chunk_bytes(base_cfg.alignment_bytes);
        let max_banks = geometric_bank_slots(initial_bank, max_bank);
        let config = IoRingConfig::for_host(RING_QUEUE_DEPTH, max_banks, max_files)?;
        let mut backend = io_ring::open_backend_with_probe(files, config, None, probe)?;
        let bank_idx = backend.register_slab_bank(initial_bank)?;
        Ok(Self {
            backend,
            slot: RingSlot::new(bank_idx, initial_bank, max_bank, config.alignment_bytes),
            file_states: states.into_boxed_slice(),
            direct_barrier_counts: BarrierCounts::new(),
            #[cfg(target_os = "linux")]
            rwf_dsync_supported: true,
        })
    }

    fn barrier_counts(&self) -> BarrierCounts {
        self.backend
            .barrier_counts()
            .saturating_add(self.direct_barrier_counts)
    }

    fn file(&self, local_idx: u16) -> Result<&std::fs::File> {
        self.backend
            .registered_file(local_idx)
            .ok_or_else(|| LimboError::InternalError("versioned storage: a missing file".into()))
    }

    fn file_state(&self, local_idx: u16) -> Result<&FileSyncState> {
        self.file_states.get(usize::from(local_idx)).ok_or_else(|| {
            LimboError::InternalError("versioned storage: a missing file state".into())
        })
    }

    fn sync_only(
        &mut self,
        local_idx: u16,
        hint: WriteStreamHint,
        barrier: BarrierKind,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        if !self.backend.capabilities().native_ring {
            sync_fd_linux(self.file(local_idx)?, barrier)?;
            let executed = match barrier {
                BarrierKind::FullMetadata => BarrierKind::FullMetadata,
                BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
                    BarrierKind::WholeFileData
                }
            };
            self.direct_barrier_counts.record(executed);
            if barrier == BarrierKind::InPlaceDataSync {
                self.direct_barrier_counts.record_fallback();
            }
            return Ok(());
        }
        let _ = self.slot.write_at_with_barrier(
            &mut *self.backend,
            local_idx,
            0,
            &[],
            hint,
            Some(barrier),
        )?;
        Ok(())
    }

    fn exec_write_with_barrier(
        &mut self,
        local_idx: u16,
        offset: u64,
        data: &[u8],
        hint: WriteStreamHint,
        barrier: BarrierKind,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            if barrier == BarrierKind::InPlaceDataSync && !data.is_empty() {
                if self.backend.capabilities().native_ring && data.len() <= self.slot.max_bank_len {
                    let out = self.slot.write_at_with_barrier(
                        &mut *self.backend,
                        local_idx,
                        offset,
                        data,
                        hint,
                        Some(BarrierKind::InPlaceDataSync),
                    )?;
                    if out.promoted_in_place {
                        self.direct_barrier_counts.record_fallback();
                    }
                    return Ok(());
                }
                if self.rwf_dsync_supported {
                    match pwritev2_dsync_all(self.file(local_idx)?, offset, data)
                        .map_err(|e| io("a write", e))?
                    {
                        DsyncStatus::Done => {
                            self.direct_barrier_counts
                                .record(BarrierKind::InPlaceDataSync);
                            return Ok(());
                        }
                        DsyncStatus::UnsupportedAt { written, errno } => {
                            tracing::warn!(
                                target: "amphora.versioned",
                                event = "rwf_dsync_fallback",
                                local_idx,
                                errno,
                                "Linux pwritev2(RWF_DSYNC) unsupported; falling back to fdatasync on this channel"
                            );
                            self.rwf_dsync_supported = false;
                            let rest = data.get(written..).ok_or(LimboError::IntegerOverflow)?;
                            if !rest.is_empty() {
                                let at = offset
                                    .checked_add(
                                        u64::try_from(written)
                                            .map_err(|_| LimboError::IntegerOverflow)?,
                                    )
                                    .ok_or(LimboError::IntegerOverflow)?;
                                pwrite_all(self.file(local_idx)?, at, rest)
                                    .map_err(|e| io("a write", e))?;
                            }
                            self.sync_only(local_idx, hint, BarrierKind::WholeFileData)?;
                            self.direct_barrier_counts.record_fallback();
                            return Ok(());
                        }
                    }
                }
                pwrite_all(self.file(local_idx)?, offset, data).map_err(|e| io("a write", e))?;
                self.sync_only(local_idx, hint, BarrierKind::WholeFileData)?;
                self.direct_barrier_counts.record_fallback();
                return Ok(());
            }
            if !data.is_empty()
                && data.len() <= self.slot.max_bank_len
                && (self.backend.capabilities().fdp_hints
                    || self.backend.capabilities().native_ring)
            {
                let out = self.slot.write_at_with_barrier(
                    &mut *self.backend,
                    local_idx,
                    offset,
                    data,
                    hint,
                    Some(barrier),
                )?;
                if out.promoted_in_place {
                    self.direct_barrier_counts.record_fallback();
                }
                return Ok(());
            }
            if !data.is_empty() {
                pwrite_all(self.file(local_idx)?, offset, data).map_err(|e| io("a write", e))?;
            }
            self.sync_only(local_idx, hint, barrier)
        }
        #[cfg(not(target_os = "linux"))]
        {
            if !data.is_empty()
                && data.len() < self.slot.max_bank_len
                && self.backend.capabilities().fdp_hints
            {
                let out = self.slot.write_at_with_barrier(
                    &mut *self.backend,
                    local_idx,
                    offset,
                    data,
                    hint,
                    Some(barrier),
                )?;
                if out.promoted_in_place {
                    self.direct_barrier_counts.record_fallback();
                }
                return Ok(());
            }
            if !data.is_empty() {
                pwrite_all(self.file(local_idx)?, offset, data).map_err(|e| io("a write", e))?;
            }
            self.sync_only(local_idx, hint, barrier)
        }
    }

    /// Writes `data` at `offset` under `mode`, maintaining exact per-file [`FileSyncState`]
    /// transitions across both success and failure paths.
    fn write_bytes(
        &mut self,
        local_idx: u16,
        offset: u64,
        data: &[u8],
        hint: WriteStreamHint,
        mode: WriteSyncMode,
    ) -> Result<()> {
        if mode == WriteSyncMode::NoSync {
            if data.is_empty() {
                return Ok(());
            }
            let end = self
                .file_state(local_idx)?
                .begin_unflushed_write(offset, data.len())
                .map_err(LimboError::from)?;
            pwrite_all(self.file(local_idx)?, offset, data).map_err(|e| io("a write", e))?;
            self.file_state(local_idx)?.finish_written_range(end);
            return Ok(());
        }
        let (barrier, token, end) = match mode {
            WriteSyncMode::NoSync => return Ok(()),
            WriteSyncMode::WholeFile => self
                .file_state(local_idx)?
                .plan_write_sync(offset, data.len())
                .map_err(LimboError::from)?,
            WriteSyncMode::InPlace => self
                .file_state(local_idx)?
                .plan_write_sync_in_place(offset, data.len())
                .map_err(LimboError::from)?,
        };
        if let Err(err) = self.exec_write_with_barrier(local_idx, offset, data, hint, barrier) {
            self.file_state(local_idx)?.record_write_sync_failed(end);
            return Err(err);
        }
        let state = self.file_state(local_idx)?;
        state.finish_written_range(end);
        state.on_barrier_succeeded(barrier, token);
        Ok(())
    }

    /// Issues a standalone durability barrier for `local_idx` (`FullMetadata` when
    /// `metadata_dirty` or unmaterialized on Windows, else `WholeFileData`).
    fn sync_file(&mut self, local_idx: u16, hint: WriteStreamHint) -> Result<()> {
        let (barrier, token) = self.file_state(local_idx)?.plan_sync();
        self.sync_only(local_idx, hint, barrier)?;
        self.file_state(local_idx)?
            .on_barrier_succeeded(barrier, token);
        Ok(())
    }

    /// Writes `slices` contiguously from `offset` and issues one whole-file durability barrier.
    fn write_vectored_sync(
        &mut self,
        local_idx: u16,
        offset: u64,
        slices: &[&[u8]],
        hint: WriteStreamHint,
    ) -> Result<u64> {
        let mut total = 0usize;
        let mut non_empty = 0usize;
        let mut single: &[u8] = &[];
        for s in slices {
            if !s.is_empty() {
                total = total
                    .checked_add(s.len())
                    .ok_or(LimboError::IntegerOverflow)?;
                non_empty = non_empty.saturating_add(1);
                single = s;
            }
        }
        let total_u64 = u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)?;
        if non_empty == 0 {
            self.sync_file(local_idx, hint)?;
            return Ok(0);
        }
        if non_empty == 1 {
            self.write_bytes(local_idx, offset, single, hint, WriteSyncMode::WholeFile)?;
            return Ok(total_u64);
        }
        let (barrier, token, end) = self
            .file_state(local_idx)?
            .plan_write_sync(offset, total)
            .map_err(LimboError::from)?;
        let res = (|| -> Result<()> {
            pwritev_all(self.file(local_idx)?, offset, slices)
                .map_err(|e| io("a vectored write", e))?;
            self.sync_only(local_idx, hint, barrier)
        })();
        if let Err(err) = res {
            self.file_state(local_idx)?.record_write_sync_failed(end);
            return Err(err);
        }
        let state = self.file_state(local_idx)?;
        state.finish_written_range(end);
        state.on_barrier_succeeded(barrier, token);
        Ok(total_u64)
    }

    /// Pre-allocates and physically zero-materializes `local_idx` through `align_up(target_len,
    /// os_page)`, filling any sparse holes (including inherited holes on reopened files) while
    /// preserving every existing non-hole byte, then runs a full metadata durability barrier before
    /// advancing `durable_len` and `materialized_len` and clearing `metadata_dirty`.
    fn preallocate_materialized(
        &mut self,
        local_idx: u16,
        target_len: u64,
        hint: WriteStreamHint,
    ) -> Result<u64> {
        let align = self.slot.alignment.max(PAGE_SIZE);
        let aligned_target = align_up_u64(target_len, align)?;
        if aligned_target == 0 {
            return Ok(0);
        }
        let cur_os_len = self
            .file(local_idx)?
            .metadata()
            .map_err(|e| io("a length", e))?
            .len();
        let state = self.file_state(local_idx)?;
        let high_water = state.high_water_data_len().min(cur_os_len);
        let known_materialized = state.materialized_len();
        if cur_os_len >= aligned_target
            && known_materialized >= aligned_target
            && !state.is_metadata_dirty()
            && !state.has_prior_unflushed_writes()
            && state.durable_len() >= aligned_target
        {
            return Ok(cur_os_len);
        }
        if cur_os_len < aligned_target || known_materialized < aligned_target {
            let chunk_cap = self.slot.max_bank_len.max(align);
            let probe_end = high_water.min(aligned_target);
            let mat_start = known_materialized.min(probe_end);
            self.file_state(local_idx)?.mark_metadata_dirty();
            if mat_start < probe_end {
                materialize_existing_holes(
                    self.file(local_idx)?,
                    mat_start,
                    probe_end,
                    align,
                    chunk_cap,
                )?;
            }
            if cur_os_len < aligned_target {
                prealloc_extents(self.file(local_idx)?, cur_os_len, aligned_target)?;
            }
            if probe_end < aligned_target {
                if let Err(err) = materialize_zeros(
                    self.file(local_idx)?,
                    probe_end,
                    aligned_target,
                    align,
                    chunk_cap,
                ) {
                    if cur_os_len < aligned_target {
                        match self.file(local_idx) {
                            Ok(f) => {
                                if let Err(rollback_err) = f.set_len(cur_os_len) {
                                    tracing::warn!(
                                        target: "amphora.versioned",
                                        event = "preallocate_rollback_failed",
                                        local_idx,
                                        cur_os_len,
                                        aligned_target,
                                        error = %rollback_err,
                                        "failed to roll back file length after preallocate_materialized error"
                                    );
                                }
                            }
                            Err(lookup_err) => {
                                tracing::warn!(
                                    target: "amphora.versioned",
                                    event = "preallocate_rollback_failed",
                                    local_idx,
                                    cur_os_len,
                                    aligned_target,
                                    error = %lookup_err,
                                    "failed to resolve file handle while rolling back preallocate_materialized"
                                );
                            }
                        }
                    }
                    return Err(err);
                }
            }
            self.file_state(local_idx)?
                .record_materialized_range(aligned_target);
        }
        let final_len = cur_os_len.max(aligned_target);
        let token = self
            .file_state(local_idx)?
            .plan_full_metadata_barrier(final_len);
        if let Err(err) = self.sync_only(local_idx, hint, BarrierKind::FullMetadata) {
            self.file_state(local_idx)?
                .record_write_sync_failed(final_len);
            return Err(err);
        }
        self.file_state(local_idx)?
            .on_barrier_succeeded(BarrierKind::FullMetadata, token);
        Ok(final_len)
    }
}

/// Allocates extents covering `[existing_len .. target_len)` using native OS primitives
/// (`F_PREALLOCATE`+`ftruncate` via `rustix::fs::fallocate` on macOS, `fallocate(0)` on Linux,
/// `SetEndOfFile` on Windows), falling back to `set_len` only when the filesystem does not
/// support `fallocate`.
fn prealloc_extents(f: &std::fs::File, existing_len: u64, target_len: u64) -> Result<()> {
    let delta = target_len.saturating_sub(existing_len);
    if delta == 0 {
        return Ok(());
    }
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        loop {
            match rustix::fs::fallocate(f, rustix::fs::FallocateFlags::empty(), existing_len, delta)
            {
                Ok(()) => return Ok(()),
                Err(rustix::io::Errno::INTR) => continue,
                Err(e)
                    if e == rustix::io::Errno::OPNOTSUPP
                        || e == rustix::io::Errno::NOTSUP
                        || e == rustix::io::Errno::NOSYS
                        || e == rustix::io::Errno::INVAL =>
                {
                    return f
                        .set_len(target_len)
                        .map_err(|err| io("a preallocate", err));
                }
                Err(e) => return Err(io("a preallocate", e.into())),
            }
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        f.set_len(target_len).map_err(|e| io("a preallocate", e))
    }
}

/// Zero-writes `[start .. end)` in OS-page-aligned chunks up to `chunk_cap` bytes so every block
/// is physically materialized on APFS/ext4/XFS/NTFS (advancing NTFS Valid Data Length) without
/// disturbing any bytes in `[0 .. start)`.
fn materialize_zeros(
    f: &std::fs::File,
    start: u64,
    end: u64,
    align: usize,
    chunk_cap: usize,
) -> Result<()> {
    if start >= end {
        return Ok(());
    }
    let delta = end.saturating_sub(start);
    let align_u64 = u64::try_from(align.max(1)).map_err(|_| LimboError::IntegerOverflow)?;
    let buf_len = usize::try_from(delta)
        .unwrap_or(chunk_cap)
        .min(chunk_cap.max(align))
        .max(1);
    let mut zeros = Vec::new();
    zeros
        .try_reserve_exact(buf_len)
        .map_err(|_| LimboError::OutOfMemory)?;
    zeros.resize(buf_len, 0u8);

    let mut at = start;
    let rem = at.checked_rem(align_u64).unwrap_or(0);
    if rem != 0 {
        let head = align_u64.saturating_sub(rem).min(end.saturating_sub(at));
        let head_usize = usize::try_from(head).map_err(|_| LimboError::IntegerOverflow)?;
        let slice = zeros.get(..head_usize).ok_or(LimboError::IntegerOverflow)?;
        pwrite_all(f, at, slice).map_err(|e| io("a preallocate", e))?;
        at = at.checked_add(head).ok_or(LimboError::IntegerOverflow)?;
    }
    while at < end {
        let left = end.saturating_sub(at);
        let step = usize::try_from(left).unwrap_or(buf_len).min(buf_len);
        let slice = zeros.get(..step).ok_or(LimboError::IntegerOverflow)?;
        pwrite_all(f, at, slice).map_err(|e| io("a preallocate", e))?;
        let step_u64 = u64::try_from(step).map_err(|_| LimboError::IntegerOverflow)?;
        at = at
            .checked_add(step_u64)
            .ok_or(LimboError::IntegerOverflow)?;
    }
    Ok(())
}

/// Physically materializes every sparse/unwritten hole within existing bytes `[start .. end)`
/// without disturbing any existing data.
///
/// On Unix (`macos`/`linux`), probes `lseek(SEEK_HOLE)` / `SEEK_DATA` so already-allocated data
/// extents are skipped and only holes are zero-written (falling back to read-and-rewrite if the
/// filesystem does not support `SEEK_HOLE`). On Windows, reads and rewrites `[start .. end)` in
/// bounded chunks so existing data is preserved while NTFS physically allocates blocks and
/// advances Valid Data Length (VDL).
fn materialize_existing_holes(
    f: &std::fs::File,
    start: u64,
    end: u64,
    align: usize,
    chunk_cap: usize,
) -> Result<()> {
    if start >= end {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use rustix::fs::SeekFrom;
        let mut pos = start;
        while pos < end {
            let hole_start = match rustix::fs::seek(f, SeekFrom::Hole(pos)) {
                Ok(off) => off,
                Err(rustix::io::Errno::NXIO) => break,
                Err(e)
                    if e == rustix::io::Errno::INVAL
                        || e == rustix::io::Errno::OPNOTSUPP
                        || e == rustix::io::Errno::NOTSUP
                        || e == rustix::io::Errno::NOSYS =>
                {
                    return materialize_existing_preserving_bytes(f, pos, end, align, chunk_cap);
                }
                Err(e) => return Err(io("a preallocate", e.into())),
            };
            if hole_start >= end {
                break;
            }
            let hole_end = match rustix::fs::seek(f, SeekFrom::Data(hole_start)) {
                Ok(next_data) => next_data.min(end),
                Err(rustix::io::Errno::NXIO) => end,
                Err(e)
                    if e == rustix::io::Errno::INVAL
                        || e == rustix::io::Errno::OPNOTSUPP
                        || e == rustix::io::Errno::NOTSUP
                        || e == rustix::io::Errno::NOSYS =>
                {
                    return materialize_existing_preserving_bytes(
                        f, hole_start, end, align, chunk_cap,
                    );
                }
                Err(e) => return Err(io("a preallocate", e.into())),
            };
            let fill_start = hole_start.max(pos);
            if fill_start < hole_end {
                materialize_zeros(f, fill_start, hole_end, align, chunk_cap)?;
                pos = hole_end;
            } else {
                pos = pos.saturating_add(1);
            }
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        materialize_existing_preserving_bytes(f, start, end, align, chunk_cap)
    }
}

/// Reads `[start .. end)` in bounded chunks and writes the exact bytes back in place so existing
/// content is preserved while every sparse block is allocated and Windows NTFS VDL advances.
fn materialize_existing_preserving_bytes(
    f: &std::fs::File,
    start: u64,
    end: u64,
    align: usize,
    chunk_cap: usize,
) -> Result<()> {
    if start >= end {
        return Ok(());
    }
    let delta = end.saturating_sub(start);
    let buf_len = usize::try_from(delta)
        .unwrap_or(chunk_cap)
        .min(chunk_cap.max(align))
        .max(1);
    let mut buf = Vec::new();
    buf.try_reserve_exact(buf_len)
        .map_err(|_| LimboError::OutOfMemory)?;
    buf.resize(buf_len, 0u8);

    let mut at = start;
    while at < end {
        let left = end.saturating_sub(at);
        let step = usize::try_from(left).unwrap_or(buf_len).min(buf_len);
        let slice = buf.get_mut(..step).ok_or(LimboError::IntegerOverflow)?;
        let got = pread(f, at, slice).map_err(|e| io("a preallocate", e))?;
        if let Some(tail) = slice.get_mut(got..) {
            tail.fill(0u8);
        }
        pwrite_all(f, at, slice).map_err(|e| io("a preallocate", e))?;
        let step_u64 = u64::try_from(step).map_err(|_| LimboError::IntegerOverflow)?;
        at = at
            .checked_add(step_u64)
            .ok_or(LimboError::IntegerOverflow)?;
    }
    Ok(())
}

/// Full durability barrier for a Unix file or directory fd (`F_FULLFSYNC` on macOS with
/// `fsync` fallback only if a filesystem reports `ENOTSUP`/`EINVAL`, `fsync` elsewhere).
#[cfg(unix)]
fn sync_unix_fd<Fd: rustix::fd::AsFd>(fd: &Fd) -> Result<()> {
    #[cfg(target_os = "macos")]
    {
        loop {
            match rustix::fs::fcntl_fullfsync(fd) {
                Ok(()) => return Ok(()),
                Err(rustix::io::Errno::INTR) => continue,
                Err(e)
                    if e == rustix::io::Errno::NOTSUP
                        || e == rustix::io::Errno::OPNOTSUPP
                        || e == rustix::io::Errno::INVAL =>
                {
                    break;
                }
                Err(e) => return Err(io("an fsync", e.into())),
            }
        }
    }
    loop {
        match rustix::fs::fsync(fd) {
            Ok(()) => return Ok(()),
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => return Err(io("an fsync", e.into())),
        }
    }
}

/// Anchors a database directory to its identity at [`Files::open`] time so lazy `File::Spill`,
/// `File::Redo`, and Windows `File::Data` read channels never drift across `chdir` (or, on Unix,
/// across directory renames).
struct DirAnchor {
    #[cfg(unix)]
    dir_fd: std::os::fd::OwnedFd,
    dir: std::path::PathBuf,
}

impl DirAnchor {
    #[cfg(unix)]
    fn open(dir: &std::path::Path) -> Result<Self> {
        use rustix::fs::{self, Mode, OFlags};
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        let dir_fd = loop {
            match fs::open(dir, flags, Mode::empty()) {
                Ok(fd) => break fd,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("a directory", e.into())),
            }
        };
        let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        Ok(Self {
            dir_fd,
            dir: canonical,
        })
    }

    #[cfg(not(unix))]
    fn open(dir: &std::path::Path) -> Result<Self> {
        let dir = std::fs::canonicalize(dir).map_err(|e| io("a directory", e))?;
        Ok(Self { dir })
    }

    #[cfg(unix)]
    fn create_dir(&self, name: &str) -> Result<()> {
        use rustix::fs::{self, AtFlags, FileType, Mode};
        let mode = Mode::RWXU.union(Mode::RWXG).union(Mode::RWXO);
        loop {
            match fs::mkdirat(&self.dir_fd, name, mode) {
                Ok(()) => return Ok(()),
                Err(rustix::io::Errno::INTR) => continue,
                Err(rustix::io::Errno::EXIST) => {
                    let stat = loop {
                        match fs::statat(&self.dir_fd, name, AtFlags::empty()) {
                            Ok(st) => break st,
                            Err(rustix::io::Errno::INTR) => continue,
                            Err(e) => return Err(io("a directory", e.into())),
                        }
                    };
                    if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
                        return Ok(());
                    }
                    return Err(io(
                        "a directory",
                        std::io::Error::new(
                            std::io::ErrorKind::AlreadyExists,
                            format!("path {name:?} exists and is not a directory"),
                        ),
                    ));
                }
                Err(e) => return Err(io("a directory", e.into())),
            }
        }
    }

    #[cfg(not(unix))]
    fn create_dir(&self, name: &str) -> Result<()> {
        let path = self.dir.join(name);
        match std::fs::create_dir(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if path.is_dir() {
                    Ok(())
                } else {
                    Err(io("a directory", e))
                }
            }
            Err(e) => Err(io("a directory", e)),
        }
    }

    #[cfg(unix)]
    fn write_file(&self, name: &str, data: &[u8]) -> Result<()> {
        use rustix::fs::{self, Mode, OFlags};
        use std::io::Write;
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC;
        let mode = Mode::RUSR
            .union(Mode::WUSR)
            .union(Mode::RGRP)
            .union(Mode::WGRP)
            .union(Mode::ROTH)
            .union(Mode::WOTH);
        let fd = loop {
            match fs::openat(&self.dir_fd, name, flags, mode) {
                Ok(fd) => break fd,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("a write", e.into())),
            }
        };
        let mut f = std::fs::File::from(fd);
        f.write_all(data).map_err(|e| io("a write", e))
    }

    #[cfg(not(unix))]
    fn write_file(&self, name: &str, data: &[u8]) -> Result<()> {
        std::fs::write(self.dir.join(name), data).map_err(|e| io("a write", e))
    }

    #[cfg(unix)]
    fn read_file(&self, name: &str) -> Result<Option<Vec<u8>>> {
        use rustix::fs::{self, Mode, OFlags};
        use std::io::Read;
        let flags = OFlags::RDONLY | OFlags::CLOEXEC;
        let fd = loop {
            match fs::openat(&self.dir_fd, name, flags, Mode::empty()) {
                Ok(fd) => break fd,
                Err(rustix::io::Errno::INTR) => continue,
                Err(rustix::io::Errno::NOENT) => return Ok(None),
                Err(e) => return Err(io("a read", e.into())),
            }
        };
        let mut f = std::fs::File::from(fd);
        let mut out = Vec::new();
        f.read_to_end(&mut out).map_err(|e| io("a read", e))?;
        Ok(Some(out))
    }

    #[cfg(not(unix))]
    fn read_file(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match std::fs::read(self.dir.join(name)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io("a read", e)),
        }
    }

    #[cfg(unix)]
    fn sync_file(&self, name: &str) -> Result<()> {
        use rustix::fs::{self, FileType, Mode, OFlags};
        let flags = OFlags::RDONLY | OFlags::CLOEXEC;
        let fd = loop {
            match fs::openat(&self.dir_fd, name, flags, Mode::empty()) {
                Ok(fd) => break fd,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("an fsync", e.into())),
            }
        };
        let stat = loop {
            match fs::fstat(&fd) {
                Ok(st) => break st,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("an fsync", e.into())),
            }
        };
        if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
            return Err(io(
                "an fsync",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("directory {name:?} exists at file path"),
                ),
            ));
        }
        sync_unix_fd(&fd)
    }

    #[cfg(not(unix))]
    fn sync_file(&self, name: &str) -> Result<()> {
        let path = self.dir.join(name);
        let meta = std::fs::symlink_metadata(&path).map_err(|e| io("an fsync", e))?;
        if meta.is_dir() {
            return Err(io(
                "an fsync",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("directory {name:?} exists at file path"),
                ),
            ));
        }
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| io("an fsync", e))?;
        f.sync_all().map_err(|e| io("an fsync", e))
    }

    #[cfg(unix)]
    fn rename_file(&self, from: &str, to: &str) -> Result<()> {
        use rustix::fs::{self, AtFlags, FileType};
        let from_stat = loop {
            match fs::statat(&self.dir_fd, from, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => break st,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("a rename", e.into())),
            }
        };
        if FileType::from_raw_mode(from_stat.st_mode) == FileType::Directory {
            return Err(io(
                "a rename",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("source {from:?} is a directory"),
                ),
            ));
        }
        loop {
            match fs::statat(&self.dir_fd, to, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => {
                    if FileType::from_raw_mode(st.st_mode) == FileType::Directory {
                        return Err(io(
                            "a rename",
                            std::io::Error::new(
                                std::io::ErrorKind::IsADirectory,
                                format!("destination {to:?} is a directory"),
                            ),
                        ));
                    }
                    break;
                }
                Err(rustix::io::Errno::NOENT) => break,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("a rename", e.into())),
            }
        }
        loop {
            match fs::renameat(&self.dir_fd, from, &self.dir_fd, to) {
                Ok(()) => return Ok(()),
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("a rename", e.into())),
            }
        }
    }

    #[cfg(not(unix))]
    fn rename_file(&self, from: &str, to: &str) -> Result<()> {
        let from_path = self.dir.join(from);
        let to_path = self.dir.join(to);
        let from_meta = std::fs::symlink_metadata(&from_path).map_err(|e| io("a rename", e))?;
        if from_meta.is_dir() {
            return Err(io(
                "a rename",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("source {from:?} is a directory"),
                ),
            ));
        }
        match std::fs::symlink_metadata(&to_path) {
            Ok(to_meta) if to_meta.is_dir() => {
                return Err(io(
                    "a rename",
                    std::io::Error::new(
                        std::io::ErrorKind::IsADirectory,
                        format!("destination {to:?} is a directory"),
                    ),
                ));
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io("a rename", e)),
        }
        #[cfg(windows)]
        {
            super::io_ring::atomic_replace_file(&from_path, &to_path).map_err(|e| io("a rename", e))
        }
        #[cfg(not(windows))]
        {
            std::fs::rename(&from_path, &to_path).map_err(|e| io("a rename", e))
        }
    }

    #[cfg(unix)]
    fn remove_file(&self, name: &str) -> Result<()> {
        use rustix::fs::AtFlags;
        loop {
            match rustix::fs::unlinkat(&self.dir_fd, name, AtFlags::empty()) {
                Ok(()) | Err(rustix::io::Errno::NOENT) => return Ok(()),
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("a remove", e.into())),
            }
        }
    }

    #[cfg(not(unix))]
    fn remove_file(&self, name: &str) -> Result<()> {
        match std::fs::remove_file(self.dir.join(name)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io("a remove", e)),
        }
    }

    fn remove_dir_all(&self, name: &str) -> Result<()> {
        let path = self.dir.join(name);
        match std::fs::remove_dir_all(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io("a remove", e)),
        }
    }

    fn list_entries(&self) -> Result<Vec<String>> {
        let entries = std::fs::read_dir(&self.dir).map_err(|e| io("a directory", e))?;
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| io("a directory", e))?;
            if let Some(name) = entry.file_name().to_str() {
                names.push(name.to_owned());
            }
        }
        names.sort();
        Ok(names)
    }

    #[cfg(unix)]
    fn sync_dir(&self) -> Result<()> {
        sync_unix_fd(&self.dir_fd)
    }

    #[cfg(not(unix))]
    fn sync_dir(&self) -> Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        let handle = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(&self.dir)
            .map_err(|e| io("a directory sync", e))?;
        handle.sync_all().map_err(|e| io("a directory sync", e))
    }

    #[cfg(unix)]
    fn open_file(&self, name: &str) -> Result<std::fs::File> {
        use rustix::fs::{self, Mode, OFlags};
        let flags = OFlags::RDWR | OFlags::CREATE | OFlags::CLOEXEC;
        let mode = Mode::RUSR
            .union(Mode::WUSR)
            .union(Mode::RGRP)
            .union(Mode::WGRP)
            .union(Mode::ROTH)
            .union(Mode::WOTH);
        let fd = loop {
            match fs::openat(&self.dir_fd, name, flags, mode) {
                Ok(fd) => break fd,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(io("an open", e.into())),
            }
        };
        Ok(std::fs::File::from(fd))
    }

    #[cfg(not(unix))]
    fn open_file(&self, name: &str) -> Result<std::fs::File> {
        io_ring::open_ring_file(&self.dir.join(name), true)
    }

    #[cfg(unix)]
    fn existing_len(&self, name: &str) -> Result<Option<u64>> {
        use rustix::fs::{self, AtFlags};
        loop {
            match fs::statat(&self.dir_fd, name, AtFlags::empty()) {
                Ok(stat) => {
                    let len =
                        u64::try_from(stat.st_size).map_err(|_| LimboError::IntegerOverflow)?;
                    return Ok(Some(len));
                }
                Err(rustix::io::Errno::INTR) => continue,
                Err(rustix::io::Errno::NOENT) => return Ok(None),
                Err(e) => return Err(io("a length", e.into())),
            }
        }
    }

    #[cfg(not(unix))]
    fn existing_len(&self, name: &str) -> Result<Option<u64>> {
        match std::fs::metadata(self.dir.join(name)) {
            Ok(meta) => Ok(Some(meta.len())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io("a length", e)),
        }
    }
}

/// Lazily opened single-file [`RingChannel`] used for `File::Spill` and per-shard Windows
/// `File::Data` read channels so unused files/shards hold zero extra worker threads or ring fds.
enum LazyFileRing {
    /// Holds the eagerly opened file handle from [`Files::open`], preserving open-fd identity
    /// across `chdir` and directory renames while deferring ring/worker activation.
    Prepared {
        file: std::fs::File,
        probe: ProbeOverride,
    },
    /// Opens a fresh independent handle through [`DirAnchor`] on activation (used by Windows
    /// per-shard `File::Data` readers, each needing its own `FILE_OBJECT` for IOCP, and as the
    /// retry state if [`RingChannel::open`] fails while activating [`Self::Prepared`]).
    Unopened {
        probe: ProbeOverride,
    },
    Active(RingChannel),
}

impl LazyFileRing {
    fn is_active(&self) -> bool {
        matches!(self, Self::Active(_))
    }

    #[cfg(not(unix))]
    fn file_len(&self, dir: &DirAnchor, name: &str) -> Result<u64> {
        match self {
            Self::Prepared { file, .. } => {
                Ok(file.metadata().map_err(|e| io("a length", e))?.len())
            }
            Self::Unopened { .. } => Ok(dir.existing_len(name)?.unwrap_or(0)),
            Self::Active(ch) => Ok(ch.file(0)?.metadata().map_err(|e| io("a length", e))?.len()),
        }
    }

    fn inactive_len(&self, dir: &DirAnchor, name: &str) -> Result<Option<u64>> {
        match self {
            Self::Prepared { file, .. } => {
                Ok(Some(file.metadata().map_err(|e| io("a length", e))?.len()))
            }
            Self::Unopened { .. } => dir.existing_len(name),
            Self::Active(ch) => Ok(Some(
                ch.file(0)?.metadata().map_err(|e| io("a length", e))?.len(),
            )),
        }
    }

    fn ensure_active(&mut self, dir: &DirAnchor, name: &str) -> Result<&mut RingChannel> {
        if !self.is_active() {
            let (file, probe) = match std::mem::replace(
                self,
                Self::Unopened {
                    probe: ProbeOverride::Auto,
                },
            ) {
                Self::Prepared { file, probe } => {
                    *self = Self::Unopened { probe };
                    (file, probe)
                }
                Self::Unopened { probe } => {
                    *self = Self::Unopened { probe };
                    let file = dir.open_file(name)?;
                    (file, probe)
                }
                Self::Active(ch) => {
                    *self = Self::Active(ch);
                    return match self {
                        Self::Active(ch) => Ok(ch),
                        Self::Prepared { .. } | Self::Unopened { .. } => {
                            Err(LimboError::InternalError(
                                "versioned storage: file ring channel failed to activate".into(),
                            ))
                        }
                    };
                }
            };
            let ch = RingChannel::open(vec![file], probe)?;
            *self = Self::Active(ch);
        }
        match self {
            Self::Active(ch) => Ok(ch),
            Self::Prepared { .. } | Self::Unopened { .. } => Err(LimboError::InternalError(
                "versioned storage: file ring channel failed to activate".into(),
            )),
        }
    }
}

/// Lock-free positional read handles for the four base database files on Unix (`pread` / `preadv`
/// / `fstat` take `&std::fs::File` with zero userspace locks and zero kernel offset locks).
#[cfg(unix)]
struct BaseReadFiles {
    data: std::fs::File,
    journal: std::fs::File,
    journal_next: std::fs::File,
    spill: std::fs::File,
}

#[cfg(unix)]
impl BaseReadFiles {
    fn get(&self, file: File) -> Option<&std::fs::File> {
        match file {
            File::Data => Some(&self.data),
            File::Journal => Some(&self.journal),
            File::JournalNext => Some(&self.journal_next),
            File::Spill => Some(&self.spill),
            File::Redo { .. } => None,
        }
    }
}

/// Stable per-thread home shard index for non-Unix (`Windows`) concurrent `File::Data` reads.
#[cfg(not(unix))]
fn thread_read_shard() -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT_SHARD: AtomicUsize = AtomicUsize::new(1);
    thread_local! {
        static HOME: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    HOME.with(|cell| {
        let raw = cell.get();
        if let Some(idx) = raw.checked_sub(1) {
            return idx;
        }
        let assigned = NEXT_SHARD.fetch_add(1, Ordering::Relaxed);
        let stored = assigned.max(1);
        cell.set(stored);
        stored.saturating_sub(1)
    })
}

/// Hardware-parallelism-sized lazy sharded [`RingChannel`] pool for concurrent `File::Data` reads
/// on non-Unix (`Windows`) hosts so N reader threads never serialize on `Files::base_ring`.
#[cfg(not(unix))]
struct ShardedReadRings {
    shards: Box<[Mutex<LazyFileRing>]>,
}

#[cfg(not(unix))]
impl ShardedReadRings {
    fn new(probe: ProbeOverride) -> Result<Self> {
        let count = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let mut shards = Vec::new();
        shards
            .try_reserve_exact(count)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..count {
            shards.push(Mutex::new(LazyFileRing::Unopened { probe }));
        }
        Ok(Self {
            shards: shards.into_boxed_slice(),
        })
    }

    fn read_at(&self, dir: &DirAnchor, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let n = self.shards.len();
        if n == 0 {
            return Err(LimboError::InternalError(
                "versioned storage: missing data read shard".into(),
            ));
        }
        let start = thread_read_shard().checked_rem(n).unwrap_or(0);
        for step in 0..n {
            let idx = start.wrapping_add(step).checked_rem(n).unwrap_or(0);
            if let Some(mu) = self.shards.get(idx) {
                if let Some(mut guard) = mu.try_lock() {
                    let ch = guard.ensure_active(dir, "data")?;
                    return ch.slot.read_at(&mut *ch.backend, 0, offset, buf);
                }
            }
        }
        let mu = self.shards.get(start).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing data read shard".into())
        })?;
        let mut guard = mu.lock();
        let ch = guard.ensure_active(dir, "data")?;
        ch.slot.read_at(&mut *ch.backend, 0, offset, buf)
    }
}

/// One redo file's ring channel, opened lazily on its first I/O so an unused lane or turn holds
/// zero file descriptors, kernel ring descriptors and worker threads. Every turn file has its own
/// channel and lock: a barrier on one turn never queues behind I/O on the other, so a lane's
/// active-turn flushes overlap a checkpoint's cut of its retired turn (`docs/design/engine.md`
/// §16.3).
enum TurnChannel {
    Unopened {
        probe: ProbeOverride,
    },
    Active {
        ch: RingChannel,
        /// The file's allocated length, used to geometrically pre-extend it (`CLRS §17.4`) so
        /// steady-state `write_sync` barriers avoid per-flush EOF metadata updates on
        /// APFS/ext4/NTFS.
        allocated: u64,
    },
}

/// A turn channel registers its one redo file at index 0.
const TURN_FILE: u16 = 0;

impl TurnChannel {
    fn ensure_active_with_alloc(
        &mut self,
        dir: &DirAnchor,
        lane: usize,
        turn: usize,
    ) -> Result<(&mut RingChannel, &mut u64)> {
        if let Self::Unopened { probe } = self {
            let f = dir.open_file(&redo_name(lane, turn))?;
            let len = f.metadata().map_err(|e| io("a length", e))?.len();
            let ch = RingChannel::open(vec![f], *probe)?;
            *self = Self::Active { ch, allocated: len };
        }
        match self {
            Self::Active { ch, allocated } => Ok((ch, allocated)),
            Self::Unopened { .. } => Err(LimboError::InternalError(
                "versioned storage: redo ring channel failed to activate".into(),
            )),
        }
    }

    fn ensure_active(
        &mut self,
        dir: &DirAnchor,
        lane: usize,
        turn: usize,
    ) -> Result<&mut RingChannel> {
        self.ensure_active_with_alloc(dir, lane, turn)
            .map(|(ch, _)| ch)
    }
}

/// A redo file's name in a directory.
fn redo_name(lane: usize, turn: usize) -> String {
    format!("redo-{lane}-{turn}")
}

/// The lane a redo file's name names, if it names one.
fn lane_of(name: &str) -> Option<usize> {
    let rest = name.strip_prefix("redo-")?;
    match rest.split_once('-')? {
        (lane, "0" | "1") => lane.parse().ok(),
        _ => None,
    }
}

/// The files in a directory: `data`, `journal`, `journal-next`, each lane's `redo-<lane>-0`
/// and `redo-<lane>-1`, and `spill`. Writes, flushes, and truncates execute through
/// registered-buffer [`IoRingBackend`] channels (`base_ring` for `data`/`journal`/`journal-next`,
/// lazy `spill_ring` for `spill`, a lazy `redo_rings` channel for each redo file); concurrent
/// reads on `File::Data` never serialize behind `base_ring` (lock-free `pread`/`preadv` on Unix;
/// per-core lazy sharded ring channels on Windows).
pub struct Files {
    dir: DirAnchor,
    base_ring: Mutex<RingChannel>,
    spill_ring: Mutex<LazyFileRing>,
    #[cfg(unix)]
    base_read_files: BaseReadFiles,
    #[cfg(not(unix))]
    data_read_rings: ShardedReadRings,
    /// `redo-<lane>-<turn>`'s channel at `2 * lane + turn`.
    redo_rings: Vec<Mutex<TurnChannel>>,
    caps: BackendCapabilities,
    lanes: usize,
}

impl Files {
    /// Opens (creating) the files in `dir`, with `lanes` lanes, or as many as it already holds if
    /// more: a lane's records are never left unread.
    pub fn open(dir: &std::path::Path, lanes: usize) -> Result<Self> {
        Self::open_with_probe(dir, lanes, ProbeOverride::Auto)
    }

    /// Opens the files in `dir` with an explicit [`ProbeOverride`] so callers and tests (`S6.2.1`)
    /// can verify automatic fallback transitions deterministically on any host.
    pub fn open_with_probe(
        dir: &std::path::Path,
        lanes: usize,
        probe: ProbeOverride,
    ) -> Result<Self> {
        check_lanes(lanes)?;
        let anchor = DirAnchor::open(dir)?;
        let mut held = lanes;
        #[cfg(unix)]
        let entries = std::fs::read_dir(dir).map_err(|e| io("a directory", e))?;
        #[cfg(not(unix))]
        let entries = std::fs::read_dir(&anchor.dir).map_err(|e| io("a directory", e))?;
        for entry in entries {
            let entry = entry.map_err(|e| io("a directory", e))?;
            if let Some(lane) = entry.file_name().to_str().and_then(lane_of) {
                held = held.max(lane.checked_add(1).ok_or(LimboError::IntegerOverflow)?);
            }
        }

        let data_file = anchor.open_file("data")?;
        let journal_file = anchor.open_file("journal")?;
        let journal_next_file = anchor.open_file("journal-next")?;
        let spill_file = anchor.open_file("spill")?;
        #[cfg(unix)]
        let base_read_files = BaseReadFiles {
            data: data_file.try_clone().map_err(|e| io("data", e))?,
            journal: journal_file.try_clone().map_err(|e| io("journal", e))?,
            journal_next: journal_next_file
                .try_clone()
                .map_err(|e| io("journal-next", e))?,
            spill: spill_file.try_clone().map_err(|e| io("spill", e))?,
        };
        let base_files = vec![data_file, journal_file, journal_next_file];

        let redo_files = held.checked_mul(2).ok_or(LimboError::IntegerOverflow)?;
        let mut redo_rings = Vec::new();
        redo_rings
            .try_reserve_exact(redo_files)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..redo_files {
            redo_rings.push(Mutex::new(TurnChannel::Unopened { probe }));
        }

        let base_channel = RingChannel::open(base_files, probe)?;
        let caps = base_channel.backend.capabilities();
        let spill_ring = Mutex::new(LazyFileRing::Prepared {
            file: spill_file,
            probe,
        });
        #[cfg(not(unix))]
        let data_read_rings = ShardedReadRings::new(probe)?;
        Ok(Self {
            dir: anchor,
            base_ring: Mutex::new(base_channel),
            spill_ring,
            #[cfg(unix)]
            base_read_files,
            #[cfg(not(unix))]
            data_read_rings,
            redo_rings,
            caps,
            lanes: held,
        })
    }

    /// Capabilities and typed fallback status probed when opening the underlying [`IoRingBackend`].
    #[must_use]
    pub const fn capabilities(&self) -> BackendCapabilities {
        self.caps
    }

    /// Snapshot of `file`'s current durability tracking state (`metadata_dirty`,
    /// `has_prior_unflushed_writes`, `durable_len`) without activating unopened lazy channels.
    pub fn file_sync_state(&self, file: File) -> Result<FileSyncSnapshot> {
        match file {
            File::Data => Ok(self.base_ring.lock().file_state(0)?.snapshot()),
            File::Journal => Ok(self.base_ring.lock().file_state(1)?.snapshot()),
            File::JournalNext => Ok(self.base_ring.lock().file_state(2)?.snapshot()),
            File::Spill => match &*self.spill_ring.lock() {
                LazyFileRing::Active(ch) => Ok(ch.file_state(0)?.snapshot()),
                LazyFileRing::Prepared { .. } | LazyFileRing::Unopened { .. } => {
                    Ok(FileSyncSnapshot {
                        metadata_dirty: true,
                        has_prior_unflushed_writes: false,
                        durable_len: 0,
                        materialized_len: 0,
                    })
                }
            },
            File::Redo { lane, turn } => match &*self.turn_ring(lane, turn)?.lock() {
                TurnChannel::Active { ch, .. } => Ok(ch.file_state(TURN_FILE)?.snapshot()),
                TurnChannel::Unopened { .. } => Ok(FileSyncSnapshot {
                    metadata_dirty: true,
                    has_prior_unflushed_writes: false,
                    durable_len: 0,
                    materialized_len: 0,
                }),
            },
        }
    }

    /// Executed durability barrier counts on the channel owning `file`.
    pub fn barrier_counts(&self, file: File) -> Result<BarrierCounts> {
        match file {
            File::Data | File::Journal | File::JournalNext => {
                Ok(self.base_ring.lock().barrier_counts())
            }
            File::Spill => match &*self.spill_ring.lock() {
                LazyFileRing::Active(ch) => Ok(ch.barrier_counts()),
                LazyFileRing::Prepared { .. } | LazyFileRing::Unopened { .. } => {
                    Ok(BarrierCounts::new())
                }
            },
            File::Redo { lane, turn } => match &*self.turn_ring(lane, turn)?.lock() {
                TurnChannel::Active { ch, .. } => Ok(ch.barrier_counts()),
                TurnChannel::Unopened { .. } => Ok(BarrierCounts::new()),
            },
        }
    }

    /// `redo-<lane>-<turn>`'s own channel.
    fn turn_ring(&self, lane: usize, turn: usize) -> Result<&Mutex<TurnChannel>> {
        if lane >= self.lanes {
            return Err(LimboError::InternalError(format!(
                "versioned storage: no redo lane {lane} among {}",
                self.lanes
            )));
        }
        if turn >= 2 {
            return Err(LimboError::InternalError(format!(
                "versioned storage: invalid redo turn {turn}"
            )));
        }
        let at = lane
            .checked_mul(2)
            .and_then(|l| l.checked_add(turn))
            .ok_or(LimboError::IntegerOverflow)?;
        self.redo_rings.get(at).ok_or_else(|| {
            LimboError::InternalError("versioned storage: a missing redo ring".into())
        })
    }

    fn with_active_ring<T>(
        &self,
        file: File,
        f: impl FnOnce(&mut RingChannel, u16) -> Result<T>,
    ) -> Result<T> {
        match file {
            File::Data => f(&mut self.base_ring.lock(), 0),
            File::Journal => f(&mut self.base_ring.lock(), 1),
            File::JournalNext => f(&mut self.base_ring.lock(), 2),
            File::Spill => {
                let mut guard = self.spill_ring.lock();
                let ch = guard.ensure_active(&self.dir, "spill")?;
                f(ch, 0)
            }
            File::Redo { lane, turn } => {
                let mut guard = self.turn_ring(lane, turn)?.lock();
                let ch = guard.ensure_active(&self.dir, lane, turn)?;
                f(ch, TURN_FILE)
            }
        }
    }
}

#[cfg(target_os = "linux")]
enum DsyncStatus {
    Done,
    UnsupportedAt { written: usize, errno: i32 },
}

/// Safe single-call `pwritev2(..., RWF_DSYNC)` for in-place Linux overwrites (zero `unsafe`).
#[cfg(target_os = "linux")]
fn pwritev2_dsync_all(f: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<DsyncStatus> {
    let mut done = 0usize;
    while done < data.len() {
        let Some(at) = u64::try_from(done).ok().and_then(|d| offset.checked_add(d)) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "offset overflow",
            ));
        };
        let Some(rest) = data.get(done..) else {
            break;
        };
        match rustix::io::pwritev2(
            f,
            &[std::io::IoSlice::new(rest)],
            at,
            rustix::io::ReadWriteFlags::DSYNC,
        ) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "pwritev2 wrote zero bytes",
                ));
            }
            Ok(n) => done = done.saturating_add(n),
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) if io_ring::is_linux_rwf_dsync_unsupported(e.raw_os_error()) => {
                return Ok(DsyncStatus::UnsupportedAt {
                    written: done,
                    errno: e.raw_os_error(),
                });
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(DsyncStatus::Done)
}

#[cfg(target_os = "linux")]
fn sync_fd_linux(f: &std::fs::File, barrier: BarrierKind) -> Result<()> {
    let what = match barrier {
        BarrierKind::FullMetadata => "an fsync",
        BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => "an fdatasync",
    };
    loop {
        let res = match barrier {
            BarrierKind::FullMetadata => rustix::fs::fsync(f),
            BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => rustix::fs::fdatasync(f),
        };
        match res {
            Ok(()) => return Ok(()),
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => return Err(io(what, e.into())),
        }
    }
}

/// Direct positional write (`pwrite(2)`) handling `EINTR` and short writes with zero bounce copies.
#[cfg(unix)]
fn pwrite_all(f: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let mut done = 0usize;
    while done < data.len() {
        let Some(at) = u64::try_from(done).ok().and_then(|d| offset.checked_add(d)) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "offset overflow",
            ));
        };
        let Some(rest) = data.get(done..) else {
            break;
        };
        match f.write_at(rest, at) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "pwrite wrote zero bytes",
                ));
            }
            Ok(n) => done = done.saturating_add(n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Vectored positional write (`pwritev(2)`) handling `EINTR`, `IOV_MAX` capping (handled by
/// `rustix`), and partial writes with zero bounce copies and stack-only slice storage for <= 64
/// stripes.
#[cfg(unix)]
fn pwritev_all(f: &std::fs::File, offset: u64, slices: &[&[u8]]) -> std::io::Result<()> {
    let mut done = 0u64;
    let mut k = 0usize;
    let mut within = 0usize;
    let mut io_slices: SmallVec<[std::io::IoSlice<'_>; 64]> = SmallVec::new();
    while k < slices.len() {
        while let Some(s) = slices.get(k) {
            if within < s.len() {
                break;
            }
            k = k.saturating_add(1);
            within = 0;
        }
        if k >= slices.len() {
            break;
        }
        let Some(at) = offset.checked_add(done) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "offset overflow",
            ));
        };
        io_slices.clear();
        if let Some(first) = slices.get(k).and_then(|s| s.get(within..)) {
            if !first.is_empty() {
                io_slices.push(std::io::IoSlice::new(first));
            }
        }
        for s in slices.get(k.saturating_add(1)..).unwrap_or_default() {
            if !s.is_empty() {
                io_slices.push(std::io::IoSlice::new(s));
            }
        }
        if io_slices.is_empty() {
            break;
        }
        let wrote = match rustix::io::pwritev(f, &io_slices, at) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "pwritev wrote zero bytes",
                ));
            }
            Ok(n) => n,
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => return Err(e.into()),
        };
        let wrote_u64 = u64::try_from(wrote).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "write length overflow")
        })?;
        done = done.checked_add(wrote_u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "offset overflow")
        })?;
        let mut left = wrote;
        while left > 0 {
            let room = slices.get(k).map_or(0, |s| s.len().saturating_sub(within));
            if left < room {
                within = within.saturating_add(left);
                left = 0;
            } else {
                left = left.saturating_sub(room);
                k = k.saturating_add(1);
                within = 0;
                if room == 0 && k >= slices.len() {
                    break;
                }
            }
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn pread(f: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let Some(at) = u64::try_from(done).ok().and_then(|d| offset.checked_add(d)) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "offset overflow",
            ));
        };
        let Some(rest) = buf.get_mut(done..) else {
            break;
        };
        match f.seek_read(rest, at)? {
            0 => break,
            n => done = done.saturating_add(n),
        }
    }
    Ok(done)
}

#[cfg(not(unix))]
fn pwrite_all(f: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < data.len() {
        let Some(at) = u64::try_from(done).ok().and_then(|d| offset.checked_add(d)) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "offset overflow",
            ));
        };
        let Some(rest) = data.get(done..) else {
            break;
        };
        match f.seek_write(rest, at) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "seek_write wrote zero bytes",
                ));
            }
            Ok(n) => done = done.saturating_add(n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn pwritev_all(f: &std::fs::File, offset: u64, slices: &[&[u8]]) -> std::io::Result<()> {
    let mut total = 0usize;
    let mut non_empty = 0usize;
    let mut only: &[u8] = &[];
    for s in slices {
        if !s.is_empty() {
            total = total.checked_add(s.len()).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "write length overflow")
            })?;
            non_empty = non_empty.saturating_add(1);
            only = s;
        }
    }
    if non_empty == 0 {
        return Ok(());
    }
    if non_empty == 1 {
        return pwrite_all(f, offset, only);
    }
    let mut buf = Vec::new();
    buf.try_reserve_exact(total)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::OutOfMemory, "coalesce buffer OOM"))?;
    for s in slices {
        if !s.is_empty() {
            buf.extend_from_slice(s);
        }
    }
    pwrite_all(f, offset, &buf)
}

/// Lock-free positional read (`pread(2)`) handling `EINTR` and short reads with zero allocations.
#[cfg(unix)]
fn pread(f: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let Some(at) = u64::try_from(done).ok().and_then(|d| offset.checked_add(d)) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "offset overflow",
            ));
        };
        let Some(rest) = buf.get_mut(done..) else {
            break;
        };
        match f.read_at(rest, at) {
            Ok(0) => break,
            Ok(n) => done = done.saturating_add(n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}

/// `bufs` read back to back from `offset` with `preadv`: one call, again for what a call left
/// (the kernel takes at most `IOV_MAX` buffers a call, which rustix caps a call at, and a signal
/// can end one short), until every buffer is full or the file ends: the bytes read, fewer past the
/// file's end.
#[cfg(unix)]
fn preadv(f: &std::fs::File, offset: u64, bufs: &mut [&mut [u8]]) -> std::io::Result<usize> {
    let (mut done, mut k, mut within) = (0usize, 0usize, 0usize);
    while k < bufs.len() {
        let at = offset.saturating_add(u64::try_from(done).unwrap_or(u64::MAX));
        let got = {
            let mut rest = bufs.iter_mut().skip(k);
            let mut slices: Vec<std::io::IoSliceMut<'_>> = Vec::new();
            if let Some(first) = rest.next() {
                slices.push(std::io::IoSliceMut::new(
                    first.get_mut(within..).unwrap_or_default(),
                ));
            }
            slices.extend(rest.map(|b| std::io::IoSliceMut::new(b)));
            match rustix::io::preadv(f, &mut slices, at) {
                Ok(got) => got,
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(e.into()),
            }
        };
        if got == 0 {
            break;
        }
        done = done.saturating_add(got);
        let mut left = got;
        while left > 0 {
            let room = bufs.get(k).map_or(0, |b| b.len().saturating_sub(within));
            if left < room {
                within = within.saturating_add(left);
                left = 0;
            } else {
                left = left.saturating_sub(room);
                k = k.saturating_add(1);
                within = 0;
                if room == 0 && k >= bufs.len() {
                    break;
                }
            }
        }
    }
    Ok(done)
}

impl Disk for Files {
    fn lanes(&self) -> usize {
        self.lanes
    }

    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        #[cfg(unix)]
        if let Some(f) = self.base_read_files.get(file) {
            return pread(f, offset, buf).map_err(|e| io("a read", e));
        }
        #[cfg(not(unix))]
        if file == File::Data {
            return self.data_read_rings.read_at(&self.dir, offset, buf);
        }
        #[cfg(not(unix))]
        if file == File::Spill {
            let mut guard = self.spill_ring.lock();
            if !guard.is_active() && guard.inactive_len(&self.dir, "spill")?.unwrap_or(0) == 0 {
                return Ok(0);
            }
            let ch = guard.ensure_active(&self.dir, "spill")?;
            return ch.slot.read_at(&mut *ch.backend, 0, offset, buf);
        }
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            if matches!(*guard, TurnChannel::Unopened { .. })
                && self.dir.existing_len(&redo_name(lane, turn))?.unwrap_or(0) == 0
            {
                return Ok(0);
            }
            let ch = guard.ensure_active(&self.dir, lane, turn)?;
            return ch.slot.read_at(&mut *ch.backend, TURN_FILE, offset, buf);
        }
        self.with_active_ring(file, |ch, local_idx| {
            ch.slot.read_at(&mut *ch.backend, local_idx, offset, buf)
        })
    }

    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
            ch.write_bytes(
                TURN_FILE,
                offset,
                data,
                file.stream_hint(),
                WriteSyncMode::NoSync,
            )?;
            *allocated = (*allocated).max(span_end(offset, data.len())?);
            return Ok(());
        }
        self.with_active_ring(file, |ch, local_idx| {
            ch.write_bytes(
                local_idx,
                offset,
                data,
                file.stream_hint(),
                WriteSyncMode::NoSync,
            )
        })
    }

    fn reads_runs(&self) -> bool {
        cfg!(unix)
    }

    /// One `preadv` (Unix): the kernel scatters the run into the buffers without taking `base_ring`.
    #[cfg(unix)]
    fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
        if let Some(f) = self.base_read_files.get(file) {
            return preadv(f, offset, bufs).map_err(|e| io("a read of a run", e));
        }
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            if matches!(*guard, TurnChannel::Unopened { .. })
                && self.dir.existing_len(&redo_name(lane, turn))?.unwrap_or(0) == 0
            {
                return Ok(0);
            }
            let ch = guard.ensure_active(&self.dir, lane, turn)?;
            return preadv(ch.file(TURN_FILE)?, offset, bufs).map_err(|e| io("a read of a run", e));
        }
        self.with_active_ring(file, |ch, local_idx| {
            preadv(ch.file(local_idx)?, offset, bufs).map_err(|e| io("a read of a run", e))
        })
    }

    fn sync(&self, file: File) -> Result<()> {
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            if matches!(*guard, TurnChannel::Unopened { .. })
                && self.dir.existing_len(&redo_name(lane, turn))?.is_none()
            {
                return Ok(());
            }
            let ch = guard.ensure_active(&self.dir, lane, turn)?;
            return ch.sync_file(TURN_FILE, file.stream_hint());
        }
        self.with_active_ring(file, |ch, local_idx| {
            ch.sync_file(local_idx, file.stream_hint())
        })
    }

    fn preallocate(&self, file: File, min_end: u64) -> Result<()> {
        let File::Redo { lane, turn } = file else {
            return Ok(());
        };
        let mut guard = self.turn_ring(lane, turn)?.lock();
        let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
        if min_end > *allocated {
            let page = u64::try_from(PAGE_SIZE).map_err(|_| LimboError::IntegerOverflow)?;
            let next_alloc = min_end
                .checked_next_power_of_two()
                .unwrap_or(min_end)
                .max(page);
            ch.file_state(TURN_FILE)?.mark_metadata_dirty();
            ch.file(TURN_FILE)?
                .set_len(next_alloc)
                .map_err(|e| io("a preallocate", e))?;
            ch.file_state(TURN_FILE)?.record_preallocate(next_alloc);
            *allocated = (*allocated).max(next_alloc);
        }
        Ok(())
    }

    fn preallocate_materialized(&self, file: File, target_len: u64) -> Result<()> {
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
            let final_len =
                ch.preallocate_materialized(TURN_FILE, target_len, file.stream_hint())?;
            *allocated = (*allocated).max(final_len);
            return Ok(());
        }
        self.with_active_ring(file, |ch, local_idx| {
            let _ = ch.preallocate_materialized(local_idx, target_len, file.stream_hint())?;
            Ok(())
        })
    }

    fn write_sync_in_place(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
            ch.write_bytes(
                TURN_FILE,
                offset,
                data,
                file.stream_hint(),
                WriteSyncMode::InPlace,
            )?;
            *allocated = (*allocated).max(span_end(offset, data.len())?);
            return Ok(());
        }
        self.with_active_ring(file, |ch, local_idx| {
            ch.write_bytes(
                local_idx,
                offset,
                data,
                file.stream_hint(),
                WriteSyncMode::InPlace,
            )
        })
    }

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
            ch.write_bytes(
                TURN_FILE,
                offset,
                data,
                file.stream_hint(),
                WriteSyncMode::WholeFile,
            )?;
            *allocated = (*allocated).max(span_end(offset, data.len())?);
            return Ok(());
        }
        self.with_active_ring(file, |ch, local_idx| {
            ch.write_bytes(
                local_idx,
                offset,
                data,
                file.stream_hint(),
                WriteSyncMode::WholeFile,
            )
        })
    }

    fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
            let wrote = ch.write_vectored_sync(TURN_FILE, offset, slices, file.stream_hint())?;
            let end = offset
                .checked_add(wrote)
                .ok_or(LimboError::IntegerOverflow)?;
            *allocated = (*allocated).max(end);
            return Ok(());
        }
        self.with_active_ring(file, |ch, local_idx| {
            let _ = ch.write_vectored_sync(local_idx, offset, slices, file.stream_hint())?;
            Ok(())
        })
    }

    fn len(&self, file: File) -> Result<u64> {
        #[cfg(unix)]
        if let Some(f) = self.base_read_files.get(file) {
            return Ok(f.metadata().map_err(|e| io("a length", e))?.len());
        }
        #[cfg(not(unix))]
        if file == File::Spill {
            let guard = self.spill_ring.lock();
            return guard.file_len(&self.dir, "spill");
        }
        if let File::Redo { lane, turn } = file {
            return match &*self.turn_ring(lane, turn)?.lock() {
                TurnChannel::Unopened { .. } => {
                    Ok(self.dir.existing_len(&redo_name(lane, turn))?.unwrap_or(0))
                }
                TurnChannel::Active { ch, .. } => Ok(ch
                    .file(TURN_FILE)?
                    .metadata()
                    .map_err(|e| io("a length", e))?
                    .len()),
            };
        }
        self.with_active_ring(file, |ch, local_idx| {
            Ok(ch
                .file(local_idx)?
                .metadata()
                .map_err(|e| io("a length", e))?
                .len())
        })
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        if file == File::Spill {
            let mut guard = self.spill_ring.lock();
            if let LazyFileRing::Prepared { file: f, .. } = &*guard {
                return f.set_len(len).map_err(|e| io("a cut", e));
            }
            if !guard.is_active()
                && len == 0
                && guard.inactive_len(&self.dir, "spill")?.unwrap_or(0) == 0
            {
                return Ok(());
            }
            let ch = guard.ensure_active(&self.dir, "spill")?;
            ch.file_state(0)?.mark_metadata_dirty();
            ch.file(0)?.set_len(len).map_err(|e| io("a cut", e))?;
            ch.file_state(0)?.record_truncate(len);
            return Ok(());
        }
        if let File::Redo { lane, turn } = file {
            let mut guard = self.turn_ring(lane, turn)?.lock();
            if matches!(*guard, TurnChannel::Unopened { .. })
                && len == 0
                && self.dir.existing_len(&redo_name(lane, turn))?.unwrap_or(0) == 0
            {
                return Ok(());
            }
            let (ch, allocated) = guard.ensure_active_with_alloc(&self.dir, lane, turn)?;
            ch.file_state(TURN_FILE)?.mark_metadata_dirty();
            ch.file(TURN_FILE)?
                .set_len(len)
                .map_err(|e| io("a cut", e))?;
            ch.file_state(TURN_FILE)?.record_truncate(len);
            *allocated = len;
            return Ok(());
        }
        self.with_active_ring(file, |ch, local_idx| {
            ch.file_state(local_idx)?.mark_metadata_dirty();
            ch.file(local_idx)?
                .set_len(len)
                .map_err(|e| io("a cut", e))?;
            ch.file_state(local_idx)?.record_truncate(len);
            Ok(())
        })
    }

    fn create_dir(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        self.dir.create_dir(name)
    }

    fn open_subdir(&self, name: &str, lanes: usize) -> Result<Arc<dyn Disk>> {
        validate_namespace_name(name)?;
        check_lanes(lanes)?;
        let subpath = self.dir.dir.join(name);
        if !subpath.is_dir() {
            return Err(io(
                "a directory",
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("subdirectory {name:?} does not exist"),
                ),
            ));
        }
        Ok(Arc::new(Files::open(&subpath, lanes)?))
    }

    fn write_file(&self, name: &str, data: &[u8]) -> Result<()> {
        validate_namespace_name(name)?;
        self.dir.write_file(name, data)
    }

    fn read_file(&self, name: &str) -> Result<Option<Vec<u8>>> {
        validate_namespace_name(name)?;
        self.dir.read_file(name)
    }

    fn sync_file(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        self.dir.sync_file(name)
    }

    fn rename_file(&self, from: &str, to: &str) -> Result<()> {
        validate_namespace_name(from)?;
        validate_namespace_name(to)?;
        self.dir.rename_file(from, to)
    }

    fn remove_file(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        self.dir.remove_file(name)
    }

    fn remove_dir_all(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        self.dir.remove_dir_all(name)
    }

    fn list_entries(&self) -> Result<Vec<String>> {
        self.dir.list_entries()
    }

    fn sync_dir(&self) -> Result<()> {
        self.dir.sync_dir()
    }
}

/// Bytes a simulated power cut keeps or loses together.
#[cfg(test)]
const SECTOR: usize = io_ring::LOGICAL_SECTOR_BYTES;

/// Simulated file inode separating volatile file bytes (`write_file`) from durable file bytes
/// (`sync_file`), orthogonal to directory entry durability (`sync_dir`).
#[derive(Clone)]
struct SimInode {
    pending: Vec<u8>,
    durable: Vec<u8>,
}

#[derive(Clone)]
struct SimNamespaceDir {
    seed: u64,
    disk: Option<Arc<Simulated>>,
}

/// Deterministic fault-injection boundary for `CURRENT` generation publication tests
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum NamespaceFault {
    #[default]
    None,
    /// Fail immediately BEFORE `rename_file` executes (leaves old durable `CURRENT` + synced
    /// `CURRENT.tmp` and new `gen-<N+1>/`).
    FailBeforeRename,
    /// Execute `rename_file` in volatile state, then fail BEFORE `sync_dir` persists the rename.
    FailBeforeDirSync,
    /// Execute `sync_dir` durably, then return a simulated crash right after publication completes.
    FailAfterDirSync,
}

struct SimState {
    ring: SimulatedIoRing,
    slot: RingSlot,
    file_states: Box<[FileSyncState]>,
    extra_barrier_counts: BarrierCounts,
    /// Inode table indexed by monotonic inode ID (`pending` vs `durable` bytes per inode).
    inodes: BTreeMap<u64, SimInode>,
    next_inode: u64,
    /// Volatile directory file entries (`name -> inode_id`, reverted to `durable_entries` on `power_cut`).
    pending_entries: BTreeMap<String, u64>,
    /// Durable directory file entries committed by `sync_dir`.
    durable_entries: BTreeMap<String, u64>,
    /// Volatile child directories (reverted to `durable_dirs` on `power_cut`).
    pending_dirs: BTreeMap<String, SimNamespaceDir>,
    /// Durable child directories committed by `sync_dir`.
    durable_dirs: BTreeMap<String, SimNamespaceDir>,
    /// Deterministic seed sequence for child simulated directories.
    next_subdir_seed: u64,
    /// One-shot deterministic namespace publication fault hook.
    namespace_fault: NamespaceFault,
    /// Operations left before the simulated crash (None: never).
    budget: Option<u64>,
    crashed: bool,
    /// Operations done, crashed or not.
    done: u64,
}

impl SimState {
    fn file_state(&self, idx: u16) -> Result<&FileSyncState> {
        self.file_states
            .get(usize::from(idx))
            .ok_or_else(|| LimboError::InternalError("versioned storage: missing sim state".into()))
    }

    fn gc_unreferenced_inodes(&mut self) {
        let mut live: BTreeSet<u64> = self.pending_entries.values().copied().collect();
        live.extend(self.durable_entries.values().copied());
        self.inodes.retain(|ino, _| live.contains(ino));
    }
}

/// The files in memory, for tests: durable once flushed, crashing on demand, backed by
/// [`SimulatedIoRing`] with registered slabs, NVMe FDP stream telemetry, and lifecycle fault
/// injection.
pub struct Simulated {
    state: Mutex<SimState>,
    caps: BackendCapabilities,
    lanes: usize,
}

impl Simulated {
    /// Empty files for a log of `lanes` lanes; a power cut's losses drawn from `seed`.
    pub fn new(seed: u64, lanes: usize) -> Result<Self> {
        Self::new_with_probe(seed, lanes, ProbeOverride::Auto)
    }

    /// Empty simulated files with an explicit [`ProbeOverride`] (`S6.2.1`).
    pub fn new_with_probe(seed: u64, lanes: usize, probe: ProbeOverride) -> Result<Self> {
        check_lanes(lanes)?;
        let file_count =
            u16::try_from(File::count(lanes)?).map_err(|_| LimboError::IntegerOverflow)?;
        let base_cfg = IoRingConfig::for_host(RING_QUEUE_DEPTH, 1, file_count)?;
        let initial_bank = base_cfg.alignment_bytes.max(PAGE_SIZE);
        let max_bank = io_chunk_bytes(base_cfg.alignment_bytes);
        let max_banks = geometric_bank_slots(initial_bank, max_bank);
        let config =
            IoRingConfig::for_host(RING_QUEUE_DEPTH, max_banks, file_count)?.with_fdp_hints(true);
        let mut ring = SimulatedIoRing::open_with_probe(file_count, config, seed, None, probe)?;
        let bank_idx = ring.register_slab_bank(initial_bank)?;
        let caps = ring.capabilities();
        let mut file_states = Vec::new();
        file_states
            .try_reserve_exact(usize::from(file_count))
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..file_count {
            file_states.push(FileSyncState::new_opened(0));
        }
        Ok(Self {
            state: Mutex::new(SimState {
                ring,
                slot: RingSlot::new(bank_idx, initial_bank, max_bank, config.alignment_bytes),
                file_states: file_states.into_boxed_slice(),
                extra_barrier_counts: BarrierCounts::new(),
                inodes: BTreeMap::new(),
                next_inode: 1,
                pending_entries: BTreeMap::new(),
                durable_entries: BTreeMap::new(),
                pending_dirs: BTreeMap::new(),
                durable_dirs: BTreeMap::new(),
                next_subdir_seed: seed.wrapping_add(1),
                namespace_fault: NamespaceFault::None,
                budget: None,
                crashed: false,
                done: 0,
            }),
            caps,
            lanes,
        })
    }

    /// Arms a one-shot deterministic namespace fault for testing every `CURRENT` publication
    /// crash boundary (`FailBeforeRename`, `FailBeforeDirSync`, `FailAfterDirSync`).
    pub fn inject_namespace_fault(&self, fault: NamespaceFault) {
        self.state.lock().namespace_fault = fault;
    }

    /// Capabilities and typed fallback status reported by the backing [`SimulatedIoRing`].
    #[must_use]
    pub const fn capabilities(&self) -> BackendCapabilities {
        self.caps
    }

    /// Snapshot of `file`'s current durability tracking state (`metadata_dirty`,
    /// `has_prior_unflushed_writes`, `durable_len`).
    pub fn file_sync_state(&self, file: File) -> Result<FileSyncSnapshot> {
        let idx = Self::file_idx(self.lanes, file)?;
        let s = self.state.lock();
        Ok(s.file_state(idx)?.snapshot())
    }

    /// Breakdown of executed durability barriers by [`BarrierKind`] (plus runtime fallbacks).
    pub fn barrier_counts(&self) -> BarrierCounts {
        let s = self.state.lock();
        s.ring
            .barrier_counts()
            .saturating_add(s.extra_barrier_counts)
    }

    /// The operations asked of it so far: a workload's count, to crash it at each.
    pub fn operations(&self) -> u64 {
        self.state.lock().done
    }

    /// Fails every operation after `ops` more, as a process that stopped there would.
    pub fn crash_after(&self, ops: u64) {
        self.state.lock().budget = Some(ops);
    }

    /// Arms a deterministic [`SimulatedIoRing`] lifecycle fault after `ops` operations at `stage`.
    pub fn inject_fault_after(&self, ops: u64, stage: FaultStage) {
        self.state.lock().ring.inject_fault_after(ops, stage);
    }

    /// Disarms any pending [`SimulatedIoRing`] fault trigger.
    pub fn clear_fault(&self) {
        self.state.lock().ring.clear_fault();
    }

    /// Number of writes tagged with NVMe FDP placement hint `hint`.
    pub fn stream_write_count(&self, hint: WriteStreamHint) -> u64 {
        self.state.lock().ring.stream_write_count(hint)
    }

    /// Total durability sync barriers executed by the backing [`SimulatedIoRing`].
    pub fn sync_count(&self) -> u64 {
        self.state.lock().ring.sync_count()
    }

    /// Total partial-sector torn writes injected across power cuts and `WriteBeforeSync` faults.
    pub fn torn_write_count(&self) -> u64 {
        self.state.lock().ring.torn_write_count()
    }

    /// A new process can use the disk again. The OS still holds every unflushed write.
    #[cfg(test)]
    pub(super) fn restart_process(&self) {
        let mut state = self.state.lock();
        state.budget = None;
        state.crashed = false;
        state.ring.restart_process();
    }

    /// The power cut: each file back to what was flushed, plus, of each write since, all, none or
    /// a prefix of its sectors (cuts since are kept or not); operations work again.
    pub fn power_cut(&self) -> Result<()> {
        let children: Vec<Arc<Simulated>> = {
            let mut s = self.state.lock();
            s.ring.power_cut()?;
            s.budget = None;
            s.crashed = false;
            s.namespace_fault = NamespaceFault::None;
            // Re-opening after a power cut starts every file with `metadata_dirty = true` until a
            // fresh full metadata barrier succeeds.
            let state = &mut *s;
            for (i, fs) in state.file_states.iter_mut().enumerate() {
                let idx = u16::try_from(i).map_err(|_| LimboError::IntegerOverflow)?;
                let len = state.ring.file_len(idx)?;
                *fs = FileSyncState::new_opened(len);
            }
            // Revert directory entries to the last durable `sync_dir` barrier, drop unreferenced
            // inodes, and revert each surviving inode's volatile bytes to its last `sync_file`.
            state.pending_entries = state.durable_entries.clone();
            state.pending_dirs = state.durable_dirs.clone();
            state.gc_unreferenced_inodes();
            for inode in state.inodes.values_mut() {
                inode.pending = inode.durable.clone();
            }
            state
                .durable_dirs
                .values()
                .filter_map(|slot| slot.disk.as_ref().map(Arc::clone))
                .collect()
        };
        for child in children {
            child.power_cut()?;
        }
        Ok(())
    }

    fn spend(s: &mut SimState) -> Result<()> {
        s.done = s.done.saturating_add(1);
        if s.crashed {
            return Err(LimboError::InternalError(
                "versioned storage: the simulated disk crashed".into(),
            ));
        }
        if let Some(b) = s.budget.as_mut() {
            if *b == 0 {
                s.crashed = true;
                return Err(LimboError::InternalError(
                    "versioned storage: the simulated disk crashed".into(),
                ));
            }
            *b = b.saturating_sub(1);
        }
        Ok(())
    }

    fn file_idx(lanes: usize, file: File) -> Result<u16> {
        u16::try_from(file.index(lanes)?).map_err(|_| LimboError::IntegerOverflow)
    }

    fn write_sync_with_mode(
        &self,
        file: File,
        offset: u64,
        data: &[u8],
        allow_in_place: bool,
    ) -> Result<()> {
        let mut s = self.state.lock();
        let idx = Self::file_idx(self.lanes, file)?;
        let hint = file.stream_hint();
        if s.budget.is_some() {
            // Preserve the exact write-vs-sync crash boundary when an operation budget is armed.
            Self::spend(&mut s)?;
            let state = &mut *s;
            let end = state
                .file_state(idx)?
                .begin_unflushed_write(offset, data.len())
                .map_err(LimboError::from)?;
            let _ =
                state
                    .slot
                    .write_at_with_barrier(&mut state.ring, idx, offset, data, hint, None)?;
            state.file_state(idx)?.finish_written_range(end);
            Self::spend(&mut s)?;
            let state = &mut *s;
            let (barrier, token) = state.file_state(idx)?.plan_sync();
            let _ = state.slot.write_at_with_barrier(
                &mut state.ring,
                idx,
                offset,
                &[],
                hint,
                Some(barrier),
            )?;
            state.file_state(idx)?.on_barrier_succeeded(barrier, token);
            return Ok(());
        }
        s.done = s.done.saturating_add(2);
        if s.crashed {
            return Err(LimboError::InternalError(
                "versioned storage: the simulated disk crashed".into(),
            ));
        }
        let state = &mut *s;
        let (barrier, token, end) = if allow_in_place {
            state
                .file_state(idx)?
                .plan_write_sync_in_place(offset, data.len())
                .map_err(LimboError::from)?
        } else {
            state
                .file_state(idx)?
                .plan_write_sync(offset, data.len())
                .map_err(LimboError::from)?
        };
        let out = match state.slot.write_at_with_barrier(
            &mut state.ring,
            idx,
            offset,
            data,
            hint,
            Some(barrier),
        ) {
            Ok(out) => out,
            Err(err) => {
                state.file_state(idx)?.record_write_sync_failed(end);
                return Err(err);
            }
        };
        if out.promoted_in_place {
            state.extra_barrier_counts.record_fallback();
        }
        let fs = state.file_state(idx)?;
        fs.finish_written_range(end);
        fs.on_barrier_succeeded(barrier, token);
        Ok(())
    }
}

impl Disk for Simulated {
    fn lanes(&self) -> usize {
        self.lanes
    }

    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        let state = &mut *s;
        state.slot.read_at(&mut state.ring, idx, offset, buf)
    }

    fn reads_runs(&self) -> bool {
        true
    }

    /// One operation, as `preadv` is one.
    fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        let state = &mut *s;
        let mut done = 0usize;
        for buf in bufs.iter_mut() {
            let at = offset
                .checked_add(u64::try_from(done).map_err(|_| LimboError::IntegerOverflow)?)
                .ok_or(LimboError::IntegerOverflow)?;
            let got = state.slot.read_at(&mut state.ring, idx, at, buf)?;
            done = done.checked_add(got).ok_or(LimboError::IntegerOverflow)?;
            if got < buf.len() {
                break;
            }
        }
        Ok(done)
    }

    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        let state = &mut *s;
        let end = state
            .file_state(idx)?
            .begin_unflushed_write(offset, data.len())
            .map_err(LimboError::from)?;
        let _ = state.slot.write_at_with_barrier(
            &mut state.ring,
            idx,
            offset,
            data,
            file.stream_hint(),
            None,
        )?;
        state.file_state(idx)?.finish_written_range(end);
        Ok(())
    }

    fn sync(&self, file: File) -> Result<()> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        let state = &mut *s;
        let (barrier, token) = state.file_state(idx)?.plan_sync();
        let _ = state.slot.write_at_with_barrier(
            &mut state.ring,
            idx,
            0,
            &[],
            file.stream_hint(),
            Some(barrier),
        )?;
        state.file_state(idx)?.on_barrier_succeeded(barrier, token);
        Ok(())
    }

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.write_sync_with_mode(file, offset, data, false)
    }

    fn write_sync_in_place(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.write_sync_with_mode(file, offset, data, true)
    }

    fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
        let mut s = self.state.lock();
        let idx = Self::file_idx(self.lanes, file)?;
        let hint = file.stream_hint();
        if s.budget.is_some() {
            Self::spend(&mut s)?;
            let state = &mut *s;
            let mut at = offset;
            for slice in slices {
                if slice.is_empty() {
                    continue;
                }
                let end = state
                    .file_state(idx)?
                    .begin_unflushed_write(at, slice.len())
                    .map_err(LimboError::from)?;
                let _ = state.slot.write_at_with_barrier(
                    &mut state.ring,
                    idx,
                    at,
                    slice,
                    hint,
                    None,
                )?;
                state.file_state(idx)?.finish_written_range(end);
                at = end;
            }
            Self::spend(&mut s)?;
            let state = &mut *s;
            let (barrier, token) = state.file_state(idx)?.plan_sync();
            let _ = state.slot.write_at_with_barrier(
                &mut state.ring,
                idx,
                at,
                &[],
                hint,
                Some(barrier),
            )?;
            state.file_state(idx)?.on_barrier_succeeded(barrier, token);
            return Ok(());
        }
        s.done = s.done.saturating_add(2);
        if s.crashed {
            return Err(LimboError::InternalError(
                "versioned storage: the simulated disk crashed".into(),
            ));
        }
        let state = &mut *s;
        let mut total = 0usize;
        let mut last_idx = None;
        for (i, slice) in slices.iter().enumerate() {
            if !slice.is_empty() {
                total = total
                    .checked_add(slice.len())
                    .ok_or(LimboError::IntegerOverflow)?;
                last_idx = Some(i);
            }
        }
        let Some(last_idx) = last_idx else {
            let (barrier, token) = state.file_state(idx)?.plan_sync();
            let _ = state.slot.write_at_with_barrier(
                &mut state.ring,
                idx,
                offset,
                &[],
                hint,
                Some(barrier),
            )?;
            state.file_state(idx)?.on_barrier_succeeded(barrier, token);
            return Ok(());
        };
        let (barrier, token, end) = state
            .file_state(idx)?
            .plan_write_sync(offset, total)
            .map_err(LimboError::from)?;
        let mut at = offset;
        for (i, slice) in slices.iter().enumerate() {
            if slice.is_empty() {
                continue;
            }
            let step_barrier = if i == last_idx { Some(barrier) } else { None };
            if let Err(err) = state.slot.write_at_with_barrier(
                &mut state.ring,
                idx,
                at,
                slice,
                hint,
                step_barrier,
            ) {
                state.file_state(idx)?.record_write_sync_failed(end);
                return Err(err);
            }
            let len = u64::try_from(slice.len()).map_err(|_| LimboError::IntegerOverflow)?;
            at = at.checked_add(len).ok_or(LimboError::IntegerOverflow)?;
        }
        let fs = state.file_state(idx)?;
        fs.finish_written_range(end);
        fs.on_barrier_succeeded(barrier, token);
        Ok(())
    }

    fn preallocate(&self, file: File, min_end: u64) -> Result<()> {
        let s = self.state.lock();
        let idx = Self::file_idx(self.lanes, file)?;
        let cur = s.ring.file_len(idx)?;
        if min_end > cur {
            // Preserve exact volatile file length semantics for existing simulator callers while
            // marking metadata dirty so the next sync forces a full metadata barrier.
            s.file_state(idx)?.mark_metadata_dirty();
        }
        Ok(())
    }

    fn preallocate_materialized(&self, file: File, target_len: u64) -> Result<()> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        let align = s.slot.alignment.max(PAGE_SIZE);
        let aligned_target = align_up_u64(target_len, align)?;
        if aligned_target == 0 {
            return Ok(());
        }
        let state = &mut *s;
        let cur_len = state.ring.file_len(idx)?;
        let fs = state.file_state(idx)?;
        if cur_len >= aligned_target
            && fs.materialized_len() >= aligned_target
            && !fs.is_metadata_dirty()
            && !fs.has_prior_unflushed_writes()
            && fs.durable_len() >= aligned_target
        {
            return Ok(());
        }
        if cur_len < aligned_target || fs.materialized_len() < aligned_target {
            state.file_state(idx)?.mark_metadata_dirty();
            if cur_len < aligned_target {
                let chunk_cap = state.slot.max_bank_len.max(align);
                let delta = aligned_target.saturating_sub(cur_len);
                let buf_len = usize::try_from(delta)
                    .unwrap_or(chunk_cap)
                    .min(chunk_cap)
                    .max(1);
                let mut zeros = Vec::new();
                zeros
                    .try_reserve_exact(buf_len)
                    .map_err(|_| LimboError::OutOfMemory)?;
                zeros.resize(buf_len, 0u8);
                let mut at = cur_len;
                while at < aligned_target {
                    let left = aligned_target.saturating_sub(at);
                    let step = usize::try_from(left).unwrap_or(buf_len).min(buf_len);
                    let slice = zeros.get(..step).ok_or(LimboError::IntegerOverflow)?;
                    let _ = state.slot.write_at_with_barrier(
                        &mut state.ring,
                        idx,
                        at,
                        slice,
                        file.stream_hint(),
                        None,
                    )?;
                    let step_u64 = u64::try_from(step).map_err(|_| LimboError::IntegerOverflow)?;
                    at = at
                        .checked_add(step_u64)
                        .ok_or(LimboError::IntegerOverflow)?;
                }
            }
            state
                .file_state(idx)?
                .record_materialized_range(aligned_target);
        }
        let final_len = cur_len.max(aligned_target);
        let token = state.file_state(idx)?.plan_full_metadata_barrier(final_len);
        if let Err(err) = state.slot.write_at_with_barrier(
            &mut state.ring,
            idx,
            0,
            &[],
            file.stream_hint(),
            Some(BarrierKind::FullMetadata),
        ) {
            state.file_state(idx)?.record_write_sync_failed(final_len);
            return Err(err);
        }
        state
            .file_state(idx)?
            .on_barrier_succeeded(BarrierKind::FullMetadata, token);
        Ok(())
    }

    fn len(&self, file: File) -> Result<u64> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        s.ring.file_len(idx)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let idx = Self::file_idx(self.lanes, file)?;
        s.file_state(idx)?.mark_metadata_dirty();
        s.ring.truncate_file(idx, len)?;
        s.file_state(idx)?.record_truncate(len);
        Ok(())
    }

    fn create_dir(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.pending_entries.contains_key(name) {
            return Err(io(
                "a directory",
                std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("file {name:?} exists at directory path"),
                ),
            ));
        }
        if !s.pending_dirs.contains_key(name) {
            let seed = s.next_subdir_seed;
            s.next_subdir_seed = seed.wrapping_add(1);
            s.pending_dirs
                .insert(name.to_owned(), SimNamespaceDir { seed, disk: None });
        }
        Ok(())
    }

    fn open_subdir(&self, name: &str, lanes: usize) -> Result<Arc<dyn Disk>> {
        validate_namespace_name(name)?;
        check_lanes(lanes)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let Some(slot) = s.pending_dirs.get_mut(name) else {
            return Err(io(
                "a directory",
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("subdirectory {name:?} does not exist"),
                ),
            ));
        };
        if let Some(existing) = &slot.disk {
            return Ok(Arc::clone(existing) as Arc<dyn Disk>);
        }
        let child = Arc::new(Simulated::new(slot.seed, lanes)?);
        let seed = slot.seed;
        slot.disk = Some(Arc::clone(&child));
        if let Some(durable_slot) = s.durable_dirs.get_mut(name) {
            if durable_slot.disk.is_none() && durable_slot.seed == seed {
                durable_slot.disk = Some(Arc::clone(&child));
            }
        }
        Ok(child)
    }

    fn write_file(&self, name: &str, data: &[u8]) -> Result<()> {
        validate_namespace_name(name)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.pending_dirs.contains_key(name) {
            return Err(io(
                "a write",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("directory {name:?} exists at file path"),
                ),
            ));
        }
        if let Some(&ino) = s.pending_entries.get(name) {
            if let Some(inode) = s.inodes.get_mut(&ino) {
                inode.pending = data.to_vec();
                return Ok(());
            }
        }
        let ino = s.next_inode;
        s.next_inode = ino.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        s.inodes.insert(
            ino,
            SimInode {
                pending: data.to_vec(),
                durable: Vec::new(),
            },
        );
        s.pending_entries.insert(name.to_owned(), ino);
        Ok(())
    }

    fn read_file(&self, name: &str) -> Result<Option<Vec<u8>>> {
        validate_namespace_name(name)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.pending_dirs.contains_key(name) {
            return Err(io(
                "a read",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("directory {name:?} exists at file path"),
                ),
            ));
        }
        Ok(s.pending_entries
            .get(name)
            .and_then(|ino| s.inodes.get(ino))
            .map(|f| f.pending.clone()))
    }

    fn sync_file(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.pending_dirs.contains_key(name) {
            return Err(io(
                "an fsync",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("directory {name:?} exists at file path"),
                ),
            ));
        }
        let Some(&ino) = s.pending_entries.get(name) else {
            return Err(io(
                "an fsync",
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("file {name:?} does not exist"),
                ),
            ));
        };
        let Some(inode) = s.inodes.get_mut(&ino) else {
            return Err(LimboError::InternalError(
                "versioned storage: missing simulated inode".into(),
            ));
        };
        inode.durable = inode.pending.clone();
        Ok(())
    }

    fn rename_file(&self, from: &str, to: &str) -> Result<()> {
        validate_namespace_name(from)?;
        validate_namespace_name(to)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.namespace_fault == NamespaceFault::FailBeforeRename {
            s.namespace_fault = NamespaceFault::None;
            s.crashed = true;
            return Err(LimboError::InternalError(
                "versioned storage: simulated crash before rename".into(),
            ));
        }
        if s.pending_dirs.contains_key(to) {
            return Err(io(
                "a rename",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("destination {to:?} is a directory"),
                ),
            ));
        }
        if s.pending_dirs.contains_key(from) {
            return Err(io(
                "a rename",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("source {from:?} is a directory"),
                ),
            ));
        }
        let Some(ino) = s.pending_entries.remove(from) else {
            return Err(io(
                "a rename",
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("source file {from:?} does not exist"),
                ),
            ));
        };
        if let Some(replaced) = s.pending_entries.insert(to.to_owned(), ino) {
            if replaced != ino && !s.durable_entries.values().any(|&id| id == replaced) {
                s.inodes.remove(&replaced);
            }
        }
        Ok(())
    }

    fn remove_file(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.pending_dirs.contains_key(name) {
            return Err(io(
                "a remove",
                std::io::Error::new(
                    std::io::ErrorKind::IsADirectory,
                    format!("path {name:?} is a directory"),
                ),
            ));
        }
        if let Some(removed) = s.pending_entries.remove(name) {
            if !s.durable_entries.values().any(|&id| id == removed) {
                s.inodes.remove(&removed);
            }
        }
        Ok(())
    }

    fn remove_dir_all(&self, name: &str) -> Result<()> {
        validate_namespace_name(name)?;
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.pending_entries.contains_key(name) {
            return Err(io(
                "a remove",
                std::io::Error::new(
                    std::io::ErrorKind::NotADirectory,
                    format!("path {name:?} is not a directory"),
                ),
            ));
        }
        s.pending_dirs.remove(name);
        Ok(())
    }

    fn list_entries(&self) -> Result<Vec<String>> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        let mut names: Vec<String> = s
            .pending_entries
            .keys()
            .chain(s.pending_dirs.keys())
            .cloned()
            .collect();
        names.sort();
        Ok(names)
    }

    fn sync_dir(&self) -> Result<()> {
        let mut s = self.state.lock();
        Self::spend(&mut s)?;
        if s.namespace_fault == NamespaceFault::FailBeforeDirSync {
            s.namespace_fault = NamespaceFault::None;
            s.crashed = true;
            return Err(LimboError::InternalError(
                "versioned storage: simulated crash before sync_dir".into(),
            ));
        }
        s.durable_entries = s.pending_entries.clone();
        s.durable_dirs = s.pending_dirs.clone();
        s.gc_unreferenced_inodes();
        if s.namespace_fault == NamespaceFault::FailAfterDirSync {
            s.namespace_fault = NamespaceFault::None;
            s.crashed = true;
            return Err(LimboError::InternalError(
                "versioned storage: simulated crash after sync_dir".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Do: write two files, flush one, cut the power. Expect: the flushed file as written; the
    /// other back to what was flushed before (nothing), or a prefix of its sectors.
    #[test]
    fn a_power_cut_keeps_what_was_flushed() {
        for seed in 0..20 {
            let d = Simulated::new(seed, 1).unwrap();
            let redo = File::Redo { lane: 0, turn: 0 };
            d.write_at(File::Data, 0, &[1; 1024]).unwrap();
            d.sync(File::Data).unwrap();
            d.write_at(redo, 0, &[2; 2048]).unwrap();
            d.power_cut().unwrap();
            let mut buf = vec![0; 4096];
            assert_eq!(d.read_at(File::Data, 0, &mut buf).unwrap(), 1024);
            assert!(buf[..1024].iter().all(|&b| b == 1));
            let n = d.read_at(redo, 0, &mut buf).unwrap();
            assert!(n.is_multiple_of(SECTOR) && n <= 2048, "{n} bytes kept");
            assert!(buf[..n].iter().all(|&b| b == 2));
        }
    }

    /// Do: a budget of three operations. Expect: the fourth fails, and every one after, until the
    /// power cut.
    #[test]
    fn a_crash_stops_every_operation_until_the_power_cut() {
        let d = Simulated::new(1, 1).unwrap();
        d.crash_after(3);
        for _ in 0..3 {
            d.write_at(File::Data, 0, b"x").unwrap();
        }
        assert!(d.sync(File::Data).is_err());
        assert!(d.len(File::Data).is_err());
        d.power_cut().unwrap();
        assert!(d.len(File::Data).is_ok());
    }

    /// Do: write, read, cut and flush a real file. Expect: what was written, then what was kept.
    #[test]
    fn files_in_a_directory_read_back_what_was_written() {
        let dir = tempfile::tempdir().unwrap();
        let d = Files::open(dir.path(), 2).unwrap();
        d.write_at(File::Journal, 10, b"hello").unwrap();
        d.sync(File::Journal).unwrap();
        let mut buf = [0u8; 15];
        assert_eq!(d.read_at(File::Journal, 0, &mut buf).unwrap(), 15);
        assert_eq!(&buf[10..], b"hello");
        d.truncate(File::Journal, 12).unwrap();
        assert_eq!(d.len(File::Journal).unwrap(), 12);

        // Multi-slice vectored write_vectored_sync (including payloads exceeding `max_bank_len`).
        let big_a = vec![0xA5u8; 2 * 1024 * 1024 + 13];
        let big_b = vec![0x5Au8; 1024 * 1024 + 7];
        let tail = b"seal-tail";
        let redo = File::Redo { lane: 0, turn: 0 };
        d.write_vectored_sync(redo, 0, &[&big_a, &[], &big_b, tail])
            .unwrap();
        let total = big_a.len() + big_b.len() + tail.len();
        assert_eq!(d.len(redo).unwrap(), u64::try_from(total).unwrap());
        let mut back = vec![0u8; total];
        assert_eq!(d.read_at(redo, 0, &mut back).unwrap(), total);
        assert_eq!(&back[..big_a.len()], &big_a[..]);
        assert_eq!(&back[big_a.len()..big_a.len() + big_b.len()], &big_b[..]);
        assert_eq!(&back[big_a.len() + big_b.len()..], tail);
    }

    /// Do: write to lane 3 of a directory opened with four lanes, reopen it asking for one; ask a
    /// simulator for a lane past its own, and either for none. Expect: the reopened files hold four
    /// lanes and lane 3's bytes (a lane's records are never left unread); the lane past refused; no
    /// lanes refused.
    #[test]
    fn a_directory_reopens_with_every_lane_it_holds() {
        let dir = tempfile::tempdir().unwrap();
        let lane3 = File::Redo { lane: 3, turn: 1 };
        Files::open(dir.path(), 4)
            .unwrap()
            .write_sync(lane3, 0, b"rec")
            .unwrap();
        let d = Files::open(dir.path(), 1).unwrap();
        assert_eq!(d.lanes(), 4);
        let mut buf = [0u8; 3];
        assert_eq!(d.read_at(lane3, 0, &mut buf).unwrap(), 3);
        assert_eq!(&buf, b"rec");
        let s = Simulated::new(1, 2).unwrap();
        assert!(s
            .write_at(File::Redo { lane: 2, turn: 0 }, 0, b"x")
            .is_err());
        assert!(Simulated::new(1, 0).is_err() && Files::open(dir.path(), 0).is_err());
    }

    /// Do: hold `Files::base_ring` lock (simulating an in-flight checkpoint `Journal`/`Data`
    /// sync) while 4 concurrent worker threads read `File::Data` (and on Unix `read_run`, `len`,
    /// and `File::Spill`). Expect: every concurrent read completes without blocking on `base_ring`.
    #[test]
    fn files_data_reads_never_block_on_base_ring_lock() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let files = Arc::new(Files::open(dir.path(), 1).unwrap());
        let page0 = vec![0x42u8; PAGE_SIZE];
        let page1 = vec![0x24u8; PAGE_SIZE];
        let spill_page = vec![0x99u8; PAGE_SIZE];
        files.write_at(File::Data, 0, &page0).unwrap();
        files
            .write_sync(File::Data, PAGE_SIZE as u64, &page1)
            .unwrap();
        files.write_sync(File::Spill, 0, &spill_page).unwrap();

        let held = files.base_ring.lock();
        let (tx, rx) = mpsc::channel();
        let mut readers = Vec::new();
        for tid in 0..4usize {
            let f_read = Arc::clone(&files);
            let tx_t = tx.clone();
            readers.push(std::thread::spawn(move || {
                let mut buf = vec![0u8; PAGE_SIZE];
                let off = if tid % 2 == 0 { 0 } else { PAGE_SIZE as u64 };
                let res = f_read
                    .read_at(File::Data, off, &mut buf)
                    .map(|n| (tid, n, buf));
                #[cfg(unix)]
                let res = res.and_then(|v| {
                    let len = f_read.len(File::Data)?;
                    if len != (PAGE_SIZE as u64) * 2 {
                        return Err(LimboError::InternalError(format!("unexpected len {len}")));
                    }
                    let mut a = vec![0u8; PAGE_SIZE];
                    let mut b = vec![0u8; PAGE_SIZE];
                    let mut slices = [&mut a[..], &mut b[..]];
                    let got = f_read.read_run(File::Data, 0, &mut slices)?;
                    if got != PAGE_SIZE * 2 || a[0] != 0x42 || b[0] != 0x24 {
                        return Err(LimboError::InternalError(format!("bad read_run {got}")));
                    }
                    let mut sp = vec![0u8; PAGE_SIZE];
                    let sg = f_read.read_at(File::Spill, 0, &mut sp)?;
                    if sg != PAGE_SIZE || sp[0] != 0x99 {
                        return Err(LimboError::InternalError(format!("bad spill read {sg}")));
                    }
                    Ok(v)
                });
                let _ = tx_t.send(res);
            }));
        }
        drop(tx);

        let mut results = Vec::new();
        for _ in 0..4 {
            match rx.recv_timeout(Duration::from_secs(2)) {
                Ok(r) => results.push(r),
                Err(e) => {
                    drop(held);
                    for r in readers {
                        let _ = r.join();
                    }
                    panic!("File::Data read must not serialize on Files::base_ring mutex: {e}");
                }
            }
        }
        drop(held);
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(results.len(), 4);
        for r in results {
            let (tid, n, buf) = r.unwrap();
            assert_eq!(n, PAGE_SIZE);
            if tid % 2 == 0 {
                assert_eq!(buf, page0);
            } else {
                assert_eq!(buf, page1);
            }
        }
    }

    /// R2 Findings #9 & #11: `Files` and `Simulated` enforce identical file-only semantics on
    /// `rename_file` and `sync_file` (rejecting directories with `IsADirectory`), validate
    /// namespace names consistently, and `Files::sync_dir` succeeds without swallowing errors.
    #[test]
    fn files_and_simulated_namespace_directory_parity_and_sync_dir() {
        let dir = tempfile::tempdir().unwrap();
        let os = Files::open(dir.path(), 2).unwrap();
        let sim = Simulated::new(13, 2).unwrap();

        for disk in [&os as &dyn Disk, &sim as &dyn Disk] {
            disk.create_dir("staging").unwrap();
            disk.create_dir("existing_dir").unwrap();
            disk.write_file("regular", b"payload").unwrap();

            assert!(
                disk.rename_file("staging", "published").is_err(),
                "rename_file must reject directory source"
            );
            assert!(
                disk.rename_file("regular", "existing_dir").is_err(),
                "rename_file must reject directory destination"
            );
            assert!(
                disk.sync_file("staging").is_err(),
                "sync_file must reject directory target"
            );
            assert!(
                disk.open_subdir("staging", 0).is_err(),
                "open_subdir must reject zero lanes"
            );
            for bad in ["", ".", "..", "a/b", "a\\b", "nul\0byte"] {
                assert!(disk.create_dir(bad).is_err());
                assert!(disk.write_file(bad, b"x").is_err());
                assert!(disk.read_file(bad).is_err());
                assert!(disk.sync_file(bad).is_err());
                assert!(disk.rename_file(bad, "ok").is_err());
                assert!(disk.rename_file("regular", bad).is_err());
                assert!(disk.remove_file(bad).is_err());
                assert!(disk.remove_dir_all(bad).is_err());
            }

            disk.sync_file("regular").unwrap();
            disk.rename_file("regular", "renamed").unwrap();
            disk.sync_dir().unwrap();
            assert_eq!(
                disk.read_file("renamed").unwrap(),
                Some(b"payload".to_vec())
            );
            assert_eq!(disk.read_file("regular").unwrap(), None);
        }
    }
}
