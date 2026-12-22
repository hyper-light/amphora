//! Cross-platform registered-buffer [`IoRingBackend`] and NVMe FDP seam (`Item 6.2`,
//! `docs/CONCURRENCY_DESIGN_PT2.md` §6.2; `CLAUDE.md §12`).
//!
//! Core state, [`SlabBankRegistry`], [`PosixRingBackend`], [`SimulatedIoRing`], and lock-free SPSC
//! submission/completion rings are 100% safe Rust with zero hot-path heap allocations and zero
//! hot-path locks. Platform syscalls that require `unsafe` sit strictly behind `#[cfg(...)]`
//! submodules (`linux_uring`, `macos_kqueue`, `windows_ioring`, `coarse_clock`) with audited
//! `// SAFETY:` comments.

use super::memory;
use super::resolver::EventBell;
use crate::error::{CompletionError, LimboError};
use crate::storage::machine_profile::MachineProfile;
use crate::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, AtomicU8, Ordering};
use crate::sync::{Arc, Mutex, OnceLock};
use crate::Result;
use std::collections::VecDeque;
use std::ops::Range;
use std::path::Path;

/// Standard NVMe/SATA/SCSI logical sector size in bytes (also matches `disk.rs` and
/// `buffer_pool.rs` logical block alignment for torn-write simulation).
pub const LOGICAL_SECTOR_BYTES: usize = 512;

/// Number of NVMe FDP stream hint classes represented by [`WriteStreamHint`].
const WRITE_STREAM_HINT_COUNT: usize = 3;

/// Placement hint mapping logical Amphora write streams to distinct NVMe FDP reclaim units
/// (NVMe 2.0 TP4146 Flexible Data Placement; Linux 6.16+ `io_uring` `write_stream`).
/// Ignored harmlessly on devices and OSes without FDP support.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WriteStreamHint {
    /// Short-lived sequential redo/VirtualLog appends; truncated together on checkpoint.
    VirtualLogAppend = 0,
    /// Ephemeral dirty buffer-pool spills; never read during crash recovery.
    BufferSpill = 1,
    /// Long-lived cold checkpoint image pages.
    CheckpointImage = 2,
}

impl WriteStreamHint {
    /// Non-zero stream identifier passed to Linux 6.16+ `io_uring` `write_stream`
    /// (`0` disables stream placement in the Linux ABI, so variants map to `1..=3`).
    #[must_use]
    pub const fn as_fdp_stream_id(self) -> u8 {
        match self {
            Self::VirtualLogAppend => 1,
            Self::BufferSpill => 2,
            Self::CheckpointImage => 3,
        }
    }

    /// Dense array index `0..3` corresponding to the discriminant.
    #[must_use]
    pub const fn index(self) -> usize {
        match self {
            Self::VirtualLogAppend => 0,
            Self::BufferSpill => 1,
            Self::CheckpointImage => 2,
        }
    }

    #[cfg(target_os = "macos")]
    const fn from_bits(bits: u8) -> Self {
        match bits {
            1 => Self::BufferSpill,
            2 => Self::CheckpointImage,
            _ => Self::VirtualLogAppend,
        }
    }
}

/// Durability barrier strength requested when `sync == true` on a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SyncMode {
    /// Power-loss durability barrier: `F_FULLFSYNC` on macOS, `fdatasync` / `IORING_FSYNC_DATASYNC`
    /// on Linux, `FlushFileBuffers` / `FILE_FLUSH_DEFAULT` on Windows.
    FullDurability,
    /// Ordered flush barrier (`F_BARRIERFSYNC` on macOS, `fdatasync` / `IORING_FSYNC_DATASYNC` on
    /// Linux, `FlushFileBuffers` / `FILE_FLUSH_DEFAULT` on Windows).
    Barrier,
}

/// Explicit per-operation durability barrier strength selected by [`FileSyncState`].
///
/// Centralizing selection in one enum guarantees no backend can accidentally use range-only
/// `RWF_DSYNC` or `FILE_FLUSH_MIN_METADATA` when file metadata or prior unflushed writes require
/// a stronger barrier (`CLAUDE.md §12`, `no-implicit-states`, `never-trade-functionality`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BarrierKind {
    /// Whole-file metadata + data durability barrier (`F_FULLFSYNC` on macOS, `fsync` on Linux,
    /// `FILE_FLUSH_DEFAULT` / `FlushFileBuffers` on Windows). Required whenever
    /// `metadata_dirty == true` (after open/create, `set_len`, `preallocate`, `truncate`, or any
    /// write extending past known durable length).
    FullMetadata,
    /// Whole-file data + retrieval-metadata barrier (`F_FULLFSYNC` on macOS, `fdatasync` /
    /// `IORING_FSYNC_DATASYNC` on Linux, `FILE_FLUSH_MIN_METADATA` with fallback to
    /// `FILE_FLUSH_DEFAULT` on Windows). Required when `metadata_dirty == false` and either
    /// `has_prior_unflushed_writes == true` or the write payload is empty.
    WholeFileData,
    /// Single-operation in-place overwrite barrier (`F_FULLFSYNC` on macOS — never downgraded —
    /// `pwritev2(..., RWF_DSYNC)` / `io_uring` `Write(RWF_DSYNC)` on Linux, `IORING_OP_FLUSH`
    /// `FILE_FLUSH_MIN_METADATA` with fallback to `FILE_FLUSH_DEFAULT` on Windows).
    ///
    /// Eligible ONLY via `write_sync_in_place` when `!metadata_dirty && !has_prior_unflushed_writes
    /// && len > 0`, `offset + len <= durable_len`, and `offset + len <= materialized_len`.
    InPlaceDataSync,
}

/// Counts of durability barriers actually executed per [`BarrierKind`], plus runtime fallbacks
/// where a planned barrier had to be promoted or downgraded to a stronger whole-file barrier
/// (`RWF_DSYNC` unsupported on Linux, `FILE_FLUSH_MIN_METADATA` unsupported on Windows, or
/// multi-chunk transfer promotion).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BarrierCounts {
    pub full_metadata: u64,
    pub whole_file_data: u64,
    pub in_place_data_sync: u64,
    pub fallbacks: u64,
}

impl BarrierCounts {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            full_metadata: 0,
            whole_file_data: 0,
            in_place_data_sync: 0,
            fallbacks: 0,
        }
    }

    #[must_use]
    pub const fn total(self) -> u64 {
        self.full_metadata
            .saturating_add(self.whole_file_data)
            .saturating_add(self.in_place_data_sync)
    }

    pub fn record(&mut self, kind: BarrierKind) {
        match kind {
            BarrierKind::FullMetadata => {
                self.full_metadata = self.full_metadata.saturating_add(1);
            }
            BarrierKind::WholeFileData => {
                self.whole_file_data = self.whole_file_data.saturating_add(1);
            }
            BarrierKind::InPlaceDataSync => {
                self.in_place_data_sync = self.in_place_data_sync.saturating_add(1);
            }
        }
    }

    pub fn record_fallback(&mut self) {
        self.fallbacks = self.fallbacks.saturating_add(1);
    }

    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            full_metadata: self.full_metadata.saturating_add(other.full_metadata),
            whole_file_data: self.whole_file_data.saturating_add(other.whole_file_data),
            in_place_data_sync: self
                .in_place_data_sync
                .saturating_add(other.in_place_data_sync),
            fallbacks: self.fallbacks.saturating_add(other.fallbacks),
        }
    }
}

/// Point-in-time read-only view of a file's [`FileSyncState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileSyncSnapshot {
    pub metadata_dirty: bool,
    pub has_prior_unflushed_writes: bool,
    pub durable_len: u64,
    pub materialized_len: u64,
}

/// Epoch-stamped token captured before issuing a barrier so a concurrent metadata or write
/// mutation can never be cleared prematurely when an older barrier finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BarrierToken {
    meta_epoch: u64,
    write_epoch: u64,
    target_len: u64,
    target_materialized_len: u64,
    unflushed_end: u64,
}

/// Per-file durability state: metadata dirtiness, prior unflushed `write_at` writes, durable
/// file length and physically materialized length (`no-implicit-states`).
///
/// Linux `pwritev2(2)` `RWF_DSYNC` guarantees durability ONLY for the range written by that
/// single syscall, and Windows `FILE_FLUSH_MIN_METADATA` requires Valid Data Length (VDL) to be
/// physically materialized and flushed beforehand. Tracking `metadata_dirty`,
/// `has_prior_unflushed_writes`, `durable_len`, and `materialized_len` with epoch guards ensures
/// `InPlaceDataSync` and `FILE_FLUSH_MIN_METADATA` are selected strictly when safe.
///
/// Every transition runs under one lock over the whole state, so the check a transition makes
/// and the stores it guards never interleave with another: a barrier that finishes can never
/// clear a write begun after it was planned, even one ending at the same offset. The state is
/// off the read path, and its writers already take their channel's lock, so this one is
/// uncontended.
pub struct FileSyncState {
    inner: Mutex<FileSyncInner>,
}

struct FileSyncInner {
    metadata_dirty: bool,
    has_prior_unflushed_writes: bool,
    durable_len: u64,
    materialized_len: u64,
    pending_len: u64,
    pending_materialized_len: u64,
    high_water_data_len: u64,
    /// The furthest end of any `write_at` begun, or write+sync that failed, since the last
    /// barrier that covered every write: raised before the I/O is issued, so a write still in
    /// flight or one that failed part-way (neither raises `pending_len`) still holds Windows' VDL
    /// guard.
    max_unflushed_write_end: u64,
    /// Bumped by every metadata change; compared only for equality, so it wraps.
    meta_epoch: u64,
    /// Bumped by every write begun or failed; compared only for equality, so it wraps.
    write_epoch: u64,
}

impl FileSyncInner {
    fn dirty_metadata(&mut self) {
        self.meta_epoch = self.meta_epoch.wrapping_add(1);
        self.metadata_dirty = true;
    }

    /// Records a write through `end` that no barrier has covered yet.
    fn unflushed_write(&mut self, end: u64) {
        self.max_unflushed_write_end = self.max_unflushed_write_end.max(end);
        self.write_epoch = self.write_epoch.wrapping_add(1);
        self.has_prior_unflushed_writes = true;
        if end > self.durable_len {
            self.dirty_metadata();
        }
    }

    fn token(&self, target_len: u64) -> BarrierToken {
        BarrierToken {
            meta_epoch: self.meta_epoch,
            write_epoch: self.write_epoch,
            target_len,
            target_materialized_len: self.pending_materialized_len.min(target_len),
            unflushed_end: self.max_unflushed_write_end,
        }
    }
}

impl FileSyncState {
    /// Initializes state for a newly opened or created file of observed OS length `initial_len`.
    /// `metadata_dirty` starts `true` and both `durable_len` and `materialized_len` start `0`,
    /// so reopened or sparse files never admit `InPlaceDataSync` (or Windows
    /// `FILE_FLUSH_MIN_METADATA`) until `preallocate_materialized` physically materializes them
    /// and completes a `FullMetadata` barrier.
    #[must_use]
    pub fn new_opened(initial_len: u64) -> Self {
        Self {
            inner: Mutex::new(FileSyncInner {
                metadata_dirty: true,
                has_prior_unflushed_writes: false,
                durable_len: 0,
                materialized_len: 0,
                pending_len: initial_len,
                pending_materialized_len: 0,
                high_water_data_len: initial_len,
                max_unflushed_write_end: 0,
                meta_epoch: 1,
                write_epoch: 0,
            }),
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> FileSyncSnapshot {
        let s = self.inner.lock();
        FileSyncSnapshot {
            metadata_dirty: s.metadata_dirty,
            has_prior_unflushed_writes: s.has_prior_unflushed_writes,
            durable_len: s.durable_len,
            materialized_len: s.materialized_len,
        }
    }

    #[must_use]
    pub fn is_metadata_dirty(&self) -> bool {
        self.inner.lock().metadata_dirty
    }

    #[must_use]
    pub fn has_prior_unflushed_writes(&self) -> bool {
        self.inner.lock().has_prior_unflushed_writes
    }

    #[must_use]
    pub fn durable_len(&self) -> u64 {
        self.inner.lock().durable_len
    }

    #[must_use]
    pub fn materialized_len(&self) -> u64 {
        self.inner.lock().materialized_len
    }

    #[must_use]
    pub fn high_water_data_len(&self) -> u64 {
        self.inner.lock().high_water_data_len
    }

    /// Marks file metadata dirty before a metadata-changing syscall (`set_len`, `fallocate`).
    pub fn mark_metadata_dirty(&self) {
        self.inner.lock().dirty_metadata();
    }

    /// Records a sparse `preallocate` / `set_len` extension to `new_len`: metadata is dirty and
    /// `pending_len` rises, while `durable_len`, `materialized_len`, `pending_materialized_len`,
    /// and `high_water_data_len` remain unchanged.
    pub fn record_preallocate(&self, new_len: u64) {
        let mut s = self.inner.lock();
        s.dirty_metadata();
        s.pending_len = s.pending_len.max(new_len);
    }

    /// Records physical zero-materialization through `new_len` before the mandatory full metadata
    /// barrier (`materialized_len` advances only after that barrier succeeds).
    pub fn record_materialized_range(&self, new_len: u64) {
        let mut s = self.inner.lock();
        s.dirty_metadata();
        s.pending_len = s.pending_len.max(new_len);
        s.pending_materialized_len = s.pending_materialized_len.max(new_len);
        s.high_water_data_len = s.high_water_data_len.max(new_len);
    }

    /// Records a `truncate(new_len)` mutation: marks metadata dirty, updates `pending_len`, and
    /// clamps `durable_len`, `materialized_len`, `pending_materialized_len`,
    /// `high_water_data_len` and the unflushed write end to `<= new_len`.
    pub fn record_truncate(&self, new_len: u64) {
        let mut s = self.inner.lock();
        s.dirty_metadata();
        s.pending_len = new_len;
        s.durable_len = s.durable_len.min(new_len);
        s.materialized_len = s.materialized_len.min(new_len);
        s.pending_materialized_len = s.pending_materialized_len.min(new_len);
        s.high_water_data_len = s.high_water_data_len.min(new_len);
        s.max_unflushed_write_end = s.max_unflushed_write_end.min(new_len);
    }

    /// Marks a non-sync write (`write_at`) before issuing I/O. Returns checked `offset + len`.
    pub fn begin_unflushed_write(
        &self,
        offset: u64,
        len: usize,
    ) -> std::result::Result<u64, IoRingError> {
        let end = checked_end(offset, len)?;
        if len > 0 {
            self.inner.lock().unflushed_write(end);
        }
        Ok(end)
    }

    /// Advances volatile and data high-water marks after a write through `end` succeeds.
    pub fn finish_written_range(&self, end: u64) {
        let mut s = self.inner.lock();
        s.pending_len = s.pending_len.max(end);
        s.high_water_data_len = s.high_water_data_len.max(end);
    }

    /// Records a failed write+sync through `end`: its bytes may have reached the file unflushed,
    /// so the next sync cannot use range-only `InPlaceDataSync` and must execute a whole-file
    /// barrier, a full metadata one when `end` is past the durable length, and on Windows one
    /// while `end` is past the materialized length.
    pub fn record_write_sync_failed(&self, end: u64) {
        self.inner.lock().unflushed_write(end);
    }

    /// Selects the barrier required for a standalone `sync(file)` call on the host platform.
    #[must_use]
    pub fn plan_sync(&self) -> (BarrierKind, BarrierToken) {
        self.plan_sync_for_platform(cfg!(target_os = "windows"))
    }

    /// Selects the barrier required for a standalone `sync(file)` call with an explicit Windows
    /// NTFS Valid Data Length (VDL) materialization guard.
    #[must_use]
    pub fn plan_sync_for_platform(
        &self,
        enforce_vdl_materialization: bool,
    ) -> (BarrierKind, BarrierToken) {
        let s = self.inner.lock();
        let target_len = s.pending_len;
        let kind = if s.metadata_dirty
            || (enforce_vdl_materialization
                && (target_len > s.materialized_len
                    || s.max_unflushed_write_end > s.materialized_len))
        {
            BarrierKind::FullMetadata
        } else {
            BarrierKind::WholeFileData
        };
        (kind, s.token(target_len))
    }

    /// Captures a token for an explicit `FullMetadata` barrier covering at least `target_len`.
    #[must_use]
    pub fn plan_full_metadata_barrier(&self, target_len: u64) -> BarrierToken {
        let s = self.inner.lock();
        s.token(s.pending_len.max(target_len))
    }

    /// Classifies a standard `Disk::write_sync` / `Disk::write_vectored_sync` call.
    ///
    /// Always selects a whole-file barrier (`FullMetadata` or `WholeFileData`), NEVER
    /// `InPlaceDataSync`. On Windows, any write past `materialized_len` forces `FullMetadata` so
    /// `FILE_FLUSH_MIN_METADATA` is never issued past NTFS Valid Data Length.
    pub fn plan_write_sync(
        &self,
        offset: u64,
        len: usize,
    ) -> std::result::Result<(BarrierKind, BarrierToken, u64), IoRingError> {
        self.plan_write_sync_for_platform(offset, len, false, cfg!(target_os = "windows"))
    }

    /// Classifies an opt-in `Disk::write_sync_in_place` call.
    ///
    /// Selects `InPlaceDataSync` ONLY when `!metadata_dirty && !has_prior_unflushed_writes &&
    /// len > 0`, `offset + len <= durable_len`, and `offset + len <= materialized_len`.
    pub fn plan_write_sync_in_place(
        &self,
        offset: u64,
        len: usize,
    ) -> std::result::Result<(BarrierKind, BarrierToken, u64), IoRingError> {
        self.plan_write_sync_for_platform(offset, len, true, cfg!(target_os = "windows"))
    }

    /// Shared barrier planner for `write_sync` (`allow_in_place = false`) and
    /// `write_sync_in_place` (`allow_in_place = true`) with an explicit Windows VDL guard so
    /// cross-platform tests can verify Windows behavior on every host OS.
    pub fn plan_write_sync_for_platform(
        &self,
        offset: u64,
        len: usize,
        allow_in_place: bool,
        enforce_vdl_materialization: bool,
    ) -> std::result::Result<(BarrierKind, BarrierToken, u64), IoRingError> {
        let end = checked_end(offset, len)?;
        let mut s = self.inner.lock();
        let durable = s.durable_len;
        let materialized = s.materialized_len;
        if end > durable {
            s.dirty_metadata();
        }
        let target_len = s.pending_len.max(end);
        let vdl_needs_full = enforce_vdl_materialization
            && (end > materialized
                || s.max_unflushed_write_end > materialized
                || (len == 0 && target_len > materialized));
        let kind = if s.metadata_dirty || end > durable || vdl_needs_full {
            BarrierKind::FullMetadata
        } else if !allow_in_place || s.has_prior_unflushed_writes || len == 0 || end > materialized
        {
            BarrierKind::WholeFileData
        } else {
            BarrierKind::InPlaceDataSync
        };
        Ok((kind, s.token(target_len), end))
    }

    /// Commits state transitions ONLY AFTER the planned barrier succeeded on storage.
    pub fn on_barrier_succeeded(&self, barrier: BarrierKind, token: BarrierToken) {
        let mut s = self.inner.lock();
        let covers_metadata =
            barrier == BarrierKind::FullMetadata && s.meta_epoch == token.meta_epoch;
        if covers_metadata {
            s.durable_len = token.target_len;
            s.materialized_len = token.target_materialized_len;
            s.metadata_dirty = false;
        }
        let covers_writes =
            barrier != BarrierKind::InPlaceDataSync && s.write_epoch == token.write_epoch;
        if covers_writes {
            s.has_prior_unflushed_writes = false;
            if s.max_unflushed_write_end == token.unflushed_end {
                s.max_unflushed_write_end = 0;
            }
        }
    }
}

fn checked_end(offset: u64, len: usize) -> std::result::Result<u64, IoRingError> {
    let len_u64 = u64::try_from(len).map_err(|_| IoRingError::OffsetOverflow)?;
    offset
        .checked_add(len_u64)
        .ok_or(IoRingError::OffsetOverflow)
}

/// Win32 `FILE_FLUSH_DEFAULT` (`0`) matching `windows_sys::Win32::Storage::FileSystem`.
#[cfg(target_os = "windows")]
pub const WIN_FILE_FLUSH_DEFAULT: i32 = windows_sys::Win32::Storage::FileSystem::FILE_FLUSH_DEFAULT;
/// Win32 `FILE_FLUSH_DEFAULT` (`0`) matching `windows_sys::Win32::Storage::FileSystem`.
#[cfg(not(target_os = "windows"))]
pub const WIN_FILE_FLUSH_DEFAULT: i32 = 0;

/// Win32 `FILE_FLUSH_MIN_METADATA` (`2`) matching `windows_sys::Win32::Storage::FileSystem`.
#[cfg(target_os = "windows")]
pub const WIN_FILE_FLUSH_MIN_METADATA: i32 =
    windows_sys::Win32::Storage::FileSystem::FILE_FLUSH_MIN_METADATA;
/// Win32 `FILE_FLUSH_MIN_METADATA` (`2`) matching `windows_sys::Win32::Storage::FileSystem`.
#[cfg(not(target_os = "windows"))]
pub const WIN_FILE_FLUSH_MIN_METADATA: i32 = 2;

/// Selects the Win11+ `IORING_OP_FLUSH` mode for `barrier`: `FILE_FLUSH_MIN_METADATA` is used
/// ONLY when `!metadata_dirty` and materialized (`WholeFileData` / `InPlaceDataSync`) and runtime
/// fallback has not disabled it; otherwise `FILE_FLUSH_DEFAULT`.
#[must_use]
pub const fn select_windows_flush_mode(barrier: BarrierKind, min_metadata_supported: bool) -> i32 {
    match barrier {
        BarrierKind::FullMetadata => WIN_FILE_FLUSH_DEFAULT,
        BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
            if min_metadata_supported {
                WIN_FILE_FLUSH_MIN_METADATA
            } else {
                WIN_FILE_FLUSH_DEFAULT
            }
        }
    }
}

/// Returns `true` when a Win32 `HRESULT` or raw error code indicates `FILE_FLUSH_MIN_METADATA`
/// is unsupported (`E_NOTIMPL`, `HRESULT_FROM_WIN32(ERROR_NOT_SUPPORTED)`, raw
/// `ERROR_NOT_SUPPORTED`, or `IORING_E_REQUIRED_FLAG_NOT_SUPPORTED`) and must fall back to
/// `FILE_FLUSH_DEFAULT` / `FlushFileBuffers`.
#[must_use]
pub const fn is_windows_min_metadata_unsupported(hr: i32) -> bool {
    const E_NOTIMPL_CODE: i32 = i32::from_ne_bytes(0x8000_4001u32.to_ne_bytes());
    const HRESULT_ERROR_NOT_SUPPORTED_CODE: i32 = i32::from_ne_bytes(0x8007_0032u32.to_ne_bytes());
    const WIN32_ERROR_NOT_SUPPORTED_CODE: i32 = 50;
    const IORING_REQUIRED_FLAG_NOT_SUPPORTED_CODE: i32 =
        i32::from_ne_bytes(0x8046_0001u32.to_ne_bytes());
    hr == E_NOTIMPL_CODE
        || hr == HRESULT_ERROR_NOT_SUPPORTED_CODE
        || hr == WIN32_ERROR_NOT_SUPPORTED_CODE
        || hr == IORING_REQUIRED_FLAG_NOT_SUPPORTED_CODE
}

/// Returns `true` when a Linux errno from `pwritev2(..., RWF_DSYNC)` or `io_uring` `RWF_DSYNC`
/// (`EOPNOTSUPP = 95`, `EINVAL = 22`, `ENOSYS = 38` on x86_64/aarch64 Linux) indicates `RWF_DSYNC`
/// is unavailable and must fall back to whole-file `fdatasync`.
#[must_use]
pub const fn is_linux_rwf_dsync_unsupported(errno: i32) -> bool {
    const LINUX_EINVAL: i32 = 22;
    const LINUX_ENOSYS: i32 = 38;
    const LINUX_EOPNOTSUPP: i32 = 95;
    errno == LINUX_EOPNOTSUPP || errno == LINUX_EINVAL || errno == LINUX_ENOSYS
}

/// Registered slab slice targeting a registered file handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RegisteredSlice {
    pub file_idx: u16,
    pub buf_idx: u16,
    pub buf_offset: u32,
    pub len: u32,
}

impl RegisteredSlice {
    /// Validates `[buf_offset .. buf_offset + len)` against `bank_len` once at the API boundary.
    pub fn checked_range(self, bank_len: usize) -> std::result::Result<Range<usize>, IoRingError> {
        let start =
            usize::try_from(self.buf_offset).map_err(|_| IoRingError::SliceOutOfBounds {
                offset: self.buf_offset,
                len: self.len,
                bank_len,
            })?;
        let length = usize::try_from(self.len).map_err(|_| IoRingError::SliceOutOfBounds {
            offset: self.buf_offset,
            len: self.len,
            bank_len,
        })?;
        let end = start
            .checked_add(length)
            .ok_or(IoRingError::SliceOutOfBounds {
                offset: self.buf_offset,
                len: self.len,
                bank_len,
            })?;
        if end > bank_len {
            return Err(IoRingError::SliceOutOfBounds {
                offset: self.buf_offset,
                len: self.len,
                bank_len,
            });
        }
        Ok(start..end)
    }
}

/// Exact I/O lifecycle boundary where [`SimulatedIoRing`] can inject a fault or power cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FaultStage {
    /// Fail during submission before queuing.
    Submission,
    /// Fail after writing volatile bytes (possibly torn) before the durability barrier executes.
    WriteBeforeSync,
    /// Fail during the durability barrier without acknowledging the write.
    SyncBarrier,
    /// Fail after durable sync succeeded, before the completion is delivered to the caller.
    CompletionDelivery,
}

impl FaultStage {
    /// The stage, as the operation an injected fault failed.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Submission => "an injected submission fault",
            Self::WriteBeforeSync => "an injected write-before-sync fault",
            Self::SyncBarrier => "an injected sync-barrier fault",
            Self::CompletionDelivery => "an injected completion-delivery fault",
        }
    }
}

/// Typed, zero-allocation I/O ring error carried in [`IoCompletion`] and submission results.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IoRingError {
    /// Operating system errno, Win32 error code, or HRESULT.
    #[error("io_ring os error ({op}): code {code}")]
    Os { op: &'static str, code: i32 },
    /// Submission queue reached its configured capacity; drain completions before submitting more.
    #[error("io_ring submission queue full (capacity {capacity})")]
    QueueFull { capacity: u32 },
    /// Referenced file slot is not registered.
    #[error("io_ring invalid file index {file_idx}")]
    InvalidFile { file_idx: u16 },
    /// Referenced slab bank slot is not registered.
    #[error("io_ring invalid slab bank index {buf_idx}")]
    InvalidBank { buf_idx: u16 },
    /// Slice `[offset..offset+len)` exceeds slab bank bounds or overflows `usize`.
    #[error("io_ring slice out of bounds: offset {offset} + len {len} > bank_len {bank_len}")]
    SliceOutOfBounds {
        offset: u32,
        len: u32,
        bank_len: usize,
    },
    /// File offset plus transfer length overflowed `u64`.
    #[error("io_ring file offset overflow")]
    OffsetOverflow,
    /// Slab bank or file table reached its configured slot capacity.
    #[error("io_ring registry full ({what}, capacity {capacity})")]
    RegistryFull { what: &'static str, capacity: u16 },
    /// Alignment or size violated platform constraints.
    #[error("io_ring invalid alignment: required {required_align} bytes")]
    InvalidAlignment { required_align: usize },
    /// Write transferred zero bytes for a non-empty buffer.
    #[error("io_ring short write (0 bytes written)")]
    WriteZero,
    /// Deterministic fault injected at `stage`.
    #[error("io_ring fault injected at {stage:?}")]
    FaultInjected { stage: FaultStage },
    /// Underlying ring or worker entered a terminal lost state after an unrecoverable wait error.
    #[error("io_ring backend lost: {reason}")]
    BackendLost { reason: &'static str },
    /// Invalid configuration or call argument.
    #[error("io_ring invalid argument: {reason}")]
    InvalidArgument { reason: &'static str },
}

impl From<IoRingError> for LimboError {
    fn from(err: IoRingError) -> Self {
        match err {
            IoRingError::OffsetOverflow => Self::IntegerOverflow,
            IoRingError::InvalidArgument { .. }
            | IoRingError::InvalidFile { .. }
            | IoRingError::InvalidBank { .. }
            | IoRingError::SliceOutOfBounds { .. }
            | IoRingError::InvalidAlignment { .. } => Self::InvalidArgument(err.to_string()),
            // The device's or the OS's failure, typed as one (`Redo::poison` keeps it as
            // `Failure::Disk`).
            IoRingError::Os { op, code } => Self::CompletionError(CompletionError::IOError(
                std::io::Error::from_raw_os_error(code).kind(),
                op,
            )),
            IoRingError::WriteZero => Self::CompletionError(CompletionError::ShortWrite),
            IoRingError::FaultInjected { stage } => Self::CompletionError(
                CompletionError::IOError(std::io::ErrorKind::Other, stage.name()),
            ),
            IoRingError::BackendLost { reason } => Self::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::BrokenPipe,
                reason,
            )),
            IoRingError::QueueFull { .. } | IoRingError::RegistryFull { .. } => {
                Self::InternalError(err.to_string())
            }
        }
    }
}

/// Outcome of one submitted I/O operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IoCompletion {
    pub token: u32,
    pub bytes: u32,
    pub err: Option<IoRingError>,
}

impl IoCompletion {
    /// Successful completion transferring `bytes` bytes for `token`.
    #[must_use]
    pub const fn ok(token: u32, bytes: u32) -> Self {
        Self {
            token,
            bytes,
            err: None,
        }
    }

    /// Failed completion carrying a typed zero-allocation [`IoRingError`].
    #[must_use]
    pub const fn failed(token: u32, err: IoRingError) -> Self {
        Self {
            token,
            bytes: 0,
            err: Some(err),
        }
    }

    /// Returns `true` when the operation completed without error.
    #[must_use]
    pub const fn is_ok(&self) -> bool {
        self.err.is_none()
    }
}

/// Underlying wakeup mechanism backing a [`CompletionWake`] implementation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeKind {
    /// Portable userspace [`EventBell`] wakeup.
    EventBell,
    /// macOS `kqueue` `EVFILT_USER` kernel event notification (zero polling).
    MacOsKqueueUser,
    /// Linux `io_uring` completion queue / `eventfd` wakeup.
    LinuxIoUring,
    /// Windows I/O Ring / Win32 completion event handle.
    WindowsEvent,
    /// Future Linux Aeolia hardware user-interrupt (`UINTR` / `senduipi`) vector.
    UserInterrupt,
    /// Deterministic in-memory wake counter for simulation and tests.
    Simulated,
}

/// Event-driven completion notification seam ready for Linux Aeolia `UINTR` user-interrupt
/// delivery once mainstream kernels ship it.
///
/// Implementations must never poll or sleep; [`Self::wait_since`] blocks strictly on the
/// underlying event primitive until [`Self::epoch`] advances past `seen_epoch`.
pub trait CompletionWake: Send + Sync {
    fn kind(&self) -> WakeKind;
    fn epoch(&self) -> u64;
    fn wake(&self) -> u64;
    fn wait_since(&self, seen_epoch: u64) -> std::result::Result<u64, IoRingError>;
}

/// Portable [`CompletionWake`] backed by [`EventBell`] (zero locks when no waiter is parked).
pub struct EventBellWake {
    bell: EventBell,
}

impl EventBellWake {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            bell: EventBell::new(),
        }
    }
}

impl Default for EventBellWake {
    fn default() -> Self {
        Self::new()
    }
}

impl CompletionWake for EventBellWake {
    fn kind(&self) -> WakeKind {
        WakeKind::EventBell
    }

    fn epoch(&self) -> u64 {
        self.bell.epoch()
    }

    fn wake(&self) -> u64 {
        self.bell.ring_one()
    }

    fn wait_since(&self, seen_epoch: u64) -> std::result::Result<u64, IoRingError> {
        Ok(self.bell.wait_since(seen_epoch))
    }
}

/// Deterministic in-memory [`CompletionWake`] recording wake and wait counts for simulation.
pub struct SimulatedWake {
    epoch: AtomicU64,
    wakes: AtomicU64,
    waits: AtomicU64,
}

impl SimulatedWake {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            wakes: AtomicU64::new(0),
            waits: AtomicU64::new(0),
        }
    }

    #[must_use]
    pub fn wake_count(&self) -> u64 {
        self.wakes.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn wait_count(&self) -> u64 {
        self.waits.load(Ordering::Acquire)
    }
}

impl Default for SimulatedWake {
    fn default() -> Self {
        Self::new()
    }
}

impl CompletionWake for SimulatedWake {
    fn kind(&self) -> WakeKind {
        WakeKind::Simulated
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    fn wake(&self) -> u64 {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.epoch.fetch_add(1, Ordering::Release).wrapping_add(1)
    }

    fn wait_since(&self, seen_epoch: u64) -> std::result::Result<u64, IoRingError> {
        self.waits.fetch_add(1, Ordering::Relaxed);
        let cur = self.epoch.load(Ordering::Acquire);
        if cur != seen_epoch {
            Ok(cur)
        } else {
            Ok(seen_epoch.wrapping_add(1))
        }
    }
}

/// Capabilities and typed fallback status probed once when opening an [`IoRingBackend`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackendCapabilities {
    pub registered_buffers: bool,
    pub fdp_hints: bool,
    pub native_ring: bool,
    pub fallback_reason: Option<&'static str>,
}

/// Typed native ring probe failure triggering automatic fallback to the durable portable backend.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeProbeFailure {
    /// Linux `io_uring_setup` returned `ENOSYS` (kernel < 5.1 or seccomp filter).
    LinuxEnosys,
    /// Linux `io_uring_setup` returned `EPERM`/`EACCES` (seccomp or `kernel.io_uring_disabled`).
    LinuxEperm,
    /// Linux `io_uring` feature was not enabled at compile time.
    LinuxFeatureDisabled,
    /// Windows `kernelbase.dll` does not export `CreateIoRing` (pre-Windows 11 / Server 2019).
    WindowsProcMissing,
    /// Windows `CreateIoRing` returned `ERROR_NOT_SUPPORTED`, `E_NOTIMPL`, or unsupported version.
    WindowsNotSupported,
    /// Windows `SubmitIoRing` failed, or took no entry, submitting the new ring's file
    /// registration: the ring is closed rather than kept with that entry possibly queued.
    WindowsRegistrationFailed,
    /// macOS `kqueue` `EVFILT_USER` setup failed.
    MacOsKqueueUnavailable,
}

impl NativeProbeFailure {
    /// Stable reason string surfaced via [`BackendCapabilities::fallback_reason`].
    #[must_use]
    pub const fn fallback_reason(self) -> &'static str {
        match self {
            Self::LinuxEnosys => "linux io_uring unavailable: ENOSYS (kernel or seccomp)",
            Self::LinuxEperm => "linux io_uring unavailable: EPERM (seccomp or io_uring_disabled)",
            Self::LinuxFeatureDisabled => "linux io_uring feature disabled at build time",
            Self::WindowsProcMissing => {
                "windows CreateIoRing missing from kernelbase.dll (pre-Win11)"
            }
            Self::WindowsNotSupported => "windows CreateIoRing returned ERROR_NOT_SUPPORTED",
            Self::WindowsRegistrationFailed => {
                "windows SubmitIoRing failed registering the new ring's files"
            }
            Self::MacOsKqueueUnavailable => "macos kqueue EVFILT_USER unavailable",
        }
    }
}

/// Optional probe override for deterministic fallback verification (`S6.2.1`) without global state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProbeOverride {
    /// Probe the real host OS normally.
    #[default]
    Auto,
    /// Simulate a specific native ring probe failure to exercise automatic fallback.
    ForceFailure(NativeProbeFailure),
}

/// Configuration parameters for opening an [`IoRingBackend`].
///
/// Every resource bound (`queue_depth`, `max_slab_banks`, `max_files`) is supplied explicitly by
/// the caller, and `alignment_bytes` is derived from the host kernel's virtual-memory page size
/// (`memory::os_page_size()` / [`MachineProfile::os_page_bytes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IoRingConfig {
    pub queue_depth: u32,
    pub max_slab_banks: u16,
    pub max_files: u16,
    pub alignment_bytes: usize,
    pub sync_mode: SyncMode,
    pub nocache: bool,
    pub enable_fdp_hints: bool,
}

impl IoRingConfig {
    /// Constructs a validated config using the live host's OS page size for slab alignment
    /// (`16 KiB` on Apple Silicon macOS `arm64`, `4 KiB`/`16 KiB`/`64 KiB` on Linux, `4 KiB` on Windows).
    pub fn for_host(queue_depth: u32, max_slab_banks: u16, max_files: u16) -> Result<Self> {
        let alignment_bytes = memory::os_page_size().unwrap_or(super::page::PAGE_SIZE);
        let cfg = Self {
            queue_depth,
            max_slab_banks,
            max_files,
            alignment_bytes,
            sync_mode: SyncMode::FullDurability,
            nocache: false,
            enable_fdp_hints: false,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Constructs a validated config deriving slab alignment from a probed [`MachineProfile`].
    pub fn for_machine(
        profile: &MachineProfile,
        queue_depth: u32,
        max_slab_banks: u16,
        max_files: u16,
    ) -> Result<Self> {
        let cfg = Self {
            queue_depth,
            max_slab_banks,
            max_files,
            alignment_bytes: profile.os_page_bytes,
            sync_mode: SyncMode::FullDurability,
            nocache: false,
            enable_fdp_hints: false,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Selects the durability barrier strength for synced writes.
    #[must_use]
    pub const fn with_sync_mode(mut self, sync_mode: SyncMode) -> Self {
        self.sync_mode = sync_mode;
        self
    }

    /// Enables or disables macOS `F_NOCACHE` on registered file descriptors.
    #[must_use]
    pub const fn with_nocache(mut self, nocache: bool) -> Self {
        self.nocache = nocache;
        self
    }

    /// Enables or disables NVMe FDP write-stream hints (`write_stream(1..=3)` on Linux 6.16+
    /// `io_uring`). Defaults to `false` (`write_stream(0)`) so non-FDP block devices never fail
    /// with `-EINVAL`.
    #[must_use]
    pub const fn with_fdp_hints(mut self, enable_fdp_hints: bool) -> Self {
        self.enable_fdp_hints = enable_fdp_hints;
        self
    }

    /// Validates all configuration bounds at the boundary.
    pub fn validate(&self) -> std::result::Result<(), IoRingError> {
        if self.queue_depth == 0 {
            return Err(IoRingError::InvalidArgument {
                reason: "queue_depth must be greater than zero",
            });
        }
        if self.queue_depth.checked_next_power_of_two().is_none() {
            return Err(IoRingError::InvalidArgument {
                reason: "queue_depth overflows power-of-two ring capacity",
            });
        }
        if self.max_slab_banks == 0 {
            return Err(IoRingError::InvalidArgument {
                reason: "max_slab_banks must be greater than zero",
            });
        }
        if self.max_files == 0 {
            return Err(IoRingError::InvalidArgument {
                reason: "max_files must be greater than zero",
            });
        }
        if !self.alignment_bytes.is_power_of_two() || self.alignment_bytes < LOGICAL_SECTOR_BYTES {
            return Err(IoRingError::InvalidAlignment {
                required_align: LOGICAL_SECTOR_BYTES,
            });
        }
        Ok(())
    }
}

/// One heap-pinned, hardware-page-aligned contiguous slab bank backed by `AtomicU8` storage.
///
/// Using `Box<[AtomicU8]>` inside a fixed `Box<[OnceLock<AlignedSlab>]>` table guarantees:
/// 1. The aligned base address never moves when new banks are registered (`S6.2.3`).
/// 2. Interior mutability is explicit (`UnsafeCell` via `AtomicU8`), allowing concurrent disjoint
///    slices across owner and OS worker threads without Rust aliasing UB.
/// 3. Zero `unsafe` is needed for aligned allocation or safe byte access.
struct AlignedSlab {
    storage: Box<[AtomicU8]>,
    base_off: usize,
    len: usize,
    base_addr: usize,
    in_flight: AtomicU32,
    kernel_registered: AtomicBool,
}

impl AlignedSlab {
    fn new(len: usize, alignment: usize) -> Result<(Self, u64)> {
        if len == 0 {
            return Err(IoRingError::InvalidArgument {
                reason: "slab bank length must be greater than zero",
            }
            .into());
        }
        if u32::try_from(len).is_err() {
            return Err(IoRingError::InvalidArgument {
                reason: "slab bank length exceeds u32::MAX",
            }
            .into());
        }
        if !alignment.is_power_of_two() {
            return Err(IoRingError::InvalidAlignment {
                required_align: alignment,
            }
            .into());
        }
        let total_len = len
            .checked_add(alignment)
            .ok_or(LimboError::IntegerOverflow)?;
        let total_u64 = u64::try_from(total_len).map_err(|_| LimboError::IntegerOverflow)?;

        let mut raw = Vec::<AtomicU8>::new();
        raw.try_reserve_exact(total_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        raw.resize_with(total_len, || AtomicU8::new(0));
        let storage = raw.into_boxed_slice();

        let raw_addr = storage.as_ptr().addr();
        let rem = raw_addr.checked_rem(alignment).unwrap_or(0);
        let base_off = if rem == 0 {
            0
        } else {
            alignment.saturating_sub(rem)
        };
        let end_off = base_off
            .checked_add(len)
            .ok_or(LimboError::IntegerOverflow)?;
        let aligned_slice = storage
            .get(base_off..end_off)
            .ok_or(LimboError::IntegerOverflow)?;
        let base_addr = aligned_slice.as_ptr().addr();

        Ok((
            Self {
                storage,
                base_off,
                len,
                base_addr,
                in_flight: AtomicU32::new(0),
                kernel_registered: AtomicBool::new(false),
            },
            total_u64,
        ))
    }

    #[inline]
    fn as_atomic_slice(&self) -> &[AtomicU8] {
        let end = self.base_off.saturating_add(self.len);
        self.storage.get(self.base_off..end).unwrap_or(&[])
    }

    #[cfg(any(
        target_os = "macos",
        all(target_os = "linux", feature = "io_uring"),
        target_os = "windows"
    ))]
    #[inline]
    fn subslice_mut_ptr(&self, offset: u32, len: u32) -> std::result::Result<*mut u8, IoRingError> {
        let range = RegisteredSlice {
            file_idx: 0,
            buf_idx: 0,
            buf_offset: offset,
            len,
        }
        .checked_range(self.len)?;
        let sub = self
            .as_atomic_slice()
            .get(range)
            .ok_or(IoRingError::SliceOutOfBounds {
                offset,
                len,
                bank_len: self.len,
            })?;
        // Preserves full-slice interior-mutable provenance (`UnsafeCell<u8>` via `AtomicU8`).
        Ok(std::ptr::from_ref::<[AtomicU8]>(sub)
            .cast::<u8>()
            .cast_mut())
    }

    #[cfg(any(all(target_os = "linux", feature = "io_uring"), target_os = "windows"))]
    #[inline]
    fn base_mut_ptr(&self) -> *mut u8 {
        std::ptr::from_ref::<[AtomicU8]>(self.as_atomic_slice())
            .cast::<u8>()
            .cast_mut()
    }
}

/// Lock-free registry of aligned slab banks supporting dynamic growth while I/O is in flight
/// on previously registered `buf_idx` slots (`S6.2.3`).
pub struct SlabBankRegistry {
    slots: Box<[OnceLock<AlignedSlab>]>,
    next_slot: AtomicU16,
    alignment_bytes: usize,
    budget: Option<Arc<dyn memory::Source>>,
    charged_bytes: AtomicU64,
}

impl SlabBankRegistry {
    /// Creates an empty slab-bank registry with fixed slot table capacity `max_banks`.
    pub fn new(
        max_banks: u16,
        alignment_bytes: usize,
        budget: Option<Arc<dyn memory::Source>>,
    ) -> Result<Self> {
        if max_banks == 0 {
            return Err(IoRingError::InvalidArgument {
                reason: "max_banks must be greater than zero",
            }
            .into());
        }
        if !alignment_bytes.is_power_of_two() || alignment_bytes < LOGICAL_SECTOR_BYTES {
            return Err(IoRingError::InvalidAlignment {
                required_align: LOGICAL_SECTOR_BYTES,
            }
            .into());
        }
        let slot_count = usize::from(max_banks);
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(slot_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        slots.resize_with(slot_count, OnceLock::new);
        Ok(Self {
            slots: slots.into_boxed_slice(),
            next_slot: AtomicU16::new(0),
            alignment_bytes,
            budget,
            charged_bytes: AtomicU64::new(0),
        })
    }

    /// Allocates and registers a new aligned slab bank without moving or invalidating any active
    /// `buf_idx` slot. Charges memory to the attached [`memory::Source`] if configured.
    pub fn register_bank(&self, len: usize) -> Result<u16> {
        let cap = u16::try_from(self.slots.len()).map_err(|_| LimboError::IntegerOverflow)?;
        if self.next_slot.load(Ordering::Acquire) >= cap {
            return Err(IoRingError::RegistryFull {
                what: "slab banks",
                capacity: cap,
            }
            .into());
        }
        let total_charge = len
            .checked_add(self.alignment_bytes)
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(LimboError::IntegerOverflow)?;

        if let Some(source) = &self.budget {
            source.take("io_ring slab bank", total_charge)?;
        }

        let (slab, actual_bytes) = match AlignedSlab::new(len, self.alignment_bytes) {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(source) = &self.budget {
                    source.give(total_charge);
                }
                return Err(err);
            }
        };

        let claimed = match self
            .next_slot
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur < cap {
                    cur.checked_add(1)
                } else {
                    None
                }
            }) {
            Ok(idx) => idx,
            Err(_) => {
                if let Some(source) = &self.budget {
                    source.give(actual_bytes);
                }
                return Err(IoRingError::RegistryFull {
                    what: "slab banks",
                    capacity: cap,
                }
                .into());
            }
        };

        let Some(slot) = self.slots.get(usize::from(claimed)) else {
            if let Some(source) = &self.budget {
                source.give(actual_bytes);
            }
            return Err(IoRingError::RegistryFull {
                what: "slab banks",
                capacity: cap,
            }
            .into());
        };

        if slot.set(slab).is_err() {
            if let Some(source) = &self.budget {
                source.give(actual_bytes);
            }
            return Err(IoRingError::BackendLost {
                reason: "slab bank slot already occupied",
            }
            .into());
        }
        if self.budget.is_some() {
            self.charged_bytes.fetch_add(actual_bytes, Ordering::AcqRel);
        }
        Ok(claimed)
    }

    /// Number of slab banks currently registered.
    #[must_use]
    pub fn bank_count(&self) -> u16 {
        self.next_slot.load(Ordering::Acquire)
    }

    /// Maximum number of slab banks this registry can hold.
    #[must_use]
    pub fn max_banks(&self) -> u16 {
        u16::try_from(self.slots.len()).unwrap_or(u16::MAX)
    }

    /// Required byte alignment applied to every registered slab bank.
    #[must_use]
    pub const fn alignment_bytes(&self) -> usize {
        self.alignment_bytes
    }

    #[inline]
    fn bank(&self, buf_idx: u16) -> Option<&AlignedSlab> {
        self.slots.get(usize::from(buf_idx)).and_then(OnceLock::get)
    }

    /// Usable byte length of registered slab bank `buf_idx`.
    #[must_use]
    pub fn bank_len(&self, buf_idx: u16) -> Option<usize> {
        self.bank(buf_idx).map(|b| b.len)
    }

    /// Stable aligned virtual address of slab bank `buf_idx`.
    #[must_use]
    pub fn bank_base_addr(&self, buf_idx: u16) -> Option<usize> {
        self.bank(buf_idx).map(|b| b.base_addr)
    }

    /// Number of I/O operations currently in flight referencing slab bank `buf_idx`.
    #[must_use]
    pub fn in_flight_ops(&self, buf_idx: u16) -> u32 {
        self.bank(buf_idx)
            .map_or(0, |b| b.in_flight.load(Ordering::Acquire))
    }

    #[inline]
    fn begin_in_flight(&self, buf_idx: u16) -> std::result::Result<usize, IoRingError> {
        let bank = self
            .bank(buf_idx)
            .ok_or(IoRingError::InvalidBank { buf_idx })?;
        bank.in_flight.fetch_add(1, Ordering::AcqRel);
        Ok(bank.len)
    }

    #[inline]
    fn end_in_flight(&self, buf_idx: u16) {
        if let Some(bank) = self.bank(buf_idx) {
            let _ = bank
                .in_flight
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        }
    }

    #[cfg(any(all(target_os = "linux", feature = "io_uring"), target_os = "windows"))]
    #[inline]
    fn mark_kernel_registered(&self, buf_idx: u16, registered: bool) {
        if let Some(bank) = self.bank(buf_idx) {
            bank.kernel_registered.store(registered, Ordering::Release);
        }
    }

    /// Returns `true` when slab bank `buf_idx` has been registered directly in the kernel's
    /// fixed-buffer table (Linux `io_uring_register_buffers_update` / Windows `BuildIoRingRegisterBuffers`).
    #[must_use]
    #[inline]
    pub fn is_kernel_registered(&self, buf_idx: u16) -> bool {
        self.bank(buf_idx)
            .is_some_and(|b| b.kernel_registered.load(Ordering::Acquire))
    }

    /// Copies `src` into registered bank `buf_idx` at `offset` (100% safe, zero allocations).
    pub fn write_bytes(
        &self,
        buf_idx: u16,
        offset: u32,
        src: &[u8],
    ) -> std::result::Result<(), IoRingError> {
        let bank = self
            .bank(buf_idx)
            .ok_or(IoRingError::InvalidBank { buf_idx })?;
        let len_u32 = u32::try_from(src.len()).map_err(|_| IoRingError::SliceOutOfBounds {
            offset,
            len: u32::MAX,
            bank_len: bank.len,
        })?;
        let range = RegisteredSlice {
            file_idx: 0,
            buf_idx,
            buf_offset: offset,
            len: len_u32,
        }
        .checked_range(bank.len)?;
        let dst = bank
            .as_atomic_slice()
            .get(range)
            .ok_or(IoRingError::SliceOutOfBounds {
                offset,
                len: len_u32,
                bank_len: bank.len,
            })?;
        for (slot, &byte) in dst.iter().zip(src.iter()) {
            slot.store(byte, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Copies bytes out of registered bank `buf_idx` at `offset` into `dst` (100% safe, zero allocations).
    pub fn read_bytes(
        &self,
        buf_idx: u16,
        offset: u32,
        dst: &mut [u8],
    ) -> std::result::Result<(), IoRingError> {
        let bank = self
            .bank(buf_idx)
            .ok_or(IoRingError::InvalidBank { buf_idx })?;
        let len_u32 = u32::try_from(dst.len()).map_err(|_| IoRingError::SliceOutOfBounds {
            offset,
            len: u32::MAX,
            bank_len: bank.len,
        })?;
        let range = RegisteredSlice {
            file_idx: 0,
            buf_idx,
            buf_offset: offset,
            len: len_u32,
        }
        .checked_range(bank.len)?;
        let src = bank
            .as_atomic_slice()
            .get(range)
            .ok_or(IoRingError::SliceOutOfBounds {
                offset,
                len: len_u32,
                bank_len: bank.len,
            })?;
        for (out, slot) in dst.iter_mut().zip(src.iter()) {
            *out = slot.load(Ordering::Relaxed);
        }
        Ok(())
    }
}

impl Drop for SlabBankRegistry {
    fn drop(&mut self) {
        if let Some(source) = &self.budget {
            let held = self.charged_bytes.swap(0, Ordering::AcqRel);
            if held > 0 {
                source.give(held);
            }
        }
    }
}

/// Portable cross-platform registered-buffer I/O ring seam (`Item 6.2`).
pub trait IoRingBackend: Send {
    /// Queues an asynchronous positional read from `dst.file_idx` at `file_off` into `dst`.
    fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()>;

    /// Queues an asynchronous positional write from `src` to `src.file_idx` at `file_off`,
    /// tagged with NVMe FDP placement `hint`, executing `barrier` when `Some(...)`.
    ///
    /// Pass [`BarrierKind::InPlaceDataSync`] ONLY when [`FileSyncState`] has confirmed
    /// `!metadata_dirty && !has_prior_unflushed_writes && src.len > 0` and the write lies strictly
    /// within the known durable file length.
    fn submit_write_with_barrier(
        &mut self,
        token: u32,
        file_off: u64,
        src: RegisteredSlice,
        hint: WriteStreamHint,
        barrier: Option<BarrierKind>,
    ) -> Result<()>;

    /// Queues an asynchronous positional write from `src` to `src.file_idx` at `file_off`,
    /// tagged with NVMe FDP placement `hint`. When `sync == true`, links a full metadata barrier.
    fn submit_write_and_sync(
        &mut self,
        token: u32,
        file_off: u64,
        src: RegisteredSlice,
        hint: WriteStreamHint,
        sync: bool,
    ) -> Result<()> {
        let barrier = if sync {
            Some(BarrierKind::FullMetadata)
        } else {
            None
        };
        self.submit_write_with_barrier(token, file_off, src, hint, barrier)
    }

    /// Flushes staged submissions and parks event-driven (zero polling) until at least
    /// `min_complete` completions are ready (clamped to `out.len()` and total in-flight ops).
    fn flush_and_wait(&mut self, min_complete: usize, out: &mut [IoCompletion]) -> Result<usize>;

    /// Dynamically adds a new aligned slab bank without invalidating or stalling in-flight I/O
    /// on previously registered `buf_idx` slots.
    fn register_slab_bank(&mut self, len: usize) -> Result<u16>;

    /// Returns probed capabilities and typed fallback status.
    fn capabilities(&self) -> BackendCapabilities;

    /// Returns read-only access to the backend's registered slab banks.
    fn slab_registry(&self) -> &SlabBankRegistry;

    /// Returns the registered OS file handle at `file_idx`, when backed by live OS files.
    fn registered_file(&self, _file_idx: u16) -> Option<&std::fs::File> {
        None
    }

    /// Counts of durability barriers actually executed by this backend.
    fn barrier_counts(&self) -> BarrierCounts {
        BarrierCounts::new()
    }
}

/// Validates a slice, file index, and file offset range at the submission boundary.
fn validate_submission(
    file_count: usize,
    slabs: &SlabBankRegistry,
    file_off: u64,
    slice: RegisteredSlice,
) -> std::result::Result<(), IoRingError> {
    if usize::from(slice.file_idx) >= file_count {
        return Err(IoRingError::InvalidFile {
            file_idx: slice.file_idx,
        });
    }
    let bank_len = slabs
        .bank_len(slice.buf_idx)
        .ok_or(IoRingError::InvalidBank {
            buf_idx: slice.buf_idx,
        })?;
    let _ = slice.checked_range(bank_len)?;
    if file_off.checked_add(u64::from(slice.len)).is_none() {
        return Err(IoRingError::OffsetOverflow);
    }
    Ok(())
}

/// Internal queued operation descriptor shared by portable and simulator backends.
#[derive(Clone, Copy, Debug)]
struct QueuedOp {
    token: u32,
    file_off: u64,
    slice: RegisteredSlice,
    kind: QueuedOpKind,
}

#[derive(Clone, Copy, Debug)]
enum QueuedOpKind {
    Read,
    Write {
        hint: WriteStreamHint,
        barrier: Option<BarrierKind>,
    },
}

/// Moves the oldest ready completions into `out`, in the order they completed: as many as `out`
/// holds, the rest left queued. Returns how many it moved.
fn drain_ready_queue(ready: &mut VecDeque<IoCompletion>, out: &mut [IoCompletion]) -> usize {
    let mut written = 0usize;
    for slot in out.iter_mut() {
        let Some(c) = ready.pop_front() else {
            break;
        };
        *slot = c;
        written = written.saturating_add(1);
    }
    written
}

fn io_err_to_ring(op: &'static str, err: &std::io::Error) -> IoRingError {
    if err.kind() == std::io::ErrorKind::WriteZero {
        return IoRingError::WriteZero;
    }
    IoRingError::Os {
        op,
        code: err.raw_os_error().unwrap_or(-1),
    }
}

#[cfg(unix)]
fn file_pread_chunk(f: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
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

#[cfg(all(test, any(unix, windows)))]
thread_local! {
    /// Positional write calls this thread made through [`file_pwrite_chunk`] that the kernel
    /// did not interrupt.
    static PWRITE_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(all(test, any(unix, windows)))]
fn count_pwrite(outcome: &std::io::Result<usize>) {
    if !matches!(outcome, Err(e) if e.kind() == std::io::ErrorKind::Interrupted) {
        PWRITE_CALLS.with(|c| c.set(c.get().saturating_add(1)));
    }
}

#[cfg(unix)]
fn file_pwrite_chunk(f: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<()> {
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
        let outcome = f.write_at(rest, at);
        #[cfg(test)]
        count_pwrite(&outcome);
        match outcome {
            Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero)),
            Ok(n) => done = done.saturating_add(n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn file_pread_chunk(f: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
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

#[cfg(windows)]
fn file_pwrite_chunk(f: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<()> {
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
        let outcome = f.seek_write(rest, at);
        #[cfg(test)]
        count_pwrite(&outcome);
        match outcome? {
            0 => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero)),
            n => done = done.saturating_add(n),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn file_pread_chunk(_f: &std::fs::File, _offset: u64, _buf: &mut [u8]) -> std::io::Result<usize> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "positional read unsupported on this platform",
    ))
}

#[cfg(not(any(unix, windows)))]
fn file_pwrite_chunk(_f: &std::fs::File, _offset: u64, _data: &[u8]) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "positional write unsupported on this platform",
    ))
}

#[cfg(target_os = "linux")]
enum DsyncWriteOutcome {
    Done,
    UnsupportedAt { written: usize, errno: i32 },
    Err(IoRingError),
}

#[cfg(target_os = "linux")]
fn file_pwrite_dsync_chunk(f: &std::fs::File, offset: u64, data: &[u8]) -> DsyncWriteOutcome {
    let mut done = 0usize;
    while done < data.len() {
        let Some(at) = u64::try_from(done).ok().and_then(|d| offset.checked_add(d)) else {
            return DsyncWriteOutcome::Err(IoRingError::OffsetOverflow);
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
            Ok(0) => return DsyncWriteOutcome::Err(IoRingError::WriteZero),
            Ok(n) => {
                #[cfg(test)]
                PWRITE_CALLS.with(|c| c.set(c.get().saturating_add(1)));
                done = done.saturating_add(n);
            }
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) if is_linux_rwf_dsync_unsupported(e.raw_os_error()) => {
                return DsyncWriteOutcome::UnsupportedAt {
                    written: done,
                    errno: e.raw_os_error(),
                };
            }
            Err(e) => {
                return DsyncWriteOutcome::Err(IoRingError::Os {
                    op: "pwritev2",
                    code: e.raw_os_error(),
                });
            }
        }
    }
    DsyncWriteOutcome::Done
}

#[cfg(target_os = "linux")]
fn sync_file_linux(
    f: &std::fs::File,
    barrier: BarrierKind,
) -> std::result::Result<(), IoRingError> {
    let op = match barrier {
        BarrierKind::FullMetadata => "fsync",
        BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => "fdatasync",
    };
    loop {
        let res = match barrier {
            BarrierKind::FullMetadata => rustix::fs::fsync(f),
            BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => rustix::fs::fdatasync(f),
        };
        match res {
            Ok(()) => return Ok(()),
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => {
                return Err(IoRingError::Os {
                    op,
                    code: e.raw_os_error(),
                });
            }
        }
    }
}

fn sync_file_portable(
    f: &std::fs::File,
    sync_mode: SyncMode,
    barrier: BarrierKind,
) -> std::result::Result<(), IoRingError> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let _ = barrier;
        // macOS always preserves the configured full power-loss barrier (`F_FULLFSYNC` under
        // `SyncMode::FullDurability`), never downgrading durability.
        macos_kqueue::sync_fd(f.as_raw_fd(), sync_mode)
    }
    #[cfg(target_os = "linux")]
    {
        let _ = sync_mode;
        sync_file_linux(f, barrier)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = sync_mode;
        match barrier {
            BarrierKind::FullMetadata => f.sync_all().map_err(|e| io_err_to_ring("sync_all", &e)),
            BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
                f.sync_data().map_err(|e| io_err_to_ring("sync_data", &e))
            }
        }
    }
}

/// What the portable backend's bounce buffer is charged as.
const SCRATCH_CHARGE: &str = "io_ring portable bounce buffer";

/// Charges `charge` bytes for [`PosixRingBackend`]'s bounce buffer to `source`, reclaiming peer
/// idle credits once on refusal unless `source` already sweeps on refusal.
fn take_scratch_budget(source: &dyn memory::Source, charge: u64) -> Result<()> {
    if let Err(refused) = source.take(SCRATCH_CHARGE, charge) {
        if source.reclaims_on_refusal() {
            return Err(refused);
        }
        memory::reclaim_idle_credits();
        source.take(SCRATCH_CHARGE, charge)?;
    }
    Ok(())
}

/// 100% safe portable synchronous fallback [`IoRingBackend`] executing positional I/O and
/// full platform durability barriers (`F_FULLFSYNC` on macOS, `pwritev2(RWF_DSYNC)`/`fdatasync`/
/// `fsync` on Linux, `FlushFileBuffers` on Windows) with zero steady-state hot-path allocations
/// once scratch reaches the high-water slice length.
///
/// Slab banks are `AtomicU8` cells, which safe code cannot lend to the OS as `&[u8]`, so each
/// operation moves its slice through `scratch`: in one positional call once `scratch` holds the
/// slice, else in `scratch`-sized chunks. `scratch` opens page-sized and grows to the largest
/// slice submitted (a registered bank bounds it), every byte of it charged to the banks' budget;
/// a budget refusing the growth leaves it as it is.
pub struct PosixRingBackend {
    files: Vec<std::fs::File>,
    slabs: SlabBankRegistry,
    config: IoRingConfig,
    caps: BackendCapabilities,
    queued: VecDeque<QueuedOp>,
    ready: VecDeque<IoCompletion>,
    scratch: Box<[u8]>,
    scratch_charged: u64,
    barrier_counts: BarrierCounts,
    #[cfg(target_os = "linux")]
    rwf_dsync_supported: bool,
}

impl PosixRingBackend {
    /// Opens a portable fallback backend over `files` with pre-allocated queues and a page-sized
    /// scratch buffer charged to `budget`.
    pub fn open(
        files: Vec<std::fs::File>,
        config: IoRingConfig,
        budget: Option<Arc<dyn memory::Source>>,
        fallback_reason: Option<&'static str>,
    ) -> Result<Self> {
        config.validate()?;
        if files.len() > usize::from(config.max_files) {
            return Err(IoRingError::RegistryFull {
                what: "files",
                capacity: config.max_files,
            }
            .into());
        }
        let slabs = SlabBankRegistry::new(config.max_slab_banks, config.alignment_bytes, budget)?;
        let qcap = usize::try_from(config.queue_depth).map_err(|_| LimboError::IntegerOverflow)?;
        let mut queued = VecDeque::new();
        queued
            .try_reserve_exact(qcap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut ready = VecDeque::new();
        ready
            .try_reserve_exact(qcap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut scratch_charged = 0u64;
        if let Some(source) = &slabs.budget {
            let charge =
                u64::try_from(config.alignment_bytes).map_err(|_| LimboError::IntegerOverflow)?;
            take_scratch_budget(source.as_ref(), charge)?;
            scratch_charged = charge;
        }
        let mut scratch = Vec::new();
        if scratch.try_reserve_exact(config.alignment_bytes).is_err() {
            if let Some(source) = &slabs.budget {
                source.give(scratch_charged);
            }
            return Err(LimboError::OutOfMemory);
        }
        scratch.resize(config.alignment_bytes, 0u8);

        Ok(Self {
            files,
            slabs,
            config,
            caps: BackendCapabilities {
                registered_buffers: false,
                fdp_hints: false,
                native_ring: false,
                fallback_reason,
            },
            queued,
            ready,
            scratch: scratch.into_boxed_slice(),
            scratch_charged,
            barrier_counts: BarrierCounts::new(),
            #[cfg(target_os = "linux")]
            rwf_dsync_supported: true,
        })
    }

    /// Replaces `scratch` with one of `len` bytes when it is shorter. The new buffer is charged
    /// in full to the slab banks' budget before it is allocated, since both are held until the
    /// old one is freed, and the old one's charge is given back once it is: a refusal is the
    /// budget's typed error, or [`LimboError::OutOfMemory`], with `scratch` unchanged.
    fn fit_scratch(&mut self, len: u32) -> Result<()> {
        let need = usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?;
        if need <= self.scratch.len() {
            return Ok(());
        }
        let charge = u64::try_from(need).map_err(|_| LimboError::IntegerOverflow)?;
        if let Some(source) = &self.slabs.budget {
            take_scratch_budget(source.as_ref(), charge)?;
        }
        let mut bigger = Vec::new();
        if bigger.try_reserve_exact(need).is_err() {
            if let Some(source) = &self.slabs.budget {
                source.give(charge);
            }
            return Err(LimboError::OutOfMemory);
        }
        bigger.resize(need, 0u8);
        self.scratch = bigger.into_boxed_slice();
        if let Some(source) = &self.slabs.budget {
            source.give(std::mem::replace(&mut self.scratch_charged, charge));
        }
        Ok(())
    }

    fn execute_one(&mut self, op: QueuedOp) -> IoCompletion {
        let Some(file) = self.files.get(usize::from(op.slice.file_idx)) else {
            return IoCompletion::failed(
                op.token,
                IoRingError::InvalidFile {
                    file_idx: op.slice.file_idx,
                },
            );
        };
        let Ok(total) = usize::try_from(op.slice.len) else {
            return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
        };
        let chunk_cap = self.scratch.len().max(1);
        match op.kind {
            QueuedOpKind::Read => {
                let mut done = 0usize;
                while done < total {
                    let step = total.saturating_sub(done).min(chunk_cap);
                    let Some(buf) = self.scratch.get_mut(..step) else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    let Some(at) = u64::try_from(done)
                        .ok()
                        .and_then(|d| op.file_off.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    let got = match file_pread_chunk(file, at, buf) {
                        Ok(n) => n,
                        Err(e) => {
                            return IoCompletion::failed(op.token, io_err_to_ring("pread", &e))
                        }
                    };
                    if got == 0 {
                        break;
                    }
                    let Some(buf_off) = u32::try_from(done)
                        .ok()
                        .and_then(|d| op.slice.buf_offset.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    let Some(read) = self.scratch.get(..got) else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(err) = self.slabs.write_bytes(op.slice.buf_idx, buf_off, read) {
                        return IoCompletion::failed(op.token, err);
                    }
                    done = done.saturating_add(got);
                    if got < step {
                        break;
                    }
                }
                IoCompletion::ok(op.token, u32::try_from(done).unwrap_or(u32::MAX))
            }
            QueuedOpKind::Write { hint: _, barrier } => {
                #[cfg(target_os = "linux")]
                if barrier == Some(BarrierKind::InPlaceDataSync)
                    && total > 0
                    && total <= chunk_cap
                    && self.rwf_dsync_supported
                {
                    let Some(buf) = self.scratch.get_mut(..total) else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(err) =
                        self.slabs
                            .read_bytes(op.slice.buf_idx, op.slice.buf_offset, buf)
                    {
                        return IoCompletion::failed(op.token, err);
                    }
                    match file_pwrite_dsync_chunk(file, op.file_off, buf) {
                        DsyncWriteOutcome::Done => {
                            self.barrier_counts.record(BarrierKind::InPlaceDataSync);
                            return IoCompletion::ok(
                                op.token,
                                u32::try_from(total).unwrap_or(u32::MAX),
                            );
                        }
                        DsyncWriteOutcome::Err(err) => {
                            return IoCompletion::failed(op.token, err);
                        }
                        DsyncWriteOutcome::UnsupportedAt { written, errno } => {
                            if self.rwf_dsync_supported {
                                tracing::warn!(
                                    target: "amphora.versioned",
                                    event = "rwf_dsync_fallback",
                                    errno,
                                    "Linux portable backend pwritev2(RWF_DSYNC) unsupported; falling back to fdatasync on this channel"
                                );
                            }
                            self.rwf_dsync_supported = false;
                            let Some(rest) = buf.get(written..) else {
                                return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                            };
                            if !rest.is_empty() {
                                let Some(at) = u64::try_from(written)
                                    .ok()
                                    .and_then(|d| op.file_off.checked_add(d))
                                else {
                                    return IoCompletion::failed(
                                        op.token,
                                        IoRingError::OffsetOverflow,
                                    );
                                };
                                if let Err(e) = file_pwrite_chunk(file, at, rest) {
                                    return IoCompletion::failed(
                                        op.token,
                                        io_err_to_ring("pwrite", &e),
                                    );
                                }
                            }
                            if let Err(err) = sync_file_portable(
                                file,
                                self.config.sync_mode,
                                BarrierKind::WholeFileData,
                            ) {
                                return IoCompletion::failed(op.token, err);
                            }
                            self.barrier_counts.record(BarrierKind::WholeFileData);
                            self.barrier_counts.record_fallback();
                            return IoCompletion::ok(
                                op.token,
                                u32::try_from(total).unwrap_or(u32::MAX),
                            );
                        }
                    }
                }

                let mut done = 0usize;
                while done < total {
                    let step = total.saturating_sub(done).min(chunk_cap);
                    let Some(buf_off) = u32::try_from(done)
                        .ok()
                        .and_then(|d| op.slice.buf_offset.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    let Some(buf) = self.scratch.get_mut(..step) else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(err) = self.slabs.read_bytes(op.slice.buf_idx, buf_off, buf) {
                        return IoCompletion::failed(op.token, err);
                    }
                    let Some(at) = u64::try_from(done)
                        .ok()
                        .and_then(|d| op.file_off.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(e) = file_pwrite_chunk(file, at, buf) {
                        return IoCompletion::failed(op.token, io_err_to_ring("pwrite", &e));
                    }
                    done = done.saturating_add(step);
                }
                if let Some(kind) = barrier {
                    // Multi-chunk writes cannot rely on range-only sync; promote to whole-file.
                    let promoted = total > chunk_cap && kind == BarrierKind::InPlaceDataSync;
                    let effective = if promoted {
                        BarrierKind::WholeFileData
                    } else {
                        kind
                    };
                    if let Err(err) = sync_file_portable(file, self.config.sync_mode, effective) {
                        return IoCompletion::failed(op.token, err);
                    }
                    #[cfg(target_os = "macos")]
                    {
                        self.barrier_counts.record(BarrierKind::FullMetadata);
                        if promoted {
                            self.barrier_counts.record_fallback();
                        }
                    }
                    #[cfg(target_os = "linux")]
                    {
                        let executed = match effective {
                            BarrierKind::FullMetadata => BarrierKind::FullMetadata,
                            BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
                                BarrierKind::WholeFileData
                            }
                        };
                        self.barrier_counts.record(executed);
                        if kind == BarrierKind::InPlaceDataSync {
                            self.barrier_counts.record_fallback();
                        }
                    }
                    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
                    {
                        // Windows/other portable sync calls `FlushFileBuffers` / full sync.
                        self.barrier_counts.record(BarrierKind::FullMetadata);
                        if kind != BarrierKind::FullMetadata {
                            self.barrier_counts.record_fallback();
                        }
                    }
                }
                IoCompletion::ok(op.token, u32::try_from(done).unwrap_or(u32::MAX))
            }
        }
    }

    /// [`Self::fit_scratch`] where a refusal for memory leaves `scratch` as it is: the operation
    /// then moves its slice through it in chunks, so a tight budget never refuses I/O the
    /// page-sized buffer it opened with can carry.
    fn fit_scratch_or_chunk(&mut self, len: u32) -> Result<()> {
        match self.fit_scratch(len) {
            Err(LimboError::MemoryBudget(_) | LimboError::OutOfMemory) => Ok(()),
            other => other,
        }
    }
}

impl Drop for PosixRingBackend {
    fn drop(&mut self) {
        self.scratch = Box::default();
        let held = std::mem::take(&mut self.scratch_charged);
        if let Some(source) = &self.slabs.budget {
            if held > 0 {
                source.give(held);
            }
        }
    }
}

impl IoRingBackend for PosixRingBackend {
    fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()> {
        validate_submission(self.files.len(), &self.slabs, file_off, dst)?;
        let pending = self.queued.len().saturating_add(self.ready.len());
        if pending >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX) {
            return Err(IoRingError::QueueFull {
                capacity: self.config.queue_depth,
            }
            .into());
        }
        self.fit_scratch_or_chunk(dst.len)?;
        let _ = self.slabs.begin_in_flight(dst.buf_idx)?;
        self.queued.push_back(QueuedOp {
            token,
            file_off,
            slice: dst,
            kind: QueuedOpKind::Read,
        });
        Ok(())
    }

    fn submit_write_with_barrier(
        &mut self,
        token: u32,
        file_off: u64,
        src: RegisteredSlice,
        hint: WriteStreamHint,
        barrier: Option<BarrierKind>,
    ) -> Result<()> {
        validate_submission(self.files.len(), &self.slabs, file_off, src)?;
        let pending = self.queued.len().saturating_add(self.ready.len());
        if pending >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX) {
            return Err(IoRingError::QueueFull {
                capacity: self.config.queue_depth,
            }
            .into());
        }
        self.fit_scratch_or_chunk(src.len)?;
        let _ = self.slabs.begin_in_flight(src.buf_idx)?;
        self.queued.push_back(QueuedOp {
            token,
            file_off,
            slice: src,
            kind: QueuedOpKind::Write { hint, barrier },
        });
        Ok(())
    }

    fn flush_and_wait(&mut self, _min_complete: usize, out: &mut [IoCompletion]) -> Result<usize> {
        while let Some(op) = self.queued.pop_front() {
            let completion = self.execute_one(op);
            self.slabs.end_in_flight(op.slice.buf_idx);
            self.ready.push_back(completion);
        }
        Ok(drain_ready_queue(&mut self.ready, out))
    }

    fn register_slab_bank(&mut self, len: usize) -> Result<u16> {
        self.slabs.register_bank(len)
    }

    fn capabilities(&self) -> BackendCapabilities {
        self.caps
    }

    fn slab_registry(&self) -> &SlabBankRegistry {
        &self.slabs
    }

    fn registered_file(&self, file_idx: u16) -> Option<&std::fs::File> {
        self.files.get(usize::from(file_idx))
    }

    fn barrier_counts(&self) -> BarrierCounts {
        self.barrier_counts
    }
}

/// Unflushed write or truncation record inside [`SimulatedIoRing`]; writes store a byte slice
/// into the file's pre-allocated pending arena so steady-state writes perform zero heap allocs.
#[derive(Clone, Copy, Debug)]
enum SimPendingOp {
    Write {
        file_off: u64,
        arena_start: usize,
        arena_len: usize,
    },
    Truncate {
        len: u64,
    },
}

#[derive(Default)]
struct SimFile {
    durable: Vec<u8>,
    volatile: Vec<u8>,
    pending_arena: Vec<u8>,
    pending_meta: Vec<SimPendingOp>,
}

impl SimFile {
    fn put_slice(
        target: &mut Vec<u8>,
        offset: u64,
        data: &[u8],
    ) -> std::result::Result<(), IoRingError> {
        let start = usize::try_from(offset).map_err(|_| IoRingError::OffsetOverflow)?;
        let end = start
            .checked_add(data.len())
            .ok_or(IoRingError::OffsetOverflow)?;
        if target.len() < end {
            target.resize(end, 0u8);
        }
        let dst = target
            .get_mut(start..end)
            .ok_or(IoRingError::OffsetOverflow)?;
        dst.copy_from_slice(data);
        Ok(())
    }

    fn sync_durable(&mut self) -> std::result::Result<(), IoRingError> {
        if self.durable.len() != self.volatile.len() {
            self.durable.resize(self.volatile.len(), 0u8);
        }
        self.durable.copy_from_slice(&self.volatile);
        self.pending_arena.clear();
        self.pending_meta.clear();
        Ok(())
    }

    /// Makes ONLY the just-written range `[file_off .. file_off + write_bytes)` durable (matching
    /// Linux `pwritev2(2)` `RWF_DSYNC`), leaving any prior unflushed writes in `pending_meta`
    /// volatile so a missing whole-file barrier drops them on power cut.
    fn sync_range_durable(
        &mut self,
        file_off: u64,
        arena_start: usize,
        write_bytes: usize,
    ) -> std::result::Result<(), IoRingError> {
        if write_bytes == 0 {
            return self.sync_durable();
        }
        let end = arena_start
            .checked_add(write_bytes)
            .ok_or(IoRingError::OffsetOverflow)?;
        let bytes = self
            .pending_arena
            .get(arena_start..end)
            .ok_or(IoRingError::OffsetOverflow)?;
        Self::put_slice(&mut self.durable, file_off, bytes)?;
        let _ = self.pending_meta.pop();
        self.pending_arena.truncate(arena_start);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct FaultTrigger {
    remaining_ops: u64,
    stage: FaultStage,
}

/// 100% safe deterministic crash-injecting & probe-failure-injecting [`IoRingBackend`] simulator.
///
/// Supports fault injection at every lifecycle boundary ([`FaultStage`]), 512-byte sector torn
/// writes on power cut, injectable Linux/Windows probe fallback verification (`S6.2.1`), staged
/// in-flight bank-growth testing (`S6.2.3`), and zero-allocation steady-state I/O.
pub struct SimulatedIoRing {
    files: Vec<SimFile>,
    slabs: SlabBankRegistry,
    config: IoRingConfig,
    caps: BackendCapabilities,
    seed: u64,
    queued: VecDeque<QueuedOp>,
    in_flight: VecDeque<QueuedOp>,
    ready: VecDeque<IoCompletion>,
    scratch: Box<[u8]>,
    fault: Option<FaultTrigger>,
    crashed: bool,
    stream_writes: [u64; WRITE_STREAM_HINT_COUNT],
    sync_count: u64,
    barrier_counts: BarrierCounts,
    torn_write_count: u64,
    wake: SimulatedWake,
}

impl SimulatedIoRing {
    /// Opens a deterministic simulator with native capabilities (`registered_buffers = true`,
    /// `fdp_hints = config.enable_fdp_hints`, `native_ring = true`).
    pub fn open(
        file_count: u16,
        config: IoRingConfig,
        seed: u64,
        budget: Option<Arc<dyn memory::Source>>,
    ) -> Result<Self> {
        Self::open_with_probe(file_count, config, seed, budget, ProbeOverride::Auto)
    }

    /// Opens a deterministic simulator with an explicit [`ProbeOverride`] to test seccomp /
    /// pre-Win11 automatic fallback transitions (`S6.2.1`).
    pub fn open_with_probe(
        file_count: u16,
        config: IoRingConfig,
        seed: u64,
        budget: Option<Arc<dyn memory::Source>>,
        probe: ProbeOverride,
    ) -> Result<Self> {
        config.validate()?;
        if file_count == 0 || file_count > config.max_files {
            return Err(IoRingError::InvalidArgument {
                reason: "file_count must be in 1..=max_files",
            }
            .into());
        }
        let slabs = SlabBankRegistry::new(config.max_slab_banks, config.alignment_bytes, budget)?;
        let qcap = usize::try_from(config.queue_depth).map_err(|_| LimboError::IntegerOverflow)?;
        let mut queued = VecDeque::new();
        queued
            .try_reserve_exact(qcap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut in_flight = VecDeque::new();
        in_flight
            .try_reserve_exact(qcap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut ready = VecDeque::new();
        ready
            .try_reserve_exact(qcap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut scratch = Vec::new();
        scratch
            .try_reserve_exact(config.alignment_bytes)
            .map_err(|_| LimboError::OutOfMemory)?;
        scratch.resize(config.alignment_bytes, 0u8);

        let mut files = Vec::new();
        files
            .try_reserve_exact(usize::from(file_count))
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..file_count {
            let mut f = SimFile::default();
            // Pre-reserve one page of pending arena capacity per file for zero-alloc steady state.
            f.pending_arena
                .try_reserve(config.alignment_bytes)
                .map_err(|_| LimboError::OutOfMemory)?;
            f.pending_meta
                .try_reserve(qcap)
                .map_err(|_| LimboError::OutOfMemory)?;
            files.push(f);
        }

        let caps = match probe {
            ProbeOverride::Auto => BackendCapabilities {
                registered_buffers: true,
                fdp_hints: config.enable_fdp_hints,
                native_ring: true,
                fallback_reason: None,
            },
            ProbeOverride::ForceFailure(failure) => BackendCapabilities {
                registered_buffers: false,
                fdp_hints: false,
                native_ring: false,
                fallback_reason: Some(failure.fallback_reason()),
            },
        };

        Ok(Self {
            files,
            slabs,
            config,
            caps,
            seed: seed | 1,
            queued,
            in_flight,
            ready,
            scratch: scratch.into_boxed_slice(),
            fault: None,
            crashed: false,
            stream_writes: [0; WRITE_STREAM_HINT_COUNT],
            sync_count: 0,
            barrier_counts: BarrierCounts::new(),
            torn_write_count: 0,
            wake: SimulatedWake::new(),
        })
    }

    /// Arms a deterministic fault after `ops` completed/attempted operations at `stage`.
    pub fn inject_fault_after(&mut self, ops: u64, stage: FaultStage) {
        self.fault = Some(FaultTrigger {
            remaining_ops: ops,
            stage,
        });
    }

    /// Disarms any pending fault trigger.
    pub fn clear_fault(&mut self) {
        self.fault = None;
    }

    /// Moves all queued ops into the active in-flight queue without completing them yet,
    /// allowing tests (`S6.2.3`) to register new slab banks while bank-0 I/O is actively in flight.
    pub fn stage_in_flight(&mut self) -> usize {
        let mut moved = 0usize;
        while let Some(op) = self.queued.pop_front() {
            self.in_flight.push_back(op);
            moved = moved.saturating_add(1);
        }
        moved
    }

    /// Simulates an abrupt power cut: every file reverts to its last synced `durable` image plus
    /// none, all, or a 512-byte sector-aligned prefix of each un-synced pending write.
    /// Clears any crashed state and drains unacknowledged in-flight/queued operations.
    pub fn power_cut(&mut self) -> Result<()> {
        while let Some(op) = self.queued.pop_front() {
            self.slabs.end_in_flight(op.slice.buf_idx);
        }
        while let Some(op) = self.in_flight.pop_front() {
            self.slabs.end_in_flight(op.slice.buf_idx);
        }
        self.ready.clear();

        let mut prng = self.seed;
        let mut next_u64 = || {
            prng ^= prng.wrapping_shl(13);
            prng ^= prng.wrapping_shr(7);
            prng ^= prng.wrapping_shl(17);
            prng
        };

        let mut torn_here = 0u64;
        for file in &mut self.files {
            let mut image = file.durable.clone();
            for meta in &file.pending_meta {
                match *meta {
                    SimPendingOp::Write {
                        file_off,
                        arena_start,
                        arena_len,
                    } => {
                        let end = arena_start.saturating_add(arena_len);
                        let data = file.pending_arena.get(arena_start..end).unwrap_or(&[]);
                        let sectors = data.len().div_ceil(LOGICAL_SECTOR_BYTES);
                        let mode = next_u64().checked_rem(3).unwrap_or(0);
                        let kept_sectors = match mode {
                            0 => 0,
                            1 => sectors,
                            _ => {
                                let span = u64::try_from(sectors.saturating_add(1)).unwrap_or(1);
                                let raw = next_u64().checked_rem(span).unwrap_or(0);
                                usize::try_from(raw).unwrap_or(0)
                            }
                        };
                        let kept_bytes = kept_sectors
                            .saturating_mul(LOGICAL_SECTOR_BYTES)
                            .min(data.len());
                        if kept_bytes > 0 && kept_bytes < data.len() {
                            torn_here = torn_here.saturating_add(1);
                        }
                        if kept_bytes > 0 {
                            let prefix = data.get(..kept_bytes).unwrap_or(&[]);
                            SimFile::put_slice(&mut image, file_off, prefix)?;
                        }
                    }
                    SimPendingOp::Truncate { len } => {
                        if next_u64().is_multiple_of(2) {
                            let cut =
                                usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?;
                            image.truncate(cut);
                        }
                    }
                }
            }
            file.durable = image.clone();
            file.volatile = image;
            file.pending_arena.clear();
            file.pending_meta.clear();
        }
        self.seed = prng | 1;
        self.torn_write_count = self.torn_write_count.saturating_add(torn_here);
        self.crashed = false;
        self.fault = None;
        Ok(())
    }

    /// Current volatile byte length of simulated file `file_idx`.
    pub(crate) fn file_len(&self, file_idx: u16) -> Result<u64> {
        if self.crashed {
            return Err(IoRingError::FaultInjected {
                stage: FaultStage::Submission,
            }
            .into());
        }
        let file = self
            .files
            .get(usize::from(file_idx))
            .ok_or(IoRingError::InvalidFile { file_idx })?;
        u64::try_from(file.volatile.len()).map_err(|_| LimboError::IntegerOverflow)
    }

    /// Truncates simulated file `file_idx` to `len` bytes (durable once synced; randomly kept or
    /// dropped on [`Self::power_cut`]).
    pub(crate) fn truncate_file(&mut self, file_idx: u16, len: u64) -> Result<()> {
        if self.crashed {
            return Err(IoRingError::FaultInjected {
                stage: FaultStage::Submission,
            }
            .into());
        }
        let cut = usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?;
        let file = self
            .files
            .get_mut(usize::from(file_idx))
            .ok_or(IoRingError::InvalidFile { file_idx })?;
        file.volatile.truncate(cut);
        file.pending_meta.push(SimPendingOp::Truncate { len });
        Ok(())
    }

    /// Resets crashed/fault state without losing unflushed volatile OS page cache.
    #[cfg(test)]
    pub(crate) fn restart_process(&mut self) {
        self.crashed = false;
        self.fault = None;
    }

    /// Inspects the durable byte image of simulated file `file_idx`.
    #[must_use]
    pub fn durable_image(&self, file_idx: u16) -> Option<&[u8]> {
        self.files
            .get(usize::from(file_idx))
            .map(|f| f.durable.as_slice())
    }

    /// Number of writes submitted with NVMe FDP placement hint `hint`.
    #[must_use]
    pub fn stream_write_count(&self, hint: WriteStreamHint) -> u64 {
        self.stream_writes.get(hint.index()).copied().unwrap_or(0)
    }

    /// Total durability sync barriers executed.
    #[must_use]
    pub const fn sync_count(&self) -> u64 {
        self.sync_count
    }

    /// Breakdown of executed durability barriers by [`BarrierKind`].
    #[must_use]
    pub const fn barrier_counts(&self) -> BarrierCounts {
        self.barrier_counts
    }

    /// Total partial-sector torn writes injected across power cuts.
    #[must_use]
    pub const fn torn_write_count(&self) -> u64 {
        self.torn_write_count
    }

    /// Deterministic wakeup telemetry handle.
    #[must_use]
    pub const fn wake(&self) -> &SimulatedWake {
        &self.wake
    }

    fn pending_total(&self) -> usize {
        self.queued
            .len()
            .saturating_add(self.in_flight.len())
            .saturating_add(self.ready.len())
    }

    fn next_rand(&mut self) -> u64 {
        self.seed ^= self.seed.wrapping_shl(13);
        self.seed ^= self.seed.wrapping_shr(7);
        self.seed ^= self.seed.wrapping_shl(17);
        self.seed
    }

    fn consume_fault_for(&mut self, stage: FaultStage) -> bool {
        if self.crashed {
            return true;
        }
        let Some(trigger) = self.fault.as_mut() else {
            return false;
        };
        if trigger.stage != stage {
            return false;
        }
        if trigger.remaining_ops == 0 {
            self.crashed = true;
            return true;
        }
        trigger.remaining_ops = trigger.remaining_ops.saturating_sub(1);
        false
    }

    fn execute_one(&mut self, op: QueuedOp) -> IoCompletion {
        let total = usize::try_from(op.slice.len).unwrap_or(0);
        let chunk_cap = self.scratch.len().max(1);
        match op.kind {
            QueuedOpKind::Read => {
                if self.crashed {
                    return IoCompletion::failed(
                        op.token,
                        IoRingError::FaultInjected {
                            stage: FaultStage::Submission,
                        },
                    );
                }
                let Some(file) = self.files.get(usize::from(op.slice.file_idx)) else {
                    return IoCompletion::failed(
                        op.token,
                        IoRingError::InvalidFile {
                            file_idx: op.slice.file_idx,
                        },
                    );
                };
                let start = match usize::try_from(op.file_off) {
                    Ok(s) => s,
                    Err(_) => return IoCompletion::failed(op.token, IoRingError::OffsetOverflow),
                };
                let available = file.volatile.get(start..).unwrap_or(&[]);
                let to_copy = available.len().min(total);
                let mut done = 0usize;
                while done < to_copy {
                    let step = to_copy.saturating_sub(done).min(chunk_cap);
                    let src_end = done.saturating_add(step);
                    let Some(src) = available.get(done..src_end) else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    let Some(buf_off) = u32::try_from(done)
                        .ok()
                        .and_then(|d| op.slice.buf_offset.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(err) = self.slabs.write_bytes(op.slice.buf_idx, buf_off, src) {
                        return IoCompletion::failed(op.token, err);
                    }
                    done = src_end;
                }
                IoCompletion::ok(op.token, u32::try_from(done).unwrap_or(u32::MAX))
            }
            QueuedOpKind::Write { hint, barrier } => {
                if let Some(counter) = self.stream_writes.get_mut(hint.index()) {
                    *counter = counter.saturating_add(1);
                }
                let fault_before_sync = self.consume_fault_for(FaultStage::WriteBeforeSync);
                let torn_limit = if fault_before_sync && total > LOGICAL_SECTOR_BYTES {
                    let sectors = total.div_ceil(LOGICAL_SECTOR_BYTES);
                    let keep = usize::try_from(
                        self.next_rand()
                            .checked_rem(u64::try_from(sectors).unwrap_or(1))
                            .unwrap_or(0),
                    )
                    .unwrap_or(0);
                    keep.saturating_mul(LOGICAL_SECTOR_BYTES).min(total)
                } else if fault_before_sync {
                    0
                } else {
                    total
                };

                let write_bytes = if fault_before_sync { torn_limit } else { total };
                let Some(file) = self.files.get_mut(usize::from(op.slice.file_idx)) else {
                    return IoCompletion::failed(
                        op.token,
                        IoRingError::InvalidFile {
                            file_idx: op.slice.file_idx,
                        },
                    );
                };

                let arena_start = file.pending_arena.len();
                let mut done = 0usize;
                while done < write_bytes {
                    let step = write_bytes.saturating_sub(done).min(chunk_cap);
                    let Some(buf_off) = u32::try_from(done)
                        .ok()
                        .and_then(|d| op.slice.buf_offset.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    let Some(buf) = self.scratch.get_mut(..step) else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(err) = self.slabs.read_bytes(op.slice.buf_idx, buf_off, buf) {
                        return IoCompletion::failed(op.token, err);
                    }
                    let Some(at) = u64::try_from(done)
                        .ok()
                        .and_then(|d| op.file_off.checked_add(d))
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    if let Err(err) = SimFile::put_slice(&mut file.volatile, at, buf) {
                        return IoCompletion::failed(op.token, err);
                    }
                    file.pending_arena.extend_from_slice(buf);
                    done = done.saturating_add(step);
                }
                if write_bytes > 0 {
                    file.pending_meta.push(SimPendingOp::Write {
                        file_off: op.file_off,
                        arena_start,
                        arena_len: write_bytes,
                    });
                }

                if fault_before_sync {
                    if write_bytes > 0 && write_bytes < total {
                        self.torn_write_count = self.torn_write_count.saturating_add(1);
                    }
                    return IoCompletion::failed(
                        op.token,
                        IoRingError::FaultInjected {
                            stage: FaultStage::WriteBeforeSync,
                        },
                    );
                }

                if let Some(kind) = barrier {
                    if self.consume_fault_for(FaultStage::SyncBarrier) {
                        return IoCompletion::failed(
                            op.token,
                            IoRingError::FaultInjected {
                                stage: FaultStage::SyncBarrier,
                            },
                        );
                    }
                    if let Some(file_again) = self.files.get_mut(usize::from(op.slice.file_idx)) {
                        let res = match kind {
                            BarrierKind::FullMetadata | BarrierKind::WholeFileData => {
                                file_again.sync_durable()
                            }
                            BarrierKind::InPlaceDataSync => {
                                file_again.sync_range_durable(op.file_off, arena_start, write_bytes)
                            }
                        };
                        if let Err(err) = res {
                            return IoCompletion::failed(op.token, err);
                        }
                    }
                    self.sync_count = self.sync_count.saturating_add(1);
                    self.barrier_counts.record(kind);
                }

                if self.consume_fault_for(FaultStage::CompletionDelivery) {
                    return IoCompletion::failed(
                        op.token,
                        IoRingError::FaultInjected {
                            stage: FaultStage::CompletionDelivery,
                        },
                    );
                }

                IoCompletion::ok(op.token, u32::try_from(total).unwrap_or(u32::MAX))
            }
        }
    }
}

impl IoRingBackend for SimulatedIoRing {
    fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()> {
        validate_submission(self.files.len(), &self.slabs, file_off, dst)?;
        if self.consume_fault_for(FaultStage::Submission) {
            return Err(IoRingError::FaultInjected {
                stage: FaultStage::Submission,
            }
            .into());
        }
        if self.pending_total() >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX) {
            return Err(IoRingError::QueueFull {
                capacity: self.config.queue_depth,
            }
            .into());
        }
        let _ = self.slabs.begin_in_flight(dst.buf_idx)?;
        self.queued.push_back(QueuedOp {
            token,
            file_off,
            slice: dst,
            kind: QueuedOpKind::Read,
        });
        Ok(())
    }

    fn submit_write_with_barrier(
        &mut self,
        token: u32,
        file_off: u64,
        src: RegisteredSlice,
        hint: WriteStreamHint,
        barrier: Option<BarrierKind>,
    ) -> Result<()> {
        validate_submission(self.files.len(), &self.slabs, file_off, src)?;
        if self.consume_fault_for(FaultStage::Submission) {
            return Err(IoRingError::FaultInjected {
                stage: FaultStage::Submission,
            }
            .into());
        }
        if self.pending_total() >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX) {
            return Err(IoRingError::QueueFull {
                capacity: self.config.queue_depth,
            }
            .into());
        }
        let _ = self.slabs.begin_in_flight(src.buf_idx)?;
        self.queued.push_back(QueuedOp {
            token,
            file_off,
            slice: src,
            kind: QueuedOpKind::Write { hint, barrier },
        });
        Ok(())
    }

    fn flush_and_wait(&mut self, min_complete: usize, out: &mut [IoCompletion]) -> Result<usize> {
        let _ = self.stage_in_flight();
        if min_complete == 0 && out.is_empty() {
            return Ok(0);
        }
        let target = if min_complete == 0 {
            self.in_flight.len()
        } else {
            min_complete.min(out.len())
        };
        let to_run = self.in_flight.len().max(target).min(self.in_flight.len());
        let mut completed_now = 0usize;
        while completed_now < to_run {
            let Some(op) = self.in_flight.pop_front() else {
                break;
            };
            let completion = self.execute_one(op);
            self.slabs.end_in_flight(op.slice.buf_idx);
            self.ready.push_back(completion);
            self.wake.wake();
            completed_now = completed_now.saturating_add(1);
        }
        Ok(drain_ready_queue(&mut self.ready, out))
    }

    fn register_slab_bank(&mut self, len: usize) -> Result<u16> {
        self.slabs.register_bank(len)
    }

    fn capabilities(&self) -> BackendCapabilities {
        self.caps
    }

    fn slab_registry(&self) -> &SlabBankRegistry {
        &self.slabs
    }

    fn barrier_counts(&self) -> BarrierCounts {
        self.barrier_counts
    }
}

#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", feature = "io_uring"),
    target_os = "windows"
))]
enum NativeOpenError {
    Fallback {
        files: Vec<std::fs::File>,
        failure: NativeProbeFailure,
    },
    Fatal(LimboError),
}

#[cfg(target_os = "macos")]
mod macos_kqueue {
    use super::{
        validate_submission, BackendCapabilities, BarrierCounts, BarrierKind, CompletionWake,
        IoCompletion, IoRingBackend, IoRingConfig, IoRingError, QueuedOp, QueuedOpKind,
        RegisteredSlice, SlabBankRegistry, SyncMode, WakeKind, WriteStreamHint,
    };
    use crate::error::LimboError;
    use crate::storage::versioned::memory;
    use crate::sync::atomic::{
        self, AtomicBool, AtomicI32, AtomicU16, AtomicU32, AtomicU64, AtomicU8, AtomicUsize,
        Ordering,
    };
    use crate::sync::{Arc, OnceLock};
    use crate::Result;
    use std::collections::VecDeque;
    use std::os::fd::{AsRawFd, RawFd};
    use std::thread;

    /// Explicit per-channel worker scheduling states (`no-implicit-states`) ensuring at most one
    /// [`MacOsIoPool`] worker drains a channel's SPSC queues at any instant.
    const STATE_IDLE: u8 = 0;
    const STATE_QUEUED: u8 = 1;
    const STATE_RUNNING: u8 = 2;
    const STATE_RUNNING_AGAIN: u8 = 3;

    const EVFILT_USER_IDENT: usize = 1;
    /// Darwin limits single `pread`/`pwrite` length to `INT_MAX` (`i32::MAX`).
    const DARWIN_MAX_RW_CHUNK: usize = i32::MAX as usize;

    const OP_NAMES: [&str; 6] = [
        "pread",
        "pwrite",
        "F_FULLFSYNC",
        "F_BARRIERFSYNC",
        "F_NOCACHE",
        "kqueue",
    ];

    const fn op_name_id(name: &str) -> u8 {
        match name.as_bytes() {
            b"pread" => 0,
            b"pwrite" => 1,
            b"F_FULLFSYNC" => 2,
            b"F_BARRIERFSYNC" => 3,
            b"F_NOCACHE" => 4,
            _ => 5,
        }
    }

    fn op_name_from_id(id: u8) -> &'static str {
        OP_NAMES.get(usize::from(id)).copied().unwrap_or("io_ring")
    }

    /// Cache-line padded index preventing false sharing across Apple Silicon 128 B cache lines.
    #[repr(align(128))]
    struct PaddedAtomicUsize(AtomicUsize);

    impl PaddedAtomicUsize {
        const fn new(v: usize) -> Self {
            Self(AtomicUsize::new(v))
        }
    }

    pub(super) fn sync_fd(fd: RawFd, mode: SyncMode) -> std::result::Result<(), IoRingError> {
        let cmd = match mode {
            SyncMode::FullDurability => libc::F_FULLFSYNC,
            SyncMode::Barrier => libc::F_BARRIERFSYNC,
        };
        let op = match mode {
            SyncMode::FullDurability => "F_FULLFSYNC",
            SyncMode::Barrier => "F_BARRIERFSYNC",
        };
        loop {
            // SAFETY: `fd` is an open file descriptor owned by `std::fs::File`; `F_FULLFSYNC` and
            // `F_BARRIERFSYNC` take no pointer argument.
            let rc = unsafe { libc::fcntl(fd, cmd) };
            if rc != -1 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(IoRingError::Os {
                op,
                code: err.raw_os_error().unwrap_or(-1),
            });
        }
    }

    fn apply_nocache(fd: RawFd) -> std::result::Result<(), IoRingError> {
        // SAFETY: `fd` is an open file descriptor owned by `std::fs::File`; `F_NOCACHE` takes an
        // integer flag (`1` to disable unified buffer cache).
        let rc = unsafe { libc::fcntl(fd, libc::F_NOCACHE, 1 as libc::c_int) };
        if rc == -1 {
            let err = std::io::Error::last_os_error();
            return Err(IoRingError::Os {
                op: "F_NOCACHE",
                code: err.raw_os_error().unwrap_or(-1),
            });
        }
        Ok(())
    }

    /// Event-driven macOS `kqueue` `EVFILT_USER` wakeup (zero polling, zero sleeps).
    pub struct KqueueUserWake {
        kq: RawFd,
        epoch: AtomicU64,
        waiters: AtomicUsize,
        triggers: AtomicU64,
        waits: AtomicU64,
    }

    impl KqueueUserWake {
        /// Opens a `kqueue` descriptor and registers one edge-cleared `EVFILT_USER` event.
        pub fn new() -> Result<Self> {
            // SAFETY: `kqueue()` takes no arguments and returns a fresh fd or `-1`.
            let kq = unsafe { libc::kqueue() };
            if kq < 0 {
                let err = std::io::Error::last_os_error();
                return Err(LimboError::IoBackendUnavailable(format!(
                    "macos kqueue: {err}"
                )));
            }
            let register = libc::kevent {
                ident: EVFILT_USER_IDENT,
                filter: libc::EVFILT_USER,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: libc::NOTE_FFNOP,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            // SAFETY: `kq` is a live kqueue fd and `register` is a valid single `kevent` struct.
            let rc = unsafe {
                libc::kevent(
                    kq,
                    &raw const register,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            };
            if rc < 0 {
                let err = std::io::Error::last_os_error();
                // SAFETY: `kq` is valid and owned solely by this constructor on error exit.
                let _ = unsafe { libc::close(kq) };
                return Err(LimboError::IoBackendUnavailable(format!(
                    "macos kevent(EVFILT_USER): {err}"
                )));
            }
            Ok(Self {
                kq,
                epoch: AtomicU64::new(0),
                waiters: AtomicUsize::new(0),
                triggers: AtomicU64::new(0),
                waits: AtomicU64::new(0),
            })
        }

        /// Number of `EVFILT_USER` `NOTE_TRIGGER` syscalls issued to wake a parked waiter.
        #[must_use]
        pub fn kqueue_triggers(&self) -> u64 {
            self.triggers.load(Ordering::Acquire)
        }

        /// Number of blocking `kevent()` waits performed by consumers.
        #[must_use]
        pub fn kqueue_waits(&self) -> u64 {
            self.waits.load(Ordering::Acquire)
        }

        fn trigger_user_event(&self) -> std::result::Result<(), IoRingError> {
            let trigger = libc::kevent {
                ident: EVFILT_USER_IDENT,
                filter: libc::EVFILT_USER,
                flags: 0,
                fflags: libc::NOTE_TRIGGER,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            loop {
                // SAFETY: `self.kq` remains open for `&self`'s lifetime and `trigger` is a valid
                // `kevent` descriptor; `kevent` writes nothing through `trigger`.
                let rc = unsafe {
                    libc::kevent(
                        self.kq,
                        &raw const trigger,
                        1,
                        std::ptr::null_mut(),
                        0,
                        std::ptr::null(),
                    )
                };
                if rc >= 0 {
                    self.triggers.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(IoRingError::Os {
                    op: "kevent",
                    code: err.raw_os_error().unwrap_or(-1),
                });
            }
        }
    }

    impl Drop for KqueueUserWake {
        fn drop(&mut self) {
            // SAFETY: `self.kq` is owned exclusively by `KqueueUserWake` and closed once on drop.
            let _ = unsafe { libc::close(self.kq) };
        }
    }

    impl CompletionWake for KqueueUserWake {
        fn kind(&self) -> WakeKind {
            WakeKind::MacOsKqueueUser
        }

        fn epoch(&self) -> u64 {
            self.epoch.load(Ordering::Acquire)
        }

        fn wake(&self) -> u64 {
            let next = self.epoch.fetch_add(1, Ordering::Release).wrapping_add(1);
            atomic::fence(Ordering::SeqCst);
            if self.waiters.load(Ordering::Relaxed) != 0 {
                let _ = self.trigger_user_event();
            }
            next
        }

        fn wait_since(&self, seen_epoch: u64) -> std::result::Result<u64, IoRingError> {
            let cur = self.epoch.load(Ordering::Acquire);
            if cur != seen_epoch {
                return Ok(cur);
            }
            self.waiters.fetch_add(1, Ordering::Relaxed);
            atomic::fence(Ordering::SeqCst);
            let mut out = libc::kevent {
                ident: 0,
                filter: 0,
                flags: 0,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            let observed = loop {
                let now = self.epoch.load(Ordering::Acquire);
                if now != seen_epoch {
                    break Ok(now);
                }
                self.waits.fetch_add(1, Ordering::Relaxed);
                // SAFETY: `self.kq` is open, `out` points to live writable storage for 1 event,
                // and `timeout == NULL` blocks event-driven without polling until `EVFILT_USER`.
                let rc = unsafe {
                    libc::kevent(
                        self.kq,
                        std::ptr::null(),
                        0,
                        &raw mut out,
                        1,
                        std::ptr::null(),
                    )
                };
                if rc < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    break Err(IoRingError::Os {
                        op: "kevent",
                        code: err.raw_os_error().unwrap_or(-1),
                    });
                }
            };
            let prev = self.waiters.fetch_sub(1, Ordering::Release);
            if prev > 1 {
                let _ = self.trigger_user_event();
            }
            observed
        }
    }

    struct AtomicSubmitSlot {
        token: AtomicU32,
        file_idx: AtomicU16,
        buf_idx: AtomicU16,
        buf_offset: AtomicU32,
        len: AtomicU32,
        file_off: AtomicU64,
        flags: AtomicU8,
    }

    impl AtomicSubmitSlot {
        const fn new() -> Self {
            Self {
                token: AtomicU32::new(0),
                file_idx: AtomicU16::new(0),
                buf_idx: AtomicU16::new(0),
                buf_offset: AtomicU32::new(0),
                len: AtomicU32::new(0),
                file_off: AtomicU64::new(0),
                flags: AtomicU8::new(0),
            }
        }

        fn store(&self, op: QueuedOp) {
            self.token.store(op.token, Ordering::Relaxed);
            self.file_idx.store(op.slice.file_idx, Ordering::Relaxed);
            self.buf_idx.store(op.slice.buf_idx, Ordering::Relaxed);
            self.buf_offset
                .store(op.slice.buf_offset, Ordering::Relaxed);
            self.len.store(op.slice.len, Ordering::Relaxed);
            self.file_off.store(op.file_off, Ordering::Relaxed);
            let flags = match op.kind {
                QueuedOpKind::Read => 0u8,
                QueuedOpKind::Write { hint, barrier } => {
                    let sync_bit = if barrier.is_some() { 0b10u8 } else { 0u8 };
                    let hint_bits = (hint as u8) << 2;
                    0b1u8 | sync_bit | hint_bits
                }
            };
            self.flags.store(flags, Ordering::Relaxed);
        }

        fn load(&self) -> QueuedOp {
            let flags = self.flags.load(Ordering::Relaxed);
            let kind = if (flags & 0b1u8) == 0 {
                QueuedOpKind::Read
            } else {
                // macOS always executes full `F_FULLFSYNC` under `SyncMode::FullDurability`.
                let barrier = if (flags & 0b10u8) != 0 {
                    Some(BarrierKind::FullMetadata)
                } else {
                    None
                };
                let hint = WriteStreamHint::from_bits((flags >> 2) & 0b11u8);
                QueuedOpKind::Write { hint, barrier }
            };
            QueuedOp {
                token: self.token.load(Ordering::Relaxed),
                file_off: self.file_off.load(Ordering::Relaxed),
                slice: RegisteredSlice {
                    file_idx: self.file_idx.load(Ordering::Relaxed),
                    buf_idx: self.buf_idx.load(Ordering::Relaxed),
                    buf_offset: self.buf_offset.load(Ordering::Relaxed),
                    len: self.len.load(Ordering::Relaxed),
                },
                kind,
            }
        }
    }

    struct SubmitSpsc {
        slots: Box<[AtomicSubmitSlot]>,
        mask: usize,
        head: PaddedAtomicUsize,
        tail: PaddedAtomicUsize,
    }

    impl SubmitSpsc {
        fn new(capacity: usize) -> Result<Self> {
            let cap = capacity
                .checked_next_power_of_two()
                .ok_or(LimboError::IntegerOverflow)?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(cap)
                .map_err(|_| LimboError::OutOfMemory)?;
            slots.resize_with(cap, AtomicSubmitSlot::new);
            Ok(Self {
                slots: slots.into_boxed_slice(),
                mask: cap.saturating_sub(1),
                head: PaddedAtomicUsize::new(0),
                tail: PaddedAtomicUsize::new(0),
            })
        }

        fn try_push(&self, op: QueuedOp) -> bool {
            let tail = self.tail.0.load(Ordering::Relaxed);
            let head = self.head.0.load(Ordering::Acquire);
            if tail.wrapping_sub(head) >= self.slots.len() {
                return false;
            }
            let Some(slot) = self.slots.get(tail & self.mask) else {
                return false;
            };
            slot.store(op);
            self.tail.0.store(tail.wrapping_add(1), Ordering::Release);
            true
        }

        fn try_pop(&self) -> Option<QueuedOp> {
            let head = self.head.0.load(Ordering::Relaxed);
            let tail = self.tail.0.load(Ordering::Acquire);
            if head == tail {
                return None;
            }
            let slot = self.slots.get(head & self.mask)?;
            let op = slot.load();
            self.head.0.store(head.wrapping_add(1), Ordering::Release);
            Some(op)
        }
    }

    struct AtomicCompletionSlot {
        token: AtomicU32,
        bytes: AtomicU32,
        buf_idx: AtomicU16,
        err_tag: AtomicU8,
        err_op_id: AtomicU8,
        err_code: AtomicI32,
    }

    impl AtomicCompletionSlot {
        const fn new() -> Self {
            Self {
                token: AtomicU32::new(0),
                bytes: AtomicU32::new(0),
                buf_idx: AtomicU16::new(0),
                err_tag: AtomicU8::new(0),
                err_op_id: AtomicU8::new(0),
                err_code: AtomicI32::new(0),
            }
        }

        fn store(&self, c: IoCompletion, buf_idx: u16) {
            self.token.store(c.token, Ordering::Relaxed);
            self.bytes.store(c.bytes, Ordering::Relaxed);
            self.buf_idx.store(buf_idx, Ordering::Relaxed);
            match c.err {
                None => {
                    self.err_tag.store(0, Ordering::Relaxed);
                    self.err_op_id.store(0, Ordering::Relaxed);
                    self.err_code.store(0, Ordering::Relaxed);
                }
                Some(IoRingError::Os { op, code }) => {
                    self.err_tag.store(1, Ordering::Relaxed);
                    self.err_op_id.store(op_name_id(op), Ordering::Relaxed);
                    self.err_code.store(code, Ordering::Relaxed);
                }
                Some(IoRingError::WriteZero) => {
                    self.err_tag.store(2, Ordering::Relaxed);
                    self.err_op_id.store(0, Ordering::Relaxed);
                    self.err_code.store(0, Ordering::Relaxed);
                }
                Some(IoRingError::OffsetOverflow) => {
                    self.err_tag.store(3, Ordering::Relaxed);
                    self.err_op_id.store(0, Ordering::Relaxed);
                    self.err_code.store(0, Ordering::Relaxed);
                }
                Some(IoRingError::InvalidFile { file_idx }) => {
                    self.err_tag.store(4, Ordering::Relaxed);
                    self.err_op_id.store(0, Ordering::Relaxed);
                    self.err_code.store(i32::from(file_idx), Ordering::Relaxed);
                }
                Some(IoRingError::InvalidBank { buf_idx: b }) => {
                    self.err_tag.store(5, Ordering::Relaxed);
                    self.err_op_id.store(0, Ordering::Relaxed);
                    self.err_code.store(i32::from(b), Ordering::Relaxed);
                }
                Some(_) => {
                    self.err_tag.store(6, Ordering::Relaxed);
                    self.err_op_id.store(0, Ordering::Relaxed);
                    self.err_code.store(0, Ordering::Relaxed);
                }
            }
        }

        fn load(&self) -> (IoCompletion, u16) {
            let token = self.token.load(Ordering::Relaxed);
            let bytes = self.bytes.load(Ordering::Relaxed);
            let buf_idx = self.buf_idx.load(Ordering::Relaxed);
            let err = match self.err_tag.load(Ordering::Relaxed) {
                0 => None,
                1 => Some(IoRingError::Os {
                    op: op_name_from_id(self.err_op_id.load(Ordering::Relaxed)),
                    code: self.err_code.load(Ordering::Relaxed),
                }),
                2 => Some(IoRingError::WriteZero),
                3 => Some(IoRingError::OffsetOverflow),
                4 => Some(IoRingError::InvalidFile {
                    file_idx: u16::try_from(self.err_code.load(Ordering::Relaxed)).unwrap_or(0),
                }),
                5 => Some(IoRingError::InvalidBank {
                    buf_idx: u16::try_from(self.err_code.load(Ordering::Relaxed)).unwrap_or(0),
                }),
                _ => Some(IoRingError::BackendLost {
                    reason: "macos io worker error",
                }),
            };
            (IoCompletion { token, bytes, err }, buf_idx)
        }
    }

    struct CompletionSpsc {
        slots: Box<[AtomicCompletionSlot]>,
        mask: usize,
        head: PaddedAtomicUsize,
        tail: PaddedAtomicUsize,
    }

    impl CompletionSpsc {
        fn new(capacity: usize) -> Result<Self> {
            let cap = capacity
                .checked_next_power_of_two()
                .ok_or(LimboError::IntegerOverflow)?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(cap)
                .map_err(|_| LimboError::OutOfMemory)?;
            slots.resize_with(cap, AtomicCompletionSlot::new);
            Ok(Self {
                slots: slots.into_boxed_slice(),
                mask: cap.saturating_sub(1),
                head: PaddedAtomicUsize::new(0),
                tail: PaddedAtomicUsize::new(0),
            })
        }

        fn try_push(&self, c: IoCompletion, buf_idx: u16) -> bool {
            let tail = self.tail.0.load(Ordering::Relaxed);
            let head = self.head.0.load(Ordering::Acquire);
            if tail.wrapping_sub(head) >= self.slots.len() {
                return false;
            }
            let Some(slot) = self.slots.get(tail & self.mask) else {
                return false;
            };
            slot.store(c, buf_idx);
            self.tail.0.store(tail.wrapping_add(1), Ordering::Release);
            true
        }

        fn try_pop(&self) -> Option<(IoCompletion, u16)> {
            let head = self.head.0.load(Ordering::Relaxed);
            let tail = self.tail.0.load(Ordering::Acquire);
            if head == tail {
                return None;
            }
            let slot = self.slots.get(head & self.mask)?;
            let item = slot.load();
            self.head.0.store(head.wrapping_add(1), Ordering::Release);
            Some(item)
        }
    }

    struct DropWait {
        shutdown: AtomicBool,
        mu: parking_lot::Mutex<()>,
        cv: parking_lot::Condvar,
    }

    impl DropWait {
        const fn new() -> Self {
            Self {
                shutdown: AtomicBool::new(false),
                mu: parking_lot::Mutex::new(()),
                cv: parking_lot::Condvar::new(),
            }
        }
    }

    struct SharedWorkerState {
        files: Box<[std::fs::File]>,
        slabs: SlabBankRegistry,
        sq: SubmitSpsc,
        cq: CompletionSpsc,
        cq_wake: KqueueUserWake,
        sync_mode: SyncMode,
        full_metadata_barriers: AtomicU64,
        worker_state: AtomicU8,
        drop_wait: Arc<DropWait>,
    }

    fn worker_execute(shared: &SharedWorkerState, op: QueuedOp) -> IoCompletion {
        let Some(file) = shared.files.get(usize::from(op.slice.file_idx)) else {
            return IoCompletion::failed(
                op.token,
                IoRingError::InvalidFile {
                    file_idx: op.slice.file_idx,
                },
            );
        };
        let Some(bank) = shared.slabs.bank(op.slice.buf_idx) else {
            return IoCompletion::failed(
                op.token,
                IoRingError::InvalidBank {
                    buf_idx: op.slice.buf_idx,
                },
            );
        };
        let base_ptr = match bank.subslice_mut_ptr(op.slice.buf_offset, op.slice.len) {
            Ok(p) => p,
            Err(err) => return IoCompletion::failed(op.token, err),
        };
        let total = usize::try_from(op.slice.len).unwrap_or(0);
        let fd = file.as_raw_fd();

        match op.kind {
            QueuedOpKind::Read => {
                let mut done = 0usize;
                while done < total {
                    let step = total.saturating_sub(done).min(DARWIN_MAX_RW_CHUNK);
                    let Some(at) = u64::try_from(done)
                        .ok()
                        .and_then(|d| op.file_off.checked_add(d))
                        .and_then(|o| libc::off_t::try_from(o).ok())
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    // SAFETY: `base_ptr` points to the validated `[buf_offset .. buf_offset + total)`
                    // subslice of a pinned `Box<[AtomicU8]>` bank kept alive by `Arc<SharedWorkerState>`
                    // until the worker exits; `done + step <= total`.
                    let dst_ptr = unsafe { base_ptr.add(done) }.cast::<libc::c_void>();
                    // SAFETY: `fd` is owned by `shared.files` for the worker's entire lifetime;
                    // `dst_ptr` is valid and writable for `step` bytes.
                    let rc = unsafe { libc::pread(fd, dst_ptr, step, at) };
                    if rc < 0 {
                        let err = std::io::Error::last_os_error();
                        if err.kind() == std::io::ErrorKind::Interrupted {
                            continue;
                        }
                        return IoCompletion::failed(
                            op.token,
                            IoRingError::Os {
                                op: "pread",
                                code: err.raw_os_error().unwrap_or(-1),
                            },
                        );
                    }
                    let got = usize::try_from(rc).unwrap_or(0);
                    if got == 0 {
                        break;
                    }
                    done = done.saturating_add(got);
                }
                IoCompletion::ok(op.token, u32::try_from(done).unwrap_or(u32::MAX))
            }
            QueuedOpKind::Write { hint: _, barrier } => {
                let mut done = 0usize;
                while done < total {
                    let step = total.saturating_sub(done).min(DARWIN_MAX_RW_CHUNK);
                    let Some(at) = u64::try_from(done)
                        .ok()
                        .and_then(|d| op.file_off.checked_add(d))
                        .and_then(|o| libc::off_t::try_from(o).ok())
                    else {
                        return IoCompletion::failed(op.token, IoRingError::OffsetOverflow);
                    };
                    // SAFETY: `base_ptr` points to the validated `[buf_offset .. buf_offset + total)`
                    // subslice of a pinned `Box<[AtomicU8]>` bank; `done + step <= total`.
                    let src_ptr = unsafe { base_ptr.add(done) }.cast::<libc::c_void>();
                    // SAFETY: `fd` is owned by `shared.files` for the worker's entire lifetime;
                    // `src_ptr` is valid and readable for `step` bytes.
                    let rc = unsafe { libc::pwrite(fd, src_ptr, step, at) };
                    if rc < 0 {
                        let err = std::io::Error::last_os_error();
                        if err.kind() == std::io::ErrorKind::Interrupted {
                            continue;
                        }
                        return IoCompletion::failed(
                            op.token,
                            IoRingError::Os {
                                op: "pwrite",
                                code: err.raw_os_error().unwrap_or(-1),
                            },
                        );
                    }
                    let wrote = usize::try_from(rc).unwrap_or(0);
                    if wrote == 0 {
                        return IoCompletion::failed(op.token, IoRingError::WriteZero);
                    }
                    done = done.saturating_add(wrote);
                }
                if barrier.is_some() {
                    if let Err(err) = sync_fd(fd, shared.sync_mode) {
                        return IoCompletion::failed(op.token, err);
                    }
                    shared
                        .full_metadata_barriers
                        .fetch_add(1, Ordering::Release);
                }
                IoCompletion::ok(op.token, u32::try_from(done).unwrap_or(u32::MAX))
            }
        }
    }

    /// Process-wide lazy bounded macOS async I/O worker pool (`AC-T1.14.8`,
    /// `no-picked-constants`, `event-driven`): spawns `0` threads at startup and scales up to
    /// `available_parallelism()` `amphora-macos-ioring` workers shared across all open
    /// [`MacOsRingBackend`] channels so 256+ active groups stay within `O(cores)` OS threads.
    struct MacOsIoPool {
        state: parking_lot::Mutex<MacOsIoPoolState>,
        cv: parking_lot::Condvar,
        queued: AtomicUsize,
        max_workers: usize,
    }

    struct MacOsIoPoolState {
        queue: VecDeque<Arc<SharedWorkerState>>,
        spawned: usize,
        idle: usize,
    }

    impl MacOsIoPool {
        fn global() -> &'static Self {
            static POOL: OnceLock<MacOsIoPool> = OnceLock::new();
            POOL.get_or_init(|| {
                let max_workers = thread::available_parallelism()
                    .map(std::num::NonZeroUsize::get)
                    .unwrap_or(1);
                MacOsIoPool {
                    state: parking_lot::Mutex::new(MacOsIoPoolState {
                        queue: VecDeque::new(),
                        spawned: 0,
                        idle: 0,
                    }),
                    cv: parking_lot::Condvar::new(),
                    queued: AtomicUsize::new(0),
                    max_workers,
                }
            })
        }

        #[inline]
        fn has_queued(&self) -> bool {
            self.queued.load(Ordering::Relaxed) > 0
        }

        fn enqueue(&'static self, shared: Arc<SharedWorkerState>) -> Result<()> {
            let shared_ptr = Arc::as_ptr(&shared);
            let should_spawn = {
                let mut st = self.state.lock();
                st.queue.push_back(shared);
                self.queued.store(st.queue.len(), Ordering::Relaxed);
                if st.queue.len() > st.idle && st.spawned < self.max_workers {
                    st.spawned = st.spawned.saturating_add(1);
                    true
                } else {
                    false
                }
            };
            if should_spawn {
                let spawn_res = thread::Builder::new()
                    .name("amphora-macos-ioring".into())
                    .spawn(move || self.worker_loop());
                if let Err(err) = spawn_res {
                    let mut st = self.state.lock();
                    st.spawned = st.spawned.saturating_sub(1);
                    if st.spawned == 0 {
                        if let Some(pos) = st
                            .queue
                            .iter()
                            .rposition(|item| Arc::as_ptr(item) == shared_ptr)
                        {
                            if let Some(popped) = st.queue.remove(pos) {
                                popped.worker_state.store(STATE_IDLE, Ordering::SeqCst);
                            }
                        }
                        self.queued.store(st.queue.len(), Ordering::Relaxed);
                        return Err(LimboError::IoBackendUnavailable(format!(
                            "macos io worker: {err}"
                        )));
                    }
                }
            }
            self.cv.notify_one();
            Ok(())
        }

        fn worker_loop(&'static self) {
            loop {
                let shared = {
                    let mut st = self.state.lock();
                    loop {
                        if let Some(item) = st.queue.pop_front() {
                            self.queued.store(st.queue.len(), Ordering::Relaxed);
                            break item;
                        }
                        st.idle = st.idle.saturating_add(1);
                        self.cv.wait(&mut st);
                        st.idle = st.idle.saturating_sub(1);
                    }
                };
                self.run_channel(shared);
            }
        }

        fn run_channel(&'static self, shared: Arc<SharedWorkerState>) {
            shared.worker_state.store(STATE_RUNNING, Ordering::Release);
            loop {
                while let Some(op) = shared.sq.try_pop() {
                    let completion = worker_execute(&shared, op);
                    // `cq` capacity >= `config.queue_depth` and owner caps `in_flight <= queue_depth`.
                    let _ = shared.cq.try_push(completion, op.slice.buf_idx);
                    shared.cq_wake.wake();
                }
                match shared.worker_state.compare_exchange(
                    STATE_RUNNING,
                    STATE_IDLE,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break,
                    Err(STATE_RUNNING_AGAIN) => {
                        if self.has_queued() && !shared.drop_wait.shutdown.load(Ordering::Acquire) {
                            shared.worker_state.store(STATE_QUEUED, Ordering::Release);
                            let _ = self.enqueue(shared);
                            return;
                        }
                        shared.worker_state.store(STATE_RUNNING, Ordering::Release);
                    }
                    Err(_) => break,
                }
            }
            // Drop the worker's `Arc<SharedWorkerState>` before checking `shutdown` (Dekker pair
            // with `MacOsRingBackend::drop`) so all OS file handles close inside `Drop`.
            let wait = Arc::clone(&shared.drop_wait);
            drop(shared);
            atomic::fence(Ordering::SeqCst);
            if wait.shutdown.load(Ordering::SeqCst) {
                let _g = wait.mu.lock();
                wait.cv.notify_all();
            }
        }
    }

    /// Apple Silicon macOS `arm64` registered-buffer [`IoRingBackend`]:
    /// 16 KiB-aligned registered contiguous slab banks, optional `F_NOCACHE`, `F_FULLFSYNC` /
    /// `F_BARRIERFSYNC` durability, lock-free SPSC queues dispatched onto the lazy bounded
    /// [`MacOsIoPool`], and `kqueue` `EVFILT_USER` event-driven completion wakeups (zero polling,
    /// zero hot-path allocs).
    pub struct MacOsRingBackend {
        shared: Arc<SharedWorkerState>,
        config: IoRingConfig,
        in_flight: u32,
        unflushed: u32,
    }

    impl MacOsRingBackend {
        /// Opens the macOS registered-buffer ring backend over `files`.
        pub fn open(
            files: Vec<std::fs::File>,
            config: IoRingConfig,
            budget: Option<Arc<dyn memory::Source>>,
        ) -> Result<Self> {
            match Self::try_open(files, config, budget) {
                Ok(backend) => Ok(backend),
                Err(super::NativeOpenError::Fallback { failure, .. }) => Err(
                    LimboError::IoBackendUnavailable(failure.fallback_reason().into()),
                ),
                Err(super::NativeOpenError::Fatal(err)) => Err(err),
            }
        }

        pub(super) fn try_open(
            files: Vec<std::fs::File>,
            config: IoRingConfig,
            budget: Option<Arc<dyn memory::Source>>,
        ) -> std::result::Result<Self, super::NativeOpenError> {
            config
                .validate()
                .map_err(|e| super::NativeOpenError::Fatal(LimboError::from(e)))?;
            if files.len() > usize::from(config.max_files) {
                return Err(super::NativeOpenError::Fatal(
                    IoRingError::RegistryFull {
                        what: "files",
                        capacity: config.max_files,
                    }
                    .into(),
                ));
            }
            if config.nocache {
                for f in &files {
                    apply_nocache(f.as_raw_fd())
                        .map_err(|e| super::NativeOpenError::Fatal(LimboError::from(e)))?;
                }
            }
            let qcap = usize::try_from(config.queue_depth)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::IntegerOverflow))?;
            let cq_wake = match KqueueUserWake::new() {
                Ok(w) => w,
                Err(_) => {
                    return Err(super::NativeOpenError::Fallback {
                        files,
                        failure: super::NativeProbeFailure::MacOsKqueueUnavailable,
                    });
                }
            };
            let slabs =
                SlabBankRegistry::new(config.max_slab_banks, config.alignment_bytes, budget)
                    .map_err(super::NativeOpenError::Fatal)?;
            let sq = SubmitSpsc::new(qcap).map_err(super::NativeOpenError::Fatal)?;
            let cq = CompletionSpsc::new(qcap).map_err(super::NativeOpenError::Fatal)?;
            let shared = Arc::new(SharedWorkerState {
                files: files.into_boxed_slice(),
                slabs,
                sq,
                cq,
                cq_wake,
                sync_mode: config.sync_mode,
                full_metadata_barriers: AtomicU64::new(0),
                worker_state: AtomicU8::new(STATE_IDLE),
                drop_wait: Arc::new(DropWait::new()),
            });

            Ok(Self {
                shared,
                config,
                in_flight: 0,
                unflushed: 0,
            })
        }

        /// Exposes the `kqueue` `EVFILT_USER` completion wakeup seam.
        #[must_use]
        pub fn wake(&self) -> &KqueueUserWake {
            &self.shared.cq_wake
        }

        fn schedule(&self) -> Result<()> {
            let mut cur = self.shared.worker_state.load(Ordering::Acquire);
            loop {
                match cur {
                    STATE_IDLE => match self.shared.worker_state.compare_exchange_weak(
                        STATE_IDLE,
                        STATE_QUEUED,
                        Ordering::SeqCst,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return MacOsIoPool::global().enqueue(Arc::clone(&self.shared)),
                        Err(next) => cur = next,
                    },
                    STATE_QUEUED | STATE_RUNNING_AGAIN => return Ok(()),
                    STATE_RUNNING => match self.shared.worker_state.compare_exchange_weak(
                        STATE_RUNNING,
                        STATE_RUNNING_AGAIN,
                        Ordering::SeqCst,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Ok(()),
                        Err(next) => cur = next,
                    },
                    _ => return Ok(()),
                }
            }
        }

        fn drain_ready(&mut self, out: &mut [IoCompletion], written: &mut usize) {
            while *written < out.len() {
                let Some((completion, buf_idx)) = self.shared.cq.try_pop() else {
                    break;
                };
                self.shared.slabs.end_in_flight(buf_idx);
                self.in_flight = self.in_flight.saturating_sub(1);
                if let Some(slot) = out.get_mut(*written) {
                    *slot = completion;
                    *written = written.saturating_add(1);
                }
            }
        }
    }

    impl Drop for MacOsRingBackend {
        fn drop(&mut self) {
            let wait = Arc::clone(&self.shared.drop_wait);
            wait.shutdown.store(true, Ordering::SeqCst);
            let mut g = wait.mu.lock();
            while self.shared.worker_state.load(Ordering::SeqCst) != STATE_IDLE
                || Arc::strong_count(&self.shared) > 1
            {
                wait.cv.wait(&mut g);
            }
        }
    }

    impl IoRingBackend for MacOsRingBackend {
        fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()> {
            validate_submission(self.shared.files.len(), &self.shared.slabs, file_off, dst)?;
            if self.in_flight >= self.config.queue_depth {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let _ = self.shared.slabs.begin_in_flight(dst.buf_idx)?;
            let pushed = self.shared.sq.try_push(QueuedOp {
                token,
                file_off,
                slice: dst,
                kind: QueuedOpKind::Read,
            });
            if !pushed {
                self.shared.slabs.end_in_flight(dst.buf_idx);
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            self.in_flight = self.in_flight.saturating_add(1);
            self.unflushed = self.unflushed.saturating_add(1);
            Ok(())
        }

        fn submit_write_with_barrier(
            &mut self,
            token: u32,
            file_off: u64,
            src: RegisteredSlice,
            hint: WriteStreamHint,
            barrier: Option<BarrierKind>,
        ) -> Result<()> {
            validate_submission(self.shared.files.len(), &self.shared.slabs, file_off, src)?;
            if self.in_flight >= self.config.queue_depth {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let _ = self.shared.slabs.begin_in_flight(src.buf_idx)?;
            let pushed = self.shared.sq.try_push(QueuedOp {
                token,
                file_off,
                slice: src,
                kind: QueuedOpKind::Write { hint, barrier },
            });
            if !pushed {
                self.shared.slabs.end_in_flight(src.buf_idx);
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            self.in_flight = self.in_flight.saturating_add(1);
            self.unflushed = self.unflushed.saturating_add(1);
            Ok(())
        }

        fn flush_and_wait(
            &mut self,
            min_complete: usize,
            out: &mut [IoCompletion],
        ) -> Result<usize> {
            if self.unflushed > 0 {
                self.schedule()?;
                self.unflushed = 0;
            }
            if out.is_empty() {
                return Ok(0);
            }
            let in_flight_usize = usize::try_from(self.in_flight).unwrap_or(usize::MAX);
            let target = min_complete.min(out.len()).min(in_flight_usize);
            let mut written = 0usize;
            self.drain_ready(out, &mut written);
            while written < target {
                let seen = self.shared.cq_wake.epoch();
                self.drain_ready(out, &mut written);
                if written >= target {
                    break;
                }
                if let Err(err) = self.shared.cq_wake.wait_since(seen) {
                    self.drain_ready(out, &mut written);
                    if written > 0 {
                        return Ok(written);
                    }
                    return Err(err.into());
                }
                self.drain_ready(out, &mut written);
            }
            Ok(written)
        }

        fn register_slab_bank(&mut self, len: usize) -> Result<u16> {
            self.shared.slabs.register_bank(len)
        }

        fn capabilities(&self) -> BackendCapabilities {
            BackendCapabilities {
                registered_buffers: true,
                fdp_hints: false,
                native_ring: true,
                fallback_reason: None,
            }
        }

        fn slab_registry(&self) -> &SlabBankRegistry {
            &self.shared.slabs
        }

        fn registered_file(&self, file_idx: u16) -> Option<&std::fs::File> {
            self.shared.files.get(usize::from(file_idx))
        }

        fn barrier_counts(&self) -> BarrierCounts {
            BarrierCounts {
                full_metadata: self.shared.full_metadata_barriers.load(Ordering::Acquire),
                whole_file_data: 0,
                in_place_data_sync: 0,
                fallbacks: 0,
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn kqueue_user_wake_wait_since_returns_typed_error_on_bad_fd() {
            let wake = KqueueUserWake {
                kq: -1,
                epoch: AtomicU64::new(0),
                waiters: AtomicUsize::new(0),
                triggers: AtomicU64::new(0),
                waits: AtomicU64::new(0),
            };
            let res = wake.wait_since(0);
            assert_eq!(
                res,
                Err(IoRingError::Os {
                    op: "kevent",
                    code: libc::EBADF,
                })
            );
            assert_eq!(wake.waiters.load(Ordering::Acquire), 0);
        }

        #[test]
        fn flush_and_wait_delivers_drained_completions_before_returning_wait_error() {
            let config = IoRingConfig::for_host(4, 2, 1).expect("valid config");
            let slabs = SlabBankRegistry::new(config.max_slab_banks, config.alignment_bytes, None)
                .expect("slab registry");
            let bank = slabs
                .register_bank(config.alignment_bytes)
                .expect("register bank");
            let _ = slabs.begin_in_flight(bank).expect("begin op 1");
            let _ = slabs.begin_in_flight(bank).expect("begin op 2");
            let sq = SubmitSpsc::new(4).expect("sq");
            let cq = CompletionSpsc::new(4).expect("cq");
            let done_op = IoCompletion::ok(42, 4096);
            assert!(cq.try_push(done_op, bank));

            let shared = Arc::new(SharedWorkerState {
                files: Vec::new().into_boxed_slice(),
                slabs,
                sq,
                cq,
                cq_wake: KqueueUserWake {
                    kq: -1,
                    epoch: AtomicU64::new(0),
                    waiters: AtomicUsize::new(0),
                    triggers: AtomicU64::new(0),
                    waits: AtomicU64::new(0),
                },
                sync_mode: config.sync_mode,
                full_metadata_barriers: AtomicU64::new(0),
                worker_state: AtomicU8::new(STATE_IDLE),
                drop_wait: Arc::new(DropWait::new()),
            });
            let mut backend = MacOsRingBackend {
                shared,
                config,
                in_flight: 2,
                unflushed: 0,
            };

            let mut out = [IoCompletion::ok(0, 0); 4];
            let first = backend.flush_and_wait(2, &mut out);
            assert_eq!(first.expect("drained completion must not be dropped"), 1);
            assert_eq!(out[0], done_op);

            let ebadf = std::io::Error::from_raw_os_error(libc::EBADF).kind();
            let second = backend.flush_and_wait(1, &mut out);
            assert!(
                matches!(
                    second,
                    Err(LimboError::CompletionError(
                        crate::error::CompletionError::IOError(kind, "kevent")
                    )) if kind == ebadf
                ),
                "expected kevent EBADF once no completions remain, got {second:?}"
            );
            backend.shared.slabs.end_in_flight(bank);
        }
    }
}

#[cfg(target_os = "macos")]
pub use macos_kqueue::{KqueueUserWake, MacOsRingBackend};

#[cfg(all(target_os = "linux", feature = "io_uring"))]
mod linux_uring {
    use super::{
        drain_ready_queue, is_linux_rwf_dsync_unsupported, validate_submission,
        BackendCapabilities, BarrierCounts, BarrierKind, IoCompletion, IoRingBackend, IoRingConfig,
        IoRingError, NativeProbeFailure, RegisteredSlice, SlabBankRegistry, WriteStreamHint,
    };
    use crate::error::LimboError;
    use crate::storage::versioned::memory;
    use crate::sync::Arc;
    use crate::Result;
    use io_uring::{opcode, squeue, types, IoUring};
    use smallvec::SmallVec;
    use std::collections::VecDeque;
    use std::os::fd::AsRawFd;

    /// One linked write + fsync pair consumes two SQEs (format invariant matching `uring.rs`).
    const SQES_PER_LINKED_OP: u32 = 2;

    const PHASE_SINGLE: u8 = 0;
    const PHASE_WRITE_LINKED: u8 = 1;
    const PHASE_SYNC_LINKED: u8 = 2;
    const PHASE_DSYNC_SINGLE: u8 = 3;

    #[derive(Clone, Copy)]
    struct WriteSqeSpec {
        file_idx: u16,
        raw_fd: std::os::fd::RawFd,
        ptr: *const u8,
        len: u32,
        buf_idx: u16,
        file_off: u64,
        stream_id: u8,
        rw_flags: i32,
        user_data: u64,
    }

    #[derive(Clone, Copy)]
    struct InFlightSlot {
        token: u32,
        file_idx: u16,
        buf_idx: u16,
        buf_offset: u32,
        file_off: u64,
        expected_len: u32,
        stream_id: u8,
        executed_barrier: Option<BarrierKind>,
        barrier_fell_back: bool,
        write_res: Option<i32>,
        sync_res: Option<i32>,
    }

    fn encode_user_data(slot: u32, phase: u8) -> u64 {
        u64::from(slot).wrapping_shl(8) | u64::from(phase)
    }

    fn decode_user_data(ud: u64) -> (usize, u8) {
        let phase = u8::try_from(ud & 0xFF).unwrap_or(0);
        let slot = usize::try_from(ud.wrapping_shr(8)).unwrap_or(usize::MAX);
        (slot, phase)
    }

    fn neg_errno(op: &'static str, result: i32) -> IoRingError {
        IoRingError::Os {
            op,
            code: result.checked_neg().unwrap_or(i32::MAX),
        }
    }

    /// Linux `io_uring` registered-buffer + NVMe FDP backend (`Item 6.2`).
    pub struct LinuxUringBackend {
        ring: IoUring,
        files: Box<[std::fs::File]>,
        slabs: Arc<SlabBankRegistry>,
        config: IoRingConfig,
        files_registered: bool,
        sparse_buffers_enabled: bool,
        rwf_dsync_supported: bool,
        barrier_counts: BarrierCounts,
        slots: Box<[Option<InFlightSlot>]>,
        free_slots: Vec<u32>,
        ready: VecDeque<IoCompletion>,
        in_flight: u32,
        lost: bool,
    }

    impl LinuxUringBackend {
        /// Probes `io_uring_setup`, returning [`super::NativeOpenError::Fallback`] with the
        /// original `files` intact when seccomp or kernel policy denies `io_uring`
        /// (`ENOSYS` / `EPERM` / `EACCES`).
        pub(super) fn try_open(
            files: Vec<std::fs::File>,
            config: IoRingConfig,
            budget: Option<Arc<dyn memory::Source>>,
        ) -> std::result::Result<Self, super::NativeOpenError> {
            config
                .validate()
                .map_err(|e| super::NativeOpenError::Fatal(LimboError::from(e)))?;
            if files.len() > usize::from(config.max_files) {
                return Err(super::NativeOpenError::Fatal(
                    IoRingError::RegistryFull {
                        what: "files",
                        capacity: config.max_files,
                    }
                    .into(),
                ));
            }
            let sq_entries = config
                .queue_depth
                .checked_mul(SQES_PER_LINKED_OP)
                .and_then(u32::checked_next_power_of_two)
                .ok_or(super::NativeOpenError::Fatal(LimboError::IntegerOverflow))?;

            let ring = match IoUring::new(sq_entries) {
                Ok(r) => r,
                Err(e) => match e.raw_os_error() {
                    Some(libc::ENOSYS) => {
                        return Err(super::NativeOpenError::Fallback {
                            files,
                            failure: NativeProbeFailure::LinuxEnosys,
                        });
                    }
                    Some(libc::EPERM | libc::EACCES) => {
                        return Err(super::NativeOpenError::Fallback {
                            files,
                            failure: NativeProbeFailure::LinuxEperm,
                        });
                    }
                    _ => {
                        return Err(super::NativeOpenError::Fatal(
                            LimboError::IoBackendUnavailable(format!("io_uring_setup: {e}")),
                        ));
                    }
                },
            };

            let raw_fds: Vec<std::os::fd::RawFd> = files.iter().map(AsRawFd::as_raw_fd).collect();
            let files_registered = if raw_fds.is_empty() {
                false
            } else {
                ring.submitter().register_files(&raw_fds).is_ok()
            };
            let sparse_buffers_enabled = ring
                .submitter()
                .register_buffers_sparse(u32::from(config.max_slab_banks))
                .is_ok();

            let slabs = Arc::new(
                SlabBankRegistry::new(config.max_slab_banks, config.alignment_bytes, budget)
                    .map_err(super::NativeOpenError::Fatal)?,
            );
            let qcap = usize::try_from(config.queue_depth)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::IntegerOverflow))?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(qcap)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::OutOfMemory))?;
            slots.resize(qcap, None);
            let mut free_slots = Vec::new();
            free_slots
                .try_reserve_exact(qcap)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::OutOfMemory))?;
            for i in (0..config.queue_depth).rev() {
                free_slots.push(i);
            }
            let mut ready = VecDeque::new();
            ready
                .try_reserve_exact(qcap)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::OutOfMemory))?;

            Ok(Self {
                ring,
                files: files.into_boxed_slice(),
                slabs,
                config,
                files_registered,
                sparse_buffers_enabled,
                rwf_dsync_supported: true,
                barrier_counts: BarrierCounts::new(),
                slots: slots.into_boxed_slice(),
                free_slots,
                ready,
                in_flight: 0,
                lost: false,
            })
        }

        fn push_sqe(&mut self, entry: &squeue::Entry) -> Result<()> {
            // SAFETY: The referenced slab slice lives inside `Arc<SlabBankRegistry>` whose banks
            // never move and are kept alive until all completions are reaped (or leaked if `lost`).
            if unsafe { self.ring.submission().push(entry) }.is_ok() {
                return Ok(());
            }
            self.ring
                .submit()
                .map_err(|e| LimboError::from(super::io_err_to_ring("io_uring_submit", &e)))?;
            // SAFETY: Same lifetime invariant as above after flushing full SQ.
            unsafe { self.ring.submission().push(entry) }.map_err(|_| {
                IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into()
            })
        }

        fn push_linked_pair(
            &mut self,
            write_sqe: &squeue::Entry,
            sync_sqe: &squeue::Entry,
        ) -> Result<()> {
            let pair = [write_sqe.clone(), sync_sqe.clone()];
            // SAFETY: Both SQEs reference pinned `SlabBankRegistry` storage and live file descriptors;
            // `push_multiple` guarantees the linked pair is queued contiguously.
            if unsafe { self.ring.submission().push_multiple(&pair) }.is_ok() {
                return Ok(());
            }
            self.ring
                .submit()
                .map_err(|e| LimboError::from(super::io_err_to_ring("io_uring_submit", &e)))?;
            // SAFETY: Same lifetime invariant after flushing SQ space.
            unsafe { self.ring.submission().push_multiple(&pair) }.map_err(|_| {
                IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into()
            })
        }

        fn build_write_sqe(&self, spec: WriteSqeSpec) -> squeue::Entry {
            let fixed_buf = self.slabs.is_kernel_registered(spec.buf_idx);
            match (self.files_registered, fixed_buf) {
                (true, true) => opcode::WriteFixed::new(
                    types::Fixed(u32::from(spec.file_idx)),
                    spec.ptr,
                    spec.len,
                    spec.buf_idx,
                )
                .offset(spec.file_off)
                .rw_flags(spec.rw_flags)
                .write_stream(spec.stream_id)
                .build()
                .user_data(spec.user_data),
                (false, true) => opcode::WriteFixed::new(
                    types::Fd(spec.raw_fd),
                    spec.ptr,
                    spec.len,
                    spec.buf_idx,
                )
                .offset(spec.file_off)
                .rw_flags(spec.rw_flags)
                .write_stream(spec.stream_id)
                .build()
                .user_data(spec.user_data),
                (true, false) => {
                    opcode::Write::new(types::Fixed(u32::from(spec.file_idx)), spec.ptr, spec.len)
                        .offset(spec.file_off)
                        .rw_flags(spec.rw_flags)
                        .write_stream(spec.stream_id)
                        .build()
                        .user_data(spec.user_data)
                }
                (false, false) => opcode::Write::new(types::Fd(spec.raw_fd), spec.ptr, spec.len)
                    .offset(spec.file_off)
                    .rw_flags(spec.rw_flags)
                    .write_stream(spec.stream_id)
                    .build()
                    .user_data(spec.user_data),
            }
        }

        fn build_fsync_sqe(
            &self,
            file_idx: u16,
            raw_fd: std::os::fd::RawFd,
            barrier: BarrierKind,
            user_data: u64,
        ) -> squeue::Entry {
            let flags = match barrier {
                BarrierKind::FullMetadata => types::FsyncFlags::empty(),
                BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
                    types::FsyncFlags::DATASYNC
                }
            };
            if self.files_registered {
                opcode::Fsync::new(types::Fixed(u32::from(file_idx)))
                    .flags(flags)
                    .build()
                    .user_data(user_data)
            } else {
                opcode::Fsync::new(types::Fd(raw_fd))
                    .flags(flags)
                    .build()
                    .user_data(user_data)
            }
        }

        fn retry_dsync_as_linked(&mut self, slot_idx: usize) {
            let Some(state) = self.slots.get(slot_idx).copied().flatten() else {
                return;
            };
            let fail_slot = |this: &mut Self, err: IoRingError| {
                if let Some(entry_opt) = this.slots.get_mut(slot_idx) {
                    *entry_opt = None;
                }
                if let Ok(idx_u32) = u32::try_from(slot_idx) {
                    this.free_slots.push(idx_u32);
                }
                this.slabs.end_in_flight(state.buf_idx);
                this.in_flight = this.in_flight.saturating_sub(1);
                this.ready.push_back(IoCompletion::failed(state.token, err));
            };
            let Ok(idx_u32) = u32::try_from(slot_idx) else {
                fail_slot(self, IoRingError::OffsetOverflow);
                return;
            };
            let Some(bank) = self.slabs.bank(state.buf_idx) else {
                fail_slot(
                    self,
                    IoRingError::InvalidBank {
                        buf_idx: state.buf_idx,
                    },
                );
                return;
            };
            let ptr = match bank.subslice_mut_ptr(state.buf_offset, state.expected_len) {
                Ok(p) => p.cast_const(),
                Err(err) => {
                    fail_slot(self, err);
                    return;
                }
            };
            let Some(file) = self.files.get(usize::from(state.file_idx)) else {
                fail_slot(
                    self,
                    IoRingError::InvalidFile {
                        file_idx: state.file_idx,
                    },
                );
                return;
            };
            let raw_fd = file.as_raw_fd();
            let write_entry = self
                .build_write_sqe(WriteSqeSpec {
                    file_idx: state.file_idx,
                    raw_fd,
                    ptr,
                    len: state.expected_len,
                    buf_idx: state.buf_idx,
                    file_off: state.file_off,
                    stream_id: state.stream_id,
                    rw_flags: 0,
                    user_data: encode_user_data(idx_u32, PHASE_WRITE_LINKED),
                })
                .flags(squeue::Flags::IO_LINK);
            let sync_entry = self.build_fsync_sqe(
                state.file_idx,
                raw_fd,
                BarrierKind::WholeFileData,
                encode_user_data(idx_u32, PHASE_SYNC_LINKED),
            );
            if self.push_linked_pair(&write_entry, &sync_entry).is_err() {
                fail_slot(
                    self,
                    IoRingError::QueueFull {
                        capacity: self.config.queue_depth,
                    },
                );
                return;
            }
            if let Some(entry_opt) = self.slots.get_mut(slot_idx) {
                *entry_opt = Some(InFlightSlot {
                    executed_barrier: Some(BarrierKind::WholeFileData),
                    barrier_fell_back: true,
                    write_res: None,
                    sync_res: None,
                    ..state
                });
            }
        }

        fn drain_cq(&mut self) {
            let mut dsync_retries: SmallVec<[usize; 4]> = SmallVec::new();
            {
                let mut cq = self.ring.completion();
                for cqe in &mut cq {
                    let (slot_idx, phase) = decode_user_data(cqe.user_data());
                    let res = cqe.result();
                    let Some(entry_opt) = self.slots.get_mut(slot_idx) else {
                        continue;
                    };
                    let Some(mut state) = *entry_opt else {
                        continue;
                    };
                    match phase {
                        PHASE_SINGLE => {
                            *entry_opt = None;
                            if let Ok(idx_u32) = u32::try_from(slot_idx) {
                                self.free_slots.push(idx_u32);
                            }
                            self.slabs.end_in_flight(state.buf_idx);
                            self.in_flight = self.in_flight.saturating_sub(1);
                            let completion = if res < 0 {
                                IoCompletion::failed(state.token, neg_errno("io_uring_op", res))
                            } else {
                                if let Some(b) = state.executed_barrier {
                                    self.barrier_counts.record(b);
                                    if state.barrier_fell_back {
                                        self.barrier_counts.record_fallback();
                                    }
                                }
                                IoCompletion::ok(
                                    state.token,
                                    u32::try_from(res).unwrap_or(u32::MAX),
                                )
                            };
                            self.ready.push_back(completion);
                        }
                        PHASE_DSYNC_SINGLE => {
                            let errno = res.checked_neg().unwrap_or(i32::MAX);
                            if res < 0 && is_linux_rwf_dsync_unsupported(errno) {
                                if self.rwf_dsync_supported {
                                    tracing::warn!(
                                        target: "amphora.versioned",
                                        event = "rwf_dsync_fallback",
                                        errno,
                                        "Linux io_uring RWF_DSYNC unsupported; falling back to linked fdatasync on this channel"
                                    );
                                }
                                self.rwf_dsync_supported = false;
                                dsync_retries.push(slot_idx);
                                continue;
                            }
                            *entry_opt = None;
                            if let Ok(idx_u32) = u32::try_from(slot_idx) {
                                self.free_slots.push(idx_u32);
                            }
                            self.slabs.end_in_flight(state.buf_idx);
                            self.in_flight = self.in_flight.saturating_sub(1);
                            let completion = if res < 0 {
                                IoCompletion::failed(state.token, neg_errno("write_dsync", res))
                            } else if res == 0 && state.expected_len > 0 {
                                IoCompletion::failed(state.token, IoRingError::WriteZero)
                            } else {
                                self.barrier_counts.record(BarrierKind::InPlaceDataSync);
                                IoCompletion::ok(
                                    state.token,
                                    u32::try_from(res).unwrap_or(u32::MAX),
                                )
                            };
                            self.ready.push_back(completion);
                        }
                        PHASE_WRITE_LINKED => {
                            state.write_res = Some(res);
                            *entry_opt = Some(state);
                            Self::finish_linked_if_ready(
                                &mut self.slots,
                                &mut self.free_slots,
                                &self.slabs,
                                &mut self.in_flight,
                                &mut self.ready,
                                &mut self.barrier_counts,
                                slot_idx,
                            );
                        }
                        PHASE_SYNC_LINKED => {
                            state.sync_res = Some(res);
                            *entry_opt = Some(state);
                            Self::finish_linked_if_ready(
                                &mut self.slots,
                                &mut self.free_slots,
                                &self.slabs,
                                &mut self.in_flight,
                                &mut self.ready,
                                &mut self.barrier_counts,
                                slot_idx,
                            );
                        }
                        _ => {}
                    }
                }
            }
            for slot_idx in dsync_retries {
                self.retry_dsync_as_linked(slot_idx);
            }
        }

        fn finish_linked_if_ready(
            slots: &mut [Option<InFlightSlot>],
            free_slots: &mut Vec<u32>,
            slabs: &SlabBankRegistry,
            in_flight: &mut u32,
            ready: &mut VecDeque<IoCompletion>,
            barrier_counts: &mut BarrierCounts,
            slot_idx: usize,
        ) {
            let Some(entry_opt) = slots.get_mut(slot_idx) else {
                return;
            };
            let Some(state) = *entry_opt else {
                return;
            };
            let (Some(w), Some(s)) = (state.write_res, state.sync_res) else {
                return;
            };
            *entry_opt = None;
            if let Ok(idx_u32) = u32::try_from(slot_idx) {
                free_slots.push(idx_u32);
            }
            slabs.end_in_flight(state.buf_idx);
            *in_flight = in_flight.saturating_sub(1);
            let completion = if w < 0 {
                IoCompletion::failed(state.token, neg_errno("write_fixed", w))
            } else if w == 0 && state.expected_len > 0 {
                IoCompletion::failed(state.token, IoRingError::WriteZero)
            } else if s < 0 {
                IoCompletion::failed(state.token, neg_errno("fsync", s))
            } else {
                if let Some(b) = state.executed_barrier {
                    barrier_counts.record(b);
                    if state.barrier_fell_back {
                        barrier_counts.record_fallback();
                    }
                }
                IoCompletion::ok(state.token, u32::try_from(w).unwrap_or(u32::MAX))
            };
            ready.push_back(completion);
        }

        fn pending_total(&self) -> usize {
            usize::try_from(self.in_flight)
                .unwrap_or(usize::MAX)
                .saturating_add(self.ready.len())
        }

        /// The ring is lost after `io_uring_enter` failed with operations still in it: an `Arc`
        /// of the slabs is leaked so the kernel's DMA into them stays valid, and completions
        /// already reaped go to `out` before the failure is reported, as on Windows.
        fn lose(&mut self, out: &mut [IoCompletion], err: &std::io::Error) -> Result<usize> {
            self.lost = true;
            let _leaked = Box::leak(Box::new(Arc::clone(&self.slabs)));
            let written = drain_ready_queue(&mut self.ready, out);
            if written > 0 {
                return Ok(written);
            }
            Err(super::io_err_to_ring("io_uring_enter", err).into())
        }
    }

    impl IoRingBackend for LinuxUringBackend {
        fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()> {
            if self.lost {
                return Err(IoRingError::BackendLost {
                    reason: "linux io_uring wait failed with in-flight buffers",
                }
                .into());
            }
            validate_submission(self.files.len(), &self.slabs, file_off, dst)?;
            if self.pending_total()
                >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX)
            {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let Some(slot_idx) = self.free_slots.pop() else {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let Some(bank) = self.slabs.bank(dst.buf_idx) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidBank {
                    buf_idx: dst.buf_idx,
                }
                .into());
            };
            let ptr = match bank.subslice_mut_ptr(dst.buf_offset, dst.len) {
                Ok(p) => p,
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let Some(file) = self.files.get(usize::from(dst.file_idx)) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidFile {
                    file_idx: dst.file_idx,
                }
                .into());
            };
            let raw_fd = file.as_raw_fd();
            let ud = encode_user_data(slot_idx, PHASE_SINGLE);
            let fixed_buf = self.slabs.is_kernel_registered(dst.buf_idx);

            let entry = match (self.files_registered, fixed_buf) {
                (true, true) => opcode::ReadFixed::new(
                    types::Fixed(u32::from(dst.file_idx)),
                    ptr,
                    dst.len,
                    dst.buf_idx,
                )
                .offset(file_off)
                .build()
                .user_data(ud),
                (false, true) => {
                    opcode::ReadFixed::new(types::Fd(raw_fd), ptr, dst.len, dst.buf_idx)
                        .offset(file_off)
                        .build()
                        .user_data(ud)
                }
                (true, false) => {
                    opcode::Read::new(types::Fixed(u32::from(dst.file_idx)), ptr, dst.len)
                        .offset(file_off)
                        .build()
                        .user_data(ud)
                }
                (false, false) => opcode::Read::new(types::Fd(raw_fd), ptr, dst.len)
                    .offset(file_off)
                    .build()
                    .user_data(ud),
            };

            let _ = self.slabs.begin_in_flight(dst.buf_idx)?;
            if let Err(err) = self.push_sqe(&entry) {
                self.slabs.end_in_flight(dst.buf_idx);
                self.free_slots.push(slot_idx);
                return Err(err);
            }
            if let Some(slot) = self
                .slots
                .get_mut(usize::try_from(slot_idx).unwrap_or(usize::MAX))
            {
                *slot = Some(InFlightSlot {
                    token,
                    file_idx: dst.file_idx,
                    buf_idx: dst.buf_idx,
                    buf_offset: dst.buf_offset,
                    file_off,
                    expected_len: dst.len,
                    stream_id: 0,
                    executed_barrier: None,
                    barrier_fell_back: false,
                    write_res: None,
                    sync_res: None,
                });
            }
            self.in_flight = self.in_flight.saturating_add(1);
            Ok(())
        }

        fn submit_write_with_barrier(
            &mut self,
            token: u32,
            file_off: u64,
            src: RegisteredSlice,
            hint: WriteStreamHint,
            barrier: Option<BarrierKind>,
        ) -> Result<()> {
            if self.lost {
                return Err(IoRingError::BackendLost {
                    reason: "linux io_uring wait failed with in-flight buffers",
                }
                .into());
            }
            validate_submission(self.files.len(), &self.slabs, file_off, src)?;
            if self.pending_total()
                >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX)
            {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let Some(slot_idx) = self.free_slots.pop() else {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let Some(bank) = self.slabs.bank(src.buf_idx) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidBank {
                    buf_idx: src.buf_idx,
                }
                .into());
            };
            let ptr = match bank.subslice_mut_ptr(src.buf_offset, src.len) {
                Ok(p) => p.cast_const(),
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let Some(file) = self.files.get(usize::from(src.file_idx)) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidFile {
                    file_idx: src.file_idx,
                }
                .into());
            };
            let raw_fd = file.as_raw_fd();
            let stream_id = if self.config.enable_fdp_hints {
                hint.as_fdp_stream_id()
            } else {
                0
            };

            let _ = self.slabs.begin_in_flight(src.buf_idx)?;
            let base_spec = WriteSqeSpec {
                file_idx: src.file_idx,
                raw_fd,
                ptr,
                len: src.len,
                buf_idx: src.buf_idx,
                file_off,
                stream_id,
                rw_flags: 0,
                user_data: 0,
            };
            let (executed_barrier, barrier_fell_back, push_res) = match barrier {
                None => {
                    let entry = self.build_write_sqe(WriteSqeSpec {
                        user_data: encode_user_data(slot_idx, PHASE_SINGLE),
                        ..base_spec
                    });
                    (None, false, self.push_sqe(&entry))
                }
                Some(kind) if src.len == 0 => {
                    let mut sync_entry = self.build_fsync_sqe(
                        src.file_idx,
                        raw_fd,
                        kind,
                        encode_user_data(slot_idx, PHASE_SINGLE),
                    );
                    if self.in_flight > 0 {
                        sync_entry = sync_entry.flags(squeue::Flags::IO_DRAIN);
                    }
                    let executed = match kind {
                        BarrierKind::FullMetadata => BarrierKind::FullMetadata,
                        BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
                            BarrierKind::WholeFileData
                        }
                    };
                    (
                        Some(executed),
                        kind == BarrierKind::InPlaceDataSync,
                        self.push_sqe(&sync_entry),
                    )
                }
                Some(BarrierKind::InPlaceDataSync) if self.rwf_dsync_supported => {
                    let entry = self.build_write_sqe(WriteSqeSpec {
                        rw_flags: libc::RWF_DSYNC,
                        user_data: encode_user_data(slot_idx, PHASE_DSYNC_SINGLE),
                        ..base_spec
                    });
                    (
                        Some(BarrierKind::InPlaceDataSync),
                        false,
                        self.push_sqe(&entry),
                    )
                }
                Some(kind) => {
                    let link_flags = if self.in_flight > 0 {
                        squeue::Flags::IO_LINK | squeue::Flags::IO_DRAIN
                    } else {
                        squeue::Flags::IO_LINK
                    };
                    let write_entry = self
                        .build_write_sqe(WriteSqeSpec {
                            user_data: encode_user_data(slot_idx, PHASE_WRITE_LINKED),
                            ..base_spec
                        })
                        .flags(link_flags);
                    let sync_entry = self.build_fsync_sqe(
                        src.file_idx,
                        raw_fd,
                        kind,
                        encode_user_data(slot_idx, PHASE_SYNC_LINKED),
                    );
                    let executed = match kind {
                        BarrierKind::FullMetadata => BarrierKind::FullMetadata,
                        BarrierKind::WholeFileData | BarrierKind::InPlaceDataSync => {
                            BarrierKind::WholeFileData
                        }
                    };
                    (
                        Some(executed),
                        kind == BarrierKind::InPlaceDataSync,
                        self.push_linked_pair(&write_entry, &sync_entry),
                    )
                }
            };

            if let Err(err) = push_res {
                self.slabs.end_in_flight(src.buf_idx);
                self.free_slots.push(slot_idx);
                return Err(err);
            }

            if let Some(slot) = self
                .slots
                .get_mut(usize::try_from(slot_idx).unwrap_or(usize::MAX))
            {
                *slot = Some(InFlightSlot {
                    token,
                    file_idx: src.file_idx,
                    buf_idx: src.buf_idx,
                    buf_offset: src.buf_offset,
                    file_off,
                    expected_len: src.len,
                    stream_id,
                    executed_barrier,
                    barrier_fell_back,
                    write_res: None,
                    sync_res: None,
                });
            }
            self.in_flight = self.in_flight.saturating_add(1);
            Ok(())
        }

        fn flush_and_wait(
            &mut self,
            min_complete: usize,
            out: &mut [IoCompletion],
        ) -> Result<usize> {
            if self.lost {
                let written = drain_ready_queue(&mut self.ready, out);
                if written > 0 || !self.ready.is_empty() {
                    return Ok(written);
                }
                return Err(IoRingError::BackendLost {
                    reason: "linux io_uring wait failed with in-flight buffers",
                }
                .into());
            }
            let total_avail = self
                .ready
                .len()
                .saturating_add(usize::try_from(self.in_flight).unwrap_or(usize::MAX));
            let target = min_complete.min(out.len()).min(total_avail);

            if self.in_flight > 0 {
                let want = if self.ready.len() >= target {
                    0
                } else {
                    target.saturating_sub(self.ready.len())
                };
                loop {
                    match self.ring.submit_and_wait(want) {
                        Ok(_) => break,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => return self.lose(out, &e),
                    }
                }
                self.drain_cq();
                while self.ready.len() < target && self.in_flight > 0 {
                    match self.ring.submit_and_wait(1) {
                        Ok(_) => self.drain_cq(),
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => return self.lose(out, &e),
                    }
                }
            }

            Ok(drain_ready_queue(&mut self.ready, out))
        }

        fn register_slab_bank(&mut self, len: usize) -> Result<u16> {
            let buf_idx = self.slabs.register_bank(len)?;
            if self.sparse_buffers_enabled {
                if let Some(bank) = self.slabs.bank(buf_idx) {
                    let iov = libc::iovec {
                        iov_base: bank.base_mut_ptr().cast::<libc::c_void>(),
                        iov_len: bank.len,
                    };
                    // SAFETY: `bank` is pinned inside `Arc<SlabBankRegistry>` at a stable address
                    // for the ring's entire lifetime (and leaked on terminal wait failure);
                    // updating an empty sparse slot does not invalidate any active bank.
                    let updated = unsafe {
                        self.ring.submitter().register_buffers_update(
                            u32::from(buf_idx),
                            &[iov],
                            None,
                        )
                    };
                    if updated.is_ok() {
                        self.slabs.mark_kernel_registered(buf_idx, true);
                    }
                }
            }
            Ok(buf_idx)
        }

        fn capabilities(&self) -> BackendCapabilities {
            BackendCapabilities {
                registered_buffers: self.sparse_buffers_enabled,
                fdp_hints: self.config.enable_fdp_hints,
                native_ring: true,
                fallback_reason: None,
            }
        }

        fn slab_registry(&self) -> &SlabBankRegistry {
            &self.slabs
        }

        fn registered_file(&self, file_idx: u16) -> Option<&std::fs::File> {
            self.files.get(usize::from(file_idx))
        }

        fn barrier_counts(&self) -> BarrierCounts {
            self.barrier_counts
        }
    }

    impl Drop for LinuxUringBackend {
        fn drop(&mut self) {
            if self.lost || self.in_flight == 0 {
                return;
            }
            // Reap all remaining in-flight CQEs so the kernel cannot DMA into freed slab memory.
            while self.in_flight > 0 {
                match self.ring.submit_and_wait(1) {
                    Ok(_) => self.drain_cq(),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        let _leaked = Box::leak(Box::new(Arc::clone(&self.slabs)));
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub use linux_uring::LinuxUringBackend;

#[cfg(target_os = "windows")]
mod windows_ioring {
    use super::{
        drain_ready_queue, is_windows_min_metadata_unsupported, select_windows_flush_mode,
        validate_submission, BackendCapabilities, BarrierCounts, BarrierKind, IoCompletion,
        IoRingBackend, IoRingConfig, IoRingError, NativeProbeFailure, PosixRingBackend,
        RegisteredSlice, SlabBankRegistry, WriteStreamHint,
    };
    use crate::error::LimboError;
    use crate::storage::versioned::memory;
    use crate::sync::Arc;
    use crate::Result;
    use std::collections::VecDeque;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::core::{BOOL, HRESULT};
    use windows_sys::Win32::Foundation::{
        CloseHandle, FreeLibrary, GetLastError, ERROR_HANDLE_EOF, ERROR_IO_PENDING,
        ERROR_NOT_SUPPORTED, E_NOTIMPL, HANDLE, HMODULE, INVALID_HANDLE_VALUE,
        IORING_E_REQUIRED_FLAG_NOT_SUPPORTED, IORING_E_VERSION_NOT_SUPPORTED, S_OK,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        FlushFileBuffers, ReadFile, WriteFile, FILE_FLUSH_DEFAULT, FILE_FLUSH_MIN_METADATA,
        FILE_FLUSH_MODE, FILE_WRITE_FLAGS, FILE_WRITE_FLAGS_NONE, HIORING, IORING_BUFFER_INFO,
        IORING_BUFFER_REF, IORING_BUFFER_REF_0, IORING_CAPABILITIES, IORING_CQE,
        IORING_CREATE_ADVISORY_FLAGS_NONE, IORING_CREATE_FLAGS, IORING_CREATE_REQUIRED_FLAGS_NONE,
        IORING_HANDLE_REF, IORING_HANDLE_REF_0, IORING_OP_CODE, IORING_OP_FLUSH, IORING_OP_READ,
        IORING_OP_WRITE, IORING_REF_RAW, IORING_REF_REGISTERED, IORING_REGISTERED_BUFFER,
        IORING_SQE_FLAGS, IORING_VERSION, IORING_VERSION_3, IOSQE_FLAGS_DRAIN_PRECEDING_OPS,
        IOSQE_FLAGS_NONE,
    };
    use windows_sys::Win32::System::LibraryLoader::{GetProcAddress, LoadLibraryW};
    use windows_sys::Win32::System::Threading::INFINITE;
    use windows_sys::Win32::System::IO::{
        CreateIoCompletionPort, GetQueuedCompletionStatus, OVERLAPPED,
    };

    /// UTF-16 NUL-terminated `"kernelbase.dll\0"`.
    const KERNELBASE_DLL_WIDE: [u16; 15] = [
        b'k' as u16,
        b'e' as u16,
        b'r' as u16,
        b'n' as u16,
        b'e' as u16,
        b'l' as u16,
        b'b' as u16,
        b'a' as u16,
        b's' as u16,
        b'e' as u16,
        b'.' as u16,
        b'd' as u16,
        b'l' as u16,
        b'l' as u16,
        0,
    ];

    /// UTF-16 NUL-terminated `"kernel32.dll\0"` (fallback export table for
    /// `BuildIoRingWriteFile` / `BuildIoRingFlushFile`, matching `windows-sys`).
    const KERNEL32_DLL_WIDE: [u16; 13] = [
        b'k' as u16,
        b'e' as u16,
        b'r' as u16,
        b'n' as u16,
        b'e' as u16,
        b'l' as u16,
        b'3' as u16,
        b'2' as u16,
        b'.' as u16,
        b'd' as u16,
        b'l' as u16,
        b'l' as u16,
        0,
    ];

    /// `HRESULT_FROM_WIN32(ERROR_NOT_SUPPORTED) = 0x8007_0032`.
    const HRESULT_ERROR_NOT_SUPPORTED: HRESULT =
        i32::from_ne_bytes((0x8007_0000u32 | (ERROR_NOT_SUPPORTED & 0xFFFF)).to_ne_bytes());

    const PHASE_SINGLE: u8 = 0;
    const PHASE_WRITE: u8 = 1;
    const PHASE_FLUSH: u8 = 2;
    const PHASE_REGISTER: u8 = 3;
    const PHASE_FLUSH_ONLY: u8 = 4;

    type FnQueryCapabilities = unsafe extern "system" fn(*mut IORING_CAPABILITIES) -> HRESULT;
    type FnCreateIoRing = unsafe extern "system" fn(
        IORING_VERSION,
        IORING_CREATE_FLAGS,
        u32,
        u32,
        *mut HIORING,
    ) -> HRESULT;
    type FnCloseIoRing = unsafe extern "system" fn(HIORING) -> HRESULT;
    type FnIsOpSupported = unsafe extern "system" fn(HIORING, IORING_OP_CODE) -> BOOL;
    type FnBuildRegisterFiles =
        unsafe extern "system" fn(HIORING, u32, *const HANDLE, usize) -> HRESULT;
    type FnBuildRegisterBuffers =
        unsafe extern "system" fn(HIORING, u32, *const IORING_BUFFER_INFO, usize) -> HRESULT;
    type FnBuildReadFile = unsafe extern "system" fn(
        HIORING,
        IORING_HANDLE_REF,
        IORING_BUFFER_REF,
        u32,
        u64,
        usize,
        IORING_SQE_FLAGS,
    ) -> HRESULT;
    type FnBuildWriteFile = unsafe extern "system" fn(
        HIORING,
        IORING_HANDLE_REF,
        IORING_BUFFER_REF,
        u32,
        u64,
        FILE_WRITE_FLAGS,
        usize,
        IORING_SQE_FLAGS,
    ) -> HRESULT;
    type FnBuildFlushFile = unsafe extern "system" fn(
        HIORING,
        IORING_HANDLE_REF,
        FILE_FLUSH_MODE,
        usize,
        IORING_SQE_FLAGS,
    ) -> HRESULT;
    type FnSubmitIoRing = unsafe extern "system" fn(HIORING, u32, u32, *mut u32) -> HRESULT;
    type FnPopCompletion = unsafe extern "system" fn(HIORING, *mut IORING_CQE) -> HRESULT;

    struct LoadedDll(HMODULE);

    // SAFETY: A Win32 `HMODULE` returned by `LoadLibraryW` is process-wide and safe to send
    // across threads; `Drop` balances its reference count via `FreeLibrary`.
    unsafe impl Send for LoadedDll {}

    impl LoadedDll {
        fn load(wide_nul: &[u16]) -> Option<Self> {
            // SAFETY: `wide_nul` is a static NUL-terminated UTF-16 DLL name.
            let module = unsafe { LoadLibraryW(wide_nul.as_ptr()) };
            if module.is_null() {
                None
            } else {
                Some(Self(module))
            }
        }

        fn raw(&self) -> HMODULE {
            self.0
        }
    }

    impl Drop for LoadedDll {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `self.0` was returned by `LoadLibraryW` and is freed once after
                // `CloseIoRing` completes (or on partial probe failure).
                let _ = unsafe { FreeLibrary(self.0) };
            }
        }
    }

    struct WinIoRingApi {
        _kernelbase: LoadedDll,
        _kernel32: Option<LoadedDll>,
        query_capabilities: FnQueryCapabilities,
        create_io_ring: FnCreateIoRing,
        close_io_ring: FnCloseIoRing,
        is_op_supported: FnIsOpSupported,
        build_register_files: FnBuildRegisterFiles,
        build_register_buffers: FnBuildRegisterBuffers,
        build_read_file: FnBuildReadFile,
        build_write_file: FnBuildWriteFile,
        build_flush_file: FnBuildFlushFile,
        submit_io_ring: FnSubmitIoRing,
        pop_completion: FnPopCompletion,
    }

    // SAFETY: `WinIoRingApi` holds owned `LoadedDll` handles and static Win32 function pointers;
    // safe to transfer across threads.
    unsafe impl Send for WinIoRingApi {}

    macro_rules! resolve_proc {
        ($module:expr, $name:literal, $ty:ty) => {{
            // SAFETY: `$module` holds a live handle returned by `LoadLibraryW`, and `$name` is a
            // NUL-terminated ASCII symbol name.
            let raw = unsafe { GetProcAddress($module.raw(), $name.as_ptr()) };
            match raw {
                Some(fp) => {
                    // SAFETY: `$name`'s Win32 ABI signature matches `$ty` exactly as documented in
                    // `ioringapi.h` (`windows-sys::Win32::Storage::FileSystem`).
                    unsafe { std::mem::transmute::<unsafe extern "system" fn() -> isize, $ty>(fp) }
                }
                None => return Err(NativeProbeFailure::WindowsProcMissing),
            }
        }};
        ($primary:expr, fallback: $fallback:expr, $name:literal, $ty:ty) => {{
            // SAFETY: `$primary` holds a live handle returned by `LoadLibraryW`, and `$name` is a
            // NUL-terminated ASCII symbol name.
            let raw = match unsafe { GetProcAddress($primary.raw(), $name.as_ptr()) } {
                Some(fp) => Some(fp),
                None => {
                    if $fallback.is_none() {
                        $fallback = LoadedDll::load(&KERNEL32_DLL_WIDE);
                    }
                    match $fallback.as_ref() {
                        Some(dll) => {
                            // SAFETY: `dll` holds a live handle returned by `LoadLibraryW`, and
                            // `$name` is a NUL-terminated ASCII symbol name.
                            unsafe { GetProcAddress(dll.raw(), $name.as_ptr()) }
                        }
                        None => None,
                    }
                }
            };
            match raw {
                Some(fp) => {
                    // SAFETY: `$name`'s Win32 ABI signature matches `$ty` exactly as documented in
                    // `ioringapi.h` (`windows-sys::Win32::Storage::FileSystem`).
                    unsafe { std::mem::transmute::<unsafe extern "system" fn() -> isize, $ty>(fp) }
                }
                None => return Err(NativeProbeFailure::WindowsProcMissing),
            }
        }};
    }

    impl WinIoRingApi {
        fn load() -> std::result::Result<Self, NativeProbeFailure> {
            let kernelbase = LoadedDll::load(&KERNELBASE_DLL_WIDE)
                .ok_or(NativeProbeFailure::WindowsProcMissing)?;
            let mut kernel32: Option<LoadedDll> = None;
            let query_capabilities = resolve_proc!(
                kernelbase,
                b"QueryIoRingCapabilities\0",
                FnQueryCapabilities
            );
            let create_io_ring = resolve_proc!(kernelbase, b"CreateIoRing\0", FnCreateIoRing);
            let close_io_ring = resolve_proc!(kernelbase, b"CloseIoRing\0", FnCloseIoRing);
            let is_op_supported =
                resolve_proc!(kernelbase, b"IsIoRingOpSupported\0", FnIsOpSupported);
            let build_register_files = resolve_proc!(
                kernelbase,
                b"BuildIoRingRegisterFileHandles\0",
                FnBuildRegisterFiles
            );
            let build_register_buffers = resolve_proc!(
                kernelbase,
                b"BuildIoRingRegisterBuffers\0",
                FnBuildRegisterBuffers
            );
            let build_read_file =
                resolve_proc!(kernelbase, b"BuildIoRingReadFile\0", FnBuildReadFile);
            let build_write_file = resolve_proc!(
                kernelbase,
                fallback: kernel32,
                b"BuildIoRingWriteFile\0",
                FnBuildWriteFile
            );
            let build_flush_file = resolve_proc!(
                kernelbase,
                fallback: kernel32,
                b"BuildIoRingFlushFile\0",
                FnBuildFlushFile
            );
            let submit_io_ring = resolve_proc!(kernelbase, b"SubmitIoRing\0", FnSubmitIoRing);
            let pop_completion =
                resolve_proc!(kernelbase, b"PopIoRingCompletion\0", FnPopCompletion);
            Ok(Self {
                _kernelbase: kernelbase,
                _kernel32: kernel32,
                query_capabilities,
                create_io_ring,
                close_io_ring,
                is_op_supported,
                build_register_files,
                build_register_buffers,
                build_read_file,
                build_write_file,
                build_flush_file,
                submit_io_ring,
                pop_completion,
            })
        }
    }

    #[derive(Clone, Copy)]
    struct WinOpSlot {
        token: u32,
        file_idx: u16,
        buf_idx: u16,
        expected_len: u32,
        planned_barrier: Option<BarrierKind>,
        flush_was_min_metadata: bool,
        barrier_fell_back: bool,
        write_hr: Option<(HRESULT, usize)>,
        flush_hr: Option<HRESULT>,
    }

    const fn encode_ud(slot: usize, phase: u8) -> usize {
        slot.wrapping_shl(4) | (phase as usize)
    }

    fn decode_ud(ud: usize) -> (usize, u8) {
        let phase = u8::try_from(ud & 0xF).unwrap_or(0);
        (ud.wrapping_shr(4), phase)
    }

    const fn sq_has_room(sq_pending: u32, sq_capacity: u32, sq_needed: u32) -> bool {
        if sq_capacity < sq_needed {
            return false;
        }
        match sq_pending.checked_add(sq_needed) {
            Some(total) => total <= sq_capacity,
            None => false,
        }
    }

    /// Windows 11 / Server 2022+ dynamically loaded `CreateIoRing` backend (`Item 6.2`).
    pub struct WindowsIoRingBackend {
        ring: HIORING,
        api: WinIoRingApi,
        files: Box<[std::fs::File]>,
        slabs: Arc<SlabBankRegistry>,
        config: IoRingConfig,
        files_registered: bool,
        buffers_dirty: bool,
        min_metadata_flush_supported: bool,
        barrier_counts: BarrierCounts,
        slots: Box<[Option<WinOpSlot>]>,
        free_slots: Vec<usize>,
        ready: VecDeque<IoCompletion>,
        in_flight: u32,
        sq_capacity: u32,
        sq_pending: u32,
        lost: bool,
    }

    // SAFETY: `WindowsIoRingBackend` is single-owner (`&mut self`); `HIORING` and `WinIoRingApi`
    // are moved safely across threads while owned exclusively.
    unsafe impl Send for WindowsIoRingBackend {}

    impl Drop for WindowsIoRingBackend {
        fn drop(&mut self) {
            if !self.ring.is_null() {
                if !self.lost {
                    // Drain in-flight operations before closing the ring so kernel DMA never touches
                    // freed slab memory; if draining fails, leak `slabs` so DMA stays valid.
                    while self.in_flight > 0 {
                        let mut submitted = 0u32;
                        // SAFETY: `self.ring` is still open; wait for remaining in-flight CQEs.
                        let hr = unsafe {
                            (self.api.submit_io_ring)(self.ring, 1, INFINITE, &raw mut submitted)
                        };
                        if hr < 0 {
                            self.lost = true;
                            let _ = Arc::into_raw(Arc::clone(&self.slabs));
                            break;
                        }
                        self.sq_pending = self.sq_pending.saturating_sub(submitted);
                        self.drain_completions();
                    }
                }
                // SAFETY: `self.ring` was created by `self.api.create_io_ring`; closed before
                // `self.api` drops and calls `FreeLibrary`.
                let _ = unsafe { (self.api.close_io_ring)(self.ring) };
                self.ring = std::ptr::null_mut();
            }
        }
    }

    impl WindowsIoRingBackend {
        pub(super) fn try_open(
            files: Vec<std::fs::File>,
            config: IoRingConfig,
            budget: Option<Arc<dyn memory::Source>>,
        ) -> std::result::Result<Self, super::NativeOpenError> {
            config
                .validate()
                .map_err(|e| super::NativeOpenError::Fatal(LimboError::from(e)))?;
            if files.len() > usize::from(config.max_files) {
                return Err(super::NativeOpenError::Fatal(
                    IoRingError::RegistryFull {
                        what: "files",
                        capacity: config.max_files,
                    }
                    .into(),
                ));
            }
            let api = match WinIoRingApi::load() {
                Ok(api) => api,
                Err(failure) => return Err(super::NativeOpenError::Fallback { files, failure }),
            };
            let mut caps = IORING_CAPABILITIES::default();
            // SAFETY: `caps` is live writable output storage for `QueryIoRingCapabilities`.
            let cap_hr = unsafe { (api.query_capabilities)(&raw mut caps) };
            if cap_hr < 0
                || caps.MaxVersion < IORING_VERSION_3
                || caps.MaxSubmissionQueueSize < 2
                || caps.MaxCompletionQueueSize < 2
            {
                return Err(super::NativeOpenError::Fallback {
                    files,
                    failure: NativeProbeFailure::WindowsNotSupported,
                });
            }
            let sq_want = config
                .queue_depth
                .saturating_mul(2)
                .min(caps.MaxSubmissionQueueSize);
            let cq_want = sq_want.min(caps.MaxCompletionQueueSize);
            let flags = IORING_CREATE_FLAGS {
                Required: IORING_CREATE_REQUIRED_FLAGS_NONE,
                Advisory: IORING_CREATE_ADVISORY_FLAGS_NONE,
            };
            let mut ring: HIORING = std::ptr::null_mut();
            // SAFETY: `ring` is a live out-parameter for `CreateIoRing`.
            let hr = unsafe {
                (api.create_io_ring)(IORING_VERSION_3, flags, sq_want, cq_want, &raw mut ring)
            };
            if hr < 0 || ring.is_null() {
                if hr == HRESULT_ERROR_NOT_SUPPORTED
                    || hr == E_NOTIMPL
                    || hr == IORING_E_VERSION_NOT_SUPPORTED
                    || hr == IORING_E_REQUIRED_FLAG_NOT_SUPPORTED
                {
                    return Err(super::NativeOpenError::Fallback {
                        files,
                        failure: NativeProbeFailure::WindowsNotSupported,
                    });
                }
                return Err(super::NativeOpenError::Fatal(
                    IoRingError::Os {
                        op: "CreateIoRing",
                        code: hr,
                    }
                    .into(),
                ));
            }
            // RAII guard ensures `ring` is closed on every error, fallback, or unwind path
            // until ownership transfers into `Self`.
            struct RingHandleGuard<'a> {
                api: &'a WinIoRingApi,
                ring: HIORING,
            }
            impl RingHandleGuard<'_> {
                fn handle(&self) -> HIORING {
                    self.ring
                }
                fn take(mut self) -> HIORING {
                    let h = self.ring;
                    self.ring = std::ptr::null_mut();
                    h
                }
            }
            impl Drop for RingHandleGuard<'_> {
                fn drop(&mut self) {
                    if !self.ring.is_null() {
                        // SAFETY: `self.ring` was created by `CreateIoRing` and is owned solely here.
                        let _ = unsafe { (self.api.close_io_ring)(self.ring) };
                    }
                }
            }
            let ring_guard = RingHandleGuard { api: &api, ring };

            // SAFETY: `ring` is live and valid; verify required opcodes are supported.
            let ops_ok = unsafe {
                (api.is_op_supported)(ring_guard.handle(), IORING_OP_READ) != 0
                    && (api.is_op_supported)(ring_guard.handle(), IORING_OP_WRITE) != 0
                    && (api.is_op_supported)(ring_guard.handle(), IORING_OP_FLUSH) != 0
            };
            if !ops_ok {
                return Err(super::NativeOpenError::Fallback {
                    files,
                    failure: NativeProbeFailure::WindowsNotSupported,
                });
            }

            let raw_handles: Vec<HANDLE> = files.iter().map(|f| f.as_raw_handle()).collect();
            let mut files_registered = false;
            let mut sq_pending = 0u32;
            if let Ok(count) = u32::try_from(raw_handles.len()) {
                if count > 0 {
                    // SAFETY: `raw_handles` is valid for `count` handles and submitted/awaited
                    // before returning so the stack slice outlives registration.
                    let reg_hr = unsafe {
                        (api.build_register_files)(
                            ring_guard.handle(),
                            count,
                            raw_handles.as_ptr(),
                            encode_ud(0, PHASE_REGISTER),
                        )
                    };
                    if reg_hr >= 0 {
                        sq_pending = sq_pending.saturating_add(1);
                        let mut submitted = 0u32;
                        // SAFETY: Wait for the single registration CQE synchronously at open.
                        let submit_hr = unsafe {
                            (api.submit_io_ring)(
                                ring_guard.handle(),
                                1,
                                INFINITE,
                                &raw mut submitted,
                            )
                        };
                        if submit_hr < 0 || submitted == 0 {
                            // Dropping `ring_guard` closes the ring, discarding any pending
                            // registration SQE before `raw_handles` drops.
                            return Err(super::NativeOpenError::Fallback {
                                files,
                                failure: NativeProbeFailure::WindowsRegistrationFailed,
                            });
                        }
                        sq_pending = sq_pending.saturating_sub(submitted);
                        let mut cqe = IORING_CQE::default();
                        // SAFETY: `cqe` is valid writable output storage.
                        if unsafe { (api.pop_completion)(ring_guard.handle(), &raw mut cqe) }
                            == S_OK
                            && cqe.ResultCode >= 0
                        {
                            files_registered = true;
                        }
                    }
                }
            }

            let slabs = Arc::new(
                SlabBankRegistry::new(config.max_slab_banks, config.alignment_bytes, budget)
                    .map_err(super::NativeOpenError::Fatal)?,
            );
            let qcap = usize::try_from(config.queue_depth)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::IntegerOverflow))?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(qcap)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::OutOfMemory))?;
            slots.resize(qcap, None);
            let mut free_slots = Vec::new();
            free_slots
                .try_reserve_exact(qcap)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::OutOfMemory))?;
            for i in (0..qcap).rev() {
                free_slots.push(i);
            }
            let mut ready = VecDeque::new();
            ready
                .try_reserve_exact(qcap)
                .map_err(|_| super::NativeOpenError::Fatal(LimboError::OutOfMemory))?;

            let ring = ring_guard.take();
            Ok(Self {
                ring,
                api,
                files: files.into_boxed_slice(),
                slabs,
                config,
                files_registered,
                buffers_dirty: false,
                min_metadata_flush_supported: true,
                barrier_counts: BarrierCounts::new(),
                slots: slots.into_boxed_slice(),
                free_slots,
                ready,
                in_flight: 0,
                sq_capacity: sq_want,
                sq_pending,
                lost: false,
            })
        }

        fn handle_ref(&self, file_idx: u16) -> std::result::Result<IORING_HANDLE_REF, IoRingError> {
            if self.files_registered {
                Ok(IORING_HANDLE_REF {
                    Kind: IORING_REF_REGISTERED,
                    Handle: IORING_HANDLE_REF_0 {
                        Index: u32::from(file_idx),
                    },
                })
            } else {
                let file = self
                    .files
                    .get(usize::from(file_idx))
                    .ok_or(IoRingError::InvalidFile { file_idx })?;
                Ok(IORING_HANDLE_REF {
                    Kind: IORING_REF_RAW,
                    Handle: IORING_HANDLE_REF_0 {
                        Handle: file.as_raw_handle(),
                    },
                })
            }
        }

        fn buffer_ref(
            &self,
            slice: RegisteredSlice,
        ) -> std::result::Result<IORING_BUFFER_REF, IoRingError> {
            if self.slabs.is_kernel_registered(slice.buf_idx) {
                Ok(IORING_BUFFER_REF {
                    Kind: IORING_REF_REGISTERED,
                    Buffer: IORING_BUFFER_REF_0 {
                        IndexAndOffset: IORING_REGISTERED_BUFFER {
                            BufferIndex: u32::from(slice.buf_idx),
                            Offset: slice.buf_offset,
                        },
                    },
                })
            } else {
                let bank = self
                    .slabs
                    .bank(slice.buf_idx)
                    .ok_or(IoRingError::InvalidBank {
                        buf_idx: slice.buf_idx,
                    })?;
                let ptr = bank.subslice_mut_ptr(slice.buf_offset, slice.len)?;
                Ok(IORING_BUFFER_REF {
                    Kind: IORING_REF_RAW,
                    Buffer: IORING_BUFFER_REF_0 {
                        Address: ptr.cast::<core::ffi::c_void>(),
                    },
                })
            }
        }

        /// Replaces the kernel's registered-buffer table with every bank, once no operation is in
        /// flight. A registration entry `SubmitIoRing` didn't take may still sit in the queue
        /// pointing at `infos`, which drops on return: the ring is then closed and lost, so no
        /// later submit can hand that entry to the kernel.
        fn try_refresh_registered_buffers_when_idle(&mut self) {
            if self.lost
                || !self.buffers_dirty
                || self.in_flight != 0
                || !sq_has_room(self.sq_pending, self.sq_capacity, 1)
            {
                return;
            }
            let count = self.slabs.bank_count();
            if count == 0 {
                self.buffers_dirty = false;
                return;
            }
            let mut infos = Vec::new();
            if infos.try_reserve_exact(usize::from(count)).is_err() {
                return;
            }
            for idx in 0..count {
                let Some(bank) = self.slabs.bank(idx) else {
                    return;
                };
                let Ok(len_u32) = u32::try_from(bank.len) else {
                    return;
                };
                infos.push(IORING_BUFFER_INFO {
                    Address: bank.base_mut_ptr().cast::<core::ffi::c_void>(),
                    Length: len_u32,
                });
            }
            // SAFETY: `self.in_flight == 0`, so replacing the registered buffer table cannot
            // disturb any active op; all bank addresses in `infos` stay pinned until `self` drops.
            let hr = unsafe {
                (self.api.build_register_buffers)(
                    self.ring,
                    u32::from(count),
                    infos.as_ptr(),
                    encode_ud(0, PHASE_REGISTER),
                )
            };
            if hr >= 0 {
                self.sq_pending = self.sq_pending.saturating_add(1);
                let mut submitted = 0u32;
                // SAFETY: Synchronously wait for the single registration completion.
                let submit_hr = unsafe {
                    (self.api.submit_io_ring)(self.ring, 1, INFINITE, &raw mut submitted)
                };
                if submit_hr < 0 || submitted == 0 {
                    self.lost = true;
                    // SAFETY: `self.ring` is live and no operation is in flight
                    // (`self.in_flight == 0`), so closing it abandons only the registration
                    // entry; `Drop` skips the null ring.
                    let _ = unsafe { (self.api.close_io_ring)(self.ring) };
                    self.ring = std::ptr::null_mut();
                    return;
                }
                self.sq_pending = self.sq_pending.saturating_sub(submitted);
                let mut cqe = IORING_CQE::default();
                // SAFETY: `cqe` is valid output storage.
                if unsafe { (self.api.pop_completion)(self.ring, &raw mut cqe) } == S_OK
                    && cqe.ResultCode >= 0
                {
                    for idx in 0..count {
                        self.slabs.mark_kernel_registered(idx, true);
                    }
                    self.buffers_dirty = false;
                }
            }
        }

        fn flush_handle_fallback(&self, file_idx: u16) -> std::result::Result<(), IoRingError> {
            let file = self
                .files
                .get(usize::from(file_idx))
                .ok_or(IoRingError::InvalidFile { file_idx })?;
            // SAFETY: `file` is owned by `self.files` for the ring's entire lifetime and holds a
            // live Win32 file handle; any preceding write on this slot already completed.
            if unsafe { FlushFileBuffers(file.as_raw_handle()) != 0 } {
                return Ok(());
            }
            // SAFETY: `GetLastError` reads thread-local Win32 error immediately after `FlushFileBuffers`.
            let err = unsafe { GetLastError() };
            Err(IoRingError::Os {
                op: "FlushFileBuffers",
                code: i32::from_ne_bytes(err.to_ne_bytes()),
            })
        }

        fn build_flush_sqe_with_fallback(
            &mut self,
            handle_ref: IORING_HANDLE_REF,
            barrier: BarrierKind,
            user_data: usize,
        ) -> (HRESULT, bool, bool) {
            let mode = select_windows_flush_mode(barrier, self.min_metadata_flush_supported);
            // SAFETY: `self.ring` and `handle_ref` remain live until completion;
            // `IOSQE_FLAGS_DRAIN_PRECEDING_OPS` orders flush strictly after preceding ops.
            let hr = unsafe {
                (self.api.build_flush_file)(
                    self.ring,
                    handle_ref,
                    mode,
                    user_data,
                    IOSQE_FLAGS_DRAIN_PRECEDING_OPS,
                )
            };
            if hr < 0 && mode == FILE_FLUSH_MIN_METADATA && is_windows_min_metadata_unsupported(hr)
            {
                if self.min_metadata_flush_supported {
                    tracing::warn!(
                        target: "amphora.versioned",
                        event = "windows_min_metadata_fallback",
                        hresult = hr,
                        "Windows IORING_OP_FLUSH FILE_FLUSH_MIN_METADATA unsupported; falling back to FILE_FLUSH_DEFAULT on this channel"
                    );
                }
                self.min_metadata_flush_supported = false;
                // SAFETY: The rejected `FILE_FLUSH_MIN_METADATA` call queued no SQE; retrying
                // immediately with `FILE_FLUSH_DEFAULT` stages a single full metadata flush.
                let retry_hr = unsafe {
                    (self.api.build_flush_file)(
                        self.ring,
                        handle_ref,
                        FILE_FLUSH_DEFAULT,
                        user_data,
                        IOSQE_FLAGS_DRAIN_PRECEDING_OPS,
                    )
                };
                return (retry_hr, false, true);
            }
            let used_min_meta = mode == FILE_FLUSH_MIN_METADATA;
            let fell_back = !used_min_meta && barrier != BarrierKind::FullMetadata;
            (hr, used_min_meta, fell_back)
        }

        fn drain_completions(&mut self) {
            loop {
                let mut cqe = IORING_CQE::default();
                // SAFETY: `self.ring` is live and `cqe` is valid writable output storage.
                let pop_hr = unsafe { (self.api.pop_completion)(self.ring, &raw mut cqe) };
                if pop_hr != S_OK {
                    break;
                }
                let (slot_idx, phase) = decode_ud(cqe.UserData);
                if phase == PHASE_REGISTER {
                    continue;
                }
                let Some(slot_opt) = self.slots.get_mut(slot_idx) else {
                    continue;
                };
                let Some(mut state) = *slot_opt else {
                    continue;
                };
                match phase {
                    PHASE_SINGLE => {
                        *slot_opt = None;
                        self.free_slots.push(slot_idx);
                        self.slabs.end_in_flight(state.buf_idx);
                        self.in_flight = self.in_flight.saturating_sub(1);
                        let comp = if cqe.ResultCode < 0 {
                            IoCompletion::failed(
                                state.token,
                                IoRingError::Os {
                                    op: "ioring_op",
                                    code: cqe.ResultCode,
                                },
                            )
                        } else {
                            IoCompletion::ok(
                                state.token,
                                u32::try_from(cqe.Information).unwrap_or(u32::MAX),
                            )
                        };
                        self.ready.push_back(comp);
                    }
                    PHASE_FLUSH_ONLY => {
                        *slot_opt = None;
                        self.free_slots.push(slot_idx);
                        self.slabs.end_in_flight(state.buf_idx);
                        self.in_flight = self.in_flight.saturating_sub(1);
                        let comp = if cqe.ResultCode < 0
                            && state.flush_was_min_metadata
                            && is_windows_min_metadata_unsupported(cqe.ResultCode)
                        {
                            if self.min_metadata_flush_supported {
                                tracing::warn!(
                                    target: "amphora.versioned",
                                    event = "windows_min_metadata_fallback",
                                    hresult = cqe.ResultCode,
                                    "Windows IORING_OP_FLUSH CQE rejected FILE_FLUSH_MIN_METADATA; falling back to FlushFileBuffers on this channel"
                                );
                            }
                            self.min_metadata_flush_supported = false;
                            match self.flush_handle_fallback(state.file_idx) {
                                Ok(()) => {
                                    self.barrier_counts.record(BarrierKind::FullMetadata);
                                    self.barrier_counts.record_fallback();
                                    IoCompletion::ok(state.token, 0)
                                }
                                Err(err) => IoCompletion::failed(state.token, err),
                            }
                        } else if cqe.ResultCode < 0 {
                            IoCompletion::failed(
                                state.token,
                                IoRingError::Os {
                                    op: "ioring_flush",
                                    code: cqe.ResultCode,
                                },
                            )
                        } else {
                            if state.flush_was_min_metadata {
                                let executed =
                                    state.planned_barrier.unwrap_or(BarrierKind::WholeFileData);
                                self.barrier_counts.record(executed);
                            } else {
                                self.barrier_counts.record(BarrierKind::FullMetadata);
                                if state.barrier_fell_back {
                                    self.barrier_counts.record_fallback();
                                }
                            }
                            IoCompletion::ok(state.token, 0)
                        };
                        self.ready.push_back(comp);
                    }
                    PHASE_WRITE => {
                        state.write_hr = Some((cqe.ResultCode, cqe.Information));
                        *slot_opt = Some(state);
                        self.try_finish_linked(slot_idx);
                    }
                    PHASE_FLUSH => {
                        state.flush_hr = Some(cqe.ResultCode);
                        *slot_opt = Some(state);
                        self.try_finish_linked(slot_idx);
                    }
                    _ => {}
                }
            }
        }

        fn try_finish_linked(&mut self, slot_idx: usize) {
            let Some(slot_opt) = self.slots.get_mut(slot_idx) else {
                return;
            };
            let Some(state) = *slot_opt else {
                return;
            };
            let (Some((w_hr, bytes)), Some(f_hr)) = (state.write_hr, state.flush_hr) else {
                return;
            };
            *slot_opt = None;
            self.free_slots.push(slot_idx);
            self.slabs.end_in_flight(state.buf_idx);
            self.in_flight = self.in_flight.saturating_sub(1);
            let comp = if w_hr < 0 {
                IoCompletion::failed(
                    state.token,
                    IoRingError::Os {
                        op: "ioring_write",
                        code: w_hr,
                    },
                )
            } else if bytes == 0 && state.expected_len > 0 {
                IoCompletion::failed(state.token, IoRingError::WriteZero)
            } else if f_hr < 0
                && state.flush_was_min_metadata
                && is_windows_min_metadata_unsupported(f_hr)
            {
                if self.min_metadata_flush_supported {
                    tracing::warn!(
                        target: "amphora.versioned",
                        event = "windows_min_metadata_fallback",
                        hresult = f_hr,
                        "Windows linked IORING_OP_FLUSH rejected FILE_FLUSH_MIN_METADATA; falling back to FlushFileBuffers on this channel"
                    );
                }
                self.min_metadata_flush_supported = false;
                match self.flush_handle_fallback(state.file_idx) {
                    Ok(()) => {
                        self.barrier_counts.record(BarrierKind::FullMetadata);
                        self.barrier_counts.record_fallback();
                        IoCompletion::ok(state.token, u32::try_from(bytes).unwrap_or(u32::MAX))
                    }
                    Err(err) => IoCompletion::failed(state.token, err),
                }
            } else if f_hr < 0 {
                IoCompletion::failed(
                    state.token,
                    IoRingError::Os {
                        op: "ioring_flush",
                        code: f_hr,
                    },
                )
            } else {
                if state.flush_was_min_metadata {
                    let executed = state.planned_barrier.unwrap_or(BarrierKind::WholeFileData);
                    self.barrier_counts.record(executed);
                } else {
                    self.barrier_counts.record(BarrierKind::FullMetadata);
                    if state.barrier_fell_back {
                        self.barrier_counts.record_fallback();
                    }
                }
                IoCompletion::ok(state.token, u32::try_from(bytes).unwrap_or(u32::MAX))
            };
            self.ready.push_back(comp);
        }

        fn pending_total(&self) -> usize {
            usize::try_from(self.in_flight)
                .unwrap_or(usize::MAX)
                .saturating_add(self.ready.len())
        }
    }

    impl IoRingBackend for WindowsIoRingBackend {
        fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()> {
            self.try_refresh_registered_buffers_when_idle();
            if self.lost {
                return Err(IoRingError::BackendLost {
                    reason: "windows ioring wait failed with in-flight buffers",
                }
                .into());
            }
            validate_submission(self.files.len(), &self.slabs, file_off, dst)?;
            if self.pending_total()
                >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX)
                || !sq_has_room(self.sq_pending, self.sq_capacity, 1)
            {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let Some(slot_idx) = self.free_slots.pop() else {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let handle_ref = match self.handle_ref(dst.file_idx) {
                Ok(h) => h,
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let buf_ref = match self.buffer_ref(dst) {
                Ok(b) => b,
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let _ = self.slabs.begin_in_flight(dst.buf_idx)?;
            // SAFETY: `self.ring` is live, `handle_ref` and `buf_ref` reference pinned resources
            // kept alive until completion.
            let hr = unsafe {
                (self.api.build_read_file)(
                    self.ring,
                    handle_ref,
                    buf_ref,
                    dst.len,
                    file_off,
                    encode_ud(slot_idx, PHASE_SINGLE),
                    IOSQE_FLAGS_NONE,
                )
            };
            if hr < 0 {
                self.slabs.end_in_flight(dst.buf_idx);
                self.free_slots.push(slot_idx);
                return Err(IoRingError::Os {
                    op: "BuildIoRingReadFile",
                    code: hr,
                }
                .into());
            }
            self.sq_pending = self.sq_pending.saturating_add(1);
            if let Some(slot) = self.slots.get_mut(slot_idx) {
                *slot = Some(WinOpSlot {
                    token,
                    file_idx: dst.file_idx,
                    buf_idx: dst.buf_idx,
                    expected_len: dst.len,
                    planned_barrier: None,
                    flush_was_min_metadata: false,
                    barrier_fell_back: false,
                    write_hr: None,
                    flush_hr: None,
                });
            }
            self.in_flight = self.in_flight.saturating_add(1);
            Ok(())
        }

        fn submit_write_with_barrier(
            &mut self,
            token: u32,
            file_off: u64,
            src: RegisteredSlice,
            _hint: WriteStreamHint,
            barrier: Option<BarrierKind>,
        ) -> Result<()> {
            self.try_refresh_registered_buffers_when_idle();
            if self.lost {
                return Err(IoRingError::BackendLost {
                    reason: "windows ioring wait failed with in-flight buffers",
                }
                .into());
            }
            validate_submission(self.files.len(), &self.slabs, file_off, src)?;
            let pure_flush = src.len == 0 && barrier.is_some();
            let sq_needed: u32 = if barrier.is_some() && !pure_flush {
                2
            } else {
                1
            };
            if self.pending_total()
                >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX)
                || !sq_has_room(self.sq_pending, self.sq_capacity, sq_needed)
            {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let Some(slot_idx) = self.free_slots.pop() else {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let handle_ref = match self.handle_ref(src.file_idx) {
                Ok(h) => h,
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            if let Some(kind) = barrier.filter(|_| pure_flush) {
                let _ = self.slabs.begin_in_flight(src.buf_idx)?;
                let (f_hr, flush_was_min_metadata, barrier_fell_back) = self
                    .build_flush_sqe_with_fallback(
                        handle_ref,
                        kind,
                        encode_ud(slot_idx, PHASE_FLUSH_ONLY),
                    );
                if f_hr < 0 {
                    self.slabs.end_in_flight(src.buf_idx);
                    self.free_slots.push(slot_idx);
                    return Err(IoRingError::Os {
                        op: "BuildIoRingFlushFile",
                        code: f_hr,
                    }
                    .into());
                }
                self.sq_pending = self.sq_pending.saturating_add(1);
                if let Some(slot) = self.slots.get_mut(slot_idx) {
                    *slot = Some(WinOpSlot {
                        token,
                        file_idx: src.file_idx,
                        buf_idx: src.buf_idx,
                        expected_len: 0,
                        planned_barrier: Some(kind),
                        flush_was_min_metadata,
                        barrier_fell_back,
                        write_hr: None,
                        flush_hr: None,
                    });
                }
                self.in_flight = self.in_flight.saturating_add(1);
                return Ok(());
            }
            let buf_ref = match self.buffer_ref(src) {
                Ok(b) => b,
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let _ = self.slabs.begin_in_flight(src.buf_idx)?;
            let write_phase = if barrier.is_some() {
                PHASE_WRITE
            } else {
                PHASE_SINGLE
            };
            // SAFETY: `self.ring`, `handle_ref`, and `buf_ref` remain valid until completion.
            let w_hr = unsafe {
                (self.api.build_write_file)(
                    self.ring,
                    handle_ref,
                    buf_ref,
                    src.len,
                    file_off,
                    FILE_WRITE_FLAGS_NONE,
                    encode_ud(slot_idx, write_phase),
                    IOSQE_FLAGS_NONE,
                )
            };
            if w_hr < 0 {
                self.slabs.end_in_flight(src.buf_idx);
                self.free_slots.push(slot_idx);
                return Err(IoRingError::Os {
                    op: "BuildIoRingWriteFile",
                    code: w_hr,
                }
                .into());
            }
            self.sq_pending = self.sq_pending.saturating_add(1);
            let mut flush_was_min_metadata = false;
            let mut barrier_fell_back = false;
            if let Some(kind) = barrier {
                let (f_hr, used_min_meta, fell_back) = self.build_flush_sqe_with_fallback(
                    handle_ref,
                    kind,
                    encode_ud(slot_idx, PHASE_FLUSH),
                );
                if f_hr < 0 {
                    // The write SQE is already staged in the kernel SQ; keep its slot and slab
                    // pinned and mark the ring lost so no later submit can execute or alias it.
                    self.lost = true;
                    let _ = Arc::into_raw(Arc::clone(&self.slabs));
                    return Err(IoRingError::Os {
                        op: "BuildIoRingFlushFile",
                        code: f_hr,
                    }
                    .into());
                }
                flush_was_min_metadata = used_min_meta;
                barrier_fell_back = fell_back;
                self.sq_pending = self.sq_pending.saturating_add(1);
            }
            if let Some(slot) = self.slots.get_mut(slot_idx) {
                *slot = Some(WinOpSlot {
                    token,
                    file_idx: src.file_idx,
                    buf_idx: src.buf_idx,
                    expected_len: src.len,
                    planned_barrier: barrier,
                    flush_was_min_metadata,
                    barrier_fell_back,
                    write_hr: None,
                    flush_hr: None,
                });
            }
            self.in_flight = self.in_flight.saturating_add(1);
            Ok(())
        }

        fn flush_and_wait(
            &mut self,
            min_complete: usize,
            out: &mut [IoCompletion],
        ) -> Result<usize> {
            if self.lost {
                let written = drain_ready_queue(&mut self.ready, out);
                if written > 0 || !self.ready.is_empty() {
                    return Ok(written);
                }
                return Err(IoRingError::BackendLost {
                    reason: "windows ioring wait failed with in-flight buffers",
                }
                .into());
            }
            let total_avail = self
                .ready
                .len()
                .saturating_add(usize::try_from(self.in_flight).unwrap_or(usize::MAX));
            let target = min_complete.min(out.len()).min(total_avail);

            if self.in_flight > 0 || self.sq_pending > 0 {
                let wait_ops = if self.ready.len() >= target {
                    0u32
                } else {
                    u32::try_from(target.saturating_sub(self.ready.len())).unwrap_or(1)
                };
                let mut submitted = 0u32;
                // SAFETY: `self.ring` is live; `submitted` is valid writable storage.
                let hr = unsafe {
                    (self.api.submit_io_ring)(self.ring, wait_ops, INFINITE, &raw mut submitted)
                };
                if hr < 0 {
                    self.lost = true;
                    let _ = Arc::into_raw(Arc::clone(&self.slabs));
                    let written = drain_ready_queue(&mut self.ready, out);
                    if written > 0 {
                        return Ok(written);
                    }
                    return Err(IoRingError::Os {
                        op: "SubmitIoRing",
                        code: hr,
                    }
                    .into());
                }
                self.sq_pending = self.sq_pending.saturating_sub(submitted);
                self.drain_completions();
                while self.ready.len() < target && self.in_flight > 0 {
                    // SAFETY: Wait event-driven for the next completion CQE.
                    let wait_hr = unsafe {
                        (self.api.submit_io_ring)(self.ring, 1, INFINITE, &raw mut submitted)
                    };
                    if wait_hr < 0 {
                        self.lost = true;
                        let _ = Arc::into_raw(Arc::clone(&self.slabs));
                        let written = drain_ready_queue(&mut self.ready, out);
                        if written > 0 {
                            return Ok(written);
                        }
                        return Err(IoRingError::Os {
                            op: "SubmitIoRing",
                            code: wait_hr,
                        }
                        .into());
                    }
                    self.sq_pending = self.sq_pending.saturating_sub(submitted);
                    self.drain_completions();
                }
            }
            self.try_refresh_registered_buffers_when_idle();

            Ok(drain_ready_queue(&mut self.ready, out))
        }

        fn register_slab_bank(&mut self, len: usize) -> Result<u16> {
            let idx = self.slabs.register_bank(len)?;
            self.buffers_dirty = true;
            // Register immediately only when idle; while bank-0 I/O is in flight, new banks
            // execute via `IORING_REF_RAW` without stalling or invalidating active slots.
            self.try_refresh_registered_buffers_when_idle();
            Ok(idx)
        }

        fn capabilities(&self) -> BackendCapabilities {
            BackendCapabilities {
                registered_buffers: true,
                fdp_hints: false,
                native_ring: true,
                fallback_reason: None,
            }
        }

        fn slab_registry(&self) -> &SlabBankRegistry {
            &self.slabs
        }

        fn registered_file(&self, file_idx: u16) -> Option<&std::fs::File> {
            self.files.get(usize::from(file_idx))
        }

        fn barrier_counts(&self) -> BarrierCounts {
            self.barrier_counts
        }
    }

    struct IocpOpSlot {
        overlapped: Option<Box<OVERLAPPED>>,
        token: u32,
        file_idx: u16,
        buf_idx: u16,
        barrier: Option<BarrierKind>,
        active: bool,
    }

    // SAFETY: `OVERLAPPED` is exclusively owned inside `IocpOpSlot` on a single-owner backend.
    unsafe impl Send for IocpOpSlot {}

    /// Overlapped Win32 IOCP + `FlushFileBuffers` fallback backend used automatically on pre-Win11
    /// / Server 2019 systems when `CreateIoRing` is missing or returns `ERROR_NOT_SUPPORTED`.
    pub(super) struct WindowsIocpFallbackBackend {
        iocp: HANDLE,
        files: Box<[std::fs::File]>,
        slabs: Arc<SlabBankRegistry>,
        config: IoRingConfig,
        caps: BackendCapabilities,
        barrier_counts: BarrierCounts,
        slots: Box<[IocpOpSlot]>,
        free_slots: Vec<usize>,
        ready: VecDeque<IoCompletion>,
        in_flight: u32,
        lost: bool,
    }

    // SAFETY: Single-owner IOCP handle and overlapped slots (`&mut self`).
    unsafe impl Send for WindowsIocpFallbackBackend {}

    impl Drop for WindowsIocpFallbackBackend {
        fn drop(&mut self) {
            if !self.iocp.is_null() && self.iocp != INVALID_HANDLE_VALUE {
                if !self.lost {
                    // Drain all pending overlapped completions before releasing `self.slots` and
                    // `self.slabs`; if draining fails, leak `slabs` and active `OVERLAPPED` boxes
                    // so kernel DMA / IRP completion can never touch freed memory.
                    while self.in_flight > 0 {
                        let mut transferred = 0u32;
                        let mut key = 0usize;
                        let mut overlapped_ptr: *mut OVERLAPPED = std::ptr::null_mut();
                        // SAFETY: `self.iocp` is live until closed below.
                        let _ = unsafe {
                            GetQueuedCompletionStatus(
                                self.iocp,
                                &raw mut transferred,
                                &raw mut key,
                                &raw mut overlapped_ptr,
                                INFINITE,
                            )
                        };
                        if overlapped_ptr.is_null() {
                            self.lost = true;
                            self.leak_in_flight_dma();
                            break;
                        }
                        if let Some(slot_idx) = self.find_slot_by_overlapped(overlapped_ptr) {
                            if let Some(slot) = self.slots.get_mut(slot_idx) {
                                slot.active = false;
                            }
                        }
                        self.in_flight = self.in_flight.saturating_sub(1);
                    }
                }
                // SAFETY: `self.iocp` was created by `CreateIoCompletionPort` and owned solely here.
                let _ = unsafe { CloseHandle(self.iocp) };
                self.iocp = std::ptr::null_mut();
            }
        }
    }

    impl WindowsIocpFallbackBackend {
        pub(super) fn open_or_posix(
            files: Vec<std::fs::File>,
            config: IoRingConfig,
            budget: Option<Arc<dyn memory::Source>>,
            fallback_reason: &'static str,
        ) -> Result<Box<dyn IoRingBackend>> {
            config.validate()?;
            // SAFETY: Creates a new unassociated I/O completion port.
            let iocp =
                unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1) };
            if iocp.is_null() {
                return Ok(Box::new(PosixRingBackend::open(
                    files,
                    config,
                    budget,
                    Some(fallback_reason),
                )?));
            }
            struct IocpHandleGuard {
                iocp: HANDLE,
            }
            impl IocpHandleGuard {
                fn handle(&self) -> HANDLE {
                    self.iocp
                }
                fn take(mut self) -> HANDLE {
                    let h = self.iocp;
                    self.iocp = std::ptr::null_mut();
                    h
                }
            }
            impl Drop for IocpHandleGuard {
                fn drop(&mut self) {
                    if !self.iocp.is_null() && self.iocp != INVALID_HANDLE_VALUE {
                        // SAFETY: `self.iocp` was created by `CreateIoCompletionPort` and owned solely here.
                        let _ = unsafe { CloseHandle(self.iocp) };
                    }
                }
            }
            let iocp_guard = IocpHandleGuard { iocp };
            let mut all_attached = true;
            for (idx, file) in files.iter().enumerate() {
                // SAFETY: Associates `file`'s Win32 handle with `iocp`; fails cleanly if the
                // caller opened the handle without `FILE_FLAG_OVERLAPPED`.
                let attached = unsafe {
                    CreateIoCompletionPort(file.as_raw_handle(), iocp_guard.handle(), idx, 0)
                };
                if attached.is_null() {
                    all_attached = false;
                    break;
                }
            }
            if !all_attached {
                drop(iocp_guard);
                return Ok(Box::new(PosixRingBackend::open(
                    files,
                    config,
                    budget,
                    Some(fallback_reason),
                )?));
            }
            let slabs = Arc::new(SlabBankRegistry::new(
                config.max_slab_banks,
                config.alignment_bytes,
                budget,
            )?);
            let qcap =
                usize::try_from(config.queue_depth).map_err(|_| LimboError::IntegerOverflow)?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(qcap)
                .map_err(|_| LimboError::OutOfMemory)?;
            for _ in 0..qcap {
                // SAFETY: `OVERLAPPED` is a plain zero-initializable Win32 C struct.
                let ov = unsafe { std::mem::zeroed::<OVERLAPPED>() };
                slots.push(IocpOpSlot {
                    overlapped: Some(Box::new(ov)),
                    token: 0,
                    file_idx: 0,
                    buf_idx: 0,
                    barrier: None,
                    active: false,
                });
            }
            let mut free_slots = Vec::new();
            free_slots
                .try_reserve_exact(qcap)
                .map_err(|_| LimboError::OutOfMemory)?;
            for i in (0..qcap).rev() {
                free_slots.push(i);
            }
            let mut ready = VecDeque::new();
            ready
                .try_reserve_exact(qcap)
                .map_err(|_| LimboError::OutOfMemory)?;

            Ok(Box::new(Self {
                iocp: iocp_guard.take(),
                files: files.into_boxed_slice(),
                slabs,
                config,
                caps: BackendCapabilities {
                    registered_buffers: false,
                    fdp_hints: false,
                    native_ring: false,
                    fallback_reason: Some(fallback_reason),
                },
                barrier_counts: BarrierCounts::new(),
                slots: slots.into_boxed_slice(),
                free_slots,
                ready,
                in_flight: 0,
                lost: false,
            }))
        }

        fn pending_total(&self) -> usize {
            usize::try_from(self.in_flight)
                .unwrap_or(usize::MAX)
                .saturating_add(self.ready.len())
        }

        fn leak_in_flight_dma(&mut self) {
            let _ = Arc::into_raw(Arc::clone(&self.slabs));
            for slot in &mut self.slots {
                if slot.active {
                    if let Some(ov) = slot.overlapped.take() {
                        let _ = Box::into_raw(ov);
                    }
                }
            }
        }

        fn find_slot_by_overlapped(&self, ptr: *const OVERLAPPED) -> Option<usize> {
            self.slots.iter().position(|s| {
                s.active
                    && s.overlapped
                        .as_deref()
                        .is_some_and(|ov| std::ptr::eq(ov, ptr))
            })
        }
    }

    impl IoRingBackend for WindowsIocpFallbackBackend {
        fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<()> {
            if self.lost {
                return Err(IoRingError::BackendLost {
                    reason: "windows iocp wait failed with in-flight buffers",
                }
                .into());
            }
            validate_submission(self.files.len(), &self.slabs, file_off, dst)?;
            if self.pending_total()
                >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX)
            {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let Some(slot_idx) = self.free_slots.pop() else {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let Some(bank) = self.slabs.bank(dst.buf_idx) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidBank {
                    buf_idx: dst.buf_idx,
                }
                .into());
            };
            let ptr = match bank.subslice_mut_ptr(dst.buf_offset, dst.len) {
                Ok(p) => p,
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let Some(file) = self.files.get(usize::from(dst.file_idx)) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidFile {
                    file_idx: dst.file_idx,
                }
                .into());
            };
            let handle = file.as_raw_handle();
            let Some(slot) = self.slots.get_mut(slot_idx) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let Some(ov) = slot.overlapped.as_deref_mut() else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::BackendLost {
                    reason: "windows iocp overlapped slot missing",
                }
                .into());
            };
            // SAFETY: Zero-initialize `OVERLAPPED` and set 64-bit file offset.
            *ov = unsafe { std::mem::zeroed::<OVERLAPPED>() };
            ov.Anonymous.Anonymous.Offset = u32::try_from(file_off & 0xFFFF_FFFF).unwrap_or(0);
            ov.Anonymous.Anonymous.OffsetHigh =
                u32::try_from(file_off.wrapping_shr(32)).unwrap_or(0);
            let ov_ptr: *mut OVERLAPPED = std::ptr::from_mut(ov);
            slot.token = token;
            slot.file_idx = dst.file_idx;
            slot.buf_idx = dst.buf_idx;
            slot.barrier = None;
            slot.active = true;

            let _ = self.slabs.begin_in_flight(dst.buf_idx)?;
            // SAFETY: `handle`, `ptr`, and `ov_ptr` (heap-pinned `Box`) stay alive until the IOCP
            // completion packet arrives (or are leaked if wait/drain fails).
            let ok = unsafe { ReadFile(handle, ptr, dst.len, std::ptr::null_mut(), ov_ptr) };
            if ok == 0 {
                // SAFETY: `GetLastError` reads thread-local Win32 error immediately after `ReadFile`.
                let err = unsafe { GetLastError() };
                if err == ERROR_HANDLE_EOF {
                    if let Some(s) = self.slots.get_mut(slot_idx) {
                        s.active = false;
                    }
                    self.free_slots.push(slot_idx);
                    self.slabs.end_in_flight(dst.buf_idx);
                    self.ready.push_back(IoCompletion::ok(token, 0));
                    return Ok(());
                }
                if err != ERROR_IO_PENDING {
                    if let Some(s) = self.slots.get_mut(slot_idx) {
                        s.active = false;
                    }
                    self.free_slots.push(slot_idx);
                    self.slabs.end_in_flight(dst.buf_idx);
                    return Err(IoRingError::Os {
                        op: "ReadFile",
                        code: i32::from_ne_bytes(err.to_ne_bytes()),
                    }
                    .into());
                }
            }
            self.in_flight = self.in_flight.saturating_add(1);
            Ok(())
        }

        fn submit_write_with_barrier(
            &mut self,
            token: u32,
            file_off: u64,
            src: RegisteredSlice,
            _hint: WriteStreamHint,
            barrier: Option<BarrierKind>,
        ) -> Result<()> {
            if self.lost {
                return Err(IoRingError::BackendLost {
                    reason: "windows iocp wait failed with in-flight buffers",
                }
                .into());
            }
            validate_submission(self.files.len(), &self.slabs, file_off, src)?;
            if self.pending_total()
                >= usize::try_from(self.config.queue_depth).unwrap_or(usize::MAX)
            {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            }
            let Some(slot_idx) = self.free_slots.pop() else {
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let Some(bank) = self.slabs.bank(src.buf_idx) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidBank {
                    buf_idx: src.buf_idx,
                }
                .into());
            };
            let ptr = match bank.subslice_mut_ptr(src.buf_offset, src.len) {
                Ok(p) => p.cast_const(),
                Err(e) => {
                    self.free_slots.push(slot_idx);
                    return Err(e.into());
                }
            };
            let Some(file) = self.files.get(usize::from(src.file_idx)) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::InvalidFile {
                    file_idx: src.file_idx,
                }
                .into());
            };
            let handle = file.as_raw_handle();
            let Some(slot) = self.slots.get_mut(slot_idx) else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::QueueFull {
                    capacity: self.config.queue_depth,
                }
                .into());
            };
            let Some(ov) = slot.overlapped.as_deref_mut() else {
                self.free_slots.push(slot_idx);
                return Err(IoRingError::BackendLost {
                    reason: "windows iocp overlapped slot missing",
                }
                .into());
            };
            // SAFETY: Zero-initialize `OVERLAPPED` and populate 64-bit file offset.
            *ov = unsafe { std::mem::zeroed::<OVERLAPPED>() };
            ov.Anonymous.Anonymous.Offset = u32::try_from(file_off & 0xFFFF_FFFF).unwrap_or(0);
            ov.Anonymous.Anonymous.OffsetHigh =
                u32::try_from(file_off.wrapping_shr(32)).unwrap_or(0);
            let ov_ptr: *mut OVERLAPPED = std::ptr::from_mut(ov);
            slot.token = token;
            slot.file_idx = src.file_idx;
            slot.buf_idx = src.buf_idx;
            slot.barrier = barrier;
            slot.active = true;

            let _ = self.slabs.begin_in_flight(src.buf_idx)?;
            // SAFETY: `handle`, `ptr`, and heap-pinned `ov_ptr` outlive the async write (or are
            // leaked if wait/drain fails).
            let ok = unsafe { WriteFile(handle, ptr, src.len, std::ptr::null_mut(), ov_ptr) };
            if ok == 0 {
                // SAFETY: `GetLastError` reads thread-local Win32 error immediately after `WriteFile`.
                let err = unsafe { GetLastError() };
                if err != ERROR_IO_PENDING {
                    if let Some(s) = self.slots.get_mut(slot_idx) {
                        s.active = false;
                    }
                    self.free_slots.push(slot_idx);
                    self.slabs.end_in_flight(src.buf_idx);
                    return Err(IoRingError::Os {
                        op: "WriteFile",
                        code: i32::from_ne_bytes(err.to_ne_bytes()),
                    }
                    .into());
                }
            }
            self.in_flight = self.in_flight.saturating_add(1);
            Ok(())
        }

        fn flush_and_wait(
            &mut self,
            min_complete: usize,
            out: &mut [IoCompletion],
        ) -> Result<usize> {
            if self.lost {
                let written = drain_ready_queue(&mut self.ready, out);
                if written > 0 || !self.ready.is_empty() {
                    return Ok(written);
                }
                return Err(IoRingError::BackendLost {
                    reason: "windows iocp wait failed with in-flight buffers",
                }
                .into());
            }
            let total_avail = self
                .ready
                .len()
                .saturating_add(usize::try_from(self.in_flight).unwrap_or(usize::MAX));
            let target = min_complete.min(out.len()).min(total_avail);

            while self.ready.len() < target && self.in_flight > 0 {
                let mut transferred = 0u32;
                let mut key = 0usize;
                let mut overlapped_ptr: *mut OVERLAPPED = std::ptr::null_mut();
                // SAFETY: `self.iocp` is live; waits event-driven with `INFINITE` (zero polling).
                let ok = unsafe {
                    GetQueuedCompletionStatus(
                        self.iocp,
                        &raw mut transferred,
                        &raw mut key,
                        &raw mut overlapped_ptr,
                        INFINITE,
                    )
                };
                if overlapped_ptr.is_null() {
                    // SAFETY: Read error code for failed IOCP dequeue.
                    let err = unsafe { GetLastError() };
                    self.lost = true;
                    self.leak_in_flight_dma();
                    let written = drain_ready_queue(&mut self.ready, out);
                    if written > 0 {
                        return Ok(written);
                    }
                    return Err(IoRingError::Os {
                        op: "GetQueuedCompletionStatus",
                        code: i32::from_ne_bytes(err.to_ne_bytes()),
                    }
                    .into());
                }
                let Some(slot_idx) = self.find_slot_by_overlapped(overlapped_ptr) else {
                    continue;
                };
                let (token, file_idx, buf_idx, barrier) = match self.slots.get_mut(slot_idx) {
                    Some(slot) => {
                        slot.active = false;
                        (slot.token, slot.file_idx, slot.buf_idx, slot.barrier)
                    }
                    None => continue,
                };
                self.free_slots.push(slot_idx);
                self.slabs.end_in_flight(buf_idx);
                self.in_flight = self.in_flight.saturating_sub(1);

                let comp = if ok == 0 {
                    // SAFETY: Read Win32 error code for the completed failed packet.
                    let err = unsafe { GetLastError() };
                    if err == ERROR_HANDLE_EOF {
                        IoCompletion::ok(token, transferred)
                    } else {
                        IoCompletion::failed(
                            token,
                            IoRingError::Os {
                                op: "iocp_io",
                                code: i32::from_ne_bytes(err.to_ne_bytes()),
                            },
                        )
                    }
                } else if let Some(planned) = barrier {
                    let flush_ok = self.files.get(usize::from(file_idx)).is_some_and(|f| {
                        // SAFETY: `f` owns a live Win32 file handle.
                        unsafe { FlushFileBuffers(f.as_raw_handle()) != 0 }
                    });
                    if flush_ok {
                        self.barrier_counts.record(BarrierKind::FullMetadata);
                        if planned != BarrierKind::FullMetadata {
                            self.barrier_counts.record_fallback();
                        }
                        IoCompletion::ok(token, transferred)
                    } else {
                        // SAFETY: Read Win32 error code immediately after `FlushFileBuffers`.
                        let err = unsafe { GetLastError() };
                        IoCompletion::failed(
                            token,
                            IoRingError::Os {
                                op: "FlushFileBuffers",
                                code: i32::from_ne_bytes(err.to_ne_bytes()),
                            },
                        )
                    }
                } else {
                    IoCompletion::ok(token, transferred)
                };
                self.ready.push_back(comp);
            }

            Ok(drain_ready_queue(&mut self.ready, out))
        }

        fn register_slab_bank(&mut self, len: usize) -> Result<u16> {
            self.slabs.register_bank(len)
        }

        fn capabilities(&self) -> BackendCapabilities {
            self.caps
        }

        fn slab_registry(&self) -> &SlabBankRegistry {
            &self.slabs
        }

        fn registered_file(&self, file_idx: u16) -> Option<&std::fs::File> {
            self.files.get(usize::from(file_idx))
        }

        fn barrier_counts(&self) -> BarrierCounts {
            self.barrier_counts
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn windows_flush_mode_and_hresult_constants_match_windows_sys() {
            assert_eq!(super::super::WIN_FILE_FLUSH_DEFAULT, FILE_FLUSH_DEFAULT);
            assert_eq!(
                super::super::WIN_FILE_FLUSH_MIN_METADATA,
                FILE_FLUSH_MIN_METADATA
            );
            assert!(is_windows_min_metadata_unsupported(E_NOTIMPL));
            assert!(is_windows_min_metadata_unsupported(
                IORING_E_REQUIRED_FLAG_NOT_SUPPORTED
            ));
        }

        #[test]
        fn sq_has_room_guards_write_flush_pair_and_overflow() {
            assert!(!sq_has_room(0, 0, 2));
            assert!(!sq_has_room(0, 1, 2));
            assert!(sq_has_room(0, 2, 2));
            assert!(sq_has_room(6, 8, 2));
            assert!(!sq_has_room(7, 8, 2));
            assert!(sq_has_room(7, 8, 1));
            assert!(!sq_has_room(8, 8, 1));
            assert!(!sq_has_room(u32::MAX, u32::MAX, 1));
            assert!(!sq_has_room(u32::MAX - 1, u32::MAX, 2));
        }
    }
}

#[cfg(target_os = "windows")]
pub use windows_ioring::WindowsIoRingBackend;

/// Atomically replaces `to` with `from` on Windows using `MoveFileExW` with
/// `MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH` (`CLAUDE.md §12` allowlist;
/// `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
#[cfg(target_os = "windows")]
pub(super) fn atomic_replace_file(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };

    let from_wide: Vec<u16> = from.as_os_str().encode_wide().chain(Some(0)).collect();
    let to_wide: Vec<u16> = to.as_os_str().encode_wide().chain(Some(0)).collect();
    // SAFETY: `from_wide` and `to_wide` are valid NUL-terminated UTF-16 buffers that outlive
    // the synchronous `MoveFileExW` call; `MoveFileExW` returns 0 on failure and sets last error.
    let ok = unsafe {
        MoveFileExW(
            from_wide.as_ptr(),
            to_wide.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Opens a file handle configured for [`IoRingBackend`] usage on the host OS
/// (read+write, creating when `create == true`; sets `FILE_FLAG_OVERLAPPED` on Windows so
/// pre-Win11 IOCP fallback can run asynchronously without falling back to synchronous I/O).
pub fn open_ring_file(path: &Path, create: bool) -> Result<std::fs::File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create(create).truncate(false);
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;
        opts.custom_flags(FILE_FLAG_OVERLAPPED);
    }
    opts.open(path)
        .map_err(|e| crate::error::io_error(e, "an open"))
}

/// Opens the best native [`IoRingBackend`] available on this host, falling back automatically
/// with typed [`BackendCapabilities::fallback_reason`] whenever the kernel or OS declines native
/// ring creation (`ENOSYS`/`EPERM` on Linux seccomp, missing `CreateIoRing` / `ERROR_NOT_SUPPORTED`
/// on pre-Windows 11).
pub fn open_backend(
    files: Vec<std::fs::File>,
    config: IoRingConfig,
    budget: Option<Arc<dyn memory::Source>>,
) -> Result<Box<dyn IoRingBackend>> {
    open_backend_with_probe(files, config, budget, ProbeOverride::Auto)
}

/// Opens an [`IoRingBackend`] with an explicit [`ProbeOverride`] so tests (`S6.2.1`) can verify
/// automatic fallback transitions deterministically on any host.
pub fn open_backend_with_probe(
    files: Vec<std::fs::File>,
    config: IoRingConfig,
    budget: Option<Arc<dyn memory::Source>>,
    probe: ProbeOverride,
) -> Result<Box<dyn IoRingBackend>> {
    config.validate()?;
    if let ProbeOverride::ForceFailure(failure) = probe {
        #[cfg(target_os = "windows")]
        {
            return windows_ioring::WindowsIocpFallbackBackend::open_or_posix(
                files,
                config,
                budget,
                failure.fallback_reason(),
            );
        }
        #[cfg(not(target_os = "windows"))]
        {
            return Ok(Box::new(PosixRingBackend::open(
                files,
                config,
                budget,
                Some(failure.fallback_reason()),
            )?));
        }
    }

    #[cfg(target_os = "macos")]
    {
        match MacOsRingBackend::try_open(files, config, budget.clone()) {
            Ok(backend) => Ok(Box::new(backend)),
            Err(NativeOpenError::Fallback { files, failure }) => Ok(Box::new(
                PosixRingBackend::open(files, config, budget, Some(failure.fallback_reason()))?,
            )),
            Err(NativeOpenError::Fatal(err)) => Err(err),
        }
    }

    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    {
        match LinuxUringBackend::try_open(files, config, budget.clone()) {
            Ok(backend) => Ok(Box::new(backend)),
            Err(NativeOpenError::Fallback { files, failure }) => Ok(Box::new(
                PosixRingBackend::open(files, config, budget, Some(failure.fallback_reason()))?,
            )),
            Err(NativeOpenError::Fatal(err)) => Err(err),
        }
    }

    #[cfg(all(target_os = "linux", not(feature = "io_uring")))]
    {
        Ok(Box::new(PosixRingBackend::open(
            files,
            config,
            budget,
            Some(NativeProbeFailure::LinuxFeatureDisabled.fallback_reason()),
        )?))
    }

    #[cfg(target_os = "windows")]
    {
        match WindowsIoRingBackend::try_open(files, config, budget.clone()) {
            Ok(backend) => Ok(Box::new(backend)),
            Err(NativeOpenError::Fallback { files, failure }) => {
                windows_ioring::WindowsIocpFallbackBackend::open_or_posix(
                    files,
                    config,
                    budget,
                    failure.fallback_reason(),
                )
            }
            Err(NativeOpenError::Fatal(err)) => Err(err),
        }
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        Ok(Box::new(PosixRingBackend::open(
            files,
            config,
            budget,
            Some("portable posix fallback"),
        )?))
    }
}

/// Coarse userspace shared-memory clocks and OS-queried tick resolution for bounding parallel
/// `commit_sec` deadlines without executing serializing timer instructions (`ISB` / `LFENCE`) or
/// syscalls on the steady-state commit hot path (`CLAUDE.md §12`, `AC-T1.12.4`).
pub(crate) mod coarse_clock {
    use super::OnceLock;
    #[cfg(all(
        not(miri),
        any(target_os = "macos", target_os = "linux", target_os = "windows")
    ))]
    use super::{AtomicU64, Ordering};

    /// Cold-path snapshot used to compute a conservative coarse-clock deadline strictly before
    /// the next wall-clock second boundary.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) struct CoarseDeadlineBasis {
        /// Coarse clock reading in nanoseconds (same domain as [`now_ns`]).
        pub(crate) coarse_now_ns: u64,
        /// Conservative lag bound in nanoseconds (`os_tick_ns + max_observed_lag_ns`),
        /// derived from the OS tick quantum and runtime-observed coarse-vs-exact lag.
        pub(crate) lag_bound_ns: u64,
        /// Whether `coarse_now_ns` is an NTP-disciplined Unix wall clock (`true` on Linux
        /// `CLOCK_REALTIME_COARSE` and Windows `GetSystemTimeAsFileTime`) rather than a raw
        /// unadjusted monotonic counter (`false` on macOS `CLOCK_MONOTONIC_RAW_APPROX`).
        pub(crate) tracks_wall_clock: bool,
    }

    #[cfg(all(
        not(miri),
        any(target_os = "macos", target_os = "linux", target_os = "windows")
    ))]
    static MAX_OBSERVED_LAG_NS: AtomicU64 = AtomicU64::new(0);

    #[cfg(all(
        not(miri),
        any(target_os = "macos", target_os = "linux", target_os = "windows")
    ))]
    #[inline]
    fn record_observed_lag_ns(observed_lag_ns: u64) -> u64 {
        let cur = MAX_OBSERVED_LAG_NS.load(Ordering::Acquire);
        if observed_lag_ns > cur {
            MAX_OBSERVED_LAG_NS
                .fetch_max(observed_lag_ns, Ordering::AcqRel)
                .max(observed_lag_ns)
        } else {
            cur
        }
    }

    #[cfg(all(target_os = "macos", not(miri)))]
    mod imp {
        use super::{record_observed_lag_ns, CoarseDeadlineBasis, OnceLock};

        const NS_PER_US: u64 = 1_000;

        /// Matches Darwin `<sys/time.h> struct clockinfo` returned by `CTL_KERN`/`KERN_CLOCKRATE`.
        #[repr(C)]
        struct ClockInfo {
            hz: libc::c_int,
            tick: libc::c_int,
            _tickadj: libc::c_int,
            _stathz: libc::c_int,
            _profhz: libc::c_int,
        }

        extern "C" {
            fn clock_gettime_nsec_np(clock_id: libc::clockid_t) -> u64;
        }

        pub(super) fn os_tick_ns() -> u64 {
            static OS_TICK_NS: OnceLock<u64> = OnceLock::new();
            *OS_TICK_NS.get_or_init(|| {
                let mut mib = [libc::CTL_KERN, libc::KERN_CLOCKRATE];
                let mut info = std::mem::MaybeUninit::<ClockInfo>::zeroed();
                let mut len: libc::size_t = std::mem::size_of::<ClockInfo>();
                // SAFETY: `mib` has 2 valid `c_int` entries matching `namelen = 2`; `info`
                // provides `size_of::<ClockInfo>()` writable bytes matching Darwin
                // `<sys/time.h> struct clockinfo`; `newp` is null with `newlen = 0`.
                let rc = unsafe {
                    libc::sysctl(
                        mib.as_mut_ptr(),
                        2,
                        info.as_mut_ptr().cast::<libc::c_void>(),
                        &mut len,
                        std::ptr::null_mut(),
                        0,
                    )
                };
                if rc == 0 && len == std::mem::size_of::<ClockInfo>() {
                    // SAFETY: `sysctl` returned `0` and filled all bytes of `ClockInfo`.
                    let info = unsafe { info.assume_init() };
                    if info.hz <= 0 {
                        return 0;
                    }
                    u64::try_from(info.tick)
                        .ok()
                        .and_then(|us| us.checked_mul(NS_PER_US))
                        .unwrap_or(0)
                } else {
                    0
                }
            })
        }

        #[inline]
        pub(super) fn now_ns() -> u64 {
            // SAFETY: `clock_gettime_nsec_np` is a Darwin libSystem C ABI function taking a
            // clock ID by value with no pointer dereferences or preconditions;
            // `CLOCK_MONOTONIC_RAW_APPROX` reads the kernel-maintained commpage monotonic
            // clock (advancing across sleep) without an `ISB` pipeline flush and returns `0`
            // on error.
            unsafe { clock_gettime_nsec_np(libc::CLOCK_MONOTONIC_RAW_APPROX) }
        }

        #[inline]
        fn exact_monotonic_raw_ns() -> u64 {
            // SAFETY: `clock_gettime_nsec_np` takes a clock ID by value with no pointer
            // dereferences; `CLOCK_MONOTONIC_RAW` reads the exact raw hardware monotonic
            // counter on the same timebase as `CLOCK_MONOTONIC_RAW_APPROX`.
            unsafe { clock_gettime_nsec_np(libc::CLOCK_MONOTONIC_RAW) }
        }

        pub(super) fn sample_deadline_basis() -> Option<CoarseDeadlineBasis> {
            let tick_ns = os_tick_ns();
            if tick_ns == 0 {
                return None;
            }
            // Reading exact strictly before approx guarantees `exact - approx` is a
            // preemption-immune lower bound on true instantaneous commpage lag.
            let exact_mono = exact_monotonic_raw_ns();
            let approx_now = now_ns();
            if approx_now == 0 {
                return None;
            }
            let observed_lag = if exact_mono != 0 {
                exact_mono.saturating_sub(approx_now)
            } else {
                0
            };
            let max_lag = record_observed_lag_ns(observed_lag);
            Some(CoarseDeadlineBasis {
                coarse_now_ns: approx_now,
                lag_bound_ns: tick_ns.saturating_add(max_lag),
                tracks_wall_clock: false,
            })
        }
    }

    #[cfg(all(target_os = "linux", not(miri)))]
    mod imp {
        use super::{record_observed_lag_ns, CoarseDeadlineBasis, OnceLock};

        const NS_PER_SEC: u64 = 1_000_000_000;

        #[inline]
        fn timespec_to_ns(ts: libc::timespec) -> u64 {
            match (u64::try_from(ts.tv_sec), u64::try_from(ts.tv_nsec)) {
                (Ok(sec), Ok(nsec)) => sec
                    .checked_mul(NS_PER_SEC)
                    .and_then(|s| s.checked_add(nsec))
                    .unwrap_or(0),
                _ => 0,
            }
        }

        #[inline]
        fn read_clock_ns(clock_id: libc::clockid_t) -> u64 {
            let mut ts = std::mem::MaybeUninit::<libc::timespec>::zeroed();
            // SAFETY: `ts` points to valid writable storage for `libc::timespec`; on `rc == 0`,
            // `clock_gettime` initializes both `tv_sec` and `tv_nsec`.
            let rc = unsafe { libc::clock_gettime(clock_id, ts.as_mut_ptr()) };
            if rc == 0 {
                // SAFETY: `clock_gettime` returned `0`, so `ts` is fully initialized.
                timespec_to_ns(unsafe { ts.assume_init() })
            } else {
                0
            }
        }

        pub(super) fn os_tick_ns() -> u64 {
            static OS_TICK_NS: OnceLock<u64> = OnceLock::new();
            *OS_TICK_NS.get_or_init(|| {
                let mut ts = std::mem::MaybeUninit::<libc::timespec>::zeroed();
                // SAFETY: `ts` points to valid writable storage for `libc::timespec`; on
                // `rc == 0`, `clock_getres` writes the kernel coarse tick period (`1 / HZ`).
                let rc =
                    unsafe { libc::clock_getres(libc::CLOCK_REALTIME_COARSE, ts.as_mut_ptr()) };
                if rc == 0 {
                    // SAFETY: `clock_getres` returned `0`, so `ts` is fully initialized.
                    timespec_to_ns(unsafe { ts.assume_init() })
                } else {
                    0
                }
            })
        }

        #[inline]
        pub(super) fn now_ns() -> u64 {
            read_clock_ns(libc::CLOCK_REALTIME_COARSE)
        }

        pub(super) fn sample_deadline_basis() -> Option<CoarseDeadlineBasis> {
            let tick_ns = os_tick_ns();
            if tick_ns == 0 {
                return None;
            }
            // Measure coarse-vs-exact tick lag on the monotonic pair, which shares the exact
            // Linux `tk_core` tick offset as `CLOCK_REALTIME_COARSE` while remaining immune to
            // NTP steps and preemption inflation.
            let exact_mono = read_clock_ns(libc::CLOCK_MONOTONIC);
            let coarse_mono = read_clock_ns(libc::CLOCK_MONOTONIC_COARSE);
            let observed_lag = if exact_mono != 0 && coarse_mono != 0 {
                exact_mono.saturating_sub(coarse_mono)
            } else {
                0
            };
            let max_lag = record_observed_lag_ns(observed_lag);
            let coarse_wall = now_ns();
            if coarse_wall == 0 {
                return None;
            }
            Some(CoarseDeadlineBasis {
                coarse_now_ns: coarse_wall,
                lag_bound_ns: tick_ns.saturating_add(max_lag),
                tracks_wall_clock: true,
            })
        }
    }

    #[cfg(all(target_os = "windows", not(miri)))]
    mod imp {
        use super::{record_observed_lag_ns, CoarseDeadlineBasis, OnceLock};

        const NS_PER_SEC: u64 = 1_000_000_000;
        /// Win32 `FILETIME` resolution is 100 nanoseconds per tick.
        const NS_PER_100NS: u64 = 100;
        /// Exact 100-ns intervals between `1601-01-01T00:00:00Z` and `1970-01-01T00:00:00Z`
        /// (`134_774 days * 86_400 s/day * 10_000_000 ticks/s`).
        const FILETIME_UNIX_EPOCH_100NS: u64 = 116_444_736_000_000_000;

        #[inline]
        fn system_unix_ns() -> u64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .ok()
                .and_then(|d| {
                    d.as_secs()
                        .checked_mul(NS_PER_SEC)
                        .and_then(|s| s.checked_add(u64::from(d.subsec_nanos())))
                })
                .unwrap_or(0)
        }

        pub(super) fn os_tick_ns() -> u64 {
            static OS_TICK_NS: OnceLock<u64> = OnceLock::new();
            *OS_TICK_NS.get_or_init(|| {
                let mut adjustment: u32 = 0;
                let mut increment: u32 = 0;
                let mut disabled: windows_sys::core::BOOL = 0;
                // SAFETY: All three out-pointers reference valid initialized stack locals;
                // `GetSystemTimeAdjustment` writes the OS clock tick increment in 100-ns
                // units on non-zero return.
                let ok = unsafe {
                    windows_sys::Win32::System::SystemInformation::GetSystemTimeAdjustment(
                        &mut adjustment,
                        &mut increment,
                        &mut disabled,
                    )
                };
                if ok != 0 {
                    u64::from(increment).checked_mul(NS_PER_100NS).unwrap_or(0)
                } else {
                    0
                }
            })
        }

        #[inline]
        pub(super) fn now_ns() -> u64 {
            let mut ft = windows_sys::Win32::Foundation::FILETIME {
                dwLowDateTime: 0,
                dwHighDateTime: 0,
            };
            // SAFETY: `ft` is valid writable storage for `FILETIME`;
            // `GetSystemTimeAsFileTime` reads coarse wall time directly from
            // `KUSER_SHARED_DATA->SystemTime` and initializes both fields.
            unsafe {
                windows_sys::Win32::System::SystemInformation::GetSystemTimeAsFileTime(&mut ft);
            }
            let ticks = u64::from(ft.dwHighDateTime).wrapping_shl(32) | u64::from(ft.dwLowDateTime);
            ticks
                .checked_sub(FILETIME_UNIX_EPOCH_100NS)
                .and_then(|unix_100ns| unix_100ns.checked_mul(NS_PER_100NS))
                .unwrap_or(0)
        }

        pub(super) fn sample_deadline_basis() -> Option<CoarseDeadlineBasis> {
            let tick_ns = os_tick_ns();
            if tick_ns == 0 {
                return None;
            }
            let mono_before = std::time::Instant::now();
            let exact_before = system_unix_ns();
            let coarse_wall = now_ns();
            let exact_after = system_unix_ns();
            let mono_after = std::time::Instant::now();
            if coarse_wall == 0 {
                return None;
            }
            let bracket_ns = mono_after.saturating_duration_since(mono_before).as_nanos();
            let observed_lag = if exact_before != 0
                && exact_after >= exact_before
                && bracket_ns < u128::from(tick_ns)
            {
                exact_before.saturating_sub(coarse_wall)
            } else {
                0
            };
            let max_lag = record_observed_lag_ns(observed_lag);
            Some(CoarseDeadlineBasis {
                coarse_now_ns: coarse_wall,
                lag_bound_ns: tick_ns.saturating_add(max_lag),
                tracks_wall_clock: true,
            })
        }
    }

    #[cfg(any(
        miri,
        not(any(target_os = "macos", target_os = "linux", target_os = "windows"))
    ))]
    mod imp {
        use super::CoarseDeadlineBasis;

        pub(super) fn os_tick_ns() -> u64 {
            0
        }

        #[inline]
        pub(super) fn now_ns() -> u64 {
            0
        }

        pub(super) fn sample_deadline_basis() -> Option<CoarseDeadlineBasis> {
            None
        }
    }

    /// Coarse timestamp in nanoseconds read from OS userspace shared memory (Linux
    /// `CLOCK_REALTIME_COARSE`, Windows `GetSystemTimeAsFileTime`, macOS
    /// `CLOCK_MONOTONIC_RAW_APPROX`) with zero syscalls or `ISB` flushes.
    ///
    /// Returns `0` under Miri, on unsupported platforms, or if the OS clock read fails.
    #[inline]
    #[must_use]
    pub(crate) fn now_ns() -> u64 {
        imp::now_ns()
    }

    /// OS-queried coarse clock tick period in nanoseconds (`0` under Miri or on failure).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn os_tick_ns() -> u64 {
        imp::os_tick_ns()
    }

    /// Samples the coarse clock together with its OS tick quantum and runtime-observed lag
    /// high-water mark (`None` under Miri, unsupported targets, or failed OS tick query).
    #[must_use]
    pub(crate) fn sample_deadline_basis() -> Option<CoarseDeadlineBasis> {
        imp::sample_deadline_basis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Do: open a ring file under a directory that does not exist. Expect: the disk's own I/O
    /// error, typed as `CompletionError::IOError(NotFound, "an open")` on every platform, so the
    /// redo log keeps it as the disk's rather than an internal error (AC-NS.2.1).
    #[test]
    fn open_ring_file_under_a_missing_directory_is_the_disks_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("no-such-dir").join("ring.dat");
        let res = open_ring_file(&missing, true);
        assert!(
            matches!(
                res,
                Err(LimboError::CompletionError(CompletionError::IOError(
                    std::io::ErrorKind::NotFound,
                    "an open"
                )))
            ),
            "{res:?}"
        );
    }

    /// Every backend's `flush_and_wait` hands completions out through this one drain. Do: drain
    /// three ready completions into a two-slot `out`, twice, then once more. Expect: the oldest
    /// two first in completion order, the third next, then none.
    #[test]
    fn drain_ready_queue_preserves_fifo_order_and_respects_out_len() {
        let mut ready = VecDeque::new();
        ready.push_back(IoCompletion::ok(1, 512));
        ready.push_back(IoCompletion::ok(2, 1024));
        ready.push_back(IoCompletion::ok(3, 2048));

        let mut out = [IoCompletion::ok(0, 0); 2];
        assert_eq!(drain_ready_queue(&mut ready, &mut out), 2);
        assert_eq!(out[0], IoCompletion::ok(1, 512));
        assert_eq!(out[1], IoCompletion::ok(2, 1024));
        assert_eq!(ready.len(), 1);

        assert_eq!(drain_ready_queue(&mut ready, &mut out), 1);
        assert_eq!(out[0], IoCompletion::ok(3, 2048));
        assert!(ready.is_empty());
        assert_eq!(drain_ready_queue(&mut ready, &mut out), 0);
    }

    /// Do: open the portable backend on a budget of exactly what a four-page bank (its bytes and
    /// its alignment) and the page-sized scratch take, register the bank, write a four-page slice
    /// with its barrier and read it back, then
    /// drop the backend. Expect: the page-sized scratch is charged at open (opening on a budget
    /// one byte short of bank plus scratch is refused once the bank is registered), the write and
    /// read succeed in four page-sized chunks with no `MemoryBudget` refusal, every byte comes back,
    /// and the budget holds nothing after the drop (`T-T1.3.1`).
    #[cfg(any(unix, windows))]
    #[test]
    fn p1_posix_backend_on_a_tight_budget_chunks_instead_of_refusing() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = IoRingConfig::for_host(8, 2, 1).unwrap();
        let align = u64::try_from(cfg.alignment_bytes).unwrap();
        let len = cfg.alignment_bytes * 4;
        let len_u32 = u32::try_from(len).unwrap();

        let short = Arc::new(memory::Capped::new(u64::from(len_u32) + 2 * align - 1));
        let file = open_ring_file(&dir.path().join("short.dat"), true).unwrap();
        let mut posix = PosixRingBackend::open(vec![file], cfg, Some(short.clone()), None).unwrap();
        assert_eq!(short.held(), align);
        assert!(matches!(
            posix.register_slab_bank(len),
            Err(LimboError::MemoryBudget(_))
        ));
        drop(posix);
        assert_eq!(short.held(), 0);

        let exact = Arc::new(memory::Capped::new(u64::from(len_u32) + 2 * align));
        let file = open_ring_file(&dir.path().join("exact.dat"), true).unwrap();
        let mut posix = PosixRingBackend::open(vec![file], cfg, Some(exact.clone()), None).unwrap();
        let bank = posix.register_slab_bank(len).unwrap();
        assert_eq!(exact.held(), u64::from(len_u32) + 2 * align);
        let bytes: Vec<u8> = (0..len).map(|i| (i * 13 + i / 509) as u8).collect();
        posix.slab_registry().write_bytes(bank, 0, &bytes).unwrap();
        let whole = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: 0,
            len: len_u32,
        };
        let mut cq = [IoCompletion::ok(0, 0); 2];
        let before = PWRITE_CALLS.with(std::cell::Cell::get);
        posix
            .submit_write_and_sync(1, 0, whole, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();
        assert_eq!(posix.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert_eq!(cq[0], IoCompletion::ok(1, len_u32));
        assert_eq!(PWRITE_CALLS.with(std::cell::Cell::get) - before, 4);
        posix
            .slab_registry()
            .write_bytes(bank, 0, &vec![0u8; len])
            .unwrap();
        posix.submit_read(2, 0, whole).unwrap();
        assert_eq!(posix.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert_eq!(cq[0], IoCompletion::ok(2, len_u32));
        let mut got = vec![0u8; len];
        posix.slab_registry().read_bytes(bank, 0, &mut got).unwrap();
        assert!(got == bytes, "read back differs from what was written");
        assert_eq!(exact.held(), u64::from(len_u32) + 2 * align);
        drop(posix);
        assert_eq!(exact.held(), 0);
    }

    /// Do: open the portable backend on a budget with room, register a four-page bank, write a
    /// four-page slice, then drop the backend. Expect: after the write the budget holds the bank (its
    /// bytes and its alignment) plus a four-page scratch exactly (the page-sized one it
    /// replaced given back), one positional write call, and nothing after the drop (`T-T1.3.1`).
    #[cfg(any(unix, windows))]
    #[test]
    fn p1_posix_backend_charges_its_whole_scratch_and_gives_it_all_back() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = IoRingConfig::for_host(8, 2, 1).unwrap();
        let align = u64::try_from(cfg.alignment_bytes).unwrap();
        let len = cfg.alignment_bytes * 4;
        let len_u32 = u32::try_from(len).unwrap();
        let roomy = Arc::new(memory::Capped::new(4 * u64::from(len_u32)));
        let file = open_ring_file(&dir.path().join("roomy.dat"), true).unwrap();
        let mut posix = PosixRingBackend::open(vec![file], cfg, Some(roomy.clone()), None).unwrap();
        let bank = posix.register_slab_bank(len).unwrap();
        let whole = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: 0,
            len: len_u32,
        };
        let mut cq = [IoCompletion::ok(0, 0); 2];
        let before = PWRITE_CALLS.with(std::cell::Cell::get);
        posix
            .submit_write_and_sync(1, 0, whole, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();
        assert_eq!(posix.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert_eq!(cq[0], IoCompletion::ok(1, len_u32));
        assert_eq!(PWRITE_CALLS.with(std::cell::Cell::get) - before, 1);
        assert_eq!(roomy.held(), 2 * u64::from(len_u32) + align);
        drop(posix);
        assert_eq!(roomy.held(), 0);
    }

    /// Do: through the portable backend, write a four-page slice of distinct bytes with its barrier,
    /// then read it back into another slice. Expect: one positional write call for the whole
    /// slice (not one per OS page), and the read returns every byte written.
    #[cfg(any(unix, windows))]
    #[test]
    fn t4_posix_backend_writes_a_multi_page_slice_in_one_call() {
        let dir = tempfile::tempdir().unwrap();
        let file = open_ring_file(&dir.path().join("posix.dat"), true).unwrap();
        let cfg = IoRingConfig::for_host(8, 2, 1).unwrap();
        let mut posix = PosixRingBackend::open(vec![file], cfg, None, None).unwrap();
        let len = cfg.alignment_bytes * 4;
        let len_u32 = u32::try_from(len).unwrap();
        let bank = posix.register_slab_bank(len * 2).unwrap();
        let bytes: Vec<u8> = (0..len).map(|i| (i * 7 + i / 251) as u8).collect();
        posix.slab_registry().write_bytes(bank, 0, &bytes).unwrap();
        let mut cq = [IoCompletion::ok(0, 0); 2];

        let before = PWRITE_CALLS.with(std::cell::Cell::get);
        let whole = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: 0,
            len: len_u32,
        };
        posix
            .submit_write_and_sync(1, 0, whole, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();
        assert_eq!(posix.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert_eq!(cq[0], IoCompletion::ok(1, len_u32));
        assert_eq!(PWRITE_CALLS.with(std::cell::Cell::get) - before, 1);

        let back = RegisteredSlice {
            buf_offset: len_u32,
            ..whole
        };
        posix.submit_read(2, 0, back).unwrap();
        assert_eq!(posix.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert_eq!(cq[0], IoCompletion::ok(2, len_u32));
        let mut got = vec![0u8; len];
        posix
            .slab_registry()
            .read_bytes(bank, len_u32, &mut got)
            .unwrap();
        assert!(got == bytes, "read back differs from what was written");
    }

    /// Do: verify `is_linux_rwf_dsync_unsupported` matches the platform `libc` errno constants
    /// without using production `assert!` macros (`CLAUDE.md §1`, `T-T1.3.1`).
    #[cfg(target_os = "linux")]
    #[test]
    fn linux_rwf_dsync_unsupported_errnos_match_libc() {
        assert!(is_linux_rwf_dsync_unsupported(libc::EOPNOTSUPP));
        assert!(is_linux_rwf_dsync_unsupported(libc::EINVAL));
        assert!(is_linux_rwf_dsync_unsupported(libc::ENOSYS));
    }

    /// Do: query `coarse_clock::now_ns()`, `os_tick_ns()`, and `sample_deadline_basis()` on
    /// supported OS targets. Expect: non-zero coarse timestamps, non-zero sub-second OS tick
    /// quantum, and a valid deadline basis whose `lag_bound_ns >= os_tick_ns` (`T-T1.3.1`,
    /// `AC-T1.12.4`).
    #[test]
    fn coarse_clock_now_and_deadline_basis_are_valid_on_supported_targets() {
        let t1 = coarse_clock::now_ns();
        let t2 = coarse_clock::now_ns();
        let tick = coarse_clock::os_tick_ns();
        let basis = coarse_clock::sample_deadline_basis();
        #[cfg(all(
            not(miri),
            any(target_os = "macos", target_os = "linux", target_os = "windows")
        ))]
        {
            assert!(t1 > 0, "expected non-zero coarse timestamp");
            assert!(t2 > 0, "expected non-zero second coarse timestamp");
            #[cfg(target_os = "macos")]
            assert!(t2 >= t1, "coarse monotonic clock regressed: {t2} < {t1}");
            assert!(
                tick > 0 && tick < 1_000_000_000,
                "expected sub-second OS tick quantum, got {tick} ns"
            );
            let basis = basis.expect("supported target must produce deadline basis");
            assert!(basis.coarse_now_ns > 0);
            assert!(
                basis.lag_bound_ns >= tick,
                "lag_bound_ns ({}) must be at least os_tick_ns ({tick})",
                basis.lag_bound_ns
            );
            #[cfg(target_os = "macos")]
            assert!(!basis.tracks_wall_clock);
            #[cfg(any(target_os = "linux", target_os = "windows"))]
            assert!(basis.tracks_wall_clock);
        }
        #[cfg(any(
            miri,
            not(any(target_os = "macos", target_os = "linux", target_os = "windows"))
        ))]
        {
            assert_eq!(t1, 0);
            assert_eq!(t2, 0);
            assert_eq!(tick, 0);
            assert_eq!(basis, None);
        }
    }
}
