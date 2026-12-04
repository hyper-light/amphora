//! Single cache-line lock-free seqlock shared-memory clock cell and optional OS read-only `mmap`
//! backing (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 8 Item 8.2, `CLAUDE.md §12`).
//!
//! Readers execute [`ShmClockCell::read_interval`] / [`ShmClockMap::read_interval`] with zero
//! syscalls, zero locks, and zero heap allocations using Boehm's memory-model-safe seqlock pattern
//! (Boehm, "Can Seqlocks Get Along with Programming Language Memory Models?", MSPC 2012, Fig. 4).
//!
//! All `unsafe` OS memory-mapping calls are confined to `mod os_map` behind `#[cfg(unix)]` and
//! `#[cfg(windows)]` with a 100% safe-Rust fallback when the shm file is missing, unreadable,
//! truncated, or unsupported on the target platform.

use std::path::Path;
use std::sync::atomic::{fence, AtomicU64, Ordering};

use crate::error::LimboError;
use crate::Result;

/// Raw ABI status tag for a synchronized clock interval.
pub const STATUS_SYNCHRONIZED: u64 = 0;

/// Raw ABI status tag for a disrupted or unsynchronized clock interval.
pub const STATUS_DISRUPTED: u64 = 1;

/// Exact ABI byte size and alignment of [`ShmClockCell`] (one 64-byte cache line).
pub const SHM_CLOCK_CELL_BYTES: usize = 64;

/// Bounded lock-free spin budget derived from the 64-byte cache-line geometry of [`ShmClockCell`].
/// Prevents unbounded spinning if an external shm clock daemon stalls or crashes mid-publication.
const SEQLOCK_SPIN_BUDGET: usize = std::mem::size_of::<ShmClockCell>();

/// Decoded synchronization state of a [`ShmClockCell`] snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShmClockStatus {
    Synchronized,
    Disrupted,
}

impl ShmClockStatus {
    /// Decodes a raw ABI status word; any value other than [`STATUS_SYNCHRONIZED`] fails closed
    /// to [`ShmClockStatus::Disrupted`].
    #[inline]
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        match raw {
            STATUS_SYNCHRONIZED => Self::Synchronized,
            _ => Self::Disrupted,
        }
    }

    #[inline]
    #[must_use]
    pub const fn to_raw(self) -> u64 {
        match self {
            Self::Synchronized => STATUS_SYNCHRONIZED,
            Self::Disrupted => STATUS_DISRUPTED,
        }
    }
}

/// Consistent snapshot read from a [`ShmClockCell`] seqlock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShmClockSample {
    pub earliest_ns: u64,
    pub latest_ns: u64,
    pub lease_expiry_ns: u64,
    pub status: ShmClockStatus,
    pub seq: u64,
}

impl ShmClockSample {
    /// Constructs a conservative disrupted sample when a seqlock read cannot observe a quiescent
    /// interval or when backing shm storage is unavailable.
    #[inline]
    #[must_use]
    pub const fn disrupted(seq: u64) -> Self {
        Self {
            earliest_ns: 0,
            latest_ns: u64::MAX,
            lease_expiry_ns: 0,
            status: ShmClockStatus::Disrupted,
            seq,
        }
    }
}

/// Single cache-line (`#[repr(C, align(64))]`) lock-free seqlock clock cell.
///
/// ABI layout (64 bytes total, host-endian atomic `u64` words):
/// - `0..8`:   `seq` (even = quiescent snapshot, odd = writer update in progress)
/// - `8..16`:  `earliest_ns`
/// - `16..24`: `latest_ns`
/// - `24..32`: `lease_expiry_ns`
/// - `32..40`: `status` (`0` = [`ShmClockStatus::Synchronized`], `1` = [`ShmClockStatus::Disrupted`])
/// - `40..64`: zero-initialized ABI padding (`[u64; 3]`)
#[repr(C, align(64))]
pub struct ShmClockCell {
    seq: AtomicU64,
    earliest_ns: AtomicU64,
    latest_ns: AtomicU64,
    lease_expiry_ns: AtomicU64,
    status: AtomicU64,
    _pad: [u64; 3],
}

const _: [(); SHM_CLOCK_CELL_BYTES] = [(); std::mem::size_of::<ShmClockCell>()];
const _: [(); SHM_CLOCK_CELL_BYTES] = [(); std::mem::align_of::<ShmClockCell>()];

/// RAII writer latch restoring `seq` to its next even generation on drop.
struct PublishGuard<'a> {
    cell: &'a ShmClockCell,
    next_even: u64,
}

impl Drop for PublishGuard<'_> {
    fn drop(&mut self) {
        self.cell.seq.store(self.next_even, Ordering::Release);
    }
}

impl ShmClockCell {
    /// Creates an in-memory clock cell initialized to a quiescent even sequence (`0`).
    /// If `earliest_ns > latest_ns`, the cell fails closed to [`ShmClockStatus::Disrupted`].
    #[must_use]
    pub const fn new_local(
        earliest_ns: u64,
        latest_ns: u64,
        lease_expiry_ns: u64,
        status: ShmClockStatus,
    ) -> Self {
        let effective_status = if earliest_ns <= latest_ns {
            status
        } else {
            ShmClockStatus::Disrupted
        };
        Self {
            seq: AtomicU64::new(0),
            earliest_ns: AtomicU64::new(earliest_ns),
            latest_ns: AtomicU64::new(latest_ns),
            lease_expiry_ns: AtomicU64::new(lease_expiry_ns),
            status: AtomicU64::new(effective_status.to_raw()),
            _pad: [0; 3],
        }
    }

    /// Creates an in-memory clock cell marked [`ShmClockStatus::Disrupted`].
    #[must_use]
    pub const fn new_disrupted() -> Self {
        Self::new_local(0, u64::MAX, 0, ShmClockStatus::Disrupted)
    }

    /// Encodes a 64-byte raw ABI image matching [`ShmClockCell`]'s layout for shm file writers.
    #[must_use]
    pub const fn encode_bytes(
        seq: u64,
        earliest_ns: u64,
        latest_ns: u64,
        lease_expiry_ns: u64,
        status_raw: u64,
    ) -> [u8; SHM_CLOCK_CELL_BYTES] {
        let [s0, s1, s2, s3, s4, s5, s6, s7] = seq.to_ne_bytes();
        let [e0, e1, e2, e3, e4, e5, e6, e7] = earliest_ns.to_ne_bytes();
        let [l0, l1, l2, l3, l4, l5, l6, l7] = latest_ns.to_ne_bytes();
        let [x0, x1, x2, x3, x4, x5, x6, x7] = lease_expiry_ns.to_ne_bytes();
        let [t0, t1, t2, t3, t4, t5, t6, t7] = status_raw.to_ne_bytes();
        [
            s0, s1, s2, s3, s4, s5, s6, s7, e0, e1, e2, e3, e4, e5, e6, e7, l0, l1, l2, l3, l4, l5,
            l6, l7, x0, x1, x2, x3, x4, x5, x6, x7, t0, t1, t2, t3, t4, t5, t6, t7, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ]
    }

    /// Single non-blocking seqlock read attempt: 0 syscalls, 0 locks, 0 allocations.
    #[inline]
    #[must_use]
    pub fn try_read_interval(&self) -> Option<ShmClockSample> {
        let seq1 = self.seq.load(Ordering::Acquire);
        if (seq1 & 1) != 0 {
            return None;
        }
        let earliest_ns = self.earliest_ns.load(Ordering::Relaxed);
        let latest_ns = self.latest_ns.load(Ordering::Relaxed);
        let lease_expiry_ns = self.lease_expiry_ns.load(Ordering::Relaxed);
        let status_raw = self.status.load(Ordering::Relaxed);
        fence(Ordering::Acquire);
        let seq2 = self.seq.load(Ordering::Relaxed);
        if seq1 != seq2 {
            return None;
        }
        let status = if earliest_ns <= latest_ns {
            ShmClockStatus::from_raw(status_raw)
        } else {
            ShmClockStatus::Disrupted
        };
        Some(ShmClockSample {
            earliest_ns,
            latest_ns,
            lease_expiry_ns,
            status,
            seq: seq1,
        })
    }

    /// Lock-free seqlock read retrying up to `max_attempts` times with zero syscalls, locks, or
    /// allocations.
    #[inline]
    #[must_use]
    pub fn read_interval_bounded(&self, max_attempts: usize) -> Option<ShmClockSample> {
        for _ in 0..max_attempts {
            if let Some(sample) = self.try_read_interval() {
                return Some(sample);
            }
            std::hint::spin_loop();
        }
        None
    }

    /// Lock-free seqlock read bounded to one cache-line spin budget (`64` attempts); returns a
    /// conservative [`ShmClockStatus::Disrupted`] sample if a writer remains stalled mid-update.
    /// Executes with 0 syscalls, 0 locks, and 0 heap allocations.
    #[inline]
    #[must_use]
    pub fn read_interval(&self) -> ShmClockSample {
        match self.read_interval_bounded(SEQLOCK_SPIN_BUDGET) {
            Some(sample) => sample,
            None => ShmClockSample::disrupted(self.seq.load(Ordering::Acquire)),
        }
    }

    /// Atomically publishes a new interval into this seqlock cell and returns the new even
    /// sequence number. Rejects synchronized intervals where `earliest_ns > latest_ns`.
    pub fn publish(
        &self,
        earliest_ns: u64,
        latest_ns: u64,
        lease_expiry_ns: u64,
        status: ShmClockStatus,
    ) -> Result<u64> {
        if status == ShmClockStatus::Synchronized && earliest_ns > latest_ns {
            return Err(LimboError::InvalidArgument(
                "shm clock: synchronized earliest_ns exceeds latest_ns".into(),
            ));
        }
        let mut claimed = None;
        for _ in 0..SEQLOCK_SPIN_BUDGET {
            let seq = self.seq.load(Ordering::Relaxed);
            if (seq & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let odd = seq.wrapping_add(1);
            if self
                .seq
                .compare_exchange_weak(seq, odd, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                claimed = Some(odd.wrapping_add(1));
                break;
            }
            std::hint::spin_loop();
        }
        let Some(next_even) = claimed else {
            return Err(LimboError::Busy);
        };
        let guard = PublishGuard {
            cell: self,
            next_even,
        };
        fence(Ordering::Release);
        self.earliest_ns.store(earliest_ns, Ordering::Relaxed);
        self.latest_ns.store(latest_ns, Ordering::Relaxed);
        self.lease_expiry_ns
            .store(lease_expiry_ns, Ordering::Relaxed);
        self.status.store(status.to_raw(), Ordering::Relaxed);
        drop(guard);
        Ok(next_even)
    }
}

/// Optional OS read-only `mmap` reader for a [`ShmClockCell`] with safe in-memory fallback.
pub struct ShmClockMap {
    backing: ShmClockBacking,
}

enum ShmClockBacking {
    #[cfg(any(unix, windows))]
    Mapped(os_map::OsShmMapping),
    Fallback(Box<ShmClockCell>),
}

impl ShmClockMap {
    /// Opens `path` as a read-only shared memory mapping for [`ShmClockCell`]. If the file is
    /// missing, unreadable, truncated, or mapping fails, falls back safely to a disrupted
    /// in-memory cell without panicking.
    #[must_use]
    pub fn open_readonly(path: &Path) -> Self {
        match Self::try_open_readonly(path) {
            Ok(mapped) => mapped,
            Err(_) => Self {
                backing: ShmClockBacking::Fallback(Box::new(ShmClockCell::new_disrupted())),
            },
        }
    }

    /// Opens `path` as a read-only shared memory mapping, returning a typed error on failure.
    pub fn try_open_readonly(path: &Path) -> Result<Self> {
        #[cfg(any(unix, windows))]
        {
            let mapped = os_map::OsShmMapping::open_readonly(path)?;
            Ok(Self {
                backing: ShmClockBacking::Mapped(mapped),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = path;
            Err(LimboError::InvalidArgument(format!(
                "shm clock: read-only mmap is unsupported on {}",
                std::env::consts::OS
            )))
        }
    }

    /// Wraps an in-memory [`ShmClockCell`] without OS mapping.
    #[must_use]
    pub fn from_local(cell: ShmClockCell) -> Self {
        Self {
            backing: ShmClockBacking::Fallback(Box::new(cell)),
        }
    }

    /// Returns `true` iff backed by an active OS read-only shared-memory mapping.
    #[inline]
    #[must_use]
    pub fn is_mapped(&self) -> bool {
        match &self.backing {
            #[cfg(any(unix, windows))]
            ShmClockBacking::Mapped(_) => true,
            ShmClockBacking::Fallback(_) => false,
        }
    }

    /// Borrows the underlying [`ShmClockCell`] with 0 syscalls, 0 locks, and 0 allocations.
    #[inline]
    #[must_use]
    pub fn cell(&self) -> &ShmClockCell {
        match &self.backing {
            #[cfg(any(unix, windows))]
            ShmClockBacking::Mapped(mapping) => mapping.cell(),
            ShmClockBacking::Fallback(cell) => cell,
        }
    }

    /// Reads the current interval from the underlying seqlock cell with 0 syscalls, 0 locks, and
    /// 0 allocations.
    #[inline]
    #[must_use]
    pub fn read_interval(&self) -> ShmClockSample {
        self.cell().read_interval()
    }
}

#[cfg(any(unix, windows))]
mod os_map {
    use std::fs::File;
    use std::path::Path;
    use std::ptr::NonNull;

    use crate::error::LimboError;
    use crate::Result;

    use super::{ShmClockCell, SHM_CLOCK_CELL_BYTES};

    fn checked_file_len(file: &File) -> Result<()> {
        let len = file
            .metadata()
            .map_err(|e| LimboError::InternalError(format!("shm clock: metadata: {e}")))?
            .len();
        let min_len =
            u64::try_from(SHM_CLOCK_CELL_BYTES).map_err(|_| LimboError::IntegerOverflow)?;
        if len < min_len {
            return Err(LimboError::InvalidArgument(format!(
                "shm clock: file size {len} is smaller than {min_len}-byte cell"
            )));
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) struct OsShmMapping {
        ptr: NonNull<ShmClockCell>,
        len: usize,
    }

    #[cfg(unix)]
    #[expect(
        unsafe_code,
        reason = "read-only OS mmap handle shares immutable atomic cell across threads; CLAUDE.md §12 names this file"
    )]
    // SAFETY: `OsShmMapping` owns a read-only `MAP_SHARED` mapping whose memory is accessed
    // solely via atomic loads on `&ShmClockCell` until `Drop` unmaps it.
    unsafe impl Send for OsShmMapping {}

    #[cfg(unix)]
    #[expect(
        unsafe_code,
        reason = "read-only OS mmap handle shares immutable atomic cell across threads; CLAUDE.md §12 names this file"
    )]
    // SAFETY: concurrent readers execute only lock-free atomic loads on the mapped `ShmClockCell`.
    unsafe impl Sync for OsShmMapping {}

    #[cfg(unix)]
    impl OsShmMapping {
        #[expect(
            unsafe_code,
            reason = "POSIX mmap/munmap for read-only shm clock; CLAUDE.md §12 names this file"
        )]
        pub(super) fn open_readonly(path: &Path) -> Result<Self> {
            use std::os::fd::AsRawFd;

            let file = File::open(path)
                .map_err(|e| LimboError::InternalError(format!("shm clock: open: {e}")))?;
            checked_file_len(&file)?;
            let len = SHM_CLOCK_CELL_BYTES;

            // SAFETY: `file` is a valid open read-only descriptor verified to be at least
            // `SHM_CLOCK_CELL_BYTES` long; `offset = 0`, `PROT_READ | MAP_SHARED` creates a
            // page-aligned read-only mapping owned by this struct until `Drop`.
            let raw = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    0,
                )
            };
            if raw == libc::MAP_FAILED {
                return Err(LimboError::InternalError(format!(
                    "shm clock: mmap failed: {}",
                    std::io::Error::last_os_error()
                )));
            }
            let align = std::mem::align_of::<ShmClockCell>();
            if raw.is_null() || raw.addr().checked_rem(align) != Some(0) {
                // SAFETY: `raw` is a live mapping returned by `mmap(len)` above.
                let _ = unsafe { libc::munmap(raw, len) };
                return Err(LimboError::InternalError(
                    "shm clock: mmap returned null or unaligned pointer".into(),
                ));
            }
            let Some(ptr) = NonNull::new(raw.cast::<ShmClockCell>()) else {
                // SAFETY: `raw` is a live mapping returned by `mmap(len)` above.
                let _ = unsafe { libc::munmap(raw, len) };
                return Err(LimboError::InternalError(
                    "shm clock: mmap returned null pointer".into(),
                ));
            };
            Ok(Self { ptr, len })
        }

        #[inline]
        #[expect(
            unsafe_code,
            reason = "dereferencing verified read-only mmap ShmClockCell; CLAUDE.md §12 names this file"
        )]
        pub(super) fn cell(&self) -> &ShmClockCell {
            // SAFETY: `self.ptr` points to a valid, 64-byte-aligned, read-only mapping of at
            // least `size_of::<ShmClockCell>()` bytes that remains live for `&self`, and
            // `ShmClockCell` consists solely of `AtomicU64` + padding accessed via atomic loads.
            unsafe { self.ptr.as_ref() }
        }
    }

    #[cfg(unix)]
    impl Drop for OsShmMapping {
        #[expect(
            unsafe_code,
            reason = "POSIX munmap cleanup for shm clock mapping; CLAUDE.md §12 names this file"
        )]
        fn drop(&mut self) {
            // SAFETY: `self.ptr` and `self.len` are the exact live mapping created by
            // `OsShmMapping::open_readonly`, unmapped once on drop.
            let _ = unsafe { libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len) };
        }
    }

    #[cfg(windows)]
    pub(super) struct OsShmMapping {
        _mapping: std::os::windows::io::OwnedHandle,
        ptr: NonNull<ShmClockCell>,
    }

    #[cfg(windows)]
    #[expect(
        unsafe_code,
        reason = "read-only Windows file mapping shares immutable atomic cell across threads; CLAUDE.md §12 names this file"
    )]
    // SAFETY: `OsShmMapping` owns the mapping handle and read-only view until `Drop`; callers
    // execute only atomic loads through `&ShmClockCell`.
    unsafe impl Send for OsShmMapping {}

    #[cfg(windows)]
    #[expect(
        unsafe_code,
        reason = "read-only Windows file mapping shares immutable atomic cell across threads; CLAUDE.md §12 names this file"
    )]
    // SAFETY: concurrent readers execute only lock-free atomic loads on the mapped `ShmClockCell`.
    unsafe impl Sync for OsShmMapping {}

    #[cfg(windows)]
    impl OsShmMapping {
        #[expect(
            unsafe_code,
            reason = "Win32 CreateFileMappingW/MapViewOfFile for read-only shm clock; CLAUDE.md §12 names this file"
        )]
        pub(super) fn open_readonly(path: &Path) -> Result<Self> {
            use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
            use windows_sys::Win32::System::Memory::{
                CreateFileMappingW, MapViewOfFile, UnmapViewOfFile, FILE_MAP_READ, PAGE_READONLY,
            };

            let file = File::open(path)
                .map_err(|e| LimboError::InternalError(format!("shm clock: open: {e}")))?;
            checked_file_len(&file)?;

            // SAFETY: `file` is a valid open read-only file handle verified to be at least
            // `SHM_CLOCK_CELL_BYTES` bytes long.
            let raw_mapping = unsafe {
                CreateFileMappingW(
                    file.as_raw_handle(),
                    std::ptr::null(),
                    PAGE_READONLY,
                    0,
                    0,
                    std::ptr::null(),
                )
            };
            if raw_mapping.is_null() {
                return Err(LimboError::InternalError(format!(
                    "shm clock: CreateFileMappingW failed: {}",
                    std::io::Error::last_os_error()
                )));
            }
            // SAFETY: `raw_mapping` is a fresh non-null owned Win32 mapping handle distinct from
            // `file`'s handle.
            let mapping = unsafe { OwnedHandle::from_raw_handle(raw_mapping) };

            // SAFETY: `mapping` is a live read-only file mapping of at least
            // `SHM_CLOCK_CELL_BYTES` bytes; mapping offset 0 for `SHM_CLOCK_CELL_BYTES` returns
            // a page-aligned read-only view or null on error.
            let view = unsafe {
                MapViewOfFile(
                    mapping.as_raw_handle(),
                    FILE_MAP_READ,
                    0,
                    0,
                    SHM_CLOCK_CELL_BYTES,
                )
            };
            if view.Value.is_null() {
                return Err(LimboError::InternalError(format!(
                    "shm clock: MapViewOfFile failed: {}",
                    std::io::Error::last_os_error()
                )));
            }
            let align = std::mem::align_of::<ShmClockCell>();
            if view.Value.addr().checked_rem(align) != Some(0) {
                // SAFETY: `view` is a valid view returned by `MapViewOfFile`.
                let _ = unsafe { UnmapViewOfFile(view) };
                return Err(LimboError::InternalError(
                    "shm clock: MapViewOfFile returned unaligned pointer".into(),
                ));
            }
            let Some(ptr) = NonNull::new(view.Value.cast::<ShmClockCell>()) else {
                // SAFETY: `view` is a valid view returned by `MapViewOfFile`.
                let _ = unsafe { UnmapViewOfFile(view) };
                return Err(LimboError::InternalError(
                    "shm clock: MapViewOfFile returned null pointer".into(),
                ));
            };
            Ok(Self {
                _mapping: mapping,
                ptr,
            })
        }

        #[inline]
        #[expect(
            unsafe_code,
            reason = "dereferencing verified read-only mapped ShmClockCell; CLAUDE.md §12 names this file"
        )]
        pub(super) fn cell(&self) -> &ShmClockCell {
            // SAFETY: `self.ptr` points to a valid, 64-byte-aligned, read-only mapped view of at
            // least `size_of::<ShmClockCell>()` bytes live for `&self`.
            unsafe { self.ptr.as_ref() }
        }
    }

    #[cfg(windows)]
    impl Drop for OsShmMapping {
        #[expect(
            unsafe_code,
            reason = "Win32 UnmapViewOfFile cleanup for shm clock mapping; CLAUDE.md §12 names this file"
        )]
        fn drop(&mut self) {
            use windows_sys::Win32::System::Memory::{UnmapViewOfFile, MEMORY_MAPPED_VIEW_ADDRESS};

            // SAFETY: `self.ptr` is the exact view returned by `MapViewOfFile`, unmapped once
            // before `_mapping` closes.
            let _ = unsafe {
                UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                    Value: self.ptr.as_ptr().cast(),
                })
            };
        }
    }
}
