use super::{
    slot_bitmap::AtomicSlotBitmap,
    sqlite3_ondisk::WAL_FRAME_HEADER_SIZE,
    versioned::memory::{machine_bytes, os_page_size},
};
use crate::io::TEMP_BUFFER_CACHE;
use crate::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use crate::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use crate::{Buffer, LimboError, IO};

pub use arena::ArenaBuffer;

crate::assert::assert_send_sync!(ArenaBuffer);

/// Slots per dynamic VM slab: derived from one lock-free `AtomicU64` allocation word.
const DYNAMIC_SLAB_SLOTS: usize = u64::BITS as usize;

/// Bitmask with every slot in a single-word dynamic slab marked free (`1 = free`, `0 = allocated`).
const ALL_SLOTS_FREE: u64 = u64::MAX;

/// Slots `0` and `1` are reserved for primary arenas registered with `io_uring`.
/// Any slab with `arena_id >= UNREGISTERED_START` is not registered as an `io_uring` fixed buffer.
const UNREGISTERED_START: u32 = 2;

/// Minimum alignment required by `UringIO::register_fixed_buffer` (logical block size).
const FIXED_BUFFER_MIN_ALIGN: usize = 512;

crate::thread::thread_local! {
    /// Last page size applied to this thread's `TEMP_BUFFER_CACHE`, matching
    /// `TempBufferCache::new`'s initial `DEFAULT_PAGE_SIZE`. Kept in lockstep inside
    /// `BufferPool::reinit_temp_buffer_cache` so idempotent same-size finalization preserves
    /// cached temporary buffers.
    static TEMP_BUFFER_CACHE_PAGE_SIZE: std::cell::Cell<usize> =
        const { std::cell::Cell::new(BufferPool::DEFAULT_PAGE_SIZE) };
}

#[cfg(not(test))]
#[inline]
fn host_page_size() -> Option<usize> {
    os_page_size()
}

#[cfg(test)]
crate::thread::thread_local! {
    /// Optional per-thread host page-size override for deterministic unit tests:
    /// `None` uses `os_page_size()`, `Some(None)` simulates an unavailable OS query, and
    /// `Some(Some(n))` simulates an `n`-byte OS page host.
    static TEST_OS_PAGE_SIZE_OVERRIDE: std::cell::Cell<Option<Option<usize>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn host_page_size() -> Option<usize> {
    let overridden = TEST_OS_PAGE_SIZE_OVERRIDE
        .try_with(std::cell::Cell::get)
        .ok()
        .flatten();
    match overridden {
        Some(value) => value,
        None => os_page_size(),
    }
}

#[inline]
fn align_up(value: usize, align: usize) -> Option<usize> {
    if align == 0 {
        return None;
    }
    let rem = value.checked_rem(align)?;
    if rem == 0 {
        Some(value)
    } else {
        value.checked_add(align.checked_sub(rem)?)
    }
}

/// Cross-platform segmented VM slab pool distributing page and WAL-frame [`ArenaBuffer`]s.
///
/// When the active [`IO`] backend supports `io_uring` fixed-buffer registration, each size class
/// keeps one registered primary arena (`fixed_id < UNREGISTERED_START`) and overflows into
/// OS-page-aligned dynamic VM slabs (`64 = u64::BITS` slots each). During finalization with an
/// attached [`IO`] handle, a temporary candidate arena may be mapped and presented to
/// [`IO::register_fixed_buffer`]; if the backend declines registration (macOS, Windows, buffered
/// Linux, `MemoryIO`, or `RLIMIT_MEMLOCK` exhaustion), that candidate mapping is immediately
/// released (`0` retained primary arenas) and all allocations come from dynamic slabs that
/// reclaim excess empty slabs back to the OS while retaining at most one purged standby slab per
/// class.
pub struct BufferPool {
    io: Option<Arc<dyn IO>>,
    arena_size: usize,
    budget: Arc<MappedBudget>,
    /// Serializes one-time pool initialization (`shuttle::sync::Mutex` under Shuttle,
    /// `parking_lot::Mutex` in production) so `OnceLock::set` never contends across threads.
    init_lock: Mutex<()>,
    pools: OnceLock<InitializedPools>,
    /// Demand-bounded free-list for RAII pooled `LogBase` page buffers.
    log_base_pool: Arc<LogBaseFreeList>,
}

crate::assert::assert_send_sync!(BufferPool);

struct InitializedPools {
    db_page_size: usize,
    wal_frame_size: usize,
    page_pool: SizePool,
    wal_frame_pool: SizePool,
}

struct SizePool {
    /// Optional `io_uring`-registered primary arena (slots `0` or `1`).
    primary: Option<Arc<Slab>>,
    /// Dynamic segmented VM slab class (`64` slots per slab, OS-page-aligned).
    dynamic: Arc<SlabClass>,
}

impl SizePool {
    fn alloc(&self, len: usize) -> Option<Buffer> {
        if let Some(primary) = &self.primary {
            if let Some(buf) = Slab::try_alloc(primary, len) {
                return Some(buf);
            }
        }
        self.dynamic.alloc(len)
    }
}

impl Default for BufferPool {
    fn default() -> Self {
        Self::new(None, Self::DEFAULT_ARENA_SIZE, None)
    }
}

impl BufferPool {
    /// 3 MiB default size for each `io_uring`-registered primary arena (2 arenas stay under the
    /// default 8 MiB Linux unprivileged `RLIMIT_MEMLOCK` ceiling).
    pub const DEFAULT_ARENA_SIZE: usize = 3 * 1024 * 1024;
    /// 1 MiB primary arena size for testing/CI.
    pub const TEST_ARENA_SIZE: usize = 1024 * 1024;
    /// 4 KiB default database page size.
    pub const DEFAULT_PAGE_SIZE: usize = 4096;
    /// Hard upper bound for a single registered primary arena (32 MiB).
    const MAX_ARENA_SIZE: usize = 32 * 1024 * 1024;
    /// Minimum primary arena size (64 KiB).
    const MIN_ARENA_SIZE: usize = 1024 * 64;

    fn new(io: Option<Arc<dyn IO>>, arena_size: usize, max_mapped_bytes: Option<usize>) -> Self {
        Self {
            io,
            arena_size: arena_size.clamp(Self::MIN_ARENA_SIZE, Self::MAX_ARENA_SIZE),
            budget: Arc::new(MappedBudget::new(max_mapped_bytes)),
            init_lock: Mutex::new(()),
            pools: OnceLock::new(),
            log_base_pool: Arc::new(LogBaseFreeList::new()),
        }
    }

    /// Create a [`BufferPool`] without populating arenas until [`Self::finalize_with_page_size`].
    /// Prior to finalization, allocations return temporary buffers.
    pub fn begin_init(io: &Arc<dyn IO>, arena_size: usize) -> Arc<Self> {
        Arc::new(Self::new(Some(Arc::clone(io)), arena_size, None))
    }

    /// Test-only constructor with an explicit mapped-bytes ceiling to exercise budget fallback
    /// deterministically without allocating physical RAM.
    #[cfg(test)]
    fn begin_init_capped(
        io: &Arc<dyn IO>,
        arena_size: usize,
        max_mapped_bytes: usize,
    ) -> Arc<Self> {
        Arc::new(Self::new(
            Some(Arc::clone(io)),
            arena_size,
            Some(max_mapped_bytes),
        ))
    }

    /// Total virtual memory bytes currently mapped by this pool across primary and dynamic slabs.
    pub fn mapped_bytes(&self) -> usize {
        self.budget.mapped_bytes()
    }

    /// Request a [`Buffer`] of logical length `len`.
    #[inline]
    pub fn allocate(&self, len: usize) -> Buffer {
        if len == 0 {
            return Buffer::new_temporary(0);
        }
        let Some(pools) = self.pools.get() else {
            return Buffer::new_temporary(len);
        };
        if len == pools.wal_frame_size {
            return pools
                .wal_frame_pool
                .alloc(len)
                .unwrap_or_else(|| Buffer::new_temporary(len));
        }
        if len <= pools.db_page_size {
            return pools
                .page_pool
                .alloc(len)
                .unwrap_or_else(|| Buffer::new_temporary(len));
        }
        Buffer::new_temporary(len)
    }

    /// Request a [`Buffer`] sized to the initialized database page size.
    #[inline]
    pub fn get_page(&self) -> Buffer {
        let Some(pools) = self.pools.get() else {
            return Buffer::new_temporary(Self::DEFAULT_PAGE_SIZE);
        };
        pools
            .page_pool
            .alloc(pools.db_page_size)
            .unwrap_or_else(|| Buffer::new_temporary(pools.db_page_size))
    }

    /// Request a [`Buffer`] sized to `db_page_size + WAL_FRAME_HEADER_SIZE`.
    #[inline]
    pub fn get_wal_frame(&self) -> Buffer {
        let Some(pools) = self.pools.get() else {
            let fallback_len = Self::DEFAULT_PAGE_SIZE.saturating_add(WAL_FRAME_HEADER_SIZE);
            return Buffer::new_temporary(fallback_len);
        };
        pools
            .wal_frame_pool
            .alloc(pools.wal_frame_size)
            .unwrap_or_else(|| Buffer::new_temporary(pools.wal_frame_size))
    }

    /// Finalize the pool for `page_size`.
    ///
    /// When an [`IO`] handle is attached, initialization may map a temporary candidate primary
    /// arena to probe [`IO::register_fixed_buffer`] and immediately release it if the backend
    /// declines registration (`0` retained primary arenas).
    ///
    /// Idempotent when called again with the same `page_size`; returns
    /// [`LimboError::InvalidArgument`] if `page_size == 0` or if the pool was already finalized
    /// with a different page size.
    pub fn finalize_with_page_size(&self, page_size: usize) -> crate::Result<()> {
        if page_size == 0 {
            return Err(LimboError::InvalidArgument(
                "buffer pool page size must be greater than zero".into(),
            ));
        }
        tracing::trace!("finalize page size called with size {page_size}");
        if let Some(existing) = self.pools.get() {
            Self::check_matching_page_size(existing, page_size)?;
            self.log_base_pool.on_page_size(page_size);
            Self::reinit_temp_buffer_cache(page_size);
            tracing::trace!("Buffer pool already initialized, skipping finalize");
            return Ok(());
        }

        let init_result = {
            let _guard = self.init_lock.lock();
            if let Some(existing) = self.pools.get() {
                Self::check_matching_page_size(existing, page_size)
            } else {
                let initialized = self.build_pools(page_size)?;
                if self.pools.set(initialized).is_err() {
                    match self.pools.get() {
                        Some(existing) => Self::check_matching_page_size(existing, page_size),
                        None => Err(LimboError::InternalError(
                            "BufferPool initialization state unexpectedly raced".into(),
                        )),
                    }
                } else {
                    Ok(())
                }
            }
        };
        init_result?;
        self.log_base_pool.on_page_size(page_size);
        Self::reinit_temp_buffer_cache(page_size);
        Ok(())
    }

    fn check_matching_page_size(
        existing: &InitializedPools,
        requested: usize,
    ) -> crate::Result<()> {
        if existing.db_page_size == requested {
            Ok(())
        } else {
            Err(LimboError::InvalidArgument(format!(
                "BufferPool already finalized with page_size {}, cannot re-finalize with {requested}",
                existing.db_page_size
            )))
        }
    }

    fn reinit_temp_buffer_cache(page_size: usize) {
        let _ = TEMP_BUFFER_CACHE_PAGE_SIZE.try_with(|configured| {
            if configured.get() == page_size {
                return;
            }
            let _ = TEMP_BUFFER_CACHE.try_with(|cache| {
                if let Ok(mut cache) = cache.try_borrow_mut() {
                    cache.reinit_cache(page_size);
                    configured.set(page_size);
                }
            });
        });
    }

    fn build_pools(&self, page_size: usize) -> crate::Result<InitializedPools> {
        let wal_frame_size = page_size
            .checked_add(WAL_FRAME_HEADER_SIZE)
            .ok_or(LimboError::IntegerOverflow)?;
        let page_raw = DYNAMIC_SLAB_SLOTS
            .checked_mul(page_size)
            .ok_or(LimboError::IntegerOverflow)?;
        let wal_raw = DYNAMIC_SLAB_SLOTS
            .checked_mul(wal_frame_size)
            .ok_or(LimboError::IntegerOverflow)?;
        if let Some(page_align) = host_page_size() {
            let _ = align_up(page_raw, page_align).ok_or(LimboError::IntegerOverflow)?;
            let _ = align_up(wal_raw, page_align).ok_or(LimboError::IntegerOverflow)?;
        }

        // Attempt `io_uring` fixed-buffer registration only when an IO handle is attached.
        // If the backend rejects registration (macOS, Windows, SyscallIO, MemoryIO, or
        // RLIMIT_MEMLOCK exhaustion), release the mapping immediately and skip WAL registration
        // so zero eager arenas are retained.
        let page_primary = self.io.as_ref().and_then(|io| {
            Slab::try_new_registered(page_size, self.arena_size, io, Arc::clone(&self.budget))
        });
        let wal_primary = if page_primary.is_some() {
            self.io.as_ref().and_then(|io| {
                Slab::try_new_registered(
                    wal_frame_size,
                    self.arena_size,
                    io,
                    Arc::clone(&self.budget),
                )
            })
        } else {
            None
        };

        Ok(InitializedPools {
            db_page_size: page_size,
            wal_frame_size,
            page_pool: SizePool {
                primary: page_primary,
                dynamic: SlabClass::new(page_size, Arc::clone(&self.budget)),
            },
            wal_frame_pool: SizePool {
                primary: wal_primary,
                dynamic: SlabClass::new(wal_frame_size, Arc::clone(&self.budget)),
            },
        })
    }

    #[cfg(test)]
    fn page_slab_counts(&self) -> (usize, usize) {
        self.pools
            .get()
            .map_or((0, 0), |p| p.page_pool.dynamic.slab_counts())
    }

    #[cfg(test)]
    fn wal_frame_slab_counts(&self) -> (usize, usize) {
        self.pools
            .get()
            .map_or((0, 0), |p| p.wal_frame_pool.dynamic.slab_counts())
    }

    #[cfg(test)]
    fn page_slab_mapped_len(&self) -> Option<usize> {
        self.pools
            .get()
            .and_then(|p| p.page_pool.dynamic.mapped_len())
    }

    #[cfg(test)]
    fn wal_frame_slab_mapped_len(&self) -> Option<usize> {
        self.pools
            .get()
            .and_then(|p| p.wal_frame_pool.dynamic.mapped_len())
    }

    #[cfg(test)]
    fn page_standby_counters(&self) -> (usize, usize) {
        self.pools
            .get()
            .map_or((0, 0), |p| p.page_pool.dynamic.standby_counters())
    }

    /// Acquire a pooled [`LogBaseBuffer`] initialized with a copy of `src`.
    ///
    /// Reuses a free slot matching `src.len()` when available and drops any mismatched-size free
    /// slots on page-size change. Dropping the returned buffer automatically returns its slot to
    /// this pool's demand-bounded free-list.
    #[inline]
    pub fn acquire_log_base(&self, src: &[u8], cache_budget: Option<usize>) -> LogBaseBuffer {
        self.log_base_pool.acquire(src, cache_budget)
    }

    /// Reconcile the `LogBase` free-list after a write transaction commits: contracts excess free
    /// buffers via Cormen §17.4 quarter-shrink against the transaction's observed demand (draining
    /// to zero when no `LogBase`s were used) and resets the epoch peak for the next transaction.
    #[inline]
    pub fn on_commit_log_base(&self, cache_budget: Option<usize>) {
        self.log_base_pool.on_commit(cache_budget);
    }

    /// Reconcile the `LogBase` free-list after a write transaction rolls back: caps excess free
    /// buffers by `cache_budget` and resets the epoch peak while keeping returned slots available
    /// for an immediate retry.
    #[inline]
    pub fn on_rollback_log_base(&self, cache_budget: Option<usize>) {
        self.log_base_pool.on_rollback(cache_budget);
    }

    /// Update the `LogBase` free-list budget ceiling (e.g. after `PRAGMA cache_size` shrinks) and
    /// release any excess free slots without disturbing an in-flight writer's live demand peak.
    #[inline]
    pub fn trim_log_base_to_budget(&self, cache_budget: usize) {
        self.log_base_pool.trim_to_budget(cache_budget);
    }

    /// Release all currently free `LogBase` buffers back to the allocator (called on checkpoint so
    /// idle pools retain zero free `LogBase` heap).
    #[inline]
    pub fn drain_log_base_free_list(&self) {
        self.log_base_pool.drain();
    }

    #[cfg(test)]
    pub(crate) fn log_base_free_count(&self) -> usize {
        self.log_base_pool.free_count()
    }

    #[cfg(test)]
    pub(crate) fn log_base_free_bytes(&self) -> usize {
        self.log_base_pool.free_bytes()
    }

    #[cfg(test)]
    pub(crate) fn log_base_checked_out(&self) -> usize {
        self.log_base_pool.checked_out()
    }

    #[cfg(test)]
    pub(crate) fn log_base_pool_page_size(&self) -> usize {
        self.log_base_pool.page_size()
    }

    #[cfg(test)]
    pub(crate) fn log_base_reuse_stats(&self) -> (u64, u64) {
        self.log_base_pool.reuse_stats()
    }

    #[cfg(test)]
    fn wal_frame_standby_counters(&self) -> (usize, usize) {
        self.pools
            .get()
            .map_or((0, 0), |p| p.wal_frame_pool.dynamic.standby_counters())
    }
}

/// RAII page-sized buffer for [`crate::storage::pager::LogBase`] delta pre-images.
///
/// Derefs to `[u8]` and returns its backing allocation to the owning [`BufferPool`]'s
/// demand-bounded free-list on [`Drop`] (including on error, rollback, or panic unwind) via a
/// [`Weak`] handle so no `Arc` reference cycle can form.
#[derive(Debug)]
pub struct LogBaseBuffer {
    buf: Option<Box<[u8]>>,
    pool: Option<Weak<LogBaseFreeList>>,
}

crate::assert::assert_send_sync!(LogBaseBuffer);

impl LogBaseBuffer {
    /// Allocate a standalone (non-pooled) `LogBaseBuffer` initialized from `src`.
    pub fn from_slice_unpooled(src: &[u8]) -> Self {
        Self {
            buf: Some(src.to_vec().into_boxed_slice()),
            pool: None,
        }
    }

    /// Borrow the page bytes as an immutable slice.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.buf.as_deref().unwrap_or(&[])
    }

    /// Borrow the page bytes as a mutable slice.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buf.as_deref_mut().unwrap_or(&mut [])
    }

    /// Safely copy `src` into this buffer, refusing mismatched lengths with a typed error.
    pub fn copy_from_slice(&mut self, src: &[u8]) -> crate::Result<()> {
        let dst = self.as_mut_slice();
        if dst.len() != src.len() {
            return Err(LimboError::InvalidArgument(format!(
                "LogBaseBuffer length mismatch: buffer holds {} bytes, source holds {}",
                dst.len(),
                src.len()
            )));
        }
        dst.copy_from_slice(src);
        Ok(())
    }
}

impl std::ops::Deref for LogBaseBuffer {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl std::ops::DerefMut for LogBaseBuffer {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl AsRef<[u8]> for LogBaseBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsMut<[u8]> for LogBaseBuffer {
    #[inline]
    fn as_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl Drop for LogBaseBuffer {
    fn drop(&mut self) {
        if let (Some(buf), Some(pool)) = (self.buf.take(), self.pool.take()) {
            if let Some(free_list) = pool.upgrade() {
                free_list.release(buf);
            }
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum LogBaseIdlePhase {
    /// Prior transaction used `LogBase`s (or just rolled back); tolerate one zero-demand commit
    /// (e.g. post-rollback page-cache reload) while halving excess capacity before draining to zero.
    #[default]
    Warm,
    /// Previous commit already observed zero `LogBase` demand; a second consecutive zero-demand
    /// commit drains the free-list completely to zero bytes.
    Cooling,
}

#[derive(Debug, Default)]
struct LogBasePoolState {
    /// Page size of every buffer currently stored in `free` (`0` before first use).
    page_size: usize,
    /// Recycled page-sized buffers awaiting reuse (`all(|b| b.len() == page_size)`).
    free: Vec<Box<[u8]>>,
    /// Count of `LogBaseBuffer`s currently checked out from this pool.
    checked_out: usize,
    /// Peak simultaneously checked-out `LogBaseBuffer`s in the current transaction epoch.
    epoch_peak: usize,
    /// Most recent caller-supplied page-cache capacity (in pages).
    budget_cap: Option<usize>,
    /// Explicit idle hysteresis across consecutive zero-demand commits.
    idle_phase: LogBaseIdlePhase,
}

impl LogBasePoolState {
    /// Hard free-list ceiling derived from the engine's structural working-set floor
    /// (`MINIMUM_PAGE_CACHE_SIZE_IN_PAGES`, `page_cache.rs:25`) clamped by any smaller caller
    /// cache budget.
    fn ceiling(&self) -> usize {
        let structural_cap = crate::storage::page_cache::MINIMUM_PAGE_CACHE_SIZE_IN_PAGES;
        match self.budget_cap {
            Some(budget) => budget.min(structural_cap),
            None => structural_cap,
        }
    }

    fn effective_cap(&self) -> usize {
        self.epoch_peak.min(self.ceiling())
    }

    fn max_free(&self) -> usize {
        self.ceiling().saturating_sub(self.checked_out)
    }

    fn trim_free_to(&mut self, limit: usize, evicted: &mut Vec<Box<[u8]>>) {
        if self.free.len() > limit {
            evicted.extend(self.free.drain(limit..));
            self.shrink_free_vec();
        }
    }

    fn shrink_free_vec(&mut self) {
        if self.free.is_empty() {
            self.free.shrink_to_fit();
        } else if self.free.len().saturating_mul(4) <= self.free.capacity() {
            self.free.shrink_to(self.free.len().saturating_mul(2));
        }
    }

    fn is_idle(&self) -> bool {
        self.free.is_empty() && self.checked_out == 0 && self.epoch_peak == 0
    }
}

#[derive(Debug)]
struct LogBaseFreeList {
    /// True whenever `free`, `checked_out`, or `epoch_peak` may be non-zero, letting commits and
    /// checkpoints on non-packed logs skip the mutex with one atomic load.
    active: AtomicBool,
    state: Mutex<LogBasePoolState>,
    #[cfg(test)]
    hits: AtomicU64,
    #[cfg(test)]
    misses: AtomicU64,
}

impl LogBaseFreeList {
    fn new() -> Self {
        Self {
            active: AtomicBool::new(false),
            state: Mutex::new(LogBasePoolState::default()),
            #[cfg(test)]
            hits: AtomicU64::new(0),
            #[cfg(test)]
            misses: AtomicU64::new(0),
        }
    }

    fn acquire(self: &Arc<Self>, src: &[u8], cache_budget: Option<usize>) -> LogBaseBuffer {
        let page_size = src.len();
        if page_size == 0 {
            return LogBaseBuffer::from_slice_unpooled(src);
        }
        let (reused, stale) = {
            let mut state = self.state.lock();
            let mut stale = Vec::new();
            if state.page_size != page_size {
                stale = std::mem::take(&mut state.free);
                state.page_size = page_size;
            }
            if let Some(budget) = cache_budget {
                state.budget_cap = Some(budget);
            }
            state.checked_out = state.checked_out.saturating_add(1);
            state.epoch_peak = state.epoch_peak.max(state.checked_out);
            state.idle_phase = LogBaseIdlePhase::Warm;
            self.active.store(true, Ordering::Release);
            let mut reused = None;
            while let Some(candidate) = state.free.pop() {
                if candidate.len() == page_size {
                    reused = Some(candidate);
                    break;
                }
                stale.push(candidate);
            }
            let max_free = state.max_free();
            state.trim_free_to(max_free, &mut stale);
            (reused, stale)
        };
        drop(stale);
        let buf = match reused {
            Some(mut buf) => {
                #[cfg(test)]
                self.hits.fetch_add(1, Ordering::Relaxed);
                buf.copy_from_slice(src);
                buf
            }
            None => {
                #[cfg(test)]
                self.misses.fetch_add(1, Ordering::Relaxed);
                src.to_vec().into_boxed_slice()
            }
        };
        LogBaseBuffer {
            buf: Some(buf),
            pool: Some(Arc::downgrade(self)),
        }
    }

    fn release(&self, buf: Box<[u8]>) {
        let (rejected, excess) = {
            let mut state = self.state.lock();
            state.checked_out = state.checked_out.saturating_sub(1);
            let max_free = state.max_free();
            let cap = state.effective_cap().min(max_free);
            let rejected =
                if !buf.is_empty() && buf.len() == state.page_size && state.free.len() < cap {
                    state.free.push(buf);
                    None
                } else {
                    Some(buf)
                };
            let mut excess = Vec::new();
            state.trim_free_to(max_free, &mut excess);
            if state.is_idle() {
                self.active.store(false, Ordering::Release);
            }
            (rejected, excess)
        };
        drop(rejected);
        drop(excess);
    }

    fn on_page_size(&self, page_size: usize) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let evicted = {
            let mut state = self.state.lock();
            if state.page_size != page_size {
                let evicted = std::mem::take(&mut state.free);
                state.page_size = page_size;
                if state.is_idle() {
                    self.active.store(false, Ordering::Release);
                }
                evicted
            } else {
                Vec::new()
            }
        };
        drop(evicted);
    }

    fn on_commit(&self, cache_budget: Option<usize>) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let evicted = {
            let mut state = self.state.lock();
            if let Some(budget) = cache_budget {
                state.budget_cap = Some(budget);
            }
            let ceiling = state.ceiling();
            let max_free = state.max_free();
            let demand = state.epoch_peak.min(ceiling);
            let keep = if demand == 0 && state.checked_out == 0 {
                match state.idle_phase {
                    LogBaseIdlePhase::Warm => {
                        state.idle_phase = LogBaseIdlePhase::Cooling;
                        state.free.len().div_ceil(2).min(max_free)
                    }
                    LogBaseIdlePhase::Cooling => 0,
                }
            } else {
                state.idle_phase = LogBaseIdlePhase::Warm;
                if demand > 0 && demand.saturating_mul(4) <= state.free.len() {
                    // Cormen et al., Introduction to Algorithms §17.4: shrink to 2x live demand
                    // once free-list exceeds 4x demand, O(1) amortized while releasing burst memory.
                    demand.saturating_mul(2).min(max_free)
                } else {
                    state.free.len().min(max_free)
                }
            };
            let evicted = if state.free.len() > keep {
                state.free.split_off(keep)
            } else {
                Vec::new()
            };
            state.shrink_free_vec();
            state.epoch_peak = state.checked_out;
            if state.is_idle() {
                self.active.store(false, Ordering::Release);
            }
            evicted
        };
        drop(evicted);
    }

    fn on_rollback(&self, cache_budget: Option<usize>) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let evicted = {
            let mut state = self.state.lock();
            if let Some(budget) = cache_budget {
                state.budget_cap = Some(budget);
            }
            let max_free = state.max_free();
            let evicted = if state.free.len() > max_free {
                state.free.split_off(max_free)
            } else {
                Vec::new()
            };
            state.shrink_free_vec();
            state.epoch_peak = state.checked_out;
            state.idle_phase = LogBaseIdlePhase::Warm;
            if state.is_idle() {
                self.active.store(false, Ordering::Release);
            }
            evicted
        };
        drop(evicted);
    }

    fn trim_to_budget(&self, cache_budget: usize) {
        let evicted = {
            let mut state = self.state.lock();
            state.budget_cap = Some(cache_budget);
            let max_free = state.max_free();
            let evicted = if state.free.len() > max_free {
                state.free.split_off(max_free)
            } else {
                Vec::new()
            };
            state.shrink_free_vec();
            if state.is_idle() {
                self.active.store(false, Ordering::Release);
            }
            evicted
        };
        drop(evicted);
    }

    fn drain(&self) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let evicted = {
            let mut state = self.state.lock();
            let evicted = std::mem::take(&mut state.free);
            state.epoch_peak = state.checked_out;
            state.idle_phase = LogBaseIdlePhase::Cooling;
            if state.is_idle() {
                self.active.store(false, Ordering::Release);
            }
            evicted
        };
        drop(evicted);
    }

    #[cfg(test)]
    fn free_count(&self) -> usize {
        self.state.lock().free.len()
    }

    #[cfg(test)]
    fn free_bytes(&self) -> usize {
        self.state.lock().free.iter().map(|b| b.len()).sum()
    }

    #[cfg(test)]
    fn checked_out(&self) -> usize {
        self.state.lock().checked_out
    }

    #[cfg(test)]
    fn page_size(&self) -> usize {
        self.state.lock().page_size
    }

    #[cfg(test)]
    fn reuse_stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Acquire),
            self.misses.load(Ordering::Acquire),
        )
    }
}

fn dynamic_slab_mapped_len(slot_size: usize, page_align: usize) -> Option<usize> {
    let raw_bytes = DYNAMIC_SLAB_SLOTS.checked_mul(slot_size)?;
    align_up(raw_bytes, page_align)
}

/// Bounds total VM bytes mapped by a [`BufferPool`] against physical machine RAM (or a test cap).
#[derive(Debug)]
struct MappedBudget {
    mapped_bytes: AtomicUsize,
    limit_override: Option<usize>,
}

impl MappedBudget {
    fn new(limit_override: Option<usize>) -> Self {
        Self {
            mapped_bytes: AtomicUsize::new(0),
            limit_override,
        }
    }

    fn mapped_bytes(&self) -> usize {
        self.mapped_bytes.load(Ordering::Acquire)
    }

    fn limit_bytes(&self) -> Option<usize> {
        if let Some(limit) = self.limit_override {
            return Some(limit);
        }
        let phys = machine_bytes().ok()?;
        Some(usize::try_from(phys).unwrap_or(usize::MAX))
    }

    fn try_reserve(&self, bytes: usize) -> bool {
        let Some(limit) = self.limit_bytes() else {
            return false;
        };
        let mut current = self.mapped_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > limit {
                return false;
            }
            match self.mapped_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    fn release(&self, bytes: usize) {
        let mut current = self.mapped_bytes.load(Ordering::Acquire);
        loop {
            let next = current.saturating_sub(bytes);
            match self.mapped_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
}

/// Segmented VM slab class for one fixed slot size.
///
/// Ownership protocol (eliminates alloc-vs-purge/munmap races by construction):
/// 1. `active` holds unpurged slabs ready for immediate read/write; `alloc` accesses `active`
///    and claims a slot strictly while holding `state.read()` (or `state.write()`).
/// 2. `grow` serializes slow-path slab reactivation and VM allocation when `active` has no free
///    slots, so a concurrent burst maps at most one slab instead of one per thread. Fast-path
///    allocations and `on_slab_empty` never acquire `grow`; lock order is strictly `grow -> state`.
/// 3. `on_slab_empty` removes a slab from `active` only under `state.write()` after re-verifying
///    `is_all_free()`. Once removed, no live `ArenaBuffer` or concurrent allocator can reach it,
///    so OS purging (`madvise` / `DiscardVirtualMemory`) and `munmap`/`VirtualFree` run outside
///    the lock with exclusive ownership.
/// 4. `standby` holds at most one already-purged empty slab, invisible to `state.read()`.
///    Reactivation removes it from `standby` under `state.write()`, runs `Slab::reactivate`
///    exclusively outside `state`, and publishes it to `active` only if reactivation succeeds;
///    if the OS refuses reactivation, `alloc` drops and unmaps the refused standby immediately and
///    falls through to mapping a fresh slab (or temporary heap fallback if growth fails). Likewise,
///    if the OS refuses to purge a drained slab, `on_slab_empty` drops and unmaps it immediately
///    instead of retaining an unpurged resident slab in `standby`.
#[derive(Debug)]
struct SlabClass {
    slot_size: usize,
    budget: Arc<MappedBudget>,
    /// Performance hint pointing at the lowest active slab index likely to hold a free slot.
    first_free_hint: AtomicUsize,
    /// Serializes slow-path slab growth (standby reactivation or fresh VM slab mapping).
    /// Lock order: always acquire `grow` before `state`.
    grow: Mutex<()>,
    state: RwLock<SlabTable>,
    #[cfg(test)]
    standby_purges: AtomicUsize,
    #[cfg(test)]
    standby_reactivations: AtomicUsize,
}

#[derive(Debug, Default)]
struct SlabTable {
    active: Vec<Arc<Slab>>,
    standby: Option<Arc<Slab>>,
}

impl SlabClass {
    fn new(slot_size: usize, budget: Arc<MappedBudget>) -> Arc<Self> {
        Arc::new(Self {
            slot_size,
            budget,
            first_free_hint: AtomicUsize::new(0),
            grow: Mutex::new(()),
            state: RwLock::new(SlabTable::default()),
            #[cfg(test)]
            standby_purges: AtomicUsize::new(0),
            #[cfg(test)]
            standby_reactivations: AtomicUsize::new(0),
        })
    }

    fn mapped_len(&self) -> Option<usize> {
        let page_align = host_page_size()?;
        dynamic_slab_mapped_len(self.slot_size, page_align)
    }

    fn alloc(self: &Arc<Self>, len: usize) -> Option<Buffer> {
        if len == 0 || len > self.slot_size {
            return None;
        }

        // Fast path: shared read lock over active slabs in first-fit order (never touches `grow`).
        {
            let table = self.state.read();
            if let Some(buf) = self.try_alloc_from_active(&table.active, len) {
                return Some(buf);
            }
        }

        // Slow path: single-flight growth so concurrent callers on an empty or full class pack
        // into the single slab reactivated or mapped by the first grower.
        let _grow = self.grow.lock();
        {
            let table = self.state.read();
            if let Some(buf) = self.try_alloc_from_active(&table.active, len) {
                return Some(buf);
            }
        }
        let standby = {
            let mut table = self.state.write();
            if let Some(buf) = self.try_alloc_from_active(&table.active, len) {
                return Some(buf);
            }
            table.standby.take()
        };

        let slab = match standby {
            Some(slab) if slab.reactivate() => {
                #[cfg(test)]
                self.standby_reactivations.fetch_add(1, Ordering::Relaxed);
                slab
            }
            refused => {
                drop(refused);
                let mapped_len = self.mapped_len()?;
                Slab::try_new_dynamic(
                    self.slot_size,
                    mapped_len,
                    Arc::clone(&self.budget),
                    Arc::downgrade(self),
                )?
            }
        };

        let buf = Slab::try_alloc(&slab, len)?;
        {
            let mut table = self.state.write();
            let idx = table.active.len();
            slab.index_hint.store(idx, Ordering::Relaxed);
            table.active.push(slab);
            self.first_free_hint.fetch_min(idx, Ordering::Release);
        }
        Some(buf)
    }

    fn try_alloc_from_active(&self, active: &[Arc<Slab>], len: usize) -> Option<Buffer> {
        let n = active.len();
        if n == 0 {
            return None;
        }
        let start = self.first_free_hint.load(Ordering::Acquire).min(n);
        for (offset, slab) in active.iter().skip(start).enumerate() {
            let Some(idx) = start.checked_add(offset) else {
                break;
            };
            if let Some(buf) = Slab::try_alloc(slab, len) {
                if slab.slots.is_full() {
                    if let Some(next) = idx.checked_add(1) {
                        let _ = self.first_free_hint.compare_exchange(
                            idx,
                            next,
                            Ordering::Release,
                            Ordering::Relaxed,
                        );
                    }
                    if !slab.slots.is_full() {
                        self.first_free_hint.fetch_min(idx, Ordering::Release);
                    }
                }
                return Some(buf);
            }
        }
        for (idx, slab) in active.iter().take(start).enumerate() {
            if let Some(buf) = Slab::try_alloc(slab, len) {
                self.first_free_hint.fetch_min(idx, Ordering::Release);
                return Some(buf);
            }
        }
        None
    }

    fn note_slot_freed(&self, index_hint: usize) {
        self.first_free_hint
            .fetch_min(index_hint, Ordering::Release);
    }

    fn on_slab_empty(&self, slab: &Slab) {
        let (removed, want_standby) = {
            let mut table = self.state.write();
            let Some(pos) = table
                .active
                .iter()
                .position(|candidate| std::ptr::eq(Arc::as_ptr(candidate), slab))
            else {
                return;
            };
            let Some(candidate) = table.active.get(pos) else {
                return;
            };
            if !candidate.slots.is_all_free() {
                return;
            }
            let removed = table.active.remove(pos);
            for (offset, remaining) in table.active.iter().skip(pos).enumerate() {
                if let Some(new_idx) = pos.checked_add(offset) {
                    remaining.index_hint.store(new_idx, Ordering::Relaxed);
                }
            }
            self.first_free_hint.fetch_min(pos, Ordering::Release);
            let want_standby = table.standby.is_none();
            (removed, want_standby)
        };

        if !want_standby {
            // Drop outside `state.write()` so `munmap` / `VirtualFree` runs unlocked.
            drop(removed);
            return;
        }

        if !removed.purge().succeeded() {
            // OS refused reclamation: drop/unmap immediately so an unpurged resident slab is
            // never pinned in `standby`.
            drop(removed);
            return;
        }
        #[cfg(test)]
        self.standby_purges.fetch_add(1, Ordering::Relaxed);

        let excess = {
            let mut table = self.state.write();
            if table.standby.is_none() {
                table.standby = Some(removed);
                None
            } else {
                Some(removed)
            }
        };
        drop(excess);
    }

    #[cfg(test)]
    fn slab_counts(&self) -> (usize, usize) {
        let table = self.state.read();
        (table.active.len(), usize::from(table.standby.is_some()))
    }

    #[cfg(test)]
    fn standby_counters(&self) -> (usize, usize) {
        (
            self.standby_purges.load(Ordering::Acquire),
            self.standby_reactivations.load(Ordering::Acquire),
        )
    }
}

#[derive(Debug)]
enum SlotAllocator {
    /// Dynamic slab: `64 = u64::BITS` slots in a single inline lock-free `AtomicU64` word.
    /// Bit `i == 1` means free; bit `i == 0` means allocated.
    SingleWord(AtomicU64),
    /// `io_uring`-registered primary arena: multiple of 64 slots in an [`AtomicSlotBitmap`].
    MultiWord(AtomicSlotBitmap),
}

enum FreeOutcome {
    /// Slot freed; no class-level state transition required.
    None,
    /// Dynamic slab transitioned from full (`0` free) to having a free slot.
    BecameNonFull,
    /// Dynamic slab transitioned from `1` live slot to `0` live slots (all free).
    BecameEmpty,
}

impl SlotAllocator {
    fn alloc_one(&self) -> Option<u32> {
        match self {
            Self::SingleWord(word) => {
                let mut bits = word.load(Ordering::Acquire);
                while bits != 0 {
                    let slot = bits.trailing_zeros();
                    let mask = 1u64.checked_shl(slot)?;
                    let next = bits & !mask;
                    match word.compare_exchange_weak(
                        bits,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Some(slot),
                        Err(actual) => bits = actual,
                    }
                }
                None
            }
            Self::MultiWord(bitmap) => bitmap.alloc_one(),
        }
    }

    fn free_one(&self, slot_idx: u32) -> FreeOutcome {
        match self {
            Self::SingleWord(word) => {
                let Some(mask) = 1u64.checked_shl(slot_idx) else {
                    tracing::error!("buffer_pool slot index out of bounds: {slot_idx}");
                    return FreeOutcome::None;
                };
                let prev = word.fetch_or(mask, Ordering::AcqRel);
                if (prev & mask) != 0 {
                    tracing::error!("buffer_pool double-free detected for slot {slot_idx}");
                    return FreeOutcome::None;
                }
                if (prev | mask) == ALL_SLOTS_FREE {
                    FreeOutcome::BecameEmpty
                } else if prev == 0 {
                    FreeOutcome::BecameNonFull
                } else {
                    FreeOutcome::None
                }
            }
            Self::MultiWord(bitmap) => {
                bitmap.free_one(slot_idx);
                FreeOutcome::None
            }
        }
    }

    fn is_all_free(&self) -> bool {
        match self {
            Self::SingleWord(word) => word.load(Ordering::Acquire) == ALL_SLOTS_FREE,
            Self::MultiWord(_) => false,
        }
    }

    fn is_full(&self) -> bool {
        match self {
            Self::SingleWord(word) => word.load(Ordering::Acquire) == 0,
            Self::MultiWord(_) => false,
        }
    }
}

/// Contiguous virtual memory mapping divided into fixed-size slots.
#[derive(Debug)]
struct Slab {
    arena_id: u32,
    mapping: arena::Mapping,
    slot_size: usize,
    slots: SlotAllocator,
    /// Owning [`SlabClass`] for dynamic slabs (`None` for `io_uring`-registered primary arenas).
    owner: Option<Weak<SlabClass>>,
    /// Best-effort index in `SlabTable::active` for first-fit hint pullback on full->non-full.
    index_hint: AtomicUsize,
}

impl Slab {
    /// Try to allocate and register a primary `io_uring` fixed-buffer arena.
    /// Returns `None` without retaining any mapping if registration is unsupported or fails.
    fn try_new_registered(
        slot_size: usize,
        arena_size: usize,
        io: &Arc<dyn IO>,
        budget: Arc<MappedBudget>,
    ) -> Option<Arc<Self>> {
        if slot_size == 0 {
            return None;
        }
        let min_slots = arena_size.div_ceil(slot_size).max(DYNAMIC_SLAB_SLOTS);
        let rounded_slots = align_up(min_slots, DYNAMIC_SLAB_SLOTS)?;
        let rounded_slots_u32 = u32::try_from(rounded_slots).ok()?;
        let raw_bytes = rounded_slots.checked_mul(slot_size)?;
        let align = host_page_size()?.max(FIXED_BUFFER_MIN_ALIGN);
        let mapped_len = align_up(raw_bytes, align)?;
        if mapped_len > BufferPool::MAX_ARENA_SIZE {
            return None;
        }
        let mapping = arena::Mapping::alloc(mapped_len, budget)?;
        let id = io
            .register_fixed_buffer(mapping.base(), mapping.mapped_len())
            .ok()?;
        if id >= UNREGISTERED_START {
            return None;
        }
        tracing::trace!(
            "registered io_uring primary arena {id} with {mapped_len} B and slot size {slot_size}"
        );
        Some(Arc::new(Self {
            arena_id: id,
            mapping,
            slot_size,
            slots: SlotAllocator::MultiWord(AtomicSlotBitmap::new(rounded_slots_u32)),
            owner: None,
            index_hint: AtomicUsize::new(0),
        }))
    }

    fn try_new_dynamic(
        slot_size: usize,
        mapped_len: usize,
        budget: Arc<MappedBudget>,
        owner: Weak<SlabClass>,
    ) -> Option<Arc<Self>> {
        let mapping = arena::Mapping::alloc(mapped_len, budget)?;
        Some(Arc::new(Self {
            arena_id: UNREGISTERED_START,
            mapping,
            slot_size,
            slots: SlotAllocator::SingleWord(AtomicU64::new(ALL_SLOTS_FREE)),
            owner: Some(owner),
            index_hint: AtomicUsize::new(0),
        }))
    }

    fn try_alloc(slab: &Arc<Self>, logical_len: usize) -> Option<Buffer> {
        if logical_len == 0 || logical_len > slab.slot_size {
            return None;
        }
        let slot_idx = slab.slots.alloc_one()?;
        let Ok(slot_idx_usize) = usize::try_from(slot_idx) else {
            let _ = slab.slots.free_one(slot_idx);
            return None;
        };
        let Some(offset) = slot_idx_usize.checked_mul(slab.slot_size) else {
            let _ = slab.slots.free_one(slot_idx);
            return None;
        };
        let Some(buf) =
            slab.mapping
                .alloc_buffer(slab, offset, logical_len, slab.arena_id, slot_idx)
        else {
            let _ = slab.slots.free_one(slot_idx);
            return None;
        };
        Some(Buffer::new_pooled(buf))
    }

    fn purge(&self) -> arena::PurgeOutcome {
        self.mapping.purge()
    }

    #[must_use]
    fn reactivate(&self) -> bool {
        self.mapping.reactivate()
    }

    fn free_slot(&self, slot_idx: u32) {
        match self.slots.free_one(slot_idx) {
            FreeOutcome::None => {}
            FreeOutcome::BecameNonFull => {
                if let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) {
                    owner.note_slot_freed(self.index_hint.load(Ordering::Relaxed));
                }
            }
            FreeOutcome::BecameEmpty => {
                if let Some(owner) = self.owner.as_ref().and_then(Weak::upgrade) {
                    owner.on_slab_empty(self);
                }
            }
        }
    }
}

/// Encapsulates all platform virtual-memory operations (`mmap`/`munmap`/`madvise`,
/// `VirtualAlloc`/`VirtualFree`/`DiscardVirtualMemory`, portable Miri/wasm fallback) and pooled
/// slot slice access (`CLAUDE.md §12`). Zero `unsafe` exists outside this module in production
/// `buffer_pool.rs`.
mod arena {
    use super::{MappedBudget, Slab, UNREGISTERED_START};
    use crate::sync::{Arc, Mutex};
    use std::ptr::NonNull;

    /// Result of requesting the OS to reclaim physical backing pages for an idle standby slab.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum PurgeOutcome {
        /// Physical pages were marked immediately reclaimable (`MADV_FREE_REUSABLE`,
        /// `MADV_DONTNEED`, or Windows `DiscardVirtualMemory`).
        Reclaimed,
        /// Windows fallback: physical pages were marked discardable via `VirtualAlloc(MEM_RESET)`
        /// and must be paired with `VirtualAlloc(MEM_RESET_UNDO)` on reactivation.
        #[cfg(any(all(windows, not(miri)), test))]
        Reset,
        /// The OS refused page reclamation; caller must drop/unmap the slab rather than retain
        /// an unpurged resident mapping in standby.
        Refused,
    }

    impl PurgeOutcome {
        pub(super) const fn succeeded(self) -> bool {
            match self {
                Self::Reclaimed => true,
                #[cfg(any(all(windows, not(miri)), test))]
                Self::Reset => true,
                Self::Refused => false,
            }
        }
    }

    /// Explicit OS backing-page lifecycle state of a [`Mapping`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum PurgeState {
        /// Active read/write slab; no reactivation call needed before use.
        Active,
        /// macOS/Apple: purged via `MADV_FREE_REUSABLE`; requires `MADV_FREE_REUSE` returning `0`
        /// before transitioning back to `Active`.
        #[cfg(any(all(unix, target_vendor = "apple", not(miri)), test))]
        Reusable,
        /// Purged via `MADV_DONTNEED`, Windows `DiscardVirtualMemory`, or portable fallback;
        /// requires no OS call to transition back to `Active`.
        #[cfg(any(not(all(unix, target_vendor = "apple", not(miri))), test))]
        Reclaimed,
        /// Windows only: purged via `VirtualAlloc(MEM_RESET)`; requires `MEM_RESET_UNDO` returning
        /// non-null before transitioning back to `Active` (never paired with
        /// `DiscardVirtualMemory`).
        #[cfg(any(all(windows, not(miri)), test))]
        Reset,
    }

    impl PurgeState {
        #[cfg(any(all(windows, not(miri)), test))]
        const fn after_purge(self, outcome: PurgeOutcome) -> Self {
            match outcome {
                PurgeOutcome::Reclaimed => Self::Reclaimed,
                PurgeOutcome::Reset => Self::Reset,
                PurgeOutcome::Refused => self,
            }
        }
    }

    /// Apple/macOS reactivation state transition: invoke `MADV_FREE_REUSE` strictly when the
    /// mapping was purged via `MADV_FREE_REUSABLE` (`PurgeState::Reusable`). Transitions to
    /// `PurgeState::Active` and returns `true` only if `MADV_FREE_REUSE` succeeds; on refusal,
    /// preserves `PurgeState::Reusable` and returns `false`.
    #[cfg(any(all(unix, target_vendor = "apple", not(miri)), test))]
    pub(super) fn apple_reactivate_transition(
        state: PurgeState,
        try_free_reuse: impl FnOnce() -> bool,
    ) -> (PurgeState, bool) {
        match state {
            PurgeState::Active => (PurgeState::Active, true),
            PurgeState::Reusable => {
                if try_free_reuse() {
                    (PurgeState::Active, true)
                } else {
                    (PurgeState::Reusable, false)
                }
            }
            #[cfg(test)]
            PurgeState::Reclaimed => (PurgeState::Active, true),
            #[cfg(test)]
            PurgeState::Reset => (PurgeState::Reset, false),
        }
    }

    /// Two-stage Windows purge state transition: try `DiscardVirtualMemory` first (`Reclaimed`),
    /// fall back to `VirtualAlloc(MEM_RESET)` (`Reset`), or return `Refused` without changing state.
    #[cfg(any(all(windows, not(miri)), test))]
    pub(super) fn windows_purge_transition(
        state: PurgeState,
        discard_succeeded: bool,
        try_mem_reset: impl FnOnce() -> bool,
    ) -> (PurgeState, PurgeOutcome) {
        let outcome = if discard_succeeded {
            PurgeOutcome::Reclaimed
        } else if try_mem_reset() {
            PurgeOutcome::Reset
        } else {
            PurgeOutcome::Refused
        };
        (state.after_purge(outcome), outcome)
    }

    /// Windows reactivation state transition: invoke `MEM_RESET_UNDO` strictly when the mapping
    /// was purged via `MEM_RESET` (`PurgeState::Reset`), never after `DiscardVirtualMemory`.
    /// Transitions to `PurgeState::Active` and returns `true` only if `MEM_RESET_UNDO` succeeds;
    /// on refusal, preserves `PurgeState::Reset` and returns `false`.
    #[cfg(any(all(windows, not(miri)), test))]
    pub(super) fn windows_reactivate_transition(
        state: PurgeState,
        try_reset_undo: impl FnOnce() -> bool,
    ) -> (PurgeState, bool) {
        match state {
            PurgeState::Active | PurgeState::Reclaimed => (PurgeState::Active, true),
            PurgeState::Reset => {
                if try_reset_undo() {
                    (PurgeState::Active, true)
                } else {
                    (PurgeState::Reset, false)
                }
            }
            #[cfg(test)]
            PurgeState::Reusable => (PurgeState::Reusable, false),
        }
    }

    #[cfg(test)]
    crate::thread::thread_local! {
        /// Thread-local one-shot purge refusal injector for deterministic unit tests.
        static FAIL_NEXT_PURGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        /// Thread-local one-shot OS release (`munmap`/`VirtualFree`) refusal injector for tests.
        static FAIL_NEXT_DEALLOC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        /// Thread-local one-shot OS reactivation refusal injector for deterministic unit tests.
        static FAIL_NEXT_REACTIVATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(test)]
    pub(super) fn set_fail_next_purge(fail: bool) {
        let _ = FAIL_NEXT_PURGE.try_with(|flag| flag.set(fail));
    }

    #[cfg(test)]
    fn take_fail_next_purge() -> bool {
        FAIL_NEXT_PURGE
            .try_with(|flag| flag.replace(false))
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(super) fn set_fail_next_dealloc(fail: bool) {
        let _ = FAIL_NEXT_DEALLOC.try_with(|flag| flag.set(fail));
    }

    #[cfg(test)]
    fn take_fail_next_dealloc() -> bool {
        FAIL_NEXT_DEALLOC
            .try_with(|flag| flag.replace(false))
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(super) fn set_fail_next_reactivate(fail: bool) {
        let _ = FAIL_NEXT_REACTIVATE.try_with(|flag| flag.set(fail));
    }

    #[cfg(test)]
    fn take_fail_next_reactivate() -> bool {
        FAIL_NEXT_REACTIVATE
            .try_with(|flag| flag.replace(false))
            .unwrap_or(false)
    }

    #[derive(Debug)]
    /// A buffer allocated from a VM slab or registered primary arena managed by
    /// [`super::BufferPool`].
    pub struct ArenaBuffer {
        /// Owning slab or registered primary arena. Keeping this `Arc` alive ensures the backing
        /// virtual memory mapping stays valid until after `ArenaBuffer::drop` releases the slot.
        slab: Arc<Slab>,
        /// Pointer to the start of this slot inside `slab`'s mapping.
        ptr: NonNull<u8>,
        /// Registered `io_uring` fixed-buffer index (`< UNREGISTERED_START`), or
        /// `UNREGISTERED_START` for dynamic unregistered slabs.
        arena_id: u32,
        /// Slot index within `slab`.
        slot_idx: u32,
        /// Logical length requested by the caller (`<= slab.slot_size`).
        len: usize,
    }

    // SAFETY: `ptr` points to a disjoint slot inside `self.slab`'s live mapping, kept valid by
    // `self.slab: Arc<Slab>` until `ArenaBuffer::drop` finishes. Callers synchronize shared mutable
    // access to `Buffer` externally.
    unsafe impl Sync for ArenaBuffer {}
    // SAFETY: Ownership of the claimed slot moves with `ArenaBuffer`; `self.slab: Arc<Slab>` is
    // `Send + Sync` and keeps the mapping valid across threads until drop.
    unsafe impl Send for ArenaBuffer {}

    impl ArenaBuffer {
        fn new(
            slab: Arc<Slab>,
            ptr: NonNull<u8>,
            len: usize,
            arena_id: u32,
            slot_idx: u32,
        ) -> Self {
            ArenaBuffer {
                slab,
                ptr,
                arena_id,
                slot_idx,
                len,
            }
        }

        #[inline(always)]
        /// Returns the `id` of the underlying arena only if it was registered with `io_uring`.
        pub const fn fixed_id(&self) -> Option<u32> {
            if self.arena_id < UNREGISTERED_START {
                Some(self.arena_id)
            } else {
                None
            }
        }

        /// The requested size of the allocation (`<= slab.slot_size`).
        pub const fn logical_len(&self) -> usize {
            self.len
        }

        pub fn as_slice(&self) -> &[u8] {
            // SAFETY: `self.ptr` is valid for `self.len` bytes for the lifetime of `self`.
            unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.logical_len()) }
        }

        pub fn as_mut_slice(&mut self) -> &mut [u8] {
            // SAFETY: `self.ptr` is valid for `self.len` bytes and uniquely borrowed via `&mut self`.
            unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.logical_len()) }
        }
    }

    impl Drop for ArenaBuffer {
        fn drop(&mut self) {
            self.slab.free_slot(self.slot_idx);
        }
    }

    impl std::ops::Deref for ArenaBuffer {
        type Target = [u8];
        fn deref(&self) -> &Self::Target {
            self.as_slice()
        }
    }

    impl std::ops::DerefMut for ArenaBuffer {
        fn deref_mut(&mut self) -> &mut Self::Target {
            self.as_mut_slice()
        }
    }

    /// RAII owner of a single OS virtual-memory slab mapping and its [`MappedBudget`] charge.
    #[derive(Debug)]
    pub(super) struct Mapping {
        base: NonNull<u8>,
        len: usize,
        budget: Arc<MappedBudget>,
        purge_state: Mutex<PurgeState>,
    }

    // SAFETY: `base..base+len` is an unaliased OS virtual-memory mapping owned exclusively by this
    // `Mapping` and released only in `Mapping::drop`. Mutable lifecycle state is synchronized by
    // `purge_state: Mutex<PurgeState>` and `budget: Arc<MappedBudget>`.
    unsafe impl Send for Mapping {}
    // SAFETY: Shared references only compute disjoint slot addresses inside `base..base+len` or
    // serialize purge/reactivate transitions under `purge_state`; callers enforce zero live slots
    // via `SlabClass`'s ownership protocol before invoking `purge` or `reactivate`.
    unsafe impl Sync for Mapping {}

    impl Mapping {
        /// Reserve `len` bytes from `budget` and allocate an OS-page-aligned anonymous mapping.
        /// Releases the budget reservation automatically if the OS allocation fails.
        pub(super) fn alloc(len: usize, budget: Arc<MappedBudget>) -> Option<Self> {
            if len == 0 || !budget.try_reserve(len) {
                return None;
            }
            let Some(base) = os_alloc(len) else {
                budget.release(len);
                return None;
            };
            Some(Self {
                base,
                len,
                budget,
                purge_state: Mutex::new(PurgeState::Active),
            })
        }

        pub(super) const fn base(&self) -> NonNull<u8> {
            self.base
        }

        pub(super) const fn mapped_len(&self) -> usize {
            self.len
        }

        /// Construct an [`ArenaBuffer`] for a claimed slot at `[offset..offset+logical_len)`.
        pub(super) fn alloc_buffer(
            &self,
            slab: &Arc<Slab>,
            offset: usize,
            logical_len: usize,
            arena_id: u32,
            slot_idx: u32,
        ) -> Option<ArenaBuffer> {
            let end = offset.checked_add(logical_len)?;
            if end > self.len {
                return None;
            }
            // SAFETY: `offset + logical_len <= self.len`, `self.base` stays live for the lifetime
            // of the cloned `Arc<Slab>`, and `slot_idx` was uniquely claimed from `slab.slots`.
            let ptr = unsafe { NonNull::new_unchecked(self.base.as_ptr().add(offset)) };
            Some(ArenaBuffer::new(
                Arc::clone(slab),
                ptr,
                logical_len,
                arena_id,
                slot_idx,
            ))
        }

        /// Request immediate OS physical-page reclamation for this idle mapping.
        pub(super) fn purge(&self) -> PurgeOutcome {
            let mut state = self.purge_state.lock();
            #[cfg(test)]
            if take_fail_next_purge() {
                return PurgeOutcome::Refused;
            }
            let (next_state, outcome) = os_purge(self.base, self.len, *state);
            *state = next_state;
            outcome
        }

        /// Reactivate a previously purged standby mapping before exposing any slot for I/O.
        /// Returns `true` only when the mapping is in [`PurgeState::Active`]; on OS refusal,
        /// preserves the prior purge state and returns `false`.
        #[must_use]
        pub(super) fn reactivate(&self) -> bool {
            let mut state = self.purge_state.lock();
            #[cfg(test)]
            if !matches!(*state, PurgeState::Active) && take_fail_next_reactivate() {
                return false;
            }
            let (next_state, ok) = os_reactivate(self.base, self.len, *state);
            *state = next_state;
            ok
        }

        #[cfg(test)]
        pub(super) fn purge_state(&self) -> PurgeState {
            *self.purge_state.lock()
        }
    }

    impl Drop for Mapping {
        fn drop(&mut self) {
            if release_mapping(self.base, self.len) {
                self.budget.release(self.len);
            }
        }
    }

    #[must_use]
    fn release_mapping(ptr: NonNull<u8>, len: usize) -> bool {
        #[cfg(test)]
        if take_fail_next_dealloc() {
            // Release the underlying test mapping so unit tests and Miri never leak VM, while
            // reporting OS release refusal so `Mapping::drop` retains the budget charge.
            let _released = os_dealloc(ptr, len);
            return false;
        }
        os_dealloc(ptr, len)
    }

    #[cfg(all(unix, not(miri)))]
    fn os_alloc(len: usize) -> Option<NonNull<u8>> {
        use libc::{mmap, MAP_ANONYMOUS, MAP_PRIVATE, PROT_READ, PROT_WRITE};

        // SAFETY: anonymous private mapping with null address hint and `fd = -1`, `offset = 0`,
        // `len > 0`. `MADV_HUGEPAGE` is omitted so sub-2 MiB slabs reclaim cleanly on Linux.
        let ptr = unsafe {
            mmap(
                std::ptr::null_mut(),
                len,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            tracing::warn!("mmap({len}) failed: {}", std::io::Error::last_os_error());
            return None;
        }
        NonNull::new(ptr.cast::<u8>())
    }

    #[cfg(all(unix, not(miri)))]
    #[must_use]
    fn os_dealloc(ptr: NonNull<u8>, len: usize) -> bool {
        use std::ffi::c_void;

        // SAFETY: `ptr..ptr+len` is a live mapping returned by `os_alloc(len)` and `Mapping::drop`
        // runs only once no live `Arc<Slab>` or `ArenaBuffer` remains.
        let result = unsafe { libc::munmap(ptr.as_ptr().cast::<c_void>(), len) };
        if result != 0 {
            tracing::warn!("munmap({len}) failed: {}", std::io::Error::last_os_error());
            false
        } else {
            true
        }
    }

    #[cfg(all(unix, not(miri)))]
    fn os_purge(ptr: NonNull<u8>, len: usize, state: PurgeState) -> (PurgeState, PurgeOutcome) {
        use std::ffi::c_void;

        #[cfg(target_vendor = "apple")]
        {
            // SAFETY: `ptr..ptr+len` is an OS-page-aligned mapping owned exclusively by the caller
            // with zero live slots. `MADV_FREE_REUSABLE` immediately deducts pages from XNU
            // `phys_footprint`.
            let rc = unsafe {
                libc::madvise(ptr.as_ptr().cast::<c_void>(), len, libc::MADV_FREE_REUSABLE)
            };
            if rc == 0 {
                (PurgeState::Reusable, PurgeOutcome::Reclaimed)
            } else {
                tracing::debug!(
                    "madvise(MADV_FREE_REUSABLE, {len}) failed: {}",
                    std::io::Error::last_os_error()
                );
                (state, PurgeOutcome::Refused)
            }
        }
        #[cfg(not(target_vendor = "apple"))]
        {
            // SAFETY: `ptr..ptr+len` is an OS-page-aligned mapping owned exclusively by the caller
            // with zero live slots. `MADV_DONTNEED` drops anonymous physical pages immediately.
            let rc =
                unsafe { libc::madvise(ptr.as_ptr().cast::<c_void>(), len, libc::MADV_DONTNEED) };
            if rc == 0 {
                (PurgeState::Reclaimed, PurgeOutcome::Reclaimed)
            } else {
                tracing::debug!(
                    "madvise(MADV_DONTNEED, {len}) failed: {}",
                    std::io::Error::last_os_error()
                );
                (state, PurgeOutcome::Refused)
            }
        }
    }

    #[cfg(all(unix, not(miri)))]
    fn os_reactivate(ptr: NonNull<u8>, len: usize, state: PurgeState) -> (PurgeState, bool) {
        #[cfg(target_vendor = "apple")]
        {
            use std::ffi::c_void;

            apple_reactivate_transition(state, || {
                // SAFETY: `ptr..ptr+len` is an OS-page-aligned mapping owned exclusively by the
                // caller; `MADV_FREE_REUSE` pairs with `MADV_FREE_REUSABLE`.
                let rc = unsafe {
                    libc::madvise(ptr.as_ptr().cast::<c_void>(), len, libc::MADV_FREE_REUSE)
                };
                if rc == 0 {
                    true
                } else {
                    tracing::debug!(
                        "madvise(MADV_FREE_REUSE, {len}) failed: {}",
                        std::io::Error::last_os_error()
                    );
                    false
                }
            })
        }
        #[cfg(not(target_vendor = "apple"))]
        {
            let _ = (ptr, len);
            match state {
                PurgeState::Active | PurgeState::Reclaimed => (PurgeState::Active, true),
                #[cfg(test)]
                PurgeState::Reusable => (PurgeState::Reusable, false),
                #[cfg(test)]
                PurgeState::Reset => (PurgeState::Reset, false),
            }
        }
    }

    #[cfg(all(windows, not(miri)))]
    fn os_alloc(len: usize) -> Option<NonNull<u8>> {
        use windows_sys::Win32::System::Memory::{
            VirtualAlloc, MEM_COMMIT, MEM_RESERVE, PAGE_READWRITE,
        };

        // SAFETY: reserving and committing fresh anonymous read/write pages with null base hint
        // and `len > 0`.
        let ptr = unsafe {
            VirtualAlloc(
                std::ptr::null(),
                len,
                MEM_RESERVE | MEM_COMMIT,
                PAGE_READWRITE,
            )
        };
        if ptr.is_null() {
            tracing::warn!(
                "VirtualAlloc({len}) failed: {}",
                std::io::Error::last_os_error()
            );
            return None;
        }
        NonNull::new(ptr.cast::<u8>())
    }

    #[cfg(all(windows, not(miri)))]
    #[must_use]
    fn os_dealloc(ptr: NonNull<u8>, _len: usize) -> bool {
        use std::ffi::c_void;
        use windows_sys::Win32::System::Memory::{VirtualFree, MEM_RELEASE};

        // SAFETY: `ptr` was returned by `VirtualAlloc`, `dwSize == 0` is required with
        // `MEM_RELEASE`, and `Mapping::drop` runs only once no live references remain.
        let ok = unsafe { VirtualFree(ptr.as_ptr().cast::<c_void>(), 0, MEM_RELEASE) };
        if ok == 0 {
            tracing::warn!("VirtualFree failed: {}", std::io::Error::last_os_error());
            false
        } else {
            true
        }
    }

    #[cfg(all(windows, not(miri)))]
    fn os_purge(ptr: NonNull<u8>, len: usize, state: PurgeState) -> (PurgeState, PurgeOutcome) {
        use std::ffi::c_void;
        use windows_sys::Win32::System::Memory::{
            DiscardVirtualMemory, VirtualAlloc, MEM_RESET, PAGE_READWRITE,
        };

        // SAFETY: `ptr..ptr+len` is an OS-page-aligned committed mapping owned exclusively by the
        // caller with zero live slots.
        let rc = unsafe { DiscardVirtualMemory(ptr.as_ptr().cast::<c_void>(), len) };
        let discard_ok = rc == 0;
        if !discard_ok {
            tracing::debug!(
                "DiscardVirtualMemory({len}) failed with Win32 error {rc}; falling back to VirtualAlloc(MEM_RESET)"
            );
        }
        windows_purge_transition(state, discard_ok, || {
            // SAFETY: `ptr..ptr+len` is an OS-page-aligned committed mapping owned exclusively by
            // the caller; `MEM_RESET` marks pages discardable while preserving the reservation.
            let reset = unsafe {
                VirtualAlloc(
                    ptr.as_ptr().cast::<c_void>(),
                    len,
                    MEM_RESET,
                    PAGE_READWRITE,
                )
            };
            if reset.is_null() {
                tracing::debug!(
                    "VirtualAlloc(MEM_RESET, {len}) failed: {}",
                    std::io::Error::last_os_error()
                );
                false
            } else {
                true
            }
        })
    }

    #[cfg(all(windows, not(miri)))]
    fn os_reactivate(ptr: NonNull<u8>, len: usize, state: PurgeState) -> (PurgeState, bool) {
        use std::ffi::c_void;
        use windows_sys::Win32::System::Memory::{VirtualAlloc, MEM_RESET_UNDO, PAGE_READWRITE};

        windows_reactivate_transition(state, || {
            // SAFETY: `state == PurgeState::Reset` guarantees this mapping was purged via
            // `MEM_RESET` (never `DiscardVirtualMemory`), and the caller owns it exclusively.
            let undo = unsafe {
                VirtualAlloc(
                    ptr.as_ptr().cast::<c_void>(),
                    len,
                    MEM_RESET_UNDO,
                    PAGE_READWRITE,
                )
            };
            if undo.is_null() {
                tracing::debug!(
                    "VirtualAlloc(MEM_RESET_UNDO, {len}) returned null: {}",
                    std::io::Error::last_os_error()
                );
                false
            } else {
                true
            }
        })
    }

    #[cfg(any(not(any(unix, windows)), miri))]
    fn os_alloc(len: usize) -> Option<NonNull<u8>> {
        let layout = std::alloc::Layout::from_size_align(len, std::mem::align_of::<u8>()).ok()?;
        // SAFETY: `layout` has non-zero size (`len > 0` checked by `Mapping::alloc`) and valid
        // alignment.
        NonNull::new(unsafe { std::alloc::alloc_zeroed(layout) })
    }

    #[cfg(any(not(any(unix, windows)), miri))]
    #[must_use]
    fn os_dealloc(ptr: NonNull<u8>, len: usize) -> bool {
        if let Ok(layout) = std::alloc::Layout::from_size_align(len, std::mem::align_of::<u8>()) {
            // SAFETY: `ptr` and `layout` match the original `os_alloc(len)` call and no live
            // references remain.
            unsafe { std::alloc::dealloc(ptr.as_ptr(), layout) };
            true
        } else {
            false
        }
    }

    #[cfg(any(not(any(unix, windows)), miri))]
    fn os_purge(_ptr: NonNull<u8>, _len: usize, _state: PurgeState) -> (PurgeState, PurgeOutcome) {
        (PurgeState::Reclaimed, PurgeOutcome::Reclaimed)
    }

    #[cfg(any(not(any(unix, windows)), miri))]
    fn os_reactivate(_ptr: NonNull<u8>, _len: usize, state: PurgeState) -> (PurgeState, bool) {
        match state {
            PurgeState::Active | PurgeState::Reclaimed => (PurgeState::Active, true),
            #[cfg(test)]
            PurgeState::Reusable => (PurgeState::Reusable, false),
            #[cfg(test)]
            PurgeState::Reset => (PurgeState::Reset, false),
        }
    }
}

/// Shuttle tests for concurrent buffer pool operations.
///
/// These tests exercise `ArenaBuffer`, `BufferPool`, and `SlabClass` under deterministic
/// concurrent schedules.
#[cfg(all(shuttle, test))]
mod shuttle_tests {
    use super::*;
    use crate::io::MemoryIO;
    use crate::sync::*;
    use crate::thread;
    use rustc_hash::FxHashSet as HashSet;

    fn create_test_pool() -> Arc<BufferPool> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();
        pool
    }

    fn create_capped_test_pool(max_mapped_bytes: usize) -> Arc<BufferPool> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool =
            BufferPool::begin_init_capped(&io, BufferPool::TEST_ARENA_SIZE, max_mapped_bytes);
        pool.finalize_with_page_size(4096).unwrap();
        pool
    }

    /// Test concurrent allocations from BufferPool.
    /// Verifies that multiple threads can safely call get_page() simultaneously.
    #[test]
    fn shuttle_concurrent_page_allocation() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                for _ in 0..3 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let buf = pool.get_page();
                        assert_eq!(buf.len(), 4096);
                        buf
                    });
                    handles.push(h);
                }

                let buffers: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
                // Verify all buffers are valid and distinct (no double allocation)
                assert_eq!(buffers.len(), 3);
            },
            1000,
        );
    }

    /// Test concurrent allocation and deallocation.
    /// Buffers are dropped in different threads than they were allocated.
    #[test]
    fn shuttle_concurrent_alloc_and_drop() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let pool2 = Arc::clone(&pool);

                // Thread 1: allocate and send buffer to be dropped elsewhere
                let h1 = thread::spawn(move || {
                    let buf = pool.get_page();
                    buf.len() // return length, buffer dropped here
                });

                // Thread 2: allocate concurrently
                let h2 = thread::spawn(move || {
                    let buf = pool2.get_page();
                    buf.len()
                });

                assert_eq!(h1.join().unwrap(), 4096);
                assert_eq!(h2.join().unwrap(), 4096);
            },
            1000,
        );
    }

    /// Test that ArenaBuffer can be safely sent between threads and written to.
    /// This tests the `unsafe impl Send + Sync for ArenaBuffer`.
    #[test]
    fn shuttle_arena_buffer_send_and_write() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let buf = pool.get_page();

                // Write some data
                buf.as_mut_slice()[0] = 42;

                // Send to another thread for reading
                let h = thread::spawn(move || {
                    assert_eq!(buf.as_slice()[0], 42);
                    buf.as_slice()[0]
                });

                assert_eq!(h.join().unwrap(), 42);
            },
            1000,
        );
    }

    /// Test concurrent WAL frame and page allocations.
    /// Both arena types are exercised simultaneously.
    #[test]
    fn shuttle_concurrent_mixed_allocations() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let pool2 = Arc::clone(&pool);
                let pool3 = Arc::clone(&pool);

                let h1 = thread::spawn(move || {
                    let buf = pool.get_page();
                    assert_eq!(buf.len(), 4096);
                });

                let h2 = thread::spawn(move || {
                    let buf = pool2.get_wal_frame();
                    // WAL frame = page_size + WAL_FRAME_HEADER_SIZE (24)
                    assert_eq!(buf.len(), 4096 + WAL_FRAME_HEADER_SIZE);
                });

                let h3 = thread::spawn(move || {
                    let buf = pool3.allocate(1024);
                    assert_eq!(buf.len(), 1024);
                });

                h1.join().unwrap();
                h2.join().unwrap();
                h3.join().unwrap();
            },
            1000,
        );
    }

    /// Stress test: many threads allocating and dropping buffers rapidly.
    /// This helps find race conditions in the slot bitmap and arena management.
    #[test]
    fn shuttle_stress_concurrent_alloc_drop() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                for i in 0..4 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        // Each thread does multiple alloc/drop cycles
                        for _ in 0..2 {
                            let buf = pool.get_page();
                            // Write thread-specific data
                            buf.as_mut_slice()[0] = i as u8;
                            assert_eq!(buf.as_slice()[0], i as u8);
                            // buf dropped here, returning slot to arena
                        }
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }

    /// Test that buffers allocated by one thread can be safely read by another.
    /// Uses a channel-like pattern with Arc to share buffers.
    #[test]
    fn shuttle_buffer_shared_read() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();

                // Allocate and write in main thread
                let buf = pool.get_page();
                for (i, byte) in buf.as_mut_slice().iter_mut().enumerate().take(100) {
                    *byte = (i % 256) as u8;
                }

                // Wrap in Arc for shared access (Buffer itself doesn't impl Clone)
                let buf = Arc::new(buf);
                let buf2 = Arc::clone(&buf);

                // Reader thread
                let h = thread::spawn(move || {
                    for i in 0..100 {
                        assert_eq!(buf2.as_slice()[i], (i % 256) as u8);
                    }
                });

                // Main thread also reads
                for i in 0..100 {
                    assert_eq!(buf.as_slice()[i], (i % 256) as u8);
                }

                h.join().unwrap();
            },
            1000,
        );
    }

    /// Test pool initialization race (though guarded by init_lock).
    /// Multiple threads trying to finalize should be safe.
    #[test]
    fn shuttle_concurrent_finalize() {
        let test = || {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
            let pool2 = Arc::clone(&pool);
            let pool3 = Arc::clone(&pool);

            let h1 = thread::spawn(move || {
                let _ = pool.finalize_with_page_size(4096).unwrap();
            });

            let h2 = thread::spawn(move || {
                let _ = pool2.finalize_with_page_size(4096).unwrap();
            });

            // Also try to allocate while finalizing
            let h3 = thread::spawn(move || {
                // This may get a temporary buffer if arena isn't ready
                let buf = pool3.allocate(4096);
                assert_eq!(buf.len(), 4096);
            });

            h1.join().unwrap();
            h2.join().unwrap();
            h3.join().unwrap();
        };
        shuttle::check_random(test, 1000);
    }

    /// Test concurrent writes to the same ArenaBuffer at the SAME offsets.
    /// This exercises the `unsafe impl Sync for ArenaBuffer` which is documented as potentially unsound.
    /// Each thread writes a distinct pattern to all 4096 bytes, and we verify no torn writes occurred
    /// (all bytes must have the same pattern value, not a mix from different threads).
    #[test]
    fn shuttle_concurrent_write_same_buffer_same_offset() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let buf = pool.get_page();

                // Three distinct byte patterns that threads will race to write
                const PATTERN_A: u8 = 0xAA;
                const PATTERN_B: u8 = 0xBB;
                const PATTERN_C: u8 = 0xCC;

                // Use scoped threads so buf can be borrowed by multiple threads
                thread::scope(|scope| {
                    // Thread A writes PATTERN_A to all 4096 bytes
                    scope.spawn(|| {
                        buf.as_mut_slice().fill(PATTERN_A);
                    });

                    // Thread B writes PATTERN_B to all 4096 bytes
                    scope.spawn(|| {
                        buf.as_mut_slice().fill(PATTERN_B);
                    });

                    // Thread C writes PATTERN_C to all 4096 bytes
                    scope.spawn(|| {
                        buf.as_mut_slice().fill(PATTERN_C);
                    });
                });

                // After all writes complete, verify no torn writes across the entire buffer
                // All 4096 bytes should have the same pattern (whichever thread won)
                let slice = buf.as_slice();
                let first_byte = slice[0];

                // First byte must be one of our patterns
                assert!(
                    first_byte == PATTERN_A || first_byte == PATTERN_B || first_byte == PATTERN_C,
                    "Invalid pattern in buffer: 0x{:02X}",
                    first_byte
                );

                // All bytes must match the first byte (no partial/torn writes)
                for (i, &byte) in slice.iter().enumerate() {
                    assert!(
                        byte == first_byte,
                        "Torn write at offset {}: got 0x{:02X}, expected 0xAA, 0xBB, or 0xCC",
                        i,
                        byte
                    );
                }
            },
            1000,
        );
    }

    /// Test concurrent writes to different offsets of the same buffer (non-overlapping).
    /// This tests that writes to different parts of the buffer don't interfere.
    #[test]
    fn shuttle_concurrent_write_different_offsets() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let buf = pool.get_page();

                let ptr = buf.as_ptr() as usize;
                let len = buf.len();
                let _buf = buf;

                let h1 = thread::spawn(move || {
                    let slice = unsafe { std::slice::from_raw_parts_mut(ptr as *mut u8, len) };
                    for i in 0..100 {
                        slice[i] = 0xAA;
                    }
                });

                let h2 = thread::spawn(move || {
                    let slice = unsafe { std::slice::from_raw_parts_mut(ptr as *mut u8, len) };
                    for i in 100..200 {
                        slice[i] = 0xBB;
                    }
                });

                let h3 = thread::spawn(move || {
                    let slice = unsafe { std::slice::from_raw_parts_mut(ptr as *mut u8, len) };
                    for i in 200..300 {
                        slice[i] = 0xCC;
                    }
                });

                h1.join().unwrap();
                h2.join().unwrap();
                h3.join().unwrap();

                // Verify each section has the correct pattern
                let final_slice = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
                for i in 0..100 {
                    assert_eq!(
                        final_slice[i], 0xAA,
                        "Section 1 corrupted at offset {}: expected 0xAA, got 0x{:02X}",
                        i, final_slice[i]
                    );
                }
                for i in 100..200 {
                    assert_eq!(
                        final_slice[i], 0xBB,
                        "Section 2 corrupted at offset {}: expected 0xBB, got 0x{:02X}",
                        i, final_slice[i]
                    );
                }
                for i in 200..300 {
                    assert_eq!(
                        final_slice[i], 0xCC,
                        "Section 3 corrupted at offset {}: expected 0xCC, got 0x{:02X}",
                        i, final_slice[i]
                    );
                }
            },
            1000,
        );
    }

    /// Test allocation racing with deallocation (slot recycling).
    /// Verifies that when a buffer is dropped and its slot is freed,
    /// concurrent allocations correctly handle the recycled slot.
    #[test]
    fn shuttle_alloc_during_drop_slot_recycling() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();

                // Pre-allocate some buffers and write identifying data
                let mut initial_bufs: Vec<_> = (0..5).map(|_| pool.get_page()).collect();
                let initial_ptrs: Vec<usize> =
                    initial_bufs.iter().map(|b| b.as_ptr() as usize).collect();

                // Write unique patterns to initial buffers
                for (i, buf) in initial_bufs.iter_mut().enumerate() {
                    buf.as_mut_slice()[0] = 0xDE;
                    buf.as_mut_slice()[1] = i as u8;
                }

                let pool2 = Arc::clone(&pool);
                let pool3 = Arc::clone(&pool);

                // Thread 1: drops buffers, freeing slots
                let h1 = thread::spawn(move || {
                    drop(initial_bufs);
                });

                // Thread 2: allocates while slots are being freed
                let h2 = thread::spawn(move || {
                    let mut bufs = Vec::new();
                    for i in 0..3 {
                        let buf = pool2.get_page();
                        assert_eq!(buf.len(), 4096, "Buffer {} has wrong length", i);
                        // Write identifying pattern
                        buf.as_mut_slice()[0] = 0xAA;
                        buf.as_mut_slice()[1] = i as u8;
                        bufs.push(buf);
                    }
                    bufs
                });

                // Thread 3: also allocates concurrently
                let h3 = thread::spawn(move || {
                    let mut bufs = Vec::new();
                    for i in 0..3 {
                        let buf = pool3.get_page();
                        assert_eq!(buf.len(), 4096, "Buffer {} has wrong length", i);
                        // Write different identifying pattern
                        buf.as_mut_slice()[0] = 0xBB;
                        buf.as_mut_slice()[1] = i as u8;
                        bufs.push(buf);
                    }
                    bufs
                });

                h1.join().unwrap();
                let bufs2 = h2.join().unwrap();
                let bufs3 = h3.join().unwrap();

                // Verify buffers within each thread don't overlap
                let ptrs2: HashSet<_> = bufs2.iter().map(|b| b.as_ptr() as usize).collect();
                assert_eq!(
                    ptrs2.len(),
                    bufs2.len(),
                    "Thread 2 got duplicate buffer pointers"
                );

                let ptrs3: HashSet<_> = bufs3.iter().map(|b| b.as_ptr() as usize).collect();
                assert_eq!(
                    ptrs3.len(),
                    bufs3.len(),
                    "Thread 3 got duplicate buffer pointers"
                );

                // Verify no overlap between buffers from different threads
                for ptr in &ptrs2 {
                    assert!(
                        !ptrs3.contains(ptr),
                        "Slot double-allocation: same memory 0x{:X} returned to both threads",
                        ptr
                    );
                }

                // Verify each buffer has correct identifying data (not corrupted)
                for (i, buf) in bufs2.iter().enumerate() {
                    assert_eq!(
                        buf.as_slice()[0],
                        0xAA,
                        "Thread 2 buffer {} header corrupted",
                        i
                    );
                    assert_eq!(
                        buf.as_slice()[1],
                        i as u8,
                        "Thread 2 buffer {} index corrupted",
                        i
                    );
                }
                for (i, buf) in bufs3.iter().enumerate() {
                    assert_eq!(
                        buf.as_slice()[0],
                        0xBB,
                        "Thread 3 buffer {} header corrupted",
                        i
                    );
                    assert_eq!(
                        buf.as_slice()[1],
                        i as u8,
                        "Thread 3 buffer {} index corrupted",
                        i
                    );
                }

                // Verify we can still allocate after all this
                let final_buf = pool.get_page();
                assert_eq!(final_buf.len(), 4096, "Final allocation failed");

                // Keep initial_ptrs to suppress unused warning
                let _ = initial_ptrs;
            },
            1000,
        );
    }

    /// Test arena exhaustion and recovery.
    /// Allocates until the arena is full (falls back to temporary buffers),
    /// then frees and verifies slots are correctly recycled.
    #[test]
    fn shuttle_arena_exhaustion_and_recovery() {
        shuttle::check_random(
            || {
                let pool = create_capped_test_pool(BufferPool::TEST_ARENA_SIZE);

                // Allocate many buffers to exhaust the arena
                // TEST_ARENA_SIZE = 1MB, page_size = 4KB, so ~256 slots max
                let mut buffers: Vec<Buffer> = Vec::new();
                let mut pooled_count = 0;
                let mut temp_count = 0;

                for i in 0..300 {
                    let buf = pool.get_page();
                    assert_eq!(buf.len(), 4096, "Buffer {} has wrong length", i);

                    // Write identifying data
                    buf.as_mut_slice()[0] = (i & 0xFF) as u8;
                    buf.as_mut_slice()[1] = ((i >> 8) & 0xFF) as u8;

                    if buf.is_pooled() {
                        pooled_count += 1;
                    } else {
                        temp_count += 1;
                    }
                    buffers.push(buf);
                }

                assert!(temp_count > 0);
                // We should have some pooled and some temporary buffers
                assert!(pooled_count > 0, "Expected some pooled buffers, got none");
                // With 1MB arena and 4KB pages, we have ~256 slots
                // So with 300 allocations, we should have some temporary
                assert!(
                    pooled_count <= 256,
                    "Got {} pooled buffers, but arena should only have ~256 slots",
                    pooled_count
                );
                assert!(pooled_count + temp_count >= 256);

                // Verify all buffers have correct identifying data
                for (i, buf) in buffers.iter().enumerate() {
                    assert_eq!(
                        buf.as_slice()[0],
                        (i & 0xFF) as u8,
                        "Buffer {} low byte corrupted",
                        i
                    );
                    assert_eq!(
                        buf.as_slice()[1],
                        ((i >> 8) & 0xFF) as u8,
                        "Buffer {} high byte corrupted",
                        i
                    );
                }

                // Drop half the buffers to free slots
                let dropped_count = buffers.len() - 150;
                buffers.truncate(150);

                // Allocate again - should get recycled slots
                let pool2 = Arc::clone(&pool);
                let h = thread::spawn(move || {
                    let mut new_bufs = Vec::new();
                    for i in 0..50 {
                        let buf = pool2.get_page();
                        assert_eq!(buf.len(), 4096, "New buffer {} has wrong length", i);
                        // Write new pattern
                        buf.as_mut_slice()[0] = 0xFF;
                        buf.as_mut_slice()[1] = i as u8;
                        new_bufs.push(buf);
                    }
                    new_bufs
                });

                let new_bufs = h.join().unwrap();

                // Verify new buffers
                for (i, buf) in new_bufs.iter().enumerate() {
                    assert_eq!(buf.len(), 4096, "New buffer {} length check failed", i);
                    assert_eq!(buf.as_slice()[0], 0xFF, "New buffer {} header corrupted", i);
                    assert_eq!(
                        buf.as_slice()[1],
                        i as u8,
                        "New buffer {} index corrupted",
                        i
                    );
                }

                // Verify remaining original buffers still have correct data
                for (i, buf) in buffers.iter().enumerate() {
                    assert_eq!(
                        buf.as_slice()[0],
                        (i & 0xFF) as u8,
                        "Original buffer {} corrupted after recycling",
                        i
                    );
                }

                let _ = (temp_count, dropped_count); // suppress warnings
            },
            1000,
        );
    }

    /// Test that allocated buffers never overlap (slot double-allocation detection).
    /// Multiple threads allocate concurrently and we verify all pointers are unique.
    #[test]
    fn shuttle_slot_overlap_verification() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                for thread_id in 0..4u8 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let mut bufs = Vec::new();
                        for buf_id in 0..10u8 {
                            let buf = pool.get_page();
                            assert_eq!(buf.len(), 4096, "Buffer has wrong length");

                            // Write thread and buffer identifying data
                            buf.as_mut_slice()[0] = thread_id;
                            buf.as_mut_slice()[1] = buf_id;
                            // Write a checksum pattern
                            buf.as_mut_slice()[2] = thread_id ^ buf_id;

                            bufs.push(buf);
                        }
                        bufs
                    });
                    handles.push(h);
                }

                let all_bufs: Vec<Vec<Buffer>> =
                    handles.into_iter().map(|h| h.join().unwrap()).collect();

                // Verify each thread got the expected number of buffers
                for (thread_id, thread_bufs) in all_bufs.iter().enumerate() {
                    assert_eq!(
                        thread_bufs.len(),
                        10,
                        "Thread {} got {} buffers instead of 10",
                        thread_id,
                        thread_bufs.len()
                    );
                }

                // Collect all pointers and verify uniqueness
                let mut all_ptrs: Vec<usize> = Vec::new();
                for thread_bufs in &all_bufs {
                    for buf in thread_bufs {
                        all_ptrs.push(buf.as_ptr() as usize);
                    }
                }

                let unique_ptrs: HashSet<_> = all_ptrs.iter().copied().collect();
                assert_eq!(
                    all_ptrs.len(),
                    unique_ptrs.len(),
                    "Slot double-allocation detected: {} total buffers but only {} unique pointers",
                    all_ptrs.len(),
                    unique_ptrs.len()
                );

                // Verify each buffer still has correct identifying data (no cross-thread corruption)
                for (thread_id, thread_bufs) in all_bufs.iter().enumerate() {
                    for (buf_id, buf) in thread_bufs.iter().enumerate() {
                        assert_eq!(
                            buf.as_slice()[0],
                            thread_id as u8,
                            "Buffer [{},{}] thread_id corrupted: expected {}, got {}",
                            thread_id,
                            buf_id,
                            thread_id,
                            buf.as_slice()[0]
                        );
                        assert_eq!(
                            buf.as_slice()[1],
                            buf_id as u8,
                            "Buffer [{},{}] buf_id corrupted: expected {}, got {}",
                            thread_id,
                            buf_id,
                            buf_id,
                            buf.as_slice()[1]
                        );
                        let expected_checksum = (thread_id as u8) ^ (buf_id as u8);
                        assert_eq!(
                            buf.as_slice()[2],
                            expected_checksum,
                            "Buffer [{},{}] checksum corrupted: expected {}, got {}",
                            thread_id,
                            buf_id,
                            expected_checksum,
                            buf.as_slice()[2]
                        );
                    }
                }

                // Verify buffers don't overlap by checking memory ranges
                let page_size = 4096usize;
                for (i, ptr_i) in all_ptrs.iter().enumerate() {
                    for (j, ptr_j) in all_ptrs.iter().enumerate() {
                        if i != j {
                            let range_i = *ptr_i..(*ptr_i + page_size);
                            // Check if ptr_j falls within range_i
                            assert!(
                                !range_i.contains(ptr_j),
                                "Buffer {} (0x{:X}) overlaps with buffer {} (0x{:X})",
                                i,
                                ptr_i,
                                j,
                                ptr_j
                            );
                        }
                    }
                }
            },
            1000,
        );
    }

    /// Test buffer content integrity under concurrent operations.
    /// Each thread writes a unique pattern and verifies it's not corrupted
    /// by other threads' operations.
    #[test]
    fn shuttle_buffer_content_integrity() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                for thread_id in 0u8..4 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let buf = pool.get_page();
                        // Write thread-specific pattern
                        let pattern = thread_id.wrapping_mul(37);
                        for byte in buf.as_mut_slice().iter_mut() {
                            *byte = pattern;
                        }
                        // Yield to allow other threads to run
                        thread::yield_now();
                        // Verify pattern is intact
                        for (i, byte) in buf.as_slice().iter().enumerate() {
                            assert_eq!(
                                *byte, pattern,
                                "Buffer corruption at offset {}: expected {}, got {}",
                                i, pattern, *byte
                            );
                        }
                        buf
                    });
                    handles.push(h);
                }

                // All threads should complete without corruption
                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }

    /// Test concurrent slot recycling via `ArenaBuffer::drop` while another thread drops a
    /// cloned `Arc<BufferPool>` handle and a third thread allocates from the still-live pool.
    #[test]
    fn shuttle_weak_reference_upgrade_during_drop() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();

                // Allocate multiple buffers and write identifying data
                let buf1 = pool.get_page();
                let buf2 = pool.get_page();
                let buf3 = pool.get_page();

                buf1.as_mut_slice()[0] = 0x11;
                buf2.as_mut_slice()[0] = 0x22;
                buf3.as_mut_slice()[0] = 0x33;

                let buf1_ptr = buf1.as_ptr() as usize;
                let buf2_ptr = buf2.as_ptr() as usize;

                // Clone pool references
                let pool2 = Arc::clone(&pool);
                let pool3 = Arc::clone(&pool);

                // Thread 1: drop buffer1, freeing its slot
                let h1 = thread::spawn(move || {
                    // Buffer drop releases the slot and may upgrade `Weak<SlabClass>`.
                    drop(buf1);
                });

                // Thread 2: drop pool reference and buffer2
                let h2 = thread::spawn(move || {
                    drop(buf2);
                    drop(pool2);
                });

                // Thread 3: allocate while others are dropping
                let h3 = thread::spawn(move || {
                    let new_buf = pool3.get_page();
                    assert_eq!(new_buf.len(), 4096, "New buffer has wrong length");
                    new_buf.as_mut_slice()[0] = 0x44;
                    new_buf
                });

                h1.join().unwrap();
                h2.join().unwrap();
                let new_buf = h3.join().unwrap();

                // Verify buf3 is still intact
                assert_eq!(buf3.as_slice()[0], 0x33, "buf3 was corrupted");

                // Verify new_buf has correct data
                assert_eq!(new_buf.as_slice()[0], 0x44, "new_buf was corrupted");

                // Original pool reference keeps arena alive
                // Allocate more to verify arena is still functional
                let final_buf = pool.get_page();
                assert_eq!(final_buf.len(), 4096, "Final allocation failed");
                final_buf.as_mut_slice()[0] = 0x55;
                assert_eq!(final_buf.as_slice()[0], 0x55, "Final buffer write failed");

                // The recycled slot might be one of the dropped buffers
                let final_ptr = final_buf.as_ptr() as usize;
                // This is valid - we might get a recycled slot
                let _ = (buf1_ptr, buf2_ptr, final_ptr);
            },
            1000,
        );
    }

    /// Test bitmap consistency: after many concurrent operations,
    /// verify that allocated_slots matches actual allocations.
    #[test]
    fn shuttle_bitmap_consistency() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                // Many threads doing alloc/free cycles
                for thread_id in 0..4u8 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let mut bufs = Vec::new();
                        // Allocate 5 buffers
                        for i in 0..5u8 {
                            let buf = pool.get_page();
                            assert_eq!(
                                buf.len(),
                                4096,
                                "Thread {} buf {} wrong length",
                                thread_id,
                                i
                            );
                            // Mark with identifying data
                            buf.as_mut_slice()[0] = thread_id;
                            buf.as_mut_slice()[1] = i;
                            buf.as_mut_slice()[2] = 0xAA; // Initial marker
                            bufs.push(buf);
                        }

                        // Verify all 5 before truncation
                        for (i, buf) in bufs.iter().enumerate() {
                            assert_eq!(
                                buf.as_slice()[0],
                                thread_id,
                                "Pre-truncate thread_id mismatch"
                            );
                            assert_eq!(buf.as_slice()[1], i as u8, "Pre-truncate index mismatch");
                        }

                        // Free 3 buffers (keep first 2)
                        bufs.truncate(2);

                        // Allocate 3 more
                        for i in 0..3u8 {
                            let buf = pool.get_page();
                            assert_eq!(
                                buf.len(),
                                4096,
                                "Thread {} new buf {} wrong length",
                                thread_id,
                                i
                            );
                            buf.as_mut_slice()[0] = thread_id;
                            buf.as_mut_slice()[1] = 10 + i; // Different index range
                            buf.as_mut_slice()[2] = 0xBB; // New marker
                            bufs.push(buf);
                        }

                        // Should have 5 buffers now (2 original + 3 new)
                        assert_eq!(bufs.len(), 5, "Thread {} should have 5 buffers", thread_id);
                        bufs
                    });
                    handles.push(h);
                }

                let all_bufs: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();

                // Verify each thread returned 5 buffers
                for (thread_id, thread_bufs) in all_bufs.iter().enumerate() {
                    assert_eq!(
                        thread_bufs.len(),
                        5,
                        "Thread {} returned {} buffers instead of 5",
                        thread_id,
                        thread_bufs.len()
                    );
                }

                // Count pooled vs temporary buffers
                let mut pooled_count = 0;
                let mut temp_count = 0;
                for thread_bufs in &all_bufs {
                    for buf in thread_bufs {
                        if buf.fixed_id().is_some() {
                            pooled_count += 1;
                        } else {
                            temp_count += 1;
                        }
                    }
                }

                // Total should be 20 (4 threads * 5 buffers)
                assert_eq!(
                    pooled_count + temp_count,
                    20,
                    "Total buffer count mismatch: {} pooled + {} temp != 20",
                    pooled_count,
                    temp_count
                );

                // Verify all buffers have valid identifying data
                for (thread_id, thread_bufs) in all_bufs.iter().enumerate() {
                    for (i, buf) in thread_bufs.iter().enumerate() {
                        assert_eq!(
                            buf.as_slice()[0],
                            thread_id as u8,
                            "Buffer [{},{}] thread_id corrupted",
                            thread_id,
                            i
                        );
                        let marker = buf.as_slice()[2];
                        assert!(
                            marker == 0xAA || marker == 0xBB,
                            "Buffer [{},{}] has invalid marker 0x{:02X}",
                            thread_id,
                            i,
                            marker
                        );
                    }
                }

                // Collect all pointers to verify no duplicates
                let all_ptrs: HashSet<_> = all_bufs
                    .iter()
                    .flat_map(|bufs| bufs.iter().map(|b| b.as_ptr() as usize))
                    .collect();
                assert_eq!(
                    all_ptrs.len(),
                    20,
                    "Found duplicate pointers: {} unique out of 20",
                    all_ptrs.len()
                );

                // Try allocating more to verify arena is consistent
                let mut final_bufs = Vec::new();
                for i in 0..10 {
                    let buf = pool.get_page();
                    assert_eq!(buf.len(), 4096, "Final buf {} wrong length", i);
                    buf.as_mut_slice()[0] = 0xFF;
                    buf.as_mut_slice()[1] = i as u8;
                    final_bufs.push(buf);
                }

                // Verify final buffers don't overlap with existing ones
                for buf in &final_bufs {
                    let ptr = buf.as_ptr() as usize;
                    assert!(
                        !all_ptrs.contains(&ptr),
                        "Final buffer overlaps with existing at 0x{:X}",
                        ptr
                    );
                }

                // Keep buffers alive until end
                drop(all_bufs);
                drop(final_bufs);
            },
            1000,
        );
    }

    /// Test concurrent page, WAL-frame, and generic allocations across both size classes.
    #[test]
    fn shuttle_concurrent_page_and_wal_allocations() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                // Threads calling get_page concurrently
                for page_thread_id in 0..2u8 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let mut bufs = Vec::new();
                        for i in 0..5u8 {
                            let buf = pool.get_page();
                            assert_eq!(buf.len(), 4096, "Page buffer has wrong length");
                            // Mark as page buffer with identifying data
                            buf.as_mut_slice()[0] = 0xAA; // Page marker
                            buf.as_mut_slice()[1] = page_thread_id;
                            buf.as_mut_slice()[2] = i;
                            bufs.push(buf);
                        }
                        bufs
                    });
                    handles.push(h);
                }

                // Threads calling get_wal_frame concurrently
                for wal_thread_id in 0..2u8 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let mut bufs = Vec::new();
                        for i in 0..5u8 {
                            let buf = pool.get_wal_frame();
                            assert_eq!(
                                buf.len(),
                                4096 + WAL_FRAME_HEADER_SIZE,
                                "WAL frame buffer has wrong length"
                            );
                            // Mark as WAL buffer with identifying data
                            buf.as_mut_slice()[0] = 0xBB; // WAL marker
                            buf.as_mut_slice()[1] = wal_thread_id;
                            buf.as_mut_slice()[2] = i;
                            bufs.push(buf);
                        }
                        bufs
                    });
                    handles.push(h);
                }

                // Thread calling allocate with various sizes
                {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let mut bufs = Vec::new();
                        for i in 0..5u8 {
                            let buf = pool.allocate(2048);
                            assert_eq!(buf.len(), 2048, "Allocated buffer has wrong length");
                            // Mark as generic allocation
                            buf.as_mut_slice()[0] = 0xCC; // Allocate marker
                            buf.as_mut_slice()[1] = i;
                            bufs.push(buf);
                        }
                        bufs
                    });
                    handles.push(h);
                }

                let results: Vec<Vec<Buffer>> =
                    handles.into_iter().map(|h| h.join().unwrap()).collect();

                // Verify we got expected number of buffers from each type
                // 2 page threads * 5 + 2 wal threads * 5 + 1 allocate thread * 5 = 25 total
                let total_bufs: usize = results.iter().map(|v| v.len()).sum();
                assert_eq!(
                    total_bufs, 25,
                    "Expected 25 total buffers, got {}",
                    total_bufs
                );

                // Verify each buffer has correct marker and data
                for (thread_idx, thread_bufs) in results.iter().enumerate() {
                    for (buf_idx, buf) in thread_bufs.iter().enumerate() {
                        let marker = buf.as_slice()[0];
                        assert!(
                            marker == 0xAA || marker == 0xBB || marker == 0xCC,
                            "Buffer [{},{}] has invalid marker 0x{:02X}",
                            thread_idx,
                            buf_idx,
                            marker
                        );

                        // Verify length matches marker type
                        match marker {
                            0xAA => assert_eq!(buf.len(), 4096, "Page buffer wrong length"),
                            0xBB => assert_eq!(
                                buf.len(),
                                4096 + WAL_FRAME_HEADER_SIZE,
                                "WAL buffer wrong length"
                            ),
                            0xCC => assert_eq!(buf.len(), 2048, "Allocate buffer wrong length"),
                            _ => unreachable!(),
                        }
                    }
                }

                // Collect all pointers and verify no duplicates
                let all_ptrs: HashSet<_> = results
                    .iter()
                    .flat_map(|bufs| bufs.iter().map(|b| b.as_ptr() as usize))
                    .collect();
                assert_eq!(
                    all_ptrs.len(),
                    total_bufs,
                    "Found duplicate pointers: {} unique out of {}",
                    all_ptrs.len(),
                    total_bufs
                );
            },
            1000,
        );
    }

    /// Stress test with higher iteration count and more threads.
    /// This provides better coverage for subtle race conditions.
    #[test]
    fn shuttle_high_contention_stress() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                let mut handles = vec![];

                for thread_id in 0..6u8 {
                    let pool = Arc::clone(&pool);
                    let h = thread::spawn(move || {
                        let mut bufs = Vec::new();
                        let mut dropped_count = 0u8;

                        for iter in 0..4u8 {
                            // Alternate between page and WAL frame allocations
                            let is_page = (thread_id + iter) % 2 == 0;
                            let buf = if is_page {
                                pool.get_page()
                            } else {
                                pool.get_wal_frame()
                            };

                            // Verify length matches allocation type
                            let expected_len = if is_page {
                                4096
                            } else {
                                4096 + WAL_FRAME_HEADER_SIZE
                            };
                            assert_eq!(
                                buf.len(),
                                expected_len,
                                "Thread {} iter {} got wrong buffer length",
                                thread_id,
                                iter
                            );

                            // Write identifying data with checksum
                            buf.as_mut_slice()[0] = thread_id;
                            buf.as_mut_slice()[1] = iter;
                            buf.as_mut_slice()[2] = if is_page { 0xAA } else { 0xBB };
                            buf.as_mut_slice()[3] = thread_id ^ iter; // Checksum

                            bufs.push(buf);

                            // Occasionally drop a buffer to test recycling
                            if bufs.len() > 2 && iter % 2 == 1 {
                                let dropped = bufs.pop().unwrap();
                                // Verify the dropped buffer still had valid data
                                assert_eq!(
                                    dropped.as_slice()[0],
                                    thread_id,
                                    "Dropped buffer thread_id corrupted"
                                );
                                dropped_count += 1;
                            }
                        }

                        // Verify all remaining buffers before returning
                        for (i, buf) in bufs.iter().enumerate() {
                            assert_eq!(
                                buf.as_slice()[0],
                                thread_id,
                                "Pre-return buffer {} thread_id corrupted",
                                i
                            );
                            let checksum = buf.as_slice()[0] ^ buf.as_slice()[1];
                            assert_eq!(
                                buf.as_slice()[3],
                                checksum,
                                "Pre-return buffer {} checksum invalid",
                                i
                            );
                        }

                        (bufs, dropped_count)
                    });
                    handles.push(h);
                }

                let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();

                // Verify results from all threads
                let mut total_remaining = 0;
                let mut total_dropped = 0u8;

                for (thread_id, (thread_bufs, dropped)) in results.iter().enumerate() {
                    total_remaining += thread_bufs.len();
                    total_dropped = total_dropped.saturating_add(*dropped);

                    // Verify each buffer has correct identifying data
                    for (buf_idx, buf) in thread_bufs.iter().enumerate() {
                        assert_eq!(
                            buf.as_slice()[0],
                            thread_id as u8,
                            "Thread {} buffer {} thread_id corrupted: expected {}, got {}",
                            thread_id,
                            buf_idx,
                            thread_id,
                            buf.as_slice()[0]
                        );

                        let marker = buf.as_slice()[2];
                        assert!(
                            marker == 0xAA || marker == 0xBB,
                            "Thread {} buffer {} has invalid marker 0x{:02X}",
                            thread_id,
                            buf_idx,
                            marker
                        );

                        // Verify checksum
                        let expected_checksum = buf.as_slice()[0] ^ buf.as_slice()[1];
                        assert_eq!(
                            buf.as_slice()[3],
                            expected_checksum,
                            "Thread {} buffer {} checksum mismatch",
                            thread_id,
                            buf_idx
                        );

                        // Verify length matches marker
                        let expected_len = if marker == 0xAA {
                            4096
                        } else {
                            4096 + WAL_FRAME_HEADER_SIZE
                        };
                        assert_eq!(
                            buf.len(),
                            expected_len,
                            "Thread {} buffer {} length mismatch for marker",
                            thread_id,
                            buf_idx
                        );
                    }
                }

                // Sanity check: we should have some buffers remaining
                assert!(
                    total_remaining > 0,
                    "No buffers remaining after stress test"
                );

                // Collect all pointers and verify no duplicates among remaining buffers
                let all_ptrs: HashSet<_> = results
                    .iter()
                    .flat_map(|(bufs, _)| bufs.iter().map(|b| b.as_ptr() as usize))
                    .collect();
                assert_eq!(
                    all_ptrs.len(),
                    total_remaining,
                    "Found duplicate pointers: {} unique out of {} remaining",
                    all_ptrs.len(),
                    total_remaining
                );

                // Final allocation to verify pool is still healthy
                let final_buf = pool.get_page();
                assert_eq!(final_buf.len(), 4096, "Final allocation failed");
                final_buf.as_mut_slice()[0] = 0xFF;
                assert_eq!(final_buf.as_slice()[0], 0xFF, "Final buffer write failed");

                let _ = total_dropped; // suppress warning
            },
            1000,
        );
    }

    /// G1: Concurrent dynamic slab growth, `1 -> 0` drain, standby purge, standby reactivation,
    /// and excess slab retirement under Shuttle's deterministic scheduler.
    #[test]
    fn shuttle_dynamic_slab_retire_purge_and_reactivate() {
        shuttle::check_random(
            || {
                let pool = create_test_pool();
                // Pre-fill 70 pages (2 slabs: 64 + 6) so dropping triggers both standby purge
                // and excess slab unmap while concurrent threads allocate and reactivate.
                let mut seed: Vec<Buffer> = (0..70)
                    .map(|i| {
                        let buf = pool.get_page();
                        assert!(buf.is_pooled() && !buf.is_heap());
                        buf.as_mut_slice()[0] = 0xEE;
                        buf.as_mut_slice()[1] = i as u8;
                        buf
                    })
                    .collect();
                let seed_tail = seed.split_off(60);

                let pool1 = Arc::clone(&pool);
                let pool2 = Arc::clone(&pool);
                let pool3 = Arc::clone(&pool);

                let h1 = thread::spawn(move || {
                    drop(seed_tail);
                    let mut bufs = Vec::new();
                    for i in 0..8u8 {
                        let buf = pool1.get_page();
                        assert!(buf.is_pooled());
                        buf.as_mut_slice()[0] = 0x11;
                        buf.as_mut_slice()[1] = i;
                        bufs.push(buf);
                    }
                    bufs
                });

                let h2 = thread::spawn(move || {
                    drop(seed);
                    let mut bufs = Vec::new();
                    for i in 0..8u8 {
                        let buf = pool2.get_page();
                        assert!(buf.is_pooled());
                        buf.as_mut_slice()[0] = 0x22;
                        buf.as_mut_slice()[1] = i;
                        bufs.push(buf);
                    }
                    bufs
                });

                let h3 = thread::spawn(move || {
                    let mut bufs = Vec::new();
                    for i in 0..4u8 {
                        let buf = pool3.get_wal_frame();
                        assert!(buf.is_pooled());
                        buf.as_mut_slice()[0] = 0x33;
                        buf.as_mut_slice()[1] = i;
                        bufs.push(buf);
                    }
                    bufs
                });

                let b1 = h1.join().unwrap();
                let b2 = h2.join().unwrap();
                let b3 = h3.join().unwrap();

                for (i, buf) in b1.iter().enumerate() {
                    assert_eq!(buf.as_slice()[0], 0x11);
                    assert_eq!(buf.as_slice()[1], i as u8);
                }
                for (i, buf) in b2.iter().enumerate() {
                    assert_eq!(buf.as_slice()[0], 0x22);
                    assert_eq!(buf.as_slice()[1], i as u8);
                }
                for (i, buf) in b3.iter().enumerate() {
                    assert_eq!(buf.as_slice()[0], 0x33);
                    assert_eq!(buf.as_slice()[1], i as u8);
                }

                drop(b1);
                drop(b2);
                drop(b3);

                let (page_active, page_standby) = pool.page_slab_counts();
                let (wal_active, wal_standby) = pool.wal_frame_slab_counts();
                assert_eq!(page_active, 0);
                assert!(page_standby <= 1);
                assert_eq!(wal_active, 0);
                assert!(wal_standby <= 1);
            },
            300,
        );
    }
}

#[cfg(all(test, not(shuttle)))]
mod slab_pool_tests {
    use super::*;
    use crate::io::{Clock, File, MemoryIO, OpenFlags};
    use crate::{MonotonicInstant, WallClockInstant};
    use rustc_hash::FxHashSet as HashSet;
    use std::ptr::NonNull;
    use std::sync::atomic::AtomicU32;
    use std::sync::mpsc;

    fn fill_sentinel(buf: &mut [u8], tag: u32) {
        let tag_lo = (tag & 0xFF) as u8;
        let tag_hi = ((tag >> 8) & 0xFF) as u8;
        for (i, byte) in buf.iter_mut().enumerate() {
            *byte = tag_lo
                .wrapping_add(tag_hi.wrapping_mul(31))
                .wrapping_add(i as u8);
        }
    }

    fn verify_sentinel(buf: &[u8], tag: u32) {
        let tag_lo = (tag & 0xFF) as u8;
        let tag_hi = ((tag >> 8) & 0xFF) as u8;
        for (i, &byte) in buf.iter().enumerate() {
            let expected = tag_lo
                .wrapping_add(tag_hi.wrapping_mul(31))
                .wrapping_add(i as u8);
            assert_eq!(
                byte, expected,
                "buffer corrupted for tag {tag} at offset {i}: got {byte:#04x}, expected {expected:#04x}"
            );
        }
    }

    struct MockFixedBufferIO {
        inner: MemoryIO,
        next_slot: AtomicU32,
        max_slots: u32,
        registered_lens: parking_lot::Mutex<Vec<usize>>,
    }

    impl MockFixedBufferIO {
        fn new(max_slots: u32) -> Self {
            Self {
                inner: MemoryIO::new(),
                next_slot: AtomicU32::new(0),
                max_slots,
                registered_lens: parking_lot::Mutex::new(Vec::new()),
            }
        }
    }

    impl Clock for MockFixedBufferIO {
        fn current_time_monotonic(&self) -> MonotonicInstant {
            self.inner.current_time_monotonic()
        }

        fn current_time_wall_clock(&self) -> WallClockInstant {
            self.inner.current_time_wall_clock()
        }
    }

    impl IO for MockFixedBufferIO {
        fn open_file(
            &self,
            path: &str,
            flags: OpenFlags,
            direct: bool,
        ) -> crate::Result<Arc<dyn File>> {
            self.inner.open_file(path, flags, direct)
        }

        fn remove_file(&self, path: &str) -> crate::Result<()> {
            self.inner.remove_file(path)
        }

        fn register_fixed_buffer(&self, ptr: NonNull<u8>, len: usize) -> crate::Result<u32> {
            let host_page = os_page_size().expect("supported test host must report OS page size");
            assert!(
                len.is_multiple_of(FIXED_BUFFER_MIN_ALIGN),
                "fixed buffer len {len} must be 512-byte aligned"
            );
            assert!(
                len.is_multiple_of(host_page),
                "fixed buffer len {len} must be OS-page aligned"
            );
            #[cfg(any(unix, windows))]
            assert_eq!(
                (ptr.as_ptr() as usize) % host_page,
                0,
                "fixed buffer ptr must be OS-page aligned"
            );
            let slot = self.next_slot.fetch_add(1, Ordering::AcqRel);
            if slot < self.max_slots {
                self.registered_lens.lock().push(len);
                Ok(slot)
            } else {
                Err(LimboError::InternalError(
                    "mock fixed buffer slots exhausted".into(),
                ))
            }
        }
    }

    /// G1: Unregistered backends map zero upfront arenas; a 2,000-page + 2,000-WAL-frame burst
    /// stays 100% pooled (zero heap fallback) and reclaims down to <= 1 standby slab per class
    /// (<= 600 KiB total mapped) immediately upon drop.
    #[test]
    fn g1_burst_two_thousand_pages_and_wal_frames_reclaims_to_one_standby_per_class() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        assert_eq!(
            pool.mapped_bytes(),
            0,
            "unregistered backend must not eagerly map arenas upfront"
        );
        assert_eq!(pool.page_slab_counts(), (0, 0));
        assert_eq!(pool.wal_frame_slab_counts(), (0, 0));

        let mut pages: Vec<Buffer> = (0..2000u32)
            .map(|i| {
                let buf = pool.get_page();
                assert_eq!(buf.len(), 4096);
                assert!(buf.is_pooled() && !buf.is_heap());
                assert_eq!(buf.fixed_id(), None);
                fill_sentinel(buf.as_mut_slice(), i);
                buf
            })
            .collect();

        let mut frames: Vec<Buffer> = (0..2000u32)
            .map(|i| {
                let buf = pool.get_wal_frame();
                assert_eq!(buf.len(), 4096 + WAL_FRAME_HEADER_SIZE);
                assert!(buf.is_pooled() && !buf.is_heap());
                assert_eq!(buf.fixed_id(), None);
                fill_sentinel(buf.as_mut_slice(), 100_000 + i);
                buf
            })
            .collect();

        let all_ptrs: HashSet<usize> = pages
            .iter()
            .chain(frames.iter())
            .map(|b| b.as_ptr() as usize)
            .collect();
        assert_eq!(all_ptrs.len(), 4000, "all live buffers must be distinct");

        for (i, buf) in pages.iter().enumerate() {
            verify_sentinel(buf.as_slice(), i as u32);
        }
        for (i, buf) in frames.iter().enumerate() {
            verify_sentinel(buf.as_slice(), 100_000 + i as u32);
        }

        let peak_mapped = pool.mapped_bytes();
        assert!(
            peak_mapped >= 2000 * 4096 + 2000 * (4096 + WAL_FRAME_HEADER_SIZE),
            "peak mapped {peak_mapped} must cover all live slots"
        );

        pages.clear();
        frames.clear();

        let (page_active, page_standby) = pool.page_slab_counts();
        let (wal_active, wal_standby) = pool.wal_frame_slab_counts();
        assert_eq!(page_active, 0, "all page slabs should have drained");
        assert_eq!(page_standby, 1, "keep exactly one standby page slab");
        assert_eq!(wal_active, 0, "all WAL frame slabs should have drained");
        assert_eq!(wal_standby, 1, "keep exactly one standby WAL frame slab");

        let expected_standby_bytes =
            pool.page_slab_mapped_len().unwrap() + pool.wal_frame_slab_mapped_len().unwrap();
        assert_eq!(pool.mapped_bytes(), expected_standby_bytes);
        assert!(
            pool.mapped_bytes() <= 600 * 1024,
            "reclaimed standby mapped bytes {} must be <= 600 KiB",
            pool.mapped_bytes()
        );

        let (page_purges, _) = pool.page_standby_counters();
        let (wal_purges, _) = pool.wal_frame_standby_counters();
        assert!(page_purges >= 1, "standby page slab must be OS-purged");
        assert!(wal_purges >= 1, "standby WAL slab must be OS-purged");
    }

    /// G1: First-fit packing fills freed slots in lower-index active slabs before reactivating
    /// standby slabs or allocating new ones.
    #[test]
    fn g1_first_fit_packing_reuses_early_slabs_without_waking_standby() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let mut s0: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS).map(|_| pool.get_page()).collect();
        let s1: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS).map(|_| pool.get_page()).collect();
        let s2: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS).map(|_| pool.get_page()).collect();
        assert_eq!(pool.page_slab_counts(), (3, 0));

        // Free half of S0 and all of S2 so S2 moves to standby.
        s0.truncate(DYNAMIC_SLAB_SLOTS / 2);
        drop(s2);
        assert_eq!(pool.page_slab_counts(), (2, 1));
        let (_, reactivations_before) = pool.page_standby_counters();

        // Next 32 allocations must pack into S0's freed slots without waking standby.
        let refilled: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS / 2)
            .map(|_| pool.get_page())
            .collect();
        assert_eq!(pool.page_slab_counts(), (2, 1));
        assert_eq!(pool.page_standby_counters().1, reactivations_before);

        drop(refilled);
        drop(s1);
        drop(s0);
        assert_eq!(pool.page_slab_counts(), (0, 1));
    }

    /// G1: Cross-thread allocate on thread A and drop on thread B reclaims slabs cleanly and
    /// never corrupts reused slots across concurrent waves.
    #[test]
    fn g1_cross_thread_alloc_drop_reclaims_slabs_without_corruption() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let (tx, rx) = mpsc::channel::<(u32, Buffer)>();

        let consumer = std::thread::spawn(move || {
            let mut verified = 0usize;
            while let Ok((tag, buf)) = rx.recv() {
                verify_sentinel(buf.as_slice(), tag);
                verified += 1;
                drop(buf);
            }
            verified
        });

        let mut producers = Vec::new();
        for tid in 0..4u32 {
            let pool = Arc::clone(&pool);
            let tx = tx.clone();
            producers.push(std::thread::spawn(move || {
                for wave in 0..8u32 {
                    let mut batch = Vec::with_capacity(96);
                    for j in 0..96u32 {
                        let tag = tid * 100_000 + wave * 1_000 + j;
                        let buf = if j % 2 == 0 {
                            pool.get_page()
                        } else {
                            pool.get_wal_frame()
                        };
                        assert!(buf.is_pooled() && !buf.is_heap());
                        fill_sentinel(buf.as_mut_slice(), tag);
                        batch.push((tag, buf));
                    }
                    for item in batch {
                        tx.send(item).unwrap();
                    }
                }
            }));
        }
        drop(tx);

        for p in producers {
            p.join().unwrap();
        }
        let verified = consumer.join().unwrap();
        assert_eq!(verified, 4 * 8 * 96);

        assert_eq!(pool.page_slab_counts().0, 0);
        assert!(pool.page_slab_counts().1 <= 1);
        assert_eq!(pool.wal_frame_slab_counts().0, 0);
        assert!(pool.wal_frame_slab_counts().1 <= 1);
        assert!(
            pool.mapped_bytes() <= 600 * 1024,
            "expected reclaimed mapped bytes <= 600 KiB, got {}",
            pool.mapped_bytes()
        );
    }

    /// G1: Reactivating a standby slab after OS purge (`MADV_FREE_REUSABLE -> MADV_FREE_REUSE` /
    /// `MADV_DONTNEED` / `DiscardVirtualMemory`) reuses the same VA and reads/writes exact bytes.
    #[test]
    fn g1_standby_reactivation_after_os_purge_preserves_exact_bytes() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let page0 = pool.get_page();
        let wal0 = pool.get_wal_frame();
        let page_va = page0.as_ptr() as usize;
        let wal_va = wal0.as_ptr() as usize;
        fill_sentinel(page0.as_mut_slice(), 1);
        fill_sentinel(wal0.as_mut_slice(), 2);
        verify_sentinel(page0.as_slice(), 1);
        verify_sentinel(wal0.as_slice(), 2);
        drop(page0);
        drop(wal0);

        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(pool.wal_frame_slab_counts(), (0, 1));
        assert_eq!(pool.page_standby_counters(), (1, 0));
        assert_eq!(pool.wal_frame_standby_counters(), (1, 0));

        for cycle in 1..=5u32 {
            let page = pool.get_page();
            let wal = pool.get_wal_frame();
            assert_eq!(
                page.as_ptr() as usize,
                page_va,
                "cycle {cycle}: expected reactivated page standby VA"
            );
            assert_eq!(
                wal.as_ptr() as usize,
                wal_va,
                "cycle {cycle}: expected reactivated WAL standby VA"
            );
            assert_eq!(
                pool.page_standby_counters(),
                (cycle as usize, cycle as usize)
            );
            assert_eq!(
                pool.wal_frame_standby_counters(),
                (cycle as usize, cycle as usize)
            );

            fill_sentinel(page.as_mut_slice(), 100 + cycle);
            fill_sentinel(wal.as_mut_slice(), 200 + cycle);
            verify_sentinel(page.as_slice(), 100 + cycle);
            verify_sentinel(wal.as_slice(), 200 + cycle);

            drop(page);
            drop(wal);
            assert_eq!(pool.page_slab_counts(), (0, 1));
            assert_eq!(pool.wal_frame_slab_counts(), (0, 1));
        }
    }

    /// G1: When `IO::register_fixed_buffer` succeeds (`Ok(0)` and `Ok(1)`), primary arenas yield
    /// `fixed_id() == Some(0|1)` and overflow past primary capacity goes to dynamic VM slabs
    /// (`fixed_id() == None`, zero heap fallback) that reclaim cleanly on drop.
    #[test]
    fn g1_io_uring_mock_fixed_buffers_and_dynamic_overflow() {
        let mock_io = Arc::new(MockFixedBufferIO::new(2));
        let io: Arc<dyn IO> = mock_io.clone();
        let pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        assert_eq!(mock_io.registered_lens.lock().len(), 2);
        let primary_mapped = pool.mapped_bytes();
        assert!(primary_mapped >= 2 * BufferPool::TEST_ARENA_SIZE);

        // 1 MiB primary arena at 4096 B page size holds exactly 256 slots.
        let primary_page_slots = BufferPool::TEST_ARENA_SIZE / 4096;
        let pages: Vec<Buffer> = (0..primary_page_slots + 100)
            .map(|i| {
                let buf = pool.get_page();
                assert!(buf.is_pooled() && !buf.is_heap());
                fill_sentinel(buf.as_mut_slice(), i as u32);
                buf
            })
            .collect();

        let fixed_pages = pages.iter().filter(|b| b.fixed_id() == Some(0)).count();
        let dynamic_pages = pages.iter().filter(|b| b.fixed_id().is_none()).count();
        assert_eq!(fixed_pages, primary_page_slots);
        assert_eq!(dynamic_pages, 100);

        // 1 MiB primary WAL arena at 4120 B slots rounds up to 256 slots (next multiple of 64).
        let primary_wal_slots = align_up(
            (BufferPool::TEST_ARENA_SIZE).div_ceil(4096 + WAL_FRAME_HEADER_SIZE),
            64,
        )
        .unwrap();
        let frames: Vec<Buffer> = (0..primary_wal_slots + 100)
            .map(|i| {
                let buf = pool.get_wal_frame();
                assert!(buf.is_pooled() && !buf.is_heap());
                fill_sentinel(buf.as_mut_slice(), 50_000 + i as u32);
                buf
            })
            .collect();

        let fixed_frames = frames.iter().filter(|b| b.fixed_id() == Some(1)).count();
        let dynamic_frames = frames.iter().filter(|b| b.fixed_id().is_none()).count();
        assert_eq!(fixed_frames, primary_wal_slots);
        assert_eq!(dynamic_frames, 100);

        for (i, buf) in pages.iter().enumerate() {
            verify_sentinel(buf.as_slice(), i as u32);
        }
        for (i, buf) in frames.iter().enumerate() {
            verify_sentinel(buf.as_slice(), 50_000 + i as u32);
        }

        drop(pages);
        drop(frames);

        // Dynamic overflow slabs reclaimed to 1 standby each; registered primaries remain live.
        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(pool.wal_frame_slab_counts(), (0, 1));
        let expected_after = primary_mapped
            + pool.page_slab_mapped_len().unwrap()
            + pool.wal_frame_slab_mapped_len().unwrap();
        assert_eq!(pool.mapped_bytes(), expected_after);
    }

    /// G1: When `register_fixed_buffer` succeeds for the first arena (`Ok(0)`) and fails on the
    /// second (simulating `RLIMIT_MEMLOCK` exhaustion), the failed mapping is immediately unmapped
    /// and WAL frames seamlessly use dynamic slabs without heap fallback.
    #[test]
    fn g1_io_uring_partial_registration_releases_failed_arena_and_uses_dynamic_slabs() {
        let mock_io = Arc::new(MockFixedBufferIO::new(1));
        let io: Arc<dyn IO> = mock_io.clone();
        let pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let registered = mock_io.registered_lens.lock().clone();
        assert_eq!(registered.len(), 1);
        assert_eq!(
            pool.mapped_bytes(),
            registered[0],
            "failed second fixed-buffer registration must not retain its mapping"
        );

        let page = pool.get_page();
        let wal = pool.get_wal_frame();
        assert!(page.is_pooled() && page.fixed_id() == Some(0));
        assert!(wal.is_pooled() && !wal.is_heap() && wal.fixed_id().is_none());
        drop(page);
        drop(wal);
        assert_eq!(pool.wal_frame_slab_counts(), (0, 1));
    }

    /// G1: Non-default database page sizes (`8192`, `16384`, `65536`) align dynamic slabs cleanly
    /// to `os_page_size()` and reclaim to standby.
    #[test]
    fn g1_non_default_page_sizes_align_slabs_to_os_page_size() {
        let host_page = os_page_size().expect("supported test host must report OS page size");
        for page_size in [4096usize, 8192, 16384, 65536] {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
            pool.finalize_with_page_size(page_size).unwrap();

            let page_slab_len = pool.page_slab_mapped_len().unwrap();
            let wal_slab_len = pool.wal_frame_slab_mapped_len().unwrap();
            assert_eq!(
                page_slab_len % host_page,
                0,
                "page_size={page_size}: page slab len {page_slab_len} not aligned to {host_page}"
            );
            assert_eq!(
                wal_slab_len % host_page,
                0,
                "page_size={page_size}: WAL slab len {wal_slab_len} not aligned to {host_page}"
            );
            assert!(page_slab_len >= DYNAMIC_SLAB_SLOTS * page_size);
            assert!(wal_slab_len >= DYNAMIC_SLAB_SLOTS * (page_size + WAL_FRAME_HEADER_SIZE));

            let page = pool.get_page();
            let wal = pool.get_wal_frame();
            assert!(page.is_pooled() && !page.is_heap());
            assert!(wal.is_pooled() && !wal.is_heap());
            assert_eq!(page.len(), page_size);
            assert_eq!(wal.len(), page_size + WAL_FRAME_HEADER_SIZE);
            #[cfg(any(unix, windows))]
            {
                assert_eq!((page.as_ptr() as usize) % host_page, 0);
                assert_eq!((wal.as_ptr() as usize) % host_page, 0);
            }

            fill_sentinel(page.as_mut_slice(), page_size as u32);
            fill_sentinel(wal.as_mut_slice(), (page_size + 1) as u32);
            verify_sentinel(page.as_slice(), page_size as u32);
            verify_sentinel(wal.as_slice(), (page_size + 1) as u32);

            drop(page);
            drop(wal);
            assert_eq!(pool.page_slab_counts(), (0, 1));
            assert_eq!(pool.wal_frame_slab_counts(), (0, 1));
            assert_eq!(pool.mapped_bytes(), page_slab_len + wal_slab_len);
        }
    }

    /// G1 + CLAUDE.md §1/§2: Exceeding the mapped-bytes budget, zero-length requests, oversized
    /// subjournal allocations, invalid zero page size, and `BufferPool::default()` all behave
    /// cleanly without panicking.
    #[test]
    fn g1_budget_cap_and_edge_cases_never_panic() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let host_page = os_page_size().expect("supported test host must report OS page size");
        let one_page_slab = dynamic_slab_mapped_len(4096, host_page).unwrap();
        let pool = BufferPool::begin_init_capped(&io, BufferPool::TEST_ARENA_SIZE, one_page_slab);

        assert!(matches!(
            pool.finalize_with_page_size(0),
            Err(LimboError::InvalidArgument(_))
        ));
        pool.finalize_with_page_size(4096).unwrap();

        let bufs: Vec<Buffer> = (0..80).map(|_| pool.get_page()).collect();
        let pooled = bufs.iter().filter(|b| b.is_pooled()).count();
        let heap = bufs.iter().filter(|b| b.is_heap()).count();
        assert_eq!(pooled, DYNAMIC_SLAB_SLOTS);
        assert_eq!(heap, 80 - DYNAMIC_SLAB_SLOTS);
        assert_eq!(pool.mapped_bytes(), one_page_slab);

        let subjournal = pool.allocate(4096 + 4);
        assert_eq!(subjournal.len(), 4096 + 4);
        assert!(subjournal.is_heap());

        let zero = pool.allocate(0);
        assert_eq!(zero.len(), 0);

        let default_pool = BufferPool::default();
        default_pool.finalize_with_page_size(4096).unwrap();
        let p = default_pool.get_page();
        assert!(p.is_pooled());
        assert_eq!(p.len(), 4096);
    }

    /// G1: High-contention multi-threaded stress test hammering concurrent slab creation,
    /// `1 -> 0` slab drain, standby purge, standby reactivation, excess slab unmapping, and
    /// concurrent idempotent `finalize_with_page_size` across 8 OS threads on weak memory order.
    #[test]
    fn g1_multi_threaded_slab_retire_purge_and_reactivate_stress() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for tid in 0..8u32 {
            let pool = Arc::clone(&pool);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for round in 0..24u32 {
                    if round.is_multiple_of(8) {
                        pool.finalize_with_page_size(4096).unwrap();
                    }
                    // Wave sizes oscillate across 1..=80 to force repeated slab transitions
                    // (0 -> 1, 1 -> 2, 2 -> 1 -> 0 standby purge & reactivation).
                    let count = if (tid + round).is_multiple_of(3) {
                        80
                    } else {
                        12
                    };
                    let mut held: Vec<(u32, Buffer)> = Vec::with_capacity(count);
                    for j in 0..count {
                        let tag = tid * 1_000_000 + round * 1_000 + j as u32;
                        let buf = if (tid as usize + j).is_multiple_of(2) {
                            pool.get_page()
                        } else {
                            pool.get_wal_frame()
                        };
                        assert!(buf.is_pooled() && !buf.is_heap());
                        fill_sentinel(buf.as_mut_slice(), tag);
                        held.push((tag, buf));
                    }
                    std::thread::yield_now();
                    // Verify and drop in alternating forward/reverse order to maximize overlap
                    // between draining slabs and concurrent allocators.
                    if round % 2 == 1 {
                        held.reverse();
                    }
                    for (tag, buf) in held {
                        verify_sentinel(buf.as_slice(), tag);
                        drop(buf);
                    }
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(pool.page_slab_counts().0, 0);
        assert!(pool.page_slab_counts().1 <= 1);
        assert_eq!(pool.wal_frame_slab_counts().0, 0);
        assert!(pool.wal_frame_slab_counts().1 <= 1);
        assert!(
            pool.mapped_bytes() <= 600 * 1024,
            "expected reclaimed mapped bytes <= 600 KiB after stress, got {}",
            pool.mapped_bytes()
        );
        let (page_purges, page_reactivations) = pool.page_standby_counters();
        let (wal_purges, wal_reactivations) = pool.wal_frame_standby_counters();
        assert!(page_purges >= 1 && page_reactivations >= 1);
        assert!(wal_purges >= 1 && wal_reactivations >= 1);
    }

    /// G1: `ArenaBuffer`s that outlive a dropped `BufferPool` stay valid to read/write and
    /// unmap their backing slabs cleanly when the final buffer drops (no `Arc` cycle, no UAF).
    #[test]
    fn g1_live_buffers_outlive_dropped_pool_and_unmap_cleanly() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let budget = Arc::clone(&pool.budget);
        let page = pool.get_page();
        let wal = pool.get_wal_frame();
        fill_sentinel(page.as_mut_slice(), 77);
        fill_sentinel(wal.as_mut_slice(), 88);
        assert!(budget.mapped_bytes() > 0);

        drop(pool);
        verify_sentinel(page.as_slice(), 77);
        verify_sentinel(wal.as_slice(), 88);
        assert!(budget.mapped_bytes() > 0);

        drop(page);
        drop(wal);
        assert_eq!(
            budget.mapped_bytes(),
            0,
            "all slabs must unmap once both pool and surviving buffers drop"
        );
    }

    /// G1 + CLAUDE.md §2: A simultaneous cold-start burst, standby-reactivation burst, or
    /// full-slab overflow burst from 16 threads packs into strictly one new slab instead of
    /// mapping redundant parallel slabs.
    #[test]
    fn g1_concurrent_cold_burst_packs_into_single_slab() {
        const THREADS: usize = 16;
        const TRIALS: usize = 12;
        const PAGE_SIZE: usize = 4096;

        // Cold-start burst: 16 threads on a fresh pool must map strictly 1 slab on 12/12 trials.
        let mut excess_trials = 0usize;
        for trial in 0..TRIALS {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
            pool.finalize_with_page_size(PAGE_SIZE).unwrap();
            let one_slab = pool.page_slab_mapped_len().unwrap();
            assert_eq!(pool.mapped_bytes(), 0);
            assert_eq!(pool.page_slab_counts(), (0, 0));

            let barrier = std::sync::Barrier::new(THREADS);
            let held: Vec<(u32, Buffer)> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|tid| {
                        let pool = &pool;
                        let barrier = &barrier;
                        scope.spawn(move || {
                            barrier.wait();
                            let buf = pool.get_page();
                            let tag = (trial * 100 + tid) as u32;
                            fill_sentinel(buf.as_mut_slice(), tag);
                            (tag, buf)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });

            assert_eq!(held.len(), THREADS);
            let ptrs: HashSet<usize> = held.iter().map(|(_, b)| b.as_ptr() as usize).collect();
            assert_eq!(
                ptrs.len(),
                THREADS,
                "trial {trial}: all buffers must be distinct"
            );
            for (tag, buf) in &held {
                assert!(buf.is_pooled() && !buf.is_heap());
                assert_eq!(buf.len(), PAGE_SIZE);
                verify_sentinel(buf.as_slice(), *tag);
            }

            if pool.mapped_bytes() > one_slab {
                excess_trials += 1;
            }
            assert_eq!(
                pool.mapped_bytes(),
                one_slab,
                "trial {trial}: 16 concurrent cold pages mapped {} B instead of one slab ({one_slab} B)",
                pool.mapped_bytes()
            );
            assert_eq!(pool.page_slab_counts(), (1, 0));

            drop(held);
            assert_eq!(pool.mapped_bytes(), one_slab);
            assert_eq!(pool.page_slab_counts(), (0, 1));
        }
        assert_eq!(excess_trials, 0);

        // Standby-reactivation burst: 16 threads waking a purged standby slab reuse that single
        // slab without mapping any additional slabs.
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(PAGE_SIZE).unwrap();
        let one_slab = pool.page_slab_mapped_len().unwrap();
        drop(pool.get_page());
        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(pool.mapped_bytes(), one_slab);

        for round in 0..4usize {
            let (_, reactivations_before) = pool.page_standby_counters();
            let barrier = std::sync::Barrier::new(THREADS);
            let held: Vec<Buffer> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|_| {
                        let pool = &pool;
                        let barrier = &barrier;
                        scope.spawn(move || {
                            barrier.wait();
                            pool.get_page()
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            assert!(held.iter().all(|b| b.is_pooled() && !b.is_heap()));
            assert_eq!(
                pool.mapped_bytes(),
                one_slab,
                "standby round {round}: concurrent reactivation mapped excess slabs"
            );
            assert_eq!(pool.page_slab_counts(), (1, 0));
            assert_eq!(pool.page_standby_counters().1, reactivations_before + 1);
            drop(held);
            assert_eq!(pool.page_slab_counts(), (0, 1));
        }

        // Full-slab overflow burst: with slab 0 full (64 live pages), 16 concurrent threads map
        // strictly 1 overflow slab (2 slabs total).
        let base_slab: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS).map(|_| pool.get_page()).collect();
        assert_eq!(pool.page_slab_counts(), (1, 0));
        let barrier = std::sync::Barrier::new(THREADS);
        let overflow: Vec<Buffer> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|_| {
                    let pool = &pool;
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        pool.get_page()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(overflow.iter().all(|b| b.is_pooled() && !b.is_heap()));
        assert_eq!(pool.mapped_bytes(), 2 * one_slab);
        assert_eq!(pool.page_slab_counts(), (2, 0));
        drop(overflow);
        drop(base_slab);
        assert_eq!(pool.mapped_bytes(), one_slab);
        assert_eq!(pool.page_slab_counts(), (0, 1));
    }

    /// G1 + CLAUDE.md §3: `finalize_with_page_size` is idempotent for the finalized page size,
    /// refuses conflicting page sizes with `InvalidArgument` (both sequentially and concurrently),
    /// and never clobbers the thread-local `TEMP_BUFFER_CACHE` on a rejected call.
    #[test]
    fn g1_conflicting_finalize_with_page_size_is_refused() {
        // Sequential contract + TLS `TEMP_BUFFER_CACHE` preservation on a dedicated thread.
        std::thread::spawn(|| {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);

            // Overflowing page size fails without finalizing the pool.
            assert!(matches!(
                pool.finalize_with_page_size(usize::MAX),
                Err(LimboError::IntegerOverflow)
            ));

            pool.finalize_with_page_size(8192).unwrap();
            // Same-size retry is idempotent.
            pool.finalize_with_page_size(8192).unwrap();

            // Prime TLS TEMP_BUFFER_CACHE with a marked 8192-byte temporary buffer.
            let tmp = Buffer::new_temporary(8192);
            tmp.as_mut_slice()[0] = 0x5A;
            drop(tmp);

            for conflicting in [512usize, 4096, 65536] {
                assert!(
                    matches!(
                        pool.finalize_with_page_size(conflicting),
                        Err(LimboError::InvalidArgument(_))
                    ),
                    "expected InvalidArgument for conflicting page_size={conflicting}"
                );
            }

            // Rejected conflicting calls must not have clobbered TLS TEMP_BUFFER_CACHE.
            let reused = Buffer::new_temporary(8192);
            assert_eq!(
                reused.as_slice()[0],
                0x5A,
                "rejected finalize_with_page_size clobbered TLS TEMP_BUFFER_CACHE"
            );
            drop(reused);

            assert_eq!(pool.get_page().len(), 8192);
            assert_eq!(pool.get_wal_frame().len(), 8192 + WAL_FRAME_HEADER_SIZE);
        })
        .join()
        .unwrap();

        // Concurrent race between conflicting page sizes (512 vs 65536): exactly one wins and
        // matches `get_page()`/`get_wal_frame()`, the other is refused with `InvalidArgument`.
        for trial in 0..16usize {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
            let barrier = std::sync::Barrier::new(2);
            let results = std::thread::scope(|scope| {
                [512usize, 65536usize]
                    .map(|size| {
                        let pool = &pool;
                        let barrier = &barrier;
                        scope.spawn(move || {
                            barrier.wait();
                            let res = pool.finalize_with_page_size(size);
                            (size, res, pool.get_page().len(), pool.get_wal_frame().len())
                        })
                    })
                    .map(|h| h.join().unwrap())
            });

            let ok_count = results.iter().filter(|(_, res, _, _)| res.is_ok()).count();
            let invalid_arg_count = results
                .iter()
                .filter(|(_, res, _, _)| matches!(res, Err(LimboError::InvalidArgument(_))))
                .count();
            assert_eq!(
                ok_count, 1,
                "trial {trial}: expected exactly one winning finalize"
            );
            assert_eq!(
                invalid_arg_count, 1,
                "trial {trial}: expected exactly one InvalidArgument refusal"
            );

            let (win_size, _, win_page, win_frame) =
                results.iter().find(|(_, res, _, _)| res.is_ok()).unwrap();
            let (lose_size, _, lose_page, lose_frame) =
                results.iter().find(|(_, res, _, _)| res.is_err()).unwrap();
            assert_ne!(win_size, lose_size);
            assert_eq!(*win_page, *win_size);
            assert_eq!(*win_frame, *win_size + WAL_FRAME_HEADER_SIZE);
            assert_eq!(*lose_page, *win_size);
            assert_eq!(*lose_frame, *win_size + WAL_FRAME_HEADER_SIZE);

            // Follow-up idempotent and conflicting calls behave consistently.
            pool.finalize_with_page_size(*win_size).unwrap();
            assert!(matches!(
                pool.finalize_with_page_size(*lose_size),
                Err(LimboError::InvalidArgument(_))
            ));
        }
    }

    struct FailNextPurgeGuard;

    impl FailNextPurgeGuard {
        fn arm() -> Self {
            arena::set_fail_next_purge(true);
            Self
        }
    }

    impl Drop for FailNextPurgeGuard {
        fn drop(&mut self) {
            arena::set_fail_next_purge(false);
        }
    }

    struct FailNextDeallocGuard;

    impl FailNextDeallocGuard {
        fn arm() -> Self {
            arena::set_fail_next_dealloc(true);
            Self
        }
    }

    impl Drop for FailNextDeallocGuard {
        fn drop(&mut self) {
            arena::set_fail_next_dealloc(false);
        }
    }

    struct FailNextReactivateGuard;

    impl FailNextReactivateGuard {
        fn arm() -> Self {
            arena::set_fail_next_reactivate(true);
            Self
        }
    }

    impl Drop for FailNextReactivateGuard {
        fn drop(&mut self) {
            arena::set_fail_next_reactivate(false);
        }
    }

    struct OsPageSizeOverrideGuard;

    impl OsPageSizeOverrideGuard {
        fn set(override_value: Option<usize>) -> Self {
            TEST_OS_PAGE_SIZE_OVERRIDE.with(|slot| slot.set(Some(override_value)));
            Self
        }
    }

    impl Drop for OsPageSizeOverrideGuard {
        fn drop(&mut self) {
            TEST_OS_PAGE_SIZE_OVERRIDE.with(|slot| slot.set(None));
        }
    }

    /// G1 + no-hidden-flow-control: when OS purge returns `PurgeOutcome::Refused`, `SlabClass`
    /// drops/unmaps the slab immediately instead of retaining an unpurged resident slab in
    /// `standby`; and Windows two-stage purge pairs `MEM_RESET_UNDO` strictly with `MEM_RESET`
    /// (never `DiscardVirtualMemory`).
    #[test]
    fn g1_purge_refusal_drops_unpurged_slab_and_windows_reset_state_pairing() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);
        pool.finalize_with_page_size(65536).unwrap();
        let one_slab = pool.page_slab_mapped_len().unwrap();

        let pages: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS)
            .map(|i| {
                let buf = pool.get_page();
                assert!(buf.is_pooled());
                buf.as_mut_slice().fill(i as u8);
                buf
            })
            .collect();
        assert_eq!(pool.page_slab_counts(), (1, 0));
        assert_eq!(pool.mapped_bytes(), one_slab);

        {
            let _fail_purge = FailNextPurgeGuard::arm();
            drop(pages);
        }
        assert_eq!(
            pool.page_slab_counts(),
            (0, 0),
            "refused purge must never retain an unpurged slab in standby"
        );
        assert_eq!(
            pool.mapped_bytes(),
            0,
            "refused purge must drop/unmap the slab immediately"
        );
        assert_eq!(pool.page_standby_counters(), (0, 0));

        // Subsequent normal drain succeeds and retains one purged standby slab.
        let page = pool.get_page();
        assert!(page.is_pooled());
        drop(page);
        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(pool.mapped_bytes(), one_slab);
        assert_eq!(pool.page_standby_counters(), (1, 0));

        // Windows two-stage purge & reactivation state-machine pairing:
        // 1. DiscardVirtualMemory succeeds -> Reclaimed; MEM_RESET and MEM_RESET_UNDO never called.
        let mut reset_called = false;
        let (state, outcome) =
            arena::windows_purge_transition(arena::PurgeState::Active, true, || {
                reset_called = true;
                true
            });
        assert_eq!(outcome, arena::PurgeOutcome::Reclaimed);
        assert!(outcome.succeeded());
        assert_eq!(state, arena::PurgeState::Reclaimed);
        assert!(!reset_called);

        let mut undo_calls = 0usize;
        let (next, ok) = arena::windows_reactivate_transition(state, || {
            undo_calls += 1;
            true
        });
        assert!(ok);
        assert_eq!(next, arena::PurgeState::Active);
        assert_eq!(
            undo_calls, 0,
            "MEM_RESET_UNDO must never be called after DiscardVirtualMemory"
        );

        // 2. DiscardVirtualMemory fails, MEM_RESET succeeds -> Reset; refused MEM_RESET_UNDO
        //    preserves Reset and returns false, while successful MEM_RESET_UNDO transitions back
        //    to Active strictly once.
        let (state, outcome) =
            arena::windows_purge_transition(arena::PurgeState::Active, false, || true);
        assert_eq!(outcome, arena::PurgeOutcome::Reset);
        assert!(outcome.succeeded());
        assert_eq!(state, arena::PurgeState::Reset);

        let (failed_state, failed_ok) = arena::windows_reactivate_transition(state, || {
            undo_calls += 1;
            false
        });
        assert!(!failed_ok);
        assert_eq!(
            failed_state,
            arena::PurgeState::Reset,
            "refused MEM_RESET_UNDO must preserve PurgeState::Reset"
        );
        assert_eq!(undo_calls, 1);

        let (next, ok) = arena::windows_reactivate_transition(failed_state, || {
            undo_calls += 1;
            true
        });
        assert!(ok);
        assert_eq!(next, arena::PurgeState::Active);
        assert_eq!(undo_calls, 2, "MEM_RESET_UNDO must pair with MEM_RESET");

        let (repeated, repeated_ok) = arena::windows_reactivate_transition(next, || {
            undo_calls += 1;
            true
        });
        assert!(repeated_ok);
        assert_eq!(repeated, arena::PurgeState::Active);
        assert_eq!(
            undo_calls, 2,
            "already-active slab must not repeat MEM_RESET_UNDO"
        );

        // 3. Both DiscardVirtualMemory and MEM_RESET fail -> Refused; state stays Active.
        let (state, outcome) =
            arena::windows_purge_transition(arena::PurgeState::Active, false, || false);
        assert_eq!(outcome, arena::PurgeOutcome::Refused);
        assert!(!outcome.succeeded());
        assert_eq!(state, arena::PurgeState::Active);

        let (next, ok) = arena::windows_reactivate_transition(state, || {
            undo_calls += 1;
            true
        });
        assert!(ok);
        assert_eq!(next, arena::PurgeState::Active);
        assert_eq!(undo_calls, 2);
    }

    /// G1 + no-picked-constants: when the host OS page size is unavailable, dynamic slab mapping
    /// cleanly refuses to map (falling back to temporary heap buffers with zero mapped bytes)
    /// instead of fabricating a 4 KiB page size and undercharging `MappedBudget`. Once the OS
    /// query succeeds, subsequent allocations map properly aligned slabs.
    #[test]
    fn g1_unknown_os_page_size_refuses_slab_mapping_until_query_succeeds() {
        std::thread::spawn(|| {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);

            {
                let _unknown = OsPageSizeOverrideGuard::set(None);
                pool.finalize_with_page_size(4096).unwrap();

                let page = pool.get_page();
                let frame = pool.get_wal_frame();
                assert!(!page.is_pooled() && page.is_heap());
                assert!(!frame.is_pooled() && frame.is_heap());
                assert_eq!(page.len(), 4096);
                assert_eq!(frame.len(), 4096 + WAL_FRAME_HEADER_SIZE);
                assert_eq!(
                    pool.mapped_bytes(),
                    0,
                    "unavailable OS page size must never map or undercharge a slab"
                );
                assert_eq!(pool.page_slab_counts(), (0, 0));
                assert_eq!(pool.wal_frame_slab_counts(), (0, 0));
            }

            // Once the host reports a valid page size (e.g. 64 KiB Linux arm64), the same pool
            // maps a properly rounded slab and charges the exact aligned extent.
            {
                let _page_64k = OsPageSizeOverrideGuard::set(Some(65536));
                let frame = pool.get_wal_frame();
                assert!(frame.is_pooled() && !frame.is_heap());
                let expected =
                    (DYNAMIC_SLAB_SLOTS * (4096 + WAL_FRAME_HEADER_SIZE)).div_ceil(65536) * 65536;
                assert_eq!(pool.mapped_bytes(), expected);
                drop(frame);
                assert_eq!(pool.wal_frame_slab_counts(), (0, 1));
            }
        })
        .join()
        .unwrap();
    }

    /// G1 + minimize-state-stores: idempotent same-size `finalize_with_page_size` preserves
    /// `TEMP_BUFFER_CACHE` entries on the calling thread, while newly participating threads and
    /// genuine page-size switches reinitialize their thread-local cache to the requested size.
    #[test]
    fn g1_idempotent_finalize_preserves_temp_buffer_cache() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::DEFAULT_ARENA_SIZE);

        let pool_t1 = Arc::clone(&pool);
        std::thread::spawn(move || {
            let size = 8192usize;
            pool_t1.finalize_with_page_size(size).unwrap();

            for (len, marker) in [(size, 17u8), (size + WAL_FRAME_HEADER_SIZE, 19u8)] {
                let buf = Buffer::new_temporary(len);
                buf.as_mut_slice()[0] = marker;
            }

            // Idempotent same-size retry must NOT evict cached temporary buffers.
            pool_t1.finalize_with_page_size(size).unwrap();

            let page = Buffer::new_temporary(size);
            let frame = Buffer::new_temporary(size + WAL_FRAME_HEADER_SIZE);
            assert_eq!(
                (page.as_slice()[0], frame.as_slice()[0]),
                (17, 19),
                "idempotent same-size finalize must preserve TEMP_BUFFER_CACHE entries"
            );
            drop(page);
            drop(frame);

            // Finalizing a different pool with 4096 on the same thread DOES switch TLS cache size.
            let pool_4k = BufferPool::default();
            pool_4k.finalize_with_page_size(4096).unwrap();
            let b4k = Buffer::new_temporary(4096);
            b4k.as_mut_slice()[0] = 29;
            drop(b4k);
            let b4k_reused = Buffer::new_temporary(4096);
            assert_eq!(b4k_reused.as_slice()[0], 29);
        })
        .join()
        .unwrap();

        // A fresh thread joining the already-finalized 8192 pool must still reinit its TLS cache
        // from 4096 to 8192.
        let pool_t2 = Arc::clone(&pool);
        std::thread::spawn(move || {
            pool_t2.finalize_with_page_size(8192).unwrap();
            let b8k = Buffer::new_temporary(8192);
            b8k.as_mut_slice()[0] = 23;
            drop(b8k);
            let b8k_reused = Buffer::new_temporary(8192);
            assert_eq!(b8k_reused.as_slice()[0], 23);
        })
        .join()
        .unwrap();
    }

    /// G1 + no-hidden-flow-control: `Mapping::drop` refunds `MappedBudget` only when OS unmap
    /// succeeds; when OS release is refused, `mapped_bytes()` retains the still-mapped charge and
    /// enforces budget ceilings against it.
    #[test]
    fn g1_release_refusal_keeps_mapped_bytes_charged_until_release_succeeds() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let host_page = os_page_size().expect("supported test host must report OS page size");
        let one_slab = dynamic_slab_mapped_len(4096, host_page).unwrap();

        // Refused release keeps mapped_bytes charged and counts against the budget ceiling.
        let pool = BufferPool::begin_init_capped(&io, BufferPool::TEST_ARENA_SIZE, 2 * one_slab);
        pool.finalize_with_page_size(4096).unwrap();

        let first: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS).map(|_| pool.get_page()).collect();
        let second = pool.get_page();
        assert_eq!(pool.page_slab_counts(), (2, 0));
        assert_eq!(pool.mapped_bytes(), 2 * one_slab);

        drop(first);
        assert_eq!(pool.page_slab_counts(), (1, 1));
        assert_eq!(pool.mapped_bytes(), 2 * one_slab);

        {
            let _fail_dealloc = FailNextDeallocGuard::arm();
            drop(second);
        }
        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(
            pool.mapped_bytes(),
            2 * one_slab,
            "refused OS release must keep the still-mapped slab charged in MappedBudget"
        );

        // Standby can still serve 64 slots, but the 65th slot must not map past the 2-slab cap.
        let reused: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS).map(|_| pool.get_page()).collect();
        assert!(reused.iter().all(|b| b.is_pooled() && !b.is_heap()));
        let overflow = pool.get_page();
        assert!(
            !overflow.is_pooled() && overflow.is_heap(),
            "budget must still count the un-released slab and refuse a third mapping"
        );
        drop(overflow);
        drop(reused);
        let budget = Arc::clone(&pool.budget);
        drop(pool);
        assert_eq!(
            budget.mapped_bytes(),
            one_slab,
            "cleanly releasing standby refunds only the standby slab, leaving the failed release charged"
        );

        // Successful release control refunds immediately.
        let ok_pool = BufferPool::begin_init_capped(&io, BufferPool::TEST_ARENA_SIZE, 2 * one_slab);
        ok_pool.finalize_with_page_size(4096).unwrap();
        let ok_first: Vec<Buffer> = (0..DYNAMIC_SLAB_SLOTS)
            .map(|_| ok_pool.get_page())
            .collect();
        let ok_second = ok_pool.get_page();
        assert_eq!(ok_pool.mapped_bytes(), 2 * one_slab);
        drop(ok_first);
        drop(ok_second);
        assert_eq!(ok_pool.page_slab_counts(), (0, 1));
        assert_eq!(
            ok_pool.mapped_bytes(),
            one_slab,
            "successful OS release must refund the released slab"
        );
        let ok_budget = Arc::clone(&ok_pool.budget);
        drop(ok_pool);
        assert_eq!(ok_budget.mapped_bytes(), 0);
    }

    /// G1 + no-implicit-states: when OS reactivation of a purged standby slab is refused,
    /// `SlabClass::alloc` retires and unmaps the refused standby immediately instead of reissuing
    /// it, serving the caller from a fresh slab or falling back cleanly to a temporary buffer.
    #[test]
    fn g1_reactivation_refusal_retires_standby_and_serves_fresh_slab_or_fallback() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let host_page = os_page_size().expect("supported test host must report OS page size");
        let one_slab = dynamic_slab_mapped_len(4096, host_page).unwrap();

        // Tight 1-slab cap proves the refused standby is dropped and refunded before mapping the
        // replacement slab.
        let pool = BufferPool::begin_init_capped(&io, BufferPool::TEST_ARENA_SIZE, one_slab);
        pool.finalize_with_page_size(4096).unwrap();

        let first = pool.get_page();
        assert!(first.is_pooled() && !first.is_heap());
        first.as_mut_slice().fill(0xA5);
        drop(first);
        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(pool.page_standby_counters(), (1, 0));
        assert_eq!(pool.mapped_bytes(), one_slab);

        let second = {
            let _fail_reactivate = FailNextReactivateGuard::arm();
            pool.get_page()
        };
        assert!(
            second.is_pooled() && !second.is_heap(),
            "refused standby must be dropped before mapping a fresh replacement slab"
        );
        assert_eq!(pool.page_slab_counts(), (1, 0));
        assert_eq!(
            pool.page_standby_counters(),
            (1, 0),
            "refused reactivation must not count as a standby reactivation"
        );
        assert_eq!(pool.mapped_bytes(), one_slab);
        assert!(
            second.as_slice().iter().all(|&b| b == 0),
            "fresh replacement mapping must be zero-filled rather than reissuing the old slab"
        );
        fill_sentinel(second.as_mut_slice(), 42);
        verify_sentinel(second.as_slice(), 42);
        drop(second);

        assert_eq!(pool.page_slab_counts(), (0, 1));
        assert_eq!(pool.page_standby_counters(), (2, 0));

        // Subsequent normal allocation reactivates the healthy standby slab.
        let third = pool.get_page();
        assert!(third.is_pooled() && !third.is_heap());
        assert_eq!(pool.page_standby_counters(), (2, 1));
        drop(third);
        assert_eq!(pool.page_slab_counts(), (0, 1));

        // When replacement growth also fails (OS page size unavailable), caller gets a clean heap
        // fallback and the refused standby is dropped/unmapped (never left in standby).
        std::thread::spawn(move || {
            let fallback = {
                let _fail_reactivate = FailNextReactivateGuard::arm();
                let _unknown_page = OsPageSizeOverrideGuard::set(None);
                pool.get_page()
            };
            assert!(!fallback.is_pooled() && fallback.is_heap());
            assert_eq!(pool.page_slab_counts(), (0, 0));
            assert_eq!(pool.mapped_bytes(), 0);
            fill_sentinel(fallback.as_mut_slice(), 99);
            verify_sentinel(fallback.as_slice(), 99);
        })
        .join()
        .unwrap();

        // When reactivation is refused AND dropping the refused standby also fails OS release,
        // budget retains the refused standby charge and a 1-slab capped pool falls back to heap.
        let capped = BufferPool::begin_init_capped(&io, BufferPool::TEST_ARENA_SIZE, one_slab);
        capped.finalize_with_page_size(4096).unwrap();
        drop(capped.get_page());
        assert_eq!(capped.page_slab_counts(), (0, 1));
        assert_eq!(capped.mapped_bytes(), one_slab);

        let fallback = {
            let _fail_reactivate = FailNextReactivateGuard::arm();
            let _fail_dealloc = FailNextDeallocGuard::arm();
            capped.get_page()
        };
        assert!(!fallback.is_pooled() && fallback.is_heap());
        assert_eq!(capped.page_slab_counts(), (0, 0));
        assert_eq!(capped.mapped_bytes(), one_slab);

        // Direct `Mapping::reactivate` preserves purged state on refusal and transitions to Active
        // only on success.
        let budget = Arc::new(MappedBudget::new(Some(one_slab)));
        let mapping = arena::Mapping::alloc(one_slab, Arc::clone(&budget)).unwrap();
        assert_eq!(mapping.purge_state(), arena::PurgeState::Active);
        assert!(mapping.reactivate());
        assert!(mapping.purge().succeeded());
        let purged_state = mapping.purge_state();
        #[cfg(all(unix, target_vendor = "apple", not(miri)))]
        assert_eq!(purged_state, arena::PurgeState::Reusable);
        #[cfg(all(windows, not(miri)))]
        assert!(matches!(
            purged_state,
            arena::PurgeState::Reclaimed | arena::PurgeState::Reset
        ));
        #[cfg(not(any(all(unix, target_vendor = "apple", not(miri)), all(windows, not(miri)))))]
        assert_eq!(purged_state, arena::PurgeState::Reclaimed);

        {
            let _fail_reactivate = FailNextReactivateGuard::arm();
            assert!(!mapping.reactivate());
        }
        assert_eq!(
            mapping.purge_state(),
            purged_state,
            "refused Mapping::reactivate must not falsely mark the mapping Active"
        );
        assert!(mapping.reactivate());
        assert_eq!(mapping.purge_state(), arena::PurgeState::Active);
        drop(mapping);
        assert_eq!(budget.mapped_bytes(), 0);

        // Pure Apple reactivation transition: refusal keeps `Reusable`, success moves to `Active`,
        // and `Active`/`Reclaimed` require no `MADV_FREE_REUSE` syscall.
        let mut reuse_calls = 0usize;
        assert_eq!(
            arena::apple_reactivate_transition(arena::PurgeState::Active, || {
                reuse_calls += 1;
                true
            }),
            (arena::PurgeState::Active, true)
        );
        assert_eq!(
            arena::apple_reactivate_transition(arena::PurgeState::Reclaimed, || {
                reuse_calls += 1;
                true
            }),
            (arena::PurgeState::Active, true)
        );
        assert_eq!(reuse_calls, 0);

        assert_eq!(
            arena::apple_reactivate_transition(arena::PurgeState::Reusable, || {
                reuse_calls += 1;
                false
            }),
            (arena::PurgeState::Reusable, false)
        );
        assert_eq!(reuse_calls, 1);

        assert_eq!(
            arena::apple_reactivate_transition(arena::PurgeState::Reusable, || {
                reuse_calls += 1;
                true
            }),
            (arena::PurgeState::Active, true)
        );
        assert_eq!(reuse_calls, 2);
    }

    /// W4-A4: RAII `LogBaseBuffer` derefs cleanly to `[u8]`, returns slots on normal drop and
    /// panic unwind, reuses pooled backing allocations without reallocating, and survives a
    /// dropped `BufferPool` via `Weak` without `Arc` cycles.
    #[test]
    fn w4a4_log_base_buffer_raii_reuse_panic_safety_and_weak_drop() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pool = BufferPool::begin_init(&io, BufferPool::TEST_ARENA_SIZE);
        pool.finalize_with_page_size(4096).unwrap();

        let src_a = vec![0x11u8; 4096];
        let src_b = vec![0x22u8; 4096];
        let src_c = vec![0x33u8; 4096];
        let src_d = vec![0x44u8; 4096];

        let mut bufs = vec![
            pool.acquire_log_base(&src_a, Some(200)),
            pool.acquire_log_base(&src_b, Some(200)),
            pool.acquire_log_base(&src_c, Some(200)),
            pool.acquire_log_base(&src_d, Some(200)),
        ];
        assert_eq!(pool.log_base_checked_out(), 4);
        assert_eq!(pool.log_base_free_count(), 0);
        assert_eq!(pool.log_base_reuse_stats(), (0, 4));
        assert_eq!(&*bufs[0], src_a.as_slice());
        assert_eq!(bufs[1].as_ref(), src_b.as_slice());
        assert!(bufs[0].copy_from_slice(&src_d).is_ok());
        assert_eq!(&*bufs[0], src_d.as_slice());
        assert!(matches!(
            bufs[0].copy_from_slice(&[1u8; 16]),
            Err(LimboError::InvalidArgument(_))
        ));
        bufs[0].as_mut_slice()[0] = 0xfe;
        assert_eq!(bufs[0][0], 0xfe);

        let original_ptrs: std::collections::HashSet<usize> =
            bufs.iter().map(|b| b.as_ptr() as usize).collect();
        drop(bufs);
        assert_eq!(pool.log_base_checked_out(), 0);
        assert_eq!(pool.log_base_free_count(), 4);
        assert_eq!(pool.log_base_free_bytes(), 4 * 4096);

        // Next acquisition reuses the exact same 4 backing allocations with zero new misses.
        let reused = vec![
            pool.acquire_log_base(&src_d, Some(200)),
            pool.acquire_log_base(&src_c, Some(200)),
            pool.acquire_log_base(&src_b, Some(200)),
            pool.acquire_log_base(&src_a, Some(200)),
        ];
        assert_eq!(pool.log_base_reuse_stats(), (4, 4));
        assert_eq!(pool.log_base_free_count(), 0);
        let reused_ptrs: std::collections::HashSet<usize> =
            reused.iter().map(|b| b.as_ptr() as usize).collect();
        assert_eq!(reused_ptrs, original_ptrs);
        assert_eq!(&*reused[0], src_d.as_slice());
        assert_eq!(&*reused[3], src_a.as_slice());
        drop(reused);
        assert_eq!(pool.log_base_free_count(), 4);

        // Panic unwind drops the checked-out buffer and returns its slot cleanly to the free-list.
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = pool.acquire_log_base(&src_a, Some(200));
            assert_eq!(pool.log_base_checked_out(), 1);
            assert_eq!(pool.log_base_free_count(), 3);
            panic!("simulated writer unwind");
        }));
        assert!(unwind.is_err());
        assert_eq!(pool.log_base_checked_out(), 0);
        assert_eq!(pool.log_base_free_count(), 4);
        assert_eq!(pool.log_base_reuse_stats(), (5, 4));

        // Weak handle: dropping `BufferPool` while a `LogBaseBuffer` is still live leaves the
        // buffer readable/writable and drops cleanly with no `Arc` cycle.
        let survivor = pool.acquire_log_base(&src_b, Some(200));
        let weak_pool = Arc::downgrade(&pool);
        drop(pool);
        assert!(
            weak_pool.upgrade().is_none(),
            "BufferPool must drop immediately without an Arc cycle through LogBaseBuffer"
        );
        assert_eq!(&*survivor, src_b.as_slice());
        drop(survivor);
    }

    /// W4-A4: page-size transitions (`4096`, `8192`, `16384`, `32768`, `65536`) discard old-size
    /// free slots and reject returning stale in-flight buffers so a wrong-size slot is never
    /// recycled.
    #[test]
    fn w4a4_log_base_pool_page_size_changes_never_recycle_wrong_size() {
        let pool = BufferPool::default();
        let sizes = [4096usize, 8192, 16384, 32768, 65536];

        let stale_4k = pool.acquire_log_base(&vec![0xaa; 4096], Some(200));
        let cached_4k = pool.acquire_log_base(&vec![0xbb; 4096], Some(200));
        drop(cached_4k);
        assert_eq!(pool.log_base_free_count(), 1);
        assert_eq!(pool.log_base_pool_page_size(), 4096);

        // Transitioning to 8192 immediately evicts the 4096 free slot and allocates an 8192 slot.
        let buf_8k = pool.acquire_log_base(&vec![0xcc; 8192], Some(200));
        assert_eq!(buf_8k.len(), 8192);
        assert_eq!(pool.log_base_pool_page_size(), 8192);
        assert_eq!(pool.log_base_free_count(), 0);

        // Dropping the stale 4096 buffer after the switch must NOT enter the 8192 free-list.
        drop(stale_4k);
        assert_eq!(pool.log_base_free_count(), 0);
        assert_eq!(pool.log_base_checked_out(), 1);
        drop(buf_8k);
        assert_eq!(pool.log_base_free_count(), 1);
        assert_eq!(pool.log_base_free_bytes(), 8192);

        for &sz in &sizes {
            let pattern = vec![(sz / 4096) as u8; sz];
            let first = pool.acquire_log_base(&pattern, Some(200));
            assert_eq!(first.len(), sz);
            assert_eq!(&*first, pattern.as_slice());
            let ptr = first.as_ptr() as usize;
            drop(first);
            assert_eq!(pool.log_base_pool_page_size(), sz);
            assert_eq!(pool.log_base_free_bytes(), sz);

            let second = pool.acquire_log_base(&pattern, Some(200));
            assert_eq!(second.len(), sz);
            assert_eq!(
                second.as_ptr() as usize,
                ptr,
                "same size {sz} must reuse slot"
            );
            drop(second);
        }
        pool.drain_log_base_free_list();
        assert_eq!(pool.log_base_free_count(), 0);
        assert_eq!(pool.log_base_free_bytes(), 0);
    }

    /// W4-A4: the `LogBase` free-list never exceeds live demand / cache budget (`<=
    /// MINIMUM_PAGE_CACHE_SIZE_IN_PAGES`), shrinks via Cormen §17.4 quarter-shrink on smaller
    /// commits, trims on cache resize, drains to zero on idle commit or checkpoint, and stays
    /// race-free under concurrent acquire/drop/commit/drain traffic.
    #[test]
    fn w4a4_log_base_pool_bounded_by_demand_and_budget_shrinks_and_drains() {
        let structural_cap = crate::storage::page_cache::MINIMUM_PAGE_CACHE_SIZE_IN_PAGES;
        let pool = Arc::new(BufferPool::default());
        let page = vec![0x5au8; 4096];

        // 1. Burst above structural floor: dropping 328 simultaneous buffers retains at most 200.
        let burst: Vec<LogBaseBuffer> = (0..(structural_cap + 128))
            .map(|_| pool.acquire_log_base(&page, None))
            .collect();
        assert_eq!(pool.log_base_checked_out(), structural_cap + 128);
        drop(burst);
        assert_eq!(pool.log_base_checked_out(), 0);
        assert_eq!(pool.log_base_free_count(), structural_cap);
        pool.on_commit_log_base(None);
        assert_eq!(pool.log_base_free_count(), structural_cap);

        // 2. Smaller subsequent commit (4 pages) triggers Cormen §17.4 quarter-shrink (`200 -> 8`).
        let small: Vec<LogBaseBuffer> = (0..4)
            .map(|_| pool.acquire_log_base(&page, Some(structural_cap)))
            .collect();
        drop(small);
        pool.on_commit_log_base(Some(structural_cap));
        assert_eq!(
            pool.log_base_free_count(),
            8,
            "free-list must quarter-shrink to 2x live commit demand"
        );
        assert_eq!(pool.log_base_free_bytes(), 8 * 4096);

        // 3. Zero-demand commits cool down in two steps (halve on first, drain to 0 on second).
        pool.on_commit_log_base(Some(structural_cap));
        assert_eq!(pool.log_base_free_count(), 4);
        assert_eq!(pool.log_base_free_bytes(), 4 * 4096);
        pool.on_commit_log_base(Some(structural_cap));
        assert_eq!(pool.log_base_free_count(), 0);
        assert_eq!(pool.log_base_free_bytes(), 0);

        // 4. Caller cache budget smaller than structural floor caps retained free buffers.
        let capped: Vec<LogBaseBuffer> = (0..48)
            .map(|_| pool.acquire_log_base(&page, Some(16)))
            .collect();
        drop(capped);
        assert_eq!(pool.log_base_free_count(), 16);
        pool.trim_log_base_to_budget(6);
        assert_eq!(pool.log_base_free_count(), 6);
        pool.drain_log_base_free_list();
        assert_eq!(pool.log_base_free_count(), 0);
        assert_eq!(pool.log_base_free_bytes(), 0);

        // 5. Concurrent multi-threaded stress: acquire, verify bytes, drop, commit, and drain.
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for tid in 0..8u8 {
            let pool = Arc::clone(&pool);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for round in 0..32u8 {
                    let data = vec![tid.wrapping_mul(31).wrapping_add(round); 4096];
                    let held: Vec<LogBaseBuffer> = (0..8)
                        .map(|_| pool.acquire_log_base(&data, Some(32)))
                        .collect();
                    for buf in &held {
                        assert_eq!(&**buf, data.as_slice());
                    }
                    drop(held);
                    if round % 4 == 0 {
                        pool.on_commit_log_base(Some(32));
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(pool.log_base_checked_out(), 0);
        assert!(pool.log_base_free_count() <= 32);
        pool.drain_log_base_free_list();
        assert_eq!(pool.log_base_free_count(), 0);
    }

    /// W4-A4 R2 (Bug 5): lowering the live `cache_budget` on `acquire_log_base` must proactively
    /// trim already-queued excess free buffers (dropping them outside the lock) rather than
    /// retaining stale pre-shrink burst buffers across acquire and return.
    #[test]
    fn w4a4_r2_log_base_shrinking_budget_trims_queued_buffers_on_acquire_and_release() {
        let pool = BufferPool::default();
        let page = vec![0x99u8; 4096];

        let burst: Vec<LogBaseBuffer> = (0..32)
            .map(|_| pool.acquire_log_base(&page, Some(200)))
            .collect();
        drop(burst);
        pool.on_commit_log_base(Some(200));
        assert_eq!(pool.log_base_free_count(), 32);

        // Lower budget to 4 pages on acquire: queued free buffers must trim immediately.
        let held = pool.acquire_log_base(&page, Some(4));
        assert_eq!(pool.log_base_checked_out(), 1);
        assert!(
            pool.log_base_free_count() + pool.log_base_checked_out() <= 4,
            "shrinking budget to 4 must trim excess queued buffers on acquire (free={}, checked_out={})",
            pool.log_base_free_count(),
            pool.log_base_checked_out()
        );
        drop(held);
        assert_eq!(pool.log_base_checked_out(), 0);
        assert!(
            pool.log_base_free_count() <= 4,
            "after returning checkout under budget=4, free count must be <= 4 (got {})",
            pool.log_base_free_count()
        );
        assert!(pool.log_base_free_bytes() <= 4 * 4096);

        // Lower budget to 0 pages: both queued buffers and returned checkout must drain to 0.
        let zero = pool.acquire_log_base(&page, Some(0));
        assert_eq!(pool.log_base_free_count(), 0);
        drop(zero);
        assert_eq!(pool.log_base_free_count(), 0);
        assert_eq!(pool.log_base_free_bytes(), 0);
    }
}
