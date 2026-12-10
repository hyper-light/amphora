//! Amphora: where the versioned storage's memory comes from (G7 step 2, `AC-NS.2.1`;
//! `docs/design/engine.md`, decision 13). The storage holds no share of its own: it asks a
//! [`Source`] for each piece it grows by (a run of pool frames, a step of its row versions'
//! reservation) and gives it back as it lets it go. The shell's source is its process memory
//! budget (`amphora::memory`, MB.1), which every database of the process shares and which grants a
//! use what the rest of the process leaves it, by measured use: no fraction is picked. Without
//! one ([`ConnectOpts::with_memory`](crate::ConnectOpts::with_memory)) every storage of the process
//! shares [`machine`]: the machine's memory less what those storages hold.
//!
//! The system's interfaces here need `unsafe` (CLAUDE.md §12 names this file): `sysconf` on Unix,
//! `GlobalMemoryStatusEx` on Windows; elsewhere a typed refusal naming the platform.

use crate::error::LimboError;
use crate::sync::atomic::{AtomicU64, Ordering};
use crate::sync::{Arc, OnceLock};
use crate::Result;

/// Where a versioned storage takes its memory from, shared by every storage given it.
pub trait Source: Send + Sync {
    /// `bytes` more held for `what`, refused typed ([`LimboError::MemoryBudget`]) when the room
    /// the source has for the storage now is less.
    fn take(&self, what: &'static str, bytes: u64) -> Result<()>;
    /// `bytes` taken given back.
    fn give(&self, bytes: u64);
    /// The bytes a take could be granted now, by the source's own measure: the signal a use it
    /// refused waits on before asking again (lane colcopy-bound, AC-CB.2.2), rather than asking
    /// on a picked schedule.
    fn room(&self) -> Result<u64>;
    /// Whether [`Source::take`] already sweeps process-wide idle credits
    /// ([`reclaim_idle_credits`]) before returning [`LimboError::MemoryBudget`]. Callers skip
    /// redundant wrapper-level global sweeps when this is `true`.
    fn reclaims_on_refusal(&self) -> bool {
        false
    }
}

/// The source every storage opened without one shares: the machine's physical memory less what
/// the storages hold. A process with a budget of its own gives that instead.
pub struct Machine {
    held: AtomicU64,
}

impl Machine {
    /// A source over the machine's memory with nothing held.
    pub fn new() -> Self {
        Self {
            held: AtomicU64::new(0),
        }
    }

    /// The bytes held now.
    pub fn held(&self) -> u64 {
        self.held.load(Ordering::Acquire)
    }
}

impl Default for Machine {
    fn default() -> Self {
        Self::new()
    }
}

impl Source for Machine {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        let limit = machine_bytes()?;
        self.held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes).filter(|after| *after <= limit)
            })
            .map(|_| ())
            .map_err(|held| {
                LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                    what,
                    asked: bytes,
                    held,
                    limit,
                }))
            })
    }

    fn give(&self, bytes: u64) {
        let _ = self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_sub(bytes))
            });
    }

    fn room(&self) -> Result<u64> {
        Ok(machine_bytes()?.saturating_sub(self.held()))
    }
}

/// The source every storage of this process opened without one shares.
pub fn machine() -> Arc<dyn Source> {
    static MACHINE: OnceLock<Arc<Machine>> = OnceLock::new();
    let m: Arc<Machine> = MACHINE.get_or_init(|| Arc::new(Machine::new())).clone();
    m
}

/// A source of a stated room, `limit` bytes, counting what it holds: for a use given its room by
/// its caller (a test's, a fixed bound of the caller's own) rather than the machine's or the
/// process's.
pub struct Capped {
    limit: u64,
    held: AtomicU64,
}

impl Capped {
    /// A source of `limit` bytes with nothing held.
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            held: AtomicU64::new(0),
        }
    }

    /// The bytes held now.
    pub fn held(&self) -> u64 {
        self.held.load(Ordering::Acquire)
    }
}

impl Source for Capped {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        let limit = self.limit;
        self.held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes).filter(|after| *after <= limit)
            })
            .map(|_| ())
            .map_err(|held| {
                LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                    what,
                    asked: bytes,
                    held,
                    limit,
                }))
            })
    }

    fn give(&self, bytes: u64) {
        let _ = self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_sub(bytes))
            });
    }

    fn room(&self) -> Result<u64> {
        Ok(self.limit.saturating_sub(self.held()))
    }
}

/// A source of `limit` bytes of its own.
pub fn capped(limit: u64) -> Arc<dyn Source> {
    let c: Arc<Capped> = Arc::new(Capped::new(limit));
    c
}

type ReclaimCallback = Arc<dyn Fn() -> u64 + Send + Sync>;

#[derive(Default)]
struct ReclaimRegistry {
    next_id: u64,
    entries: Vec<(u64, ReclaimCallback)>,
}

fn reclaim_registry() -> &'static std::sync::Mutex<ReclaimRegistry> {
    static REGISTRY: std::sync::OnceLock<std::sync::Mutex<ReclaimRegistry>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(ReclaimRegistry::default()))
}

/// Deregisters an idle-credit reclaimer callback at most once (explicitly or on drop).
pub struct ReclaimGuard {
    id: u64,
    active: std::sync::atomic::AtomicBool,
}

impl ReclaimGuard {
    /// Deregisters this callback immediately if still active.
    pub fn unregister(&self) {
        if self.active.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let mut reg = reclaim_registry()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pos) = reg.entries.iter().position(|(id, _)| *id == self.id) {
                reg.entries.swap_remove(pos);
            }
        }
    }
}

impl Drop for ReclaimGuard {
    fn drop(&mut self) {
        self.unregister();
    }
}

/// Registers an idle-credit reclaimer invoked outside `Pool::growing`, `Pool::empty`, frame
/// latches, `BudgetShard`, `Waiters::told`, and the reclaimer registry lock when any consumer hits
/// tight memory room (`docs/design/engine.md`, §16.4).
///
/// Callbacks must acquire only their own budget shard locks (one at a time, dropped before calling
/// [`Source::give`]) and return the bytes reclaimed.
pub fn register_reclaimer(cb: Arc<dyn Fn() -> u64 + Send + Sync>) -> ReclaimGuard {
    let mut reg = reclaim_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let id = reg.next_id;
    reg.next_id = reg.next_id.wrapping_add(1);
    reg.entries.push((id, cb));
    ReclaimGuard {
        id,
        active: std::sync::atomic::AtomicBool::new(true),
    }
}

/// Invokes every registered idle-credit reclaimer outside the registry lock and returns the total
/// bytes reclaimed across all registered budgets.
pub fn reclaim_idle_credits() -> u64 {
    let callbacks: Vec<ReclaimCallback> = {
        let reg = reclaim_registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Drain in reverse registration order (LIFO) so child pools (e.g. `Lz4ScratchInner`
        // backed by `HierarchicalBudget::credit_source()`) return idle credits to their parent
        // budget BEFORE that parent drains upstream to the root `Source`.
        reg.entries
            .iter()
            .rev()
            .map(|(_, cb)| Arc::clone(cb))
            .collect()
    };
    callbacks
        .into_iter()
        .fold(0u64, |sum, cb| sum.saturating_add(cb()))
}

#[derive(Default)]
struct PressureRegistry {
    next_id: u64,
    entries: Vec<(u64, usize, ReclaimCallback)>,
}

fn pressure_registry() -> &'static std::sync::Mutex<PressureRegistry> {
    static REGISTRY: std::sync::OnceLock<std::sync::Mutex<PressureRegistry>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(PressureRegistry::default()))
}

/// Stable pointer identity of a shared [`Source`] handle (zero `unsafe`).
#[inline]
fn source_key(source: &dyn Source) -> usize {
    (source as *const dyn Source).cast::<()>() as usize
}

/// Deregisters a source-scoped pressure evictor at most once (explicitly or on drop).
pub(crate) struct PressureGuard {
    id: u64,
    active: std::sync::atomic::AtomicBool,
}

impl Drop for PressureGuard {
    fn drop(&mut self) {
        if self.active.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let mut reg = pressure_registry()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pos) = reg.entries.iter().position(|(id, _, _)| *id == self.id) {
                reg.entries.swap_remove(pos);
            }
        }
    }
}

/// Registers a callback that evicts discretionary caches (e.g. auto-rented columnar copies)
/// strictly when foreground allocations against `source` hit [`LimboError::MemoryBudget`].
pub(crate) fn register_pressure_evictor(
    source: &dyn Source,
    cb: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> PressureGuard {
    let key = source_key(source);
    let mut reg = pressure_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let id = reg.next_id;
    reg.next_id = reg.next_id.wrapping_add(1);
    reg.entries.push((id, key, cb));
    PressureGuard {
        id,
        active: std::sync::atomic::AtomicBool::new(true),
    }
}

/// Invokes pressure evictors registered for `source` outside the registry lock and returns the
/// total bytes released back to `source`.
pub(crate) fn reclaim_pressure_for(source: &dyn Source) -> u64 {
    let key = source_key(source);
    let callbacks: Vec<ReclaimCallback> = {
        let reg = pressure_registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.entries
            .iter()
            .rev()
            .filter(|(_, entry_key, _)| *entry_key == key)
            .map(|(_, _, cb)| Arc::clone(cb))
            .collect()
    };
    callbacks
        .into_iter()
        .fold(0u64, |sum, cb| sum.saturating_add(cb()))
}

static WAITING_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// RAII guard marking an active caller waiting for memory room (such as
/// `amphora::memory::Budget::take_until`). While at least one guard is live, [`has_waiters`]
/// returns `true` so sharded version budgets return freed shard slack directly to [`Source::give`]
/// instead of retaining it as idle credit.
pub struct WaiterGuard {
    counted: bool,
}

/// Increments the process-wide memory waiter count (`Ordering::SeqCst`) until the returned
/// [`WaiterGuard`] drops. Callers must enter this guard BEFORE running their off-lock
/// [`reclaim_idle_credits`] check so concurrent releases either precede that reclaim or observe
/// [`has_waiters`] as `true` under their shard lock.
pub fn enter_waiter() -> WaiterGuard {
    let counted = WAITING_COUNT
        .try_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |n| n.checked_add(1),
        )
        .is_ok();
    WaiterGuard { counted }
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if self.counted {
            let _ = WAITING_COUNT.try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            );
        }
    }
}

/// Returns `true` when at least one caller is waiting for memory room (`Ordering::SeqCst`).
pub fn has_waiters() -> bool {
    WAITING_COUNT.load(std::sync::atomic::Ordering::SeqCst) > 0
}

/// Serializes unit tests that touch process-wide memory statics (`WAITING_COUNT` or the
/// idle-credit reclaim `REGISTRY`) or assert exact budget/source balances sensitive to concurrent
/// waiters or global reclaim sweeps.
#[cfg(test)]
pub(crate) fn test_global_memory_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The machine's physical memory in bytes, queried once from the OS (`sysconf` on Unix,
/// `GlobalMemoryStatusEx` on Windows) and cached in an `AtomicU64` (`0` = uncached) so hot-path
/// memory-budget checks never invoke kernel `sysctl` syscalls while transient OS query failures
/// are never cached.
pub fn machine_bytes() -> Result<u64> {
    static CACHED_MACHINE_BYTES: AtomicU64 = AtomicU64::new(0);
    machine_bytes_with(&CACHED_MACHINE_BYTES, query_machine_bytes)
}

fn machine_bytes_with(cache: &AtomicU64, query: impl FnOnce() -> Result<u64>) -> Result<u64> {
    let cached = cache.load(Ordering::Acquire);
    if cached != 0 {
        return Ok(cached);
    }
    let queried = query()?;
    if queried == 0 {
        return Err(LimboError::InternalError(
            "versioned storage: the system reported zero physical memory".into(),
        ));
    }
    match cache.compare_exchange(0, queried, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => Ok(queried),
        Err(existing) => Ok(existing),
    }
}

/// Queries the machine's physical memory in bytes: its pages times their size.
#[cfg(unix)]
#[expect(
    unsafe_code,
    reason = "sysconf is libc's; CLAUDE.md §12 names this file"
)]
fn query_machine_bytes() -> Result<u64> {
    // SAFETY: sysconf reads a system value by name; it takes no pointer and touches no memory of
    // ours. A name the system doesn't know returns -1, which the conversion below refuses.
    let (pages, size) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let pages = u64::try_from(pages).ok();
    let size = u64::try_from(size).ok();
    pages
        .zip(size)
        .and_then(|(p, s)| p.checked_mul(s))
        .filter(|&n| n > 0)
        .ok_or_else(|| {
            LimboError::InternalError(
                "versioned storage: the system doesn't say its memory (sysconf)".into(),
            )
        })
}

/// Queries the machine's physical memory in bytes.
#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "GlobalMemoryStatusEx is Win32's; CLAUDE.md §12 names this file"
)]
fn query_machine_bytes() -> Result<u64> {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};
    let mut status = MEMORYSTATUSEX {
        dwLength: u32::try_from(std::mem::size_of::<MEMORYSTATUSEX>())
            .map_err(|_| LimboError::IntegerOverflow)?,
        dwMemoryLoad: 0,
        ullTotalPhys: 0,
        ullAvailPhys: 0,
        ullTotalPageFile: 0,
        ullAvailPageFile: 0,
        ullTotalVirtual: 0,
        ullAvailVirtual: 0,
        ullAvailExtendedVirtual: 0,
    };
    // SAFETY: `status` is a live MEMORYSTATUSEX whose dwLength is its size, as the call requires;
    // the call writes only within it and keeps no pointer to it.
    let ok = unsafe { GlobalMemoryStatusEx(&mut status) };
    if ok == 0 || status.ullTotalPhys == 0 {
        return Err(LimboError::InternalError(
            "versioned storage: the system doesn't say its memory (GlobalMemoryStatusEx)".into(),
        ));
    }
    Ok(status.ullTotalPhys)
}

/// Neither Unix nor Windows: the shell gives the budget.
#[cfg(not(any(unix, windows)))]
fn query_machine_bytes() -> Result<u64> {
    Err(LimboError::InvalidArgument(format!(
        "versioned storage: the machine's memory isn't known on {}; give a budget (ConnectOpts::with_memory_budget)",
        std::env::consts::OS
    )))
}

/// The host kernel's virtual memory page size in bytes, queried at runtime
/// (`sysconf(_SC_PAGESIZE)` on Unix, `GetSystemInfo().dwPageSize` on Windows).
///
/// Caches only a validated positive power-of-two value returned by the OS (`0` means uncached),
/// so a transient OS query failure is never cached and will be retried on subsequent calls.
/// Returns `None` if the OS query fails, returns an invalid value, or is unsupported on this target.
pub fn os_page_size() -> Option<usize> {
    static CACHED_OS_PAGE_SIZE: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);
    os_page_size_with(&CACHED_OS_PAGE_SIZE, query_os_page_size)
}

fn os_page_size_with(
    cache: &std::sync::atomic::AtomicUsize,
    query: impl FnOnce() -> Option<usize>,
) -> Option<usize> {
    let cached = cache.load(std::sync::atomic::Ordering::Acquire);
    if cached != 0 {
        return Some(cached);
    }
    let queried = query().filter(|&n| n.is_power_of_two())?;
    match cache.compare_exchange(
        0,
        queried,
        std::sync::atomic::Ordering::AcqRel,
        std::sync::atomic::Ordering::Acquire,
    ) {
        Ok(_) => Some(queried),
        Err(existing) => Some(existing),
    }
}

#[cfg(unix)]
#[expect(
    unsafe_code,
    reason = "sysconf is libc's; CLAUDE.md §12 names this file"
)]
fn query_os_page_size() -> Option<usize> {
    // SAFETY: sysconf reads a process-invariant system constant by name; it takes no pointer and
    // touches no memory of ours. Values <= 0 or non-powers-of-two return None.
    let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(raw).ok().filter(|&n| n.is_power_of_two())
}

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "GetSystemInfo is Win32's; CLAUDE.md §12 names this file"
)]
fn query_os_page_size() -> Option<usize> {
    use windows_sys::Win32::System::SystemInformation::{GetSystemInfo, SYSTEM_INFO};
    // SAFETY: SYSTEM_INFO is a plain output-only Win32 struct, fully initialized by
    // GetSystemInfo before `dwPageSize` is read.
    let mut info = unsafe { std::mem::zeroed::<SYSTEM_INFO>() };
    // SAFETY: `info` points to live writable storage of the required size.
    unsafe { GetSystemInfo(&raw mut info) };
    usize::try_from(info.dwPageSize)
        .ok()
        .filter(|&n| n.is_power_of_two())
}

#[cfg(not(any(unix, windows)))]
fn query_os_page_size() -> Option<usize> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T-NS.2.10: take from the machine's source up to its memory, past it, and give back.
    /// Expect: the machine's memory read; a take within it held, one past what is left refused
    /// typed naming the use, and what is given back taken again (no share picked).
    #[test]
    fn ns2_the_machines_source_grants_what_the_storages_leave() {
        let machine = machine_bytes();
        assert!(matches!(machine, Ok(n) if n > 0));
        let total = machine.unwrap_or(0);
        let source = Machine::new();
        source.take("a test's frames", total / 2).unwrap();
        assert_eq!(source.held(), total / 2);
        let refused = source.take("a test's versions", total - total / 2 + 1);
        assert!(
            matches!(&refused, Err(LimboError::MemoryBudget(full)) if full.what == "a test's versions")
        );
        source.give(total / 2);
        assert_eq!(source.held(), 0);
        source.take("a test's versions", total).unwrap();
        source.give(total);
    }

    /// AC-MB.1.1: `machine_bytes()` caches a validated positive physical memory size so repeated
    /// budget checks avoid kernel syscalls, while never caching errors or zero results.
    #[test]
    fn machine_bytes_caches_positive_result_and_never_caches_error() {
        let cache = AtomicU64::new(0);
        assert!(
            machine_bytes_with(&cache, || Err(LimboError::InternalError("fail".into()))).is_err()
        );
        assert_eq!(cache.load(Ordering::Acquire), 0);
        assert!(machine_bytes_with(&cache, || Ok(0)).is_err());
        assert_eq!(cache.load(Ordering::Acquire), 0);
        assert_eq!(
            machine_bytes_with(&cache, || Ok(64 * 1024 * 1024)).unwrap(),
            64 * 1024 * 1024
        );
        let mut called_again = false;
        let cached = machine_bytes_with(&cache, || {
            called_again = true;
            Ok(128 * 1024 * 1024)
        })
        .unwrap();
        assert_eq!(cached, 64 * 1024 * 1024);
        assert!(!called_again);
    }

    /// G1: `os_page_size()` returns the runtime host page size as a positive power of two.
    #[test]
    fn g1_os_page_size_is_a_positive_power_of_two() {
        let page_size = os_page_size().expect("supported host must report OS page size");
        assert!(page_size > 0);
        assert!(
            page_size.is_power_of_two(),
            "OS page size must be a power of two, got {page_size}"
        );
        assert_eq!(
            os_page_size(),
            Some(page_size),
            "os_page_size must be stable across calls"
        );
        #[cfg(unix)]
        {
            let expected = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap();
            assert_eq!(page_size, expected);
        }
        #[cfg(target_os = "macos")]
        {
            #[cfg(target_arch = "aarch64")]
            assert_eq!(page_size, 16384);
        }
    }

    /// G1 + no-picked-constants: failed or invalid OS page-size queries return `None`, never
    /// cache a hardcoded fallback (such as 4096), and retry until the OS reports a valid
    /// positive power-of-two page size.
    #[test]
    fn g1_os_page_size_never_caches_fallback_on_query_failure() {
        let cache = std::sync::atomic::AtomicUsize::new(0);

        assert_eq!(os_page_size_with(&cache, || None), None);
        assert_eq!(cache.load(std::sync::atomic::Ordering::Acquire), 0);

        assert_eq!(os_page_size_with(&cache, || Some(0)), None);
        assert_eq!(cache.load(std::sync::atomic::Ordering::Acquire), 0);

        assert_eq!(os_page_size_with(&cache, || Some(12345)), None);
        assert_eq!(cache.load(std::sync::atomic::Ordering::Acquire), 0);

        assert_eq!(os_page_size_with(&cache, || Some(16384)), Some(16384));
        assert_eq!(cache.load(std::sync::atomic::Ordering::Acquire), 16384);

        let mut called_after_cache = false;
        let cached = os_page_size_with(&cache, || {
            called_after_cache = true;
            None
        });
        assert_eq!(cached, Some(16384));
        assert!(
            !called_after_cache,
            "validated OS page size must be served from cache without re-querying"
        );
    }

    /// W4-C3 R2 (`parked-waiter`): nested `enter_waiter()` RAII guards accurately track active
    /// memory waiters and drop back to `false` once all guards leave scope.
    #[test]
    fn w4_c3_r2_waiter_guard_raii_tracks_nested_waiters() {
        let _global = test_global_memory_lock();
        assert!(!has_waiters());
        let g1 = enter_waiter();
        assert!(has_waiters());
        let g2 = enter_waiter();
        assert!(has_waiters());
        drop(g1);
        assert!(has_waiters());
        drop(g2);
        assert!(!has_waiters());
        let before = WAITING_COUNT.load(std::sync::atomic::Ordering::SeqCst);
        let g3 = enter_waiter();
        assert_eq!(
            WAITING_COUNT.load(std::sync::atomic::Ordering::SeqCst),
            before + 1
        );
        drop(g3);
        assert_eq!(
            WAITING_COUNT.load(std::sync::atomic::Ordering::SeqCst),
            before
        );
        assert!(!has_waiters());
    }
}
