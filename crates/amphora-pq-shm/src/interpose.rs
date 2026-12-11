//! Drop-in Unix socket interposer (`DYLD_INSERT_LIBRARIES` on macOS via `__DATA,__interpose`;
//! `LD_PRELOAD` on Linux via `dlsym(RTLD_NEXT, ...)`).
//!
//! Architecture:
//! - Lock-free 2-level fd table (`4096 x 256 = 1,048,576` fds, derived from POSIX `NR_OPEN`,
//!   128-byte cache-line-aligned per-fd slots) -> zero global lock, zero false sharing between
//!   `pgbench` worker threads, and ~1 ns lookup cost for non-SHM fds.
//! - On `connect(fd, AF_UNIX .s.PGSQL.<port>)`, attempts the `HRTSHM01` handshake on `<path>.shm`
//!   (or `AMPHORA_PG_SHM` override). On success, `dup2(ctrl_fd, fd)` keeps `fd` as a real OS
//!   doorbell socket while registering the SHM mapping in the fd table. On any failure, falls
//!   through transparently to the real OS `connect()`.
//! - Services all-SHM `poll()`/`ppoll()`/`select()` calls entirely in user space with adaptive
//!   look-while-paying spinning before falling back to OS `poll()` on the doorbell fds.
#![cfg(unix)]
#![allow(unsafe_code)]

use std::cell::Cell;
use std::ffi::{OsStr, c_int, c_void};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicPtr, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use libc::{
    fd_set, iovec, msghdr, nfds_t, pollfd, sigset_t, size_t, sockaddr, socklen_t, ssize_t,
    timespec, timeval,
};

use crate::adaptive::{Costs, Spending, Wait};
use crate::clock::host_clock_ns;
#[cfg(test)]
use crate::discovery::resolve_candidates;
use crate::discovery::{
    CandidateTrust, ConnectTarget, PG_SSL_REQUEST, ShmCandidate, ShmEnvConfig, parse_ipv4_loopback,
    parse_ipv6_loopback, resolve_typed_candidates,
};
use crate::layout::{RingSide, ShmError};
use crate::os_unix;
use crate::real_unix;
use crate::stream::{ParkDir, ParkGuard, ShmCore, ShmRxState, ShmTxState, verify_shm_header};
use crate::wait_mux::ExtPollerGuard;

/// Format: 256 descriptors per leaf page (`1 << 8`), 4096 directory entries (`1 << 12`) covering
/// `1,048,576` fds (Linux `NR_OPEN` / macOS max open files) with zero upfront heap allocation.
const LEAF_SHIFT: usize = 8;
const LEAF_SIZE: usize = 1 << LEAF_SHIFT;
const LEAF_MASK: usize = LEAF_SIZE - 1;
const DIR_SIZE: usize = 4096;
const MAX_TRACKED_FDS: usize = DIR_SIZE * LEAF_SIZE;

/// Stack inline watch limit for `poll`/`select` (larger sets spill cleanly to `Vec`).
const INLINE_WATCHES: usize = 64;

/// Entry stored in the lock-free per-fd table.
#[derive(Clone)]
enum FdEntry {
    Connected(Arc<ShmFdConn>),
    Pending(Arc<PendingConnect>),
}

impl FdEntry {
    #[inline]
    fn owner_pid(&self) -> libc::pid_t {
        match self {
            Self::Connected(c) => c.owner_pid,
            Self::Pending(p) => p.owner_pid,
        }
    }

    #[inline]
    fn fork_gen(&self) -> u64 {
        match self {
            Self::Connected(c) => c.fork_gen,
            Self::Pending(p) => p.fork_gen,
        }
    }
}

/// Cache-line-aligned per-fd holder eliminating false sharing across concurrent client threads.
#[repr(align(128))]
struct FdSlot {
    /// Lock-free generation tag (`0` when empty; `entry.fork_gen()` when occupied) so passthrough
    /// lookups and forked-child `close(2)` never acquire `lock` or touch the allocator.
    owner_gen: AtomicU64,
    /// Lightweight per-fd spin guard protecting only the `Option<FdEntry>` pointer swap.
    /// Never held across any I/O or blocking syscall.
    lock: AtomicBool,
    entry: std::cell::UnsafeCell<Option<FdEntry>>,
}

// SAFETY: `entry` is accessed exclusively while holding `lock`.
unsafe impl Sync for FdSlot {}

impl FdSlot {
    fn new() -> Self {
        Self {
            owner_gen: AtomicU64::new(0),
            lock: AtomicBool::new(false),
            entry: std::cell::UnsafeCell::new(None),
        }
    }

    #[inline]
    fn acquire(&self) {
        while self
            .lock
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::hint::spin_loop();
        }
    }

    #[inline]
    fn release(&self) {
        self.lock.store(false, Ordering::Release);
    }

    #[inline]
    fn get_cloned(&self) -> Option<FdEntry> {
        if self.owner_gen.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.acquire();
        // SAFETY: `self.lock` guarantees exclusive access to `self.entry`.
        let out = unsafe { (*self.entry.get()).clone() };
        self.release();
        out
    }

    #[inline]
    fn is_occupied_for_gen(&self, expected_gen: u64) -> bool {
        self.owner_gen.load(Ordering::Acquire) == expected_gen
    }

    fn replace(&self, next: Option<FdEntry>) -> Option<FdEntry> {
        let next_gen = next.as_ref().map_or(0, FdEntry::fork_gen);
        self.acquire();
        // SAFETY: `self.lock` guarantees exclusive access to `self.entry`.
        let prev = unsafe { std::mem::replace(&mut *self.entry.get(), next) };
        self.owner_gen.store(next_gen, Ordering::Release);
        self.release();
        prev
    }
}

struct LeafPage {
    slots: [AtomicPtr<FdSlot>; LEAF_SIZE],
}

impl LeafPage {
    fn new_boxed() -> *mut Self {
        let slots = [const { AtomicPtr::new(std::ptr::null_mut()) }; LEAF_SIZE];
        Box::into_raw(Box::new(Self { slots }))
    }
}

static FD_DIR: [AtomicPtr<LeafPage>; DIR_SIZE] =
    [const { AtomicPtr::new(std::ptr::null_mut()) }; DIR_SIZE];

static UPGRADE_COUNT: AtomicU64 = AtomicU64::new(0);
static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);
static FORK_GENERATION: AtomicU64 = AtomicU64::new(1);

extern "C" fn after_fork_child() {
    FORK_GENERATION.fetch_add(1, Ordering::Relaxed);
}

fn ensure_atfork_registered() {
    static ONCE: OnceLock<()> = OnceLock::new();
    let _ = ONCE.get_or_init(|| {
        // SAFETY: `after_fork_child` only performs an async-signal-safe atomic increment.
        let _ = unsafe { libc::pthread_atfork(None, None, Some(after_fork_child)) };
    });
}

#[inline]
fn current_fork_gen() -> u64 {
    FORK_GENERATION.load(Ordering::Relaxed)
}

#[inline]
fn current_pid() -> libc::pid_t {
    // SAFETY: `getpid(2)` is always safe and async-signal-safe.
    unsafe { libc::getpid() }
}

/// Snapshot of a caller's original `sockaddr` saved across upgrades/pending handshakes so
/// `getpeername(2)` / `getsockname(2)` and fallback `connect(2)` keep the exact target endpoint.
#[derive(Clone, Copy)]
struct SavedSockAddr {
    bytes: [u8; std::mem::size_of::<libc::sockaddr_storage>()],
    len: socklen_t,
}

impl SavedSockAddr {
    unsafe fn from_raw(addr: *const sockaddr, addrlen: socklen_t) -> Option<Self> {
        if addr.is_null() {
            return None;
        }
        let len_usize = usize::try_from(addrlen).ok()?;
        if len_usize == 0 || len_usize > std::mem::size_of::<libc::sockaddr_storage>() {
            return None;
        }
        let mut bytes = [0u8; std::mem::size_of::<libc::sockaddr_storage>()];
        // SAFETY: caller guarantees `addr` is readable for `len_usize` bytes; `bytes` holds at
        // least `len_usize` bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(addr.cast::<u8>(), bytes.as_mut_ptr(), len_usize);
        }
        Some(Self {
            bytes,
            len: addrlen,
        })
    }

    fn as_sockaddr_ptr(&self) -> *const sockaddr {
        self.bytes.as_ptr().cast::<sockaddr>()
    }

    fn family(&self) -> Option<c_int> {
        if usize::try_from(self.len).unwrap_or(0) < std::mem::size_of::<libc::sa_family_t>() {
            return None;
        }
        // SAFETY: `bytes` is zero-initialized and at least `size_of::<sa_family_t>()` bytes.
        let sa = unsafe { &*self.as_sockaddr_ptr() };
        Some(i32::from(sa.sa_family))
    }

    unsafe fn copy_to(&self, dst: *mut sockaddr, dst_len: *mut socklen_t) -> c_int {
        if dst.is_null() || dst_len.is_null() {
            set_errno(libc::EFAULT);
            return -1;
        }
        // SAFETY: caller passed writable `dst_len` holding available buffer capacity.
        let avail = usize::try_from(unsafe { *dst_len }).unwrap_or(0);
        let full = usize::try_from(self.len).unwrap_or(0);
        let to_copy = avail.min(full);
        if to_copy > 0 {
            // SAFETY: `dst` has at least `to_copy` writable bytes and `self.bytes` has `to_copy`.
            unsafe {
                std::ptr::copy_nonoverlapping(self.bytes.as_ptr(), dst.cast::<u8>(), to_copy);
            }
        }
        // SAFETY: POSIX `getpeername`/`getsockname` writes the untruncated address length.
        unsafe { *dst_len = self.len };
        0
    }
}

/// Returns cumulative SHM auto-upgrades performed by the interposer in this process.
#[must_use]
pub fn upgrade_count() -> u64 {
    UPGRADE_COUNT.load(Ordering::Relaxed)
}

#[inline]
fn fd_indices(fd: RawFd) -> Option<(usize, usize)> {
    let idx = usize::try_from(fd).ok()?;
    if idx >= MAX_TRACKED_FDS {
        return None;
    }
    Some((idx >> LEAF_SHIFT, idx & LEAF_MASK))
}

#[inline]
fn lookup_slot(fd: RawFd) -> Option<&'static FdSlot> {
    let (dir_idx, leaf_idx) = fd_indices(fd)?;
    let page_ptr = FD_DIR.get(dir_idx)?.load(Ordering::Acquire);
    if page_ptr.is_null() {
        return None;
    }
    // SAFETY: leaf pages installed in `FD_DIR` live for the remainder of the process.
    let page = unsafe { &*page_ptr };
    let slot_ptr = page.slots.get(leaf_idx)?.load(Ordering::Acquire);
    if slot_ptr.is_null() {
        return None;
    }
    // SAFETY: `FdSlot` allocations installed in `LeafPage` live for the remainder of the process.
    Some(unsafe { &*slot_ptr })
}

enum LookupEntry {
    None,
    Entry(FdEntry),
    /// Inherited parent SHM descriptor still open inside a forked child process.
    ForeignChild,
}

#[inline]
fn lookup_entry(fd: RawFd) -> LookupEntry {
    let Some(slot) = lookup_slot(fd) else {
        return LookupEntry::None;
    };
    let Some(entry) = slot.get_cloned() else {
        return LookupEntry::None;
    };
    if entry.fork_gen() == current_fork_gen() {
        return LookupEntry::Entry(entry);
    }
    // Slow path (only inside a forked child): check whether `fd` was recycled after `closefrom`.
    if let FdEntry::Connected(ref conn) = entry
        && let Some(saved_id) = conn.doorbell_dev_ino
        && os_unix::fd_dev_ino(fd) != Some(saved_id)
    {
        let _ = slot.replace(None);
        return LookupEntry::None;
    }
    LookupEntry::ForeignChild
}

#[inline]
fn lookup_conn(fd: RawFd) -> Option<Arc<ShmFdConn>> {
    match lookup_entry(fd) {
        LookupEntry::Entry(FdEntry::Connected(c)) => Some(c),
        _ => None,
    }
}

fn get_or_alloc_slot(fd: RawFd) -> Option<&'static FdSlot> {
    let (dir_idx, leaf_idx) = fd_indices(fd)?;
    let dir_entry = FD_DIR.get(dir_idx)?;
    let mut page_ptr = dir_entry.load(Ordering::Acquire);
    if page_ptr.is_null() {
        let fresh = LeafPage::new_boxed();
        match dir_entry.compare_exchange(
            std::ptr::null_mut(),
            fresh,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => page_ptr = fresh,
            Err(existing) => {
                // SAFETY: `fresh` was never published; reclaim it immediately.
                drop(unsafe { Box::from_raw(fresh) });
                page_ptr = existing;
            }
        }
    }
    // SAFETY: `page_ptr` is non-null and permanently published in `FD_DIR`.
    let page = unsafe { &*page_ptr };
    let slot_entry = page.slots.get(leaf_idx)?;
    let mut slot_ptr = slot_entry.load(Ordering::Acquire);
    if slot_ptr.is_null() {
        let fresh = Box::into_raw(Box::new(FdSlot::new()));
        match slot_entry.compare_exchange(
            std::ptr::null_mut(),
            fresh,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => slot_ptr = fresh,
            Err(existing) => {
                // SAFETY: `fresh` was never published; reclaim it immediately.
                drop(unsafe { Box::from_raw(fresh) });
                slot_ptr = existing;
            }
        }
    }
    // SAFETY: `slot_ptr` is non-null and permanently published in `LeafPage`.
    Some(unsafe { &*slot_ptr })
}

fn register_entry(fd: RawFd, entry: FdEntry) -> Option<FdEntry> {
    ensure_atfork_registered();
    get_or_alloc_slot(fd).and_then(|slot| slot.replace(Some(entry)))
}

fn remove_entry(fd: RawFd) -> Option<FdEntry> {
    lookup_slot(fd).and_then(|slot| slot.replace(None))
}

/// Shared connection state stored behind an `Arc` in the lock-free fd table.
///
/// `core` provides lock-free atomic readiness checks and Dekker parking flags; `tx` and `rx`
/// serialize their independent SPSC rings separately so full-duplex blocking `recv` and concurrent
/// `send` never block each other; `costs` is only locked for nanoseconds outside waits.
#[repr(align(128))]
struct ShmFdConn {
    conn_id: u64,
    owner_pid: libc::pid_t,
    fork_gen: u64,
    doorbell_dev_ino: Option<(u64, u64)>,
    orig_peer: Option<SavedSockAddr>,
    ssl_probed: AtomicBool,
    core: ShmCore,
    tx: Mutex<ShmTxState>,
    rx: Mutex<ShmRxState>,
    costs: Mutex<Costs>,
}

impl ShmFdConn {
    fn new(
        core: ShmCore,
        orig_peer: Option<SavedSockAddr>,
        is_loopback_tcp: bool,
        doorbell_dev_ino: Option<(u64, u64)>,
    ) -> Self {
        Self {
            conn_id: NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed),
            owner_pid: current_pid(),
            fork_gen: current_fork_gen(),
            doorbell_dev_ino,
            orig_peer,
            ssl_probed: AtomicBool::new(!is_loopback_tcp),
            core,
            tx: Mutex::new(ShmTxState::new()),
            rx: Mutex::new(ShmRxState::new()),
            costs: Mutex::new(Costs::new()),
        }
    }

    fn lock_tx(&self) -> std::sync::MutexGuard<'_, ShmTxState> {
        match self.tx.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_rx(&self) -> std::sync::MutexGuard<'_, ShmRxState> {
        match self.rx.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_costs(&self) -> std::sync::MutexGuard<'_, Costs> {
        match self.costs.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn close_if_last(conn: Arc<Self>, fd: RawFd) {
        if current_pid() != conn.owner_pid {
            return;
        }
        if Arc::strong_count(&conn) == 1 {
            conn.core.close_with_fd(fd);
        }
    }
}

fn close_replaced_entry(prev: FdEntry, fd: RawFd) {
    if let FdEntry::Connected(conn) = prev {
        ShmFdConn::close_if_last(conn, fd);
    }
}

#[derive(Clone)]
enum PendingResult {
    Promoted(Arc<ShmFdConn>),
    FallbackConnected,
    FallbackInProgress,
    Failed(c_int),
}

struct PendingState {
    handshake: Option<os_unix::NonBlockingHandshake>,
    active_shm_path: Option<PathBuf>,
    target_desc: Option<String>,
    remaining_candidates: Vec<ShmCandidate>,
    next_candidate: usize,
    expected_tcp_port: Option<u16>,
    finished: Option<PendingResult>,
}

/// Non-blocking `EINPROGRESS` SHM upgrade state machine driven by the caller's `poll` / `select` /
/// `kevent` / `epoll` loop, honoring arbitrary `connect_timeout` deadlines.
struct PendingConnect {
    owner_pid: libc::pid_t,
    fork_gen: u64,
    orig_addr: SavedSockAddr,
    is_loopback_tcp: bool,
    orig_fd_flags: c_int,
    nonblocking: AtomicBool,
    ctrl_fd_cache: AtomicI32,
    ctrl_connecting_cache: AtomicBool,
    state: Mutex<PendingState>,
}

impl PendingConnect {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, PendingState> {
        match self.state.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    #[inline]
    fn ctrl_fd(&self) -> RawFd {
        self.ctrl_fd_cache.load(Ordering::Acquire)
    }

    #[inline]
    fn is_ctrl_connecting(&self) -> bool {
        self.ctrl_connecting_cache.load(Ordering::Acquire)
    }

    fn take_failed_errno(&self) -> Option<c_int> {
        let mut st = self.lock_state();
        if let Some(PendingResult::Failed(err)) = st.finished {
            st.finished = Some(PendingResult::Failed(0));
            return Some(err);
        }
        None
    }

    /// Advances the pending SHM handshake without blocking. Returns `None` while still waiting
    /// on the server, or `Some(PendingResult)` once promoted to SHM or fallen back to real OS `connect`.
    fn try_advance(&self, fd: RawFd) -> Option<PendingResult> {
        let mut st = self.lock_state();
        if let Some(ref res) = st.finished {
            return Some(res.clone());
        }
        loop {
            if let Some(hs) = st.handshake.as_mut() {
                match hs.poll_step() {
                    Ok(None) => {
                        self.ctrl_connecting_cache
                            .store(hs.is_ctrl_connecting(), Ordering::Release);
                        return None;
                    }
                    Ok(Some((mapping, ctrl, ring_bytes))) => {
                        if verify_shm_header(&mapping, ring_bytes).is_ok() {
                            // SAFETY: `ctrl` and `fd` are both valid open descriptors.
                            let dup_rc = unsafe { real_unix::dup2(ctrl.as_raw_fd(), fd) };
                            drop(ctrl);
                            if dup_rc >= 0 {
                                if self.orig_fd_flags >= 0
                                    && (self.orig_fd_flags & libc::FD_CLOEXEC) != 0
                                {
                                    // SAFETY: restoring `FD_CLOEXEC` cleared by POSIX `dup2`.
                                    let _ = unsafe {
                                        real_unix::fcntl_int(fd, libc::F_SETFD, libc::FD_CLOEXEC)
                                    };
                                }
                                let dev_ino = os_unix::fd_dev_ino(fd);
                                let saved_peer = if self.is_loopback_tcp {
                                    Some(self.orig_addr)
                                } else {
                                    None
                                };
                                let core = ShmCore::new(
                                    mapping,
                                    os_unix::WakeChannel::from_borrowed(fd),
                                    RingSide::Peer,
                                    ring_bytes,
                                    self.nonblocking.load(Ordering::Acquire),
                                );
                                let conn = Arc::new(ShmFdConn::new(
                                    core,
                                    saved_peer,
                                    self.is_loopback_tcp,
                                    dev_ino,
                                ));
                                let _ = register_entry(fd, FdEntry::Connected(Arc::clone(&conn)));
                                UPGRADE_COUNT.fetch_add(1, Ordering::Relaxed);
                                if debug_log_enabled()
                                    && let Some(ref p) = st.active_shm_path
                                {
                                    let tdesc = st.target_desc.as_deref().unwrap_or("?");
                                    debug_log(&format!(
                                        "[amphora-pq-shm] upgraded fd={fd} ({tdesc}) -> {}\n",
                                        p.display()
                                    ));
                                }
                                st.handshake = None;
                                st.active_shm_path = None;
                                self.ctrl_fd_cache.store(-1, Ordering::Release);
                                let res = PendingResult::Promoted(conn);
                                st.finished = Some(res.clone());
                                return Some(res);
                            }
                        }
                        st.handshake = None;
                        st.active_shm_path = None;
                        self.ctrl_fd_cache.store(-1, Ordering::Release);
                    }
                    Err(err) => {
                        if debug_log_enabled()
                            && let Some(ref p) = st.active_shm_path
                        {
                            let tdesc = st.target_desc.as_deref().unwrap_or("?");
                            debug_log(&format!(
                                "[amphora-pq-shm] fallback fd={fd} ({tdesc} -> {}): {err}\n",
                                p.display()
                            ));
                        }
                        st.handshake = None;
                        st.active_shm_path = None;
                        self.ctrl_fd_cache.store(-1, Ordering::Release);
                    }
                }
            }

            if let Some(cand) = st.remaining_candidates.get(st.next_candidate).cloned() {
                st.next_candidate = st.next_candidate.saturating_add(1);
                let verify_owner = cand.trust != CandidateTrust::ExplicitPath;
                let tcp_port = if cand.trust == CandidateTrust::AmbientDefaultDir {
                    st.expected_tcp_port
                } else {
                    None
                };
                match os_unix::NonBlockingHandshake::start(&cand.path, verify_owner, tcp_port) {
                    Ok(hs) => {
                        self.ctrl_fd_cache
                            .store(hs.ctrl_fd().unwrap_or(-1), Ordering::Release);
                        self.ctrl_connecting_cache
                            .store(hs.is_ctrl_connecting(), Ordering::Release);
                        st.handshake = Some(hs);
                        st.active_shm_path = Some(cand.path);
                        continue;
                    }
                    Err(err) => {
                        if debug_log_enabled() {
                            let tdesc = st.target_desc.as_deref().unwrap_or("?");
                            debug_log(&format!(
                                "[amphora-pq-shm] fallback fd={fd} ({tdesc} -> {}): {err}\n",
                                cand.path.display()
                            ));
                        }
                        continue;
                    }
                }
            }

            // No SHM candidate succeeded: fall back cleanly to the real OS connect on untouched `fd`.
            // SAFETY: `self.orig_addr` holds the caller's original validated `sockaddr` bytes.
            let rc = unsafe {
                real_unix::connect(fd, self.orig_addr.as_sockaddr_ptr(), self.orig_addr.len)
            };
            if rc == 0 {
                let _ = remove_entry(fd);
                let res = PendingResult::FallbackConnected;
                st.finished = Some(res.clone());
                return Some(res);
            }
            let code = std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::ECONNREFUSED);
            if code == libc::EINPROGRESS || code == libc::EALREADY {
                let _ = remove_entry(fd);
                let res = PendingResult::FallbackInProgress;
                st.finished = Some(res.clone());
                return Some(res);
            }
            // Keep `Pending` entry briefly so `getsockopt(SO_ERROR)` reports the exact connect errno.
            let res = PendingResult::Failed(code);
            st.finished = Some(res.clone());
            return Some(res);
        }
    }
}

thread_local! {
    static IN_SHIM: Cell<bool> = const { Cell::new(false) };
}

struct ShimGuard;

impl ShimGuard {
    #[inline]
    fn try_enter() -> Option<Self> {
        IN_SHIM.with(|flag| {
            if flag.get() {
                None
            } else {
                flag.set(true);
                Some(Self)
            }
        })
    }
}

impl Drop for ShimGuard {
    #[inline]
    fn drop(&mut self) {
        IN_SHIM.with(|flag| flag.set(false));
    }
}

#[inline]
fn set_errno(code: c_int) {
    #[cfg(target_os = "macos")]
    // SAFETY: `__error()` returns the calling thread's valid `*mut c_int` errno slot.
    unsafe {
        *libc::__error() = code;
    }
    #[cfg(target_os = "linux")]
    // SAFETY: `__errno_location()` returns the calling thread's valid `*mut c_int` errno slot.
    unsafe {
        *libc::__errno_location() = code;
    }
}

fn debug_log_enabled() -> bool {
    std::env::var_os("AMPHORA_PG_SHM_LOG").is_some_and(|v| v != "0" && !v.is_empty())
}

fn debug_log(msg: &str) {
    if !debug_log_enabled() {
        return;
    }
    let bytes = msg.as_bytes();
    // SAFETY: writing diagnostic line to stderr (fd 2) via non-interposed `write(2)`.
    let _ = unsafe { real_unix::write(libc::STDERR_FILENO, bytes.as_ptr().cast(), bytes.len()) };
}

/// Parses an `AF_UNIX`, `AF_INET` (`127.0.0.1`), or `AF_INET6` (`::1` / `::ffff:127.0.0.1`)
/// `sockaddr` into a [`ConnectTarget`] without reading past `addrlen`.
fn parse_connect_target(addr: *const sockaddr, addrlen: socklen_t) -> Option<ConnectTarget> {
    if addr.is_null() {
        return None;
    }
    let total_len = usize::try_from(addrlen).ok()?;
    if total_len < std::mem::size_of::<libc::sa_family_t>() {
        return None;
    }
    // SAFETY: `total_len >= size_of::<sa_family_t>()` and `addr` is readable for `total_len` bytes.
    let family = i32::from(unsafe { (*addr).sa_family });
    if family == libc::AF_UNIX {
        let path_off = std::mem::offset_of!(libc::sockaddr_un, sun_path);
        if total_len <= path_off {
            return None;
        }
        let max_path_bytes = total_len
            .saturating_sub(path_off)
            .min(std::mem::size_of::<libc::sockaddr_un>().saturating_sub(path_off));
        // SAFETY: `[path_off .. path_off + max_path_bytes)` lies within caller's `addrlen` bytes.
        let raw_bytes =
            unsafe { std::slice::from_raw_parts(addr.cast::<u8>().add(path_off), max_path_bytes) };
        if raw_bytes.first() == Some(&0) {
            return None;
        }
        let nul_pos = raw_bytes
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(raw_bytes.len());
        let path_bytes = raw_bytes.get(..nul_pos)?;
        if path_bytes.is_empty() {
            return None;
        }
        return Some(ConnectTarget::UnixSocket(PathBuf::from(OsStr::from_bytes(
            path_bytes,
        ))));
    }
    if family == libc::AF_INET {
        let port_off = std::mem::offset_of!(libc::sockaddr_in, sin_port);
        let addr_off = std::mem::offset_of!(libc::sockaddr_in, sin_addr);
        let need = addr_off.checked_add(4)?.max(port_off.checked_add(2)?);
        if total_len < need {
            return None;
        }
        // SAFETY: `total_len >= need`, so both `sin_port` and `sin_addr` lie inside `addr`.
        let raw = unsafe { std::slice::from_raw_parts(addr.cast::<u8>(), total_len) };
        let port_be: [u8; 2] = raw
            .get(port_off..port_off.checked_add(2)?)?
            .try_into()
            .ok()?;
        let ip4: [u8; 4] = raw
            .get(addr_off..addr_off.checked_add(4)?)?
            .try_into()
            .ok()?;
        let port = parse_ipv4_loopback(port_be, ip4)?;
        return Some(ConnectTarget::LoopbackTcp { port });
    }
    if family == libc::AF_INET6 {
        let port_off = std::mem::offset_of!(libc::sockaddr_in6, sin6_port);
        let addr_off = std::mem::offset_of!(libc::sockaddr_in6, sin6_addr);
        let need = addr_off.checked_add(16)?.max(port_off.checked_add(2)?);
        if total_len < need {
            return None;
        }
        // SAFETY: `total_len >= need`, so both `sin6_port` and `sin6_addr` lie inside `addr`.
        let raw = unsafe { std::slice::from_raw_parts(addr.cast::<u8>(), total_len) };
        let port_be: [u8; 2] = raw
            .get(port_off..port_off.checked_add(2)?)?
            .try_into()
            .ok()?;
        let ip6: [u8; 16] = raw
            .get(addr_off..addr_off.checked_add(16)?)?
            .try_into()
            .ok()?;
        let port = parse_ipv6_loopback(port_be, ip6)?;
        return Some(ConnectTarget::LoopbackTcp { port });
    }
    None
}

fn is_stream_socket(fd: RawFd) -> bool {
    let mut sock_type: c_int = 0;
    let mut len = socklen_t::try_from(std::mem::size_of::<c_int>()).unwrap_or(4);
    // SAFETY: querying `SO_TYPE` into live local variables without modifying the socket.
    let rc = unsafe {
        real_unix::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_TYPE,
            (&raw mut sock_type).cast::<c_void>(),
            &raw mut len,
        )
    };
    rc == 0 && sock_type == libc::SOCK_STREAM
}

/// Determines the primary `--pg-shm` rendezvous path for an `AF_UNIX` connect target, or `None`
/// if this socket is not a PostgreSQL Unix socket or SHM auto-upgrade is explicitly disabled.
#[cfg(test)]
pub(crate) fn discover_shm_path(unix_path: &Path, env_override: Option<&OsStr>) -> Option<PathBuf> {
    let cfg = ShmEnvConfig::from_values(env_override, None, Vec::new());
    resolve_candidates(&ConnectTarget::UnixSocket(unix_path.to_path_buf()), &cfg)
        .into_iter()
        .next()
}

fn pg_connect_timeout_from_env() -> Option<Duration> {
    let raw = std::env::var("PGCONNECT_TIMEOUT").ok()?;
    let secs = raw.trim().parse::<u64>().ok()?;
    (secs > 0).then(|| Duration::from_secs(secs))
}

enum UpgradeOutcome {
    Connected,
    InProgress,
    Fallback,
}

fn try_upgrade_connect_blocking(
    fd: RawFd,
    cand: &ShmCandidate,
    expected_tcp_port: Option<u16>,
    orig_peer: Option<SavedSockAddr>,
    is_loopback_tcp: bool,
    orig_fd_flags: c_int,
) -> Result<(), ShmError> {
    let verify_owner = cand.trust != CandidateTrust::ExplicitPath;
    if verify_owner {
        os_unix::validate_discovered_socket_owner(&cand.path)?;
    }
    let tcp_port_check = if cand.trust == CandidateTrust::AmbientDefaultDir {
        expected_tcp_port
    } else {
        None
    };

    let timeout = pg_connect_timeout_from_env();
    let ctrl = os_unix::connect_ctrl_blocking(&cand.path, timeout)?;
    if verify_owner || tcp_port_check.is_some() {
        os_unix::verify_connected_peer_identity(ctrl.as_raw_fd(), tcp_port_check)?;
    }
    let (mapping, ctrl, ring_bytes) = os_unix::client_handshake(ctrl, timeout)?;
    verify_shm_header(&mapping, ring_bytes)?;

    // Atomically replace `fd` with the connected non-blocking `SO_NOSIGPIPE` doorbell socket.
    // SAFETY: `ctrl` and `fd` are both valid open descriptors.
    if unsafe { real_unix::dup2(ctrl.as_raw_fd(), fd) } < 0 {
        return Err(ShmError::Os {
            call: "dup2",
            code: std::io::Error::last_os_error().raw_os_error(),
        });
    }
    drop(ctrl);

    if orig_fd_flags >= 0 && (orig_fd_flags & libc::FD_CLOEXEC) != 0 {
        // SAFETY: restoring `FD_CLOEXEC` cleared by POSIX `dup2`.
        let _ = unsafe { real_unix::fcntl_int(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    }

    let dev_ino = os_unix::fd_dev_ino(fd);
    let core = ShmCore::new(
        mapping,
        os_unix::WakeChannel::from_borrowed(fd),
        RingSide::Peer,
        ring_bytes,
        false,
    );
    let conn = Arc::new(ShmFdConn::new(core, orig_peer, is_loopback_tcp, dev_ino));
    if let Some(prev) = register_entry(fd, FdEntry::Connected(conn)) {
        close_replaced_entry(prev, fd);
    }
    UPGRADE_COUNT.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn try_upgrade_connect_nonblocking(
    fd: RawFd,
    candidates: Vec<ShmCandidate>,
    expected_tcp_port: Option<u16>,
    saved_orig: SavedSockAddr,
    is_loopback_tcp: bool,
    orig_fd_flags: c_int,
    target: &ConnectTarget,
) -> UpgradeOutcome {
    for (idx, cand) in candidates.iter().enumerate() {
        let verify_owner = cand.trust != CandidateTrust::ExplicitPath;
        let tcp_port_check = if cand.trust == CandidateTrust::AmbientDefaultDir {
            expected_tcp_port
        } else {
            None
        };
        let mut hs =
            match os_unix::NonBlockingHandshake::start(&cand.path, verify_owner, tcp_port_check) {
                Ok(h) => h,
                Err(err) => {
                    if debug_log_enabled() {
                        debug_log(&format!(
                            "[amphora-pq-shm] fallback fd={fd} ({target:?} -> {}): {err}\n",
                            cand.path.display()
                        ));
                    }
                    continue;
                }
            };

        // Run one immediate non-blocking step so fast servers upgrade synchronously when ready.
        match hs.poll_step() {
            Ok(Some((mapping, ctrl, ring_bytes))) => {
                if verify_shm_header(&mapping, ring_bytes).is_err() {
                    continue;
                }
                // SAFETY: `ctrl` and `fd` are both valid open descriptors.
                if unsafe { real_unix::dup2(ctrl.as_raw_fd(), fd) } < 0 {
                    continue;
                }
                drop(ctrl);
                if orig_fd_flags >= 0 && (orig_fd_flags & libc::FD_CLOEXEC) != 0 {
                    // SAFETY: restoring `FD_CLOEXEC` cleared by POSIX `dup2`.
                    let _ = unsafe { real_unix::fcntl_int(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
                }
                let dev_ino = os_unix::fd_dev_ino(fd);
                let orig_peer = if is_loopback_tcp {
                    Some(saved_orig)
                } else {
                    None
                };
                let core = ShmCore::new(
                    mapping,
                    os_unix::WakeChannel::from_borrowed(fd),
                    RingSide::Peer,
                    ring_bytes,
                    true,
                );
                let conn = Arc::new(ShmFdConn::new(core, orig_peer, is_loopback_tcp, dev_ino));
                if let Some(prev) = register_entry(fd, FdEntry::Connected(conn)) {
                    close_replaced_entry(prev, fd);
                }
                UPGRADE_COUNT.fetch_add(1, Ordering::Relaxed);
                if debug_log_enabled() {
                    debug_log(&format!(
                        "[amphora-pq-shm] upgraded fd={fd} ({target:?}) -> {}\n",
                        cand.path.display()
                    ));
                }
                return UpgradeOutcome::Connected;
            }
            Ok(None) => {
                // Handshake not immediately available: return `EINPROGRESS` and drive via caller's
                // `poll`/`select`/`kevent`/`epoll` loop so `connect_timeout` is honored exactly.
                let ctrl_fd = hs.ctrl_fd().unwrap_or(-1);
                let ctrl_conn = hs.is_ctrl_connecting();
                let remaining = candidates
                    .get(idx.saturating_add(1)..)
                    .map(<[ShmCandidate]>::to_vec)
                    .unwrap_or_default();
                let pending = Arc::new(PendingConnect {
                    owner_pid: current_pid(),
                    fork_gen: current_fork_gen(),
                    orig_addr: saved_orig,
                    is_loopback_tcp,
                    orig_fd_flags,
                    nonblocking: AtomicBool::new(true),
                    ctrl_fd_cache: AtomicI32::new(ctrl_fd),
                    ctrl_connecting_cache: AtomicBool::new(ctrl_conn),
                    state: Mutex::new(PendingState {
                        handshake: Some(hs),
                        active_shm_path: Some(cand.path.clone()),
                        target_desc: if debug_log_enabled() {
                            Some(format!("{target:?}"))
                        } else {
                            None
                        },
                        remaining_candidates: remaining,
                        next_candidate: 0,
                        expected_tcp_port,
                        finished: None,
                    }),
                });
                if let Some(prev) = register_entry(fd, FdEntry::Pending(pending)) {
                    close_replaced_entry(prev, fd);
                }
                return UpgradeOutcome::InProgress;
            }
            Err(err) => {
                if debug_log_enabled() {
                    debug_log(&format!(
                        "[amphora-pq-shm] fallback fd={fd} ({target:?} -> {}): {err}\n",
                        cand.path.display()
                    ));
                }
            }
        }
    }
    UpgradeOutcome::Fallback
}

/// Probes the original loopback TCP server on a newly upgraded connection's first `SSLRequest`.
/// If the server supports TLS (`'S'`), hot-swaps `fd` onto that live TCP socket (leaving `'S'`
/// unread via `MSG_PEEK`) so TLS negotiation succeeds transparently over TCP.
fn try_tls_tcp_handoff(fd: RawFd, conn: &ShmFdConn) -> bool {
    let Some(saved) = conn.orig_peer else {
        return false;
    };
    let Some(family) = saved.family() else {
        return false;
    };
    // SAFETY: creating a plain TCP socket matching `saved`'s address family.
    let raw = unsafe { libc::socket(family, libc::SOCK_STREAM, 0) };
    if raw < 0 {
        return false;
    }
    // SAFETY: `raw` is a fresh open fd owned exclusively here.
    let tcp_fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: setting `FD_CLOEXEC` on our temporary probe socket.
    let _ = unsafe { real_unix::fcntl_int(tcp_fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
    // SAFETY: connecting to `saved` loopback TCP endpoint via non-interposed `connect(2)`.
    if unsafe { real_unix::connect(tcp_fd.as_raw_fd(), saved.as_sockaddr_ptr(), saved.len) } != 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    let send_flags = libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let send_flags = 0;
    // SAFETY: sending the 8-byte `SSLRequest` packet on our live probe TCP socket.
    let sent = unsafe {
        real_unix::send(
            tcp_fd.as_raw_fd(),
            PG_SSL_REQUEST.as_ptr().cast::<c_void>(),
            PG_SSL_REQUEST.len(),
            send_flags,
        )
    };
    if sent != isize::try_from(PG_SSL_REQUEST.len()).unwrap_or(8) {
        return false;
    }
    let mut reply = [0u8; 1];
    // SAFETY: peeking 1-byte `'S'` / `'N'` SSL reply without consuming it from the kernel buffer.
    let got = unsafe {
        real_unix::recv(
            tcp_fd.as_raw_fd(),
            reply.as_mut_ptr().cast::<c_void>(),
            1,
            libc::MSG_PEEK,
        )
    };
    if got != 1 || reply[0] != b'S' {
        return false;
    }

    // Server supports TLS: cleanly close the unused SHM channel BEFORE `dup2` replaces `fd`.
    // SAFETY: querying caller's `FD_CLOEXEC` flag before `dup2`.
    let orig_fd_flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFD) };
    let nonblock = conn.core.nonblocking.load(Ordering::Acquire);
    conn.core.close_with_fd(fd);
    let _ = remove_entry(fd);
    // SAFETY: atomically replacing `fd` with the live TCP socket holding unread `'S'`.
    if unsafe { real_unix::dup2(tcp_fd.as_raw_fd(), fd) } < 0 {
        return false;
    }
    drop(tcp_fd);
    if orig_fd_flags >= 0 && (orig_fd_flags & libc::FD_CLOEXEC) != 0 {
        // SAFETY: restoring `FD_CLOEXEC` cleared by POSIX `dup2`.
        let _ = unsafe { real_unix::fcntl_int(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    }
    if nonblock {
        // SAFETY: querying status flags on `fd` to restore caller's `O_NONBLOCK`.
        let fl = unsafe { real_unix::fcntl_0(fd, libc::F_GETFL) };
        if fl >= 0 {
            // SAFETY: restoring `O_NONBLOCK` on the swapped TCP socket.
            let _ = unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, fl | libc::O_NONBLOCK) };
        }
    }
    if debug_log_enabled() {
        debug_log(&format!(
            "[amphora-pq-shm] tls fallback fd={fd} -> switched to loopback TCP\n"
        ));
    }
    true
}

fn map_shm_errno(err: &ShmError) -> c_int {
    match err {
        ShmError::WouldBlock => libc::EAGAIN,
        ShmError::PeerDisconnected => libc::EPIPE,
        ShmError::CorruptIndex | ShmError::CorruptFrame | ShmError::InvalidHeader => {
            libc::ECONNRESET
        }
        ShmError::Os {
            code: Some(code), ..
        } => *code,
        _ => libc::EIO,
    }
}

fn shm_recv_common(
    fd: RawFd,
    conn: &ShmFdConn,
    buf: *mut c_void,
    len: size_t,
    flags: c_int,
) -> ssize_t {
    if len == 0 {
        return 0;
    }
    if buf.is_null() {
        set_errno(libc::EFAULT);
        return -1;
    }
    // SAFETY: caller passed a live writable buffer of `len` bytes.
    let dst = unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), len) };
    let peek = (flags & libc::MSG_PEEK) != 0;
    let nonblock =
        conn.core.nonblocking.load(Ordering::Acquire) || (flags & libc::MSG_DONTWAIT) != 0;

    let mut rx = conn.lock_rx();
    let mut costs = &conn.costs;
    let res = if nonblock {
        match rx.try_recv_stream(&conn.core, dst, peek, &mut costs, fd) {
            Ok(Some(n)) => Ok(n),
            Ok(None) => Err(ShmError::WouldBlock),
            Err(e) => Err(e),
        }
    } else {
        rx.recv_blocking(&conn.core, dst, peek, None, &mut costs, fd)
    };
    drop(rx);

    match res {
        Ok(n) => ssize_t::try_from(n).unwrap_or(ssize_t::MAX),
        Err(err) => {
            set_errno(map_shm_errno(&err));
            -1
        }
    }
}

fn shm_send_common(
    fd: RawFd,
    conn: &ShmFdConn,
    buf: *const c_void,
    len: size_t,
    flags: c_int,
) -> ssize_t {
    if len == 0 {
        return 0;
    }
    if buf.is_null() {
        set_errno(libc::EFAULT);
        return -1;
    }
    // SAFETY: caller passed a live readable buffer of `len` bytes.
    let src = unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), len) };

    if !conn.ssl_probed.load(Ordering::Relaxed)
        && conn
            .ssl_probed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        && src == PG_SSL_REQUEST
        && try_tls_tcp_handoff(fd, conn)
    {
        return ssize_t::try_from(src.len()).unwrap_or(8);
    }

    let nonblock =
        conn.core.nonblocking.load(Ordering::Acquire) || (flags & libc::MSG_DONTWAIT) != 0;

    let mut tx = conn.lock_tx();
    let mut costs = &conn.costs;
    let res = if nonblock {
        tx.try_send_stream(&conn.core, src, &mut costs, fd)
    } else {
        tx.send_blocking(&conn.core, src, None, &mut costs, fd)
    };
    drop(tx);

    match res {
        Ok(n) => ssize_t::try_from(n).unwrap_or(ssize_t::MAX),
        Err(err) => {
            set_errno(map_shm_errno(&err));
            -1
        }
    }
}

#[derive(Clone)]
struct ShmWatch {
    idx: usize,
    fd: RawFd,
    want_in: bool,
    want_out: bool,
    conn: Arc<ShmFdConn>,
}

/// Stack-backed watch list (zero heap allocations for `<= INLINE_WATCHES` concurrent SHM fds,
/// spilling cleanly to a `Vec` only above `INLINE_WATCHES`).
struct WatchList {
    inline: [Option<ShmWatch>; INLINE_WATCHES],
    inline_len: usize,
    spill: Vec<ShmWatch>,
}

impl WatchList {
    fn new() -> Self {
        Self {
            inline: [const { None }; INLINE_WATCHES],
            inline_len: 0,
            spill: Vec::new(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        if self.spill.is_empty() {
            self.inline_len
        } else {
            self.spill.len()
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn first(&self) -> Option<&ShmWatch> {
        if self.spill.is_empty() {
            self.inline.first().and_then(Option::as_ref)
        } else {
            self.spill.first()
        }
    }

    fn push(&mut self, item: ShmWatch) {
        if self.spill.is_empty() {
            if let Some(slot) = self.inline.get_mut(self.inline_len) {
                *slot = Some(item);
                self.inline_len = self.inline_len.saturating_add(1);
                return;
            }
            self.spill.reserve(INLINE_WATCHES.saturating_mul(2));
            for slot in &mut self.inline {
                if let Some(existing) = slot.take() {
                    self.spill.push(existing);
                }
            }
            self.inline_len = 0;
        }
        self.spill.push(item);
    }

    fn find_by_fd_mut(&mut self, fd: RawFd) -> Option<&mut ShmWatch> {
        if self.spill.is_empty() {
            let active = self.inline.get_mut(..self.inline_len)?;
            for slot in active {
                if let Some(w) = slot.as_mut()
                    && w.fd == fd
                {
                    return Some(w);
                }
            }
            None
        } else {
            self.spill.iter_mut().find(|w| w.fd == fd)
        }
    }

    #[inline]
    fn iter(&self) -> impl Iterator<Item = &ShmWatch> {
        let inline_slice = if self.spill.is_empty() {
            self.inline.get(..self.inline_len).unwrap_or(&[])
        } else {
            &[]
        };
        inline_slice
            .iter()
            .filter_map(Option::as_ref)
            .chain(self.spill.iter())
    }

    fn find_by_idx(&self, idx: usize) -> Option<&ShmWatch> {
        if self.spill.is_empty() {
            let active = self.inline.get(..self.inline_len)?;
            for slot in active {
                if let Some(w) = slot.as_ref()
                    && w.idx == idx
                {
                    return Some(w);
                }
            }
            None
        } else {
            self.spill.iter().find(|w| w.idx == idx)
        }
    }
}

#[inline]
fn shm_watch_revents(w: &ShmWatch) -> i16 {
    let mut rev: i16 = 0;
    if w.want_in && w.conn.core.has_readable() {
        rev |= libc::POLLIN;
        if w.conn.core.peer_closed() && !w.conn.core.has_unread_bytes() {
            rev |= libc::POLLHUP;
        }
    }
    if w.want_out && w.conn.core.has_writable() {
        rev |= libc::POLLOUT;
        if w.conn.core.peer_closed() {
            rev |= libc::POLLERR;
        }
    }
    rev
}

#[inline]
fn duration_to_poll_ms(rem: Option<Duration>) -> c_int {
    match rem {
        None => -1,
        Some(dur) => {
            let ms = dur.as_millis();
            if ms == 0 && !dur.is_zero() {
                1
            } else {
                c_int::try_from(ms).unwrap_or(c_int::MAX)
            }
        }
    }
}

#[inline]
fn remaining_timeout(deadline: Option<Instant>) -> Option<Duration> {
    deadline.map(|end| end.saturating_duration_since(Instant::now()))
}

/// Registers external-poller guards for a multi-fd `poll`/`select` wait, allocating a temporary
/// local wake descriptor only when colliding with an already-parked poller on the same channel.
struct PollExtScope<'a> {
    // Field order guarantees every `ExtPollerGuard` unregisters under `WaitMux` before
    // `local_wake` closes its descriptor.
    guards: Vec<ExtPollerGuard<'a, os_unix::UnixExtWaker>>,
    local_wake: Option<os_unix::LocalWakeFd>,
}

impl<'a> PollExtScope<'a> {
    fn enter(watches: &'a WatchList) -> Self {
        let mut local_wake: Option<os_unix::LocalWakeFd> = None;
        let mut guards = Vec::with_capacity(watches.len());
        for w in watches.iter() {
            if let Some(g) = w.conn.core.wake.try_enter_ext_uncontended() {
                guards.push(g);
            } else {
                let waker = if let Some(ref lw) = local_wake {
                    Some(lw.waker())
                } else if let Ok(lw) = os_unix::LocalWakeFd::new() {
                    let wk = lw.waker();
                    local_wake = Some(lw);
                    Some(wk)
                } else {
                    None
                };
                guards.push(w.conn.core.wake.enter_ext(waker));
            }
        }
        Self { guards, local_wake }
    }

    #[inline]
    fn wake_read_fd(&self) -> Option<RawFd> {
        self.local_wake.as_ref().map(os_unix::LocalWakeFd::read_fd)
    }

    #[inline]
    fn waker_id(&self, watch_pos: usize) -> Option<u64> {
        self.guards
            .get(watch_pos)
            .and_then(ExtPollerGuard::waker_id)
    }
}

/// Evaluates an all-SHM watch list in user space (instant ring check -> adaptive look-while-paying
/// spin -> Dekker `ParkGuard` + kernel `poll` on doorbell fds). Writes `revents` into `out_revents`
/// (indexed by `watch.idx`) and returns the number of ready entries (or `-1` on OS error).
fn poll_all_shm(watches: &WatchList, timeout: Option<Duration>, out_revents: &mut [i16]) -> c_int {
    let immediate_zero = timeout.is_some_and(|d| d.is_zero());
    let deadline = timeout.and_then(|d| {
        if d.is_zero() {
            None
        } else {
            Instant::now().checked_add(d)
        }
    });

    // Fast path: check rings atomically with zero syscalls and zero clock reads.
    let mut ready = 0i32;
    for w in watches.iter() {
        let rev = shm_watch_revents(w);
        if rev != 0 {
            if let Some(slot) = out_revents.get_mut(w.idx) {
                *slot = rev;
            }
            ready = ready.saturating_add(1);
        }
    }
    if ready > 0 || immediate_zero {
        return ready;
    }

    loop {
        // Adaptive look-while-paying across all watched SHM rings before parking in the kernel.
        let mut look_window: u64 = 0;
        for w in watches.iter() {
            if let Some(win) = w.conn.core.should_look() {
                look_window = look_window.max(win);
            }
        }
        let began_ns = host_clock_ns();
        let capped_window = match remaining_timeout(deadline) {
            Some(rem) => {
                let rem_ns = u64::try_from(rem.as_nanos()).unwrap_or(u64::MAX);
                if rem_ns == 0 {
                    return 0;
                }
                look_window.min(rem_ns)
            }
            None => look_window,
        };

        if capped_window > 0
            && let Some(spending) = Spending::since(began_ns)
        {
            let (mut now, mut looked) = (began_ns, 0u64);
            while looked < capped_window {
                let mut found = 0i32;
                for w in watches.iter() {
                    let rev = shm_watch_revents(w);
                    if rev != 0 {
                        if let Some(slot) = out_revents.get_mut(w.idx) {
                            *slot = rev;
                        }
                        found = found.saturating_add(1);
                    }
                }
                if found > 0 {
                    // Skip locking `io` when credit is already saturated at `MOST`, since
                    // `answered(look_window, looked)` for `looked < look_window` is a no-op.
                    for w in watches.iter() {
                        if out_revents.get(w.idx).copied().unwrap_or(0) != 0
                            && !w.conn.core.cached_at_max_credit.load(Ordering::Relaxed)
                        {
                            let mut costs = w.conn.lock_costs();
                            costs.answered(look_window, looked);
                            w.conn.core.sync_cost_cache(&mut costs);
                        }
                    }
                    return found;
                }
                std::hint::spin_loop();
                now = host_clock_ns();
                looked = spending.by(now);
            }
            let lasted = now.saturating_sub(began_ns);
            for w in watches.iter() {
                if w.conn.core.should_look().is_some() {
                    let mut costs = w.conn.lock_costs();
                    costs.looking.ran_out(lasted);
                    w.conn.core.sync_cost_cache(&mut costs);
                }
            }
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return 0;
            }
        }

        // Drain any stale unread doorbell bytes before arming Dekker flags.
        let mut eof_ready = 0i32;
        for w in watches.iter() {
            if let Err(ShmError::PeerDisconnected) = w.conn.core.wake.drain_if_rung(w.fd) {
                w.conn.core.ctrl_eof.store(true, Ordering::Release);
                let rev = shm_watch_revents(w);
                if rev != 0 {
                    if let Some(slot) = out_revents.get_mut(w.idx) {
                        *slot = rev;
                    }
                    eof_ready = eof_ready.saturating_add(1);
                }
            }
        }
        if eof_ready > 0 {
            return eof_ready;
        }

        // Snapshot per-watch wait budgets for `Costs::woke` after kernel sleep.
        let wait_sleep = watches.first().and_then(|w| {
            let win = w.conn.core.cached_sleep_window.load(Ordering::Relaxed);
            if win > 0 { Some(win) } else { None }
        });
        let wait_meta = Wait {
            began_ns,
            sleep: wait_sleep,
        };

        // Single-SHM fast path: share the Leader-Follower `WaitMux` coordinator directly with
        // concurrent `send_blocking` / `recv_blocking` threads (zero extra FDs, zero stolen bells).
        if watches.len() == 1
            && let Some(w) = watches.first()
        {
            let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(2);
            if w.want_in {
                guards.push(ParkGuard::arm(
                    ParkDir::Rx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                    &w.conn.core.wake,
                ));
            }
            if w.want_out {
                guards.push(ParkGuard::arm(
                    ParkDir::Tx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.tx.prod_parked),
                    &w.conn.core.wake,
                ));
            }
            let start_epoch = if let Some(first) = guards.first() {
                first.start_epoch()
            } else {
                let g = ParkGuard::arm(ParkDir::Rx, None, &w.conn.core.wake);
                let ep = g.start_epoch();
                guards.push(g);
                ep
            };

            let rev_now = shm_watch_revents(w);
            if rev_now != 0 {
                drop(guards);
                if let Some(slot) = out_revents.get_mut(w.idx) {
                    *slot = rev_now;
                }
                return 1;
            }

            let measure_sleep = w.conn.core.cached_sleep_due.load(Ordering::Relaxed);
            let cpu_before = if measure_sleep {
                crate::clock::thread_cpu_now()
            } else {
                None
            };
            let wait_res = w.conn.core.wake.wait_blocking_since(
                w.fd,
                remaining_timeout(deadline),
                start_epoch,
            );
            let measured_sleep = match (
                cpu_before,
                if measure_sleep {
                    crate::clock::thread_cpu_now()
                } else {
                    None
                },
            ) {
                (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                _ => None,
            };
            drop(guards);

            let woken = match wait_res {
                Ok(woken) => woken,
                Err(ShmError::PeerDisconnected) => {
                    w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    true
                }
                Err(err) => {
                    set_errno(map_shm_errno(&err));
                    return -1;
                }
            };

            if let Some(cost_ns) = measured_sleep {
                let mut costs = w.conn.lock_costs();
                if woken || costs.sleep.mean_ns().is_none() {
                    costs.sleep.record(cost_ns);
                }
                if woken {
                    costs.woke(wait_meta, w.conn.core.peer_rang());
                }
                w.conn.core.sync_cost_cache(&mut costs);
            } else if woken {
                let mut costs = w.conn.lock_costs();
                costs.woke(wait_meta, w.conn.core.peer_rang());
                w.conn.core.sync_cost_cache(&mut costs);
            }

            let rev_after = shm_watch_revents(w);
            if rev_after != 0 {
                if let Some(slot) = out_revents.get_mut(w.idx) {
                    *slot = rev_after;
                }
                return 1;
            }
            if !woken || deadline.is_some_and(|end| Instant::now() >= end) {
                return 0;
            }
            continue;
        }

        // Multi-SHM path: register external poller guards, arm Dekker ParkGuards, and recheck.
        let ext_scope = PollExtScope::enter(watches);
        let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(watches.len().saturating_mul(2));
        for w in watches.iter() {
            if w.want_in {
                guards.push(ParkGuard::arm(
                    ParkDir::Rx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                    &w.conn.core.wake,
                ));
            }
            if w.want_out {
                guards.push(ParkGuard::arm(
                    ParkDir::Tx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.tx.prod_parked),
                    &w.conn.core.wake,
                ));
            }
        }

        let mut recheck_ready = 0i32;
        for w in watches.iter() {
            let rev = shm_watch_revents(w);
            if rev != 0 {
                if let Some(slot) = out_revents.get_mut(w.idx) {
                    *slot = rev;
                }
                recheck_ready = recheck_ready.saturating_add(1);
            }
        }
        if recheck_ready > 0 {
            drop(guards);
            return recheck_ready;
        }

        // Build doorbell pollfd list (stack-allocated up to `INLINE_WATCHES`).
        let extra_wake = usize::from(ext_scope.wake_read_fd().is_some());
        let total_pfds = watches.len().saturating_add(extra_wake);
        let mut stack_pfds = [pollfd {
            fd: -1,
            events: 0,
            revents: 0,
        }; INLINE_WATCHES];
        let mut heap_pfds: Vec<pollfd> = Vec::new();
        let pfds: &mut [pollfd] = if total_pfds <= INLINE_WATCHES {
            match stack_pfds.get_mut(..total_pfds) {
                Some(s) => s,
                None => return -1,
            }
        } else {
            heap_pfds.resize(
                total_pfds,
                pollfd {
                    fd: -1,
                    events: 0,
                    revents: 0,
                },
            );
            &mut heap_pfds
        };
        for (slot, w) in pfds.iter_mut().zip(watches.iter()) {
            slot.fd = w.fd;
            slot.events = libc::POLLIN | libc::POLLHUP | libc::POLLERR;
            slot.revents = 0;
        }
        if let Some(wfd) = ext_scope.wake_read_fd()
            && let Some(slot) = pfds.get_mut(watches.len())
        {
            slot.fd = wfd;
            slot.events = libc::POLLIN;
            slot.revents = 0;
        }

        let rem_ms = duration_to_poll_ms(remaining_timeout(deadline));
        let nfds_val = nfds_t::try_from(pfds.len()).unwrap_or(0);

        // Measure OS sleep CPU cost when due on the primary connection and propagate to siblings.
        let measure_sleep = watches
            .first()
            .is_some_and(|w| w.conn.core.cached_sleep_due.load(Ordering::Relaxed));
        let cpu_before = if measure_sleep {
            crate::clock::thread_cpu_now()
        } else {
            None
        };
        // SAFETY: `pfds` is a valid live slice of `nfds_val` `pollfd` entries.
        let rc = unsafe { real_unix::poll(pfds.as_mut_ptr(), nfds_val, rem_ms) };
        let measured_sleep = match (
            cpu_before,
            if measure_sleep {
                crate::clock::thread_cpu_now()
            } else {
                None
            },
        ) {
            (Some(b), Some(a)) => Some(a.saturating_sub(b)),
            _ => None,
        };

        drop(guards);

        if rc < 0 {
            return -1;
        }

        // Drain woken doorbells, detect peer crash/EOF, and update adaptive wait costs.
        let mut deferred_to_leader = false;
        for (watch_pos, (pfd, w)) in pfds.iter().zip(watches.iter()).enumerate() {
            let rev = pfd.revents;
            if rev != 0 {
                let hup_only = rev & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    && rev & libc::POLLIN == 0;
                match w.conn.core.wake.drain_wakes_ext(
                    w.fd,
                    ext_scope.waker_id(watch_pos),
                    hup_only,
                ) {
                    Ok(true) => {}
                    Ok(false) => deferred_to_leader = true,
                    Err(ShmError::PeerDisconnected) => {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                    Err(_) => {}
                }
            }
            if let Some(cost_ns) = measured_sleep {
                let mut costs = w.conn.lock_costs();
                if rev != 0 || costs.sleep.mean_ns().is_none() {
                    costs.sleep.record(cost_ns);
                }
                if rev != 0 {
                    costs.woke(wait_meta, w.conn.core.peer_rang());
                }
                w.conn.core.sync_cost_cache(&mut costs);
            } else if rev != 0 {
                let mut costs = w.conn.lock_costs();
                costs.woke(wait_meta, w.conn.core.peer_rang());
                w.conn.core.sync_cost_cache(&mut costs);
            }
        }
        drop(ext_scope);

        let mut woken_ready = 0i32;
        for w in watches.iter() {
            let rev = shm_watch_revents(w);
            if rev != 0 {
                if let Some(slot) = out_revents.get_mut(w.idx) {
                    *slot = rev;
                }
                woken_ready = woken_ready.saturating_add(1);
            }
        }
        if woken_ready > 0 {
            return woken_ready;
        }
        if rc == 0 || deadline.is_some_and(|end| Instant::now() >= end) {
            return 0;
        }
        if deferred_to_leader {
            std::thread::yield_now();
        }
        // Stale doorbell byte woke us while ring is still empty and timeout remains; loop cleanly.
    }
}

/// Handles a mixed `poll()` set containing both SHM fds and regular OS fds.
fn poll_mixed(fds: &mut [pollfd], watches: &WatchList, timeout: Option<Duration>) -> c_int {
    let immediate_zero = timeout.is_some_and(|d| d.is_zero());
    let deadline = timeout.and_then(|d| {
        if d.is_zero() {
            None
        } else {
            Instant::now().checked_add(d)
        }
    });

    // Save caller events so we can substitute doorbell events for SHM entries on kernel poll.
    let orig_events: Vec<i16> = fds.iter().map(|p| p.events).collect();

    loop {
        for p in fds.iter_mut() {
            p.revents = 0;
        }

        // Check SHM rings immediately.
        let mut shm_ready = 0i32;
        for w in watches.iter() {
            let rev = shm_watch_revents(w);
            if rev != 0 {
                if let Some(p) = fds.get_mut(w.idx) {
                    p.revents = rev;
                }
                shm_ready = shm_ready.saturating_add(1);
            }
        }

        if shm_ready > 0 || immediate_zero {
            // Also probe non-SHM fds with timeout=0 so ready regular fds aren't starved.
            let mut os_pfds: Vec<(usize, pollfd)> = fds
                .iter()
                .enumerate()
                .filter(|(idx, p)| p.fd >= 0 && watches.find_by_idx(*idx).is_none())
                .map(|(idx, p)| {
                    (
                        idx,
                        pollfd {
                            fd: p.fd,
                            events: p.events,
                            revents: 0,
                        },
                    )
                })
                .collect();
            let mut os_ready = 0i32;
            if !os_pfds.is_empty() {
                let mut raw: Vec<pollfd> = os_pfds.iter().map(|(_, p)| *p).collect();
                let nfds_val = nfds_t::try_from(raw.len()).unwrap_or(0);
                // SAFETY: `raw` is a live slice of `nfds_val` `pollfd` entries.
                let rc = unsafe { real_unix::poll(raw.as_mut_ptr(), nfds_val, 0) };
                if rc < 0 && shm_ready == 0 {
                    return -1;
                }
                if rc > 0 {
                    for ((orig_idx, _), p) in os_pfds.iter_mut().zip(raw.iter()) {
                        if p.revents != 0 {
                            if let Some(slot) = fds.get_mut(*orig_idx) {
                                slot.revents = p.revents;
                            }
                            os_ready = os_ready.saturating_add(1);
                        }
                    }
                }
            }
            return shm_ready.saturating_add(os_ready);
        }

        // Drain stale doorbells & arm Dekker flags for SHM entries before kernel poll.
        let mut eof_ready = 0i32;
        for w in watches.iter() {
            if let Err(ShmError::PeerDisconnected) = w.conn.core.wake.drain_if_rung(w.fd) {
                w.conn.core.ctrl_eof.store(true, Ordering::Release);
                let rev = shm_watch_revents(w);
                if rev != 0 {
                    if let Some(p) = fds.get_mut(w.idx) {
                        p.revents = rev;
                    }
                    eof_ready = eof_ready.saturating_add(1);
                }
            }
        }
        if eof_ready > 0 {
            return eof_ready;
        }

        let ext_scope = PollExtScope::enter(watches);
        let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(watches.len().saturating_mul(2));
        for w in watches.iter() {
            if w.want_in {
                guards.push(ParkGuard::arm(
                    ParkDir::Rx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                    &w.conn.core.wake,
                ));
            }
            if w.want_out {
                guards.push(ParkGuard::arm(
                    ParkDir::Tx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.tx.prod_parked),
                    &w.conn.core.wake,
                ));
            }
        }

        let mut recheck = 0i32;
        for w in watches.iter() {
            let rev = shm_watch_revents(w);
            if rev != 0 {
                if let Some(p) = fds.get_mut(w.idx) {
                    p.revents = rev;
                }
                recheck = recheck.saturating_add(1);
            }
        }
        if recheck > 0 {
            drop(guards);
            return recheck;
        }

        // Substitute doorbell poll events on SHM entries, call real poll, then restore caller events.
        for w in watches.iter() {
            if let Some(p) = fds.get_mut(w.idx) {
                p.events = libc::POLLIN | libc::POLLHUP | libc::POLLERR;
            }
        }
        let rem_ms = duration_to_poll_ms(remaining_timeout(deadline));
        let rc = if let Some(wfd) = ext_scope.wake_read_fd() {
            let mut kpfds: Vec<pollfd> = Vec::with_capacity(fds.len().saturating_add(1));
            kpfds.extend_from_slice(fds);
            kpfds.push(pollfd {
                fd: wfd,
                events: libc::POLLIN,
                revents: 0,
            });
            let nfds_val = nfds_t::try_from(kpfds.len()).unwrap_or(0);
            // SAFETY: `kpfds` is a valid live slice of `nfds_val` `pollfd` entries.
            let r = unsafe { real_unix::poll(kpfds.as_mut_ptr(), nfds_val, rem_ms) };
            for (dst, src) in fds.iter_mut().zip(kpfds.iter()) {
                dst.revents = src.revents;
            }
            r
        } else {
            let nfds_val = nfds_t::try_from(fds.len()).unwrap_or(0);
            // SAFETY: `fds` is a valid live slice of `nfds_val` `pollfd` entries.
            unsafe { real_unix::poll(fds.as_mut_ptr(), nfds_val, rem_ms) }
        };
        for (p, &orig) in fds.iter_mut().zip(orig_events.iter()) {
            p.events = orig;
        }
        drop(guards);

        if rc < 0 {
            return -1;
        }

        let mut deferred_to_leader = false;
        let mut total_ready = 0i32;
        for (watch_pos, w) in watches.iter().enumerate() {
            if let Some(p) = fds.get(w.idx)
                && p.revents != 0
            {
                let hup_only = p.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    && p.revents & libc::POLLIN == 0;
                match w.conn.core.wake.drain_wakes_ext(
                    w.fd,
                    ext_scope.waker_id(watch_pos),
                    hup_only,
                ) {
                    Ok(true) => {}
                    Ok(false) => deferred_to_leader = true,
                    Err(ShmError::PeerDisconnected) => {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                    Err(_) => {}
                }
            }
        }
        drop(ext_scope);

        for (idx, p) in fds.iter_mut().enumerate() {
            if let Some(w) = watches.find_by_idx(idx) {
                p.revents = shm_watch_revents(w);
            }
            if p.revents != 0 {
                total_ready = total_ready.saturating_add(1);
            }
        }
        if total_ready > 0 {
            return total_ready;
        }
        if rc == 0 || deadline.is_some_and(|end| Instant::now() >= end) {
            return 0;
        }
        if deferred_to_leader {
            std::thread::yield_now();
        }
    }
}

struct PendingWatch {
    idx: usize,
    fd: RawFd,
    orig_events: i16,
    pending: Arc<PendingConnect>,
}

fn pending_result_revents(orig_events: i16, res: &PendingResult) -> i16 {
    let want_in = (orig_events & (libc::POLLIN | libc::POLLRDNORM | libc::POLLPRI)) != 0;
    let want_out = (orig_events & (libc::POLLOUT | libc::POLLWRNORM)) != 0;
    match res {
        PendingResult::Promoted(conn) => {
            let mut rev: i16 = 0;
            if want_out && conn.core.has_writable() {
                rev |= libc::POLLOUT;
            }
            if want_in && conn.core.has_readable() {
                rev |= libc::POLLIN;
            }
            rev
        }
        PendingResult::FallbackConnected => {
            if want_out {
                libc::POLLOUT
            } else {
                0
            }
        }
        PendingResult::FallbackInProgress => 0,
        PendingResult::Failed(_) => {
            let mut rev = libc::POLLERR;
            if want_out {
                rev |= libc::POLLOUT;
            }
            if want_in {
                rev |= libc::POLLIN;
            }
            rev
        }
    }
}

/// Polls a descriptor slice that includes at least one non-blocking `PendingConnect` SHM upgrade.
fn poll_with_pending(
    fds: &mut [pollfd],
    connected: &WatchList,
    mut pending: Vec<PendingWatch>,
    timeout: Option<Duration>,
) -> c_int {
    let immediate_zero = timeout.is_some_and(|d| d.is_zero());
    let deadline = timeout.and_then(|d| {
        if d.is_zero() {
            None
        } else {
            Instant::now().checked_add(d)
        }
    });

    loop {
        for p in fds.iter_mut() {
            p.revents = 0;
        }
        let mut ready = 0i32;

        for w in connected.iter() {
            let rev = shm_watch_revents(w);
            if rev != 0 {
                if let Some(p) = fds.get_mut(w.idx) {
                    p.revents = rev;
                }
                ready = ready.saturating_add(1);
            }
        }

        let mut still_pending: Vec<PendingWatch> = Vec::with_capacity(pending.len());
        for pw in pending.drain(..) {
            if let Some(res) = pw.pending.try_advance(pw.fd) {
                let rev = pending_result_revents(pw.orig_events, &res);
                if rev != 0 {
                    if let Some(p) = fds.get_mut(pw.idx) {
                        p.revents = rev;
                    }
                    ready = ready.saturating_add(1);
                }
            } else {
                still_pending.push(pw);
            }
        }
        pending = still_pending;

        if ready > 0 || immediate_zero {
            return ready;
        }

        // Build kernel `pollfd` array watching `pending.ctrl_fd()`, connected doorbells, and OS fds.
        let ext_scope = PollExtScope::enter(connected);
        let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(connected.len().saturating_mul(2));
        for w in connected.iter() {
            if w.want_in {
                guards.push(ParkGuard::arm(
                    ParkDir::Rx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                    &w.conn.core.wake,
                ));
            }
            if w.want_out {
                guards.push(ParkGuard::arm(
                    ParkDir::Tx,
                    w.conn.core.mapping.atomic_u32(w.conn.core.tx.prod_parked),
                    &w.conn.core.wake,
                ));
            }
        }

        let mut kpfds: Vec<pollfd> = fds.to_vec();
        for w in connected.iter() {
            if let Some(slot) = kpfds.get_mut(w.idx) {
                slot.events = libc::POLLIN | libc::POLLHUP | libc::POLLERR;
                slot.revents = 0;
            }
        }
        for pw in &pending {
            if let Some(slot) = kpfds.get_mut(pw.idx) {
                let cfd = pw.pending.ctrl_fd();
                slot.fd = cfd;
                slot.events = if pw.pending.is_ctrl_connecting() {
                    libc::POLLOUT | libc::POLLHUP | libc::POLLERR
                } else {
                    libc::POLLIN | libc::POLLHUP | libc::POLLERR
                };
                slot.revents = 0;
            }
        }
        if let Some(wfd) = ext_scope.wake_read_fd() {
            kpfds.push(pollfd {
                fd: wfd,
                events: libc::POLLIN,
                revents: 0,
            });
        }

        let rem_ms = duration_to_poll_ms(remaining_timeout(deadline));
        let nfds_val = nfds_t::try_from(kpfds.len()).unwrap_or(0);
        // SAFETY: `kpfds` is a valid live slice of `nfds_val` `pollfd` entries.
        let rc = unsafe { real_unix::poll(kpfds.as_mut_ptr(), nfds_val, rem_ms) };
        drop(guards);

        if rc < 0 {
            return -1;
        }

        let mut deferred_to_leader = false;
        for (watch_pos, w) in connected.iter().enumerate() {
            if let Some(kp) = kpfds.get(w.idx)
                && kp.revents != 0
            {
                let hup_only = kp.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    && kp.revents & libc::POLLIN == 0;
                match w.conn.core.wake.drain_wakes_ext(
                    w.fd,
                    ext_scope.waker_id(watch_pos),
                    hup_only,
                ) {
                    Ok(true) => {}
                    Ok(false) => deferred_to_leader = true,
                    Err(ShmError::PeerDisconnected) => {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                    Err(_) => {}
                }
            }
        }
        drop(ext_scope);

        let mut total_ready = 0i32;
        for (idx, kp) in kpfds.iter().take(fds.len()).enumerate() {
            if let Some(w) = connected.find_by_idx(idx) {
                let rev = shm_watch_revents(w);
                if let Some(slot) = fds.get_mut(idx) {
                    slot.revents = rev;
                }
                if rev != 0 {
                    total_ready = total_ready.saturating_add(1);
                }
            } else if let Some(pw_pos) = pending.iter().position(|pw| pw.idx == idx) {
                if kp.revents != 0
                    && let Some(pw) = pending.get(pw_pos)
                    && let Some(res) = pw.pending.try_advance(pw.fd)
                {
                    let rev = pending_result_revents(pw.orig_events, &res);
                    if let Some(slot) = fds.get_mut(idx) {
                        slot.revents = rev;
                    }
                    if rev != 0 {
                        total_ready = total_ready.saturating_add(1);
                    }
                    pending.swap_remove(pw_pos);
                }
            } else if kp.revents != 0 {
                if let Some(slot) = fds.get_mut(idx) {
                    slot.revents = kp.revents;
                }
                total_ready = total_ready.saturating_add(1);
            }
        }
        if total_ready > 0 {
            return total_ready;
        }
        if rc == 0 || deadline.is_some_and(|end| Instant::now() >= end) {
            return 0;
        }
        if deferred_to_leader {
            std::thread::yield_now();
        }
    }
}

fn poll_impl(fds_ptr: *mut pollfd, nfds: nfds_t, timeout: Option<Duration>) -> c_int {
    let count = usize::try_from(nfds).unwrap_or(0);
    if count == 0 || fds_ptr.is_null() {
        let ms = duration_to_poll_ms(timeout);
        // SAFETY: passing through empty/null poll directly to real OS `poll(2)`.
        return unsafe { real_unix::poll(fds_ptr, nfds, ms) };
    }
    // SAFETY: caller guarantees `fds_ptr` points to `count` writable `pollfd` structs.
    let fds = unsafe { std::slice::from_raw_parts_mut(fds_ptr, count) };

    // Single pass: collect SHM watches on the stack with zero heap allocations for <= 64 fds.
    let mut watches = WatchList::new();
    let mut pending: Vec<PendingWatch> = Vec::new();
    let mut non_shm_count = 0usize;
    for (idx, p) in fds.iter().enumerate() {
        if p.fd < 0 {
            continue;
        }
        match lookup_entry(p.fd) {
            LookupEntry::Entry(FdEntry::Connected(conn)) => {
                watches.push(ShmWatch {
                    idx,
                    fd: p.fd,
                    want_in: (p.events & (libc::POLLIN | libc::POLLRDNORM | libc::POLLPRI)) != 0,
                    want_out: (p.events & (libc::POLLOUT | libc::POLLWRNORM)) != 0,
                    conn,
                });
            }
            LookupEntry::Entry(FdEntry::Pending(pend)) => {
                pending.push(PendingWatch {
                    idx,
                    fd: p.fd,
                    orig_events: p.events,
                    pending: pend,
                });
            }
            LookupEntry::None | LookupEntry::ForeignChild => {
                non_shm_count = non_shm_count.saturating_add(1);
            }
        }
    }
    if watches.is_empty() && pending.is_empty() {
        let ms = duration_to_poll_ms(timeout);
        // SAFETY: zero SHM fds present; straight pass-through to real `poll(2)`.
        return unsafe { real_unix::poll(fds_ptr, nfds, ms) };
    }
    if !pending.is_empty() {
        return poll_with_pending(fds, &watches, pending, timeout);
    }

    for p in fds.iter_mut() {
        p.revents = 0;
    }

    if non_shm_count == 0 {
        let mut stack_rev = [0i16; INLINE_WATCHES];
        let mut heap_rev = Vec::new();
        let out_rev: &mut [i16] = if count <= INLINE_WATCHES {
            match stack_rev.get_mut(..count) {
                Some(s) => s,
                None => return -1,
            }
        } else {
            heap_rev.resize(count, 0);
            &mut heap_rev
        };
        let rc = poll_all_shm(&watches, timeout, out_rev);
        if rc >= 0 {
            for (p, &rev) in fds.iter_mut().zip(out_rev.iter()) {
                p.revents = rev;
            }
        }
        return rc;
    }

    poll_mixed(fds, &watches, timeout)
}

#[cfg(target_os = "macos")]
type FdMaskWord = u32;
#[cfg(not(target_os = "macos"))]
type FdMaskWord = usize;

const FD_WORD_BITS: usize = std::mem::size_of::<FdMaskWord>() * 8;

/// Visits every set fd `< nfds` in `set_ptr` using word-level `trailing_zeros()`.
unsafe fn for_each_set_fd(set_ptr: *const fd_set, nfds: usize, mut f: impl FnMut(RawFd)) {
    if set_ptr.is_null() || nfds == 0 {
        return;
    }
    let words = nfds.div_ceil(FD_WORD_BITS);
    // SAFETY: caller guarantees `set_ptr` holds at least `words` `FdMaskWord` entries covering `0..nfds`.
    let slice = unsafe { std::slice::from_raw_parts(set_ptr.cast::<FdMaskWord>(), words) };
    for (w_idx, &word) in slice.iter().enumerate() {
        let mut bits = word;
        let base = w_idx.saturating_mul(FD_WORD_BITS);
        while bits != 0 {
            let tz = usize::try_from(bits.trailing_zeros()).unwrap_or(0);
            let fd_usize = base.saturating_add(tz);
            if fd_usize >= nfds {
                break;
            }
            if let Ok(fd) = RawFd::try_from(fd_usize) {
                f(fd);
            }
            bits &= bits.wrapping_sub(1);
        }
    }
}

unsafe fn clear_fd_set(set_ptr: *mut fd_set, nfds: usize) {
    if set_ptr.is_null() || nfds == 0 {
        return;
    }
    let words = nfds.div_ceil(FD_WORD_BITS);
    // SAFETY: caller guarantees `set_ptr` is writable for `words` `FdMaskWord` entries.
    let slice = unsafe { std::slice::from_raw_parts_mut(set_ptr.cast::<FdMaskWord>(), words) };
    slice.fill(0);
}

unsafe fn set_fd_bit(set_ptr: *mut fd_set, fd: RawFd, nfds: usize) {
    if set_ptr.is_null() {
        return;
    }
    let Ok(fd_usize) = usize::try_from(fd) else {
        return;
    };
    if fd_usize >= nfds {
        return;
    }
    let word_idx = fd_usize / FD_WORD_BITS;
    let bit_idx = u32::try_from(fd_usize % FD_WORD_BITS).unwrap_or(0);
    let words = nfds.div_ceil(FD_WORD_BITS);
    // SAFETY: `word_idx < words` and caller guarantees `set_ptr` is writable for `0..nfds`.
    let slice = unsafe { std::slice::from_raw_parts_mut(set_ptr.cast::<FdMaskWord>(), words) };
    if let Some(w) = slice.get_mut(word_idx) {
        *w |= (1 as FdMaskWord) << bit_idx;
    }
}

fn timeval_to_duration(tv: *const timeval) -> Result<Option<Duration>, ()> {
    if tv.is_null() {
        return Ok(None);
    }
    // SAFETY: caller guarantees non-null `tv` points to a readable `timeval`.
    let v = unsafe { *tv };
    if v.tv_sec < 0 || v.tv_usec < 0 || v.tv_usec >= 1_000_000 {
        return Err(());
    }
    let secs = u64::try_from(v.tv_sec).map_err(|_| ())?;
    let usecs = u32::try_from(v.tv_usec).map_err(|_| ())?;
    Ok(Some(Duration::new(secs, usecs.saturating_mul(1000))))
}

fn timespec_to_duration(ts_ptr: *const timespec) -> Result<Option<Duration>, ()> {
    if ts_ptr.is_null() {
        return Ok(None);
    }
    // SAFETY: caller guarantees non-null `ts_ptr` points to a readable `timespec`.
    let ts = unsafe { *ts_ptr };
    let secs = u64::try_from(ts.tv_sec).map_err(|_| ())?;
    let nsecs = u32::try_from(ts.tv_nsec).map_err(|_| ())?;
    if nsecs >= 1_000_000_000 {
        return Err(());
    }
    Ok(Some(Duration::new(secs, nsecs)))
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[inline]
const fn msghdr_iovlen_to_usize(len: usize) -> Option<usize> {
    Some(len)
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
#[inline]
fn msghdr_iovlen_to_usize(len: c_int) -> Option<usize> {
    usize::try_from(len).ok()
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[inline]
const fn msghdr_controllen_to_usize(len: usize) -> usize {
    len
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
#[inline]
fn msghdr_controllen_to_usize(len: socklen_t) -> usize {
    usize::try_from(len).unwrap_or(0)
}

fn shm_writev_common(
    fd: RawFd,
    conn: &ShmFdConn,
    iov: *const iovec,
    cnt: usize,
    flags: c_int,
) -> ssize_t {
    if cnt == 0 {
        return 0;
    }
    if iov.is_null() {
        set_errno(libc::EFAULT);
        return -1;
    }
    // SAFETY: caller guarantees `iov` points to `cnt` valid `iovec` entries.
    let slices = unsafe { std::slice::from_raw_parts(iov, cnt) };

    if !conn.ssl_probed.load(Ordering::Relaxed)
        && conn
            .ssl_probed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    {
        let mut first_buf = [0u8; 8];
        let mut filled = 0usize;
        let mut total_iov_len = 0usize;
        for vec in slices {
            total_iov_len = total_iov_len.saturating_add(vec.iov_len);
            if total_iov_len > PG_SSL_REQUEST.len() {
                break;
            }
            if vec.iov_len > 0 && !vec.iov_base.is_null() {
                // SAFETY: `vec` describes `iov_len` readable bytes.
                let src =
                    unsafe { std::slice::from_raw_parts(vec.iov_base.cast::<u8>(), vec.iov_len) };
                if let Some(dst) = first_buf.get_mut(filled..filled.saturating_add(src.len())) {
                    dst.copy_from_slice(src);
                    filled = filled.saturating_add(src.len());
                }
            }
        }
        if total_iov_len == PG_SSL_REQUEST.len()
            && filled == PG_SSL_REQUEST.len()
            && first_buf == PG_SSL_REQUEST
            && try_tls_tcp_handoff(fd, conn)
        {
            return ssize_t::try_from(PG_SSL_REQUEST.len()).unwrap_or(8);
        }
    }

    let nonblock =
        conn.core.nonblocking.load(Ordering::Acquire) || (flags & libc::MSG_DONTWAIT) != 0;
    let mut total = 0usize;
    let mut tx = conn.lock_tx();
    let mut costs = &conn.costs;
    for vec in slices {
        if vec.iov_len == 0 {
            continue;
        }
        if vec.iov_base.is_null() {
            if total > 0 {
                break;
            }
            drop(tx);
            set_errno(libc::EFAULT);
            return -1;
        }
        // SAFETY: each `iovec` describes `iov_len` readable bytes at `iov_base`.
        let src = unsafe { std::slice::from_raw_parts(vec.iov_base.cast::<u8>(), vec.iov_len) };
        let res = if nonblock {
            tx.try_send_stream(&conn.core, src, &mut costs, fd)
        } else {
            tx.send_blocking(&conn.core, src, None, &mut costs, fd)
        };
        match res {
            Ok(n) => {
                total = total.saturating_add(n);
                if n < src.len() {
                    break;
                }
            }
            Err(err) => {
                if total > 0 {
                    break;
                }
                drop(tx);
                set_errno(map_shm_errno(&err));
                return -1;
            }
        }
    }
    ssize_t::try_from(total).unwrap_or(ssize_t::MAX)
}

fn shm_readv_common(
    fd: RawFd,
    conn: &ShmFdConn,
    iov: *const iovec,
    cnt: usize,
    flags: c_int,
) -> ssize_t {
    if cnt == 0 {
        return 0;
    }
    if iov.is_null() {
        set_errno(libc::EFAULT);
        return -1;
    }
    // SAFETY: caller guarantees `iov` points to `cnt` valid `iovec` entries.
    let slices = unsafe { std::slice::from_raw_parts(iov, cnt) };
    let peek = (flags & libc::MSG_PEEK) != 0;
    let nonblock =
        conn.core.nonblocking.load(Ordering::Acquire) || (flags & libc::MSG_DONTWAIT) != 0;
    let mut total = 0usize;
    let mut rx = conn.lock_rx();
    let mut costs = &conn.costs;
    for vec in slices {
        if vec.iov_len == 0 {
            continue;
        }
        if vec.iov_base.is_null() {
            if total > 0 {
                break;
            }
            drop(rx);
            set_errno(libc::EFAULT);
            return -1;
        }
        // SAFETY: each `iovec` describes `iov_len` writable bytes at `iov_base`.
        let dst = unsafe { std::slice::from_raw_parts_mut(vec.iov_base.cast::<u8>(), vec.iov_len) };
        let res = if total > 0 || nonblock {
            match rx.try_recv_stream(&conn.core, dst, peek, &mut costs, fd) {
                Ok(Some(n)) => Ok(n),
                Ok(None) => Err(ShmError::WouldBlock),
                Err(e) => Err(e),
            }
        } else {
            rx.recv_blocking(&conn.core, dst, peek, None, &mut costs, fd)
        };
        match res {
            Ok(0) => break,
            Ok(n) => {
                total = total.saturating_add(n);
                if peek || n < dst.len() {
                    break;
                }
            }
            Err(err) => {
                if total > 0 {
                    break;
                }
                drop(rx);
                set_errno(map_shm_errno(&err));
                return -1;
            }
        }
    }
    ssize_t::try_from(total).unwrap_or(ssize_t::MAX)
}

fn select_with_timeout(
    nfds: c_int,
    readfds: *mut fd_set,
    writefds: *mut fd_set,
    exceptfds: *mut fd_set,
    timeout: Option<Duration>,
    watches: &WatchList,
    non_shm_seen: bool,
) -> c_int {
    let nfds_usize = usize::try_from(nfds).unwrap_or(0);

    // Fast path: 100% of watched fds are SHM fds (100% of `pgbench` worker threads on macOS!).
    if !non_shm_seen {
        let mut stack_rev = [0i16; INLINE_WATCHES];
        let mut heap_rev = Vec::new();
        let out_rev: &mut [i16] = if watches.len() <= INLINE_WATCHES {
            match stack_rev.get_mut(..watches.len()) {
                Some(s) => s,
                None => return -1,
            }
        } else {
            heap_rev.resize(watches.len(), 0);
            &mut heap_rev
        };

        let rc = poll_all_shm(watches, timeout, out_rev);
        if rc < 0 {
            return -1;
        }

        // SAFETY: updating caller's output `fd_set` bitmasks per POSIX `select(2)`.
        unsafe {
            clear_fd_set(readfds, nfds_usize);
            clear_fd_set(writefds, nfds_usize);
            clear_fd_set(exceptfds, nfds_usize);
        }
        let mut total_bits = 0i32;
        for w in watches.iter() {
            let rev = out_rev.get(w.idx).copied().unwrap_or(0);
            if w.want_in && (rev & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
                // SAFETY: `w.fd < nfds_usize` and `readfds` was non-null when `want_in` was set.
                unsafe { set_fd_bit(readfds, w.fd, nfds_usize) };
                total_bits = total_bits.saturating_add(1);
            }
            if w.want_out && (rev & (libc::POLLOUT | libc::POLLERR)) != 0 {
                // SAFETY: `w.fd < nfds_usize` and `writefds` was non-null when `want_out` was set.
                unsafe { set_fd_bit(writefds, w.fd, nfds_usize) };
                total_bits = total_bits.saturating_add(1);
            }
        }
        return total_bits;
    }

    // Mixed / pending path: translate to `poll_impl`-equivalent `pollfd` wait and map bits back.
    let mut pfds: Vec<pollfd> = Vec::new();
    let mut add_pfd = |fd: RawFd, ev: i16| {
        if let Some(existing) = pfds.iter_mut().find(|p| p.fd == fd) {
            existing.events |= ev;
        } else {
            pfds.push(pollfd {
                fd,
                events: ev,
                revents: 0,
            });
        }
    };
    // SAFETY: caller upholds `select(2)` `fd_set` bounds.
    unsafe {
        for_each_set_fd(readfds, nfds_usize, |fd| add_pfd(fd, libc::POLLIN));
        for_each_set_fd(writefds, nfds_usize, |fd| add_pfd(fd, libc::POLLOUT));
        for_each_set_fd(exceptfds, nfds_usize, |fd| add_pfd(fd, libc::POLLPRI));
    }

    let mut mixed_watches = WatchList::new();
    let mut pending_watches: Vec<PendingWatch> = Vec::new();
    for (idx, p) in pfds.iter().enumerate() {
        match lookup_entry(p.fd) {
            LookupEntry::Entry(FdEntry::Connected(conn)) => {
                mixed_watches.push(ShmWatch {
                    idx,
                    fd: p.fd,
                    want_in: (p.events & libc::POLLIN) != 0,
                    want_out: (p.events & libc::POLLOUT) != 0,
                    conn,
                });
            }
            LookupEntry::Entry(FdEntry::Pending(pend)) => {
                pending_watches.push(PendingWatch {
                    idx,
                    fd: p.fd,
                    orig_events: p.events,
                    pending: pend,
                });
            }
            LookupEntry::None | LookupEntry::ForeignChild => {}
        }
    }

    let rc = if !pending_watches.is_empty() {
        poll_with_pending(&mut pfds, &mixed_watches, pending_watches, timeout)
    } else {
        poll_mixed(&mut pfds, &mixed_watches, timeout)
    };
    if rc < 0 {
        return -1;
    }
    // SAFETY: updating caller's output `fd_set` bitmasks per POSIX `select(2)`.
    unsafe {
        clear_fd_set(readfds, nfds_usize);
        clear_fd_set(writefds, nfds_usize);
        clear_fd_set(exceptfds, nfds_usize);
    }
    let mut total_bits = 0i32;
    for p in &pfds {
        if (p.events & libc::POLLIN) != 0
            && (p.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0
        {
            // SAFETY: `p.fd < nfds_usize`.
            unsafe { set_fd_bit(readfds, p.fd, nfds_usize) };
            total_bits = total_bits.saturating_add(1);
        }
        if (p.events & libc::POLLOUT) != 0 && (p.revents & (libc::POLLOUT | libc::POLLERR)) != 0 {
            // SAFETY: `p.fd < nfds_usize`.
            unsafe { set_fd_bit(writefds, p.fd, nfds_usize) };
            total_bits = total_bits.saturating_add(1);
        }
        if (p.events & libc::POLLPRI) != 0 && (p.revents & libc::POLLPRI) != 0 {
            // SAFETY: `p.fd < nfds_usize`.
            unsafe { set_fd_bit(exceptfds, p.fd, nfds_usize) };
            total_bits = total_bits.saturating_add(1);
        }
    }
    total_bits
}

fn collect_select_watches(
    nfds_usize: usize,
    readfds: *const fd_set,
    writefds: *const fd_set,
    exceptfds: *const fd_set,
) -> (WatchList, bool, bool) {
    let mut watches = WatchList::new();
    let mut non_shm_seen = false;
    let mut pending_seen = false;
    let mut collect_fd = |fd: RawFd, want_in: bool, want_out: bool| {
        if let Some(existing) = watches.find_by_fd_mut(fd) {
            existing.want_in |= want_in;
            existing.want_out |= want_out;
        } else {
            match lookup_entry(fd) {
                LookupEntry::Entry(FdEntry::Connected(conn)) => {
                    let idx = watches.len();
                    watches.push(ShmWatch {
                        idx,
                        fd,
                        want_in,
                        want_out,
                        conn,
                    });
                }
                LookupEntry::Entry(FdEntry::Pending(_)) => {
                    pending_seen = true;
                    non_shm_seen = true;
                }
                LookupEntry::None | LookupEntry::ForeignChild => {
                    non_shm_seen = true;
                }
            }
        }
    };
    // SAFETY: caller upholds `select(2)` `fd_set` bounds for `0..nfds_usize`.
    unsafe {
        for_each_set_fd(readfds, nfds_usize, |fd| collect_fd(fd, true, false));
        for_each_set_fd(writefds, nfds_usize, |fd| collect_fd(fd, false, true));
        for_each_set_fd(exceptfds, nfds_usize, |fd| collect_fd(fd, false, false));
    }
    (watches, non_shm_seen, pending_seen)
}

fn select_impl(
    nfds: c_int,
    readfds: *mut fd_set,
    writefds: *mut fd_set,
    exceptfds: *mut fd_set,
    timeout_ptr: *mut timeval,
) -> c_int {
    if nfds < 0 {
        set_errno(libc::EINVAL);
        return -1;
    }
    let nfds_usize = usize::try_from(nfds).unwrap_or(0);
    if nfds_usize == 0 {
        // SAFETY: `nfds == 0` is a pure sleep idiom; pass straight to real `select(2)`.
        return unsafe { real_unix::select(nfds, readfds, writefds, exceptfds, timeout_ptr) };
    }
    let (watches, non_shm_seen, pending_seen) =
        collect_select_watches(nfds_usize, readfds, writefds, exceptfds);
    if watches.is_empty() && !pending_seen {
        // SAFETY: zero SHM fds watched; straight pass-through to real `select(2)`.
        return unsafe { real_unix::select(nfds, readfds, writefds, exceptfds, timeout_ptr) };
    }
    let timeout = match timeval_to_duration(timeout_ptr) {
        Ok(t) => t,
        Err(()) => {
            set_errno(libc::EINVAL);
            return -1;
        }
    };
    select_with_timeout(
        nfds,
        readfds,
        writefds,
        exceptfds,
        timeout,
        &watches,
        non_shm_seen,
    )
}

/// Resolves `fd` for an I/O call: promotes a `Pending` non-blocking connect if ready, returns
/// `Err(errno)` if still in progress or inherited by a forked child, or `Ok(None)` for regular fds.
fn resolve_io_conn(fd: RawFd) -> Result<Option<Arc<ShmFdConn>>, c_int> {
    match lookup_entry(fd) {
        LookupEntry::None => Ok(None),
        LookupEntry::ForeignChild => Err(libc::EPERM),
        LookupEntry::Entry(FdEntry::Connected(conn)) => Ok(Some(conn)),
        LookupEntry::Entry(FdEntry::Pending(pend)) => match pend.try_advance(fd) {
            None => Err(libc::EAGAIN),
            Some(PendingResult::Promoted(conn)) => Ok(Some(conn)),
            Some(PendingResult::FallbackConnected | PendingResult::FallbackInProgress) => Ok(None),
            Some(PendingResult::Failed(err)) => {
                let _ = remove_entry(fd);
                Err(if err == 0 { libc::ENOTCONN } else { err })
            }
        },
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn amphora_is_shm_fd(fd: c_int) -> c_int {
    let fgen = current_fork_gen();
    c_int::from(lookup_slot(fd).is_some_and(|s| s.is_occupied_for_gen(fgen)))
}

/// Interposes `connect(2)` to auto-upgrade local `.s.PGSQL.<port>` Unix sockets and scoped loopback
/// TCP (`127.0.0.1:<port>` / `::1:<port>`) streams to `--pg-shm` with transparent fallback.
///
/// # Safety
/// Caller must uphold POSIX `connect(2)` pointer invariants for `addr` and `addrlen`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_connect(
    fd: c_int,
    addr: *const sockaddr,
    addrlen: socklen_t,
) -> c_int {
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant call from inside the shim itself; pass directly to OS `connect`.
        return unsafe { real_unix::connect(fd, addr, addrlen) };
    };

    if let LookupEntry::Entry(FdEntry::Pending(pend)) = lookup_entry(fd) {
        return match pend.try_advance(fd) {
            None => {
                set_errno(libc::EALREADY);
                -1
            }
            Some(PendingResult::Promoted(_) | PendingResult::FallbackConnected) => 0,
            Some(PendingResult::FallbackInProgress) => {
                set_errno(libc::EALREADY);
                -1
            }
            Some(PendingResult::Failed(err)) => {
                let _ = remove_entry(fd);
                set_errno(err);
                -1
            }
        };
    }

    if let Some(target) = parse_connect_target(addr, addrlen) {
        let expected_tcp_port = match target {
            ConnectTarget::LoopbackTcp { port } => Some(port),
            ConnectTarget::UnixSocket(_) => None,
        };
        let is_loopback_tcp = expected_tcp_port.is_some();
        if !is_loopback_tcp || is_stream_socket(fd) {
            let candidates = resolve_typed_candidates(&target, &ShmEnvConfig::from_env());
            if !candidates.is_empty() {
                // SAFETY: querying flags on caller's open socket fd.
                let orig_fd_flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFD) };
                // SAFETY: querying status flags on caller's open socket fd.
                let orig_fl_flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFL) };
                let nonblocking = orig_fl_flags >= 0 && (orig_fl_flags & libc::O_NONBLOCK) != 0;
                // SAFETY: caller upholds `connect(2)` `addr`/`addrlen` readability.
                let saved_orig = unsafe { SavedSockAddr::from_raw(addr, addrlen) };

                if nonblocking && let Some(saved) = saved_orig {
                    match try_upgrade_connect_nonblocking(
                        fd,
                        candidates,
                        expected_tcp_port,
                        saved,
                        is_loopback_tcp,
                        orig_fd_flags,
                        &target,
                    ) {
                        UpgradeOutcome::Connected => return 0,
                        UpgradeOutcome::InProgress => {
                            set_errno(libc::EINPROGRESS);
                            return -1;
                        }
                        UpgradeOutcome::Fallback => {}
                    }
                } else {
                    let saved_peer = if is_loopback_tcp { saved_orig } else { None };
                    for cand in candidates {
                        match try_upgrade_connect_blocking(
                            fd,
                            &cand,
                            expected_tcp_port,
                            saved_peer,
                            is_loopback_tcp,
                            orig_fd_flags,
                        ) {
                            Ok(()) => {
                                if debug_log_enabled() {
                                    debug_log(&format!(
                                        "[amphora-pq-shm] upgraded fd={fd} ({target:?}) -> {}\n",
                                        cand.path.display()
                                    ));
                                }
                                return 0;
                            }
                            Err(err) => {
                                if debug_log_enabled() {
                                    debug_log(&format!(
                                        "[amphora-pq-shm] fallback fd={fd} ({target:?} -> {}): {err}\n",
                                        cand.path.display()
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    // SAFETY: transparent fallback to real OS `connect(2)` with untouched `fd` and arguments.
    unsafe { real_unix::connect(fd, addr, addrlen) }
}

/// Interposes `read(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `read(2)` buffer invariants for `buf` and `count`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_read(
    fd: c_int,
    buf: *mut c_void,
    count: size_t,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => return shm_recv_common(fd, &conn, buf, count, 0),
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `read(2)`.
    unsafe { real_unix::read(fd, buf, count) }
}

/// Interposes `recv(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `recv(2)` buffer invariants for `buf` and `len`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_recv(
    fd: c_int,
    buf: *mut c_void,
    len: size_t,
    flags: c_int,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => return shm_recv_common(fd, &conn, buf, len, flags),
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `recv(2)`.
    unsafe { real_unix::recv(fd, buf, len, flags) }
}

/// Interposes `recvfrom(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `recvfrom(2)` buffer and address-pointer invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_recvfrom(
    fd: c_int,
    buf: *mut c_void,
    len: size_t,
    flags: c_int,
    src_addr: *mut sockaddr,
    addrlen: *mut socklen_t,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => {
                let n = shm_recv_common(fd, &conn, buf, len, flags);
                if n >= 0 && !src_addr.is_null() && !addrlen.is_null() {
                    // SAFETY: stream sockets do not populate peer address on `recvfrom`; set length 0.
                    unsafe { *addrlen = 0 };
                }
                return n;
            }
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `recvfrom(2)`.
    unsafe { real_unix::recvfrom(fd, buf, len, flags, src_addr, addrlen) }
}

/// Interposes `write(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `write(2)` buffer invariants for `buf` and `count`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_write(
    fd: c_int,
    buf: *const c_void,
    count: size_t,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => return shm_send_common(fd, &conn, buf, count, 0),
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `write(2)`.
    unsafe { real_unix::write(fd, buf, count) }
}

/// Interposes `send(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `send(2)` buffer invariants for `buf` and `len`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_send(
    fd: c_int,
    buf: *const c_void,
    len: size_t,
    flags: c_int,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => return shm_send_common(fd, &conn, buf, len, flags),
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `send(2)`.
    unsafe { real_unix::send(fd, buf, len, flags) }
}

/// Interposes `sendto(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `sendto(2)` buffer and address-pointer invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_sendto(
    fd: c_int,
    buf: *const c_void,
    len: size_t,
    flags: c_int,
    dest_addr: *const sockaddr,
    addrlen: socklen_t,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => return shm_send_common(fd, &conn, buf, len, flags),
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `sendto(2)`.
    unsafe { real_unix::sendto(fd, buf, len, flags, dest_addr, addrlen) }
}

/// Interposes `readv(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `readv(2)` `iovec` slice invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_readv(
    fd: c_int,
    iov: *const iovec,
    iovcnt: c_int,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => {
                let Ok(cnt) = usize::try_from(iovcnt) else {
                    set_errno(libc::EINVAL);
                    return -1;
                };
                return shm_readv_common(fd, &conn, iov, cnt, 0);
            }
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `readv(2)`.
    unsafe { real_unix::readv(fd, iov, iovcnt) }
}

/// Interposes `recvmsg(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `recvmsg(2)` `msghdr` and `iovec` pointer invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_recvmsg(
    fd: c_int,
    msg: *mut msghdr,
    flags: c_int,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => {
                if msg.is_null() {
                    set_errno(libc::EFAULT);
                    return -1;
                }
                // SAFETY: caller passed a live mutable `msghdr`.
                let hdr = unsafe { &mut *msg };
                let Some(cnt) = msghdr_iovlen_to_usize(hdr.msg_iovlen) else {
                    set_errno(libc::EMSGSIZE);
                    return -1;
                };
                let n = shm_readv_common(fd, &conn, hdr.msg_iov, cnt, flags);
                if n >= 0 {
                    hdr.msg_flags = 0;
                    hdr.msg_controllen = 0;
                    if !hdr.msg_name.is_null() {
                        hdr.msg_namelen = 0;
                    }
                }
                return n;
            }
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `recvmsg(2)`.
    unsafe { real_unix::recvmsg(fd, msg, flags) }
}

/// Interposes `sendmsg(2)` on registered shared-memory descriptors.
///
/// Ancillary control messages (`msg_controllen > 0`, e.g. `SCM_RIGHTS`) are refused with
/// `EOPNOTSUPP` rather than silently dropped.
///
/// # Safety
/// Caller must uphold POSIX `sendmsg(2)` `msghdr` and `iovec` pointer invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_sendmsg(
    fd: c_int,
    msg: *const msghdr,
    flags: c_int,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => {
                if msg.is_null() {
                    set_errno(libc::EFAULT);
                    return -1;
                }
                // SAFETY: caller passed a live readable `msghdr`.
                let hdr = unsafe { &*msg };
                if msghdr_controllen_to_usize(hdr.msg_controllen) > 0 {
                    set_errno(libc::EOPNOTSUPP);
                    return -1;
                }
                let Some(cnt) = msghdr_iovlen_to_usize(hdr.msg_iovlen) else {
                    set_errno(libc::EMSGSIZE);
                    return -1;
                };
                return shm_writev_common(fd, &conn, hdr.msg_iov, cnt, flags);
            }
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `sendmsg(2)`.
    unsafe { real_unix::sendmsg(fd, msg, flags) }
}

/// Interposes `writev(2)` on registered shared-memory descriptors.
///
/// # Safety
/// Caller must uphold POSIX `writev(2)` `iovec` slice invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_writev(
    fd: c_int,
    iov: *const iovec,
    iovcnt: c_int,
) -> ssize_t {
    if let Some(_guard) = ShimGuard::try_enter() {
        match resolve_io_conn(fd) {
            Ok(Some(conn)) => {
                let Ok(cnt) = usize::try_from(iovcnt) else {
                    set_errno(libc::EINVAL);
                    return -1;
                };
                return shm_writev_common(fd, &conn, iov, cnt, 0);
            }
            Err(err) => {
                set_errno(err);
                return -1;
            }
            Ok(None) => {}
        }
    }
    // SAFETY: non-SHM fd or re-entrant shim call; forward to real `writev(2)`.
    unsafe { real_unix::writev(fd, iov, iovcnt) }
}

/// Interposes `poll(2)` to service SHM descriptors in user space before kernel parking.
///
/// # Safety
/// Caller must uphold POSIX `poll(2)` slice invariants for `fds` and `nfds`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_poll(
    fds: *mut pollfd,
    nfds: nfds_t,
    timeout: c_int,
) -> c_int {
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant shim call; forward directly to real `poll(2)`.
        return unsafe { real_unix::poll(fds, nfds, timeout) };
    };
    let dur = if timeout < 0 {
        None
    } else {
        Some(Duration::from_millis(u64::try_from(timeout).unwrap_or(0)))
    };
    poll_impl(fds, nfds, dur)
}

/// Interposes `select(2)` to service SHM descriptors in user space before kernel parking.
///
/// # Safety
/// Caller must uphold POSIX `select(2)` `fd_set` and `timeval` pointer invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_select(
    nfds: c_int,
    readfds: *mut fd_set,
    writefds: *mut fd_set,
    exceptfds: *mut fd_set,
    timeout: *mut timeval,
) -> c_int {
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant shim call; forward directly to real `select(2)`.
        return unsafe { real_unix::select(nfds, readfds, writefds, exceptfds, timeout) };
    };
    select_impl(nfds, readfds, writefds, exceptfds, timeout)
}

/// Interposes `pselect(2)` to service SHM descriptors in user space (and with Dekker doorbells
/// when a non-null `sigmask` requires kernel atomic signal-mask delivery).
///
/// # Safety
/// Caller must uphold POSIX `pselect(2)` pointer invariants.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_pselect(
    nfds: c_int,
    readfds: *mut fd_set,
    writefds: *mut fd_set,
    exceptfds: *mut fd_set,
    timeout: *const timespec,
    sigmask: *const sigset_t,
) -> c_int {
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant shim call; forward directly to real `pselect(2)`.
        return unsafe { real_unix::pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) };
    };
    if nfds < 0 {
        set_errno(libc::EINVAL);
        return -1;
    }
    let nfds_usize = usize::try_from(nfds).unwrap_or(0);
    if nfds_usize == 0 {
        // SAFETY: `nfds == 0` is a pure sleep idiom; pass straight to real `pselect(2)`.
        return unsafe { real_unix::pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) };
    }
    let (watches, non_shm_seen, pending_seen) =
        collect_select_watches(nfds_usize, readfds, writefds, exceptfds);
    if watches.is_empty() && !pending_seen {
        // SAFETY: zero SHM fds watched; straight pass-through to real `pselect(2)`.
        return unsafe { real_unix::pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) };
    }
    let dur = match timespec_to_duration(timeout) {
        Ok(d) => d,
        Err(()) => {
            set_errno(libc::EINVAL);
            return -1;
        }
    };
    if sigmask.is_null() || pending_seen {
        return select_with_timeout(
            nfds,
            readfds,
            writefds,
            exceptfds,
            dur,
            &watches,
            non_shm_seen,
        );
    }
    // Custom `sigmask`: check SHM rings immediately; otherwise arm Dekker guards and delegate to
    // kernel `pselect(2)` with atomic `sigmask` delivery.
    let mut imm_ready = 0i32;
    for w in watches.iter() {
        if shm_watch_revents(w) != 0 {
            imm_ready = imm_ready.saturating_add(1);
        }
    }
    if imm_ready > 0 {
        return select_with_timeout(
            nfds,
            readfds,
            writefds,
            exceptfds,
            Some(Duration::ZERO),
            &watches,
            non_shm_seen,
        );
    }
    let mut ext_guards: Vec<ExtPollerGuard<'_, os_unix::UnixExtWaker>> =
        Vec::with_capacity(watches.len());
    for w in watches.iter() {
        if let Some(g) = w.conn.core.wake.try_enter_ext_uncontended() {
            ext_guards.push(g);
        } else {
            ext_guards.push(w.conn.core.wake.enter_ext(None));
        }
    }
    let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(watches.len().saturating_mul(2));
    for w in watches.iter() {
        if w.want_in {
            guards.push(ParkGuard::arm(
                ParkDir::Rx,
                w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                &w.conn.core.wake,
            ));
        }
        if w.want_out {
            guards.push(ParkGuard::arm(
                ParkDir::Tx,
                w.conn.core.mapping.atomic_u32(w.conn.core.tx.prod_parked),
                &w.conn.core.wake,
            ));
        }
    }
    if watches.iter().any(|w| shm_watch_revents(w) != 0) {
        drop(guards);
        drop(ext_guards);
        return select_with_timeout(
            nfds,
            readfds,
            writefds,
            exceptfds,
            Some(Duration::ZERO),
            &watches,
            non_shm_seen,
        );
    }
    // SAFETY: kernel `pselect` handles atomic `sigmask`; doorbell fds wake on peer ring activity.
    let rc = unsafe { real_unix::pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) };
    drop(guards);
    if rc > 0 {
        for (watch_pos, w) in watches.iter().enumerate() {
            let wid = ext_guards.get(watch_pos).and_then(ExtPollerGuard::waker_id);
            if let Err(ShmError::PeerDisconnected) =
                w.conn.core.wake.drain_wakes_ext(w.fd, wid, false)
            {
                w.conn.core.ctrl_eof.store(true, Ordering::Release);
            }
        }
    }
    drop(ext_guards);
    rc
}

/// Interposes `fcntl(fd, F_GETFL)` on registered shared-memory descriptors.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `fcntl(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_fcntl_getfl(fd: c_int) -> c_int {
    // SAFETY: querying real status flags on `fd`.
    let flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFL) };
    if flags < 0 {
        return flags;
    }
    match lookup_entry(fd) {
        LookupEntry::Entry(FdEntry::Connected(conn)) => {
            if conn.core.nonblocking.load(Ordering::Acquire) {
                return flags | libc::O_NONBLOCK;
            }
            return flags & !libc::O_NONBLOCK;
        }
        LookupEntry::Entry(FdEntry::Pending(pend)) => {
            if pend.nonblocking.load(Ordering::Acquire) {
                return flags | libc::O_NONBLOCK;
            }
            return flags & !libc::O_NONBLOCK;
        }
        LookupEntry::None | LookupEntry::ForeignChild => {}
    }
    flags
}

/// Interposes `fcntl(fd, F_SETFL, flags)` on registered shared-memory descriptors.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `fcntl(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_fcntl_setfl(fd: c_int, flags: c_int) -> c_int {
    match lookup_entry(fd) {
        LookupEntry::Entry(FdEntry::Connected(conn)) => {
            let nonblock = (flags & libc::O_NONBLOCK) != 0;
            conn.core.nonblocking.store(nonblock, Ordering::Release);
            // Keep the underlying doorbell socket non-blocking while honoring caller's other flags.
            // SAFETY: updating non-`O_NONBLOCK` status flags on the underlying `ctrl` fd.
            return unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
        }
        LookupEntry::Entry(FdEntry::Pending(pend)) => {
            let nonblock = (flags & libc::O_NONBLOCK) != 0;
            pend.nonblocking.store(nonblock, Ordering::Release);
            // SAFETY: updating status flags on the untouched caller socket.
            return unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, flags) };
        }
        LookupEntry::None | LookupEntry::ForeignChild => {}
    }
    // SAFETY: non-SHM fd; forward directly to real `fcntl(F_SETFL)`.
    unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, flags) }
}

/// Interposes `fcntl(fd, F_DUPFD[_CLOEXEC], min_fd)` on registered shared-memory descriptors.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `fcntl(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_fcntl_dupfd(
    fd: c_int,
    cmd: c_int,
    min_fd: c_int,
) -> c_int {
    // SAFETY: executing `F_DUPFD` / `F_DUPFD_CLOEXEC` on real fd.
    let new_fd = unsafe { real_unix::fcntl_int(fd, cmd, min_fd) };
    if new_fd >= 0
        && let LookupEntry::Entry(entry) = lookup_entry(fd)
        && let Some(prev) = register_entry(new_fd, entry)
    {
        close_replaced_entry(prev, new_fd);
    }
    new_fd
}

/// Interposes `ioctl(fd, FIONBIO, val)` on registered shared-memory descriptors.
///
/// # Safety
/// `val` must be null or point to a readable `c_int`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_ioctl_fionbio(fd: c_int, val: *mut c_int) -> c_int {
    match lookup_entry(fd) {
        LookupEntry::Entry(FdEntry::Connected(conn)) => {
            if val.is_null() {
                set_errno(libc::EFAULT);
                return -1;
            }
            // SAFETY: caller passed a live `*mut c_int` for `FIONBIO`.
            let nonblock = unsafe { *val != 0 };
            conn.core.nonblocking.store(nonblock, Ordering::Release);
            return 0;
        }
        LookupEntry::Entry(FdEntry::Pending(pend)) => {
            if val.is_null() {
                set_errno(libc::EFAULT);
                return -1;
            }
            // SAFETY: caller passed a live `*mut c_int` for `FIONBIO`.
            let nonblock = unsafe { *val != 0 };
            pend.nonblocking.store(nonblock, Ordering::Release);
            // SAFETY: keep untouched socket consistent in case of OS connect fallback.
            return unsafe { real_unix::ioctl_ptr(fd, libc::FIONBIO, val.cast()) };
        }
        LookupEntry::None | LookupEntry::ForeignChild => {}
    }
    // SAFETY: non-SHM fd; forward to real `ioctl(FIONBIO)`.
    unsafe { real_unix::ioctl_ptr(fd, libc::FIONBIO, val.cast()) }
}

/// Interposes `getsockopt(2)`, reporting `SO_ERROR` on registered/pending SHM sockets.
///
/// # Safety
/// Caller must uphold POSIX `getsockopt(2)` pointer invariants for `optval` and `optlen`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_getsockopt(
    fd: c_int,
    level: c_int,
    optname: c_int,
    optval: *mut c_void,
    optlen: *mut socklen_t,
) -> c_int {
    if level == libc::SOL_SOCKET && optname == libc::SO_ERROR {
        let report_err = |code: c_int| {
            if !optval.is_null() && !optlen.is_null() {
                let need = socklen_t::try_from(std::mem::size_of::<c_int>()).unwrap_or(4);
                // SAFETY: caller provided writable `optlen` and `optval` buffers.
                let avail = unsafe { *optlen };
                if avail >= need {
                    // SAFETY: `optval` has space for one `c_int`.
                    unsafe {
                        std::ptr::write_unaligned(optval.cast::<c_int>(), code);
                        *optlen = need;
                    }
                }
            }
            0
        };
        match lookup_entry(fd) {
            LookupEntry::Entry(FdEntry::Connected(_)) => return report_err(0),
            LookupEntry::Entry(FdEntry::Pending(pend)) => {
                if let Some(err) = pend.take_failed_errno() {
                    let _ = remove_entry(fd);
                    return report_err(err);
                }
                match pend.try_advance(fd) {
                    None | Some(PendingResult::Promoted(_) | PendingResult::FallbackConnected) => {
                        return report_err(0);
                    }
                    Some(PendingResult::Failed(err)) => {
                        let _ = remove_entry(fd);
                        return report_err(err);
                    }
                    Some(PendingResult::FallbackInProgress) => {}
                }
            }
            LookupEntry::None | LookupEntry::ForeignChild => {}
        }
    }
    // SAFETY: forward other options and non-SHM fds to real `getsockopt(2)`.
    unsafe { real_unix::getsockopt(fd, level, optname, optval, optlen) }
}

/// Interposes `setsockopt(2)`, honoring TCP-level hints (`TCP_NODELAY`, `SO_KEEPALIVE`) cleanly
/// for loopback-upgraded SHM sockets and forwarding all other options to the doorbell socket.
///
/// # Safety
/// Caller must uphold POSIX `setsockopt(2)` pointer invariants for `optval` and `optlen`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_setsockopt(
    fd: c_int,
    level: c_int,
    optname: c_int,
    optval: *const c_void,
    optlen: socklen_t,
) -> c_int {
    if (level == libc::IPPROTO_TCP || (level == libc::SOL_SOCKET && optname == libc::SO_KEEPALIVE))
        && lookup_conn(fd).is_some()
    {
        return 0;
    }
    // SAFETY: caller upholds `setsockopt(2)` pointer invariants.
    unsafe { real_unix::setsockopt(fd, level, optname, optval, optlen) }
}

/// Interposes `getsockname(2)`, returning the preserved loopback address for upgraded TCP sockets
/// and delegating `AF_UNIX` sockets to the kernel.
///
/// # Safety
/// Caller must uphold POSIX `getsockname(2)` pointer invariants for `addr` and `addrlen`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_getsockname(
    fd: c_int,
    addr: *mut sockaddr,
    addrlen: *mut socklen_t,
) -> c_int {
    if let Some(conn) = lookup_conn(fd)
        && let Some(saved) = conn.orig_peer
    {
        // SAFETY: caller upholds `getsockname(2)` output buffer invariants.
        return unsafe { saved.copy_to(addr, addrlen) };
    }
    // SAFETY: underlying `fd` is a real connected `AF_UNIX` socket; delegate to kernel.
    unsafe { real_unix::getsockname(fd, addr, addrlen) }
}

/// Interposes `getpeername(2)`, returning the preserved loopback address for upgraded TCP sockets
/// and delegating `AF_UNIX` sockets to the kernel.
///
/// # Safety
/// Caller must uphold POSIX `getpeername(2)` pointer invariants for `addr` and `addrlen`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_getpeername(
    fd: c_int,
    addr: *mut sockaddr,
    addrlen: *mut socklen_t,
) -> c_int {
    if let Some(conn) = lookup_conn(fd)
        && let Some(saved) = conn.orig_peer
    {
        // SAFETY: caller upholds `getpeername(2)` output buffer invariants.
        return unsafe { saved.copy_to(addr, addrlen) };
    }
    // SAFETY: underlying `fd` is a real connected `AF_UNIX` socket; delegate to kernel.
    unsafe { real_unix::getpeername(fd, addr, addrlen) }
}

/// Interposes `shutdown(2)`, publishing the SHM closed flag on write/duplex shutdown from the
/// owning process only (forked children never shut down a parent's shared connection).
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `shutdown(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_shutdown(fd: c_int, how: c_int) -> c_int {
    if let Some(_guard) = ShimGuard::try_enter() {
        match lookup_entry(fd) {
            LookupEntry::ForeignChild => {
                set_errno(libc::EPERM);
                return -1;
            }
            LookupEntry::Entry(FdEntry::Connected(conn)) => {
                if current_pid() != conn.owner_pid {
                    set_errno(libc::EPERM);
                    return -1;
                }
                if how == libc::SHUT_WR || how == libc::SHUT_RDWR {
                    conn.core.close_with_fd(fd);
                    return 0;
                }
            }
            LookupEntry::Entry(FdEntry::Pending(_)) | LookupEntry::None => {}
        }
    }
    // SAFETY: non-SHM fd or read-only shutdown; forward to real `shutdown(2)`.
    unsafe { real_unix::shutdown(fd, how) }
}

/// Interposes `close(2)`, detaching and closing registered SHM mappings before OS close.
///
/// Forked children NEVER write the shared SHM closed flag or `shutdown()` the parent's wake
/// socket; they only unmap their own local mapping and close their own descriptor.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `close(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_close(fd: c_int) -> c_int {
    #[cfg(target_os = "linux")]
    linux_preload::clear_epfd(fd);
    #[cfg(target_os = "macos")]
    macos_kqueue::clear_kq(fd);
    if let Some(slot) = lookup_slot(fd) {
        let cur_gen = current_fork_gen();
        let slot_gen = slot.owner_gen.load(Ordering::Acquire);
        if slot_gen == 0 {
            // Empty slot; bypass spinlock completely.
        } else if slot_gen != cur_gen {
            // Normal `fork()` child closing an inherited descriptor: async-signal-safe path —
            // never acquire locks, never touch allocator, never set SHM closed flag or shutdown
            // the parent's live wake socket.
            // SAFETY: closing only the child process's own file descriptor.
            return unsafe { real_unix::close(fd) };
        } else if let Some(peeked) = slot.get_cloned() {
            let cur_pid = current_pid();
            if cur_pid != peeked.owner_pid() {
                // `vfork()` child (same `fork_gen`, different PID): leave shared `FD_DIR` untouched.
                drop(peeked);
                // SAFETY: closing only the child process's own file descriptor.
                return unsafe { real_unix::close(fd) };
            }
            drop(peeked);
            if let Some(prev) = slot.replace(None)
                && let Some(_guard) = ShimGuard::try_enter()
            {
                close_replaced_entry(prev, fd);
            }
        }
    }
    // SAFETY: closing the real OS descriptor once.
    unsafe { real_unix::close(fd) }
}

/// Interposes `dup(2)`, sharing the registered `FdEntry` across duplicated fds.
///
/// # Safety
/// `oldfd` must be a file descriptor passed by a POSIX `dup(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_dup(oldfd: c_int) -> c_int {
    // SAFETY: delegating to real `dup(2)`.
    let newfd = unsafe { real_unix::dup(oldfd) };
    if newfd >= 0
        && let LookupEntry::Entry(entry) = lookup_entry(oldfd)
        && let Some(prev) = register_entry(newfd, entry)
    {
        close_replaced_entry(prev, newfd);
    }
    newfd
}

/// Interposes `dup2(2)`, replacing any previous SHM entry at `newfd` and sharing `oldfd`.
///
/// # Safety
/// `oldfd` and `newfd` must be file descriptors passed by a POSIX `dup2(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_dup2(oldfd: c_int, newfd: c_int) -> c_int {
    if oldfd == newfd {
        // SAFETY: POSIX no-op check via real `dup2(2)`.
        return unsafe { real_unix::dup2(oldfd, newfd) };
    }
    #[cfg(target_os = "linux")]
    linux_preload::clear_epfd(newfd);
    #[cfg(target_os = "macos")]
    macos_kqueue::clear_kq(newfd);
    if let Some(slot) = lookup_slot(newfd)
        && let Some(peeked) = slot.get_cloned()
    {
        if current_pid() != peeked.owner_pid() {
            if current_fork_gen() != peeked.fork_gen() {
                let _ = slot.replace(None);
            }
        } else if let Some(prev) = slot.replace(None)
            && let Some(_guard) = ShimGuard::try_enter()
        {
            close_replaced_entry(prev, newfd);
        }
    }
    // SAFETY: executing real `dup2(2)`.
    let rc = unsafe { real_unix::dup2(oldfd, newfd) };
    if rc >= 0
        && let LookupEntry::Entry(entry) = lookup_entry(oldfd)
        && let Some(prev) = register_entry(newfd, entry)
    {
        close_replaced_entry(prev, newfd);
    }
    rc
}

#[cfg(target_os = "macos")]
mod macos_kqueue {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::epoll_state::{decode_doorbell_tag, doorbell_tag};
    use crate::kqueue_state::{
        DoorbellAction, EV_ADD, EV_CLEAR, EV_DELETE, EV_ENABLE, EV_EOF, EV_ERROR, EVFILT_READ,
        EVFILT_USER, EVFILT_WRITE, FiredKevent, KqueueChange, KqueueInterestSet, KqueueReadiness,
        NOTE_TRIGGER, kqueue_wake_ident,
    };

    #[derive(Clone, Copy)]
    struct PendingKqEntry {
        fd: RawFd,
        filter: i16,
        flags: u16,
        fflags: u32,
        udata: u64,
        ext: [u64; 2],
    }

    #[repr(align(128))]
    struct KqueueSlot {
        lock: AtomicBool,
        state: std::cell::UnsafeCell<Option<Arc<KqueueFdState>>>,
    }

    // SAFETY: `state` is accessed exclusively while holding `lock`.
    unsafe impl Sync for KqueueSlot {}

    impl KqueueSlot {
        fn new() -> Self {
            Self {
                lock: AtomicBool::new(false),
                state: std::cell::UnsafeCell::new(None),
            }
        }

        #[inline]
        fn acquire(&self) {
            while self
                .lock
                .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
            {
                std::hint::spin_loop();
            }
        }

        #[inline]
        fn release(&self) {
            self.lock.store(false, Ordering::Release);
        }

        fn get_cloned(&self) -> Option<Arc<KqueueFdState>> {
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let out = unsafe { (*self.state.get()).clone() };
            self.release();
            let fgen = current_fork_gen();
            out.filter(|s| s.fork_gen == fgen)
        }

        fn get_or_insert(&self) -> Arc<KqueueFdState> {
            let fgen = current_fork_gen();
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let out = unsafe {
                let slot = &mut *self.state.get();
                match slot {
                    Some(existing) if existing.fork_gen == fgen => Arc::clone(existing),
                    _ => {
                        let fresh = Arc::new(KqueueFdState::new());
                        *slot = Some(Arc::clone(&fresh));
                        fresh
                    }
                }
            };
            self.release();
            out
        }

        fn clear(&self) {
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let prev = unsafe { (*self.state.get()).take() };
            self.release();
            drop(prev);
        }
    }

    struct KqueueLeafPage {
        slots: [AtomicPtr<KqueueSlot>; LEAF_SIZE],
    }

    impl KqueueLeafPage {
        fn new_boxed() -> *mut Self {
            let slots = [const { AtomicPtr::new(std::ptr::null_mut()) }; LEAF_SIZE];
            Box::into_raw(Box::new(Self { slots }))
        }
    }

    static KQ_DIR: [AtomicPtr<KqueueLeafPage>; DIR_SIZE] =
        [const { AtomicPtr::new(std::ptr::null_mut()) }; DIR_SIZE];

    struct KqueueFdState {
        fork_gen: u64,
        has_shm: AtomicBool,
        wake_armed: AtomicBool,
        shm: Mutex<KqueueInterestSet>,
        pending: Mutex<Vec<PendingKqEntry>>,
        non_shm_count: AtomicUsize,
    }

    impl KqueueFdState {
        fn new() -> Self {
            Self {
                fork_gen: current_fork_gen(),
                has_shm: AtomicBool::new(false),
                wake_armed: AtomicBool::new(false),
                shm: Mutex::new(KqueueInterestSet::new(MAX_TRACKED_FDS)),
                pending: Mutex::new(Vec::new()),
                non_shm_count: AtomicUsize::new(0),
            }
        }

        fn lock_shm(&self) -> std::sync::MutexGuard<'_, KqueueInterestSet> {
            match self.shm.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            }
        }

        fn lock_pending(&self) -> std::sync::MutexGuard<'_, Vec<PendingKqEntry>> {
            match self.pending.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            }
        }

        fn refresh_has_shm(&self) {
            let any_shm = !self.lock_shm().is_empty();
            let any_pending = !self.lock_pending().is_empty();
            self.has_shm
                .store(any_shm || any_pending, Ordering::Release);
        }

        fn trigger_wake(&self, kq: RawFd, nonce: u32, use_64: bool) {
            let wake_id = kqueue_wake_ident(nonce);
            let flags = if self.wake_armed.swap(true, Ordering::AcqRel) {
                0
            } else {
                EV_ADD | EV_CLEAR
            };
            let zero = timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            if use_64 {
                let ev = libc::kevent64_s {
                    ident: u64::try_from(wake_id).unwrap_or(0),
                    filter: EVFILT_USER,
                    flags,
                    fflags: NOTE_TRIGGER,
                    data: 0,
                    udata: 0,
                    ext: [0, 0],
                };
                // SAFETY: submits one stack-allocated `EVFILT_USER` trigger to `kq` via `kevent64`.
                let _ = unsafe {
                    real_unix::kevent64(
                        kq,
                        &raw const ev,
                        1,
                        std::ptr::null_mut(),
                        0,
                        0,
                        &raw const zero,
                    )
                };
            } else {
                let ev = libc::kevent {
                    ident: wake_id,
                    filter: EVFILT_USER,
                    flags,
                    fflags: NOTE_TRIGGER,
                    data: 0,
                    udata: std::ptr::null_mut(),
                };
                // SAFETY: submits one stack-allocated `EVFILT_USER` trigger to `kq` via `kevent`.
                let _ = unsafe {
                    real_unix::kevent(
                        kq,
                        &raw const ev,
                        1,
                        std::ptr::null_mut(),
                        0,
                        &raw const zero,
                    )
                };
            }
        }
    }

    fn kq_nonce() -> u32 {
        static NONCE: OnceLock<u32> = OnceLock::new();
        *NONCE.get_or_init(|| {
            let pid = std::process::id();
            let [t0, t1, t2, t3, ..] = host_clock_ns().to_le_bytes();
            let lo = u32::from_le_bytes([t0, t1, t2, t3]);
            (pid ^ lo ^ 0x5B3A_91C7) | 1
        })
    }

    #[inline]
    const fn pending_nonce(nonce: u32) -> u32 {
        (nonce ^ 0xA5A5_0000) | 1
    }

    fn lookup_kq_slot(kq: RawFd) -> Option<&'static KqueueSlot> {
        let (dir_idx, leaf_idx) = fd_indices(kq)?;
        let page_ptr = KQ_DIR.get(dir_idx)?.load(Ordering::Acquire);
        if page_ptr.is_null() {
            return None;
        }
        // SAFETY: leaf pages installed in `KQ_DIR` live for the remainder of the process.
        let page = unsafe { &*page_ptr };
        let slot_ptr = page.slots.get(leaf_idx)?.load(Ordering::Acquire);
        if slot_ptr.is_null() {
            return None;
        }
        // SAFETY: `KqueueSlot` allocations live for the remainder of the process.
        Some(unsafe { &*slot_ptr })
    }

    fn get_or_alloc_kq_slot(kq: RawFd) -> Option<&'static KqueueSlot> {
        let (dir_idx, leaf_idx) = fd_indices(kq)?;
        let dir_entry = KQ_DIR.get(dir_idx)?;
        let mut page_ptr = dir_entry.load(Ordering::Acquire);
        if page_ptr.is_null() {
            let fresh = KqueueLeafPage::new_boxed();
            match dir_entry.compare_exchange(
                std::ptr::null_mut(),
                fresh,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => page_ptr = fresh,
                Err(existing) => {
                    // SAFETY: `fresh` was never published; reclaim it immediately.
                    drop(unsafe { Box::from_raw(fresh) });
                    page_ptr = existing;
                }
            }
        }
        // SAFETY: `page_ptr` is permanently published in `KQ_DIR`.
        let page = unsafe { &*page_ptr };
        let slot_entry = page.slots.get(leaf_idx)?;
        let mut slot_ptr = slot_entry.load(Ordering::Acquire);
        if slot_ptr.is_null() {
            let fresh = Box::into_raw(Box::new(KqueueSlot::new()));
            match slot_entry.compare_exchange(
                std::ptr::null_mut(),
                fresh,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => slot_ptr = fresh,
                Err(existing) => {
                    // SAFETY: `fresh` was never published; reclaim it immediately.
                    drop(unsafe { Box::from_raw(fresh) });
                    slot_ptr = existing;
                }
            }
        }
        // SAFETY: `slot_ptr` is permanently published in `KqueueLeafPage`.
        Some(unsafe { &*slot_ptr })
    }

    pub(super) fn clear_kq(fd: RawFd) {
        if let Some(slot) = lookup_kq_slot(fd) {
            slot.clear();
        }
    }

    fn snapshot_kq_conn(fd: RawFd, expected_id: u64) -> Option<KqueueReadiness> {
        let conn = lookup_conn(fd)?;
        if conn.conn_id != expected_id {
            return None;
        }
        Some(KqueueReadiness {
            has_readable: conn.core.has_readable(),
            has_unread_bytes: conn.core.has_unread_bytes(),
            readable_bytes: conn.core.readable_bytes(),
            has_writable: conn.core.has_writable(),
            writable_bytes: conn.core.writable_bytes(),
            peer_closed: conn.core.peer_closed(),
            rx_tail: conn.core.rx_tail_snapshot(),
            tx_head: conn.core.tx_head_snapshot(),
        })
    }

    #[inline]
    fn from_libc_kevent(ev: &libc::kevent) -> FiredKevent {
        FiredKevent {
            ident: u64::try_from(ev.ident).unwrap_or(0),
            filter: ev.filter,
            flags: ev.flags,
            fflags: ev.fflags,
            data: i64::try_from(ev.data).unwrap_or(i64::MAX),
            udata: u64::try_from(ev.udata as usize).unwrap_or(0),
            ext: [0, 0],
        }
    }

    #[inline]
    fn to_libc_kevent(ev: &FiredKevent) -> libc::kevent {
        libc::kevent {
            ident: usize::try_from(ev.ident).unwrap_or(0),
            filter: ev.filter,
            flags: ev.flags,
            fflags: ev.fflags,
            data: isize::try_from(ev.data).unwrap_or(isize::MAX),
            udata: usize::try_from(ev.udata).unwrap_or(0) as *mut c_void,
        }
    }

    #[inline]
    fn from_libc_kevent64(ev: &libc::kevent64_s) -> FiredKevent {
        FiredKevent {
            ident: ev.ident,
            filter: ev.filter,
            flags: ev.flags,
            fflags: ev.fflags,
            data: ev.data,
            udata: ev.udata,
            ext: ev.ext,
        }
    }

    #[inline]
    fn to_libc_kevent64(ev: &FiredKevent) -> libc::kevent64_s {
        libc::kevent64_s {
            ident: ev.ident,
            filter: ev.filter,
            flags: ev.flags,
            fflags: ev.fflags,
            data: ev.data,
            udata: ev.udata,
            ext: ev.ext,
        }
    }

    fn duration_to_timespec(dur: Duration) -> timespec {
        timespec {
            tv_sec: libc::time_t::try_from(dur.as_secs()).unwrap_or(libc::time_t::MAX),
            tv_nsec: libc::c_long::from(dur.subsec_nanos()),
        }
    }

    fn doorbell_kevent(fd: RawFd, add: bool, nonce: u32) -> FiredKevent {
        FiredKevent {
            ident: u64::try_from(fd).unwrap_or(0),
            filter: EVFILT_READ,
            flags: if add { EV_ADD | EV_ENABLE } else { EV_DELETE },
            fflags: 0,
            data: 0,
            udata: doorbell_tag(nonce, fd),
            ext: [0, 0],
        }
    }

    fn pending_kevent(
        ctrl_fd: RawFd,
        orig_fd: RawFd,
        ctrl_connecting: bool,
        nonce: u32,
    ) -> FiredKevent {
        FiredKevent {
            ident: u64::try_from(ctrl_fd).unwrap_or(0),
            filter: if ctrl_connecting {
                EVFILT_WRITE
            } else {
                EVFILT_READ
            },
            flags: EV_ADD | EV_ENABLE,
            fflags: 0,
            data: 0,
            udata: doorbell_tag(pending_nonce(nonce), orig_fd),
            ext: [0, 0],
        }
    }

    fn call_real_kevent(
        kq: RawFd,
        changes: &[FiredKevent],
        out: &mut [FiredKevent],
        use_64: bool,
        flags64: libc::c_uint,
        timeout: Option<Duration>,
    ) -> c_int {
        let ts = timeout.map(duration_to_timespec);
        let ts_ptr = ts.as_ref().map_or(std::ptr::null(), |t| &raw const *t);
        let nchanges = c_int::try_from(changes.len()).unwrap_or(c_int::MAX);
        let nevents = c_int::try_from(out.len()).unwrap_or(c_int::MAX);
        if use_64 {
            let k_changes: Vec<libc::kevent64_s> = changes.iter().map(to_libc_kevent64).collect();
            let mut k_out: Vec<libc::kevent64_s> = vec![
                libc::kevent64_s {
                    ident: 0,
                    filter: 0,
                    flags: 0,
                    fflags: 0,
                    data: 0,
                    udata: 0,
                    ext: [0, 0],
                };
                out.len()
            ];
            let ch_ptr = if k_changes.is_empty() {
                std::ptr::null()
            } else {
                k_changes.as_ptr()
            };
            let ev_ptr = if k_out.is_empty() {
                std::ptr::null_mut()
            } else {
                k_out.as_mut_ptr()
            };
            // SAFETY: slices have exact `nchanges` and `nevents` capacities.
            let rc = unsafe {
                real_unix::kevent64(kq, ch_ptr, nchanges, ev_ptr, nevents, flags64, ts_ptr)
            };
            if rc > 0 {
                let n = usize::try_from(rc).unwrap_or(0).min(out.len());
                for (dst, src) in out.iter_mut().take(n).zip(k_out.iter().take(n)) {
                    *dst = from_libc_kevent64(src);
                }
            }
            rc
        } else {
            let k_changes: Vec<libc::kevent> = changes.iter().map(to_libc_kevent).collect();
            let mut k_out: Vec<libc::kevent> = vec![
                libc::kevent {
                    ident: 0,
                    filter: 0,
                    flags: 0,
                    fflags: 0,
                    data: 0,
                    udata: std::ptr::null_mut(),
                };
                out.len()
            ];
            let ch_ptr = if k_changes.is_empty() {
                std::ptr::null()
            } else {
                k_changes.as_ptr()
            };
            let ev_ptr = if k_out.is_empty() {
                std::ptr::null_mut()
            } else {
                k_out.as_mut_ptr()
            };
            // SAFETY: slices have exact `nchanges` and `nevents` capacities.
            let rc = unsafe { real_unix::kevent(kq, ch_ptr, nchanges, ev_ptr, nevents, ts_ptr) };
            if rc > 0 {
                let n = usize::try_from(rc).unwrap_or(0).min(out.len());
                for (dst, src) in out.iter_mut().take(n).zip(k_out.iter().take(n)) {
                    *dst = from_libc_kevent(src);
                }
            }
            rc
        }
    }

    #[derive(Clone, Copy)]
    struct KeventCallOpts {
        use_64: bool,
        flags64: libc::c_uint,
        nonce: u32,
        wake_id: u64,
    }

    fn promote_or_fallback_pending(
        kq: RawFd,
        state: &KqueueFdState,
        orig_fd: RawFd,
        out_events: &mut Vec<FiredKevent>,
        max_ev: usize,
        opts: KeventCallOpts,
    ) {
        let KeventCallOpts {
            use_64,
            flags64,
            nonce,
            wake_id: _,
        } = opts;
        let LookupEntry::Entry(FdEntry::Pending(pend)) = lookup_entry(orig_fd) else {
            // Already promoted or closed elsewhere.
            let mut p_guard = state.lock_pending();
            let taken: Vec<PendingKqEntry> = p_guard
                .iter()
                .copied()
                .filter(|e| e.fd == orig_fd)
                .collect();
            p_guard.retain(|e| e.fd != orig_fd);
            drop(p_guard);
            if let Some(conn) = lookup_conn(orig_fd) {
                let mut k_changes = Vec::new();
                let mut set = state.lock_shm();
                for entry in taken {
                    let outcome = set.apply_change(KqueueChange {
                        fd: orig_fd,
                        filter: entry.filter,
                        conn_id: conn.conn_id,
                        flags: entry.flags,
                        fflags: entry.fflags,
                        udata: entry.udata,
                        ext: entry.ext,
                    });
                    if let DoorbellAction::Add(d) = outcome.doorbell {
                        k_changes.push(doorbell_kevent(d, true, nonce));
                    }
                }
                drop(set);
                if !k_changes.is_empty() {
                    let _ = call_real_kevent(
                        kq,
                        &k_changes,
                        &mut [],
                        use_64,
                        flags64,
                        Some(Duration::ZERO),
                    );
                }
            }
            state.refresh_has_shm();
            return;
        };

        let Some(res) = pend.try_advance(orig_fd) else {
            return;
        };

        let mut p_guard = state.lock_pending();
        let taken: Vec<PendingKqEntry> = p_guard
            .iter()
            .copied()
            .filter(|e| e.fd == orig_fd)
            .collect();
        p_guard.retain(|e| e.fd != orig_fd);
        drop(p_guard);

        match res {
            PendingResult::Promoted(conn) => {
                let mut k_changes = Vec::new();
                let mut set = state.lock_shm();
                for entry in taken {
                    let outcome = set.apply_change(KqueueChange {
                        fd: orig_fd,
                        filter: entry.filter,
                        conn_id: conn.conn_id,
                        flags: entry.flags,
                        fflags: entry.fflags,
                        udata: entry.udata,
                        ext: entry.ext,
                    });
                    if let DoorbellAction::Add(d) = outcome.doorbell {
                        k_changes.push(doorbell_kevent(d, true, nonce));
                    }
                }
                drop(set);
                if !k_changes.is_empty() {
                    let _ = call_real_kevent(
                        kq,
                        &k_changes,
                        &mut [],
                        use_64,
                        flags64,
                        Some(Duration::ZERO),
                    );
                }
            }
            PendingResult::FallbackConnected | PendingResult::FallbackInProgress => {
                let mut k_changes = Vec::with_capacity(taken.len());
                for entry in taken {
                    k_changes.push(FiredKevent {
                        ident: u64::try_from(orig_fd).unwrap_or(0),
                        filter: entry.filter,
                        flags: entry.flags,
                        fflags: entry.fflags,
                        data: 0,
                        udata: entry.udata,
                        ext: entry.ext,
                    });
                    state.non_shm_count.fetch_add(1, Ordering::AcqRel);
                }
                if !k_changes.is_empty() {
                    let _ = call_real_kevent(
                        kq,
                        &k_changes,
                        &mut [],
                        use_64,
                        flags64,
                        Some(Duration::ZERO),
                    );
                }
            }
            PendingResult::Failed(err) => {
                for entry in taken {
                    if out_events.len() < max_ev {
                        out_events.push(FiredKevent {
                            ident: u64::try_from(orig_fd).unwrap_or(0),
                            filter: entry.filter,
                            flags: EV_EOF,
                            fflags: u32::try_from(err).unwrap_or(0),
                            data: 0,
                            udata: entry.udata,
                            ext: entry.ext,
                        });
                    }
                }
            }
        }
        state.refresh_has_shm();
    }

    fn is_internal_event(ev: &FiredKevent, nonce: u32, wake_id: u64) -> bool {
        (ev.filter == EVFILT_USER && ev.ident == wake_id)
            || decode_doorbell_tag(nonce, ev.udata).is_some()
            || decode_doorbell_tag(pending_nonce(nonce), ev.udata).is_some()
    }

    fn kevent_impl(
        kq: c_int,
        changes: &[FiredKevent],
        out: &mut [FiredKevent],
        timeout: Option<Duration>,
        use_64: bool,
        flags64: libc::c_uint,
    ) -> c_int {
        let nonce = kq_nonce();
        let wake_id = u64::try_from(kqueue_wake_ident(nonce)).unwrap_or(0);
        let max_ev = out.len();

        // Fast check: determine whether any change targets an SHM/Pending fd OR `kq` already tracks SHM.
        let existing_state = lookup_kq_slot(kq).and_then(KqueueSlot::get_cloned);
        let any_shm_change = changes.iter().any(|ch| {
            if ch.filter != EVFILT_READ && ch.filter != EVFILT_WRITE {
                return false;
            }
            let Ok(fd) = RawFd::try_from(ch.ident) else {
                return false;
            };
            if !matches!(lookup_entry(fd), LookupEntry::None) {
                return true;
            }
            existing_state.as_ref().is_some_and(|s| {
                s.lock_shm().has_fd(fd) || s.lock_pending().iter().any(|p| p.fd == fd)
            })
        });

        let has_existing_shm = existing_state
            .as_ref()
            .is_some_and(|s| s.has_shm.load(Ordering::Acquire));

        if !any_shm_change && !has_existing_shm {
            // Fast path: no SHM descriptors on this call or `kq`.
            // Track non-SHM adds/deletes lightly only if `kq` already has a state object.
            if let Some(ref st) = existing_state {
                for ch in changes {
                    if (ch.flags & EV_ADD) != 0 {
                        st.non_shm_count.fetch_add(1, Ordering::AcqRel);
                    } else if (ch.flags & EV_DELETE) != 0 {
                        let _ =
                            st.non_shm_count
                                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                                    Some(n.saturating_sub(1))
                                });
                    }
                }
            }
            let krc = call_real_kevent(kq, changes, out, use_64, flags64, timeout);
            if krc <= 0 {
                return krc;
            }
            let klen = usize::try_from(krc).unwrap_or(0).min(max_ev);
            let saw_internal = out
                .get(..klen)
                .is_some_and(|sl| sl.iter().any(|ev| is_internal_event(ev, nonce, wake_id)));
            if !saw_internal {
                return krc;
            }
            // Another thread added an SHM fd to `kq` while we were sleeping! Strip internal tags,
            // preserve real events, and transition into the SHM collection path.
            let mut kept: Vec<FiredKevent> = Vec::with_capacity(klen);
            if let Some(sl) = out.get(..klen) {
                for ev in sl {
                    if !is_internal_event(ev, nonce, wake_id) {
                        kept.push(*ev);
                    }
                }
            }
            if let Some(st) = lookup_kq_slot(kq).and_then(KqueueSlot::get_cloned) {
                let mut set = st.lock_shm();
                let rem = max_ev.saturating_sub(kept.len());
                if rem > 0 {
                    set.collect_ready(rem, snapshot_kq_conn, &mut kept);
                }
            }
            if !kept.is_empty() {
                let n = kept.len().min(max_ev);
                for (dst, src) in out.iter_mut().take(n).zip(kept.iter().take(n)) {
                    *dst = *src;
                }
                return c_int::try_from(n).unwrap_or(c_int::MAX);
            }
            // Fall through into the SHM-aware loop below with empty changelist.
            let opts = KeventCallOpts {
                use_64,
                flags64,
                nonce,
                wake_id,
            };
            return kevent_shm_wait(kq, &[], out, timeout, opts);
        }

        let opts = KeventCallOpts {
            use_64,
            flags64,
            nonce,
            wake_id,
        };
        kevent_shm_wait(kq, changes, out, timeout, opts)
    }

    fn kevent_shm_wait(
        kq: c_int,
        changes: &[FiredKevent],
        out: &mut [FiredKevent],
        timeout: Option<Duration>,
        opts: KeventCallOpts,
    ) -> c_int {
        let KeventCallOpts {
            use_64,
            flags64,
            nonce,
            wake_id,
        } = opts;
        let Some(slot) = get_or_alloc_kq_slot(kq) else {
            set_errno(libc::EBADF);
            return -1;
        };
        let state = slot.get_or_insert();
        let max_ev = out.len();
        let immediate_zero = timeout.is_some_and(|d| d.is_zero());
        let deadline = timeout.and_then(|d| {
            if d.is_zero() {
                None
            } else {
                Instant::now().checked_add(d)
            }
        });

        let mut kernel_changes: Vec<FiredKevent> = Vec::new();
        let mut receipts: Vec<FiredKevent> = Vec::new();
        let mut woke_interest = false;

        // Ensure internal `EVFILT_USER` wake filter is armed once on `kq`.
        if !state.wake_armed.swap(true, Ordering::AcqRel) {
            kernel_changes.push(FiredKevent {
                ident: wake_id,
                filter: EVFILT_USER,
                flags: EV_ADD | EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: 0,
                ext: [0, 0],
            });
        }

        // Process caller changelist, routing SHM / Pending entries to userspace state + doorbells.
        for ch in changes {
            let is_rw = ch.filter == EVFILT_READ || ch.filter == EVFILT_WRITE;
            let fd_opt = if is_rw {
                RawFd::try_from(ch.ident).ok()
            } else {
                None
            };
            let Some(fd) = fd_opt else {
                kernel_changes.push(*ch);
                if (ch.flags & EV_ADD) != 0 {
                    state.non_shm_count.fetch_add(1, Ordering::AcqRel);
                } else if (ch.flags & EV_DELETE) != 0 {
                    let _ =
                        state
                            .non_shm_count
                            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                                Some(n.saturating_sub(1))
                            });
                }
                continue;
            };

            let mut entry_kind = lookup_entry(fd);
            if let LookupEntry::Entry(FdEntry::Pending(ref pend)) = entry_kind
                && let Some(PendingResult::Promoted(conn)) = pend.try_advance(fd)
            {
                entry_kind = LookupEntry::Entry(FdEntry::Connected(conn));
            }

            match entry_kind {
                LookupEntry::Entry(FdEntry::Connected(conn)) => {
                    let mut set = state.lock_shm();
                    let outcome = set.apply_change(KqueueChange {
                        fd,
                        filter: ch.filter,
                        conn_id: conn.conn_id,
                        flags: ch.flags,
                        fflags: ch.fflags,
                        udata: ch.udata,
                        ext: ch.ext,
                    });
                    drop(set);
                    match outcome.doorbell {
                        DoorbellAction::Add(d) => {
                            kernel_changes.push(doorbell_kevent(d, true, nonce));
                        }
                        DoorbellAction::Delete(d) => {
                            kernel_changes.push(doorbell_kevent(d, false, nonce));
                        }
                        DoorbellAction::None => {}
                    }
                    if let Some(rcpt) = outcome.receipt {
                        receipts.push(rcpt);
                    }
                    woke_interest |= outcome.woke_interest;
                }
                LookupEntry::Entry(FdEntry::Pending(pend)) => {
                    let mut p_guard = state.lock_pending();
                    if (ch.flags & EV_DELETE) != 0 {
                        p_guard.retain(|e| !(e.fd == fd && e.filter == ch.filter));
                    } else if (ch.flags & EV_ADD) != 0 {
                        p_guard.retain(|e| !(e.fd == fd && e.filter == ch.filter));
                        p_guard.push(PendingKqEntry {
                            fd,
                            filter: ch.filter,
                            flags: ch.flags,
                            fflags: ch.fflags,
                            udata: ch.udata,
                            ext: ch.ext,
                        });
                        let cfd = pend.ctrl_fd();
                        if cfd >= 0 {
                            kernel_changes.push(pending_kevent(
                                cfd,
                                fd,
                                pend.is_ctrl_connecting(),
                                nonce,
                            ));
                        }
                        woke_interest = true;
                    }
                    drop(p_guard);
                }
                LookupEntry::None | LookupEntry::ForeignChild => {
                    // Check if this is `EV_DELETE` for a previously closed SHM fd still in our map.
                    let removed_from_shm = if (ch.flags & EV_DELETE) != 0 {
                        let mut set = state.lock_shm();
                        if set.contains(fd, ch.filter) {
                            let outcome = set.apply_change(KqueueChange {
                                fd,
                                filter: ch.filter,
                                conn_id: 0,
                                flags: ch.flags,
                                fflags: ch.fflags,
                                udata: ch.udata,
                                ext: ch.ext,
                            });
                            if let Some(rcpt) = outcome.receipt {
                                receipts.push(rcpt);
                            }
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !removed_from_shm {
                        kernel_changes.push(*ch);
                        if (ch.flags & EV_ADD) != 0 {
                            state.non_shm_count.fetch_add(1, Ordering::AcqRel);
                        } else if (ch.flags & EV_DELETE) != 0 {
                            let _ = state.non_shm_count.try_update(
                                Ordering::AcqRel,
                                Ordering::Acquire,
                                |n| Some(n.saturating_sub(1)),
                            );
                        }
                    }
                }
            }
        }

        state.refresh_has_shm();

        // Changelist-only call (`nevents == 0`): submit kernel changes and wake any concurrent waiter.
        if max_ev == 0 {
            let rc = if !kernel_changes.is_empty() {
                call_real_kevent(kq, &kernel_changes, &mut [], use_64, flags64, None)
            } else {
                0
            };
            if woke_interest {
                state.trigger_wake(kq, nonce, use_64);
            }
            return rc;
        }

        // Apply kernel changes non-blockingly first, capturing any non-SHM receipts/events.
        let mut initial_events: Vec<FiredKevent> = receipts;
        if !kernel_changes.is_empty() {
            let probe_cap = max_ev.max(kernel_changes.len());
            let mut k_buf = vec![
                FiredKevent {
                    ident: 0,
                    filter: 0,
                    flags: 0,
                    fflags: 0,
                    data: 0,
                    udata: 0,
                    ext: [0, 0],
                };
                probe_cap
            ];
            let krc = call_real_kevent(
                kq,
                &kernel_changes,
                &mut k_buf,
                use_64,
                flags64,
                Some(Duration::ZERO),
            );
            if krc < 0 && initial_events.is_empty() {
                return -1;
            }
            if krc > 0 {
                let n = usize::try_from(krc).unwrap_or(0).min(k_buf.len());
                if let Some(sl) = k_buf.get(..n) {
                    for ev in sl {
                        if let Some(orig_fd) = decode_doorbell_tag(pending_nonce(nonce), ev.udata) {
                            promote_or_fallback_pending(
                                kq,
                                &state,
                                orig_fd,
                                &mut initial_events,
                                max_ev,
                                opts,
                            );
                        } else if !is_internal_event(ev, nonce, wake_id)
                            && initial_events.len() < max_ev
                        {
                            initial_events.push(*ev);
                        }
                    }
                }
            }
        }
        if woke_interest {
            state.trigger_wake(kq, nonce, use_64);
        }

        let mut fired: Vec<FiredKevent> = Vec::with_capacity(max_ev.min(INLINE_WATCHES));
        let mut armed_meta: Vec<(i32, u64, bool, bool)> = Vec::new();
        let mut k_out: Vec<FiredKevent> = Vec::new();

        loop {
            // Advance any pending handshakes registered on `kq`.
            let pending_fds: Vec<RawFd> = state.lock_pending().iter().map(|e| e.fd).collect();
            for pfd in pending_fds {
                promote_or_fallback_pending(kq, &state, pfd, &mut initial_events, max_ev, opts);
            }

            fired.clear();
            let rem_slots = max_ev.saturating_sub(initial_events.len());
            let (shm_empty, deactivated) = {
                let mut set = state.lock_shm();
                let deact = if rem_slots > 0 {
                    set.collect_ready(rem_slots, snapshot_kq_conn, &mut fired)
                } else {
                    Vec::new()
                };
                (set.is_empty(), deact)
            };
            if !deactivated.is_empty() {
                let dels: Vec<FiredKevent> = deactivated
                    .into_iter()
                    .map(|d| doorbell_kevent(d, false, nonce))
                    .collect();
                let _ = call_real_kevent(kq, &dels, &mut [], use_64, flags64, Some(Duration::ZERO));
            }
            let pending_empty = state.lock_pending().is_empty();

            if !initial_events.is_empty() || !fired.is_empty() || immediate_zero {
                let mut written = 0usize;
                for ev in initial_events.iter().chain(fired.iter()) {
                    if let Some(slot) = out.get_mut(written) {
                        *slot = *ev;
                        written = written.saturating_add(1);
                    } else {
                        break;
                    }
                }
                let extra_slots = max_ev.saturating_sub(written);
                if extra_slots > 0
                    && kernel_changes.is_empty()
                    && state.non_shm_count.load(Ordering::Acquire) > 0
                {
                    k_out.resize(
                        extra_slots,
                        FiredKevent {
                            ident: 0,
                            filter: 0,
                            flags: 0,
                            fflags: 0,
                            data: 0,
                            udata: 0,
                            ext: [0, 0],
                        },
                    );
                    let krc = call_real_kevent(
                        kq,
                        &[],
                        &mut k_out,
                        use_64,
                        flags64,
                        Some(Duration::ZERO),
                    );
                    if krc > 0 {
                        let klen = usize::try_from(krc).unwrap_or(0).min(k_out.len());
                        if let Some(sl) = k_out.get(..klen) {
                            for ev in sl {
                                if !is_internal_event(ev, nonce, wake_id)
                                    && let Some(slot) = out.get_mut(written)
                                {
                                    *slot = *ev;
                                    written = written.saturating_add(1);
                                }
                            }
                        }
                    }
                }
                return c_int::try_from(written).unwrap_or(c_int::MAX);
            }

            if shm_empty && pending_empty {
                state.has_shm.store(false, Ordering::Release);
                return call_real_kevent(
                    kq,
                    &[],
                    out,
                    use_64,
                    flags64,
                    remaining_timeout(deadline),
                );
            }

            // Collect live armed SHM connections for adaptive look-while-paying + Dekker parking.
            {
                let set = state.lock_shm();
                set.armed_watches(&mut armed_meta);
            }
            let mut conns: Vec<(RawFd, bool, bool, Arc<ShmFdConn>)> =
                Vec::with_capacity(armed_meta.len());
            for &(fd, cid, want_in, want_out) in &armed_meta {
                if let Some(c) = lookup_conn(fd)
                    && c.conn_id == cid
                {
                    conns.push((fd, want_in, want_out, c));
                }
            }

            let began_ns = host_clock_ns();
            let shm_only = pending_empty && state.non_shm_count.load(Ordering::Acquire) == 0;
            if shm_only && !conns.is_empty() {
                let mut look_window: u64 = 0;
                for (_, _, _, c) in &conns {
                    if let Some(win) = c.core.should_look() {
                        look_window = look_window.max(win);
                    }
                }
                let capped = match remaining_timeout(deadline) {
                    Some(rem) => {
                        let rem_ns = u64::try_from(rem.as_nanos()).unwrap_or(u64::MAX);
                        if rem_ns == 0 {
                            return 0;
                        }
                        look_window.min(rem_ns)
                    }
                    None => look_window,
                };
                if capped > 0
                    && let Some(spending) = Spending::since(began_ns)
                {
                    let (mut now, mut looked) = (began_ns, 0u64);
                    while looked < capped {
                        let any_moved = conns.iter().any(|(_, wi, wo, c)| {
                            (*wi && c.core.has_readable()) || (*wo && c.core.has_writable())
                        });
                        if any_moved {
                            fired.clear();
                            let deact = {
                                let mut set = state.lock_shm();
                                set.collect_ready(max_ev, snapshot_kq_conn, &mut fired)
                            };
                            if !deact.is_empty() {
                                let dels: Vec<FiredKevent> = deact
                                    .into_iter()
                                    .map(|d| doorbell_kevent(d, false, nonce))
                                    .collect();
                                let _ = call_real_kevent(
                                    kq,
                                    &dels,
                                    &mut [],
                                    use_64,
                                    flags64,
                                    Some(Duration::ZERO),
                                );
                            }
                            if !fired.is_empty() {
                                for (_, _, _, c) in &conns {
                                    if !c.core.cached_at_max_credit.load(Ordering::Relaxed) {
                                        let mut costs = c.lock_costs();
                                        costs.answered(look_window, looked);
                                        c.core.sync_cost_cache(&mut costs);
                                    }
                                }
                                let n = fired.len().min(max_ev);
                                for (dst, src) in out.iter_mut().take(n).zip(fired.iter().take(n)) {
                                    *dst = *src;
                                }
                                return c_int::try_from(n).unwrap_or(c_int::MAX);
                            }
                        }
                        std::hint::spin_loop();
                        now = host_clock_ns();
                        looked = spending.by(now);
                    }
                    let lasted = now.saturating_sub(began_ns);
                    for (_, _, _, c) in &conns {
                        if c.core.should_look().is_some() {
                            let mut costs = c.lock_costs();
                            costs.looking.ran_out(lasted);
                            c.core.sync_cost_cache(&mut costs);
                        }
                    }
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        return 0;
                    }
                }
            }

            // Drain stale doorbells before arming Dekker flags.
            let mut eof_detected = false;
            for (fd, _, _, c) in &conns {
                if let Err(ShmError::PeerDisconnected) = c.core.wake.drain_if_rung(*fd) {
                    c.core.ctrl_eof.store(true, Ordering::Release);
                    eof_detected = true;
                }
            }
            if eof_detected {
                fired.clear();
                {
                    let mut set = state.lock_shm();
                    let _ = set.collect_ready(max_ev, snapshot_kq_conn, &mut fired);
                }
                if !fired.is_empty() {
                    let n = fired.len().min(max_ev);
                    for (dst, src) in out.iter_mut().take(n).zip(fired.iter().take(n)) {
                        *dst = *src;
                    }
                    return c_int::try_from(n).unwrap_or(c_int::MAX);
                }
            }

            let wait_sleep = conns.first().and_then(|(_, _, _, c)| {
                let win = c.core.cached_sleep_window.load(Ordering::Relaxed);
                if win > 0 { Some(win) } else { None }
            });
            let wait_meta = Wait {
                began_ns,
                sleep: wait_sleep,
            };

            let kq_waker = os_unix::UnixExtWaker::Kqueue {
                kq,
                wake_id,
                use_64,
            };
            let mut ext_guards: Vec<(RawFd, ExtPollerGuard<'_, os_unix::UnixExtWaker>)> =
                Vec::with_capacity(conns.len());
            for (fd, _, _, c) in &conns {
                ext_guards.push((*fd, c.core.wake.enter_ext(Some(kq_waker))));
            }

            let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(conns.len().saturating_mul(2));
            for (_, want_in, want_out, c) in &conns {
                if *want_in {
                    guards.push(ParkGuard::arm(
                        ParkDir::Rx,
                        c.core.mapping.atomic_u32(c.core.rx.cons_parked),
                        &c.core.wake,
                    ));
                }
                if *want_out {
                    guards.push(ParkGuard::arm(
                        ParkDir::Tx,
                        c.core.mapping.atomic_u32(c.core.tx.prod_parked),
                        &c.core.wake,
                    ));
                }
            }

            // Dekker recheck after `SeqCst` fence: zero lost wakeups.
            fired.clear();
            {
                let mut set = state.lock_shm();
                let _ = set.collect_ready(max_ev, snapshot_kq_conn, &mut fired);
            }
            if !fired.is_empty() {
                drop(guards);
                drop(ext_guards);
                let n = fired.len().min(max_ev);
                for (dst, src) in out.iter_mut().take(n).zip(fired.iter().take(n)) {
                    *dst = *src;
                }
                return c_int::try_from(n).unwrap_or(c_int::MAX);
            }

            k_out.resize(
                max_ev,
                FiredKevent {
                    ident: 0,
                    filter: 0,
                    flags: 0,
                    fflags: 0,
                    data: 0,
                    udata: 0,
                    ext: [0, 0],
                },
            );
            let measure_sleep = shm_only
                && conns
                    .first()
                    .is_some_and(|(_, _, _, c)| c.core.cached_sleep_due.load(Ordering::Relaxed));
            let cpu_before = if measure_sleep {
                crate::clock::thread_cpu_now()
            } else {
                None
            };
            let krc = call_real_kevent(
                kq,
                &[],
                &mut k_out,
                use_64,
                flags64,
                remaining_timeout(deadline),
            );
            let measured_sleep = match (
                cpu_before,
                if measure_sleep {
                    crate::clock::thread_cpu_now()
                } else {
                    None
                },
            ) {
                (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                _ => None,
            };
            drop(guards);

            if krc < 0 {
                drop(ext_guards);
                return -1;
            }

            let mut deferred_to_leader = false;
            let mut written = 0usize;
            let klen = usize::try_from(krc).unwrap_or(0).min(k_out.len());
            if let Some(slice) = k_out.get(..klen) {
                for ev in slice {
                    if ev.filter == EVFILT_USER && ev.ident == wake_id {
                        continue;
                    }
                    if let Some(orig_fd) = decode_doorbell_tag(pending_nonce(nonce), ev.udata) {
                        promote_or_fallback_pending(
                            kq,
                            &state,
                            orig_fd,
                            &mut initial_events,
                            max_ev,
                            opts,
                        );
                    } else if let Some(shm_fd) = decode_doorbell_tag(nonce, ev.udata) {
                        if let Some(c) = lookup_conn(shm_fd) {
                            let wid = ext_guards
                                .iter()
                                .find(|(f, _)| *f == shm_fd)
                                .and_then(|(_, g)| g.waker_id());
                            let hup_only = (ev.flags & (EV_EOF | EV_ERROR)) != 0 && ev.data == 0;
                            match c.core.wake.drain_wakes_ext(shm_fd, wid, hup_only) {
                                Ok(true) => {}
                                Ok(false) => deferred_to_leader = true,
                                Err(ShmError::PeerDisconnected) => {
                                    c.core.ctrl_eof.store(true, Ordering::Release);
                                }
                                Err(_) => {}
                            }
                            let mut costs = c.lock_costs();
                            if let Some(cost_ns) = measured_sleep {
                                costs.sleep.record(cost_ns);
                            }
                            costs.woke(wait_meta, c.core.peer_rang());
                            c.core.sync_cost_cache(&mut costs);
                        }
                    } else if let Some(slot) = out.get_mut(written) {
                        *slot = *ev;
                        written = written.saturating_add(1);
                    }
                }
            }
            drop(ext_guards);
            if let Some(cost_ns) = measured_sleep
                && let Some((_, _, _, first_c)) = conns.first()
            {
                let mut costs = first_c.lock_costs();
                if costs.sleep.mean_ns().is_none() {
                    costs.sleep.record(cost_ns);
                    first_c.core.sync_cost_cache(&mut costs);
                }
            }

            for ev in initial_events.drain(..) {
                if let Some(slot) = out.get_mut(written) {
                    *slot = ev;
                    written = written.saturating_add(1);
                }
            }

            let rem_slots = max_ev.saturating_sub(written);
            if rem_slots > 0 {
                fired.clear();
                let deact = {
                    let mut set = state.lock_shm();
                    set.collect_ready(rem_slots, snapshot_kq_conn, &mut fired)
                };
                if !deact.is_empty() {
                    let dels: Vec<FiredKevent> = deact
                        .into_iter()
                        .map(|d| doorbell_kevent(d, false, nonce))
                        .collect();
                    let _ =
                        call_real_kevent(kq, &dels, &mut [], use_64, flags64, Some(Duration::ZERO));
                }
                for ev in &fired {
                    if let Some(slot) = out.get_mut(written) {
                        *slot = *ev;
                        written = written.saturating_add(1);
                    }
                }
            }
            if written > 0 {
                return c_int::try_from(written).unwrap_or(c_int::MAX);
            }
            if krc == 0 || deadline.is_some_and(|end| Instant::now() >= end) {
                return 0;
            }
            if deferred_to_leader {
                std::thread::yield_now();
            }
        }
    }

    /// Interposes macOS `kevent(2)` for SHM descriptors.
    ///
    /// # Safety
    /// Caller must uphold BSD `kevent(2)` slice and `timespec` pointer invariants.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn amphora_interpose_kevent(
        kq: c_int,
        changelist: *const libc::kevent,
        nchanges: c_int,
        eventlist: *mut libc::kevent,
        nevents: c_int,
        timeout: *const timespec,
    ) -> c_int {
        let Some(_guard) = ShimGuard::try_enter() else {
            // SAFETY: re-entrant shim call; forward directly to real `kevent(2)`.
            return unsafe {
                real_unix::kevent(kq, changelist, nchanges, eventlist, nevents, timeout)
            };
        };
        let Ok(n_ch) = usize::try_from(nchanges) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        let Ok(n_ev) = usize::try_from(nevents) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        if (n_ch > 0 && changelist.is_null()) || (n_ev > 0 && eventlist.is_null()) {
            set_errno(libc::EFAULT);
            return -1;
        }
        let dur = match timespec_to_duration(timeout) {
            Ok(d) => d,
            Err(()) => {
                set_errno(libc::EINVAL);
                return -1;
            }
        };
        let changes: Vec<FiredKevent> = if n_ch > 0 {
            // SAFETY: caller guarantees `changelist` holds `n_ch` readable `kevent` structs.
            unsafe { std::slice::from_raw_parts(changelist, n_ch) }
                .iter()
                .map(from_libc_kevent)
                .collect()
        } else {
            Vec::new()
        };
        let mut out_buf = vec![
            FiredKevent {
                ident: 0,
                filter: 0,
                flags: 0,
                fflags: 0,
                data: 0,
                udata: 0,
                ext: [0, 0],
            };
            n_ev
        ];
        let rc = kevent_impl(kq, &changes, &mut out_buf, dur, false, 0);
        if rc > 0 {
            let count = usize::try_from(rc).unwrap_or(0).min(n_ev);
            // SAFETY: caller guarantees `eventlist` holds `n_ev` writable `kevent` structs.
            let dst = unsafe { std::slice::from_raw_parts_mut(eventlist, n_ev) };
            for (slot, ev) in dst.iter_mut().take(count).zip(out_buf.iter().take(count)) {
                *slot = to_libc_kevent(ev);
            }
        }
        rc
    }

    /// Interposes macOS `kevent64(2)` for SHM descriptors.
    ///
    /// # Safety
    /// Caller must uphold XNU `kevent64(2)` slice and `timespec` pointer invariants.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn amphora_interpose_kevent64(
        kq: c_int,
        changelist: *const libc::kevent64_s,
        nchanges: c_int,
        eventlist: *mut libc::kevent64_s,
        nevents: c_int,
        flags: libc::c_uint,
        timeout: *const timespec,
    ) -> c_int {
        let Some(_guard) = ShimGuard::try_enter() else {
            // SAFETY: re-entrant shim call; forward directly to real `kevent64(2)`.
            return unsafe {
                real_unix::kevent64(kq, changelist, nchanges, eventlist, nevents, flags, timeout)
            };
        };
        let Ok(n_ch) = usize::try_from(nchanges) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        let Ok(n_ev) = usize::try_from(nevents) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        if (n_ch > 0 && changelist.is_null()) || (n_ev > 0 && eventlist.is_null()) {
            set_errno(libc::EFAULT);
            return -1;
        }
        let dur = match timespec_to_duration(timeout) {
            Ok(d) => d,
            Err(()) => {
                set_errno(libc::EINVAL);
                return -1;
            }
        };
        let changes: Vec<FiredKevent> = if n_ch > 0 {
            // SAFETY: caller guarantees `changelist` holds `n_ch` readable `kevent64_s` structs.
            unsafe { std::slice::from_raw_parts(changelist, n_ch) }
                .iter()
                .map(from_libc_kevent64)
                .collect()
        } else {
            Vec::new()
        };
        let mut out_buf = vec![
            FiredKevent {
                ident: 0,
                filter: 0,
                flags: 0,
                fflags: 0,
                data: 0,
                udata: 0,
                ext: [0, 0],
            };
            n_ev
        ];
        let rc = kevent_impl(kq, &changes, &mut out_buf, dur, true, flags);
        if rc > 0 {
            let count = usize::try_from(rc).unwrap_or(0).min(n_ev);
            // SAFETY: caller guarantees `eventlist` holds `n_ev` writable `kevent64_s` structs.
            let dst = unsafe { std::slice::from_raw_parts_mut(eventlist, n_ev) };
            for (slot, ev) in dst.iter_mut().take(count).zip(out_buf.iter().take(count)) {
                *slot = to_libc_kevent64(ev);
            }
        }
        rc
    }
}

#[cfg(target_os = "macos")]
pub use macos_kqueue::{amphora_interpose_kevent, amphora_interpose_kevent64};

#[cfg(target_os = "linux")]
mod linux_preload {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::epoll_state::{
        EpollError, EpollInterestSet, FiredEvent, RingReadiness, WAKE_FD_SENTINEL,
        decode_doorbell_tag, doorbell_tag, wake_tag,
    };

    #[derive(Clone, Copy)]
    struct PendingEpollEntry {
        fd: RawFd,
        events: u32,
        data: u64,
    }

    #[inline]
    const fn pending_epoll_nonce(nonce: u32) -> u32 {
        (nonce ^ 0xA5A5_0000) | 1
    }

    #[repr(align(128))]
    struct EpollSlot {
        lock: AtomicBool,
        state: std::cell::UnsafeCell<Option<Arc<EpollFdState>>>,
    }

    // SAFETY: `state` is accessed exclusively while holding `lock`.
    unsafe impl Sync for EpollSlot {}

    impl EpollSlot {
        fn new() -> Self {
            Self {
                lock: AtomicBool::new(false),
                state: std::cell::UnsafeCell::new(None),
            }
        }

        #[inline]
        fn acquire(&self) {
            while self
                .lock
                .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
            {
                std::hint::spin_loop();
            }
        }

        #[inline]
        fn release(&self) {
            self.lock.store(false, Ordering::Release);
        }

        fn get_cloned(&self) -> Option<Arc<EpollFdState>> {
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let out = unsafe { (*self.state.get()).clone() };
            self.release();
            let fgen = current_fork_gen();
            out.filter(|s| s.fork_gen == fgen)
        }

        fn get_or_insert(&self) -> Arc<EpollFdState> {
            let fgen = current_fork_gen();
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let out = unsafe {
                let slot = &mut *self.state.get();
                match slot {
                    Some(existing) if existing.fork_gen == fgen => Arc::clone(existing),
                    _ => {
                        let fresh = Arc::new(EpollFdState::new());
                        *slot = Some(Arc::clone(&fresh));
                        fresh
                    }
                }
            };
            self.release();
            out
        }

        fn clear(&self) {
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let prev = unsafe { (*self.state.get()).take() };
            self.release();
            drop(prev);
        }
    }

    struct EpollLeafPage {
        slots: [AtomicPtr<EpollSlot>; LEAF_SIZE],
    }

    impl EpollLeafPage {
        fn new_boxed() -> *mut Self {
            let slots = [const { AtomicPtr::new(std::ptr::null_mut()) }; LEAF_SIZE];
            Box::into_raw(Box::new(Self { slots }))
        }
    }

    static EPFD_DIR: [AtomicPtr<EpollLeafPage>; DIR_SIZE] =
        [const { AtomicPtr::new(std::ptr::null_mut()) }; DIR_SIZE];

    struct EpollFdState {
        fork_gen: u64,
        has_shm: AtomicBool,
        shm: Mutex<EpollInterestSet>,
        pending: Mutex<Vec<PendingEpollEntry>>,
        wake_efd: Mutex<Option<OwnedFd>>,
        non_shm_count: AtomicUsize,
    }

    impl EpollFdState {
        fn new() -> Self {
            Self {
                fork_gen: current_fork_gen(),
                has_shm: AtomicBool::new(false),
                shm: Mutex::new(EpollInterestSet::new(MAX_TRACKED_FDS)),
                pending: Mutex::new(Vec::new()),
                wake_efd: Mutex::new(None),
                non_shm_count: AtomicUsize::new(0),
            }
        }

        fn lock_shm(&self) -> std::sync::MutexGuard<'_, EpollInterestSet> {
            match self.shm.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            }
        }

        fn lock_pending(&self) -> std::sync::MutexGuard<'_, Vec<PendingEpollEntry>> {
            match self.pending.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            }
        }

        fn lock_wake_efd(&self) -> std::sync::MutexGuard<'_, Option<OwnedFd>> {
            match self.wake_efd.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            }
        }

        fn refresh_has_shm(&self) {
            let any_shm = !self.lock_shm().is_empty();
            let any_pending = !self.lock_pending().is_empty();
            self.has_shm
                .store(any_shm || any_pending, Ordering::Release);
        }

        /// Ensures the per-`epfd` wakeup `eventfd` exists and is registered on `epfd`, returning
        /// its raw descriptor (owned by `self.wake_efd` for the lifetime of `Arc<EpollFdState>`).
        fn ensure_wake_efd(&self, epfd: RawFd, nonce: u32) -> Option<RawFd> {
            let mut guard = self.lock_wake_efd();
            if guard.is_none() {
                // SAFETY: creates a non-blocking close-on-exec Linux `eventfd`.
                let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
                if raw < 0 {
                    return None;
                }
                // SAFETY: `raw` is a fresh open descriptor exclusively owned here.
                let owned = unsafe { OwnedFd::from_raw_fd(raw) };
                let mut ev = libc::epoll_event {
                    events: crate::epoll_state::EPOLLIN,
                    u64: wake_tag(nonce),
                };
                // SAFETY: registers our internal wakeup `eventfd` on `epfd`.
                let rc = unsafe {
                    real_unix::epoll_ctl(
                        epfd,
                        crate::epoll_state::EPOLL_CTL_ADD,
                        owned.as_raw_fd(),
                        &raw mut ev,
                    )
                };
                if rc != 0 {
                    return None;
                }
                *guard = Some(owned);
            }
            guard.as_ref().map(AsRawFd::as_raw_fd)
        }

        /// Lazily creates an `EFD_NONBLOCK | EFD_CLOEXEC` wakeup `eventfd` registered on `epfd`
        /// with `wake_tag(nonce)` and increments it so any thread sleeping in `epoll_wait(epfd)`
        /// wakes immediately to rebuild its SHM watch list.
        fn signal_wake(&self, epfd: RawFd, nonce: u32) {
            if let Some(efd) = self.ensure_wake_efd(epfd, nonce) {
                let one = 1u64.to_ne_bytes();
                // SAFETY: writes 8-byte `eventfd` counter increment via non-interposed `write(2)`.
                let _ = unsafe { real_unix::write(efd, one.as_ptr().cast::<c_void>(), one.len()) };
            }
        }

        /// Drains pending cross-thread wakeup notifications BEFORE reading `EpollInterestSet`.
        fn drain_wake(&self) {
            let guard = self.lock_wake_efd();
            if let Some(ref efd) = *guard {
                let mut buf = [0u8; 8];
                // SAFETY: drains 8-byte non-blocking `eventfd` counter via non-interposed `read(2)`.
                let _ = unsafe {
                    real_unix::read(
                        efd.as_raw_fd(),
                        buf.as_mut_ptr().cast::<c_void>(),
                        buf.len(),
                    )
                };
            }
        }
    }

    fn epoll_nonce() -> u32 {
        static NONCE: OnceLock<u32> = OnceLock::new();
        *NONCE.get_or_init(|| {
            let pid = std::process::id();
            let [t0, t1, t2, t3, ..] = host_clock_ns().to_le_bytes();
            let lo = u32::from_le_bytes([t0, t1, t2, t3]);
            (pid ^ lo ^ 0xA570_4A53) | 1
        })
    }

    fn lookup_epfd_slot(epfd: RawFd) -> Option<&'static EpollSlot> {
        let (dir_idx, leaf_idx) = fd_indices(epfd)?;
        let page_ptr = EPFD_DIR.get(dir_idx)?.load(Ordering::Acquire);
        if page_ptr.is_null() {
            return None;
        }
        // SAFETY: leaf pages installed in `EPFD_DIR` live for the remainder of the process.
        let page = unsafe { &*page_ptr };
        let slot_ptr = page.slots.get(leaf_idx)?.load(Ordering::Acquire);
        if slot_ptr.is_null() {
            return None;
        }
        // SAFETY: `EpollSlot` allocations live for the remainder of the process.
        Some(unsafe { &*slot_ptr })
    }

    fn get_or_alloc_epfd_slot(epfd: RawFd) -> Option<&'static EpollSlot> {
        let (dir_idx, leaf_idx) = fd_indices(epfd)?;
        let dir_entry = EPFD_DIR.get(dir_idx)?;
        let mut page_ptr = dir_entry.load(Ordering::Acquire);
        if page_ptr.is_null() {
            let fresh = EpollLeafPage::new_boxed();
            match dir_entry.compare_exchange(
                std::ptr::null_mut(),
                fresh,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => page_ptr = fresh,
                Err(existing) => {
                    // SAFETY: `fresh` was never published; reclaim it immediately.
                    drop(unsafe { Box::from_raw(fresh) });
                    page_ptr = existing;
                }
            }
        }
        // SAFETY: `page_ptr` is permanently published in `EPFD_DIR`.
        let page = unsafe { &*page_ptr };
        let slot_entry = page.slots.get(leaf_idx)?;
        let mut slot_ptr = slot_entry.load(Ordering::Acquire);
        if slot_ptr.is_null() {
            let fresh = Box::into_raw(Box::new(EpollSlot::new()));
            match slot_entry.compare_exchange(
                std::ptr::null_mut(),
                fresh,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => slot_ptr = fresh,
                Err(existing) => {
                    // SAFETY: `fresh` was never published; reclaim it immediately.
                    drop(unsafe { Box::from_raw(fresh) });
                    slot_ptr = existing;
                }
            }
        }
        // SAFETY: `slot_ptr` is permanently published in `EpollLeafPage`.
        Some(unsafe { &*slot_ptr })
    }

    pub(super) fn clear_epfd(fd: RawFd) {
        if let Some(slot) = lookup_epfd_slot(fd) {
            slot.clear();
        }
    }

    fn snapshot_conn(fd: RawFd, expected_id: u64) -> Option<RingReadiness> {
        let conn = lookup_conn(fd)?;
        if conn.conn_id != expected_id {
            return None;
        }
        Some(RingReadiness {
            has_readable: conn.core.has_readable(),
            has_unread_bytes: conn.core.has_unread_bytes(),
            has_writable: conn.core.has_writable(),
            peer_closed: conn.core.peer_closed(),
            rx_tail: conn.core.rx_tail_snapshot(),
            tx_head: conn.core.tx_head_snapshot(),
        })
    }

    fn epoll_err_to_errno(err: EpollError) -> c_int {
        match err {
            EpollError::AlreadyExists => libc::EEXIST,
            EpollError::NotFound => libc::ENOENT,
            EpollError::InvalidOp => libc::EINVAL,
            EpollError::CapacityExceeded => libc::ENOMEM,
        }
    }

    fn emit_fired(out: &mut [libc::epoll_event], fired: &[FiredEvent], cursor: &mut usize) {
        for ev in fired {
            if let Some(slot) = out.get_mut(*cursor) {
                slot.events = ev.events;
                slot.u64 = ev.data;
                *cursor = cursor.saturating_add(1);
            } else {
                break;
            }
        }
    }

    fn promote_or_fallback_pending_epoll(
        epfd: RawFd,
        state: &EpollFdState,
        orig_fd: RawFd,
        nonce: u32,
        out_events: &mut [libc::epoll_event],
        written: &mut usize,
    ) {
        let LookupEntry::Entry(FdEntry::Pending(pend)) = lookup_entry(orig_fd) else {
            let mut p_guard = state.lock_pending();
            let entry_opt = p_guard
                .iter()
                .position(|e| e.fd == orig_fd)
                .map(|i| p_guard.swap_remove(i));
            drop(p_guard);
            if let (Some(entry), Some(conn)) = (entry_opt, lookup_conn(orig_fd)) {
                let mut k_ev = libc::epoll_event {
                    events: crate::epoll_state::EPOLLIN
                        | crate::epoll_state::EPOLLHUP
                        | crate::epoll_state::EPOLLERR
                        | crate::epoll_state::EPOLLRDHUP,
                    u64: doorbell_tag(nonce, orig_fd),
                };
                // SAFETY: registers the promoted SHM doorbell fd on `epfd`.
                let _ = unsafe {
                    real_unix::epoll_ctl(
                        epfd,
                        crate::epoll_state::EPOLL_CTL_ADD,
                        orig_fd,
                        &raw mut k_ev,
                    )
                };
                let _ = state.lock_shm().ctl(
                    crate::epoll_state::EPOLL_CTL_ADD,
                    orig_fd,
                    conn.conn_id,
                    entry.events,
                    entry.data,
                );
            }
            state.refresh_has_shm();
            return;
        };

        let Some(res) = pend.try_advance(orig_fd) else {
            return;
        };
        let mut p_guard = state.lock_pending();
        let entry_opt = p_guard
            .iter()
            .position(|e| e.fd == orig_fd)
            .map(|i| p_guard.swap_remove(i));
        drop(p_guard);
        let Some(entry) = entry_opt else {
            state.refresh_has_shm();
            return;
        };

        match res {
            PendingResult::Promoted(conn) => {
                let mut k_ev = libc::epoll_event {
                    events: crate::epoll_state::EPOLLIN
                        | crate::epoll_state::EPOLLHUP
                        | crate::epoll_state::EPOLLERR
                        | crate::epoll_state::EPOLLRDHUP,
                    u64: doorbell_tag(nonce, orig_fd),
                };
                // SAFETY: registers the promoted SHM doorbell fd on `epfd`.
                let _ = unsafe {
                    real_unix::epoll_ctl(
                        epfd,
                        crate::epoll_state::EPOLL_CTL_ADD,
                        orig_fd,
                        &raw mut k_ev,
                    )
                };
                let _ = state.lock_shm().ctl(
                    crate::epoll_state::EPOLL_CTL_ADD,
                    orig_fd,
                    conn.conn_id,
                    entry.events,
                    entry.data,
                );
            }
            PendingResult::FallbackConnected | PendingResult::FallbackInProgress => {
                let mut k_ev = libc::epoll_event {
                    events: entry.events,
                    u64: entry.data,
                };
                // SAFETY: registers the fallen-back real socket on `epfd`.
                let rc = unsafe {
                    real_unix::epoll_ctl(
                        epfd,
                        crate::epoll_state::EPOLL_CTL_ADD,
                        orig_fd,
                        &raw mut k_ev,
                    )
                };
                if rc == 0 {
                    state.non_shm_count.fetch_add(1, Ordering::AcqRel);
                }
            }
            PendingResult::Failed(_) => {
                if let Some(slot) = out_events.get_mut(*written) {
                    slot.events = crate::epoll_state::EPOLLERR | crate::epoll_state::EPOLLOUT;
                    slot.u64 = entry.data;
                    *written = written.saturating_add(1);
                }
            }
        }
        state.refresh_has_shm();
    }

    fn is_internal_epoll_tag(nonce: u32, tag: u64) -> bool {
        decode_doorbell_tag(nonce, tag).is_some()
            || decode_doorbell_tag(pending_epoll_nonce(nonce), tag).is_some()
    }

    fn epoll_wait_impl(
        epfd: c_int,
        events_ptr: *mut libc::epoll_event,
        maxevents: c_int,
        timeout_ms: c_int,
        sigmask: *const sigset_t,
    ) -> c_int {
        let Ok(max_ev) = usize::try_from(maxevents) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        if max_ev == 0 || events_ptr.is_null() {
            set_errno(libc::EINVAL);
            return -1;
        }
        let nonce = epoll_nonce();

        let timeout = if timeout_ms < 0 {
            None
        } else {
            Some(Duration::from_millis(
                u64::try_from(timeout_ms).unwrap_or(0),
            ))
        };
        let immediate_zero = timeout.is_some_and(|d| d.is_zero());
        let deadline = timeout.and_then(|d| {
            if d.is_zero() {
                None
            } else {
                Instant::now().checked_add(d)
            }
        });

        let mut carried_non_shm: Vec<libc::epoll_event> = Vec::new();
        let state = match lookup_epfd_slot(epfd)
            .and_then(EpollSlot::get_cloned)
            .filter(|s| s.has_shm.load(Ordering::Acquire))
        {
            Some(s) => s,
            None => {
                let krc = if sigmask.is_null() {
                    // SAFETY: no SHM descriptors registered yet; direct passthrough.
                    unsafe { real_unix::epoll_wait(epfd, events_ptr, maxevents, timeout_ms) }
                } else {
                    // SAFETY: no SHM descriptors registered yet; direct passthrough.
                    unsafe {
                        real_unix::epoll_pwait(epfd, events_ptr, maxevents, timeout_ms, sigmask)
                    }
                };
                if krc <= 0 {
                    return krc;
                }
                let klen = usize::try_from(krc).unwrap_or(0).min(max_ev);
                // SAFETY: kernel populated `klen <= max_ev` entries in `events_ptr`.
                let returned = unsafe { std::slice::from_raw_parts(events_ptr, klen) };
                let saw_internal = returned
                    .iter()
                    .any(|ev| is_internal_epoll_tag(nonce, ev.u64));
                if !saw_internal {
                    return krc;
                }
                // Another thread added an SHM fd to `epfd` while we were blocked in `epoll_wait`!
                // Preserve any real non-SHM events and enter the SHM-aware collection loop.
                for ev in returned {
                    if !is_internal_epoll_tag(nonce, ev.u64) {
                        carried_non_shm.push(*ev);
                    }
                }
                match lookup_epfd_slot(epfd).and_then(EpollSlot::get_cloned) {
                    Some(s) => s,
                    None => {
                        // SAFETY: write back preserved real non-SHM events.
                        let out_events =
                            unsafe { std::slice::from_raw_parts_mut(events_ptr, max_ev) };
                        let mut written = 0usize;
                        for ev in &carried_non_shm {
                            if let Some(slot) = out_events.get_mut(written) {
                                *slot = *ev;
                                written = written.saturating_add(1);
                            }
                        }
                        return c_int::try_from(written).unwrap_or(c_int::MAX);
                    }
                }
            }
        };

        // SAFETY: caller guarantees `events_ptr` holds `max_ev` writable `epoll_event` structs.
        let out_events = unsafe { std::slice::from_raw_parts_mut(events_ptr, max_ev) };

        let mut fired: Vec<FiredEvent> = Vec::with_capacity(max_ev.min(INLINE_WATCHES));
        let mut armed_meta: Vec<(i32, u64, bool, bool)> = Vec::new();
        let mut raw_kernel: Vec<libc::epoll_event> = Vec::new();

        loop {
            // Drain cross-thread `epoll_ctl` wakeups BEFORE inspecting `EpollInterestSet` so any
            // concurrent `epoll_ctl` that completed before drain is visible below, and any
            // concurrent `epoll_ctl` after drain leaves `wake_efd` readable for kernel wakeup.
            state.drain_wake();

            let mut written = 0usize;
            for ev in carried_non_shm.drain(..) {
                if let Some(slot) = out_events.get_mut(written) {
                    *slot = ev;
                    written = written.saturating_add(1);
                }
            }

            // Advance any pending non-blocking SHM handshakes on `epfd`.
            let pending_fds: Vec<RawFd> = state.lock_pending().iter().map(|e| e.fd).collect();
            for pfd in pending_fds {
                promote_or_fallback_pending_epoll(
                    epfd,
                    &state,
                    pfd,
                    nonce,
                    out_events,
                    &mut written,
                );
            }

            fired.clear();
            let rem_for_shm = max_ev.saturating_sub(written);
            let shm_empty = {
                let mut set = state.lock_shm();
                if rem_for_shm > 0 {
                    set.collect_ready(rem_for_shm, snapshot_conn, &mut fired);
                }
                set.is_empty()
            };
            let pending_empty = state.lock_pending().is_empty();
            if shm_empty && pending_empty && written == 0 {
                state.has_shm.store(false, Ordering::Release);
                let rem = duration_to_poll_ms(remaining_timeout(deadline));
                return if sigmask.is_null() {
                    // SAFETY: all SHM descriptors closed/removed; delegate directly to kernel.
                    unsafe { real_unix::epoll_wait(epfd, events_ptr, maxevents, rem) }
                } else {
                    // SAFETY: all SHM descriptors closed/removed; delegate directly to kernel.
                    unsafe { real_unix::epoll_pwait(epfd, events_ptr, maxevents, rem, sigmask) }
                };
            }

            if written > 0 || !fired.is_empty() || immediate_zero {
                emit_fired(out_events, &fired, &mut written);
                let rem_slots = max_ev.saturating_sub(written);
                if rem_slots > 0 && state.non_shm_count.load(Ordering::Acquire) > 0 {
                    raw_kernel.resize(rem_slots, libc::epoll_event { events: 0, u64: 0 });
                    let rem_i32 = c_int::try_from(rem_slots).unwrap_or(c_int::MAX);
                    // SAFETY: non-blocking probe of non-SHM fds on `epfd`.
                    let krc =
                        unsafe { real_unix::epoll_wait(epfd, raw_kernel.as_mut_ptr(), rem_i32, 0) };
                    if krc < 0 && written == 0 {
                        return -1;
                    }
                    if krc > 0 {
                        let klen = usize::try_from(krc).unwrap_or(0).min(raw_kernel.len());
                        if let Some(slice) = raw_kernel.get(..klen) {
                            for ev in slice {
                                if !is_internal_epoll_tag(nonce, ev.u64)
                                    && let Some(slot) = out_events.get_mut(written)
                                {
                                    *slot = *ev;
                                    written = written.saturating_add(1);
                                }
                            }
                        }
                    }
                }
                return c_int::try_from(written).unwrap_or(c_int::MAX);
            }

            // Collect live armed SHM connections for adaptive look-while-paying + Dekker parking.
            {
                let set = state.lock_shm();
                set.armed_watches(&mut armed_meta);
            }
            let mut conns: Vec<(RawFd, bool, bool, Arc<ShmFdConn>)> =
                Vec::with_capacity(armed_meta.len());
            for &(fd, cid, want_in, want_out) in &armed_meta {
                if let Some(c) = lookup_conn(fd)
                    && c.conn_id == cid
                {
                    conns.push((fd, want_in, want_out, c));
                }
            }

            // Adaptive look-while-paying when `epfd` watches only SHM descriptors.
            let began_ns = host_clock_ns();
            let shm_only = pending_empty
                && state.non_shm_count.load(Ordering::Acquire) == 0
                && sigmask.is_null();
            if shm_only && !conns.is_empty() {
                let mut look_window: u64 = 0;
                for (_, _, _, c) in &conns {
                    if let Some(win) = c.core.should_look() {
                        look_window = look_window.max(win);
                    }
                }
                let capped = match remaining_timeout(deadline) {
                    Some(rem) => {
                        let rem_ns = u64::try_from(rem.as_nanos()).unwrap_or(u64::MAX);
                        if rem_ns == 0 {
                            return 0;
                        }
                        look_window.min(rem_ns)
                    }
                    None => look_window,
                };
                if capped > 0
                    && let Some(spending) = Spending::since(began_ns)
                {
                    let (mut now, mut looked) = (began_ns, 0u64);
                    while looked < capped {
                        let any_moved = conns.iter().any(|(_, wi, wo, c)| {
                            (*wi && c.core.has_readable()) || (*wo && c.core.has_writable())
                        });
                        if any_moved {
                            fired.clear();
                            {
                                let mut set = state.lock_shm();
                                set.collect_ready(max_ev, snapshot_conn, &mut fired);
                            }
                            if !fired.is_empty() {
                                for (_, _, _, c) in &conns {
                                    if !c.core.cached_at_max_credit.load(Ordering::Relaxed) {
                                        let mut costs = c.lock_costs();
                                        costs.answered(look_window, looked);
                                        c.core.sync_cost_cache(&mut costs);
                                    }
                                }
                                let mut out_cursor = 0usize;
                                emit_fired(out_events, &fired, &mut out_cursor);
                                return c_int::try_from(out_cursor).unwrap_or(c_int::MAX);
                            }
                        }
                        std::hint::spin_loop();
                        now = host_clock_ns();
                        looked = spending.by(now);
                    }
                    let lasted = now.saturating_sub(began_ns);
                    for (_, _, _, c) in &conns {
                        if c.core.should_look().is_some() {
                            let mut costs = c.lock_costs();
                            costs.looking.ran_out(lasted);
                            c.core.sync_cost_cache(&mut costs);
                        }
                    }
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        return 0;
                    }
                }
            }

            // Drain stale doorbells before arming Dekker flags.
            let mut eof_detected = false;
            for (fd, _, _, c) in &conns {
                if let Err(ShmError::PeerDisconnected) = c.core.wake.drain_if_rung(*fd) {
                    c.core.ctrl_eof.store(true, Ordering::Release);
                    eof_detected = true;
                }
            }
            if eof_detected {
                fired.clear();
                {
                    let mut set = state.lock_shm();
                    set.collect_ready(max_ev, snapshot_conn, &mut fired);
                }
                if !fired.is_empty() {
                    let mut out_cursor = 0usize;
                    emit_fired(out_events, &fired, &mut out_cursor);
                    return c_int::try_from(out_cursor).unwrap_or(c_int::MAX);
                }
            }

            let wait_sleep = conns.first().and_then(|(_, _, _, c)| {
                let win = c.core.cached_sleep_window.load(Ordering::Relaxed);
                if win > 0 { Some(win) } else { None }
            });
            let wait_meta = Wait {
                began_ns,
                sleep: wait_sleep,
            };

            let mut ext_guards: Vec<(RawFd, ExtPollerGuard<'_, os_unix::UnixExtWaker>)> =
                Vec::with_capacity(conns.len());
            let mut wake_efd_raw: Option<RawFd> = None;
            for (fd, _, _, c) in &conns {
                if let Some(g) = c.core.wake.try_enter_ext_uncontended() {
                    ext_guards.push((*fd, g));
                } else {
                    if wake_efd_raw.is_none() {
                        wake_efd_raw = state.ensure_wake_efd(epfd, nonce);
                    }
                    let waker = wake_efd_raw.map(os_unix::UnixExtWaker::EventFd);
                    ext_guards.push((*fd, c.core.wake.enter_ext(waker)));
                }
            }

            let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(conns.len().saturating_mul(2));
            for (_, want_in, want_out, c) in &conns {
                if *want_in {
                    guards.push(ParkGuard::arm(
                        ParkDir::Rx,
                        c.core.mapping.atomic_u32(c.core.rx.cons_parked),
                        &c.core.wake,
                    ));
                }
                if *want_out {
                    guards.push(ParkGuard::arm(
                        ParkDir::Tx,
                        c.core.mapping.atomic_u32(c.core.tx.prod_parked),
                        &c.core.wake,
                    ));
                }
            }

            // Dekker recheck after `SeqCst` fence: zero lost wakeups.
            fired.clear();
            {
                let mut set = state.lock_shm();
                set.collect_ready(max_ev, snapshot_conn, &mut fired);
            }
            if !fired.is_empty() {
                drop(guards);
                drop(ext_guards);
                let mut out_cursor = 0usize;
                emit_fired(out_events, &fired, &mut out_cursor);
                return c_int::try_from(out_cursor).unwrap_or(c_int::MAX);
            }

            raw_kernel.resize(max_ev, libc::epoll_event { events: 0, u64: 0 });
            let rem_ms = duration_to_poll_ms(remaining_timeout(deadline));
            let measure_sleep = shm_only
                && conns
                    .first()
                    .is_some_and(|(_, _, _, c)| c.core.cached_sleep_due.load(Ordering::Relaxed));
            let cpu_before = if measure_sleep {
                crate::clock::thread_cpu_now()
            } else {
                None
            };
            let krc = if sigmask.is_null() {
                // SAFETY: `raw_kernel` holds `max_ev` writable `epoll_event` structs.
                unsafe { real_unix::epoll_wait(epfd, raw_kernel.as_mut_ptr(), maxevents, rem_ms) }
            } else {
                // SAFETY: `raw_kernel` holds `max_ev` writable `epoll_event` structs.
                unsafe {
                    real_unix::epoll_pwait(
                        epfd,
                        raw_kernel.as_mut_ptr(),
                        maxevents,
                        rem_ms,
                        sigmask,
                    )
                }
            };
            let measured_sleep = match (
                cpu_before,
                if measure_sleep {
                    crate::clock::thread_cpu_now()
                } else {
                    None
                },
            ) {
                (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                _ => None,
            };
            drop(guards);

            if krc < 0 {
                drop(ext_guards);
                return -1;
            }

            let mut deferred_to_leader = false;
            let mut out_written = 0usize;
            let klen = usize::try_from(krc).unwrap_or(0).min(raw_kernel.len());
            if let Some(slice) = raw_kernel.get(..klen) {
                for ev in slice {
                    if let Some(orig_fd) = decode_doorbell_tag(pending_epoll_nonce(nonce), ev.u64) {
                        promote_or_fallback_pending_epoll(
                            epfd,
                            &state,
                            orig_fd,
                            nonce,
                            out_events,
                            &mut out_written,
                        );
                    } else if let Some(shm_fd) = decode_doorbell_tag(nonce, ev.u64) {
                        if shm_fd == WAKE_FD_SENTINEL {
                            state.drain_wake();
                        } else if let Some(c) = lookup_conn(shm_fd) {
                            let wid = ext_guards
                                .iter()
                                .find(|(f, _)| *f == shm_fd)
                                .and_then(|(_, g)| g.waker_id());
                            let hup_only = (ev.events
                                & (crate::epoll_state::EPOLLHUP
                                    | crate::epoll_state::EPOLLERR
                                    | crate::epoll_state::EPOLLRDHUP))
                                != 0
                                && (ev.events & crate::epoll_state::EPOLLIN) == 0;
                            match c.core.wake.drain_wakes_ext(shm_fd, wid, hup_only) {
                                Ok(true) => {}
                                Ok(false) => deferred_to_leader = true,
                                Err(ShmError::PeerDisconnected) => {
                                    c.core.ctrl_eof.store(true, Ordering::Release);
                                }
                                Err(_) => {}
                            }
                            let mut costs = c.lock_costs();
                            if let Some(cost_ns) = measured_sleep {
                                costs.sleep.record(cost_ns);
                            }
                            costs.woke(wait_meta, c.core.peer_rang());
                            c.core.sync_cost_cache(&mut costs);
                        }
                    } else if let Some(slot) = out_events.get_mut(out_written) {
                        *slot = *ev;
                        out_written = out_written.saturating_add(1);
                    }
                }
            }
            drop(ext_guards);
            if let Some(cost_ns) = measured_sleep
                && let Some((_, _, _, first_c)) = conns.first()
            {
                let mut costs = first_c.lock_costs();
                if costs.sleep.mean_ns().is_none() {
                    costs.sleep.record(cost_ns);
                    first_c.core.sync_cost_cache(&mut costs);
                }
            }

            let rem_slots = max_ev.saturating_sub(out_written);
            if rem_slots > 0 {
                fired.clear();
                {
                    let mut set = state.lock_shm();
                    set.collect_ready(rem_slots, snapshot_conn, &mut fired);
                }
                emit_fired(out_events, &fired, &mut out_written);
            }
            if out_written > 0 {
                return c_int::try_from(out_written).unwrap_or(c_int::MAX);
            }
            if krc == 0 || deadline.is_some_and(|end| Instant::now() >= end) {
                return 0;
            }
            if deferred_to_leader {
                std::thread::yield_now();
            }
        }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn connect(
        fd: c_int,
        addr: *const sockaddr,
        addrlen: socklen_t,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `connect(2)` ABI.
        unsafe { amphora_interpose_connect(fd, addr, addrlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn read(fd: c_int, buf: *mut c_void, count: size_t) -> ssize_t {
        // SAFETY: delegates with exact POSIX `read(2)` ABI.
        unsafe { amphora_interpose_read(fd, buf, count) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn readv(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t {
        // SAFETY: delegates with exact POSIX `readv(2)` ABI.
        unsafe { amphora_interpose_readv(fd, iov, iovcnt) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn recv(
        fd: c_int,
        buf: *mut c_void,
        len: size_t,
        flags: c_int,
    ) -> ssize_t {
        // SAFETY: delegates with exact POSIX `recv(2)` ABI.
        unsafe { amphora_interpose_recv(fd, buf, len, flags) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn recvfrom(
        fd: c_int,
        buf: *mut c_void,
        len: size_t,
        flags: c_int,
        src_addr: *mut sockaddr,
        addrlen: *mut socklen_t,
    ) -> ssize_t {
        // SAFETY: delegates with exact POSIX `recvfrom(2)` ABI.
        unsafe { amphora_interpose_recvfrom(fd, buf, len, flags, src_addr, addrlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> ssize_t {
        // SAFETY: delegates with exact POSIX `recvmsg(2)` ABI.
        unsafe { amphora_interpose_recvmsg(fd, msg, flags) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn write(fd: c_int, buf: *const c_void, count: size_t) -> ssize_t {
        // SAFETY: delegates with exact POSIX `write(2)` ABI.
        unsafe { amphora_interpose_write(fd, buf, count) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn send(
        fd: c_int,
        buf: *const c_void,
        len: size_t,
        flags: c_int,
    ) -> ssize_t {
        // SAFETY: delegates with exact POSIX `send(2)` ABI.
        unsafe { amphora_interpose_send(fd, buf, len, flags) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn sendto(
        fd: c_int,
        buf: *const c_void,
        len: size_t,
        flags: c_int,
        dest_addr: *const sockaddr,
        addrlen: socklen_t,
    ) -> ssize_t {
        // SAFETY: delegates with exact POSIX `sendto(2)` ABI.
        unsafe { amphora_interpose_sendto(fd, buf, len, flags, dest_addr, addrlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> ssize_t {
        // SAFETY: delegates with exact POSIX `sendmsg(2)` ABI.
        unsafe { amphora_interpose_sendmsg(fd, msg, flags) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn writev(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t {
        // SAFETY: delegates with exact POSIX `writev(2)` ABI.
        unsafe { amphora_interpose_writev(fd, iov, iovcnt) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn poll(fds: *mut pollfd, nfds: nfds_t, timeout: c_int) -> c_int {
        // SAFETY: delegates with exact POSIX `poll(2)` ABI.
        unsafe { amphora_interpose_poll(fds, nfds, timeout) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn ppoll(
        fds: *mut pollfd,
        nfds: nfds_t,
        tmo_p: *const timespec,
        sigmask: *const sigset_t,
    ) -> c_int {
        let Some(_guard) = ShimGuard::try_enter() else {
            // SAFETY: re-entrant shim call; forward to real `ppoll(2)`.
            return unsafe { real_unix::ppoll(fds, nfds, tmo_p, sigmask) };
        };
        if !sigmask.is_null() {
            // SAFETY: custom sigmask requires kernel atomic signal mask swap.
            return unsafe { real_unix::ppoll(fds, nfds, tmo_p, sigmask) };
        }
        let dur = match timespec_to_duration(tmo_p) {
            Ok(d) => d,
            Err(()) => {
                set_errno(libc::EINVAL);
                return -1;
            }
        };
        poll_impl(fds, nfds, dur)
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn select(
        nfds: c_int,
        readfds: *mut fd_set,
        writefds: *mut fd_set,
        exceptfds: *mut fd_set,
        timeout: *mut timeval,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `select(2)` ABI.
        unsafe { amphora_interpose_select(nfds, readfds, writefds, exceptfds, timeout) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn pselect(
        nfds: c_int,
        readfds: *mut fd_set,
        writefds: *mut fd_set,
        exceptfds: *mut fd_set,
        timeout: *const timespec,
        sigmask: *const sigset_t,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `pselect(2)` ABI.
        unsafe { amphora_interpose_pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn epoll_ctl(
        epfd: c_int,
        op: c_int,
        fd: c_int,
        event: *mut libc::epoll_event,
    ) -> c_int {
        let Some(_guard) = ShimGuard::try_enter() else {
            // SAFETY: re-entrant shim call; forward to real `epoll_ctl(2)`.
            return unsafe { real_unix::epoll_ctl(epfd, op, fd, event) };
        };
        let mut entry = lookup_entry(fd);
        if let LookupEntry::Entry(FdEntry::Pending(ref pend)) = entry
            && let Some(PendingResult::Promoted(conn)) = pend.try_advance(fd)
        {
            entry = LookupEntry::Entry(FdEntry::Connected(conn));
        }

        if let LookupEntry::Entry(FdEntry::Connected(conn)) = entry {
            let Some(slot) = get_or_alloc_epfd_slot(epfd) else {
                set_errno(libc::EBADF);
                return -1;
            };
            let state = slot.get_or_insert();
            let nonce = epoll_nonce();
            if op == crate::epoll_state::EPOLL_CTL_DEL {
                let mut set = state.lock_shm();
                let removed = set.remove_fd(fd);
                drop(set);
                state.refresh_has_shm();
                // SAFETY: removing doorbell fd from real kernel `epfd`.
                let rc = unsafe { real_unix::epoll_ctl(epfd, op, fd, event) };
                if rc == 0 || removed {
                    return 0;
                }
                return rc;
            }
            if event.is_null() {
                set_errno(libc::EFAULT);
                return -1;
            }
            // SAFETY: caller passed a live `epoll_event`.
            let user_ev = unsafe { *event };
            let mut k_ev = libc::epoll_event {
                events: crate::epoll_state::EPOLLIN
                    | crate::epoll_state::EPOLLHUP
                    | crate::epoll_state::EPOLLERR
                    | crate::epoll_state::EPOLLRDHUP,
                u64: doorbell_tag(nonce, fd),
            };
            // SAFETY: registering/updating the underlying kernel doorbell socket on `epfd`.
            let rc = unsafe { real_unix::epoll_ctl(epfd, op, fd, &raw mut k_ev) };
            if rc != 0 {
                return rc;
            }
            let mut set = state.lock_shm();
            if let Err(err) = set.ctl(op, fd, conn.conn_id, user_ev.events, user_ev.u64) {
                drop(set);
                if op == crate::epoll_state::EPOLL_CTL_ADD {
                    // SAFETY: rollback kernel registration on table error.
                    let _ = unsafe {
                        real_unix::epoll_ctl(
                            epfd,
                            crate::epoll_state::EPOLL_CTL_DEL,
                            fd,
                            std::ptr::null_mut(),
                        )
                    };
                }
                set_errno(epoll_err_to_errno(err));
                return -1;
            }
            drop(set);
            state.has_shm.store(true, Ordering::Release);
            // Wake any thread currently blocked in `epoll_wait(epfd)` so it inspects the new/
            // modified SHM descriptor and arms Dekker parking on its rings (`epoll_wait(2)`).
            state.signal_wake(epfd, nonce);
            return 0;
        }
        if let LookupEntry::Entry(FdEntry::Pending(pend)) = entry {
            let Some(slot) = get_or_alloc_epfd_slot(epfd) else {
                set_errno(libc::EBADF);
                return -1;
            };
            let state = slot.get_or_insert();
            let nonce = epoll_nonce();
            let cfd = pend.ctrl_fd();
            if op == crate::epoll_state::EPOLL_CTL_DEL {
                let mut p_guard = state.lock_pending();
                let before = p_guard.len();
                p_guard.retain(|e| e.fd != fd);
                let removed = p_guard.len() < before;
                drop(p_guard);
                state.refresh_has_shm();
                if cfd >= 0 {
                    // SAFETY: removing pending control socket from `epfd`.
                    let _ = unsafe { real_unix::epoll_ctl(epfd, op, cfd, std::ptr::null_mut()) };
                }
                if removed {
                    return 0;
                }
                set_errno(libc::ENOENT);
                return -1;
            }
            if event.is_null() {
                set_errno(libc::EFAULT);
                return -1;
            }
            // SAFETY: caller passed a live `epoll_event`.
            let user_ev = unsafe { *event };
            let mut k_ev = libc::epoll_event {
                events: if pend.is_ctrl_connecting() {
                    crate::epoll_state::EPOLLOUT
                        | crate::epoll_state::EPOLLHUP
                        | crate::epoll_state::EPOLLERR
                } else {
                    crate::epoll_state::EPOLLIN
                        | crate::epoll_state::EPOLLHUP
                        | crate::epoll_state::EPOLLERR
                },
                u64: doorbell_tag(pending_epoll_nonce(nonce), fd),
            };
            if cfd >= 0 {
                // SAFETY: registering/updating the pending control socket on `epfd`.
                let rc = unsafe { real_unix::epoll_ctl(epfd, op, cfd, &raw mut k_ev) };
                if rc != 0 {
                    return rc;
                }
            }
            let mut p_guard = state.lock_pending();
            p_guard.retain(|e| e.fd != fd);
            p_guard.push(PendingEpollEntry {
                fd,
                events: user_ev.events,
                data: user_ev.u64,
            });
            drop(p_guard);
            state.has_shm.store(true, Ordering::Release);
            state.signal_wake(epfd, nonce);
            return 0;
        }
        // Non-SHM fd: forward to kernel and keep `non_shm_count` accurate even if added before any
        // SHM descriptor is registered on `epfd`.
        // SAFETY: caller upholds `epoll_ctl(2)` invariants.
        let rc = unsafe { real_unix::epoll_ctl(epfd, op, fd, event) };
        if rc == 0 {
            if op == crate::epoll_state::EPOLL_CTL_ADD {
                if let Some(slot) = get_or_alloc_epfd_slot(epfd) {
                    slot.get_or_insert()
                        .non_shm_count
                        .fetch_add(1, Ordering::AcqRel);
                }
            } else if op == crate::epoll_state::EPOLL_CTL_DEL
                && let Some(state) = lookup_epfd_slot(epfd).and_then(EpollSlot::get_cloned)
            {
                let mut set = state.lock_shm();
                let was_shm = set.remove_fd(fd);
                let empty = set.is_empty();
                drop(set);
                if empty {
                    state.has_shm.store(false, Ordering::Release);
                }
                if !was_shm {
                    let _ =
                        state
                            .non_shm_count
                            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                                Some(n.saturating_sub(1))
                            });
                }
            }
        }
        rc
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn epoll_wait(
        epfd: c_int,
        events: *mut libc::epoll_event,
        maxevents: c_int,
        timeout: c_int,
    ) -> c_int {
        let Some(_guard) = ShimGuard::try_enter() else {
            // SAFETY: re-entrant shim call; forward to real `epoll_wait(2)`.
            return unsafe { real_unix::epoll_wait(epfd, events, maxevents, timeout) };
        };
        epoll_wait_impl(epfd, events, maxevents, timeout, std::ptr::null())
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn epoll_pwait(
        epfd: c_int,
        events: *mut libc::epoll_event,
        maxevents: c_int,
        timeout: c_int,
        sigmask: *const sigset_t,
    ) -> c_int {
        let Some(_guard) = ShimGuard::try_enter() else {
            // SAFETY: re-entrant shim call; forward to real `epoll_pwait(2)`.
            return unsafe { real_unix::epoll_pwait(epfd, events, maxevents, timeout, sigmask) };
        };
        epoll_wait_impl(epfd, events, maxevents, timeout, sigmask)
    }

    fn dispatch_shm_fcntl(fd: c_int, cmd: c_int, arg: usize) -> Option<c_int> {
        let fgen = current_fork_gen();
        if !lookup_slot(fd).is_some_and(|s| s.is_occupied_for_gen(fgen)) {
            return None;
        }
        if cmd == libc::F_GETFL {
            // SAFETY: handles `F_GETFL` on registered SHM fd.
            return Some(unsafe { amphora_interpose_fcntl_getfl(fd) });
        }
        if cmd == libc::F_SETFL {
            let flags = i32::try_from(arg & 0xFFFF_FFFF).unwrap_or(0);
            // SAFETY: handles `F_SETFL` on registered SHM fd.
            return Some(unsafe { amphora_interpose_fcntl_setfl(fd, flags) });
        }
        if cmd == libc::F_DUPFD || cmd == libc::F_DUPFD_CLOEXEC {
            let min_fd = i32::try_from(arg & 0xFFFF_FFFF).unwrap_or(0);
            // SAFETY: handles `F_DUPFD*` on registered SHM fd.
            return Some(unsafe { amphora_interpose_fcntl_dupfd(fd, cmd, min_fd) });
        }
        None
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn fcntl(fd: c_int, cmd: c_int, arg: usize) -> c_int {
        if let Some(rc) = dispatch_shm_fcntl(fd, cmd, arg) {
            return rc;
        }
        // SAFETY: System V ABI passes 3rd integer/pointer arg identically in register on Linux.
        unsafe { real_unix::fcntl_ptr(fd, cmd, arg as *mut c_void) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn ioctl(fd: c_int, req: real_unix::IoctlReq, arg: *mut c_void) -> c_int {
        let fgen = current_fork_gen();
        if req == libc::FIONBIO && lookup_slot(fd).is_some_and(|s| s.is_occupied_for_gen(fgen)) {
            // SAFETY: caller passed `int *` for `FIONBIO`.
            return unsafe { amphora_interpose_ioctl_fionbio(fd, arg.cast::<c_int>()) };
        }
        // SAFETY: System V ABI forwards `ioctl(fd, req, arg)` identically on Linux glibc & musl.
        unsafe { real_unix::ioctl_ptr(fd, req, arg) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut socklen_t,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `getsockopt(2)` ABI.
        unsafe { amphora_interpose_getsockopt(fd, level, optname, optval, optlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: socklen_t,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `setsockopt(2)` ABI.
        unsafe { amphora_interpose_setsockopt(fd, level, optname, optval, optlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn getsockname(
        fd: c_int,
        addr: *mut sockaddr,
        addrlen: *mut socklen_t,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `getsockname(2)` ABI.
        unsafe { amphora_interpose_getsockname(fd, addr, addrlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn getpeername(
        fd: c_int,
        addr: *mut sockaddr,
        addrlen: *mut socklen_t,
    ) -> c_int {
        // SAFETY: delegates with exact POSIX `getpeername(2)` ABI.
        unsafe { amphora_interpose_getpeername(fd, addr, addrlen) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn shutdown(fd: c_int, how: c_int) -> c_int {
        // SAFETY: delegates with exact POSIX `shutdown(2)` ABI.
        unsafe { amphora_interpose_shutdown(fd, how) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn close(fd: c_int) -> c_int {
        // SAFETY: delegates with exact POSIX `close(2)` ABI.
        unsafe { amphora_interpose_close(fd) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn dup(oldfd: c_int) -> c_int {
        // SAFETY: delegates with exact POSIX `dup(2)` ABI.
        unsafe { amphora_interpose_dup(oldfd) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn dup2(oldfd: c_int, newfd: c_int) -> c_int {
        // SAFETY: delegates with exact POSIX `dup2(2)` ABI.
        unsafe { amphora_interpose_dup2(oldfd, newfd) }
    }

    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn dup3(oldfd: c_int, newfd: c_int, flags: c_int) -> c_int {
        if oldfd == newfd {
            // SAFETY: Linux `dup3` returns `EINVAL` when `oldfd == newfd`.
            return unsafe { real_unix::dup3(oldfd, newfd, flags) };
        }
        clear_epfd(newfd);
        if let Some(slot) = lookup_slot(newfd)
            && let Some(peeked) = slot.get_cloned()
        {
            if current_pid() != peeked.owner_pid() {
                if current_fork_gen() != peeked.fork_gen() {
                    let _ = slot.replace(None);
                }
            } else if let Some(prev) = slot.replace(None)
                && let Some(_guard) = ShimGuard::try_enter()
            {
                close_replaced_entry(prev, newfd);
            }
        }
        // SAFETY: executing real Linux `dup3(2)`.
        let rc = unsafe { real_unix::dup3(oldfd, newfd, flags) };
        if rc >= 0
            && let LookupEntry::Entry(entry) = lookup_entry(oldfd)
            && let Some(prev) = register_entry(newfd, entry)
        {
            close_replaced_entry(prev, newfd);
        }
        rc
    }

    #[cfg(target_env = "gnu")]
    mod gnu_fortify {
        use super::*;
        use crate::discovery::{validate_fortify_array, validate_fortify_bytes};

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn fcntl64(fd: c_int, cmd: c_int, arg: usize) -> c_int {
            if let Some(rc) = dispatch_shm_fcntl(fd, cmd, arg) {
                return rc;
            }
            // SAFETY: System V ABI forwards `fcntl64(fd, cmd, arg)` identically on glibc.
            unsafe { real_unix::fcntl64_ptr(fd, cmd, arg as *mut c_void) }
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn __read_chk(
            fd: c_int,
            buf: *mut c_void,
            nbytes: size_t,
            buflen: size_t,
        ) -> ssize_t {
            let fgen = current_fork_gen();
            if lookup_slot(fd).is_some_and(|s| s.is_occupied_for_gen(fgen)) {
                if validate_fortify_bytes(nbytes, buflen).is_err() {
                    real_unix::chk_fail();
                }
                // SAFETY: validated `nbytes <= buflen`; delegates to SHM `read`.
                return unsafe { amphora_interpose_read(fd, buf, nbytes) };
            }
            // SAFETY: non-SHM fd; delegates to real glibc `__read_chk`.
            unsafe { real_unix::read_chk(fd, buf, nbytes, buflen) }
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn __recv_chk(
            fd: c_int,
            buf: *mut c_void,
            len: size_t,
            buflen: size_t,
            flags: c_int,
        ) -> ssize_t {
            let fgen = current_fork_gen();
            if lookup_slot(fd).is_some_and(|s| s.is_occupied_for_gen(fgen)) {
                if validate_fortify_bytes(len, buflen).is_err() {
                    real_unix::chk_fail();
                }
                // SAFETY: validated `len <= buflen`; delegates to SHM `recv`.
                return unsafe { amphora_interpose_recv(fd, buf, len, flags) };
            }
            // SAFETY: non-SHM fd; delegates to real glibc `__recv_chk`.
            unsafe { real_unix::recv_chk(fd, buf, len, buflen, flags) }
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn __recvfrom_chk(
            fd: c_int,
            buf: *mut c_void,
            len: size_t,
            buflen: size_t,
            flags: c_int,
            src_addr: *mut sockaddr,
            addrlen: *mut socklen_t,
        ) -> ssize_t {
            let fgen = current_fork_gen();
            if lookup_slot(fd).is_some_and(|s| s.is_occupied_for_gen(fgen)) {
                if validate_fortify_bytes(len, buflen).is_err() {
                    real_unix::chk_fail();
                }
                // SAFETY: validated `len <= buflen`; delegates to SHM `recvfrom`.
                return unsafe {
                    amphora_interpose_recvfrom(fd, buf, len, flags, src_addr, addrlen)
                };
            }
            // SAFETY: non-SHM fd; delegates to real glibc `__recvfrom_chk`.
            unsafe { real_unix::recvfrom_chk(fd, buf, len, buflen, flags, src_addr, addrlen) }
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn __poll_chk(
            fds: *mut pollfd,
            nfds: nfds_t,
            timeout: c_int,
            fdslen: size_t,
        ) -> c_int {
            let count = usize::try_from(nfds).unwrap_or(usize::MAX);
            if validate_fortify_array(count, std::mem::size_of::<pollfd>(), fdslen).is_err() {
                real_unix::chk_fail();
            }
            // SAFETY: validated `nfds * size_of::<pollfd>() <= fdslen`; delegates to `poll`.
            unsafe { amphora_interpose_poll(fds, nfds, timeout) }
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn __ppoll_chk(
            fds: *mut pollfd,
            nfds: nfds_t,
            tmo_p: *const timespec,
            sigmask: *const sigset_t,
            fdslen: size_t,
        ) -> c_int {
            let count = usize::try_from(nfds).unwrap_or(usize::MAX);
            if validate_fortify_array(count, std::mem::size_of::<pollfd>(), fdslen).is_err() {
                real_unix::chk_fail();
            }
            // SAFETY: validated `nfds * size_of::<pollfd>() <= fdslen`; delegates to `ppoll`.
            unsafe { ppoll(fds, nfds, tmo_p, sigmask) }
        }
    }
}
