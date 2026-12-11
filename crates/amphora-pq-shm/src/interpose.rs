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
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use libc::{
    fd_set, iovec, msghdr, nfds_t, pollfd, sigset_t, size_t, sockaddr, socklen_t, ssize_t,
    timespec, timeval,
};

use crate::adaptive::{Spending, Wait};
use crate::clock::host_clock_ns;
use crate::discovery::{
    ConnectTarget, ShmEnvConfig, parse_ipv4_loopback, parse_ipv6_loopback, resolve_candidates,
};
use crate::layout::{RingSide, ShmError};
use crate::os_unix;
use crate::real_unix;
use crate::stream::{ParkGuard, ShmCore, ShmIoState, verify_shm_header};

/// Format: 256 descriptors per leaf page (`1 << 8`), 4096 directory entries (`1 << 12`) covering
/// `1,048,576` fds (Linux `NR_OPEN` / macOS max open files) with zero upfront heap allocation.
const LEAF_SHIFT: usize = 8;
const LEAF_SIZE: usize = 1 << LEAF_SHIFT;
const LEAF_MASK: usize = LEAF_SIZE - 1;
const DIR_SIZE: usize = 4096;
const MAX_TRACKED_FDS: usize = DIR_SIZE * LEAF_SIZE;

/// Stack inline watch limit for `poll`/`select` (larger sets spill cleanly to `Vec`).
const INLINE_WATCHES: usize = 64;

/// Cache-line-aligned per-fd holder eliminating false sharing across concurrent client threads.
#[repr(align(128))]
struct FdSlot {
    /// Lightweight per-fd spin guard protecting only the `Option<Arc<ShmFdConn>>` pointer swap.
    /// Never held across any I/O or blocking syscall.
    lock: AtomicBool,
    conn: std::cell::UnsafeCell<Option<Arc<ShmFdConn>>>,
}

// SAFETY: `conn` is accessed exclusively while holding `lock`.
unsafe impl Sync for FdSlot {}

impl FdSlot {
    fn new() -> Self {
        Self {
            lock: AtomicBool::new(false),
            conn: std::cell::UnsafeCell::new(None),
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
    fn get_cloned(&self) -> Option<Arc<ShmFdConn>> {
        self.acquire();
        // SAFETY: `self.lock` guarantees exclusive access to `self.conn`.
        let out = unsafe { (*self.conn.get()).clone() };
        self.release();
        out
    }

    #[inline]
    fn is_occupied(&self) -> bool {
        self.acquire();
        // SAFETY: `self.lock` guarantees exclusive access to `self.conn`.
        let occupied = unsafe { (*self.conn.get()).is_some() };
        self.release();
        occupied
    }

    fn replace(&self, next: Option<Arc<ShmFdConn>>) -> Option<Arc<ShmFdConn>> {
        self.acquire();
        // SAFETY: `self.lock` guarantees exclusive access to `self.conn`.
        let prev = unsafe { std::mem::replace(&mut *self.conn.get(), next) };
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
#[cfg(target_os = "linux")]
static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Snapshot of a caller's original loopback `sockaddr` saved across TCP->SHM upgrades so
/// `getpeername(2)` / `getsockname(2)` keep returning the expected `AF_INET`/`AF_INET6` endpoint.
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

#[inline]
fn lookup_conn(fd: RawFd) -> Option<Arc<ShmFdConn>> {
    lookup_slot(fd)?.get_cloned()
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

fn register_conn(fd: RawFd, conn: Arc<ShmFdConn>) -> Option<Arc<ShmFdConn>> {
    get_or_alloc_slot(fd).and_then(|slot| slot.replace(Some(conn)))
}

fn remove_conn(fd: RawFd) -> Option<Arc<ShmFdConn>> {
    lookup_slot(fd).and_then(|slot| slot.replace(None))
}

/// Shared connection state stored behind an `Arc` in the lock-free fd table.
///
/// `core` provides lock-free atomic readiness checks and Dekker parking flags; `io` serializes
/// ring cursor mutations without ever being held across kernel waits.
#[repr(align(128))]
struct ShmFdConn {
    #[cfg(target_os = "linux")]
    conn_id: u64,
    orig_peer: Option<SavedSockAddr>,
    core: ShmCore,
    io: Mutex<ShmIoState>,
}

impl ShmFdConn {
    fn new(core: ShmCore, orig_peer: Option<SavedSockAddr>) -> Self {
        Self {
            #[cfg(target_os = "linux")]
            conn_id: NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed),
            orig_peer,
            core,
            io: Mutex::new(ShmIoState::new()),
        }
    }

    fn lock_io(&self) -> std::sync::MutexGuard<'_, ShmIoState> {
        match self.io.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn close_if_last(conn: Arc<Self>, fd: RawFd) {
        if Arc::strong_count(&conn) == 1 {
            conn.core.close_with_fd(fd);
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

fn try_upgrade_connect(
    fd: RawFd,
    shm_path: &Path,
    orig_peer: Option<SavedSockAddr>,
) -> Result<(), ShmError> {
    // Preserve caller's original `FD_CLOEXEC` and `O_NONBLOCK` flags configured before `connect()`.
    // SAFETY: querying flags on caller's open socket fd.
    let orig_fd_flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFD) };
    // SAFETY: querying status flags on caller's open socket fd.
    let orig_fl_flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFL) };
    let nonblocking = orig_fl_flags >= 0 && (orig_fl_flags & libc::O_NONBLOCK) != 0;

    let timeout = pg_connect_timeout_from_env();
    let ctrl = os_unix::connect_ctrl_blocking(shm_path, timeout)?;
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

    let core = ShmCore::new(
        mapping,
        os_unix::WakeChannel::from_borrowed(fd),
        RingSide::Peer,
        ring_bytes,
        nonblocking,
    );
    let conn = Arc::new(ShmFdConn::new(core, orig_peer));
    if let Some(prev) = register_conn(fd, conn) {
        ShmFdConn::close_if_last(prev, fd);
    }
    UPGRADE_COUNT.fetch_add(1, Ordering::Relaxed);
    Ok(())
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

    let mut io = conn.lock_io();
    let res = if nonblock {
        match io.try_recv_stream(&conn.core, dst, peek, fd) {
            Ok(Some(n)) => Ok(n),
            Ok(None) => Err(ShmError::WouldBlock),
            Err(e) => Err(e),
        }
    } else {
        io.recv_blocking(&conn.core, dst, peek, None, fd)
    };
    drop(io);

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
    let nonblock =
        conn.core.nonblocking.load(Ordering::Acquire) || (flags & libc::MSG_DONTWAIT) != 0;

    let mut io = conn.lock_io();
    let res = if nonblock {
        io.try_send_stream(&conn.core, src, fd)
    } else {
        io.send_blocking(&conn.core, src, None, fd)
    };
    drop(io);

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
                            let mut io = w.conn.lock_io();
                            io.costs.answered(look_window, looked);
                            w.conn.core.sync_cost_cache(&mut io.costs);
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
                    let mut io = w.conn.lock_io();
                    io.costs.looking.ran_out(lasted);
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

        // Arm Dekker ParkGuards on every watched ring, then recheck rings before sleeping.
        let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(watches.len().saturating_mul(2));
        for w in watches.iter() {
            if w.want_in {
                guards.push(ParkGuard::arm(
                    w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                    &w.conn.core.wake,
                ));
            }
            if w.want_out {
                guards.push(ParkGuard::arm(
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
        let mut stack_pfds = [pollfd {
            fd: -1,
            events: 0,
            revents: 0,
        }; INLINE_WATCHES];
        let mut heap_pfds: Vec<pollfd> = Vec::new();
        let pfds: &mut [pollfd] = if watches.len() <= INLINE_WATCHES {
            match stack_pfds.get_mut(..watches.len()) {
                Some(s) => s,
                None => return -1,
            }
        } else {
            heap_pfds.resize(
                watches.len(),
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

        let rem_ms = duration_to_poll_ms(remaining_timeout(deadline));
        let nfds_val = nfds_t::try_from(pfds.len()).unwrap_or(0);

        // Measure OS sleep CPU cost when due on the primary connection and propagate to siblings.
        let measure_sleep = watches
            .first()
            .is_some_and(|w| w.conn.lock_io().costs.sleep.due());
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
        for (pfd, w) in pfds.iter().zip(watches.iter()) {
            let rev = pfd.revents;
            if rev != 0 {
                if let Err(ShmError::PeerDisconnected) =
                    os_unix::drain_wakes_raw(w.fd, &w.conn.core.wake.rung)
                {
                    w.conn.core.ctrl_eof.store(true, Ordering::Release);
                } else if rev & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    && rev & libc::POLLIN == 0
                {
                    w.conn.core.ctrl_eof.store(true, Ordering::Release);
                }
            }
            if let Some(cost_ns) = measured_sleep {
                let mut io = w.conn.lock_io();
                if rev != 0 || io.costs.sleep.mean_ns().is_none() {
                    io.costs.sleep.record(cost_ns);
                }
                if rev != 0 {
                    io.costs.woke(wait_meta, w.conn.core.peer_rang());
                }
                w.conn.core.sync_cost_cache(&mut io.costs);
            } else if rev != 0 {
                let mut io = w.conn.lock_io();
                io.costs.woke(wait_meta, w.conn.core.peer_rang());
                w.conn.core.sync_cost_cache(&mut io.costs);
            }
        }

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

        let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(watches.len().saturating_mul(2));
        for w in watches.iter() {
            if w.want_in {
                guards.push(ParkGuard::arm(
                    w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                    &w.conn.core.wake,
                ));
            }
            if w.want_out {
                guards.push(ParkGuard::arm(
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
        let nfds_val = nfds_t::try_from(fds.len()).unwrap_or(0);
        // SAFETY: `fds` is a valid live slice of `nfds_val` `pollfd` entries.
        let rc = unsafe { real_unix::poll(fds.as_mut_ptr(), nfds_val, rem_ms) };
        for (p, &orig) in fds.iter_mut().zip(orig_events.iter()) {
            p.events = orig;
        }
        drop(guards);

        if rc < 0 {
            return -1;
        }

        let mut total_ready = 0i32;
        for (idx, p) in fds.iter_mut().enumerate() {
            if let Some(w) = watches.find_by_idx(idx) {
                if p.revents != 0 {
                    if let Err(ShmError::PeerDisconnected) =
                        os_unix::drain_wakes_raw(w.fd, &w.conn.core.wake.rung)
                    {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    } else if p.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                        && p.revents & libc::POLLIN == 0
                    {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                }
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
    let mut non_shm_count = 0usize;
    for (idx, p) in fds.iter().enumerate() {
        if p.fd < 0 {
            continue;
        }
        if let Some(conn) = lookup_conn(p.fd) {
            watches.push(ShmWatch {
                idx,
                fd: p.fd,
                want_in: (p.events & (libc::POLLIN | libc::POLLRDNORM | libc::POLLPRI)) != 0,
                want_out: (p.events & (libc::POLLOUT | libc::POLLWRNORM)) != 0,
                conn,
            });
        } else {
            non_shm_count = non_shm_count.saturating_add(1);
        }
    }
    if watches.is_empty() {
        let ms = duration_to_poll_ms(timeout);
        // SAFETY: zero SHM fds present; straight pass-through to real `poll(2)`.
        return unsafe { real_unix::poll(fds_ptr, nfds, ms) };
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
    let nonblock =
        conn.core.nonblocking.load(Ordering::Acquire) || (flags & libc::MSG_DONTWAIT) != 0;
    let mut total = 0usize;
    let mut io = conn.lock_io();
    for vec in slices {
        if vec.iov_len == 0 {
            continue;
        }
        if vec.iov_base.is_null() {
            if total > 0 {
                break;
            }
            drop(io);
            set_errno(libc::EFAULT);
            return -1;
        }
        // SAFETY: each `iovec` describes `iov_len` readable bytes at `iov_base`.
        let src = unsafe { std::slice::from_raw_parts(vec.iov_base.cast::<u8>(), vec.iov_len) };
        let res = if nonblock {
            io.try_send_stream(&conn.core, src, fd)
        } else {
            io.send_blocking(&conn.core, src, None, fd)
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
                drop(io);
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
    let mut io = conn.lock_io();
    for vec in slices {
        if vec.iov_len == 0 {
            continue;
        }
        if vec.iov_base.is_null() {
            if total > 0 {
                break;
            }
            drop(io);
            set_errno(libc::EFAULT);
            return -1;
        }
        // SAFETY: each `iovec` describes `iov_len` writable bytes at `iov_base`.
        let dst = unsafe { std::slice::from_raw_parts_mut(vec.iov_base.cast::<u8>(), vec.iov_len) };
        let res = if total > 0 || nonblock {
            match io.try_recv_stream(&conn.core, dst, peek, fd) {
                Ok(Some(n)) => Ok(n),
                Ok(None) => Err(ShmError::WouldBlock),
                Err(e) => Err(e),
            }
        } else {
            io.recv_blocking(&conn.core, dst, peek, None, fd)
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
                drop(io);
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

    // Mixed path (both SHM and regular OS fds): translate to `poll_mixed` and map bits back.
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
    for (idx, p) in pfds.iter().enumerate() {
        if let Some(conn) = lookup_conn(p.fd) {
            mixed_watches.push(ShmWatch {
                idx,
                fd: p.fd,
                want_in: (p.events & libc::POLLIN) != 0,
                want_out: (p.events & libc::POLLOUT) != 0,
                conn,
            });
        }
    }

    let rc = poll_mixed(&mut pfds, &mixed_watches, timeout);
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
) -> (WatchList, bool) {
    let mut watches = WatchList::new();
    let mut non_shm_seen = false;
    let mut collect_fd = |fd: RawFd, want_in: bool, want_out: bool| {
        if let Some(existing) = watches.find_by_fd_mut(fd) {
            existing.want_in |= want_in;
            existing.want_out |= want_out;
        } else if let Some(conn) = lookup_conn(fd) {
            let idx = watches.len();
            watches.push(ShmWatch {
                idx,
                fd,
                want_in,
                want_out,
                conn,
            });
        } else {
            non_shm_seen = true;
        }
    };
    // SAFETY: caller upholds `select(2)` `fd_set` bounds for `0..nfds_usize`.
    unsafe {
        for_each_set_fd(readfds, nfds_usize, |fd| collect_fd(fd, true, false));
        for_each_set_fd(writefds, nfds_usize, |fd| collect_fd(fd, false, true));
        for_each_set_fd(exceptfds, nfds_usize, |fd| collect_fd(fd, false, false));
    }
    (watches, non_shm_seen)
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
    let (watches, non_shm_seen) = collect_select_watches(nfds_usize, readfds, writefds, exceptfds);
    if watches.is_empty() {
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

#[unsafe(no_mangle)]
pub extern "C" fn amphora_is_shm_fd(fd: c_int) -> c_int {
    c_int::from(lookup_slot(fd).is_some_and(FdSlot::is_occupied))
}

/// Interposes `connect(2)` to auto-upgrade local `.s.PGSQL.<port>` Unix sockets and loopback TCP
/// (`127.0.0.1:<port>` / `::1:<port>`) streams to `--pg-shm` with transparent fallback.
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

    if let Some(target) = parse_connect_target(addr, addrlen) {
        let is_loopback_tcp = matches!(target, ConnectTarget::LoopbackTcp { .. });
        if !is_loopback_tcp || is_stream_socket(fd) {
            let candidates = resolve_candidates(&target, &ShmEnvConfig::from_env());
            let saved_peer = if is_loopback_tcp {
                // SAFETY: caller upholds `connect(2)` `addr`/`addrlen` readability.
                unsafe { SavedSockAddr::from_raw(addr, addrlen) }
            } else {
                None
            };
            for shm_path in candidates {
                match try_upgrade_connect(fd, &shm_path, saved_peer) {
                    Ok(()) => {
                        if debug_log_enabled() {
                            debug_log(&format!(
                                "[amphora-pq-shm] upgraded fd={fd} ({target:?}) -> {}\n",
                                shm_path.display()
                            ));
                        }
                        return 0;
                    }
                    Err(err) => {
                        if debug_log_enabled() {
                            debug_log(&format!(
                                "[amphora-pq-shm] fallback fd={fd} ({target:?} -> {}): {err}\n",
                                shm_path.display()
                            ));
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        return shm_recv_common(fd, &conn, buf, count, 0);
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        return shm_recv_common(fd, &conn, buf, len, flags);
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let n = shm_recv_common(fd, &conn, buf, len, flags);
        if n >= 0 && !src_addr.is_null() && !addrlen.is_null() {
            // SAFETY: stream sockets do not populate peer address on `recvfrom`; set length 0.
            unsafe { *addrlen = 0 };
        }
        return n;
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        return shm_send_common(fd, &conn, buf, count, 0);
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        return shm_send_common(fd, &conn, buf, len, flags);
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        return shm_send_common(fd, &conn, buf, len, flags);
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let Ok(cnt) = usize::try_from(iovcnt) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        return shm_readv_common(fd, &conn, iov, cnt, 0);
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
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
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let Ok(cnt) = usize::try_from(iovcnt) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        return shm_writev_common(fd, &conn, iov, cnt, 0);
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
    let (watches, non_shm_seen) = collect_select_watches(nfds_usize, readfds, writefds, exceptfds);
    if watches.is_empty() {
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
    if sigmask.is_null() {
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
    let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(watches.len().saturating_mul(2));
    for w in watches.iter() {
        if w.want_in {
            guards.push(ParkGuard::arm(
                w.conn.core.mapping.atomic_u32(w.conn.core.rx.cons_parked),
                &w.conn.core.wake,
            ));
        }
        if w.want_out {
            guards.push(ParkGuard::arm(
                w.conn.core.mapping.atomic_u32(w.conn.core.tx.prod_parked),
                &w.conn.core.wake,
            ));
        }
    }
    // SAFETY: kernel `pselect` handles atomic `sigmask`; doorbell fds wake on peer ring activity.
    let rc = unsafe { real_unix::pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) };
    drop(guards);
    if rc > 0 {
        for w in watches.iter() {
            if let Err(ShmError::PeerDisconnected) =
                os_unix::drain_wakes_raw(w.fd, &w.conn.core.wake.rung)
            {
                w.conn.core.ctrl_eof.store(true, Ordering::Release);
            }
        }
    }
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
    if let Some(conn) = lookup_conn(fd) {
        if conn.core.nonblocking.load(Ordering::Acquire) {
            return flags | libc::O_NONBLOCK;
        }
        return flags & !libc::O_NONBLOCK;
    }
    flags
}

/// Interposes `fcntl(fd, F_SETFL, flags)` on registered shared-memory descriptors.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `fcntl(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_fcntl_setfl(fd: c_int, flags: c_int) -> c_int {
    if let Some(conn) = lookup_conn(fd) {
        let nonblock = (flags & libc::O_NONBLOCK) != 0;
        conn.core.nonblocking.store(nonblock, Ordering::Release);
        // Keep the underlying doorbell socket non-blocking while honoring caller's other flags.
        // SAFETY: updating non-`O_NONBLOCK` status flags on the underlying `ctrl` fd.
        return unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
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
        && let Some(conn) = lookup_conn(fd)
        && let Some(prev) = register_conn(new_fd, conn)
    {
        ShmFdConn::close_if_last(prev, new_fd);
    }
    new_fd
}

/// Interposes `ioctl(fd, FIONBIO, val)` on registered shared-memory descriptors.
///
/// # Safety
/// `val` must be null or point to a readable `c_int`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_ioctl_fionbio(fd: c_int, val: *mut c_int) -> c_int {
    if let Some(conn) = lookup_conn(fd) {
        if val.is_null() {
            set_errno(libc::EFAULT);
            return -1;
        }
        // SAFETY: caller passed a live `*mut c_int` for `FIONBIO`.
        let nonblock = unsafe { *val != 0 };
        conn.core.nonblocking.store(nonblock, Ordering::Release);
        return 0;
    }
    // SAFETY: non-SHM fd; forward to real `ioctl(FIONBIO)`.
    unsafe { real_unix::ioctl_ptr(fd, libc::FIONBIO, val.cast()) }
}

/// Interposes `getsockopt(2)`, reporting `SO_ERROR = 0` on registered SHM sockets.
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
    if level == libc::SOL_SOCKET
        && optname == libc::SO_ERROR
        && lookup_slot(fd).is_some_and(FdSlot::is_occupied)
    {
        if !optval.is_null() && !optlen.is_null() {
            let need = socklen_t::try_from(std::mem::size_of::<c_int>()).unwrap_or(4);
            // SAFETY: caller provided writable `optlen` and `optval` buffers.
            let avail = unsafe { *optlen };
            if avail >= need {
                // SAFETY: `optval` has space for one `c_int`; report zero pending connect error.
                unsafe {
                    std::ptr::write_unaligned(optval.cast::<c_int>(), 0);
                    *optlen = need;
                }
            }
        }
        return 0;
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
        && lookup_slot(fd).is_some_and(FdSlot::is_occupied)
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

/// Interposes `shutdown(2)`, publishing the SHM closed flag on write/duplex shutdown.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `shutdown(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_shutdown(fd: c_int, how: c_int) -> c_int {
    if let Some(conn) = lookup_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
        && (how == libc::SHUT_WR || how == libc::SHUT_RDWR)
    {
        conn.core.close_with_fd(fd);
        return 0;
    }
    // SAFETY: non-SHM fd or read-only shutdown; forward to real `shutdown(2)`.
    unsafe { real_unix::shutdown(fd, how) }
}

/// Interposes `close(2)`, detaching and closing registered SHM mappings before OS close.
///
/// # Safety
/// `fd` must be a file descriptor passed by a POSIX `close(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_close(fd: c_int) -> c_int {
    #[cfg(target_os = "linux")]
    linux_preload::clear_epfd(fd);
    if let Some(conn) = remove_conn(fd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        ShmFdConn::close_if_last(conn, fd);
    }
    // SAFETY: closing the real OS descriptor once.
    unsafe { real_unix::close(fd) }
}

/// Interposes `dup(2)`, sharing the registered `Arc<ShmFdConn>` across duplicated fds.
///
/// # Safety
/// `oldfd` must be a file descriptor passed by a POSIX `dup(2)` caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_interpose_dup(oldfd: c_int) -> c_int {
    // SAFETY: delegating to real `dup(2)`.
    let newfd = unsafe { real_unix::dup(oldfd) };
    if newfd >= 0
        && let Some(conn) = lookup_conn(oldfd)
        && let Some(prev) = register_conn(newfd, conn)
    {
        ShmFdConn::close_if_last(prev, newfd);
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
    if let Some(prev) = remove_conn(newfd)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        ShmFdConn::close_if_last(prev, newfd);
    }
    // SAFETY: executing real `dup2(2)`.
    let rc = unsafe { real_unix::dup2(oldfd, newfd) };
    if rc >= 0
        && let Some(conn) = lookup_conn(oldfd)
        && let Some(prev) = register_conn(newfd, conn)
    {
        ShmFdConn::close_if_last(prev, newfd);
    }
    rc
}

#[cfg(target_os = "linux")]
mod linux_preload {
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::epoll_state::{
        EpollError, EpollInterestSet, FiredEvent, RingReadiness, decode_doorbell_tag, doorbell_tag,
    };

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
            out
        }

        fn get_or_insert(&self) -> Arc<EpollFdState> {
            self.acquire();
            // SAFETY: `lock` guarantees exclusive access to `state`.
            let out = unsafe {
                let slot = &mut *self.state.get();
                match slot {
                    Some(existing) => Arc::clone(existing),
                    None => {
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
        has_shm: AtomicBool,
        shm: Mutex<EpollInterestSet>,
        non_shm_count: AtomicUsize,
    }

    impl EpollFdState {
        fn new() -> Self {
            Self {
                has_shm: AtomicBool::new(false),
                shm: Mutex::new(EpollInterestSet::new(MAX_TRACKED_FDS)),
                non_shm_count: AtomicUsize::new(0),
            }
        }

        fn lock_shm(&self) -> std::sync::MutexGuard<'_, EpollInterestSet> {
            match self.shm.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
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

    fn epoll_wait_impl(
        epfd: c_int,
        events_ptr: *mut libc::epoll_event,
        maxevents: c_int,
        timeout_ms: c_int,
        sigmask: *const sigset_t,
    ) -> c_int {
        let Some(state) = lookup_epfd_slot(epfd)
            .and_then(EpollSlot::get_cloned)
            .filter(|s| s.has_shm.load(Ordering::Acquire))
        else {
            return if sigmask.is_null() {
                // SAFETY: no SHM descriptors registered on `epfd`; direct passthrough.
                unsafe { real_unix::epoll_wait(epfd, events_ptr, maxevents, timeout_ms) }
            } else {
                // SAFETY: no SHM descriptors registered on `epfd`; direct passthrough.
                unsafe { real_unix::epoll_pwait(epfd, events_ptr, maxevents, timeout_ms, sigmask) }
            };
        };

        let Ok(max_ev) = usize::try_from(maxevents) else {
            set_errno(libc::EINVAL);
            return -1;
        };
        if max_ev == 0 || events_ptr.is_null() {
            set_errno(libc::EINVAL);
            return -1;
        }
        // SAFETY: caller guarantees `events_ptr` holds `max_ev` writable `epoll_event` structs.
        let out_events = unsafe { std::slice::from_raw_parts_mut(events_ptr, max_ev) };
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

        let mut fired: Vec<FiredEvent> = Vec::with_capacity(max_ev.min(INLINE_WATCHES));
        let mut armed_meta: Vec<(i32, u64, bool, bool)> = Vec::new();
        let mut raw_kernel: Vec<libc::epoll_event> = Vec::new();

        loop {
            fired.clear();
            let shm_empty = {
                let mut set = state.lock_shm();
                set.collect_ready(max_ev, snapshot_conn, &mut fired);
                set.is_empty()
            };
            if shm_empty {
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

            if !fired.is_empty() || immediate_zero {
                let mut written = 0usize;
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
                                if decode_doorbell_tag(nonce, ev.u64).is_none()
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
            let shm_only = state.non_shm_count.load(Ordering::Acquire) == 0 && sigmask.is_null();
            if shm_only {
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
                                        let mut io = c.lock_io();
                                        io.costs.answered(look_window, looked);
                                        c.core.sync_cost_cache(&mut io.costs);
                                    }
                                }
                                let mut written = 0usize;
                                emit_fired(out_events, &fired, &mut written);
                                return c_int::try_from(written).unwrap_or(c_int::MAX);
                            }
                        }
                        std::hint::spin_loop();
                        now = host_clock_ns();
                        looked = spending.by(now);
                    }
                    let lasted = now.saturating_sub(began_ns);
                    for (_, _, _, c) in &conns {
                        if c.core.should_look().is_some() {
                            let mut io = c.lock_io();
                            io.costs.looking.ran_out(lasted);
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
                    let mut written = 0usize;
                    emit_fired(out_events, &fired, &mut written);
                    return c_int::try_from(written).unwrap_or(c_int::MAX);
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

            let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(conns.len().saturating_mul(2));
            for (_, want_in, want_out, c) in &conns {
                if *want_in {
                    guards.push(ParkGuard::arm(
                        c.core.mapping.atomic_u32(c.core.rx.cons_parked),
                        &c.core.wake,
                    ));
                }
                if *want_out {
                    guards.push(ParkGuard::arm(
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
                let mut written = 0usize;
                emit_fired(out_events, &fired, &mut written);
                return c_int::try_from(written).unwrap_or(c_int::MAX);
            }

            raw_kernel.resize(max_ev, libc::epoll_event { events: 0, u64: 0 });
            let rem_ms = duration_to_poll_ms(remaining_timeout(deadline));
            let measure_sleep = shm_only
                && conns
                    .first()
                    .is_some_and(|(_, _, _, c)| c.lock_io().costs.sleep.due());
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
                return -1;
            }

            let mut written = 0usize;
            let klen = usize::try_from(krc).unwrap_or(0).min(raw_kernel.len());
            if let Some(slice) = raw_kernel.get(..klen) {
                for ev in slice {
                    if let Some(shm_fd) = decode_doorbell_tag(nonce, ev.u64) {
                        if let Some(c) = lookup_conn(shm_fd) {
                            if let Err(ShmError::PeerDisconnected) =
                                os_unix::drain_wakes_raw(shm_fd, &c.core.wake.rung)
                            {
                                c.core.ctrl_eof.store(true, Ordering::Release);
                            } else if (ev.events
                                & (crate::epoll_state::EPOLLHUP
                                    | crate::epoll_state::EPOLLERR
                                    | crate::epoll_state::EPOLLRDHUP))
                                != 0
                                && (ev.events & crate::epoll_state::EPOLLIN) == 0
                            {
                                c.core.ctrl_eof.store(true, Ordering::Release);
                            }
                            let mut io = c.lock_io();
                            if let Some(cost_ns) = measured_sleep {
                                io.costs.sleep.record(cost_ns);
                            }
                            io.costs.woke(wait_meta, c.core.peer_rang());
                            c.core.sync_cost_cache(&mut io.costs);
                        }
                    } else if let Some(slot) = out_events.get_mut(written) {
                        *slot = *ev;
                        written = written.saturating_add(1);
                    }
                }
            }
            if let Some(cost_ns) = measured_sleep
                && let Some((_, _, _, first_c)) = conns.first()
            {
                let mut io = first_c.lock_io();
                if io.costs.sleep.mean_ns().is_none() {
                    io.costs.sleep.record(cost_ns);
                    first_c.core.sync_cost_cache(&mut io.costs);
                }
            }

            let rem_slots = max_ev.saturating_sub(written);
            if rem_slots > 0 {
                fired.clear();
                {
                    let mut set = state.lock_shm();
                    set.collect_ready(rem_slots, snapshot_conn, &mut fired);
                }
                emit_fired(out_events, &fired, &mut written);
            }
            if written > 0 {
                return c_int::try_from(written).unwrap_or(c_int::MAX);
            }
            if krc == 0 || deadline.is_some_and(|end| Instant::now() >= end) {
                return 0;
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
        if let Some(conn) = lookup_conn(fd) {
            let Some(slot) = get_or_alloc_epfd_slot(epfd) else {
                set_errno(libc::EBADF);
                return -1;
            };
            let state = slot.get_or_insert();
            if op == crate::epoll_state::EPOLL_CTL_DEL {
                let mut set = state.lock_shm();
                let removed = set.remove_fd(fd);
                let empty = set.is_empty();
                drop(set);
                if empty {
                    state.has_shm.store(false, Ordering::Release);
                }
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
                u64: doorbell_tag(epoll_nonce(), fd),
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
            state.has_shm.store(true, Ordering::Release);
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
        if !lookup_slot(fd).is_some_and(FdSlot::is_occupied) {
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
        if req == libc::FIONBIO && lookup_slot(fd).is_some_and(FdSlot::is_occupied) {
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
        if let Some(prev) = remove_conn(newfd)
            && let Some(_guard) = ShimGuard::try_enter()
        {
            ShmFdConn::close_if_last(prev, newfd);
        }
        // SAFETY: executing real Linux `dup3(2)`.
        let rc = unsafe { real_unix::dup3(oldfd, newfd, flags) };
        if rc >= 0
            && let Some(conn) = lookup_conn(oldfd)
            && let Some(prev) = register_conn(newfd, conn)
        {
            ShmFdConn::close_if_last(prev, newfd);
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
            if lookup_slot(fd).is_some_and(FdSlot::is_occupied) {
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
            if lookup_slot(fd).is_some_and(FdSlot::is_occupied) {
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
            if lookup_slot(fd).is_some_and(FdSlot::is_occupied) {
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
