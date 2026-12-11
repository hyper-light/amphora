//! Drop-in Windows (`x86_64` & `aarch64`) PE32+ Import Address Table (IAT) Winsock2 interposer.
//!
//! Architecture:
//! - Pure-Rust, architecture-independent PE32+ IAT pointer patching across all loaded modules
//!   (`DllMain(DLL_PROCESS_ATTACH)`, `amphora_pq_shm_install_hooks()`, and `LoadLibrary*` hooks).
//! - Matches both name-imported and ordinal-imported `WS2_32.dll` / `WSOCK32.dll` functions
//!   (cross-checking live `WS2_32.dll` export ordinals with the verified static BSD Winsock table,
//!   plus live `GetProcAddress` pointer matching when `OriginalFirstThunk == 0`).
//! - Never patches `amphora_pq_shm.dll` itself or system DLLs (`ws2_32.dll`, `kernel32.dll`,
//!   `ntdll.dll`), so direct `windows_sys` calls inside this module always reach the real OS APIs
//!   without recursion.
//! - Upgrades both Windows `AF_UNIX` `.s.PGSQL.<port>` sockets and local TCP loopback
//!   (`127.0.0.1:<port>` / `::1:<port>`) streams to `HRTSHM01`, falling back transparently to real
//!   Winsock2 `connect` / `WSAConnect` whenever no matching Amphora `--pg-shm` listener exists.
//! - Services `select`, `WSAPoll`, and `WSAEventSelect` + `WSAWaitForMultipleEvents` +
//!   `WSAEnumNetworkEvents` (PostgreSQL `libpq`'s `pgwin32_waitforsinglesocket`) with adaptive
//!   look-while-paying spinning (`QueryThreadCycleTime` + `QueryInterruptTimePrecise`) and Dekker
//!   `ParkGuard` doorbell wakeups.
#![cfg(windows)]
#![allow(unsafe_code)]

use std::cell::Cell;
use std::ffi::{CStr, c_void};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{HANDLE, HMODULE, WAIT_OBJECT_0, WAIT_TIMEOUT};
use windows_sys::Win32::Networking::WinSock::{
    AF_INET, AF_INET6, AF_UNIX, FD_CLOSE, FD_READ, FD_SET, FD_WRITE, FIONBIO, INVALID_SOCKET,
    IPPROTO_TCP, LPWSAOVERLAPPED_COMPLETION_ROUTINE, MSG_PEEK, POLLERR, POLLHUP, POLLIN, POLLOUT,
    POLLRDNORM, POLLWRNORM, QOS, SD_BOTH, SD_SEND, SO_ERROR, SO_KEEPALIVE, SO_TYPE, SOCK_STREAM,
    SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6, SOCKADDR_STORAGE, SOCKADDR_UN, SOCKET, SOCKET_ERROR,
    SOL_SOCKET, TIMEVAL, WINSOCK_SHUTDOWN_HOW, WSA_WAIT_FAILED, WSA_WAIT_TIMEOUT, WSABUF,
    WSAConnect, WSAECONNRESET, WSAEFAULT, WSAEINVAL, WSAEOPNOTSUPP, WSAESHUTDOWN, WSAEVENT,
    WSAEWOULDBLOCK, WSAEnumNetworkEvents, WSAEventSelect, WSANETWORKEVENTS, WSAPOLLFD, WSAPoll,
    WSARecv, WSAResetEvent, WSASend, WSASetEvent, WSASetLastError, WSAWaitForMultipleEvents,
    closesocket, connect, getpeername, getsockname, getsockopt, ioctlsocket, recv, recvfrom,
    select, send, sendto, setsockopt, shutdown,
};
use windows_sys::Win32::System::Diagnostics::Debug::FlushInstructionCache;
use windows_sys::Win32::System::IO::OVERLAPPED;
use windows_sys::Win32::System::LibraryLoader::{
    DisableThreadLibraryCalls, GetModuleHandleW, GetProcAddress, LOAD_LIBRARY_FLAGS, LoadLibraryA,
    LoadLibraryExA, LoadLibraryExW, LoadLibraryW,
};
use windows_sys::Win32::System::Memory::{
    MEM_COMMIT, MEMORY_BASIC_INFORMATION, PAGE_PROTECTION_FLAGS, PAGE_READWRITE, VirtualProtect,
    VirtualQuery,
};
use windows_sys::Win32::System::ProcessStatus::K32EnumProcessModules;
use windows_sys::Win32::System::SystemServices::DLL_PROCESS_ATTACH;
use windows_sys::Win32::System::Threading::{GetCurrentProcess, INFINITE, WaitForSingleObject};
use windows_sys::core::{BOOL, PCSTR, PCWSTR, PSTR};

use crate::adaptive::{Costs, Spending, Wait};
use crate::clock::{host_clock_ns, thread_cpu_now};
use crate::discovery::{
    CandidateTrust, ConnectTarget, ShmEnvConfig, parse_ipv4_loopback, parse_ipv6_loopback,
    resolve_typed_candidates,
};
use crate::layout::{RingSide, ShmError};
use crate::os_win;
use crate::pe_iat::{
    HookTarget, ImportDllKind, parse_pe64_image_size, resolve_pe64_export_ordinal,
    scan_pe64_imports,
};
use crate::stream::{ParkDir, ParkGuard, ShmCore, ShmRxState, ShmTxState, verify_shm_header};
use crate::wait_mux::ExtPollerGuard;

/// Number of cache-line-aligned shards in the Windows `SOCKET` directory (`64` power-of-two).
const SOCKET_SHARDS: usize = 64;
const SOCKET_SHARD_MASK: usize = SOCKET_SHARDS - 1;

/// Stack inline watch limit for `select` / `WSAPoll` (larger sets spill cleanly to `Vec`).
const INLINE_WATCHES: usize = 64;

/// Maximum loaded modules enumerated in one process scan (bounded per `CLAUDE.md §2`).
const MAX_ENUM_MODULES: usize = 16_384;

/// Initial Win32 header window queried before reading `SizeOfImage` (PE/COFF 4 KiB header page).
const PE_HEADER_PROBE_BYTES: usize = 4096;

static SELF_MODULE: AtomicUsize = AtomicUsize::new(0);
static UPGRADE_COUNT: AtomicU64 = AtomicU64::new(0);
static ACTIVE_SHM_SOCKETS: AtomicUsize = AtomicUsize::new(0);
static ACTIVE_SHM_EVENTS: AtomicUsize = AtomicUsize::new(0);
static PRE_NONBLOCK_COUNT: AtomicUsize = AtomicUsize::new(0);

/// Sockets configured non-blocking via `ioctlsocket(FIONBIO, &1)` prior to `connect()` (matching
/// PostgreSQL `libpq` `pg_set_noblock` before `connect()`), bounded to prevent unbounded growth.
const MAX_PRE_NONBLOCK_SOCKETS: usize = 65_536;
static PRE_NONBLOCK_SOCKETS: Mutex<Vec<SOCKET>> = Mutex::new(Vec::new());

fn lock_pre_nonblock() -> std::sync::MutexGuard<'static, Vec<SOCKET>> {
    match PRE_NONBLOCK_SOCKETS.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn record_pre_connect_nonblock(sock: SOCKET, nonblocking: bool) {
    if !nonblocking && PRE_NONBLOCK_COUNT.load(Ordering::Acquire) == 0 {
        return;
    }
    let mut guard = lock_pre_nonblock();
    let pos = guard.iter().position(|&s| s == sock);
    match (nonblocking, pos) {
        (true, None) => {
            if guard.len() < MAX_PRE_NONBLOCK_SOCKETS {
                guard.push(sock);
                PRE_NONBLOCK_COUNT.fetch_add(1, Ordering::AcqRel);
            }
        }
        (false, Some(idx)) => {
            guard.swap_remove(idx);
            PRE_NONBLOCK_COUNT.fetch_sub(1, Ordering::AcqRel);
        }
        _ => {}
    }
}

fn take_pre_connect_nonblock(sock: SOCKET) -> bool {
    if PRE_NONBLOCK_COUNT.load(Ordering::Acquire) == 0 {
        return false;
    }
    let mut guard = lock_pre_nonblock();
    if let Some(idx) = guard.iter().position(|&s| s == sock) {
        guard.swap_remove(idx);
        PRE_NONBLOCK_COUNT.fetch_sub(1, Ordering::AcqRel);
        true
    } else {
        false
    }
}

/// Returns cumulative SHM auto-upgrades performed by the Windows interposer in this process.
#[must_use]
pub fn upgrade_count() -> u64 {
    UPGRADE_COUNT.load(Ordering::Relaxed)
}

#[derive(Clone, Copy)]
struct SavedWinSockAddr {
    bytes: [u8; std::mem::size_of::<SOCKADDR_STORAGE>()],
    len: i32,
}

impl SavedWinSockAddr {
    unsafe fn from_raw(addr: *const SOCKADDR, namelen: i32) -> Option<Self> {
        if addr.is_null() {
            return None;
        }
        let len_usize = usize::try_from(namelen).ok()?;
        if len_usize == 0 || len_usize > std::mem::size_of::<SOCKADDR_STORAGE>() {
            return None;
        }
        let mut bytes = [0u8; std::mem::size_of::<SOCKADDR_STORAGE>()];
        // SAFETY: caller guarantees `addr` is readable for `len_usize` bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(addr.cast::<u8>(), bytes.as_mut_ptr(), len_usize);
        }
        Some(Self {
            bytes,
            len: namelen,
        })
    }

    unsafe fn copy_to(&self, dst: *mut SOCKADDR, dst_len: *mut i32) -> i32 {
        if dst.is_null() || dst_len.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: caller provided writable `dst_len` holding available capacity.
        let avail = usize::try_from(unsafe { *dst_len }).unwrap_or(0);
        let full = usize::try_from(self.len).unwrap_or(0);
        if avail < full {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: `dst` has at least `full` writable bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(self.bytes.as_ptr(), dst.cast::<u8>(), full);
            *dst_len = self.len;
        }
        0
    }
}

#[repr(align(128))]
struct ShmWinConn {
    orig_peer: Option<SavedWinSockAddr>,
    bound_event: AtomicUsize,
    core: ShmCore,
    tx: Mutex<ShmTxState>,
    rx: Mutex<ShmRxState>,
    costs: Mutex<Costs>,
}

impl ShmWinConn {
    fn new(core: ShmCore, orig_peer: Option<SavedWinSockAddr>) -> Self {
        Self {
            orig_peer,
            bound_event: AtomicUsize::new(0),
            core,
            tx: Mutex::new(ShmTxState::new()),
            rx: Mutex::new(ShmRxState::new()),
            costs: Mutex::new(Costs::new()),
        }
    }

    fn lock_tx(&self) -> std::sync::MutexGuard<'_, ShmTxState> {
        match self.tx.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn lock_rx(&self) -> std::sync::MutexGuard<'_, ShmRxState> {
        match self.rx.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn lock_costs(&self) -> std::sync::MutexGuard<'_, Costs> {
        match self.costs.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }
}

#[repr(align(128))]
struct SocketShard {
    count: AtomicUsize,
    entries: Mutex<Vec<(SOCKET, Arc<ShmWinConn>)>>,
}

impl SocketShard {
    const fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            entries: Mutex::new(Vec::new()),
        }
    }

    fn lock_entries(&self) -> std::sync::MutexGuard<'_, Vec<(SOCKET, Arc<ShmWinConn>)>> {
        match self.entries.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }
}

static SOCKET_TABLE: [SocketShard; SOCKET_SHARDS] = [const { SocketShard::new() }; SOCKET_SHARDS];

#[inline]
fn shard_for(sock: SOCKET) -> Option<&'static SocketShard> {
    let idx = (sock >> 2) & SOCKET_SHARD_MASK;
    SOCKET_TABLE.get(idx)
}

#[inline]
fn lookup_sock(sock: SOCKET) -> Option<Arc<ShmWinConn>> {
    if sock == INVALID_SOCKET || ACTIVE_SHM_SOCKETS.load(Ordering::Acquire) == 0 {
        return None;
    }
    let shard = shard_for(sock)?;
    if shard.count.load(Ordering::Acquire) == 0 {
        return None;
    }
    let guard = shard.lock_entries();
    guard
        .iter()
        .find(|(s, _)| *s == sock)
        .map(|(_, c)| Arc::clone(c))
}

fn register_sock(sock: SOCKET, conn: Arc<ShmWinConn>) -> Option<Arc<ShmWinConn>> {
    let shard = shard_for(sock)?;
    let mut guard = shard.lock_entries();
    if let Some((_, existing)) = guard.iter_mut().find(|(s, _)| *s == sock) {
        return Some(std::mem::replace(existing, conn));
    }
    guard.push((sock, conn));
    shard.count.fetch_add(1, Ordering::AcqRel);
    ACTIVE_SHM_SOCKETS.fetch_add(1, Ordering::AcqRel);
    None
}

fn remove_sock(sock: SOCKET) -> Option<Arc<ShmWinConn>> {
    if ACTIVE_SHM_SOCKETS.load(Ordering::Acquire) == 0 {
        return None;
    }
    let shard = shard_for(sock)?;
    if shard.count.load(Ordering::Acquire) == 0 {
        return None;
    }
    let mut guard = shard.lock_entries();
    let pos = guard.iter().position(|(s, _)| *s == sock)?;
    let (_, removed) = guard.swap_remove(pos);
    shard.count.fetch_sub(1, Ordering::AcqRel);
    ACTIVE_SHM_SOCKETS.fetch_sub(1, Ordering::AcqRel);
    Some(removed)
}

struct ShmEventBinding {
    sock: SOCKET,
    conn: Arc<ShmWinConn>,
    network_events: AtomicI32,
}

static EVENT_MAP: Mutex<Vec<(usize, Arc<ShmEventBinding>)>> = Mutex::new(Vec::new());

fn lock_events() -> std::sync::MutexGuard<'static, Vec<(usize, Arc<ShmEventBinding>)>> {
    match EVENT_MAP.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

#[inline]
fn wsa_event_to_key(ev: WSAEVENT) -> usize {
    usize::from_ne_bytes(ev.to_ne_bytes())
}

#[inline]
fn handle_to_wsa_event(h: HANDLE) -> WSAEVENT {
    isize::from_ne_bytes((h as usize).to_ne_bytes())
}

fn bind_event(event: WSAEVENT, sock: SOCKET, conn: Arc<ShmWinConn>, mask: i32) {
    let key = wsa_event_to_key(event);
    if key == 0 {
        return;
    }
    let binding = Arc::new(ShmEventBinding {
        sock,
        conn,
        network_events: AtomicI32::new(mask),
    });
    let mut guard = lock_events();
    if let Some((_, existing)) = guard.iter_mut().find(|(k, _)| *k == key) {
        *existing = binding;
        return;
    }
    guard.push((key, binding));
    ACTIVE_SHM_EVENTS.fetch_add(1, Ordering::AcqRel);
}

fn unbind_event_key(key: usize, expected_sock: SOCKET) {
    if key == 0 || ACTIVE_SHM_EVENTS.load(Ordering::Acquire) == 0 {
        return;
    }
    let mut guard = lock_events();
    if let Some(pos) = guard
        .iter()
        .position(|(k, b)| *k == key && b.sock == expected_sock)
    {
        guard.swap_remove(pos);
        ACTIVE_SHM_EVENTS.fetch_sub(1, Ordering::AcqRel);
    }
}

fn lookup_event(event: HANDLE) -> Option<Arc<ShmEventBinding>> {
    let key = event as usize;
    if key == 0 || ACTIVE_SHM_EVENTS.load(Ordering::Acquire) == 0 {
        return None;
    }
    let guard = lock_events();
    guard
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, b)| Arc::clone(b))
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
fn set_wsa_err(code: i32) {
    // SAFETY: pure thread-local Winsock error store.
    unsafe { WSASetLastError(code) };
}

fn map_shm_wsa_err(err: &ShmError) -> i32 {
    match err {
        ShmError::WouldBlock => WSAEWOULDBLOCK,
        ShmError::PeerDisconnected => WSAESHUTDOWN,
        ShmError::CorruptIndex | ShmError::CorruptFrame | ShmError::InvalidHeader => WSAECONNRESET,
        ShmError::Os {
            code: Some(code), ..
        } => *code,
        _ => WSAECONNRESET,
    }
}

fn debug_log_enabled() -> bool {
    std::env::var_os("AMPHORA_PG_SHM_LOG").is_some_and(|v| v != "0" && !v.is_empty())
}

fn debug_log(msg: &str) {
    if !debug_log_enabled() {
        return;
    }
    let mut err = std::io::stderr().lock();
    let _ = err.write_all(msg.as_bytes());
}

fn pg_connect_timeout_from_env() -> Option<Duration> {
    let raw = std::env::var("PGCONNECT_TIMEOUT").ok()?;
    let secs = raw.trim().parse::<u64>().ok()?;
    (secs > 0).then(|| Duration::from_secs(secs))
}

fn parse_win_connect_target(addr: *const SOCKADDR, namelen: i32) -> Option<ConnectTarget> {
    if addr.is_null() {
        return None;
    }
    let total_len = usize::try_from(namelen).ok()?;
    if total_len < std::mem::size_of::<u16>() {
        return None;
    }
    // SAFETY: `total_len >= 2` and `addr` is readable for `total_len` bytes.
    let family = unsafe { (*addr).sa_family };
    if family == AF_UNIX {
        let path_off = std::mem::offset_of!(SOCKADDR_UN, sun_path);
        if total_len <= path_off {
            return None;
        }
        let max_bytes = total_len
            .saturating_sub(path_off)
            .min(std::mem::size_of::<SOCKADDR_UN>().saturating_sub(path_off));
        // SAFETY: `[path_off .. path_off + max_bytes)` lies inside `addr[..total_len]`.
        let raw = unsafe { std::slice::from_raw_parts(addr.cast::<u8>().add(path_off), max_bytes) };
        let nul = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
        let path_str = std::str::from_utf8(raw.get(..nul)?).ok()?;
        if path_str.is_empty() {
            return None;
        }
        return Some(ConnectTarget::UnixSocket(PathBuf::from(path_str)));
    }
    if family == AF_INET {
        let port_off = std::mem::offset_of!(SOCKADDR_IN, sin_port);
        let addr_off = std::mem::offset_of!(SOCKADDR_IN, sin_addr);
        let need = addr_off.checked_add(4)?.max(port_off.checked_add(2)?);
        if total_len < need {
            return None;
        }
        // SAFETY: `total_len >= need`.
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
    if family == AF_INET6 {
        let port_off = std::mem::offset_of!(SOCKADDR_IN6, sin6_port);
        let addr_off = std::mem::offset_of!(SOCKADDR_IN6, sin6_addr);
        let need = addr_off.checked_add(16)?.max(port_off.checked_add(2)?);
        if total_len < need {
            return None;
        }
        // SAFETY: `total_len >= need`.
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

fn is_stream_socket(sock: SOCKET) -> bool {
    let mut sock_type: i32 = 0;
    let mut len = i32::try_from(std::mem::size_of::<i32>()).unwrap_or(4);
    // SAFETY: calls unpatched `ws2_32!getsockopt` for `SO_TYPE`.
    let rc = unsafe {
        getsockopt(
            sock,
            SOL_SOCKET,
            SO_TYPE,
            (&raw mut sock_type).cast::<u8>(),
            &raw mut len,
        )
    };
    rc == 0 && sock_type == SOCK_STREAM
}

fn try_upgrade_socket(
    orig_sock: SOCKET,
    shm_path: &Path,
    orig_peer: Option<SavedWinSockAddr>,
) -> Result<(), ShmError> {
    let timeout = pg_connect_timeout_from_env();
    let ctrl = os_win::connect_ctrl_blocking(shm_path, timeout)?;
    let (mapping, ctrl, ring_bytes) = os_win::client_handshake(ctrl, timeout)?;
    verify_shm_header(&mapping, ring_bytes)?;

    let nonblocking = take_pre_connect_nonblock(orig_sock);
    let core = ShmCore::new(
        mapping,
        os_win::WakeChannel::from_owned(ctrl),
        RingSide::Peer,
        ring_bytes,
        nonblocking,
    );
    let conn = Arc::new(ShmWinConn::new(core, orig_peer));
    if let Some(prev) = register_sock(orig_sock, conn) {
        prev.core.close();
    }
    UPGRADE_COUNT.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn try_connect_upgrade(sock: SOCKET, name: *const SOCKADDR, namelen: i32) -> bool {
    let Some(target) = parse_win_connect_target(name, namelen) else {
        return false;
    };
    let is_loopback = matches!(target, ConnectTarget::LoopbackTcp { .. });
    if is_loopback && !is_stream_socket(sock) {
        return false;
    }
    let candidates = resolve_typed_candidates(&target, &ShmEnvConfig::from_env());
    if candidates.is_empty() {
        return false;
    }
    // SAFETY: caller upholds `connect` `name`/`namelen` readability.
    let saved_peer = unsafe { SavedWinSockAddr::from_raw(name, namelen) };
    for cand in candidates {
        // Without a Win32 TCP-owner PID verification pass, refuse unverified ambient temp-dir
        // sockets on loopback TCP (fail closed to real TCP; require explicit `--shm` / `--shm-dir`).
        if is_loopback && cand.trust == CandidateTrust::AmbientDefaultDir {
            continue;
        }
        match try_upgrade_socket(sock, &cand.path, saved_peer) {
            Ok(()) => {
                if debug_log_enabled() {
                    debug_log(&format!(
                        "[amphora-pq-shm] upgraded sock={sock} ({target:?}) -> {}\n",
                        cand.path.display()
                    ));
                }
                return true;
            }
            Err(err) => {
                if debug_log_enabled() {
                    debug_log(&format!(
                        "[amphora-pq-shm] fallback sock={sock} ({target:?} -> {}): {err}\n",
                        cand.path.display()
                    ));
                }
            }
        }
    }
    false
}

fn shm_recv_slice(conn: &ShmWinConn, dst: &mut [u8], peek: bool) -> Result<usize, ShmError> {
    if dst.is_empty() {
        return Ok(0);
    }
    let nonblock = conn.core.nonblocking.load(Ordering::Acquire);
    let mut rx = conn.lock_rx();
    let mut costs = &conn.costs;
    if nonblock {
        match rx.try_recv_stream(&conn.core, dst, peek, &mut costs) {
            Ok(Some(n)) => Ok(n),
            Ok(None) => Err(ShmError::WouldBlock),
            Err(e) => Err(e),
        }
    } else {
        rx.recv_blocking(&conn.core, dst, peek, None, &mut costs)
    }
}

fn shm_send_slice(conn: &ShmWinConn, src: &[u8]) -> Result<usize, ShmError> {
    if src.is_empty() {
        return Ok(0);
    }
    let nonblock = conn.core.nonblocking.load(Ordering::Acquire);
    let mut tx = conn.lock_tx();
    let mut costs = &conn.costs;
    if nonblock {
        tx.try_send_stream(&conn.core, src, &mut costs)
    } else {
        tx.send_blocking(&conn.core, src, None, &mut costs)
    }
}

// ========================================================================= Wait / Poll / Event

#[derive(Clone)]
struct WinWatch {
    idx: usize,
    want_in: bool,
    want_out: bool,
    conn: Arc<ShmWinConn>,
}

struct WinWatchList {
    inline: [Option<WinWatch>; INLINE_WATCHES],
    inline_len: usize,
    spill: Vec<WinWatch>,
}

impl WinWatchList {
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
    fn first(&self) -> Option<&WinWatch> {
        if self.spill.is_empty() {
            self.inline.first().and_then(Option::as_ref)
        } else {
            self.spill.first()
        }
    }

    fn push(&mut self, item: WinWatch) {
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

    #[inline]
    fn iter(&self) -> impl Iterator<Item = &WinWatch> {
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

    fn find_by_idx(&self, idx: usize) -> Option<&WinWatch> {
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
fn win_watch_revents(w: &WinWatch) -> i16 {
    let mut rev: i16 = 0;
    if w.want_in && w.conn.core.has_readable() {
        rev |= POLLRDNORM;
        if w.conn.core.peer_closed() && !w.conn.core.has_unread_bytes() {
            rev |= POLLHUP;
        }
    }
    if w.want_out && w.conn.core.has_writable() {
        rev |= POLLWRNORM;
        if w.conn.core.peer_closed() {
            rev |= POLLERR;
        }
    }
    rev
}

#[inline]
fn duration_to_wsapoll_ms(rem: Option<Duration>) -> i32 {
    match rem {
        None => -1,
        Some(dur) => {
            let ms = dur.as_millis();
            if ms == 0 && !dur.is_zero() {
                1
            } else {
                i32::try_from(ms).unwrap_or(i32::MAX)
            }
        }
    }
}

#[inline]
fn remaining_timeout(deadline: Option<Instant>) -> Option<Duration> {
    deadline.map(|end| end.saturating_duration_since(Instant::now()))
}

fn poll_all_shm_win(
    watches: &WinWatchList,
    timeout: Option<Duration>,
    out_revents: &mut [i16],
) -> i32 {
    let immediate_zero = timeout.is_some_and(|d| d.is_zero());
    let deadline = timeout.and_then(|d| {
        if d.is_zero() {
            None
        } else {
            Instant::now().checked_add(d)
        }
    });

    let mut ready = 0i32;
    for w in watches.iter() {
        let rev = win_watch_revents(w);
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
        let mut look_window: u64 = 0;
        for w in watches.iter() {
            if let Some(win) = w.conn.core.should_look() {
                look_window = look_window.max(win);
            }
        }
        let began_ns = host_clock_ns();
        let remaining = remaining_timeout(deadline);
        if remaining.is_some_and(|d| d.is_zero()) {
            return 0;
        }

        if look_window > 0
            && let Some(spending) = Spending::since(began_ns)
        {
            let (mut now, mut looked) = (began_ns, 0u64);
            while looked < look_window {
                let mut found = 0i32;
                for w in watches.iter() {
                    let rev = win_watch_revents(w);
                    if rev != 0 {
                        if let Some(slot) = out_revents.get_mut(w.idx) {
                            *slot = rev;
                        }
                        found = found.saturating_add(1);
                    }
                }
                if found > 0 {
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
                if deadline.is_some_and(|end| Instant::now() >= end) {
                    return 0;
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

        let mut eof_ready = 0i32;
        for w in watches.iter() {
            if let Err(ShmError::PeerDisconnected) = w.conn.core.wake.drain_if_rung() {
                w.conn.core.ctrl_eof.store(true, Ordering::Release);
                let rev = win_watch_revents(w);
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

        let wait_sleep = watches.first().and_then(|w| {
            let win = w.conn.core.cached_sleep_window.load(Ordering::Relaxed);
            if win > 0 { Some(win) } else { None }
        });
        let wait_meta = Wait {
            began_ns,
            sleep: wait_sleep,
        };

        // Single-SHM fast path: share the Leader-Follower `WaitMux` coordinator directly with
        // concurrent `send_blocking` / `recv_blocking` threads (zero extra handles, zero stolen bells).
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

            let rev_now = win_watch_revents(w);
            if rev_now != 0 {
                drop(guards);
                if let Some(slot) = out_revents.get_mut(w.idx) {
                    *slot = rev_now;
                }
                return 1;
            }

            let measure_sleep = w.conn.core.cached_sleep_due.load(Ordering::Relaxed);
            let cpu_before = if measure_sleep {
                thread_cpu_now()
            } else {
                None
            };
            let wait_res = w
                .conn
                .core
                .wake
                .wait_blocking_since(remaining_timeout(deadline), start_epoch);
            let measured_sleep = match (
                cpu_before,
                if measure_sleep {
                    thread_cpu_now()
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
                    set_wsa_err(map_shm_wsa_err(&err));
                    return SOCKET_ERROR;
                }
            };

            if let Some(cost) = measured_sleep {
                let mut costs = w.conn.lock_costs();
                if woken || costs.sleep.mean_ns().is_none() {
                    costs.sleep.record(cost);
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

            let rev_after = win_watch_revents(w);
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

        let mut ext_guards: Vec<ExtPollerGuard<'_, os_win::WinExtWaker>> =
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

        let mut recheck_ready = 0i32;
        for w in watches.iter() {
            let rev = win_watch_revents(w);
            if rev != 0 {
                if let Some(slot) = out_revents.get_mut(w.idx) {
                    *slot = rev;
                }
                recheck_ready = recheck_ready.saturating_add(1);
            }
        }
        if recheck_ready > 0 {
            drop(guards);
            drop(ext_guards);
            return recheck_ready;
        }

        let mut stack_pfds = [WSAPOLLFD {
            fd: INVALID_SOCKET,
            events: 0,
            revents: 0,
        }; INLINE_WATCHES];
        let mut heap_pfds: Vec<WSAPOLLFD> = Vec::new();
        let pfds: &mut [WSAPOLLFD] = if watches.len() <= INLINE_WATCHES {
            match stack_pfds.get_mut(..watches.len()) {
                Some(s) => s,
                None => return SOCKET_ERROR,
            }
        } else {
            heap_pfds.resize(
                watches.len(),
                WSAPOLLFD {
                    fd: INVALID_SOCKET,
                    events: 0,
                    revents: 0,
                },
            );
            &mut heap_pfds
        };
        for (slot, w) in pfds.iter_mut().zip(watches.iter()) {
            slot.fd = w.conn.core.wake.raw_socket();
            slot.events = POLLRDNORM | POLLHUP | POLLERR;
            slot.revents = 0;
        }

        let rem_ms = duration_to_wsapoll_ms(remaining_timeout(deadline));
        let nfds_u32 = u32::try_from(pfds.len()).unwrap_or(0);
        let measure_sleep = watches
            .first()
            .is_some_and(|w| w.conn.core.cached_sleep_due.load(Ordering::Relaxed));
        let cpu_before = if measure_sleep {
            thread_cpu_now()
        } else {
            None
        };
        // SAFETY: calls unpatched `ws2_32!WSAPoll` on live doorbell sockets.
        let rc = unsafe { WSAPoll(pfds.as_mut_ptr(), nfds_u32, rem_ms) };
        let measured_sleep = match (
            cpu_before,
            if measure_sleep {
                thread_cpu_now()
            } else {
                None
            },
        ) {
            (Some(b), Some(a)) => Some(a.saturating_sub(b)),
            _ => None,
        };
        drop(guards);

        if rc == SOCKET_ERROR {
            drop(ext_guards);
            return SOCKET_ERROR;
        }

        let mut deferred_to_leader = false;
        for (watch_pos, (pfd, w)) in pfds.iter().zip(watches.iter()).enumerate() {
            let rev = pfd.revents;
            if rev != 0 {
                let wid = ext_guards.get(watch_pos).and_then(ExtPollerGuard::waker_id);
                let hup_only = (rev & (POLLHUP | POLLERR)) != 0 && (rev & POLLRDNORM) == 0;
                match w.conn.core.wake.drain_wakes_ext(wid, hup_only) {
                    Ok(true) => {}
                    Ok(false) => deferred_to_leader = true,
                    Err(ShmError::PeerDisconnected) => {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                    Err(_) => {}
                }
            }
            if let Some(cost) = measured_sleep {
                let mut costs = w.conn.lock_costs();
                if rev != 0 || costs.sleep.mean_ns().is_none() {
                    costs.sleep.record(cost);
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
        drop(ext_guards);

        let mut woken_ready = 0i32;
        for w in watches.iter() {
            let rev = win_watch_revents(w);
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
    }
}

fn poll_mixed_win(fds: &mut [WSAPOLLFD], watches: &WinWatchList, timeout: Option<Duration>) -> i32 {
    let immediate_zero = timeout.is_some_and(|d| d.is_zero());
    let deadline = timeout.and_then(|d| {
        if d.is_zero() {
            None
        } else {
            Instant::now().checked_add(d)
        }
    });
    let orig: Vec<(SOCKET, i16)> = fds.iter().map(|p| (p.fd, p.events)).collect();

    loop {
        for p in fds.iter_mut() {
            p.revents = 0;
        }
        let mut shm_ready = 0i32;
        for w in watches.iter() {
            let rev = win_watch_revents(w);
            if rev != 0 {
                if let Some(p) = fds.get_mut(w.idx) {
                    p.revents = rev;
                }
                shm_ready = shm_ready.saturating_add(1);
            }
        }
        if shm_ready > 0 || immediate_zero {
            let mut os_entries: Vec<(usize, WSAPOLLFD)> = fds
                .iter()
                .enumerate()
                .filter(|(idx, p)| p.fd != INVALID_SOCKET && watches.find_by_idx(*idx).is_none())
                .map(|(idx, p)| {
                    (
                        idx,
                        WSAPOLLFD {
                            fd: p.fd,
                            events: p.events,
                            revents: 0,
                        },
                    )
                })
                .collect();
            let mut os_ready = 0i32;
            if !os_entries.is_empty() {
                let mut raw: Vec<WSAPOLLFD> = os_entries.iter().map(|(_, p)| *p).collect();
                let nfds_u32 = u32::try_from(raw.len()).unwrap_or(0);
                // SAFETY: non-blocking probe on non-SHM Winsock sockets.
                let rc = unsafe { WSAPoll(raw.as_mut_ptr(), nfds_u32, 0) };
                if rc == SOCKET_ERROR && shm_ready == 0 {
                    return SOCKET_ERROR;
                }
                if rc > 0 {
                    for ((orig_idx, _), p) in os_entries.iter_mut().zip(raw.iter()) {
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

        let mut eof_ready = 0i32;
        for w in watches.iter() {
            if let Err(ShmError::PeerDisconnected) = w.conn.core.wake.drain_if_rung() {
                w.conn.core.ctrl_eof.store(true, Ordering::Release);
                let rev = win_watch_revents(w);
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

        let mut ext_guards: Vec<ExtPollerGuard<'_, os_win::WinExtWaker>> =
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

        let mut recheck = 0i32;
        for w in watches.iter() {
            let rev = win_watch_revents(w);
            if rev != 0 {
                if let Some(p) = fds.get_mut(w.idx) {
                    p.revents = rev;
                }
                recheck = recheck.saturating_add(1);
            }
        }
        if recheck > 0 {
            drop(guards);
            drop(ext_guards);
            return recheck;
        }

        for w in watches.iter() {
            if let Some(p) = fds.get_mut(w.idx) {
                p.fd = w.conn.core.wake.raw_socket();
                p.events = POLLRDNORM | POLLHUP | POLLERR;
            }
        }
        let rem_ms = duration_to_wsapoll_ms(remaining_timeout(deadline));
        let nfds_u32 = u32::try_from(fds.len()).unwrap_or(0);
        // SAFETY: calls unpatched `ws2_32!WSAPoll` with SHM entries swapped to doorbell sockets.
        let rc = unsafe { WSAPoll(fds.as_mut_ptr(), nfds_u32, rem_ms) };
        for (p, &(orig_fd, orig_ev)) in fds.iter_mut().zip(orig.iter()) {
            p.fd = orig_fd;
            p.events = orig_ev;
        }
        drop(guards);

        if rc == SOCKET_ERROR {
            drop(ext_guards);
            return SOCKET_ERROR;
        }

        let mut deferred_to_leader = false;
        for (watch_pos, w) in watches.iter().enumerate() {
            if let Some(p) = fds.get(w.idx)
                && p.revents != 0
            {
                let wid = ext_guards.get(watch_pos).and_then(ExtPollerGuard::waker_id);
                let hup_only =
                    (p.revents & (POLLHUP | POLLERR)) != 0 && (p.revents & POLLRDNORM) == 0;
                match w.conn.core.wake.drain_wakes_ext(wid, hup_only) {
                    Ok(true) => {}
                    Ok(false) => deferred_to_leader = true,
                    Err(ShmError::PeerDisconnected) => {
                        w.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                    Err(_) => {}
                }
            }
        }
        drop(ext_guards);

        let mut total_ready = 0i32;
        for (idx, p) in fds.iter_mut().enumerate() {
            if let Some(w) = watches.find_by_idx(idx) {
                p.revents = win_watch_revents(w);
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

/// Reads live sockets from a Windows `FD_SET` (supporting custom `FD_SETSIZE > 64`).
unsafe fn read_win_fd_set(set: *const FD_SET, out: &mut Vec<SOCKET>) {
    out.clear();
    if set.is_null() {
        return;
    }
    // SAFETY: caller passed a valid `FD_SET` with `fd_count` live `SOCKET` entries.
    let count = usize::try_from(unsafe { (*set).fd_count }).unwrap_or(0);
    if count == 0 {
        return;
    }
    let arr_off = std::mem::offset_of!(FD_SET, fd_array);
    // SAFETY: `set` holds `count` `SOCKET` entries starting at `offset_of!(FD_SET, fd_array)`.
    let arr_ptr = unsafe { set.cast::<u8>().add(arr_off).cast::<SOCKET>() };
    // SAFETY: reading `count` initialized `SOCKET` values from caller's `FD_SET`.
    let slice = unsafe { std::slice::from_raw_parts(arr_ptr, count) };
    out.extend_from_slice(slice);
}

unsafe fn write_win_fd_set(set: *mut FD_SET, ready: &[SOCKET]) {
    if set.is_null() {
        return;
    }
    let count = u32::try_from(ready.len()).unwrap_or(0);
    let arr_off = std::mem::offset_of!(FD_SET, fd_array);
    // SAFETY: caller's `FD_SET` held at least as many sockets as `ready` (subset of inputs).
    unsafe {
        (*set).fd_count = count;
        let dst = set.cast::<u8>().add(arr_off).cast::<SOCKET>();
        std::ptr::copy_nonoverlapping(ready.as_ptr(), dst, ready.len());
    }
}

fn event_binding_ready_mask(binding: &ShmEventBinding) -> i32 {
    let want = binding.network_events.load(Ordering::Acquire);
    let mut ready: i32 = 0;
    let fd_read = i32::try_from(FD_READ).unwrap_or(1);
    let fd_write = i32::try_from(FD_WRITE).unwrap_or(2);
    let fd_close = i32::try_from(FD_CLOSE).unwrap_or(32);
    if (want & fd_read) != 0 && binding.conn.core.has_readable() {
        ready |= fd_read;
    }
    if (want & fd_write) != 0 && binding.conn.core.has_writable() {
        ready |= fd_write;
    }
    if (want & fd_close) != 0
        && binding.conn.core.peer_closed()
        && !binding.conn.core.has_unread_bytes()
    {
        ready |= fd_close;
    }
    ready
}

// ========================================================================= Hooked Winsock2 APIs

unsafe extern "system" fn hook_connect(s: SOCKET, name: *const SOCKADDR, namelen: i32) -> i32 {
    if let Some(_guard) = ShimGuard::try_enter()
        && try_connect_upgrade(s, name, namelen)
    {
        return 0;
    }
    // SAFETY: transparent fallback to real `ws2_32!connect`.
    unsafe { connect(s, name, namelen) }
}

unsafe extern "system" fn hook_wsa_connect(
    s: SOCKET,
    name: *const SOCKADDR,
    namelen: i32,
    lpcallerdata: *const WSABUF,
    lpcalleedata: *mut WSABUF,
    lpsqos: *const QOS,
    lpgqos: *const QOS,
) -> i32 {
    if let Some(_guard) = ShimGuard::try_enter()
        && lpcallerdata.is_null()
        && lpcalleedata.is_null()
        && try_connect_upgrade(s, name, namelen)
    {
        return 0;
    }
    // SAFETY: transparent fallback to real `ws2_32!WSAConnect`.
    unsafe { WSAConnect(s, name, namelen, lpcallerdata, lpcalleedata, lpsqos, lpgqos) }
}

unsafe extern "system" fn hook_closesocket(s: SOCKET) -> i32 {
    let _ = take_pre_connect_nonblock(s);
    if let Some(conn) = remove_sock(s) {
        let ev_key = conn.bound_event.swap(0, Ordering::AcqRel);
        unbind_event_key(ev_key, s);
        conn.core.close();
    }
    // SAFETY: closes the placeholder OS socket handle via real `ws2_32!closesocket`.
    unsafe { closesocket(s) }
}

unsafe extern "system" fn hook_recv(s: SOCKET, buf: PSTR, len: i32, flags: i32) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let Ok(len_usize) = usize::try_from(len) else {
            set_wsa_err(WSAEINVAL);
            return SOCKET_ERROR;
        };
        if len_usize == 0 {
            return 0;
        }
        if buf.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: caller passed writable `buf` of `len_usize` bytes.
        let dst = unsafe { std::slice::from_raw_parts_mut(buf, len_usize) };
        let peek = (flags & MSG_PEEK) != 0;
        return match shm_recv_slice(&conn, dst, peek) {
            Ok(n) => i32::try_from(n).unwrap_or(i32::MAX),
            Err(err) => {
                set_wsa_err(map_shm_wsa_err(&err));
                SOCKET_ERROR
            }
        };
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!recv`.
    unsafe { recv(s, buf, len, flags) }
}

unsafe extern "system" fn hook_recvfrom(
    s: SOCKET,
    buf: PSTR,
    len: i32,
    flags: i32,
    from: *mut SOCKADDR,
    fromlen: *mut i32,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let Ok(len_usize) = usize::try_from(len) else {
            set_wsa_err(WSAEINVAL);
            return SOCKET_ERROR;
        };
        if len_usize == 0 {
            return 0;
        }
        if buf.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: caller passed writable `buf` of `len_usize` bytes.
        let dst = unsafe { std::slice::from_raw_parts_mut(buf, len_usize) };
        let peek = (flags & MSG_PEEK) != 0;
        return match shm_recv_slice(&conn, dst, peek) {
            Ok(n) => {
                if !from.is_null() && !fromlen.is_null() {
                    // SAFETY: stream sockets leave source address empty.
                    unsafe { *fromlen = 0 };
                }
                i32::try_from(n).unwrap_or(i32::MAX)
            }
            Err(err) => {
                set_wsa_err(map_shm_wsa_err(&err));
                SOCKET_ERROR
            }
        };
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!recvfrom`.
    unsafe { recvfrom(s, buf, len, flags, from, fromlen) }
}

unsafe extern "system" fn hook_wsa_recv(
    s: SOCKET,
    lpbuffers: *const WSABUF,
    dwbuffercount: u32,
    lpnumberofbytesrecvd: *mut u32,
    lpflags: *mut u32,
    lpoverlapped: *mut OVERLAPPED,
    lpcompletionroutine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        if !lpoverlapped.is_null() || lpcompletionroutine.is_some() {
            set_wsa_err(WSAEOPNOTSUPP);
            return SOCKET_ERROR;
        }
        if dwbuffercount > 0 && lpbuffers.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        let peek = if lpflags.is_null() {
            false
        } else {
            // SAFETY: caller passed readable `lpflags`.
            let fl = unsafe { *lpflags };
            (fl & u32::try_from(MSG_PEEK).unwrap_or(2)) != 0
        };
        let count = usize::try_from(dwbuffercount).unwrap_or(0);
        let bufs = if count == 0 {
            &[]
        } else {
            // SAFETY: caller passed `count` live `WSABUF` entries.
            unsafe { std::slice::from_raw_parts(lpbuffers, count) }
        };
        let nonblock = conn.core.nonblocking.load(Ordering::Acquire);
        let mut total = 0usize;
        let mut rx = conn.lock_rx();
        let mut costs = &conn.costs;
        for wb in bufs {
            let blen = usize::try_from(wb.len).unwrap_or(0);
            if blen == 0 {
                continue;
            }
            if wb.buf.is_null() {
                if total > 0 {
                    break;
                }
                drop(rx);
                set_wsa_err(WSAEFAULT);
                return SOCKET_ERROR;
            }
            // SAFETY: `wb.buf` is writable for `blen` bytes.
            let dst = unsafe { std::slice::from_raw_parts_mut(wb.buf, blen) };
            let res = if total > 0 || nonblock {
                match rx.try_recv_stream(&conn.core, dst, peek, &mut costs) {
                    Ok(Some(n)) => Ok(n),
                    Ok(None) => Err(ShmError::WouldBlock),
                    Err(e) => Err(e),
                }
            } else {
                rx.recv_blocking(&conn.core, dst, peek, None, &mut costs)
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
                    set_wsa_err(map_shm_wsa_err(&err));
                    return SOCKET_ERROR;
                }
            }
        }
        drop(rx);
        if !lpnumberofbytesrecvd.is_null() {
            // SAFETY: caller passed writable `lpnumberofbytesrecvd`.
            unsafe { *lpnumberofbytesrecvd = u32::try_from(total).unwrap_or(u32::MAX) };
        }
        return 0;
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!WSARecv`.
    unsafe {
        WSARecv(
            s,
            lpbuffers,
            dwbuffercount,
            lpnumberofbytesrecvd,
            lpflags,
            lpoverlapped,
            lpcompletionroutine,
        )
    }
}

unsafe extern "system" fn hook_send(s: SOCKET, buf: PCSTR, len: i32, flags: i32) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let Ok(len_usize) = usize::try_from(len) else {
            set_wsa_err(WSAEINVAL);
            return SOCKET_ERROR;
        };
        if len_usize == 0 {
            return 0;
        }
        if buf.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: caller passed readable `buf` of `len_usize` bytes.
        let src = unsafe { std::slice::from_raw_parts(buf, len_usize) };
        return match shm_send_slice(&conn, src) {
            Ok(n) => i32::try_from(n).unwrap_or(i32::MAX),
            Err(err) => {
                set_wsa_err(map_shm_wsa_err(&err));
                SOCKET_ERROR
            }
        };
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!send`.
    unsafe { send(s, buf, len, flags) }
}

unsafe extern "system" fn hook_sendto(
    s: SOCKET,
    buf: PCSTR,
    len: i32,
    flags: i32,
    to: *const SOCKADDR,
    tolen: i32,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let Ok(len_usize) = usize::try_from(len) else {
            set_wsa_err(WSAEINVAL);
            return SOCKET_ERROR;
        };
        if len_usize == 0 {
            return 0;
        }
        if buf.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: caller passed readable `buf` of `len_usize` bytes.
        let src = unsafe { std::slice::from_raw_parts(buf, len_usize) };
        return match shm_send_slice(&conn, src) {
            Ok(n) => i32::try_from(n).unwrap_or(i32::MAX),
            Err(err) => {
                set_wsa_err(map_shm_wsa_err(&err));
                SOCKET_ERROR
            }
        };
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!sendto`.
    unsafe { sendto(s, buf, len, flags, to, tolen) }
}

unsafe extern "system" fn hook_wsa_send(
    s: SOCKET,
    lpbuffers: *const WSABUF,
    dwbuffercount: u32,
    lpnumberofbytessent: *mut u32,
    dwflags: u32,
    lpoverlapped: *mut OVERLAPPED,
    lpcompletionroutine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        if !lpoverlapped.is_null() || lpcompletionroutine.is_some() {
            set_wsa_err(WSAEOPNOTSUPP);
            return SOCKET_ERROR;
        }
        if dwbuffercount > 0 && lpbuffers.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        let count = usize::try_from(dwbuffercount).unwrap_or(0);
        let bufs = if count == 0 {
            &[]
        } else {
            // SAFETY: caller passed `count` live `WSABUF` entries.
            unsafe { std::slice::from_raw_parts(lpbuffers, count) }
        };
        let nonblock = conn.core.nonblocking.load(Ordering::Acquire);
        let mut total = 0usize;
        let mut tx = conn.lock_tx();
        let mut costs = &conn.costs;
        for wb in bufs {
            let blen = usize::try_from(wb.len).unwrap_or(0);
            if blen == 0 {
                continue;
            }
            if wb.buf.is_null() {
                if total > 0 {
                    break;
                }
                drop(tx);
                set_wsa_err(WSAEFAULT);
                return SOCKET_ERROR;
            }
            // SAFETY: `wb.buf` is readable for `blen` bytes.
            let src = unsafe { std::slice::from_raw_parts(wb.buf, blen) };
            let res = if nonblock {
                tx.try_send_stream(&conn.core, src, &mut costs)
            } else {
                tx.send_blocking(&conn.core, src, None, &mut costs)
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
                    set_wsa_err(map_shm_wsa_err(&err));
                    return SOCKET_ERROR;
                }
            }
        }
        drop(tx);
        if !lpnumberofbytessent.is_null() {
            // SAFETY: caller passed writable `lpnumberofbytessent`.
            unsafe { *lpnumberofbytessent = u32::try_from(total).unwrap_or(u32::MAX) };
        }
        return 0;
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!WSASend`.
    unsafe {
        WSASend(
            s,
            lpbuffers,
            dwbuffercount,
            lpnumberofbytessent,
            dwflags,
            lpoverlapped,
            lpcompletionroutine,
        )
    }
}

unsafe extern "system" fn hook_wsa_poll(
    fdarray: *mut WSAPOLLFD,
    fds_count: u32,
    timeout: i32,
) -> i32 {
    if ACTIVE_SHM_SOCKETS.load(Ordering::Acquire) == 0 || fds_count == 0 || fdarray.is_null() {
        // SAFETY: no active SHM sockets or empty array; direct passthrough.
        return unsafe { WSAPoll(fdarray, fds_count, timeout) };
    }
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant call; direct passthrough.
        return unsafe { WSAPoll(fdarray, fds_count, timeout) };
    };
    let count = usize::try_from(fds_count).unwrap_or(0);
    // SAFETY: caller passed `count` writable `WSAPOLLFD` entries.
    let fds = unsafe { std::slice::from_raw_parts_mut(fdarray, count) };

    let mut watches = WinWatchList::new();
    let mut non_shm_count = 0usize;
    for (idx, p) in fds.iter().enumerate() {
        if p.fd == INVALID_SOCKET {
            continue;
        }
        if let Some(conn) = lookup_sock(p.fd) {
            watches.push(WinWatch {
                idx,
                want_in: (p.events & (POLLIN | POLLRDNORM)) != 0,
                want_out: (p.events & (POLLOUT | POLLWRNORM)) != 0,
                conn,
            });
        } else {
            non_shm_count = non_shm_count.saturating_add(1);
        }
    }
    if watches.is_empty() {
        // SAFETY: zero SHM sockets in this call; direct passthrough.
        return unsafe { WSAPoll(fdarray, fds_count, timeout) };
    }
    for p in fds.iter_mut() {
        p.revents = 0;
    }
    let dur = if timeout < 0 {
        None
    } else {
        Some(Duration::from_millis(u64::try_from(timeout).unwrap_or(0)))
    };

    if non_shm_count == 0 {
        let mut stack_rev = [0i16; INLINE_WATCHES];
        let mut heap_rev = Vec::new();
        let out_rev: &mut [i16] = if count <= INLINE_WATCHES {
            match stack_rev.get_mut(..count) {
                Some(s) => s,
                None => return SOCKET_ERROR,
            }
        } else {
            heap_rev.resize(count, 0);
            &mut heap_rev
        };
        let rc = poll_all_shm_win(&watches, dur, out_rev);
        if rc >= 0 {
            for (p, &rev) in fds.iter_mut().zip(out_rev.iter()) {
                p.revents = rev;
            }
        }
        return rc;
    }
    poll_mixed_win(fds, &watches, dur)
}

unsafe extern "system" fn hook_select(
    nfds: i32,
    readfds: *mut FD_SET,
    writefds: *mut FD_SET,
    exceptfds: *mut FD_SET,
    timeout: *const TIMEVAL,
) -> i32 {
    if ACTIVE_SHM_SOCKETS.load(Ordering::Acquire) == 0 {
        // SAFETY: no active SHM sockets; direct passthrough.
        return unsafe { select(nfds, readfds, writefds, exceptfds, timeout) };
    }
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant call; direct passthrough.
        return unsafe { select(nfds, readfds, writefds, exceptfds, timeout) };
    };

    let mut r_socks = Vec::new();
    let mut w_socks = Vec::new();
    let mut e_socks = Vec::new();
    // SAFETY: caller upholds Winsock `select` `FD_SET` invariants.
    unsafe {
        read_win_fd_set(readfds, &mut r_socks);
        read_win_fd_set(writefds, &mut w_socks);
        read_win_fd_set(exceptfds, &mut e_socks);
    }

    let mut pfds: Vec<WSAPOLLFD> = Vec::new();
    let mut add_sock = |sock: SOCKET, ev: i16| {
        if let Some(existing) = pfds.iter_mut().find(|p| p.fd == sock) {
            existing.events |= ev;
        } else {
            pfds.push(WSAPOLLFD {
                fd: sock,
                events: ev,
                revents: 0,
            });
        }
    };
    for &s in &r_socks {
        add_sock(s, POLLRDNORM);
    }
    for &s in &w_socks {
        add_sock(s, POLLWRNORM);
    }
    for &s in &e_socks {
        add_sock(s, 0);
    }

    let mut watches = WinWatchList::new();
    let mut non_shm = 0usize;
    for (idx, p) in pfds.iter().enumerate() {
        if let Some(conn) = lookup_sock(p.fd) {
            watches.push(WinWatch {
                idx,
                want_in: (p.events & POLLRDNORM) != 0,
                want_out: (p.events & POLLWRNORM) != 0,
                conn,
            });
        } else {
            non_shm = non_shm.saturating_add(1);
        }
    }
    if watches.is_empty() {
        // SAFETY: zero SHM sockets watched; direct passthrough.
        return unsafe { select(nfds, readfds, writefds, exceptfds, timeout) };
    }

    let dur = if timeout.is_null() {
        None
    } else {
        // SAFETY: caller passed readable `TIMEVAL`.
        let tv = unsafe { *timeout };
        if tv.tv_sec < 0 || tv.tv_usec < 0 || tv.tv_usec >= 1_000_000 {
            set_wsa_err(WSAEINVAL);
            return SOCKET_ERROR;
        }
        let secs = u64::try_from(tv.tv_sec).unwrap_or(0);
        let usecs = u32::try_from(tv.tv_usec).unwrap_or(0);
        Some(Duration::new(secs, usecs.saturating_mul(1000)))
    };

    let rc = if non_shm == 0 {
        let mut out_rev = vec![0i16; pfds.len()];
        let r = poll_all_shm_win(&watches, dur, &mut out_rev);
        if r >= 0 {
            for (p, &rev) in pfds.iter_mut().zip(out_rev.iter()) {
                p.revents = rev;
            }
        }
        r
    } else {
        poll_mixed_win(&mut pfds, &watches, dur)
    };
    if rc == SOCKET_ERROR {
        return SOCKET_ERROR;
    }

    let mut r_ready = Vec::new();
    let mut w_ready = Vec::new();
    let mut e_ready = Vec::new();
    for &s in &r_socks {
        if pfds
            .iter()
            .any(|p| p.fd == s && (p.revents & (POLLRDNORM | POLLHUP | POLLERR)) != 0)
        {
            r_ready.push(s);
        }
    }
    for &s in &w_socks {
        if pfds
            .iter()
            .any(|p| p.fd == s && (p.revents & (POLLWRNORM | POLLERR)) != 0)
        {
            w_ready.push(s);
        }
    }
    for &s in &e_socks {
        if pfds.iter().any(|p| p.fd == s && (p.revents & POLLERR) != 0) {
            e_ready.push(s);
        }
    }

    // SAFETY: each ready vec is a subset of the original `FD_SET` passed in by caller.
    unsafe {
        write_win_fd_set(readfds, &r_ready);
        write_win_fd_set(writefds, &w_ready);
        write_win_fd_set(exceptfds, &e_ready);
    }
    let total = r_ready
        .len()
        .saturating_add(w_ready.len())
        .saturating_add(e_ready.len());
    i32::try_from(total).unwrap_or(i32::MAX)
}

unsafe extern "system" fn hook_ioctlsocket(s: SOCKET, cmd: i32, argp: *mut u32) -> i32 {
    if cmd == FIONBIO
        && let Some(conn) = lookup_sock(s)
    {
        if argp.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        // SAFETY: caller passed live `*mut u32` for `FIONBIO`.
        let nonblock = unsafe { *argp != 0 };
        conn.core.nonblocking.store(nonblock, Ordering::Release);
        return 0;
    }
    // SAFETY: forward non-SHM sockets and other ioctls to real `ws2_32!ioctlsocket`.
    let rc = unsafe { ioctlsocket(s, cmd, argp) };
    if rc == 0 && cmd == FIONBIO && !argp.is_null() {
        // SAFETY: `ioctlsocket(FIONBIO)` succeeded with readable `argp`.
        let nonblock = unsafe { *argp != 0 };
        record_pre_connect_nonblock(s, nonblock);
    }
    rc
}

unsafe extern "system" fn hook_getsockopt(
    s: SOCKET,
    level: i32,
    optname: i32,
    optval: PSTR,
    optlen: *mut i32,
) -> i32 {
    if level == SOL_SOCKET && optname == SO_ERROR && lookup_sock(s).is_some() {
        if !optval.is_null() && !optlen.is_null() {
            let need = i32::try_from(std::mem::size_of::<i32>()).unwrap_or(4);
            // SAFETY: caller provided writable `optlen` and `optval`.
            let avail = unsafe { *optlen };
            if avail >= need {
                // SAFETY: `optval` holds at least 4 bytes; report zero pending connect error.
                unsafe {
                    std::ptr::write_unaligned(optval.cast::<i32>(), 0);
                    *optlen = need;
                }
            }
        }
        return 0;
    }
    // SAFETY: forward to real `ws2_32!getsockopt`.
    unsafe { getsockopt(s, level, optname, optval, optlen) }
}

unsafe extern "system" fn hook_setsockopt(
    s: SOCKET,
    level: i32,
    optname: i32,
    optval: PCSTR,
    optlen: i32,
) -> i32 {
    if (level == IPPROTO_TCP || (level == SOL_SOCKET && optname == SO_KEEPALIVE))
        && lookup_sock(s).is_some()
    {
        return 0;
    }
    // SAFETY: forward to real `ws2_32!setsockopt`.
    unsafe { setsockopt(s, level, optname, optval, optlen) }
}

unsafe extern "system" fn hook_getsockname(
    s: SOCKET,
    name: *mut SOCKADDR,
    namelen: *mut i32,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(saved) = conn.orig_peer
    {
        // SAFETY: caller upholds `getsockname` output buffer invariants.
        return unsafe { saved.copy_to(name, namelen) };
    }
    // SAFETY: forward to real `ws2_32!getsockname`.
    unsafe { getsockname(s, name, namelen) }
}

unsafe extern "system" fn hook_getpeername(
    s: SOCKET,
    name: *mut SOCKADDR,
    namelen: *mut i32,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(saved) = conn.orig_peer
    {
        // SAFETY: caller upholds `getpeername` output buffer invariants.
        return unsafe { saved.copy_to(name, namelen) };
    }
    // SAFETY: forward to real `ws2_32!getpeername`.
    unsafe { getpeername(s, name, namelen) }
}

unsafe extern "system" fn hook_shutdown(s: SOCKET, how: WINSOCK_SHUTDOWN_HOW) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
        && (how == SD_SEND || how == SD_BOTH)
    {
        conn.core.close();
        return 0;
    }
    // SAFETY: forward to real `ws2_32!shutdown`.
    unsafe { shutdown(s, how) }
}

unsafe extern "system" fn hook_wsa_event_select(
    s: SOCKET,
    heventobject: WSAEVENT,
    lnetworkevents: i32,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        let ctrl_sock = conn.core.wake.raw_socket();
        let prev_key = conn.bound_event.swap(0, Ordering::AcqRel);
        if prev_key != 0 {
            unbind_event_key(prev_key, s);
        }
        if heventobject == 0 || lnetworkevents == 0 {
            // SAFETY: disassociating event from our doorbell socket.
            let _ = unsafe { WSAEventSelect(ctrl_sock, 0, 0) };
            return 0;
        }
        let doorbell_mask = i32::try_from(FD_READ | FD_CLOSE).unwrap_or(33);
        // SAFETY: binding caller's `WSAEVENT` to our SHM doorbell socket for wakeups/EOF.
        let rc = unsafe { WSAEventSelect(ctrl_sock, heventobject, doorbell_mask) };
        if rc == SOCKET_ERROR {
            return SOCKET_ERROR;
        }
        conn.core.nonblocking.store(true, Ordering::Release);
        conn.bound_event
            .store(wsa_event_to_key(heventobject), Ordering::Release);
        bind_event(heventobject, s, Arc::clone(&conn), lnetworkevents);

        let fd_read = i32::try_from(FD_READ).unwrap_or(1);
        let fd_write = i32::try_from(FD_WRITE).unwrap_or(2);
        let fd_close = i32::try_from(FD_CLOSE).unwrap_or(32);
        let ready_now = ((lnetworkevents & fd_read) != 0 && conn.core.has_readable())
            || ((lnetworkevents & fd_write) != 0 && conn.core.has_writable())
            || ((lnetworkevents & fd_close) != 0
                && conn.core.peer_closed()
                && !conn.core.has_unread_bytes());
        if ready_now {
            // SAFETY: signaling caller's live `WSAEVENT` because SHM ring is already ready.
            let _ = unsafe { WSASetEvent(heventobject) };
        }
        return 0;
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!WSAEventSelect`.
    unsafe { WSAEventSelect(s, heventobject, lnetworkevents) }
}

unsafe extern "system" fn hook_wsa_enum_network_events(
    s: SOCKET,
    heventobject: WSAEVENT,
    lpnetworkevents: *mut WSANETWORKEVENTS,
) -> i32 {
    if let Some(conn) = lookup_sock(s)
        && let Some(_guard) = ShimGuard::try_enter()
    {
        if lpnetworkevents.is_null() {
            set_wsa_err(WSAEFAULT);
            return SOCKET_ERROR;
        }
        let mut mask: i32 = 0;
        let fd_read = i32::try_from(FD_READ).unwrap_or(1);
        let fd_write = i32::try_from(FD_WRITE).unwrap_or(2);
        let fd_close = i32::try_from(FD_CLOSE).unwrap_or(32);
        if conn.core.has_readable() {
            mask |= fd_read;
        }
        if conn.core.has_writable() {
            mask |= fd_write;
        }
        if conn.core.peer_closed() && !conn.core.has_unread_bytes() {
            mask |= fd_close;
        }
        // SAFETY: caller passed writable `WSANETWORKEVENTS`.
        unsafe {
            *lpnetworkevents = WSANETWORKEVENTS {
                lNetworkEvents: mask,
                iErrorCode: [0; 10],
            };
        }
        if heventobject != 0 {
            // SAFETY: resetting caller's `WSAEVENT` per `WSAEnumNetworkEvents` contract.
            let _ = unsafe { WSAResetEvent(heventobject) };
        }
        return 0;
    }
    // SAFETY: non-SHM socket; forward to real `ws2_32!WSAEnumNetworkEvents`.
    unsafe { WSAEnumNetworkEvents(s, heventobject, lpnetworkevents) }
}

unsafe extern "system" fn hook_wsa_wait_for_multiple_events(
    cevents: u32,
    lphevents: *const HANDLE,
    fwaitall: BOOL,
    dwtimeout: u32,
    falertable: BOOL,
) -> u32 {
    if ACTIVE_SHM_EVENTS.load(Ordering::Acquire) == 0 || cevents == 0 || lphevents.is_null() {
        // SAFETY: no active SHM event bindings; direct passthrough.
        return unsafe {
            WSAWaitForMultipleEvents(cevents, lphevents, fwaitall, dwtimeout, falertable)
        };
    }
    let Some(_guard) = ShimGuard::try_enter() else {
        // SAFETY: re-entrant call; direct passthrough.
        return unsafe {
            WSAWaitForMultipleEvents(cevents, lphevents, fwaitall, dwtimeout, falertable)
        };
    };

    let count = usize::try_from(cevents).unwrap_or(0);
    // SAFETY: caller passed `count` readable `HANDLE` values.
    let handles = unsafe { std::slice::from_raw_parts(lphevents, count) };

    let mut bound: Vec<(usize, HANDLE, Arc<ShmEventBinding>)> = Vec::new();
    for (idx, &h) in handles.iter().enumerate() {
        if let Some(b) = lookup_event(h) {
            bound.push((idx, h, b));
        }
    }
    if bound.is_empty() {
        // SAFETY: none of the waited handles are SHM events; direct passthrough.
        return unsafe {
            WSAWaitForMultipleEvents(cevents, lphevents, fwaitall, dwtimeout, falertable)
        };
    }

    let timeout = if dwtimeout == INFINITE {
        None
    } else {
        Some(Duration::from_millis(u64::from(dwtimeout)))
    };
    let immediate_zero = timeout.is_some_and(|d| d.is_zero());
    let deadline = timeout.and_then(|d| {
        if d.is_zero() {
            None
        } else {
            Instant::now().checked_add(d)
        }
    });

    let fd_read = i32::try_from(FD_READ).unwrap_or(1);
    let fd_write = i32::try_from(FD_WRITE).unwrap_or(2);

    // For `fwaitall == 0` (100% of `libpq` `pgwin32_waitforsinglesocket`), drive fast check +
    // adaptive look-while-paying + Dekker `ParkGuard` + kernel wait!
    loop {
        if fwaitall == 0 {
            for &(idx, h, ref b) in &bound {
                if event_binding_ready_mask(b) != 0 {
                    // SAFETY: signaling ready SHM event handle.
                    let _ = unsafe { WSASetEvent(handle_to_wsa_event(h)) };
                    return WAIT_OBJECT_0.saturating_add(u32::try_from(idx).unwrap_or(0));
                }
            }
            if immediate_zero {
                // SAFETY: non-blocking check on any remaining OS handles (e.g. cancel signal).
                return unsafe {
                    WSAWaitForMultipleEvents(cevents, lphevents, fwaitall, 0, falertable)
                };
            }
        }

        let began_ns = host_clock_ns();
        let all_shm = bound.len() == handles.len();
        if fwaitall == 0 && !immediate_zero {
            let mut look_window: u64 = 0;
            for (_, _, b) in &bound {
                if let Some(win) = b.conn.core.should_look() {
                    look_window = look_window.max(win);
                }
            }
            if look_window > 0
                && let Some(spending) = Spending::since(began_ns)
            {
                let (mut now, mut looked) = (began_ns, 0u64);
                while looked < look_window {
                    for &(idx, h, ref b) in &bound {
                        if event_binding_ready_mask(b) != 0 {
                            if !b.conn.core.cached_at_max_credit.load(Ordering::Relaxed) {
                                let mut costs = b.conn.lock_costs();
                                costs.answered(look_window, looked);
                                b.conn.core.sync_cost_cache(&mut costs);
                            }
                            // SAFETY: signaling ready SHM event handle.
                            let _ = unsafe { WSASetEvent(handle_to_wsa_event(h)) };
                            return WAIT_OBJECT_0.saturating_add(u32::try_from(idx).unwrap_or(0));
                        }
                    }
                    if !all_shm {
                        for (idx, &h) in handles.iter().enumerate() {
                            if bound.iter().all(|(b_idx, _, _)| *b_idx != idx) {
                                // SAFETY: non-blocking poll on non-SHM event (e.g. pg signal).
                                let w = unsafe { WaitForSingleObject(h, 0) };
                                if w == WAIT_OBJECT_0 {
                                    return WAIT_OBJECT_0
                                        .saturating_add(u32::try_from(idx).unwrap_or(0));
                                }
                            }
                        }
                    }
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        return WSA_WAIT_TIMEOUT;
                    }
                    std::hint::spin_loop();
                    now = host_clock_ns();
                    looked = spending.by(now);
                }
                let lasted = now.saturating_sub(began_ns);
                for (_, _, b) in &bound {
                    if b.conn.core.should_look().is_some() {
                        let mut costs = b.conn.lock_costs();
                        costs.looking.ran_out(lasted);
                        b.conn.core.sync_cost_cache(&mut costs);
                    }
                }
                if deadline.is_some_and(|end| Instant::now() >= end) {
                    return WSA_WAIT_TIMEOUT;
                }
            }
        }

        for &(idx, h, ref b) in &bound {
            if let Err(ShmError::PeerDisconnected) = b.conn.core.wake.drain_if_rung() {
                b.conn.core.ctrl_eof.store(true, Ordering::Release);
                if fwaitall == 0 && event_binding_ready_mask(b) != 0 {
                    // SAFETY: signaling EOF-ready SHM event handle.
                    let _ = unsafe { WSASetEvent(handle_to_wsa_event(h)) };
                    return WAIT_OBJECT_0.saturating_add(u32::try_from(idx).unwrap_or(0));
                }
            }
            if event_binding_ready_mask(b) == 0 {
                // SAFETY: clearing stale manual-reset event before arming Dekker flags.
                let _ = unsafe { WSAResetEvent(handle_to_wsa_event(h)) };
            }
        }

        let wait_sleep = bound.first().and_then(|(_, _, b)| {
            let win = b.conn.core.cached_sleep_window.load(Ordering::Relaxed);
            if win > 0 { Some(win) } else { None }
        });
        let wait_meta = Wait {
            began_ns,
            sleep: wait_sleep,
        };

        let mut ext_guards: Vec<ExtPollerGuard<'_, os_win::WinExtWaker>> =
            Vec::with_capacity(bound.len());
        for &(_, h, ref b) in &bound {
            ext_guards.push(
                b.conn
                    .core
                    .wake
                    .enter_ext(Some(os_win::WinExtWaker::WsaEvent(handle_to_wsa_event(h)))),
            );
        }

        let mut guards: Vec<ParkGuard<'_>> = Vec::with_capacity(bound.len().saturating_mul(2));
        for (_, _, b) in &bound {
            let want = b.network_events.load(Ordering::Acquire);
            if (want & fd_read) != 0 {
                guards.push(ParkGuard::arm(
                    ParkDir::Rx,
                    b.conn.core.mapping.atomic_u32(b.conn.core.rx.cons_parked),
                    &b.conn.core.wake,
                ));
            }
            if (want & fd_write) != 0 {
                guards.push(ParkGuard::arm(
                    ParkDir::Tx,
                    b.conn.core.mapping.atomic_u32(b.conn.core.tx.prod_parked),
                    &b.conn.core.wake,
                ));
            }
        }

        // Recheck SHM rings after Dekker `SeqCst` fence: zero lost wakeups!
        for &(idx, h, ref b) in &bound {
            if event_binding_ready_mask(b) != 0 {
                // SAFETY: signaling ready SHM event handle.
                let _ = unsafe { WSASetEvent(handle_to_wsa_event(h)) };
                if fwaitall == 0 {
                    drop(guards);
                    drop(ext_guards);
                    return WAIT_OBJECT_0.saturating_add(u32::try_from(idx).unwrap_or(0));
                }
            }
        }

        let rem_ms: u32 = match remaining_timeout(deadline) {
            None => INFINITE,
            Some(dur) => {
                let raw = dur.as_millis();
                if raw == 0 && !dur.is_zero() {
                    1
                } else {
                    u32::try_from(raw).unwrap_or(INFINITE.saturating_sub(1))
                }
            }
        };

        let measure_sleep = bound
            .first()
            .is_some_and(|(_, _, b)| b.conn.core.cached_sleep_due.load(Ordering::Relaxed));
        let cpu_before = if measure_sleep {
            thread_cpu_now()
        } else {
            None
        };
        // SAFETY: kernel wait on caller's event handles (SHM events are bound to doorbell sockets).
        let wrc =
            unsafe { WSAWaitForMultipleEvents(cevents, lphevents, fwaitall, rem_ms, falertable) };
        let measured_sleep = match (
            cpu_before,
            if measure_sleep {
                thread_cpu_now()
            } else {
                None
            },
        ) {
            (Some(b), Some(a)) => Some(a.saturating_sub(b)),
            _ => None,
        };
        drop(guards);

        if wrc == WSA_WAIT_FAILED {
            drop(ext_guards);
            return WSA_WAIT_FAILED;
        }

        let mut deferred_to_leader = false;
        for (pos, (_, _, b)) in bound.iter().enumerate() {
            if wrc != WAIT_TIMEOUT {
                let wid = ext_guards.get(pos).and_then(ExtPollerGuard::waker_id);
                match b.conn.core.wake.drain_wakes_ext(wid, false) {
                    Ok(true) => {}
                    Ok(false) => deferred_to_leader = true,
                    Err(ShmError::PeerDisconnected) => {
                        b.conn.core.ctrl_eof.store(true, Ordering::Release);
                    }
                    Err(_) => {}
                }
            }
            if let Some(cost) = measured_sleep {
                let mut costs = b.conn.lock_costs();
                costs.sleep.record(cost);
                costs.woke(wait_meta, b.conn.core.peer_rang());
                b.conn.core.sync_cost_cache(&mut costs);
            } else if wrc != WAIT_TIMEOUT {
                let mut costs = b.conn.lock_costs();
                costs.woke(wait_meta, b.conn.core.peer_rang());
                b.conn.core.sync_cost_cache(&mut costs);
            }
        }
        drop(ext_guards);

        if fwaitall != 0 {
            return wrc;
        }
        // If a non-SHM handle woke us, return its index directly.
        if wrc != WAIT_TIMEOUT {
            let rel = usize::try_from(wrc.saturating_sub(WAIT_OBJECT_0)).unwrap_or(usize::MAX);
            if rel < handles.len() && bound.iter().all(|(b_idx, _, _)| *b_idx != rel) {
                return wrc;
            }
        }
        // Check SHM events again after draining doorbells.
        for &(idx, h, ref b) in &bound {
            if event_binding_ready_mask(b) != 0 {
                // SAFETY: signaling ready SHM event handle.
                let _ = unsafe { WSASetEvent(handle_to_wsa_event(h)) };
                return WAIT_OBJECT_0.saturating_add(u32::try_from(idx).unwrap_or(0));
            }
        }
        if wrc == WAIT_TIMEOUT || deadline.is_some_and(|end| Instant::now() >= end) {
            return WSA_WAIT_TIMEOUT;
        }
        if deferred_to_leader {
            std::thread::yield_now();
        }
    }
}

// ========================================================================= LoadLibrary* Hooks

unsafe extern "system" fn hook_load_library_a(name: PCSTR) -> HMODULE {
    // SAFETY: calls unpatched `kernel32!LoadLibraryA`.
    let h = unsafe { LoadLibraryA(name) };
    if !h.is_null() {
        let _ = install_hooks_internal();
    }
    h
}

unsafe extern "system" fn hook_load_library_w(name: PCWSTR) -> HMODULE {
    // SAFETY: calls unpatched `kernel32!LoadLibraryW`.
    let h = unsafe { LoadLibraryW(name) };
    if !h.is_null() {
        let _ = install_hooks_internal();
    }
    h
}

unsafe extern "system" fn hook_load_library_ex_a(
    name: PCSTR,
    file: HANDLE,
    flags: LOAD_LIBRARY_FLAGS,
) -> HMODULE {
    // SAFETY: calls unpatched `kernel32!LoadLibraryExA`.
    let h = unsafe { LoadLibraryExA(name, file, flags) };
    if !h.is_null() {
        let _ = install_hooks_internal();
    }
    h
}

unsafe extern "system" fn hook_load_library_ex_w(
    name: PCWSTR,
    file: HANDLE,
    flags: LOAD_LIBRARY_FLAGS,
) -> HMODULE {
    // SAFETY: calls unpatched `kernel32!LoadLibraryExW`.
    let h = unsafe { LoadLibraryExW(name, file, flags) };
    if !h.is_null() {
        let _ = install_hooks_internal();
    }
    h
}

// ========================================================================= PE32+ IAT Patch Engine

fn hook_fn_addr(target: HookTarget) -> usize {
    match target {
        HookTarget::Connect => hook_connect as *const () as usize,
        HookTarget::WsaConnect => hook_wsa_connect as *const () as usize,
        HookTarget::CloseSocket => hook_closesocket as *const () as usize,
        HookTarget::Recv => hook_recv as *const () as usize,
        HookTarget::RecvFrom => hook_recvfrom as *const () as usize,
        HookTarget::WsaRecv => hook_wsa_recv as *const () as usize,
        HookTarget::Send => hook_send as *const () as usize,
        HookTarget::SendTo => hook_sendto as *const () as usize,
        HookTarget::WsaSend => hook_wsa_send as *const () as usize,
        HookTarget::Select => hook_select as *const () as usize,
        HookTarget::WsaPoll => hook_wsa_poll as *const () as usize,
        HookTarget::IoctlSocket => hook_ioctlsocket as *const () as usize,
        HookTarget::GetSockOpt => hook_getsockopt as *const () as usize,
        HookTarget::SetSockOpt => hook_setsockopt as *const () as usize,
        HookTarget::GetSockName => hook_getsockname as *const () as usize,
        HookTarget::GetPeerName => hook_getpeername as *const () as usize,
        HookTarget::Shutdown => hook_shutdown as *const () as usize,
        HookTarget::WsaEventSelect => hook_wsa_event_select as *const () as usize,
        HookTarget::WsaEnumNetworkEvents => hook_wsa_enum_network_events as *const () as usize,
        HookTarget::WsaWaitForMultipleEvents => {
            hook_wsa_wait_for_multiple_events as *const () as usize
        }
        HookTarget::LoadLibraryA => hook_load_library_a as *const () as usize,
        HookTarget::LoadLibraryW => hook_load_library_w as *const () as usize,
        HookTarget::LoadLibraryExA => hook_load_library_ex_a as *const () as usize,
        HookTarget::LoadLibraryExW => hook_load_library_ex_w as *const () as usize,
    }
}

fn wide_nul(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

fn get_loaded_module(name: &str) -> HMODULE {
    let w = wide_nul(name);
    // SAFETY: `GetModuleHandleW` checks already-loaded modules without acquiring load locks.
    unsafe { GetModuleHandleW(w.as_ptr()) }
}

unsafe fn module_image_slice<'a>(base: HMODULE) -> Option<&'a [u8]> {
    if base.is_null() {
        return None;
    }
    // SAFETY: zeroed `MEMORY_BASIC_INFORMATION` out-parameter.
    let mut mbi: MEMORY_BASIC_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: verifying at least the initial PE header page is committed before reading it.
    let q = unsafe {
        VirtualQuery(
            base.cast::<c_void>(),
            &raw mut mbi,
            std::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
        )
    };
    if q == 0 || mbi.State != MEM_COMMIT || mbi.RegionSize < PE_HEADER_PROBE_BYTES {
        return None;
    }
    // SAFETY: first 4 KiB header page is verified committed and readable.
    let header_slice =
        unsafe { std::slice::from_raw_parts(base.cast::<u8>(), PE_HEADER_PROBE_BYTES) };
    let size_of_image = parse_pe64_image_size(header_slice).ok()?;
    // SAFETY: `base` is a loaded PE32+ image mapped contiguously across `[0..size_of_image)`.
    Some(unsafe { std::slice::from_raw_parts(base.cast::<u8>(), size_of_image) })
}

fn resolve_real_addr(module: HMODULE, sym: &CStr) -> Option<usize> {
    if module.is_null() {
        return None;
    }
    // SAFETY: `module` is a live loaded DLL handle and `sym` is NUL-terminated ASCII.
    let proc = unsafe { GetProcAddress(module, sym.as_ptr().cast::<u8>()) }?;
    Some(proc as usize)
}

fn resolve_real_target_addr(ws2: HMODULE, k32: HMODULE, target: HookTarget) -> Option<usize> {
    let module = if target.is_winsock() { ws2 } else { k32 };
    if module.is_null() {
        return None;
    }
    let name_c = std::ffi::CString::new(target.export_name()).ok()?;
    resolve_real_addr(module, &name_c)
}

unsafe fn patch_iat_slot(slot_ptr: *mut usize, hook_addr: usize) -> bool {
    // SAFETY: reading live IAT entry before modifying protection.
    let current = unsafe { (*(slot_ptr.cast::<AtomicUsize>())).load(Ordering::Acquire) };
    if current == hook_addr || current == 0 {
        return false;
    }
    let mut old_protect: PAGE_PROTECTION_FLAGS = 0;
    // SAFETY: making the single IAT pointer slot writable to swap the function pointer.
    let ok = unsafe {
        VirtualProtect(
            slot_ptr.cast::<c_void>(),
            std::mem::size_of::<usize>(),
            PAGE_READWRITE,
            &raw mut old_protect,
        )
    };
    if ok == 0 {
        return false;
    }
    // SAFETY: IAT slot is now `PAGE_READWRITE` and pointer-aligned; atomic store publishes hook.
    unsafe {
        (*(slot_ptr.cast::<AtomicUsize>())).store(hook_addr, Ordering::Release);
    }
    let mut dummy: PAGE_PROTECTION_FLAGS = 0;
    // SAFETY: restoring original page protection on the IAT slot.
    let _ = unsafe {
        VirtualProtect(
            slot_ptr.cast::<c_void>(),
            std::mem::size_of::<usize>(),
            old_protect,
            &raw mut dummy,
        )
    };
    // SAFETY: flushing instruction cache per Win32 IAT patching contract (required on ARM64).
    let _ = unsafe {
        FlushInstructionCache(
            GetCurrentProcess(),
            slot_ptr.cast::<c_void>(),
            std::mem::size_of::<usize>(),
        )
    };
    true
}

static PATCH_LOCK: Mutex<()> = Mutex::new(());

fn install_hooks_internal() -> Result<i32, ()> {
    let _guard = match PATCH_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };

    // SAFETY: `GetCurrentProcess()` returns the current process pseudo-handle.
    let proc = unsafe { GetCurrentProcess() };
    let mut modules: Vec<HMODULE> = vec![std::ptr::null_mut(); 256];
    let mut needed_bytes: u32 = 0;
    for _ in 0..2u8 {
        let cb = u32::try_from(modules.len().saturating_mul(std::mem::size_of::<HMODULE>()))
            .unwrap_or(u32::MAX);
        // SAFETY: `modules` holds `cb` writable bytes for `K32EnumProcessModules`.
        let ok =
            unsafe { K32EnumProcessModules(proc, modules.as_mut_ptr(), cb, &raw mut needed_bytes) };
        if ok == 0 {
            return Err(());
        }
        let needed_count = usize::try_from(needed_bytes)
            .unwrap_or(0)
            .checked_div(std::mem::size_of::<HMODULE>())
            .unwrap_or(0)
            .min(MAX_ENUM_MODULES);
        if needed_count <= modules.len() {
            modules.truncate(needed_count);
            break;
        }
        modules.resize(needed_count, std::ptr::null_mut());
    }

    let self_mod = SELF_MODULE.load(Ordering::Acquire);
    let ws2_mod = get_loaded_module("ws2_32.dll");
    let wsock_mod = get_loaded_module("wsock32.dll");
    let k32_mod = get_loaded_module("kernel32.dll");
    let kbase_mod = get_loaded_module("kernelbase.dll");
    let ntdll_mod = get_loaded_module("ntdll.dll");

    // SAFETY: if `ws2_32.dll` is loaded, inspect its read-only export directory for live ordinals.
    let ws2_image = unsafe { module_image_slice(ws2_mod) };

    let mut patched: i32 = 0;
    for &module in &modules {
        let addr = module as usize;
        if module.is_null()
            || addr == self_mod
            || module == ws2_mod
            || module == wsock_mod
            || module == k32_mod
            || module == kbase_mod
            || module == ntdll_mod
        {
            continue;
        }
        // SAFETY: `module` is a live loaded module returned by `K32EnumProcessModules`.
        let Some(image) = (unsafe { module_image_slice(module) }) else {
            continue;
        };
        let Ok(scan) = scan_pe64_imports(image, |ord| {
            ws2_image.and_then(|img| resolve_pe64_export_ordinal(img, ord).ok().flatten())
        }) else {
            continue;
        };
        for p in scan.patches {
            let hook_addr = hook_fn_addr(p.target);
            // SAFETY: `p.iat_rva` was validated inside `[0..image.len())` by `scan_pe64_imports`.
            let slot_ptr = unsafe { module.cast::<u8>().add(p.iat_rva).cast::<usize>() };
            // SAFETY: `slot_ptr` points to a live 64-bit IAT entry inside `module`.
            if unsafe { patch_iat_slot(slot_ptr, hook_addr) } {
                patched = patched.saturating_add(1);
            }
        }
        for range in scan.bound_ranges {
            let candidates = match range.dll {
                ImportDllKind::Winsock => HookTarget::ALL_WINSOCK,
                ImportDllKind::KernelLoader => HookTarget::ALL_LOAD_LIBRARY,
            };
            for slot_idx in 0..range.max_slots {
                let Some(off) = slot_idx.checked_mul(std::mem::size_of::<usize>()) else {
                    break;
                };
                let Some(iat_rva) = range.first_thunk_rva.checked_add(off) else {
                    break;
                };
                if iat_rva.saturating_add(std::mem::size_of::<usize>()) > image.len() {
                    break;
                }
                // SAFETY: `iat_rva + 8 <= image.len()`.
                let slot_ptr = unsafe { module.cast::<u8>().add(iat_rva).cast::<usize>() };
                // SAFETY: reading live IAT thunk value.
                let live_val =
                    unsafe { (*(slot_ptr.cast::<AtomicUsize>())).load(Ordering::Acquire) };
                if live_val == 0 {
                    break;
                }
                for &target in candidates {
                    if resolve_real_target_addr(ws2_mod, k32_mod, target) == Some(live_val) {
                        // SAFETY: patching matched bound IAT slot.
                        if unsafe { patch_iat_slot(slot_ptr, hook_fn_addr(target)) } {
                            patched = patched.saturating_add(1);
                        }
                        break;
                    }
                }
            }
        }
    }
    Ok(patched)
}

/// Installs or refreshes PE32+ IAT Winsock2 hooks across all loaded modules in the current
/// Windows process. Returns the number of newly patched IAT slots (`>= 0`), or `-1` on error.
#[unsafe(no_mangle)]
pub extern "C" fn amphora_pq_shm_install_hooks() -> i32 {
    install_hooks_internal().unwrap_or(-1)
}

/// Win32 DLL entry point: records this DLL's module base, disables thread attach notifications,
/// and installs PE32+ IAT hooks across already-loaded modules using loader-lock-safe APIs only.
///
/// # Safety
/// Invoked directly by the Windows PE loader under the standard `DllMain` contract.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn DllMain(
    hinst_dll: HMODULE,
    fdw_reason: u32,
    _lpv_reserved: *mut c_void,
) -> BOOL {
    if fdw_reason == DLL_PROCESS_ATTACH {
        SELF_MODULE.store(hinst_dll as usize, Ordering::Release);
        // SAFETY: safe inside `DllMain` per Win32 documentation; avoids per-thread loader lock.
        unsafe { DisableThreadLibraryCalls(hinst_dll) };
        let _ = install_hooks_internal();
    }
    1
}
