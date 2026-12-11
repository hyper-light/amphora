//! Windows `AF_UNIX` Winsock2 handshake, named section mapping (`OpenFileMappingW` /
//! `MapViewOfFile` / `VirtualQuery`), and `WSAPoll` doorbell matching
//! `vendor/hyper-raft/crates/hyper-rt/src/shm/os.rs`.
#![cfg(windows)]
#![allow(unsafe_code)]

use std::os::windows::io::{AsRawSocket, FromRawSocket, OwnedSocket, RawSocket};
use std::path::Path;
use std::ptr::NonNull;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use windows_sys::Win32::Foundation::CloseHandle;
use windows_sys::Win32::Networking::WinSock::{
    AF_UNIX, FIONBIO, INVALID_SOCKET, POLLERR, POLLHUP, POLLRDNORM, POLLWRNORM, SD_SEND, SO_ERROR,
    SOCK_STREAM, SOCKADDR, SOCKADDR_UN, SOCKET, SOCKET_ERROR, SOL_SOCKET, WSADATA, WSAEINPROGRESS,
    WSAEVENT, WSAEWOULDBLOCK, WSAGetLastError, WSAPOLLFD, WSAPoll, WSASetEvent, WSAStartup,
    connect as ws_connect, getsockopt as ws_getsockopt, ioctlsocket, recv as ws_recv,
    send as ws_send, shutdown as ws_shutdown, socket as ws_socket,
};
use windows_sys::Win32::System::Memory::{
    FILE_MAP_ALL_ACCESS, MEM_MAPPED, MEMORY_BASIC_INFORMATION, MapViewOfFile, OpenFileMappingW,
    VirtualQuery,
};

use crate::layout::{HANDSHAKE_BYTES, ShmError, WINDOWS_HANDSHAKE_ACK, decode_handshake};
use crate::mapping::Mapping;
use crate::wait_mux::{ExtPollerGuard, ExtWakerSignal, ParkDir, PollEvent, WaitMux};

/// Shape: one cache line of 1-byte doorbells drained per `recv`.
const BELLS: usize = 64;

/// Format: Winsock 2.2 version word (`MAKEWORD(2, 2)`).
const WINSOCK_V2_2: u16 = 0x0202;

/// Protocol bound matching `hyper-rt/src/shm/os.rs` Windows handshake (`name_len <= 256`).
const MAX_SECTION_NAME_BYTES: usize = 256;

fn os_err(call: &'static str, code: Option<i32>) -> ShmError {
    ShmError::Os { call, code }
}

fn last_os(call: &'static str) -> ShmError {
    os_err(call, std::io::Error::last_os_error().raw_os_error())
}

fn wsa_last(call: &'static str) -> ShmError {
    // SAFETY: pure thread-local Winsock error read.
    let code = unsafe { WSAGetLastError() };
    os_err(call, Some(code))
}

fn ensure_winsock() -> Result<(), ShmError> {
    static INIT: OnceLock<Result<(), i32>> = OnceLock::new();
    let res = *INIT.get_or_init(|| {
        // SAFETY: zeroed `WSADATA` is filled by `WSAStartup`.
        let mut data: WSADATA = unsafe { std::mem::zeroed() };
        // SAFETY: initializes Winsock 2.2 once per process.
        let rc = unsafe { WSAStartup(WINSOCK_V2_2, &raw mut data) };
        if rc == 0 { Ok(()) } else { Err(rc) }
    });
    res.map_err(|code| os_err("WSAStartup", Some(code)))
}

fn raw_socket(sock: &OwnedSocket) -> SOCKET {
    SOCKET::try_from(sock.as_raw_socket()).unwrap_or(INVALID_SOCKET)
}

fn wide_nul(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

fn poll_socket(sock: SOCKET, events: i16, timeout: Option<Duration>) -> Result<i16, ShmError> {
    let mut pfd = WSAPOLLFD {
        fd: sock,
        events,
        revents: 0,
    };
    let ms = match timeout {
        None => -1,
        Some(dur) => {
            let raw = dur.as_millis();
            if raw == 0 && !dur.is_zero() {
                1
            } else {
                i32::try_from(raw).unwrap_or(i32::MAX)
            }
        }
    };
    // SAFETY: `pfd` is a valid 1-element `WSAPOLLFD` for our open socket.
    let rc = unsafe { WSAPoll(&raw mut pfd, 1, ms) };
    if rc == SOCKET_ERROR {
        return Err(wsa_last("WSAPoll"));
    }
    Ok(if rc == 0 { 0 } else { pfd.revents })
}

fn check_socket_error(sock: SOCKET, call: &'static str) -> Result<(), ShmError> {
    let mut err: i32 = 0;
    let mut len = i32::try_from(std::mem::size_of::<i32>()).unwrap_or(4);
    // SAFETY: `&raw mut err` and `&raw mut len` are live out-parameters for `SO_ERROR`.
    let rc = unsafe {
        ws_getsockopt(
            sock,
            SOL_SOCKET,
            SO_ERROR,
            (&raw mut err).cast::<u8>(),
            &raw mut len,
        )
    };
    if rc == SOCKET_ERROR {
        return Err(wsa_last("getsockopt(SO_ERROR)"));
    }
    if err != 0 {
        return Err(os_err(call, Some(err)));
    }
    Ok(())
}

fn write_all_ctrl(
    sock: SOCKET,
    mut data: &[u8],
    timeout: Option<Duration>,
) -> Result<(), ShmError> {
    while !data.is_empty() {
        let chunk = i32::try_from(data.len()).unwrap_or(i32::MAX);
        // SAFETY: `sock` is open; `data` has at least `chunk` readable bytes.
        let n = unsafe { ws_send(sock, data.as_ptr(), chunk, 0) };
        if n == SOCKET_ERROR {
            // SAFETY: pure thread-local Winsock error read.
            let code = unsafe { WSAGetLastError() };
            if code == WSAEWOULDBLOCK {
                let revents = poll_socket(sock, POLLWRNORM, timeout)?;
                if revents == 0 {
                    return Err(ShmError::WouldBlock);
                }
                continue;
            }
            return Err(ShmError::PeerDisconnected);
        }
        let taken = usize::try_from(n).unwrap_or(0);
        if taken == 0 {
            return Err(ShmError::PeerDisconnected);
        }
        data = data.get(taken..).unwrap_or(&[]);
    }
    Ok(())
}

fn read_exact_ctrl(
    sock: SOCKET,
    mut buf: &mut [u8],
    timeout: Option<Duration>,
) -> Result<(), ShmError> {
    while !buf.is_empty() {
        let chunk = i32::try_from(buf.len()).unwrap_or(i32::MAX);
        // SAFETY: `sock` is open; `buf` has at least `chunk` writable bytes.
        let n = unsafe { ws_recv(sock, buf.as_mut_ptr(), chunk, 0) };
        if n == 0 {
            return Err(ShmError::PeerDisconnected);
        }
        if n == SOCKET_ERROR {
            // SAFETY: pure thread-local Winsock error read.
            let code = unsafe { WSAGetLastError() };
            if code == WSAEWOULDBLOCK {
                let revents = poll_socket(sock, POLLRDNORM | POLLHUP | POLLERR, timeout)?;
                if revents == 0 {
                    return Err(ShmError::WouldBlock);
                }
                let hup = POLLHUP | POLLERR;
                if revents & hup != 0 && revents & POLLRDNORM == 0 {
                    return Err(ShmError::PeerDisconnected);
                }
                continue;
            }
            return Err(ShmError::PeerDisconnected);
        }
        let taken = usize::try_from(n).unwrap_or(0);
        buf = buf.get_mut(taken..).unwrap_or(&mut []);
    }
    Ok(())
}

fn open_and_verify_mapping(name: &str, expected_bytes: usize) -> Result<Mapping, ShmError> {
    let wide = wide_nul(name);
    // SAFETY: `wide` is a NUL-terminated UTF-16 section name.
    let section = unsafe { OpenFileMappingW(FILE_MAP_ALL_ACCESS, 0, wide.as_ptr()) };
    if section.is_null() {
        return Err(last_os("OpenFileMappingW"));
    }
    // SAFETY: `section` is a live opened mapping handle.
    let view = unsafe { MapViewOfFile(section, FILE_MAP_ALL_ACCESS, 0, 0, expected_bytes) };
    let Some(ptr) = NonNull::new(view.Value.cast::<u8>()) else {
        // SAFETY: closing `section` on mapping failure.
        unsafe { CloseHandle(section) };
        return Err(last_os("MapViewOfFile"));
    };
    // SAFETY: `ptr` is a live mapped view backed by `section`; `Mapping` assumes ownership.
    let mapping = unsafe { Mapping::from_windows_view(ptr, expected_bytes, section) };
    if ptr.as_ptr().align_offset(std::mem::align_of::<u64>()) != 0 {
        return Err(os_err("MapViewOfFile", None));
    }
    // SAFETY: zeroed `MEMORY_BASIC_INFORMATION` is a valid out-parameter for `VirtualQuery`.
    let mut mbi: MEMORY_BASIC_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: querying our live mapped view address with exact struct size.
    let queried = unsafe {
        VirtualQuery(
            ptr.as_ptr().cast::<core::ffi::c_void>(),
            &raw mut mbi,
            std::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
        )
    };
    if queried == 0 || mbi.Type != MEM_MAPPED {
        return Err(ShmError::UnsealedMapping);
    }
    if mbi.RegionSize < expected_bytes {
        return Err(ShmError::TruncatedMapping {
            expected: expected_bytes,
            actual: mbi.RegionSize,
        });
    }
    Ok(mapping)
}

/// Connects a non-blocking `AF_UNIX` Winsock2 control socket to `path`.
pub fn connect_ctrl_blocking(
    path: &Path,
    timeout: Option<Duration>,
) -> Result<OwnedSocket, ShmError> {
    ensure_winsock()?;
    let bytes = path
        .to_str()
        .ok_or_else(|| os_err("sockaddr_un", None))?
        .as_bytes();
    let mut name = SOCKADDR_UN {
        sun_family: AF_UNIX,
        sun_path: [0; 108],
    };
    if bytes.is_empty() || bytes.len() >= name.sun_path.len() {
        return Err(os_err("sockaddr_un", None));
    }
    for (dst, &b) in name.sun_path.iter_mut().zip(bytes.iter()) {
        *dst = i8::from_ne_bytes([b]);
    }
    let addr_len = i32::try_from(
        std::mem::size_of::<u16>()
            .saturating_add(bytes.len())
            .saturating_add(1),
    )
    .map_err(|_| os_err("sockaddr_un", None))?;

    // SAFETY: creating a plain `AF_UNIX` `SOCK_STREAM` Winsock socket.
    let raw = unsafe { ws_socket(i32::from(AF_UNIX), SOCK_STREAM, 0) };
    if raw == INVALID_SOCKET {
        return Err(wsa_last("socket(AF_UNIX)"));
    }
    let raw_u64 = RawSocket::try_from(raw).map_err(|_| os_err("socket(AF_UNIX)", None))?;
    // SAFETY: `raw` is a fresh Winsock socket owned exclusively here.
    let owned = unsafe { OwnedSocket::from_raw_socket(raw_u64) };
    let mut nonblock: u32 = 1;
    // SAFETY: enables non-blocking mode on our new socket.
    if unsafe { ioctlsocket(raw, FIONBIO, &raw mut nonblock) } == SOCKET_ERROR {
        return Err(wsa_last("ioctlsocket(FIONBIO)"));
    }

    // SAFETY: `name` is an initialized `SOCKADDR_UN` of `addr_len` bytes.
    let rc = unsafe { ws_connect(raw, (&raw const name).cast::<SOCKADDR>(), addr_len) };
    if rc == SOCKET_ERROR {
        // SAFETY: pure thread-local Winsock error read.
        let code = unsafe { WSAGetLastError() };
        if code == WSAEWOULDBLOCK || code == WSAEINPROGRESS {
            let revents = poll_socket(raw, POLLWRNORM, timeout)?;
            if revents == 0 {
                return Err(ShmError::WouldBlock);
            }
            check_socket_error(raw, "connect(AF_UNIX)")?;
        } else {
            return Err(os_err("connect(AF_UNIX)", Some(code)));
        }
    }
    Ok(owned)
}

/// Runs the Windows `HRTSHM01` client handshake: reads 16-byte header + UTF-8 section name,
/// opens and verifies the mapped section via `VirtualQuery`, and sends the `0xAC` ACK byte.
pub fn client_handshake(
    ctrl: OwnedSocket,
    timeout: Option<Duration>,
) -> Result<(Mapping, OwnedSocket, usize), ShmError> {
    let sock = raw_socket(&ctrl);
    let mut header = [0u8; HANDSHAKE_BYTES];
    read_exact_ctrl(sock, &mut header, timeout)?;
    let (ring_bytes, total_bytes) = decode_handshake(&header)?;
    let mut len_buf = [0u8; 2];
    read_exact_ctrl(sock, &mut len_buf, timeout)?;
    let name_len = usize::from(u16::from_le_bytes(len_buf));
    if name_len == 0 || name_len > MAX_SECTION_NAME_BYTES {
        return Err(ShmError::InvalidHeader);
    }
    let mut name_bytes = vec![0u8; name_len];
    read_exact_ctrl(sock, &mut name_bytes, timeout)?;
    let name = std::str::from_utf8(&name_bytes).map_err(|_| ShmError::InvalidHeader)?;
    let mapping = open_and_verify_mapping(name, total_bytes)?;
    write_all_ctrl(sock, &[WINDOWS_HANDSHAKE_ACK], timeout)?;
    Ok((mapping, ctrl, ring_bytes))
}

/// Non-blocking Windows wakeup target for a concurrently parked external multiplexer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WinExtWaker {
    WsaEvent(WSAEVENT),
}

impl ExtWakerSignal for WinExtWaker {
    fn signal(self) {
        match self {
            Self::WsaEvent(ev) => {
                if ev != 0 {
                    // SAFETY: `ev` is a live caller `WSAEVENT` kept registered until `ExtPollerGuard` drops.
                    let _ = unsafe { WSASetEvent(ev) };
                }
            }
        }
    }
}

fn drain_wakes_raw(sock: SOCKET, rung: &AtomicU32) -> Result<usize, ShmError> {
    let mut total = 0usize;
    let mut buf = [0u8; BELLS];
    let len = i32::try_from(buf.len()).unwrap_or(0);
    loop {
        // SAFETY: non-blocking doorbell drain on our open socket.
        let n = unsafe { ws_recv(sock, buf.as_mut_ptr(), len, 0) };
        if n == 0 {
            return Err(ShmError::PeerDisconnected);
        }
        if n == SOCKET_ERROR {
            // SAFETY: pure thread-local Winsock error read.
            let code = unsafe { WSAGetLastError() };
            if code == WSAEWOULDBLOCK {
                break;
            }
            return Err(ShmError::PeerDisconnected);
        }
        let got = usize::try_from(n).unwrap_or(0);
        total = total.saturating_add(got);
        if got < buf.len() {
            break;
        }
    }
    rung.store(0, Ordering::Relaxed);
    Ok(total)
}

/// Windows paired `AF_UNIX` doorbell channel with concurrent-waiter coordination.
#[derive(Debug)]
pub struct WakeChannel {
    ctrl: OwnedSocket,
    pub rung: AtomicU32,
    wait: WaitMux<WinExtWaker>,
}

impl WakeChannel {
    #[must_use]
    pub fn from_owned(ctrl: OwnedSocket) -> Self {
        Self {
            ctrl,
            rung: AtomicU32::new(0),
            wait: WaitMux::new(),
        }
    }

    #[must_use]
    pub fn raw_handle(&self) -> i64 {
        i64::try_from(self.ctrl.as_raw_socket()).unwrap_or(-1)
    }

    #[inline]
    #[must_use]
    pub fn raw_socket(&self) -> SOCKET {
        raw_socket(&self.ctrl)
    }

    #[inline]
    pub fn wake(&self) {
        let byte = [1u8; 1];
        // SAFETY: non-blocking 1-byte doorbell write on our open Winsock `AF_UNIX` socket.
        let _ = unsafe { ws_send(raw_socket(&self.ctrl), byte.as_ptr(), 1, 0) };
    }

    #[inline]
    pub(crate) fn arm_park(&self, dir: ParkDir, flag: Option<&AtomicU32>) -> u64 {
        self.wait.arm_park(dir, flag)
    }

    #[inline]
    pub(crate) fn disarm_park(&self, dir: ParkDir, flag: Option<&AtomicU32>) {
        self.wait.disarm_park(dir, flag, &self.rung);
    }

    #[inline]
    pub fn drain_if_rung(&self) -> Result<(), ShmError> {
        let sock = raw_socket(&self.ctrl);
        self.wait
            .drain_if_rung(&self.rung, || drain_wakes_raw(sock, &self.rung))
    }

    #[inline]
    pub(crate) fn wait_blocking_since(
        &self,
        timeout: Option<Duration>,
        start_epoch: u64,
    ) -> Result<bool, ShmError> {
        let sock = raw_socket(&self.ctrl);
        self.wait.wait_blocking_since(
            start_epoch,
            timeout,
            |rem| {
                let revents = poll_socket(sock, POLLRDNORM | POLLHUP | POLLERR, rem)?;
                if revents == 0 {
                    Ok(PollEvent::Timeout)
                } else if revents & (POLLHUP | POLLERR) != 0 && revents & POLLRDNORM == 0 {
                    Ok(PollEvent::HupOnly)
                } else {
                    Ok(PollEvent::Readable)
                }
            },
            || drain_wakes_raw(sock, &self.rung),
        )
    }

    #[inline]
    pub(crate) fn try_enter_ext_uncontended(&self) -> Option<ExtPollerGuard<'_, WinExtWaker>> {
        self.wait.try_enter_ext_uncontended()
    }

    #[inline]
    pub(crate) fn enter_ext(&self, waker: Option<WinExtWaker>) -> ExtPollerGuard<'_, WinExtWaker> {
        self.wait.enter_ext(waker)
    }

    #[inline]
    pub(crate) fn drain_wakes_ext(
        &self,
        my_waker_id: Option<u64>,
        hup_only: bool,
    ) -> Result<bool, ShmError> {
        let sock = raw_socket(&self.ctrl);
        self.wait
            .drain_wakes_ext(my_waker_id, hup_only, || drain_wakes_raw(sock, &self.rung))
    }

    #[inline]
    pub(crate) fn notify_local(&self) {
        self.wait.notify_local();
    }

    pub fn shutdown(&self) {
        // SAFETY: shuts down write half on our open control socket.
        let _ = unsafe { ws_shutdown(raw_socket(&self.ctrl), SD_SEND) };
    }
}
