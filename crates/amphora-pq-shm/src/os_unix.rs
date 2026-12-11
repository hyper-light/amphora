//! Unix (macOS & Linux) sealed shared-memory validation, `SCM_RIGHTS` handshake, and doorbell
//! socket operations matching `vendor/hyper-raft/crates/hyper-rt/src/shm/os.rs`.
#![cfg(unix)]
#![allow(unsafe_code)]

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use crate::layout::{HANDSHAKE_BYTES, ShmError, decode_handshake};
#[cfg(test)]
use crate::layout::{encode_handshake, validate_capacity};
use crate::mapping::Mapping;
use crate::real_unix;
use crate::wait_mux::{ExtPollerGuard, ExtWakerSignal, ParkDir, PollEvent, WaitMux};

/// Shape: one cache line of 1-byte doorbells drained per `recv(MSG_DONTWAIT)`.
const BELLS: usize = 64;

fn os_err(call: &'static str, code: Option<i32>) -> ShmError {
    ShmError::Os { call, code }
}

fn last_os(call: &'static str) -> ShmError {
    os_err(call, std::io::Error::last_os_error().raw_os_error())
}

/// Returns `(st_dev, st_ino)` for `fd` via `fstat(2)` so forked children can distinguish an
/// inherited SHM doorbell descriptor from a freshly opened descriptor that reused the same fd.
pub fn fd_dev_ino(fd: RawFd) -> Option<(u64, u64)> {
    // SAFETY: zeroed `libc::stat` filled by `fstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is queried without modifying it.
    if unsafe { libc::fstat(fd, &raw mut st) } != 0 {
        return None;
    }
    #[cfg(target_os = "macos")]
    let dev = u64::try_from(st.st_dev).ok()?;
    #[cfg(not(target_os = "macos"))]
    let dev = st.st_dev;
    Some((dev, st.st_ino))
}

/// Validates that an auto-discovered `.shm` socket path is a real Unix domain socket (never a
/// symlink) owned by the calling effective user (`geteuid()`).
pub fn validate_discovered_socket_owner(path: &Path) -> Result<(), ShmError> {
    let bytes = path.as_os_str().as_bytes();
    let c_path = std::ffi::CString::new(bytes).map_err(|_| os_err("lstat", Some(libc::EINVAL)))?;
    // SAFETY: zeroed `libc::stat` filled by `lstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is NUL-terminated and `&raw mut st` is live.
    if unsafe { libc::lstat(c_path.as_ptr(), &raw mut st) } != 0 {
        return Err(last_os("lstat"));
    }
    if (st.st_mode & libc::S_IFMT) != libc::S_IFSOCK {
        return Err(os_err("socket_type_check", Some(libc::EPERM)));
    }
    // SAFETY: `geteuid(2)` is always safe.
    let euid = unsafe { libc::geteuid() };
    if st.st_uid != euid {
        return Err(os_err("socket_owner_mismatch", Some(libc::EACCES)));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn linux_pid_listens_tcp_port(pid: libc::pid_t, port: u16) -> bool {
    use std::collections::HashSet;
    use std::fs;

    use crate::discovery::{parse_proc_net_tcp_listen_inode, parse_proc_socket_link_inode};

    if pid <= 0 || port == 0 {
        return false;
    }
    let mut inodes = HashSet::new();
    let fd_dir = format!("/proc/{pid}/fd");
    let Ok(entries) = fs::read_dir(fd_dir) else {
        return false;
    };
    // Bound fd directory scan to `65536` entries per `CLAUDE.md §2`.
    for entry in entries.take(65_536).flatten() {
        if let Ok(target) = fs::read_link(entry.path())
            && let Some(s) = target.to_str()
            && let Some(ino) = parse_proc_socket_link_inode(s)
        {
            inodes.insert(ino);
        }
    }
    if inodes.is_empty() {
        return false;
    }
    for (table, is_v6) in [("/proc/net/tcp", false), ("/proc/net/tcp6", true)] {
        if let Ok(contents) = fs::read_to_string(table) {
            for line in contents.lines().skip(1) {
                if let Some(ino) = parse_proc_net_tcp_listen_inode(line, port, is_v6)
                    && inodes.contains(&ino)
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Verifies connected peer effective UID equals `geteuid()` and, when `expected_tcp_port` is
/// `Some(port)` (ambient loopback discovery), verifies the peer PID owns a TCP LISTEN socket on
/// `port`. Fails closed if peer credentials or listener ownership cannot be proven.
pub fn verify_connected_peer_identity(
    ctrl_fd: RawFd,
    expected_tcp_port: Option<u16>,
) -> Result<(), ShmError> {
    // SAFETY: `geteuid(2)` is always safe.
    let euid = unsafe { libc::geteuid() };

    #[cfg(target_os = "macos")]
    {
        let mut peer_euid: libc::uid_t = 0;
        let mut peer_egid: libc::gid_t = 0;
        // SAFETY: `ctrl_fd` is a connected `AF_UNIX` socket; out-params are live.
        if unsafe { libc::getpeereid(ctrl_fd, &raw mut peer_euid, &raw mut peer_egid) } != 0 {
            return Err(last_os("getpeereid"));
        }
        if peer_euid != euid {
            return Err(os_err("peer_uid_mismatch", Some(libc::EACCES)));
        }
        if let Some(port) = expected_tcp_port {
            let mut peer_pid: libc::pid_t = 0;
            let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::pid_t>())
                .unwrap_or(libc::socklen_t::MAX);
            // XNU `<sys/un.h>`: `SOL_LOCAL = 0`, `LOCAL_PEERPID = 0x002`.
            const SOL_LOCAL: libc::c_int = 0;
            const LOCAL_PEERPID: libc::c_int = 0x002;
            // SAFETY: querying `LOCAL_PEERPID` into live `peer_pid`.
            if unsafe {
                real_unix::getsockopt(
                    ctrl_fd,
                    SOL_LOCAL,
                    LOCAL_PEERPID,
                    (&raw mut peer_pid).cast::<libc::c_void>(),
                    &raw mut len,
                )
            } != 0
            {
                return Err(last_os("getsockopt(LOCAL_PEERPID)"));
            }
            if !real_unix::macos_pid_listens_tcp_port(peer_pid, port) {
                return Err(os_err("peer_tcp_port_mismatch", Some(libc::EACCES)));
            }
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    {
        // SAFETY: zeroed `libc::ucred` filled by `SO_PEERCRED`.
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::ucred>())
            .unwrap_or(libc::socklen_t::MAX);
        // SAFETY: querying `SO_PEERCRED` into live `cred`.
        if unsafe {
            real_unix::getsockopt(
                ctrl_fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut cred).cast::<libc::c_void>(),
                &raw mut len,
            )
        } != 0
        {
            return Err(last_os("getsockopt(SO_PEERCRED)"));
        }
        if cred.uid != euid {
            return Err(os_err("peer_uid_mismatch", Some(libc::EACCES)));
        }
        if let Some(port) = expected_tcp_port
            && !linux_pid_listens_tcp_port(cred.pid, port)
        {
            return Err(os_err("peer_tcp_port_mismatch", Some(libc::EACCES)));
        }
        Ok(())
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (ctrl_fd, euid, expected_tcp_port);
        Err(os_err("verify_peer_identity", Some(libc::EOPNOTSUPP)))
    }
}

/// Validates that a received shared-memory fd cannot be shrunk/truncated by an untrusted peer and
/// has `st_size >= expected_bytes`.
pub fn validate_sealed_fd(fd: RawFd, expected_bytes: usize) -> Result<(), ShmError> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `F_GET_SEALS` queries kernel seal bits on `fd` with no memory access.
        let seals = unsafe { real_unix::fcntl_0(fd, libc::F_GET_SEALS) };
        if seals < 0 || (seals & libc::F_SEAL_SHRINK) == 0 {
            return Err(ShmError::UnsealedMapping);
        }
    }

    // SAFETY: zeroed `libc::stat` is a valid out-parameter filled by `fstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is open and `&raw mut st` is live.
    if unsafe { libc::fstat(fd, &raw mut st) } != 0 {
        return Err(last_os("fstat"));
    }
    let actual = usize::try_from(st.st_size).unwrap_or(0);
    if actual < expected_bytes {
        return Err(ShmError::TruncatedMapping {
            expected: expected_bytes,
            actual,
        });
    }

    #[cfg(target_os = "macos")]
    {
        // XNU POSIX `shm_open` descriptors have no `S_IFMT` bits, `st_dev == 0`, `st_ino == 0`,
        // and refuse every post-sizing `ftruncate` with `EINVAL`.
        if (st.st_mode & libc::S_IFMT) != 0 || st.st_dev != 0 || st.st_ino != 0 {
            return Err(ShmError::UnsealedMapping);
        }
        // SAFETY: probing `ftruncate` at current `st_size` cannot shrink data; XNU rejects with
        // `EINVAL`, proving kernel-enforced size immutability.
        let rc = unsafe { libc::ftruncate(fd, st.st_size) };
        let err = std::io::Error::last_os_error().raw_os_error();
        if rc == 0 || err != Some(libc::EINVAL) {
            return Err(ShmError::UnsealedMapping);
        }
    }

    Ok(())
}

/// Helper conversions between `usize` and platform `msghdr.msg_controllen` / `cmsghdr.cmsg_len`
/// (`usize` on Linux glibc; `socklen_t` / `u32` on Linux musl and macOS).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[inline]
const fn cmsg_len_to_usize(len: usize) -> usize {
    len
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
#[inline]
fn cmsg_len_to_usize(len: libc::socklen_t) -> usize {
    usize::try_from(len).unwrap_or(0)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[inline]
const fn usize_to_cmsg_len(len: usize) -> usize {
    len
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
#[inline]
fn usize_to_cmsg_len(len: usize) -> libc::socklen_t {
    libc::socklen_t::try_from(len).unwrap_or(0)
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
#[inline]
fn u32_to_cmsg_len(len: u32) -> usize {
    usize::try_from(len).unwrap_or(0)
}

#[cfg(all(test, not(all(target_os = "linux", target_env = "gnu"))))]
#[inline]
const fn u32_to_cmsg_len(len: u32) -> libc::socklen_t {
    len
}

/// Maps a validated sealed shared-memory fd read/write shared for `len` bytes.
///
/// Works identically across 4 KiB, 16 KiB, and 64 KiB OS page kernels (`offset = 0` is aligned on
/// every page size, and the kernel rounds the mapping length up to its runtime `PAGE_SIZE`).
fn mmap_shared(fd: RawFd, len: usize) -> Result<Mapping, ShmError> {
    // SAFETY: `fd` was verified sealed/immutable with `st_size >= len`; `MAP_SHARED` maps
    // `[0..len)` into fresh page-aligned virtual memory owned by `Mapping`.
    let raw = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            0,
        )
    };
    if raw == libc::MAP_FAILED {
        return Err(last_os("mmap"));
    }
    let Some(ptr) = NonNull::new(raw.cast::<u8>()) else {
        return Err(os_err("mmap", None));
    };
    if ptr.as_ptr().align_offset(std::mem::align_of::<u64>()) != 0 {
        // SAFETY: unmapping a misaligned region before returning an error.
        let _ = unsafe { libc::munmap(ptr.as_ptr().cast::<libc::c_void>(), len) };
        return Err(os_err("mmap", Some(libc::EINVAL)));
    }
    // SAFETY: `ptr` is a valid page-aligned `MAP_SHARED` mapping of `len` bytes on a sealed fd.
    Ok(unsafe { Mapping::from_unix_mmap(ptr, len) })
}

fn prepare_ctrl_fd(fd: RawFd) -> Result<(), ShmError> {
    // SAFETY: setting `FD_CLOEXEC` on our newly created socket fd.
    if unsafe { real_unix::fcntl_int(fd, libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
        return Err(last_os("fcntl(F_SETFD)"));
    }
    // SAFETY: reading flags on our socket fd.
    let flags = unsafe { real_unix::fcntl_0(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(last_os("fcntl(F_GETFL)"));
    }
    // SAFETY: setting `O_NONBLOCK` on our socket fd.
    if unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } != 0 {
        return Err(last_os("fcntl(F_SETFL)"));
    }
    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    {
        let one: libc::c_int = 1;
        let len = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>())
            .unwrap_or(libc::socklen_t::MAX);
        // SAFETY: `&one` is a live `c_int` of size `len`; `fd` is our open socket.
        let rc = unsafe {
            real_unix::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&raw const one).cast::<libc::c_void>(),
                len,
            )
        };
        if rc != 0 {
            return Err(last_os("setsockopt(SO_NOSIGPIPE)"));
        }
    }
    Ok(())
}

fn build_sockaddr_un(path: &Path) -> Result<(libc::sockaddr_un, libc::socklen_t), ShmError> {
    let bytes = path.as_os_str().as_bytes();
    // SAFETY: zeroed `sockaddr_un` is valid before setting `sun_family` and `sun_path`.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    addr.sun_family = libc::sa_family_t::try_from(libc::AF_UNIX).unwrap_or(1);
    let cap = addr.sun_path.len();
    if bytes.is_empty() || bytes.len() >= cap {
        return Err(os_err("sockaddr_un", Some(libc::ENAMETOOLONG)));
    }
    for (slot, &b) in addr.sun_path.iter_mut().zip(bytes.iter()) {
        *slot = libc::c_char::from_ne_bytes([b]);
    }
    let offset = std::mem::offset_of!(libc::sockaddr_un, sun_path);
    let total = offset
        .checked_add(bytes.len())
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| os_err("sockaddr_un", Some(libc::ENAMETOOLONG)))?;
    let socklen = libc::socklen_t::try_from(total)
        .map_err(|_| os_err("sockaddr_un", Some(libc::ENAMETOOLONG)))?;
    Ok((addr, socklen))
}

fn timeout_to_poll_ms(timeout: Option<Duration>) -> libc::c_int {
    match timeout {
        None => -1,
        Some(dur) => {
            let ms = dur.as_millis();
            if ms == 0 && !dur.is_zero() {
                1
            } else {
                libc::c_int::try_from(ms).unwrap_or(libc::c_int::MAX)
            }
        }
    }
}

/// Polls `raw` using the non-interposed OS `poll(2)`, recomputing remaining timeout on `EINTR`.
pub fn poll_one_fd(raw: RawFd, events: i16, timeout: Option<Duration>) -> Result<i16, ShmError> {
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    let mut remaining = timeout;
    loop {
        let mut pfd = libc::pollfd {
            fd: raw,
            events,
            revents: 0,
        };
        let ms = timeout_to_poll_ms(remaining);
        // SAFETY: `&raw mut pfd` is a valid 1-element `pollfd` slice.
        let rc = unsafe { real_unix::poll(&raw mut pfd, 1, ms) };
        if rc < 0 {
            let code = std::io::Error::last_os_error().raw_os_error();
            if code == Some(libc::EINTR) {
                if let Some(end) = deadline {
                    let now = Instant::now();
                    if now >= end {
                        return Ok(0);
                    }
                    remaining = Some(end.saturating_duration_since(now));
                }
                continue;
            }
            return Err(os_err("poll", code));
        }
        return Ok(if rc == 0 { 0 } else { pfd.revents });
    }
}

fn check_socket_error(fd: RawFd, call: &'static str) -> Result<(), ShmError> {
    let mut err: libc::c_int = 0;
    let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>())
        .unwrap_or(libc::socklen_t::MAX);
    // SAFETY: `&raw mut err` and `&raw mut len` are live out-parameters for `SO_ERROR`.
    if unsafe {
        real_unix::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            (&raw mut err).cast::<libc::c_void>(),
            &raw mut len,
        )
    } != 0
    {
        return Err(last_os("getsockopt(SO_ERROR)"));
    }
    if err != 0 {
        return Err(os_err(call, Some(err)));
    }
    Ok(())
}

/// Connects a non-blocking `AF_UNIX` control socket to `path` using non-interposed syscalls.
pub fn connect_ctrl_blocking(path: &Path, timeout: Option<Duration>) -> Result<OwnedFd, ShmError> {
    let (addr, addrlen) = build_sockaddr_un(path)?;
    // SAFETY: creating a plain `AF_UNIX` `SOCK_STREAM` socket.
    let raw = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if raw < 0 {
        return Err(last_os("socket(AF_UNIX)"));
    }
    // SAFETY: `raw` is a fresh open fd owned exclusively here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    prepare_ctrl_fd(fd.as_raw_fd())?;

    // SAFETY: `&addr` is a valid initialized `sockaddr_un` of `addrlen` bytes.
    let rc = unsafe {
        real_unix::connect(
            fd.as_raw_fd(),
            (&raw const addr).cast::<libc::sockaddr>(),
            addrlen,
        )
    };
    if rc != 0 {
        let code = std::io::Error::last_os_error().raw_os_error();
        if code == Some(libc::EINPROGRESS) || code == Some(libc::EINTR) {
            let revents = poll_one_fd(fd.as_raw_fd(), libc::POLLOUT, timeout)?;
            if revents == 0 {
                return Err(ShmError::WouldBlock);
            }
            check_socket_error(fd.as_raw_fd(), "connect(AF_UNIX)")?;
        } else {
            return Err(os_err("connect(AF_UNIX)", code));
        }
    }
    Ok(fd)
}

enum RecvStep {
    NeedMore,
    Progressed,
}

fn recv_handshake_step(
    ctrl_fd: RawFd,
    payload: &mut [u8; HANDSHAKE_BYTES],
    read_total: &mut usize,
    received_fd: &mut Option<OwnedFd>,
) -> Result<RecvStep, ShmError> {
    // SAFETY: `CMSG_SPACE` is a pure size calculation.
    let cmsg_space = usize::try_from(unsafe {
        libc::CMSG_SPACE(u32::try_from(std::mem::size_of::<RawFd>()).unwrap_or(4))
    })
    .unwrap_or(64);
    let cmsg_words = cmsg_space.div_ceil(std::mem::size_of::<usize>()).max(1);
    let mut cmsg_buf = vec![0usize; cmsg_words];
    let cmsg_byte_len = cmsg_buf.len().saturating_mul(std::mem::size_of::<usize>());

    #[cfg(target_os = "linux")]
    let recv_flags = libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let recv_flags = 0;

    let Some(rem) = payload.get_mut(*read_total..) else {
        return Ok(RecvStep::Progressed);
    };
    let mut iov = libc::iovec {
        iov_base: rem.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: rem.len(),
    };
    // SAFETY: zeroed `msghdr` is valid before populating fields.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = usize_to_cmsg_len(cmsg_byte_len);

    // SAFETY: `ctrl_fd` is open, `msg` points to live stack `iov` and aligned `cmsg_buf`.
    let n = unsafe { real_unix::recvmsg(ctrl_fd, &raw mut msg, recv_flags) };
    if n < 0 {
        let code = std::io::Error::last_os_error().raw_os_error();
        if code == Some(libc::EAGAIN) || code == Some(libc::EWOULDBLOCK) {
            return Ok(RecvStep::NeedMore);
        }
        if code == Some(libc::EINTR) {
            return Ok(RecvStep::Progressed);
        }
        if code == Some(libc::ECONNRESET) || code == Some(libc::EPIPE) {
            return Err(ShmError::PeerDisconnected);
        }
        return Err(os_err("recvmsg", code));
    }
    if n == 0 {
        return Err(ShmError::PeerDisconnected);
    }

    let truncated = (msg.msg_flags & libc::MSG_CTRUNC) != 0;
    // SAFETY: traversing kernel-populated control messages inside `msg` via POSIX macros.
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&raw const msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let hdr_len = usize::try_from(libc::CMSG_LEN(0)).unwrap_or(0);
                let cmsg_len = cmsg_len_to_usize((*cmsg).cmsg_len);
                let data_bytes = cmsg_len.saturating_sub(hdr_len);
                let fd_count = data_bytes
                    .checked_div(std::mem::size_of::<RawFd>())
                    .unwrap_or(0);
                let data_ptr = libc::CMSG_DATA(cmsg);
                for i in 0..fd_count {
                    let mut raw_fd: RawFd = -1;
                    let offset = i.saturating_mul(std::mem::size_of::<RawFd>());
                    std::ptr::copy_nonoverlapping(
                        data_ptr.add(offset),
                        (&raw mut raw_fd).cast::<u8>(),
                        std::mem::size_of::<RawFd>(),
                    );
                    if raw_fd >= 0 {
                        let owned = OwnedFd::from_raw_fd(raw_fd);
                        #[cfg(not(target_os = "linux"))]
                        {
                            let _ = real_unix::fcntl_int(
                                owned.as_raw_fd(),
                                libc::F_SETFD,
                                libc::FD_CLOEXEC,
                            );
                        }
                        if !truncated && received_fd.is_none() {
                            *received_fd = Some(owned);
                        } else {
                            drop(owned);
                            return Err(ShmError::InvalidHeader);
                        }
                    }
                }
            }
            cmsg = libc::CMSG_NXTHDR(&raw const msg, cmsg);
        }
    }
    if truncated {
        return Err(ShmError::InvalidHeader);
    }
    let got = usize::try_from(n).map_err(|_| ShmError::InvalidHeader)?;
    *read_total = read_total.saturating_add(got);
    Ok(RecvStep::Progressed)
}

fn finalize_handshake(
    payload: &[u8; HANDSHAKE_BYTES],
    received_fd: Option<OwnedFd>,
) -> Result<(Mapping, usize), ShmError> {
    let (ring_bytes, total_bytes) = decode_handshake(payload)?;
    let Some(shm_fd) = received_fd else {
        return Err(ShmError::InvalidHeader);
    };
    validate_sealed_fd(shm_fd.as_raw_fd(), total_bytes)?;
    let mapping = mmap_shared(shm_fd.as_raw_fd(), total_bytes)?;
    drop(shm_fd);
    Ok((mapping, ring_bytes))
}

/// Non-blocking incremental `HRTSHM01` client handshake driven by caller's `poll` / `select` /
/// `kevent` / `epoll` loop so `O_NONBLOCK` `connect()` honors arbitrary `connect_timeout` values.
pub struct NonBlockingHandshake {
    ctrl: Option<OwnedFd>,
    ctrl_connecting: bool,
    verify_peer_uid: bool,
    expected_tcp_port: Option<u16>,
    payload: [u8; HANDSHAKE_BYTES],
    read_total: usize,
    received_fd: Option<OwnedFd>,
}

impl NonBlockingHandshake {
    /// Initiates a non-blocking `AF_UNIX` control-socket connect to `path`.
    pub fn start(
        path: &Path,
        verify_owner: bool,
        expected_tcp_port: Option<u16>,
    ) -> Result<Self, ShmError> {
        if verify_owner {
            validate_discovered_socket_owner(path)?;
        }
        let (addr, addrlen) = build_sockaddr_un(path)?;
        // SAFETY: creating a plain `AF_UNIX` `SOCK_STREAM` socket.
        let raw = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        if raw < 0 {
            return Err(last_os("socket(AF_UNIX)"));
        }
        // SAFETY: `raw` is a fresh open fd owned exclusively here.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        prepare_ctrl_fd(fd.as_raw_fd())?;

        // SAFETY: `&addr` is a valid initialized `sockaddr_un` of `addrlen` bytes.
        let rc = unsafe {
            real_unix::connect(
                fd.as_raw_fd(),
                (&raw const addr).cast::<libc::sockaddr>(),
                addrlen,
            )
        };
        let mut ctrl_connecting = false;
        if rc != 0 {
            let code = std::io::Error::last_os_error().raw_os_error();
            if code == Some(libc::EINPROGRESS) || code == Some(libc::EINTR) {
                ctrl_connecting = true;
            } else {
                return Err(os_err("connect(AF_UNIX)", code));
            }
        } else if verify_owner || expected_tcp_port.is_some() {
            verify_connected_peer_identity(fd.as_raw_fd(), expected_tcp_port)?;
        }

        Ok(Self {
            ctrl: Some(fd),
            ctrl_connecting,
            verify_peer_uid: verify_owner || expected_tcp_port.is_some(),
            expected_tcp_port,
            payload: [0u8; HANDSHAKE_BYTES],
            read_total: 0,
            received_fd: None,
        })
    }

    #[inline]
    pub fn ctrl_fd(&self) -> Option<RawFd> {
        self.ctrl.as_ref().map(AsRawFd::as_raw_fd)
    }

    #[inline]
    pub const fn is_ctrl_connecting(&self) -> bool {
        self.ctrl_connecting
    }

    /// Advances the handshake without blocking. Returns:
    /// - `Ok(Some((mapping, ctrl, ring_bytes)))` once the sealed SHM mapping is ready
    /// - `Ok(None)` when waiting for the server to finish accepting/sending the handshake
    /// - `Err(e)` if the peer closed or failed validation
    pub fn poll_step(&mut self) -> Result<Option<(Mapping, OwnedFd, usize)>, ShmError> {
        let Some(ctrl_fd) = self.ctrl_fd() else {
            return Err(ShmError::PeerDisconnected);
        };
        if self.ctrl_connecting {
            let rev = poll_one_fd(ctrl_fd, libc::POLLOUT, Some(Duration::ZERO))?;
            if rev == 0 {
                return Ok(None);
            }
            check_socket_error(ctrl_fd, "connect(AF_UNIX)")?;
            if self.verify_peer_uid {
                verify_connected_peer_identity(ctrl_fd, self.expected_tcp_port)?;
            }
            self.ctrl_connecting = false;
        }
        while self.read_total < HANDSHAKE_BYTES {
            match recv_handshake_step(
                ctrl_fd,
                &mut self.payload,
                &mut self.read_total,
                &mut self.received_fd,
            )? {
                RecvStep::NeedMore => return Ok(None),
                RecvStep::Progressed => {}
            }
        }
        let (mapping, ring_bytes) = finalize_handshake(&self.payload, self.received_fd.take())?;
        let Some(ctrl) = self.ctrl.take() else {
            return Err(ShmError::PeerDisconnected);
        };
        Ok(Some((mapping, ctrl, ring_bytes)))
    }
}

/// Receives the 16-byte `HRTSHM01` handshake + 1 `SCM_RIGHTS` sealed SHM descriptor, validates
/// seal & size BEFORE `mmap`, and returns `(mapping, ctrl, ring_bytes)`.
pub fn client_handshake(
    ctrl: OwnedFd,
    timeout: Option<Duration>,
) -> Result<(Mapping, OwnedFd, usize), ShmError> {
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    let mut payload = [0u8; HANDSHAKE_BYTES];
    let mut read_total = 0usize;
    let mut received_fd: Option<OwnedFd> = None;

    while read_total < payload.len() {
        match recv_handshake_step(
            ctrl.as_raw_fd(),
            &mut payload,
            &mut read_total,
            &mut received_fd,
        )? {
            RecvStep::Progressed => {}
            RecvStep::NeedMore => {
                let rem_timeout = match deadline {
                    None => None,
                    Some(end) => {
                        let now = Instant::now();
                        if now >= end {
                            return Err(ShmError::WouldBlock);
                        }
                        Some(end.saturating_duration_since(now))
                    }
                };
                let revents = poll_one_fd(
                    ctrl.as_raw_fd(),
                    libc::POLLIN | libc::POLLHUP | libc::POLLERR,
                    rem_timeout,
                )?;
                if revents == 0 {
                    return Err(ShmError::WouldBlock);
                }
                if revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    && revents & libc::POLLIN == 0
                {
                    return Err(ShmError::PeerDisconnected);
                }
            }
        }
    }

    let (mapping, ring_bytes) = finalize_handshake(&payload, received_fd)?;
    Ok((mapping, ctrl, ring_bytes))
}

/// Rings the peer's doorbell by sending 1 byte non-blockingly on `ctrl_fd`.
#[inline]
pub fn wake_raw(ctrl_fd: RawFd) {
    let byte = [1u8; 1];
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;
    // SAFETY: `ctrl_fd` is an open control socket; `byte` is 1 readable byte.
    let _ = unsafe { real_unix::send(ctrl_fd, byte.as_ptr().cast::<libc::c_void>(), 1, flags) };
}

/// Non-blocking OS wakeup target for a concurrently parked Unix external multiplexer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnixExtWaker {
    #[cfg(target_os = "macos")]
    Kqueue {
        kq: RawFd,
        wake_id: u64,
        use_64: bool,
    },
    #[cfg(target_os = "linux")]
    EventFd(RawFd),
    #[cfg(not(target_os = "linux"))]
    PipeWrite(RawFd),
}

impl ExtWakerSignal for UnixExtWaker {
    fn signal(self) {
        match self {
            #[cfg(target_os = "macos")]
            Self::Kqueue {
                kq,
                wake_id,
                use_64,
            } => {
                let zero = libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                };
                if use_64 {
                    let ev = libc::kevent64_s {
                        ident: wake_id,
                        filter: libc::EVFILT_USER,
                        flags: 0,
                        fflags: libc::NOTE_TRIGGER,
                        data: 0,
                        udata: 0,
                        ext: [0, 0],
                    };
                    // SAFETY: submits a single non-blocking `EVFILT_USER` trigger to live `kq`.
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
                        ident: usize::try_from(wake_id).unwrap_or(0),
                        filter: libc::EVFILT_USER,
                        flags: 0,
                        fflags: libc::NOTE_TRIGGER,
                        data: 0,
                        udata: std::ptr::null_mut(),
                    };
                    // SAFETY: submits a single non-blocking `EVFILT_USER` trigger to live `kq`.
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
            #[cfg(target_os = "linux")]
            Self::EventFd(fd) => {
                let one = 1u64.to_ne_bytes();
                // SAFETY: non-blocking 8-byte write to live `EFD_NONBLOCK` `eventfd`.
                let _ =
                    unsafe { real_unix::write(fd, one.as_ptr().cast::<libc::c_void>(), one.len()) };
            }
            #[cfg(not(target_os = "linux"))]
            Self::PipeWrite(fd) => {
                let byte = [1u8; 1];
                // SAFETY: non-blocking 1-byte write to live `O_NONBLOCK` pipe write end.
                let _ = unsafe {
                    real_unix::write(fd, byte.as_ptr().cast::<libc::c_void>(), byte.len())
                };
            }
        }
    }
}

/// On-demand local wake descriptor allocated ONLY when a multi-fd `poll`/`select` collides with
/// an already-parked poller on the same SHM connection, closed immediately when the wait ends.
pub(crate) struct LocalWakeFd {
    read_fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    write_fd: OwnedFd,
}

impl LocalWakeFd {
    pub(crate) fn new() -> Result<Self, ShmError> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: creates a non-blocking close-on-exec Linux `eventfd`.
            let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            if raw < 0 {
                return Err(last_os("eventfd"));
            }
            // SAFETY: fresh open descriptor exclusively owned here.
            let read_fd = unsafe { OwnedFd::from_raw_fd(raw) };
            Ok(Self { read_fd })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let mut fds = [-1 as RawFd; 2];
            // SAFETY: `fds` is a live 2-element `c_int` array populated by `pipe(2)`.
            if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
                return Err(last_os("pipe"));
            }
            // SAFETY: both descriptors were newly created by `pipe(2)`.
            let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
            // SAFETY: both descriptors were newly created by `pipe(2)`.
            let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
            for fd in [read_fd.as_raw_fd(), write_fd.as_raw_fd()] {
                // SAFETY: setting `FD_CLOEXEC` on our private wake pipe end.
                if unsafe { real_unix::fcntl_int(fd, libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
                    return Err(last_os("fcntl(F_SETFD)"));
                }
                // SAFETY: reading flags on our private wake pipe end.
                let fl = unsafe { real_unix::fcntl_0(fd, libc::F_GETFL) };
                if fl < 0 {
                    return Err(last_os("fcntl(F_GETFL)"));
                }
                // SAFETY: setting `O_NONBLOCK` on our private wake pipe end.
                if unsafe { real_unix::fcntl_int(fd, libc::F_SETFL, fl | libc::O_NONBLOCK) } != 0 {
                    return Err(last_os("fcntl(F_SETFL)"));
                }
            }
            Ok(Self { read_fd, write_fd })
        }
    }

    #[inline]
    pub(crate) fn read_fd(&self) -> RawFd {
        self.read_fd.as_raw_fd()
    }

    #[inline]
    pub(crate) fn waker(&self) -> UnixExtWaker {
        #[cfg(target_os = "linux")]
        {
            UnixExtWaker::EventFd(self.read_fd.as_raw_fd())
        }
        #[cfg(not(target_os = "linux"))]
        {
            UnixExtWaker::PipeWrite(self.write_fd.as_raw_fd())
        }
    }
}

/// Drains pending doorbell bytes non-blockingly from `ctrl_fd`. Returns `Err(PeerDisconnected)` on
/// EOF or hard socket error.
fn drain_wakes_raw(ctrl_fd: RawFd, rung: &AtomicU32) -> Result<usize, ShmError> {
    let mut total = 0usize;
    let mut bells = [0u8; BELLS];
    loop {
        // SAFETY: `bells` is a live writable stack buffer; `ctrl_fd` is open.
        let n = unsafe {
            real_unix::recv(
                ctrl_fd,
                bells.as_mut_ptr().cast::<libc::c_void>(),
                bells.len(),
                libc::MSG_DONTWAIT,
            )
        };
        match usize::try_from(n) {
            Ok(0) => return Err(ShmError::PeerDisconnected),
            Ok(got) => {
                total = total.saturating_add(got);
                if got < bells.len() {
                    break;
                }
            }
            Err(_) => {
                let err = std::io::Error::last_os_error().raw_os_error();
                if err == Some(libc::EAGAIN) || err == Some(libc::EWOULDBLOCK) {
                    break;
                }
                if err == Some(libc::EINTR) {
                    continue;
                }
                return Err(ShmError::PeerDisconnected);
            }
        }
    }
    rung.store(0, Ordering::Relaxed);
    Ok(total)
}

/// Shuts down the write half of `ctrl_fd` so a parked peer sees EOF promptly.
pub fn shutdown_write_raw(ctrl_fd: RawFd) {
    // SAFETY: shuts down write half on our open control socket.
    let _ = unsafe { real_unix::shutdown(ctrl_fd, libc::SHUT_WR) };
}

/// Controls ownership of the Unix doorbell fd (owned in standalone `ShmClient` / C API; borrowed
/// from the process fd table in the `dup2`-based interposer so `close(fd)` closes it once) and
/// coordinates concurrent local waiters so no doorbell wake is ever stolen.
#[derive(Debug)]
pub struct WakeChannel {
    fd: RawFd,
    owned: bool,
    pub rung: AtomicU32,
    wait: WaitMux<UnixExtWaker>,
}

impl WakeChannel {
    #[must_use]
    pub fn from_owned(fd: OwnedFd) -> Self {
        let raw = std::os::fd::IntoRawFd::into_raw_fd(fd);
        Self {
            fd: raw,
            owned: true,
            rung: AtomicU32::new(0),
            wait: WaitMux::new(),
        }
    }

    /// Creates a `WakeChannel` whose fd lifetime is managed externally by the process fd table.
    #[must_use]
    pub fn from_borrowed(fd: RawFd) -> Self {
        Self {
            fd,
            owned: false,
            rung: AtomicU32::new(0),
            wait: WaitMux::new(),
        }
    }

    #[inline]
    #[must_use]
    pub const fn raw_fd(&self) -> RawFd {
        self.fd
    }

    #[inline]
    pub fn wake_on(&self, fd: RawFd) {
        wake_raw(fd);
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
    pub fn drain_if_rung(&self, fd: RawFd) -> Result<(), ShmError> {
        self.wait
            .drain_if_rung(&self.rung, || drain_wakes_raw(fd, &self.rung))
    }

    #[inline]
    pub(crate) fn wait_blocking_since(
        &self,
        fd: RawFd,
        timeout: Option<Duration>,
        start_epoch: u64,
    ) -> Result<bool, ShmError> {
        let events = libc::POLLIN | libc::POLLHUP | libc::POLLERR;
        self.wait.wait_blocking_since(
            start_epoch,
            timeout,
            |rem| {
                let revents = poll_one_fd(fd, events, rem)?;
                if revents == 0 {
                    Ok(PollEvent::Timeout)
                } else if revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    && revents & libc::POLLIN == 0
                {
                    Ok(PollEvent::HupOnly)
                } else {
                    Ok(PollEvent::Readable)
                }
            },
            || drain_wakes_raw(fd, &self.rung),
        )
    }

    #[inline]
    pub(crate) fn try_enter_ext_uncontended(&self) -> Option<ExtPollerGuard<'_, UnixExtWaker>> {
        self.wait.try_enter_ext_uncontended()
    }

    #[inline]
    pub(crate) fn enter_ext(
        &self,
        waker: Option<UnixExtWaker>,
    ) -> ExtPollerGuard<'_, UnixExtWaker> {
        self.wait.enter_ext(waker)
    }

    #[inline]
    pub(crate) fn drain_wakes_ext(
        &self,
        fd: RawFd,
        my_waker_id: Option<u64>,
        hup_only: bool,
    ) -> Result<bool, ShmError> {
        self.wait
            .drain_wakes_ext(my_waker_id, hup_only, || drain_wakes_raw(fd, &self.rung))
    }

    #[inline]
    pub(crate) fn notify_local(&self) {
        self.wait.notify_local();
    }

    #[inline]
    pub fn shutdown_on(&self, fd: RawFd) {
        shutdown_write_raw(fd);
    }
}

impl Drop for WakeChannel {
    fn drop(&mut self) {
        if self.owned && self.fd >= 0 {
            // SAFETY: `self.owned` guarantees `self.fd` is uniquely owned here and closed once.
            let _ = unsafe { real_unix::close(self.fd) };
            self.fd = -1;
        }
    }
}

/// Test/in-process helpers for creating sealed SHM pairs and a local `HRTSHM01` test listener.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    fn create_sealed_shm(total_bytes: usize) -> Result<(OwnedFd, Mapping), ShmError> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: static NUL-terminated name with sealable memfd flags.
            let raw = unsafe {
                libc::memfd_create(
                    c"amphora_pq_shm_test".as_ptr(),
                    libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
                )
            };
            if raw < 0 {
                return Err(last_os("memfd_create"));
            }
            // SAFETY: fresh non-negative fd from `memfd_create`.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let size = libc::off_t::try_from(total_bytes).map_err(|_| ShmError::BadCapacity {
                requested: total_bytes,
            })?;
            // SAFETY: sizing our new memfd.
            if unsafe { libc::ftruncate(fd.as_raw_fd(), size) } != 0 {
                return Err(last_os("ftruncate"));
            }
            let seals = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
            // SAFETY: sealing our exclusively owned memfd.
            if unsafe { real_unix::fcntl_int(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
                return Err(last_os("fcntl(F_ADD_SEALS)"));
            }
            let mapping = mmap_shared(fd.as_raw_fd(), total_bytes)?;
            Ok((fd, mapping))
        }

        #[cfg(target_os = "macos")]
        {
            use std::sync::atomic::AtomicU64;
            static SEQ: AtomicU64 = AtomicU64::new(1);
            let pid = std::process::id();
            let size = libc::off_t::try_from(total_bytes).map_err(|_| ShmError::BadCapacity {
                requested: total_bytes,
            })?;
            for _ in 0..16u32 {
                let seq = SEQ.fetch_add(1, Ordering::Relaxed);
                let name_str = format!("/apq{pid:x}_{seq:x}");
                let Ok(name) = std::ffi::CString::new(name_str) else {
                    return Err(os_err("shm_open", None));
                };
                // SAFETY: NUL-terminated POSIX SHM name with `O_CREAT | O_EXCL | O_RDWR`.
                let raw = unsafe {
                    libc::shm_open(
                        name.as_ptr(),
                        libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                        libc::c_uint::from(0o600u16),
                    )
                };
                if raw < 0 {
                    if std::io::Error::last_os_error().raw_os_error() == Some(libc::EEXIST) {
                        continue;
                    }
                    return Err(last_os("shm_open"));
                }
                // SAFETY: unlink immediately so zero namespace residue survives crashes.
                unsafe { libc::shm_unlink(name.as_ptr()) };
                // SAFETY: fresh fd from `shm_open`.
                let fd = unsafe { OwnedFd::from_raw_fd(raw) };
                // SAFETY: set `FD_CLOEXEC`.
                if unsafe { real_unix::fcntl_int(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) }
                    != 0
                {
                    return Err(last_os("fcntl(F_SETFD)"));
                }
                // SAFETY: size POSIX SHM once; XNU locks its size permanently afterward.
                if unsafe { libc::ftruncate(fd.as_raw_fd(), size) } != 0 {
                    return Err(last_os("ftruncate"));
                }
                let mapping = mmap_shared(fd.as_raw_fd(), total_bytes)?;
                return Ok((fd, mapping));
            }
            Err(os_err("shm_open", Some(libc::EEXIST)))
        }
    }

    pub type EndpointParts = (Mapping, WakeChannel);
    pub type PairParts = (EndpointParts, EndpointParts);

    pub fn create_pair(
        ring_bytes: usize,
        init_header: impl FnOnce(&Mapping),
    ) -> Result<PairParts, ShmError> {
        let total_bytes = validate_capacity(ring_bytes)?;
        let (shm_fd, map_a) = create_sealed_shm(total_bytes)?;
        init_header(&map_a);
        validate_sealed_fd(shm_fd.as_raw_fd(), total_bytes)?;
        let map_b = mmap_shared(shm_fd.as_raw_fd(), total_bytes)?;
        drop(shm_fd);

        let mut fds = [-1 as RawFd; 2];
        // SAFETY: `fds` is a live 2-element `c_int` array populated by `socketpair`.
        if unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) } != 0 {
            return Err(last_os("socketpair"));
        }
        // SAFETY: both fds were newly created by `socketpair`.
        let ctrl_a = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        // SAFETY: both fds were newly created by `socketpair`.
        let ctrl_b = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        prepare_ctrl_fd(ctrl_a.as_raw_fd())?;
        prepare_ctrl_fd(ctrl_b.as_raw_fd())?;
        Ok((
            (map_a, WakeChannel::from_owned(ctrl_a)),
            (map_b, WakeChannel::from_owned(ctrl_b)),
        ))
    }

    pub fn send_server_handshake(
        ctrl: &OwnedFd,
        ring_bytes: usize,
        init_header: impl FnOnce(&Mapping),
    ) -> Result<Mapping, ShmError> {
        let total_bytes = validate_capacity(ring_bytes)?;
        let (shm_fd, mapping) = create_sealed_shm(total_bytes)?;
        init_header(&mapping);
        let payload = encode_handshake(ring_bytes)?;

        // SAFETY: `CMSG_SPACE` is a pure size calculation.
        let cmsg_space = usize::try_from(unsafe {
            libc::CMSG_SPACE(u32::try_from(std::mem::size_of::<RawFd>()).unwrap_or(4))
        })
        .unwrap_or(64);
        let cmsg_words = cmsg_space.div_ceil(std::mem::size_of::<usize>()).max(1);
        let mut cmsg_buf = vec![0usize; cmsg_words];
        let cmsg_byte_len = cmsg_buf.len().saturating_mul(std::mem::size_of::<usize>());

        let mut iov = libc::iovec {
            iov_base: payload.as_ptr().cast_mut().cast::<libc::c_void>(),
            iov_len: payload.len(),
        };
        // SAFETY: constructing standard `SCM_RIGHTS` control message in aligned `cmsg_buf`.
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &raw mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cmsg_buf.as_mut_ptr().cast::<libc::c_void>();
        msg.msg_controllen = usize_to_cmsg_len(cmsg_byte_len);
        // SAFETY: writing single `RawFd` into `CMSG_DATA` of first control header.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&raw const msg);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            let len = libc::CMSG_LEN(u32::try_from(std::mem::size_of::<RawFd>()).unwrap_or(4));
            (*cmsg).cmsg_len = u32_to_cmsg_len(len);
            let raw_shm = shm_fd.as_raw_fd();
            std::ptr::copy_nonoverlapping(
                (&raw const raw_shm).cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                std::mem::size_of::<RawFd>(),
            );
        }
        // SAFETY: sending 16-byte handshake + 1 `SCM_RIGHTS` fd over `ctrl`.
        let sent = unsafe { real_unix::sendmsg(ctrl.as_raw_fd(), &raw const msg, 0) };
        if sent != isize::try_from(payload.len()).unwrap_or(-1) {
            return Err(last_os("sendmsg"));
        }
        Ok(mapping)
    }

    pub fn bind_listener(path: &Path) -> Result<OwnedFd, ShmError> {
        let (addr, addrlen) = build_sockaddr_un(path)?;
        // SAFETY: creating listening `AF_UNIX` socket.
        let raw = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        if raw < 0 {
            return Err(last_os("socket"));
        }
        // SAFETY: fresh owned fd.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: binding `addr`.
        if unsafe { libc::bind(fd.as_raw_fd(), (&raw const addr).cast(), addrlen) } != 0 {
            return Err(last_os("bind"));
        }
        // SAFETY: listening on bound socket.
        if unsafe { libc::listen(fd.as_raw_fd(), 16) } != 0 {
            return Err(last_os("listen"));
        }
        Ok(fd)
    }

    pub fn accept_one(listener: &OwnedFd) -> Result<OwnedFd, ShmError> {
        // SAFETY: accepting one client on our listening socket.
        let raw = unsafe {
            libc::accept(
                listener.as_raw_fd(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if raw < 0 {
            return Err(last_os("accept"));
        }
        // SAFETY: fresh accepted fd.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        prepare_ctrl_fd(fd.as_raw_fd())?;
        Ok(fd)
    }
}
