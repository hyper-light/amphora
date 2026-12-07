//! OS-specific shared-memory mapping, immutability/seal verification, descriptor/name handshake,
//! and cross-process wake primitives for Linux, macOS, and Windows.
//!
//! All `unsafe` for [`crate::shm`] lives in this module; every `unsafe` block carries a `// SAFETY:`
//! justification. Raw `&[u8]` slices over shared memory are never formed or exposed.
#![allow(unsafe_code)]

use std::ptr::NonNull;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};

/// One endpoint's shared mapping paired with its OS wake/liveness channel.
pub(crate) type EndpointParts = (Mapping, WakeChannel);

/// Both endpoints returned by [`create_pair`].
pub(crate) type PairParts = (EndpointParts, EndpointParts);

/// Shared-memory mapping accessed exclusively through atomic loads and stores.
///
/// Never exposes `&[u8]` or `&mut [u8]` over shared memory so concurrent untrusted-peer mutations
/// cannot introduce Rust data-race UB or TOCTOU parsing bugs.
pub(crate) struct Mapping {
    ptr: NonNull<u8>,
    len: usize,
    #[cfg(windows)]
    section: windows_sys::Win32::Foundation::HANDLE,
}

// SAFETY: `Mapping` owns its mapped address range until `Drop` unmaps it, and all reads/writes to
// the mapped memory go exclusively through atomic operations.
unsafe impl Send for Mapping {}
// SAFETY: all reads and writes through `&Mapping` use atomic operations with explicit ordering.
unsafe impl Sync for Mapping {}

impl std::fmt::Debug for Mapping {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mapping").field("len", &self.len).finish()
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            // SAFETY: `self.ptr` and `self.len` come from a successful `mmap` of length `self.len`
            // and are unmapped once here.
            let _ = unsafe { libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len) };
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::CloseHandle;
            use windows_sys::Win32::System::Memory::{MEMORY_MAPPED_VIEW_ADDRESS, UnmapViewOfFile};
            // SAFETY: `self.ptr` is a live view returned by `MapViewOfFile`, unmapped once here.
            unsafe {
                UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                    Value: self.ptr.as_ptr().cast::<core::ffi::c_void>(),
                });
            }
            if !self.section.is_null() {
                // SAFETY: `self.section` is an open file-mapping handle owned by `Mapping`.
                unsafe { CloseHandle(self.section) };
            }
        }
    }
}

impl Mapping {
    /// Returns an aligned `AtomicU64` reference inside the mapping, or `None` if out of bounds or unaligned.
    #[inline]
    pub(crate) fn atomic_u64(&self, offset: usize) -> Option<&AtomicU64> {
        if offset & 7 != 0 {
            return None;
        }
        let end = offset.checked_add(std::mem::size_of::<AtomicU64>())?;
        if end > self.len {
            return None;
        }
        // SAFETY: `offset` is 8-byte aligned, `[offset..end)` lies within our live mapping, and
        // `AtomicU64` has size 8 and alignment 8.
        Some(unsafe { &*self.ptr.as_ptr().add(offset).cast::<AtomicU64>() })
    }

    /// Returns an aligned `AtomicU32` reference inside the mapping, or `None` if out of bounds or unaligned.
    #[inline]
    pub(crate) fn atomic_u32(&self, offset: usize) -> Option<&AtomicU32> {
        if offset & 3 != 0 {
            return None;
        }
        let end = offset.checked_add(std::mem::size_of::<AtomicU32>())?;
        if end > self.len {
            return None;
        }
        // SAFETY: `offset` is 4-byte aligned, `[offset..end)` lies within our live mapping, and
        // `AtomicU32` has size 4 and alignment 4.
        Some(unsafe { &*self.ptr.as_ptr().add(offset).cast::<AtomicU32>() })
    }

    /// Atomically copies `dst.len()` bytes out of shared memory starting at `offset` into caller-owned `dst`.
    /// Uses 64-bit relaxed atomic loads for 8-byte-aligned interior chunks and `AtomicU8` for edges.
    pub(crate) fn copy_from_shm(&self, offset: usize, dst: &mut [u8]) -> bool {
        let Some(end) = offset.checked_add(dst.len()) else {
            return false;
        };
        if end > self.len {
            return false;
        }
        let mut pos = 0usize;
        while pos < dst.len() {
            let shm_off = offset.saturating_add(pos);
            let remaining = dst.len().saturating_sub(pos);
            if shm_off & 7 == 0
                && remaining >= 8
                && let Some(dst_chunk) = dst.get_mut(pos..pos.saturating_add(8))
            {
                // SAFETY: `shm_off` is 8-byte aligned and `shm_off + 8 <= end <= self.len`.
                let word = unsafe { &*self.ptr.as_ptr().add(shm_off).cast::<AtomicU64>() }
                    .load(Ordering::Relaxed);
                dst_chunk.copy_from_slice(&word.to_ne_bytes());
                pos = pos.saturating_add(8);
            } else if let Some(slot) = dst.get_mut(pos) {
                // SAFETY: `shm_off < end <= self.len` and `AtomicU8` has size 1, alignment 1.
                *slot = unsafe { &*self.ptr.as_ptr().add(shm_off).cast::<AtomicU8>() }
                    .load(Ordering::Relaxed);
                pos = pos.saturating_add(1);
            } else {
                return false;
            }
        }
        true
    }

    /// Atomically copies `src` into shared memory starting at `offset`.
    /// Uses 64-bit relaxed atomic stores for 8-byte-aligned interior chunks and `AtomicU8` for edges.
    pub(crate) fn copy_to_shm(&self, offset: usize, src: &[u8]) -> bool {
        let Some(end) = offset.checked_add(src.len()) else {
            return false;
        };
        if end > self.len {
            return false;
        }
        let mut pos = 0usize;
        while pos < src.len() {
            let shm_off = offset.saturating_add(pos);
            let remaining = src.len().saturating_sub(pos);
            if shm_off & 7 == 0
                && remaining >= 8
                && let Some(src_chunk) = src
                    .get(pos..pos.saturating_add(8))
                    .and_then(|s| <[u8; 8]>::try_from(s).ok())
            {
                let word = u64::from_ne_bytes(src_chunk);
                // SAFETY: `shm_off` is 8-byte aligned and `shm_off + 8 <= end <= self.len`.
                unsafe { &*self.ptr.as_ptr().add(shm_off).cast::<AtomicU64>() }
                    .store(word, Ordering::Relaxed);
                pos = pos.saturating_add(8);
            } else if let Some(&byte) = src.get(pos) {
                // SAFETY: `shm_off < end <= self.len` and `AtomicU8` has size 1, alignment 1.
                unsafe { &*self.ptr.as_ptr().add(shm_off).cast::<AtomicU8>() }
                    .store(byte, Ordering::Relaxed);
                pos = pos.saturating_add(1);
            } else {
                return false;
            }
        }
        true
    }
}

#[cfg(unix)]
pub(crate) use unix_imp::*;

#[cfg(unix)]
pub use unix_imp::validate_sealed_fd;

#[cfg(windows)]
pub(crate) use windows_imp::*;

// ============================================================================== Unix

#[cfg(unix)]
mod unix_imp {
    use std::io::{IoSlice, IoSliceMut};
    use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
    use std::path::Path;
    use std::ptr::NonNull;
    use std::time::Duration;

    use rustix::io::Errno;
    use rustix::net::{
        AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
        SendAncillaryMessage, SendFlags, SocketFlags, SocketType, recvmsg, sendmsg, socketpair,
    };

    use super::{Mapping, PairParts};
    use crate::local::PeerIdentity;
    use crate::localsys;
    use crate::shm::layout::{
        HANDSHAKE_BYTES, ShmError, decode_handshake, encode_handshake, validate_capacity,
    };

    fn os_err(call: &'static str, code: Option<i32>) -> ShmError {
        ShmError::Os { call, code }
    }

    fn last_os(call: &'static str) -> ShmError {
        os_err(call, std::io::Error::last_os_error().raw_os_error())
    }

    fn errno_err(call: &'static str, err: Errno) -> ShmError {
        os_err(call, Some(err.raw_os_error()))
    }

    /// Maps `fd` read-write shared for `len` bytes. Caller MUST verify kernel seal/size first.
    fn mmap_shared(fd: BorrowedFd<'_>, len: usize) -> Result<Mapping, ShmError> {
        // SAFETY: `fd` is a verified sealed/immutable shared-memory fd with `st_size >= len`;
        // `MAP_SHARED` maps `[0..len)` into fresh virtual memory owned by `Mapping`.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(last_os("mmap"));
        }
        let Some(ptr) = NonNull::new(raw.cast::<u8>()) else {
            return Err(os_err("mmap", None));
        };
        Ok(Mapping { ptr, len })
    }

    /// Verifies that an untrusted shared-memory file descriptor cannot be shrunk/truncated by a
    /// hostile peer and is at least `expected_bytes` large.
    ///
    /// - **Linux:** requires `F_GET_SEALS` to include `F_SEAL_SHRINK` and `fstat.st_size >= expected_bytes`.
    /// - **macOS:** requires an XNU POSIX `shm_open` object (`st_mode == 0 && st_dev == 0 && st_ino == 0`),
    ///   `st_size >= expected_bytes`, and kernel-confirmed resize refusal (`ftruncate(fd, st_size) == EINVAL`).
    pub fn validate_sealed_fd(fd: BorrowedFd<'_>, expected_bytes: usize) -> Result<(), ShmError> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: `F_GET_SEALS` reads kernel seal flags on the borrowed fd with no memory access.
            let seals = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GET_SEALS) };
            if seals < 0 || (seals & libc::F_SEAL_SHRINK) == 0 {
                return Err(ShmError::UnsealedMapping);
            }
        }

        // SAFETY: zeroed `stat` is a valid out-parameter filled by `fstat`.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is open and `&mut st` is a live `libc::stat`.
        if unsafe { libc::fstat(fd.as_raw_fd(), &raw mut st) } != 0 {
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
            // XNU POSIX shared-memory objects created via `shm_open` carry no S_IFMT file-type bits
            // (`st_mode & S_IFMT == 0`, permission bits only), `st_dev == 0`, `st_ino == 0`, and
            // refuse all subsequent `ftruncate` calls with EINVAL once sized.
            if (st.st_mode & libc::S_IFMT) != 0 || st.st_dev != 0 || st.st_ino != 0 {
                return Err(ShmError::UnsealedMapping);
            }
            // SAFETY: probing `ftruncate` with the object's current `st_size` cannot shrink or corrupt
            // data; XNU `pshm_truncate` rejects every post-sizing truncate with EINVAL, proving kernel
            // immutability against peer truncation.
            let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), st.st_size) };
            let err = std::io::Error::last_os_error().raw_os_error();
            if rc == 0 || err != Some(libc::EINVAL) {
                return Err(ShmError::UnsealedMapping);
            }
        }

        Ok(())
    }

    /// Creates a kernel-sealed/immutable shared-memory object of `total_bytes` and maps it.
    fn create_sealed_shm(total_bytes: usize) -> Result<(OwnedFd, Mapping), ShmError> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: static NUL-terminated name; `MFD_CLOEXEC | MFD_ALLOW_SEALING` creates an
            // anonymous sealable memfd owned by this call.
            let raw = unsafe {
                libc::memfd_create(
                    c"hyper_rt_shm".as_ptr(),
                    libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
                )
            };
            if raw < 0 {
                return Err(last_os("memfd_create"));
            }
            // SAFETY: `raw` is a fresh non-negative fd returned by `memfd_create`.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let size = libc::off_t::try_from(total_bytes).map_err(|_| ShmError::BadCapacity {
                requested: total_bytes,
            })?;
            // SAFETY: `fd` is our newly created memfd.
            if unsafe { libc::ftruncate(fd.as_raw_fd(), size) } != 0 {
                return Err(last_os("ftruncate"));
            }
            let seals = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
            // SAFETY: `fd` was created with `MFD_ALLOW_SEALING` and is exclusively owned here.
            if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
                return Err(last_os("fcntl(F_ADD_SEALS)"));
            }
            let mapping = mmap_shared(fd.as_fd(), total_bytes)?;
            Ok((fd, mapping))
        }

        #[cfg(target_os = "macos")]
        {
            use std::sync::atomic::{AtomicU64, Ordering};
            static SEQ: AtomicU64 = AtomicU64::new(1);
            let pid = std::process::id();
            let size = libc::off_t::try_from(total_bytes).map_err(|_| ShmError::BadCapacity {
                requested: total_bytes,
            })?;
            // Retry on EEXIST in case of pid reuse across runs; bounded at 16 attempts.
            let mut last_err = None;
            for _ in 0..16u32 {
                let seq = SEQ.fetch_add(1, Ordering::Relaxed);
                // XNU `PSHMNAMLEN` is 31 bytes including leading '/': `/h<pid:x>_<seq:x>` <= 20 bytes.
                let name_str = format!("/h{pid:x}_{seq:x}");
                let Ok(name) = std::ffi::CString::new(name_str) else {
                    return Err(os_err("shm_open", None));
                };
                // SAFETY: NUL-terminated name, `O_CREAT | O_EXCL | O_RDWR` with mode 0600 passed as c_uint.
                let raw = unsafe {
                    libc::shm_open(
                        name.as_ptr(),
                        libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                        libc::c_uint::from(0o600u16),
                    )
                };
                if raw < 0 {
                    let code = std::io::Error::last_os_error().raw_os_error();
                    if code == Some(libc::EEXIST) {
                        last_err = code;
                        continue;
                    }
                    return Err(os_err("shm_open", code));
                }
                // Immediately unlink so the object leaves zero namespace residue even on SIGKILL.
                // SAFETY: `name` is the NUL-terminated POSIX SHM name just created.
                unsafe { libc::shm_unlink(name.as_ptr()) };
                // SAFETY: `raw` is a newly created fd returned by `shm_open`.
                let fd = unsafe { OwnedFd::from_raw_fd(raw) };
                // SAFETY: sets FD_CLOEXEC on our newly created fd.
                if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
                    return Err(last_os("fcntl(F_SETFD)"));
                }
                // SAFETY: sizes our new POSIX SHM object once; XNU locks its size permanently after this.
                if unsafe { libc::ftruncate(fd.as_raw_fd(), size) } != 0 {
                    return Err(last_os("ftruncate"));
                }
                let mapping = mmap_shared(fd.as_fd(), total_bytes)?;
                return Ok((fd, mapping));
            }
            Err(os_err("shm_open", last_err))
        }

        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = total_bytes;
            Err(os_err("create_sealed_shm", None))
        }
    }

    /// Event-driven cross-process wake and liveness channel.
    ///
    /// - **Linux:** dedicated `eventfd`s (`tx_efd`, `rx_efd`) for wakes plus paired `AF_UNIX` `ctrl`
    ///   for instant `SIGKILL`/close EOF detection.
    /// - **macOS:** paired non-blocking `AF_UNIX` `ctrl` socket carrying single-byte wake doorbells
    ///   and instant `SIGKILL`/close EOF detection.
    #[derive(Debug)]
    pub(crate) struct WakeChannel {
        ctrl: OwnedFd,
        #[cfg(target_os = "linux")]
        tx_efd: OwnedFd,
        #[cfg(target_os = "linux")]
        rx_efd: OwnedFd,
    }

    fn set_nonblock_cloexec(fd: &OwnedFd) -> Result<(), ShmError> {
        rustix::io::fcntl_setfd(fd, rustix::io::FdFlags::CLOEXEC)
            .map_err(|e| errno_err("fcntl(CLOEXEC)", e))?;
        rustix::io::ioctl_fionbio(fd, true).map_err(|e| errno_err("ioctl(FIONBIO)", e))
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

    fn poll_one_fd(raw: i32, events: i16, timeout: Option<Duration>) -> Result<i16, ShmError> {
        let mut pfd = libc::pollfd {
            fd: raw,
            events,
            revents: 0,
        };
        let ms = timeout_to_poll_ms(timeout);
        loop {
            // SAFETY: `&mut pfd` is a valid single-element `pollfd` array.
            let rc = unsafe { libc::poll(&raw mut pfd, 1, ms) };
            if rc < 0 {
                let code = std::io::Error::last_os_error().raw_os_error();
                if code == Some(libc::EINTR) {
                    continue;
                }
                return Err(os_err("poll", code));
            }
            return Ok(pfd.revents);
        }
    }

    impl WakeChannel {
        /// Sends a non-blocking cross-process wake signal (0% idle spin on receiver).
        pub(crate) fn wake(&self) {
            #[cfg(target_os = "linux")]
            {
                let one = 1u64.to_ne_bytes();
                let _ = rustix::io::write(&self.tx_efd, &one);
            }
            #[cfg(not(target_os = "linux"))]
            {
                let byte = [1u8; 1];
                // SAFETY: `self.ctrl` is an open non-blocking socket; `byte` is 1 readable byte.
                let _ = unsafe {
                    libc::send(
                        self.ctrl.as_raw_fd(),
                        byte.as_ptr().cast::<libc::c_void>(),
                        1,
                        libc::MSG_DONTWAIT,
                    )
                };
            }
        }

        /// Returns `true` if the paired `AF_UNIX` liveness socket shows peer EOF or error.
        #[cfg(target_os = "linux")]
        pub(crate) fn check_disconnected(&self) -> bool {
            let mut peek = [0u8; 1];
            // SAFETY: non-blocking `MSG_PEEK` probe on our open control socket.
            let n = unsafe {
                libc::recv(
                    self.ctrl.as_raw_fd(),
                    peek.as_mut_ptr().cast::<libc::c_void>(),
                    1,
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                )
            };
            if n == 0 {
                return true;
            }
            if n < 0 {
                let code = std::io::Error::last_os_error().raw_os_error();
                return !matches!(code, Some(libc::EAGAIN | libc::EINTR));
            }
            false
        }

        /// Drains pending wake tokens; returns `Err(PeerDisconnected)` if the peer closed/died.
        pub(crate) fn drain_wakes(&self) -> Result<(), ShmError> {
            #[cfg(target_os = "linux")]
            {
                let mut word = [0u8; 8];
                let _ = rustix::io::read(&self.rx_efd, &mut word);
                if self.check_disconnected() {
                    return Err(ShmError::PeerDisconnected);
                }
                Ok(())
            }
            #[cfg(not(target_os = "linux"))]
            {
                let mut buf = [0u8; 64];
                loop {
                    // SAFETY: non-blocking drain of doorbell wake bytes from our open control socket.
                    let n = unsafe {
                        libc::recv(
                            self.ctrl.as_raw_fd(),
                            buf.as_mut_ptr().cast::<libc::c_void>(),
                            buf.len(),
                            libc::MSG_DONTWAIT,
                        )
                    };
                    if n == 0 {
                        return Err(ShmError::PeerDisconnected);
                    }
                    if n < 0 {
                        let code = std::io::Error::last_os_error().raw_os_error();
                        if matches!(code, Some(libc::EAGAIN | libc::EINTR)) {
                            return Ok(());
                        }
                        return Err(ShmError::PeerDisconnected);
                    }
                }
            }
        }

        /// Parks the calling thread in the kernel (`0%` idle CPU) until woken, peer dies, or timeout.
        /// Returns `Ok(true)` if woken, `Ok(false)` on timeout, or `Err(PeerDisconnected)` on EOF/SIGKILL.
        pub(crate) fn wait_blocking(&self, timeout: Option<Duration>) -> Result<bool, ShmError> {
            #[cfg(target_os = "linux")]
            {
                let mut pfds = [
                    libc::pollfd {
                        fd: self.rx_efd.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: self.ctrl.as_raw_fd(),
                        events: libc::POLLIN | libc::POLLHUP | libc::POLLERR,
                        revents: 0,
                    },
                ];
                let ms = timeout_to_poll_ms(timeout);
                let rc = loop {
                    // SAFETY: `pfds` is a live 2-element `pollfd` array of our open fds.
                    let r = unsafe { libc::poll(pfds.as_mut_ptr(), 2, ms) };
                    if r < 0 {
                        let code = std::io::Error::last_os_error().raw_os_error();
                        if code == Some(libc::EINTR) {
                            continue;
                        }
                        return Err(os_err("poll", code));
                    }
                    break r;
                };
                if rc == 0 {
                    return Ok(false);
                }
                self.drain_wakes()?;
                if pfds.get(1).is_some_and(|p| {
                    p.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                }) {
                    return Err(ShmError::PeerDisconnected);
                }
                Ok(true)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let revents = poll_one_fd(
                    self.ctrl.as_raw_fd(),
                    libc::POLLIN | libc::POLLHUP | libc::POLLERR,
                    timeout,
                )?;
                if revents == 0 {
                    return Ok(false);
                }
                self.drain_wakes()?;
                if revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 {
                    return Err(ShmError::PeerDisconnected);
                }
                Ok(true)
            }
        }

        /// Async park on the current `hyper-rt` shard (`0%` idle CPU) until woken or peer dies.
        pub(crate) async fn wait_async(&self) -> Result<(), ShmError> {
            #[cfg(target_os = "linux")]
            {
                let _ = crate::combine::race2(
                    crate::readiness::readable(self.rx_efd.as_raw_fd()),
                    crate::readiness::readable(self.ctrl.as_raw_fd()),
                )
                .await;
                self.drain_wakes()
            }
            #[cfg(not(target_os = "linux"))]
            {
                crate::readiness::readable(self.ctrl.as_raw_fd()).await?;
                self.drain_wakes()
            }
        }

        /// Queries kernel-verified peer credentials (`SO_PEERCRED` / `getpeereid`+`LOCAL_PEERPID`).
        pub(crate) fn peer_identity(&self) -> Result<PeerIdentity, ShmError> {
            localsys::peer(self.ctrl.as_raw_fd()).map_err(ShmError::from)
        }

        /// Shuts down the write half of the control socket so a parked peer sees EOF promptly.
        pub(crate) fn shutdown(&self) {
            let _ = rustix::net::shutdown(&self.ctrl, rustix::net::Shutdown::Write);
        }
    }

    fn send_with_fds(
        ctrl: &OwnedFd,
        payload: &[u8],
        fds: &[BorrowedFd<'_>],
    ) -> Result<(), ShmError> {
        let mut space = [std::mem::MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(3))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        if !control.push(SendAncillaryMessage::ScmRights(fds)) {
            return Err(os_err("sendmsg(cmsg)", None));
        }
        let iov = [IoSlice::new(payload)];
        loop {
            match sendmsg(ctrl, &iov, &mut control, SendFlags::empty()) {
                Ok(n) if n == payload.len() => return Ok(()),
                Ok(_) => return Err(os_err("sendmsg(short)", None)),
                Err(Errno::AGAIN) => {
                    let _ = poll_one_fd(ctrl.as_raw_fd(), libc::POLLOUT, None)?;
                }
                Err(Errno::INTR) => continue,
                Err(Errno::PIPE | Errno::CONNRESET) => return Err(ShmError::PeerDisconnected),
                Err(e) => return Err(errno_err("sendmsg", e)),
            }
        }
    }

    fn recv_with_fds(
        ctrl: &OwnedFd,
        buf: &mut [u8],
        expected_fds: usize,
    ) -> Result<Vec<OwnedFd>, ShmError> {
        let mut space = [std::mem::MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(3))];
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let flags = {
            #[cfg(target_os = "linux")]
            {
                RecvFlags::CMSG_CLOEXEC
            }
            #[cfg(not(target_os = "linux"))]
            {
                RecvFlags::empty()
            }
        };
        let mut iov = [IoSliceMut::new(buf)];
        let received = loop {
            match recvmsg(ctrl, &mut iov, &mut control, flags) {
                Ok(msg) => break msg,
                Err(Errno::AGAIN) => {
                    let revents = poll_one_fd(
                        ctrl.as_raw_fd(),
                        libc::POLLIN | libc::POLLHUP | libc::POLLERR,
                        None,
                    )?;
                    if revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                        && revents & libc::POLLIN == 0
                    {
                        return Err(ShmError::PeerDisconnected);
                    }
                }
                Err(Errno::INTR) => continue,
                Err(Errno::CONNRESET | Errno::PIPE) => return Err(ShmError::PeerDisconnected),
                Err(e) => return Err(errno_err("recvmsg", e)),
            }
        };
        if received.bytes == 0 {
            return Err(ShmError::PeerDisconnected);
        }
        if received.bytes != buf.len() {
            return Err(ShmError::InvalidHeader);
        }
        let mut fds = Vec::new();
        for msg in control.drain() {
            if let RecvAncillaryMessage::ScmRights(iter) = msg {
                for fd in iter {
                    #[cfg(not(target_os = "linux"))]
                    {
                        let _ = rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::CLOEXEC);
                    }
                    fds.push(fd);
                }
            }
        }
        if fds.len() != expected_fds {
            return Err(ShmError::InvalidHeader);
        }
        Ok(fds)
    }

    #[cfg(target_os = "linux")]
    fn make_eventfd() -> Result<OwnedFd, ShmError> {
        rustix::event::eventfd(
            0,
            rustix::event::EventfdFlags::CLOEXEC | rustix::event::EventfdFlags::NONBLOCK,
        )
        .map_err(|e| errno_err("eventfd", e))
    }

    /// Creates both ends of an in-process/forkable pair over `socketpair(AF_UNIX)`.
    pub(crate) fn create_pair(
        ring_bytes: usize,
        init_header: impl FnOnce(&Mapping),
    ) -> Result<PairParts, ShmError> {
        let total_bytes = validate_capacity(ring_bytes)?;
        let (shm_fd, map_a) = create_sealed_shm(total_bytes)?;
        init_header(&map_a);
        validate_sealed_fd(shm_fd.as_fd(), total_bytes)?;
        let map_b = mmap_shared(shm_fd.as_fd(), total_bytes)?;

        let (ctrl_a, ctrl_b) = socketpair(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::empty(),
            None,
        )
        .map_err(|e| errno_err("socketpair", e))?;
        set_nonblock_cloexec(&ctrl_a)?;
        set_nonblock_cloexec(&ctrl_b)?;

        #[cfg(target_os = "linux")]
        let (wake_a, wake_b) = {
            let efd_ab = make_eventfd()?;
            let efd_ba = make_eventfd()?;
            let efd_ab_b = rustix::io::fcntl_dupfd_cloexec(&efd_ab, 0)
                .map_err(|e| errno_err("fcntl(DUPFD_CLOEXEC)", e))?;
            let efd_ba_b = rustix::io::fcntl_dupfd_cloexec(&efd_ba, 0)
                .map_err(|e| errno_err("fcntl(DUPFD_CLOEXEC)", e))?;
            (
                WakeChannel {
                    ctrl: ctrl_a,
                    tx_efd: efd_ab,
                    rx_efd: efd_ba,
                },
                WakeChannel {
                    ctrl: ctrl_b,
                    tx_efd: efd_ba_b,
                    rx_efd: efd_ab_b,
                },
            )
        };
        #[cfg(not(target_os = "linux"))]
        let (wake_a, wake_b) = (WakeChannel { ctrl: ctrl_a }, WakeChannel { ctrl: ctrl_b });

        Ok(((map_a, wake_a), (map_b, wake_b)))
    }

    /// Server-side `AF_UNIX` listener for accepting cross-process [`crate::shm::ShmChannel`] peers.
    #[derive(Debug)]
    pub(crate) struct OsListener {
        fd: OwnedFd,
    }

    impl OsListener {
        pub(crate) fn bind(path: &Path) -> Result<Self, ShmError> {
            let fd = localsys::listen(path, 64)?;
            Ok(Self { fd })
        }

        pub(crate) fn raw_fd(&self) -> i32 {
            self.fd.as_raw_fd()
        }

        pub(crate) fn accept_nonblock(&self) -> Result<Option<OwnedFd>, ShmError> {
            match rustix::net::accept(&self.fd) {
                Ok(fd) => {
                    set_nonblock_cloexec(&fd)?;
                    Ok(Some(fd))
                }
                Err(Errno::AGAIN | Errno::INTR | Errno::CONNABORTED) => Ok(None),
                Err(e) => Err(errno_err("accept(AF_UNIX)", e)),
            }
        }

        pub(crate) fn accept_blocking(&self) -> Result<OwnedFd, ShmError> {
            loop {
                if let Some(fd) = self.accept_nonblock()? {
                    return Ok(fd);
                }
                let _ = poll_one_fd(self.fd.as_raw_fd(), libc::POLLIN, None)?;
            }
        }
    }

    /// Server-side handshake: allocates sealed SHM, initializes header, sends fds over `ctrl`.
    pub(crate) fn server_handshake(
        ctrl: OwnedFd,
        ring_bytes: usize,
        init_header: impl FnOnce(&Mapping),
    ) -> Result<(Mapping, WakeChannel), ShmError> {
        let total_bytes = validate_capacity(ring_bytes)?;
        let (shm_fd, mapping) = create_sealed_shm(total_bytes)?;
        init_header(&mapping);
        let payload = encode_handshake(ring_bytes)?;

        #[cfg(target_os = "linux")]
        {
            let efd_ab = make_eventfd()?;
            let efd_ba = make_eventfd()?;
            // Pass [shm_fd, peer_rx = efd_ab, peer_tx = efd_ba].
            let fds = [shm_fd.as_fd(), efd_ab.as_fd(), efd_ba.as_fd()];
            send_with_fds(&ctrl, &payload, &fds)?;
            Ok((
                mapping,
                WakeChannel {
                    ctrl,
                    tx_efd: efd_ab,
                    rx_efd: efd_ba,
                },
            ))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let fds = [shm_fd.as_fd()];
            send_with_fds(&ctrl, &payload, &fds)?;
            Ok((mapping, WakeChannel { ctrl }))
        }
    }

    /// Connects a non-blocking `AF_UNIX` control socket to `path`.
    pub(crate) fn connect_ctrl_blocking(path: &Path) -> Result<OwnedFd, ShmError> {
        let (fd, started) = localsys::connect(path)?;
        if !matches!(started, crate::netsys::Io::Ready(())) {
            let _ = poll_one_fd(fd.as_raw_fd(), libc::POLLOUT, None)?;
        }
        Ok(fd)
    }

    /// Async connect of a non-blocking `AF_UNIX` control socket to `path`.
    pub(crate) async fn connect_ctrl_async(path: &Path) -> Result<OwnedFd, ShmError> {
        let (fd, started) = localsys::connect(path)?;
        if !matches!(started, crate::netsys::Io::Ready(())) {
            crate::readiness::writable(fd.as_raw_fd()).await?;
        }
        Ok(fd)
    }

    /// Client-side handshake: receives handshake + fds, validates seal/size BEFORE `mmap`, maps SHM.
    pub(crate) fn client_handshake(
        ctrl: OwnedFd,
    ) -> Result<(Mapping, WakeChannel, usize), ShmError> {
        let mut payload = [0u8; HANDSHAKE_BYTES];
        #[cfg(target_os = "linux")]
        let expected_fds = 3usize;
        #[cfg(not(target_os = "linux"))]
        let expected_fds = 1usize;

        let mut fds = recv_with_fds(&ctrl, &mut payload, expected_fds)?;
        let (ring_bytes, total_bytes) = decode_handshake(&payload)?;
        let mut iter = fds.drain(..);
        let Some(shm_fd) = iter.next() else {
            return Err(ShmError::InvalidHeader);
        };
        // CRITICAL: validate kernel seal & size BEFORE calling mmap.
        validate_sealed_fd(shm_fd.as_fd(), total_bytes)?;
        let mapping = mmap_shared(shm_fd.as_fd(), total_bytes)?;

        #[cfg(target_os = "linux")]
        let wake = {
            let Some(rx_efd) = iter.next() else {
                return Err(ShmError::InvalidHeader);
            };
            let Some(tx_efd) = iter.next() else {
                return Err(ShmError::InvalidHeader);
            };
            set_nonblock_cloexec(&rx_efd)?;
            set_nonblock_cloexec(&tx_efd)?;
            WakeChannel {
                ctrl,
                tx_efd,
                rx_efd,
            }
        };
        #[cfg(not(target_os = "linux"))]
        let wake = WakeChannel { ctrl };

        Ok((mapping, wake, ring_bytes))
    }
}

// ============================================================================== Windows

#[cfg(windows)]
mod windows_imp {
    use std::os::windows::io::{AsRawSocket, FromRawSocket, OwnedSocket, RawSocket};
    use std::path::Path;
    use std::ptr::NonNull;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Networking::WinSock::{
        POLLERR, POLLHUP, POLLRDNORM, POLLWRNORM, SD_SEND, SOCKET, SOCKET_ERROR, WSAEWOULDBLOCK,
        WSAGetLastError, WSAPOLLFD, WSAPoll, accept as ws_accept, recv as ws_recv, send as ws_send,
        shutdown as ws_shutdown,
    };
    use windows_sys::Win32::System::Memory::{
        CreateFileMappingW, FILE_MAP_ALL_ACCESS, MEM_MAPPED, MEMORY_BASIC_INFORMATION,
        MapViewOfFile, OpenFileMappingW, PAGE_READWRITE, VirtualQuery,
    };

    use super::{Mapping, PairParts};
    use crate::local::PeerIdentity;
    use crate::localsys;
    use crate::shm::layout::{
        HANDSHAKE_BYTES, ShmError, decode_handshake, encode_handshake, validate_capacity,
    };

    fn os_err(call: &'static str, code: Option<i32>) -> ShmError {
        ShmError::Os { call, code }
    }

    fn last_os(call: &'static str) -> ShmError {
        os_err(call, std::io::Error::last_os_error().raw_os_error())
    }

    fn wsa_last(call: &'static str) -> ShmError {
        // SAFETY: pure read of thread-local Winsock error code.
        let code = unsafe { WSAGetLastError() };
        os_err(call, Some(code))
    }

    fn raw_socket(sock: &OwnedSocket) -> SOCKET {
        SOCKET::try_from(sock.as_raw_socket()).unwrap_or(SOCKET::MAX)
    }

    fn raw_id(sock: &OwnedSocket) -> i32 {
        let low = u32::try_from(sock.as_raw_socket()).unwrap_or(u32::MAX);
        i32::from_ne_bytes(low.to_ne_bytes())
    }

    fn wide_nul(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn create_named_mapping(name: &str, total_bytes: usize) -> Result<Mapping, ShmError> {
        let wide = wide_nul(name);
        let len_u64 = u64::try_from(total_bytes).map_err(|_| ShmError::BadCapacity {
            requested: total_bytes,
        })?;
        let high = u32::try_from(len_u64 >> 32).unwrap_or(0);
        let low = u32::try_from(len_u64 & u64::from(u32::MAX)).unwrap_or(0);
        // SAFETY: pagefile-backed (`INVALID_HANDLE_VALUE`) named section object with valid UTF-16 name;
        // cannot be truncated by a peer because no backing file exists.
        let section = unsafe {
            CreateFileMappingW(
                INVALID_HANDLE_VALUE,
                std::ptr::null(),
                PAGE_READWRITE,
                high,
                low,
                wide.as_ptr(),
            )
        };
        if section.is_null() {
            return Err(last_os("CreateFileMappingW"));
        }
        // SAFETY: `section` is a valid newly created file-mapping handle of size `total_bytes`.
        let view = unsafe { MapViewOfFile(section, FILE_MAP_ALL_ACCESS, 0, 0, total_bytes) };
        let Some(ptr) = NonNull::new(view.Value.cast::<u8>()) else {
            // SAFETY: closing `section` on mapping failure.
            unsafe { CloseHandle(section) };
            return Err(last_os("MapViewOfFile"));
        };
        Ok(Mapping {
            ptr,
            len: total_bytes,
            section,
        })
    }

    fn open_and_verify_mapping(name: &str, expected_bytes: usize) -> Result<Mapping, ShmError> {
        let wide = wide_nul(name);
        // SAFETY: valid NUL-terminated UTF-16 section name.
        let section = unsafe { OpenFileMappingW(FILE_MAP_ALL_ACCESS, 0, wide.as_ptr()) };
        if section.is_null() {
            return Err(last_os("OpenFileMappingW"));
        }
        // SAFETY: `section` is a valid opened mapping handle.
        let view = unsafe { MapViewOfFile(section, FILE_MAP_ALL_ACCESS, 0, 0, expected_bytes) };
        let Some(ptr) = NonNull::new(view.Value.cast::<u8>()) else {
            // SAFETY: closing `section` on failure.
            unsafe { CloseHandle(section) };
            return Err(last_os("MapViewOfFile"));
        };
        let mapping = Mapping {
            ptr,
            len: expected_bytes,
            section,
        };
        // Verify region type and committed size via VirtualQuery.
        // SAFETY: zeroed MEMORY_BASIC_INFORMATION is a valid out-parameter.
        let mut mbi: MEMORY_BASIC_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: `ptr` is our live mapped view and `&mut mbi` has exact size.
        let queried = unsafe {
            VirtualQuery(
                mapping.ptr.as_ptr().cast::<core::ffi::c_void>(),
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
        // SAFETY: `pfd` is a valid single-element WSAPOLLFD array for our open socket.
        let rc = unsafe { WSAPoll(&raw mut pfd, 1, ms) };
        if rc == SOCKET_ERROR {
            return Err(wsa_last("WSAPoll"));
        }
        Ok(pfd.revents)
    }

    fn write_all_ctrl(sock: SOCKET, mut data: &[u8]) -> Result<(), ShmError> {
        while !data.is_empty() {
            let chunk = i32::try_from(data.len()).unwrap_or(i32::MAX);
            // SAFETY: `sock` is open; `data` has at least `chunk` readable bytes.
            let n = unsafe { ws_send(sock, data.as_ptr(), chunk, 0) };
            if n == SOCKET_ERROR {
                // SAFETY: pure thread-local error read.
                let code = unsafe { WSAGetLastError() };
                if code == WSAEWOULDBLOCK {
                    let _ = poll_socket(sock, POLLWRNORM, None)?;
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

    fn read_exact_ctrl(sock: SOCKET, mut buf: &mut [u8]) -> Result<(), ShmError> {
        while !buf.is_empty() {
            let chunk = i32::try_from(buf.len()).unwrap_or(i32::MAX);
            // SAFETY: `sock` is open; `buf` has at least `chunk` writable bytes.
            let n = unsafe { ws_recv(sock, buf.as_mut_ptr(), chunk, 0) };
            if n == 0 {
                return Err(ShmError::PeerDisconnected);
            }
            if n == SOCKET_ERROR {
                // SAFETY: pure thread-local error read.
                let code = unsafe { WSAGetLastError() };
                if code == WSAEWOULDBLOCK {
                    let revents = poll_socket(sock, POLLRDNORM | POLLHUP | POLLERR, None)?;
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

    /// Paired `AF_UNIX` cross-process wake + liveness channel on Windows (NEVER `WaitOnAddress`).
    #[derive(Debug)]
    pub(crate) struct WakeChannel {
        ctrl: OwnedSocket,
    }

    impl WakeChannel {
        pub(crate) fn wake(&self) {
            let byte = [1u8; 1];
            // SAFETY: non-blocking 1-byte doorbell write on our open AF_UNIX socket.
            let _ = unsafe { ws_send(raw_socket(&self.ctrl), byte.as_ptr(), 1, 0) };
        }

        pub(crate) fn drain_wakes(&self) -> Result<(), ShmError> {
            let mut buf = [0u8; 64];
            let len = i32::try_from(buf.len()).unwrap_or(64);
            loop {
                // SAFETY: non-blocking doorbell drain on our open AF_UNIX socket.
                let n = unsafe { ws_recv(raw_socket(&self.ctrl), buf.as_mut_ptr(), len, 0) };
                if n == 0 {
                    return Err(ShmError::PeerDisconnected);
                }
                if n == SOCKET_ERROR {
                    // SAFETY: pure thread-local error read.
                    let code = unsafe { WSAGetLastError() };
                    if code == WSAEWOULDBLOCK {
                        return Ok(());
                    }
                    return Err(ShmError::PeerDisconnected);
                }
            }
        }

        pub(crate) fn wait_blocking(&self, timeout: Option<Duration>) -> Result<bool, ShmError> {
            let revents = poll_socket(
                raw_socket(&self.ctrl),
                POLLRDNORM | POLLHUP | POLLERR,
                timeout,
            )?;
            if revents == 0 {
                return Ok(false);
            }
            self.drain_wakes()?;
            if revents & (POLLHUP | POLLERR) != 0 {
                return Err(ShmError::PeerDisconnected);
            }
            Ok(true)
        }

        pub(crate) async fn wait_async(&self) -> Result<(), ShmError> {
            crate::readiness::readable(raw_id(&self.ctrl)).await?;
            self.drain_wakes()
        }

        pub(crate) fn peer_identity(&self) -> Result<PeerIdentity, ShmError> {
            localsys::peer(raw_socket(&self.ctrl)).map_err(ShmError::from)
        }

        pub(crate) fn shutdown(&self) {
            // SAFETY: shuts down write half on our open control socket.
            let _ = unsafe { ws_shutdown(raw_socket(&self.ctrl), SD_SEND) };
        }
    }

    fn unique_mapping_seq() -> u64 {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        SEQ.fetch_add(1, Ordering::Relaxed)
    }

    fn unique_mapping_name() -> String {
        let pid = std::process::id();
        let seq = unique_mapping_seq();
        format!("Local\\hyper-rt-shm-{pid}-{seq}")
    }

    pub(crate) fn create_pair(
        ring_bytes: usize,
        init_header: impl FnOnce(&Mapping),
    ) -> Result<PairParts, ShmError> {
        let total_bytes = validate_capacity(ring_bytes)?;
        let name = unique_mapping_name();
        let map_a = create_named_mapping(&name, total_bytes)?;
        init_header(&map_a);
        let map_b = open_and_verify_mapping(&name, total_bytes)?;

        let sock_path = std::env::temp_dir().join(format!(
            "hyper-rt-shm-pair-{}-{}.sock",
            std::process::id(),
            unique_mapping_seq()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = OsListener::bind(&sock_path)?;
        let ctrl_b = connect_ctrl_blocking(&sock_path)?;
        let ctrl_a = listener.accept_blocking()?;
        let _ = std::fs::remove_file(&sock_path);
        Ok((
            (map_a, WakeChannel { ctrl: ctrl_a }),
            (map_b, WakeChannel { ctrl: ctrl_b }),
        ))
    }

    #[derive(Debug)]
    pub(crate) struct OsListener {
        sock: OwnedSocket,
    }

    impl OsListener {
        pub(crate) fn bind(path: &Path) -> Result<Self, ShmError> {
            let sock = localsys::listen(path, 64)?;
            Ok(Self { sock })
        }

        pub(crate) fn raw_fd(&self) -> i32 {
            raw_id(&self.sock)
        }

        pub(crate) fn accept_nonblock(&self) -> Result<Option<OwnedSocket>, ShmError> {
            // SAFETY: accepting on our open listening socket with null peer-address out pointers.
            let raw = unsafe {
                ws_accept(
                    raw_socket(&self.sock),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            };
            if raw == windows_sys::Win32::Networking::WinSock::INVALID_SOCKET {
                // SAFETY: pure thread-local error read.
                let code = unsafe { WSAGetLastError() };
                if code == WSAEWOULDBLOCK {
                    return Ok(None);
                }
                return Err(os_err("accept(AF_UNIX)", Some(code)));
            }
            let raw_u64 = RawSocket::try_from(raw).map_err(|_| os_err("accept", None))?;
            // SAFETY: `raw` is a newly accepted socket owned by this call.
            let accepted = unsafe { OwnedSocket::from_raw_socket(raw_u64) };
            let stream = crate::tcpsys::adopt(accepted)?;
            Ok(Some(crate::tcpsys::into_owned(stream)))
        }

        pub(crate) fn accept_blocking(&self) -> Result<OwnedSocket, ShmError> {
            loop {
                if let Some(sock) = self.accept_nonblock()? {
                    return Ok(sock);
                }
                let _ = poll_socket(raw_socket(&self.sock), POLLRDNORM, None)?;
            }
        }
    }

    pub(crate) fn server_handshake(
        ctrl: OwnedSocket,
        ring_bytes: usize,
        init_header: impl FnOnce(&Mapping),
    ) -> Result<(Mapping, WakeChannel), ShmError> {
        let total_bytes = validate_capacity(ring_bytes)?;
        let name = unique_mapping_name();
        let mapping = create_named_mapping(&name, total_bytes)?;
        init_header(&mapping);
        let header = encode_handshake(ring_bytes)?;
        let name_bytes = name.as_bytes();
        let name_len = u16::try_from(name_bytes.len()).map_err(|_| ShmError::InvalidHeader)?;
        let sock = raw_socket(&ctrl);
        write_all_ctrl(sock, &header)?;
        write_all_ctrl(sock, &name_len.to_le_bytes())?;
        write_all_ctrl(sock, name_bytes)?;
        let mut ack = [0u8; 1];
        read_exact_ctrl(sock, &mut ack)?;
        Ok((mapping, WakeChannel { ctrl }))
    }

    pub(crate) fn connect_ctrl_blocking(path: &Path) -> Result<OwnedSocket, ShmError> {
        let (sock, started) = localsys::connect(path)?;
        if !matches!(started, crate::netsys::Io::Ready(())) {
            let _ = poll_socket(raw_socket(&sock), POLLWRNORM, None)?;
        }
        Ok(sock)
    }

    pub(crate) async fn connect_ctrl_async(path: &Path) -> Result<OwnedSocket, ShmError> {
        let (sock, started) = localsys::connect(path)?;
        if !matches!(started, crate::netsys::Io::Ready(())) {
            crate::readiness::writable(raw_id(&sock)).await?;
        }
        Ok(sock)
    }

    pub(crate) fn client_handshake(
        ctrl: OwnedSocket,
    ) -> Result<(Mapping, WakeChannel, usize), ShmError> {
        let sock = raw_socket(&ctrl);
        let mut header = [0u8; HANDSHAKE_BYTES];
        read_exact_ctrl(sock, &mut header)?;
        let (ring_bytes, total_bytes) = decode_handshake(&header)?;
        let mut len_buf = [0u8; 2];
        read_exact_ctrl(sock, &mut len_buf)?;
        let name_len = usize::from(u16::from_le_bytes(len_buf));
        if name_len == 0 || name_len > 256 {
            return Err(ShmError::InvalidHeader);
        }
        let mut name_bytes = vec![0u8; name_len];
        read_exact_ctrl(sock, &mut name_bytes)?;
        let name = std::str::from_utf8(&name_bytes).map_err(|_| ShmError::InvalidHeader)?;
        let mapping = open_and_verify_mapping(name, total_bytes)?;
        write_all_ctrl(sock, &[0xACu8])?;
        Ok((mapping, WakeChannel { ctrl }, ring_bytes))
    }
}
