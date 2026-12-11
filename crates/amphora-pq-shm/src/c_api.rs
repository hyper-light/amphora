//! Cross-platform C ABI exports (`include/amphora_pq_shm.h`).
//!
//! Exports `amphora_shm_connect`, `amphora_shm_send`, `amphora_shm_recv`, `amphora_shm_close`,
//! `amphora_shm_poll_fd`, `amphora_shm_set_nonblocking`, `amphora_shm_has_readable`, and
//! `amphora_shm_interpose_upgrades` cleanly on macOS, Linux, and Windows.
#![allow(unsafe_code)]

use std::ffi::{CStr, c_char, c_int};
use std::path::Path;

use crate::layout::ShmError;
use crate::stream::ShmClient;

/// Opaque C handle owning a [`ShmClient`].
pub struct AmphoraShmConn {
    client: ShmClient,
}

#[cfg(unix)]
fn set_errno(code: c_int) {
    #[cfg(target_os = "macos")]
    // SAFETY: `__error()` returns a valid thread-local `*mut c_int` on macOS.
    unsafe {
        *libc::__error() = code;
    }
    #[cfg(target_os = "linux")]
    // SAFETY: `__errno_location()` returns a valid thread-local `*mut c_int` on Linux.
    unsafe {
        *libc::__errno_location() = code;
    }
}

#[cfg(windows)]
fn set_errno(_code: c_int) {}

fn map_err_to_errno(err: &ShmError) -> c_int {
    #[cfg(unix)]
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
    #[cfg(windows)]
    match err {
        ShmError::WouldBlock => 11,
        ShmError::PeerDisconnected => 32,
        ShmError::Os {
            code: Some(code), ..
        } => *code,
        _ => 5,
    }
}

/// Connects to an Amphora `--pg-shm` rendezvous socket at `path`. Returns null on failure.
///
/// # Safety
/// `path` must be null or point to a valid NUL-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_connect(path: *const c_char) -> *mut AmphoraShmConn {
    if path.is_null() {
        #[cfg(unix)]
        set_errno(libc::EINVAL);
        return std::ptr::null_mut();
    }
    // SAFETY: caller guarantees `path` is a valid NUL-terminated C string.
    let cstr = unsafe { CStr::from_ptr(path) };
    let path_str = match cstr.to_str() {
        Ok(s) => s,
        Err(_) => {
            #[cfg(unix)]
            set_errno(libc::EINVAL);
            return std::ptr::null_mut();
        }
    };
    match ShmClient::connect(Path::new(path_str)) {
        Ok(client) => Box::into_raw(Box::new(AmphoraShmConn { client })),
        Err(err) => {
            set_errno(map_err_to_errno(&err));
            std::ptr::null_mut()
        }
    }
}

/// Sends up to `len` raw wire bytes over `conn`. Returns bytes written or `-1` on error.
///
/// # Safety
/// `conn` must be a live handle from [`amphora_shm_connect`] and `buf` must be readable for `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_send(
    conn: *mut AmphoraShmConn,
    buf: *const u8,
    len: usize,
) -> isize {
    if conn.is_null() || (len > 0 && buf.is_null()) {
        #[cfg(unix)]
        set_errno(libc::EINVAL);
        return -1;
    }
    if len == 0 {
        return 0;
    }
    // SAFETY: caller guarantees `conn` is live and exclusively accessed for this call.
    let handle = unsafe { &mut *conn };
    // SAFETY: caller guarantees `buf` is valid for `len` readable bytes.
    let slice = unsafe { std::slice::from_raw_parts(buf, len) };
    match handle.client.send(slice) {
        Ok(n) => isize::try_from(n).unwrap_or(isize::MAX),
        Err(err) => {
            set_errno(map_err_to_errno(&err));
            -1
        }
    }
}

/// Receives up to `len` raw wire bytes from `conn`. Returns bytes read, `0` on EOF, or `-1` on error.
///
/// # Safety
/// `conn` must be a live handle from [`amphora_shm_connect`] and `buf` must be writable for `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_recv(
    conn: *mut AmphoraShmConn,
    buf: *mut u8,
    len: usize,
) -> isize {
    if conn.is_null() || (len > 0 && buf.is_null()) {
        #[cfg(unix)]
        set_errno(libc::EINVAL);
        return -1;
    }
    if len == 0 {
        return 0;
    }
    // SAFETY: caller guarantees `conn` is live and exclusively accessed for this call.
    let handle = unsafe { &mut *conn };
    // SAFETY: caller guarantees `buf` is valid for `len` writable bytes.
    let slice = unsafe { std::slice::from_raw_parts_mut(buf, len) };
    match handle.client.recv(slice) {
        Ok(n) => isize::try_from(n).unwrap_or(isize::MAX),
        Err(err) => {
            set_errno(map_err_to_errno(&err));
            -1
        }
    }
}

/// Closes and frees `conn`. Passing null is a safe no-op.
///
/// # Safety
/// `conn` must be null or a live handle from [`amphora_shm_connect`] not yet closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_close(conn: *mut AmphoraShmConn) {
    if conn.is_null() {
        return;
    }
    // SAFETY: `conn` was allocated with `Box::into_raw` and is freed exactly once here.
    let mut boxed = unsafe { Box::from_raw(conn) };
    boxed.client.close();
}

/// Returns the underlying OS doorbell fd/socket handle (`-1` if `conn` is null).
///
/// # Safety
/// `conn` must be null or a live handle from [`amphora_shm_connect`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_poll_fd(conn: *const AmphoraShmConn) -> i64 {
    if conn.is_null() {
        return -1;
    }
    // SAFETY: caller guarantees `conn` is live for the duration of this read.
    unsafe { &*conn }.client.poll_raw_handle()
}

/// Sets non-blocking mode (`0` = blocking, non-zero = non-blocking). Returns `0` or `-1` on null.
///
/// # Safety
/// `conn` must be null or a live handle from [`amphora_shm_connect`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_set_nonblocking(
    conn: *mut AmphoraShmConn,
    nonblocking: c_int,
) -> c_int {
    if conn.is_null() {
        #[cfg(unix)]
        set_errno(libc::EINVAL);
        return -1;
    }
    // SAFETY: caller guarantees `conn` is live and exclusively accessed for this call.
    unsafe { &mut *conn }
        .client
        .set_nonblocking(nonblocking != 0);
    0
}

/// Returns `1` if bytes or EOF are immediately readable without blocking, `0` otherwise.
///
/// # Safety
/// `conn` must be null or a live handle from [`amphora_shm_connect`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn amphora_shm_has_readable(conn: *const AmphoraShmConn) -> c_int {
    if conn.is_null() {
        return 0;
    }
    // SAFETY: caller guarantees `conn` is live for the duration of this read.
    c_int::from(unsafe { &*conn }.client.has_readable())
}

/// Returns the cumulative number of local PostgreSQL sockets transparently upgraded to `--pg-shm`
/// by the socket interposer in this process.
#[unsafe(no_mangle)]
pub extern "C" fn amphora_shm_interpose_upgrades() -> u64 {
    #[cfg(unix)]
    {
        crate::interpose::upgrade_count()
    }
    #[cfg(windows)]
    {
        crate::interpose_win::upgrade_count()
    }
    #[cfg(not(any(unix, windows)))]
    {
        0
    }
}
