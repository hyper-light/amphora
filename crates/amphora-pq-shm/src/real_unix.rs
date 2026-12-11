//! Non-interposed ("real") Unix OS syscall dispatchers.
//!
//! - On macOS, `macos_interpose.c` calls libSystem directly (dyld never applies an image's own
//!   `__DATA,__interpose` table to calls originating inside that image).
//! - On Linux (`LD_PRELOAD`, both glibc and musl), each symbol is resolved once via
//!   `dlsym(RTLD_NEXT, ...)` and cached in a `OnceLock` so calling `real_unix::*` from inside our
//!   interposer can never recurse.
#![cfg(unix)]
#![allow(unsafe_code)]

use libc::{
    c_int, c_void, fd_set, iovec, msghdr, nfds_t, pollfd, sigset_t, size_t, sockaddr, socklen_t,
    ssize_t, timespec, timeval,
};

/// Platform `ioctl(2)` request integer type (`c_int` on Linux musl; `c_ulong` on glibc and macOS).
#[cfg(all(target_os = "linux", target_env = "musl"))]
pub type IoctlReq = libc::c_int;
#[cfg(not(all(target_os = "linux", target_env = "musl")))]
pub type IoctlReq = libc::c_ulong;

#[cfg(target_os = "macos")]
mod imp {
    use super::*;

    unsafe extern "C" {
        fn amphora_real_connect(fd: c_int, addr: *const sockaddr, addrlen: socklen_t) -> c_int;
        fn amphora_real_read(fd: c_int, buf: *mut c_void, count: size_t) -> ssize_t;
        fn amphora_real_readv(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t;
        fn amphora_real_recv(fd: c_int, buf: *mut c_void, len: size_t, flags: c_int) -> ssize_t;
        fn amphora_real_recvfrom(
            fd: c_int,
            buf: *mut c_void,
            len: size_t,
            flags: c_int,
            src: *mut sockaddr,
            addrlen: *mut socklen_t,
        ) -> ssize_t;
        fn amphora_real_recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> ssize_t;
        fn amphora_real_write(fd: c_int, buf: *const c_void, count: size_t) -> ssize_t;
        fn amphora_real_send(fd: c_int, buf: *const c_void, len: size_t, flags: c_int) -> ssize_t;
        fn amphora_real_sendto(
            fd: c_int,
            buf: *const c_void,
            len: size_t,
            flags: c_int,
            dest: *const sockaddr,
            addrlen: socklen_t,
        ) -> ssize_t;
        fn amphora_real_sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> ssize_t;
        fn amphora_real_writev(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t;
        fn amphora_real_poll(fds: *mut pollfd, nfds: nfds_t, timeout: c_int) -> c_int;
        fn amphora_real_select(
            nfds: c_int,
            readfds: *mut fd_set,
            writefds: *mut fd_set,
            exceptfds: *mut fd_set,
            timeout: *mut timeval,
        ) -> c_int;
        fn amphora_real_pselect(
            nfds: c_int,
            readfds: *mut fd_set,
            writefds: *mut fd_set,
            exceptfds: *mut fd_set,
            timeout: *const timespec,
            sigmask: *const sigset_t,
        ) -> c_int;
        fn amphora_real_kevent(
            kq: c_int,
            changelist: *const libc::kevent,
            nchanges: c_int,
            eventlist: *mut libc::kevent,
            nevents: c_int,
            timeout: *const timespec,
        ) -> c_int;
        fn amphora_real_kevent64(
            kq: c_int,
            changelist: *const libc::kevent64_s,
            nchanges: c_int,
            eventlist: *mut libc::kevent64_s,
            nevents: c_int,
            flags: libc::c_uint,
            timeout: *const timespec,
        ) -> c_int;
        fn amphora_macos_pid_listens_tcp_port(pid: libc::pid_t, port: u16) -> c_int;
        fn amphora_real_fcntl_0(fd: c_int, cmd: c_int) -> c_int;
        fn amphora_real_fcntl_int(fd: c_int, cmd: c_int, arg: c_int) -> c_int;
        fn amphora_real_ioctl_ptr(fd: c_int, req: IoctlReq, arg: *mut c_void) -> c_int;
        fn amphora_real_getsockopt(
            fd: c_int,
            level: c_int,
            optname: c_int,
            optval: *mut c_void,
            optlen: *mut socklen_t,
        ) -> c_int;
        fn amphora_real_setsockopt(
            fd: c_int,
            level: c_int,
            optname: c_int,
            optval: *const c_void,
            optlen: socklen_t,
        ) -> c_int;
        fn amphora_real_getsockname(
            fd: c_int,
            addr: *mut sockaddr,
            addrlen: *mut socklen_t,
        ) -> c_int;
        fn amphora_real_getpeername(
            fd: c_int,
            addr: *mut sockaddr,
            addrlen: *mut socklen_t,
        ) -> c_int;
        fn amphora_real_shutdown(fd: c_int, how: c_int) -> c_int;
        fn amphora_real_close(fd: c_int) -> c_int;
        fn amphora_real_dup(fd: c_int) -> c_int;
        fn amphora_real_dup2(oldfd: c_int, newfd: c_int) -> c_int;
    }

    pub unsafe fn connect(fd: c_int, addr: *const sockaddr, addrlen: socklen_t) -> c_int {
        // SAFETY: caller upholds `connect(2)` pointer invariants.
        unsafe { amphora_real_connect(fd, addr, addrlen) }
    }
    pub unsafe fn read(fd: c_int, buf: *mut c_void, count: size_t) -> ssize_t {
        // SAFETY: caller upholds `read(2)` buffer invariants.
        unsafe { amphora_real_read(fd, buf, count) }
    }
    pub unsafe fn readv(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t {
        // SAFETY: caller upholds `readv(2)` invariants.
        unsafe { amphora_real_readv(fd, iov, iovcnt) }
    }
    pub unsafe fn recv(fd: c_int, buf: *mut c_void, len: size_t, flags: c_int) -> ssize_t {
        // SAFETY: caller upholds `recv(2)` buffer invariants.
        unsafe { amphora_real_recv(fd, buf, len, flags) }
    }
    pub unsafe fn recvfrom(
        fd: c_int,
        buf: *mut c_void,
        len: size_t,
        flags: c_int,
        src: *mut sockaddr,
        addrlen: *mut socklen_t,
    ) -> ssize_t {
        // SAFETY: caller upholds `recvfrom(2)` invariants.
        unsafe { amphora_real_recvfrom(fd, buf, len, flags, src, addrlen) }
    }
    pub unsafe fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> ssize_t {
        // SAFETY: caller upholds `recvmsg(2)` invariants.
        unsafe { amphora_real_recvmsg(fd, msg, flags) }
    }
    pub unsafe fn write(fd: c_int, buf: *const c_void, count: size_t) -> ssize_t {
        // SAFETY: caller upholds `write(2)` buffer invariants.
        unsafe { amphora_real_write(fd, buf, count) }
    }
    pub unsafe fn send(fd: c_int, buf: *const c_void, len: size_t, flags: c_int) -> ssize_t {
        // SAFETY: caller upholds `send(2)` buffer invariants.
        unsafe { amphora_real_send(fd, buf, len, flags) }
    }
    pub unsafe fn sendto(
        fd: c_int,
        buf: *const c_void,
        len: size_t,
        flags: c_int,
        dest: *const sockaddr,
        addrlen: socklen_t,
    ) -> ssize_t {
        // SAFETY: caller upholds `sendto(2)` invariants.
        unsafe { amphora_real_sendto(fd, buf, len, flags, dest, addrlen) }
    }
    pub unsafe fn sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> ssize_t {
        // SAFETY: caller upholds `sendmsg(2)` invariants.
        unsafe { amphora_real_sendmsg(fd, msg, flags) }
    }
    pub unsafe fn writev(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t {
        // SAFETY: caller upholds `writev(2)` invariants.
        unsafe { amphora_real_writev(fd, iov, iovcnt) }
    }
    pub unsafe fn poll(fds: *mut pollfd, nfds: nfds_t, timeout: c_int) -> c_int {
        // SAFETY: caller upholds `poll(2)` invariants.
        unsafe { amphora_real_poll(fds, nfds, timeout) }
    }
    pub unsafe fn select(
        nfds: c_int,
        readfds: *mut fd_set,
        writefds: *mut fd_set,
        exceptfds: *mut fd_set,
        timeout: *mut timeval,
    ) -> c_int {
        // SAFETY: caller upholds `select(2)` invariants.
        unsafe { amphora_real_select(nfds, readfds, writefds, exceptfds, timeout) }
    }
    pub unsafe fn pselect(
        nfds: c_int,
        readfds: *mut fd_set,
        writefds: *mut fd_set,
        exceptfds: *mut fd_set,
        timeout: *const timespec,
        sigmask: *const sigset_t,
    ) -> c_int {
        // SAFETY: caller upholds `pselect(2)` invariants.
        unsafe { amphora_real_pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask) }
    }
    pub unsafe fn kevent(
        kq: c_int,
        changelist: *const libc::kevent,
        nchanges: c_int,
        eventlist: *mut libc::kevent,
        nevents: c_int,
        timeout: *const timespec,
    ) -> c_int {
        // SAFETY: caller upholds `kevent(2)` invariants.
        unsafe { amphora_real_kevent(kq, changelist, nchanges, eventlist, nevents, timeout) }
    }
    pub unsafe fn kevent64(
        kq: c_int,
        changelist: *const libc::kevent64_s,
        nchanges: c_int,
        eventlist: *mut libc::kevent64_s,
        nevents: c_int,
        flags: libc::c_uint,
        timeout: *const timespec,
    ) -> c_int {
        // SAFETY: caller upholds `kevent64(2)` invariants.
        unsafe {
            amphora_real_kevent64(kq, changelist, nchanges, eventlist, nevents, flags, timeout)
        }
    }
    pub fn macos_pid_listens_tcp_port(pid: libc::pid_t, port: u16) -> bool {
        // SAFETY: pure read-only `libproc` inspection of `pid`'s open TCP listen sockets.
        unsafe { amphora_macos_pid_listens_tcp_port(pid, port) != 0 }
    }
    pub unsafe fn fcntl_0(fd: c_int, cmd: c_int) -> c_int {
        // SAFETY: caller upholds `fcntl(2)` command invariants.
        unsafe { amphora_real_fcntl_0(fd, cmd) }
    }
    pub unsafe fn fcntl_int(fd: c_int, cmd: c_int, arg: c_int) -> c_int {
        // SAFETY: caller upholds `fcntl(2)` command invariants.
        unsafe { amphora_real_fcntl_int(fd, cmd, arg) }
    }
    pub unsafe fn ioctl_ptr(fd: c_int, req: IoctlReq, arg: *mut c_void) -> c_int {
        // SAFETY: caller upholds `ioctl(2)` request invariants.
        unsafe { amphora_real_ioctl_ptr(fd, req, arg) }
    }
    pub unsafe fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut socklen_t,
    ) -> c_int {
        // SAFETY: caller upholds `getsockopt(2)` invariants.
        unsafe { amphora_real_getsockopt(fd, level, optname, optval, optlen) }
    }
    pub unsafe fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: socklen_t,
    ) -> c_int {
        // SAFETY: caller upholds `setsockopt(2)` invariants.
        unsafe { amphora_real_setsockopt(fd, level, optname, optval, optlen) }
    }
    pub unsafe fn getsockname(fd: c_int, addr: *mut sockaddr, addrlen: *mut socklen_t) -> c_int {
        // SAFETY: caller upholds `getsockname(2)` invariants.
        unsafe { amphora_real_getsockname(fd, addr, addrlen) }
    }
    pub unsafe fn getpeername(fd: c_int, addr: *mut sockaddr, addrlen: *mut socklen_t) -> c_int {
        // SAFETY: caller upholds `getpeername(2)` invariants.
        unsafe { amphora_real_getpeername(fd, addr, addrlen) }
    }
    pub unsafe fn shutdown(fd: c_int, how: c_int) -> c_int {
        // SAFETY: caller upholds `shutdown(2)` invariants.
        unsafe { amphora_real_shutdown(fd, how) }
    }
    pub unsafe fn close(fd: c_int) -> c_int {
        // SAFETY: caller upholds `close(2)` invariants.
        unsafe { amphora_real_close(fd) }
    }
    pub unsafe fn dup(fd: c_int) -> c_int {
        // SAFETY: caller upholds `dup(2)` invariants.
        unsafe { amphora_real_dup(fd) }
    }
    pub unsafe fn dup2(oldfd: c_int, newfd: c_int) -> c_int {
        // SAFETY: caller upholds `dup2(2)` invariants.
        unsafe { amphora_real_dup2(oldfd, newfd) }
    }
}

#[cfg(not(target_os = "macos"))]
mod imp {
    use std::ffi::CStr;
    use std::sync::OnceLock;

    use super::*;

    fn resolve(name: &'static CStr) -> *mut c_void {
        // SAFETY: `name` is a static NUL-terminated symbol name; `RTLD_NEXT` resolves the next
        // shared object's definition without mutating process memory.
        unsafe { libc::dlsym(libc::RTLD_NEXT, name.as_ptr()) }
    }

    macro_rules! resolve_fn {
        ($sym:expr, $ty:ty) => {{
            static FN: OnceLock<Option<$ty>> = OnceLock::new();
            *FN.get_or_init(|| {
                let ptr = resolve($sym);
                if ptr.is_null() {
                    None
                } else {
                    // SAFETY: `dlsym(RTLD_NEXT, ...)` returned the matching C library symbol with
                    // exact POSIX/Linux signature `$ty`.
                    Some(unsafe { std::mem::transmute::<*mut c_void, $ty>(ptr) })
                }
            })
        }};
    }

    pub unsafe fn connect(fd: c_int, addr: *const sockaddr, addrlen: socklen_t) -> c_int {
        type F = unsafe extern "C" fn(c_int, *const sockaddr, socklen_t) -> c_int;
        match resolve_fn!(c"connect", F) {
            // SAFETY: caller upholds `connect(2)` pointer invariants.
            Some(f) => unsafe { f(fd, addr, addrlen) },
            None => -1,
        }
    }

    pub unsafe fn read(fd: c_int, buf: *mut c_void, count: size_t) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *mut c_void, size_t) -> ssize_t;
        match resolve_fn!(c"read", F) {
            // SAFETY: caller upholds `read(2)` invariants.
            Some(f) => unsafe { f(fd, buf, count) },
            None => -1,
        }
    }

    pub unsafe fn readv(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *const iovec, c_int) -> ssize_t;
        match resolve_fn!(c"readv", F) {
            // SAFETY: caller upholds `readv(2)` invariants.
            Some(f) => unsafe { f(fd, iov, iovcnt) },
            None => -1,
        }
    }

    pub unsafe fn recv(fd: c_int, buf: *mut c_void, len: size_t, flags: c_int) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *mut c_void, size_t, c_int) -> ssize_t;
        match resolve_fn!(c"recv", F) {
            // SAFETY: caller upholds `recv(2)` invariants.
            Some(f) => unsafe { f(fd, buf, len, flags) },
            None => -1,
        }
    }

    pub unsafe fn recvfrom(
        fd: c_int,
        buf: *mut c_void,
        len: size_t,
        flags: c_int,
        src: *mut sockaddr,
        addrlen: *mut socklen_t,
    ) -> ssize_t {
        type F = unsafe extern "C" fn(
            c_int,
            *mut c_void,
            size_t,
            c_int,
            *mut sockaddr,
            *mut socklen_t,
        ) -> ssize_t;
        match resolve_fn!(c"recvfrom", F) {
            // SAFETY: caller upholds `recvfrom(2)` invariants.
            Some(f) => unsafe { f(fd, buf, len, flags, src, addrlen) },
            None => -1,
        }
    }

    pub unsafe fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *mut msghdr, c_int) -> ssize_t;
        match resolve_fn!(c"recvmsg", F) {
            // SAFETY: caller upholds `recvmsg(2)` invariants.
            Some(f) => unsafe { f(fd, msg, flags) },
            None => -1,
        }
    }

    pub unsafe fn write(fd: c_int, buf: *const c_void, count: size_t) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *const c_void, size_t) -> ssize_t;
        match resolve_fn!(c"write", F) {
            // SAFETY: caller upholds `write(2)` invariants.
            Some(f) => unsafe { f(fd, buf, count) },
            None => -1,
        }
    }

    pub unsafe fn send(fd: c_int, buf: *const c_void, len: size_t, flags: c_int) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *const c_void, size_t, c_int) -> ssize_t;
        match resolve_fn!(c"send", F) {
            // SAFETY: caller upholds `send(2)` invariants.
            Some(f) => unsafe { f(fd, buf, len, flags) },
            None => -1,
        }
    }

    pub unsafe fn sendto(
        fd: c_int,
        buf: *const c_void,
        len: size_t,
        flags: c_int,
        dest: *const sockaddr,
        addrlen: socklen_t,
    ) -> ssize_t {
        type F = unsafe extern "C" fn(
            c_int,
            *const c_void,
            size_t,
            c_int,
            *const sockaddr,
            socklen_t,
        ) -> ssize_t;
        match resolve_fn!(c"sendto", F) {
            // SAFETY: caller upholds `sendto(2)` invariants.
            Some(f) => unsafe { f(fd, buf, len, flags, dest, addrlen) },
            None => -1,
        }
    }

    pub unsafe fn sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *const msghdr, c_int) -> ssize_t;
        match resolve_fn!(c"sendmsg", F) {
            // SAFETY: caller upholds `sendmsg(2)` invariants.
            Some(f) => unsafe { f(fd, msg, flags) },
            None => -1,
        }
    }

    pub unsafe fn writev(fd: c_int, iov: *const iovec, iovcnt: c_int) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *const iovec, c_int) -> ssize_t;
        match resolve_fn!(c"writev", F) {
            // SAFETY: caller upholds `writev(2)` invariants.
            Some(f) => unsafe { f(fd, iov, iovcnt) },
            None => -1,
        }
    }

    pub unsafe fn poll(fds: *mut pollfd, nfds: nfds_t, timeout: c_int) -> c_int {
        type F = unsafe extern "C" fn(*mut pollfd, nfds_t, c_int) -> c_int;
        match resolve_fn!(c"poll", F) {
            // SAFETY: caller upholds `poll(2)` invariants.
            Some(f) => unsafe { f(fds, nfds, timeout) },
            None => -1,
        }
    }

    #[cfg(target_os = "linux")]
    pub unsafe fn ppoll(
        fds: *mut pollfd,
        nfds: nfds_t,
        tmo_p: *const timespec,
        sigmask: *const sigset_t,
    ) -> c_int {
        type F =
            unsafe extern "C" fn(*mut pollfd, nfds_t, *const timespec, *const sigset_t) -> c_int;
        match resolve_fn!(c"ppoll", F) {
            // SAFETY: caller upholds `ppoll(2)` invariants.
            Some(f) => unsafe { f(fds, nfds, tmo_p, sigmask) },
            None => -1,
        }
    }

    pub unsafe fn select(
        nfds: c_int,
        readfds: *mut fd_set,
        writefds: *mut fd_set,
        exceptfds: *mut fd_set,
        timeout: *mut timeval,
    ) -> c_int {
        type F = unsafe extern "C" fn(
            c_int,
            *mut fd_set,
            *mut fd_set,
            *mut fd_set,
            *mut timeval,
        ) -> c_int;
        match resolve_fn!(c"select", F) {
            // SAFETY: caller upholds `select(2)` invariants.
            Some(f) => unsafe { f(nfds, readfds, writefds, exceptfds, timeout) },
            None => -1,
        }
    }

    pub unsafe fn pselect(
        nfds: c_int,
        readfds: *mut fd_set,
        writefds: *mut fd_set,
        exceptfds: *mut fd_set,
        timeout: *const timespec,
        sigmask: *const sigset_t,
    ) -> c_int {
        type F = unsafe extern "C" fn(
            c_int,
            *mut fd_set,
            *mut fd_set,
            *mut fd_set,
            *const timespec,
            *const sigset_t,
        ) -> c_int;
        match resolve_fn!(c"pselect", F) {
            // SAFETY: caller upholds `pselect(2)` invariants.
            Some(f) => unsafe { f(nfds, readfds, writefds, exceptfds, timeout, sigmask) },
            None => -1,
        }
    }

    pub unsafe fn fcntl_0(fd: c_int, cmd: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, usize) -> c_int;
        match resolve_fn!(c"fcntl", F) {
            // SAFETY: System V ABI passes 3rd integer arg in register identically for variadic `fcntl`.
            Some(f) => unsafe { f(fd, cmd, 0) },
            None => -1,
        }
    }

    pub unsafe fn fcntl_int(fd: c_int, cmd: c_int, arg: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, c_int) -> c_int;
        match resolve_fn!(c"fcntl", F) {
            // SAFETY: System V ABI passes 3rd integer arg in register identically for variadic `fcntl`.
            Some(f) => unsafe { f(fd, cmd, arg) },
            None => -1,
        }
    }

    pub unsafe fn fcntl_ptr(fd: c_int, cmd: c_int, arg: *mut c_void) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, *mut c_void) -> c_int;
        match resolve_fn!(c"fcntl", F) {
            // SAFETY: System V ABI passes 3rd pointer arg in register identically for variadic `fcntl`.
            Some(f) => unsafe { f(fd, cmd, arg) },
            None => -1,
        }
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub unsafe fn fcntl64_ptr(fd: c_int, cmd: c_int, arg: *mut c_void) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, *mut c_void) -> c_int;
        match resolve_fn!(c"fcntl64", F) {
            // SAFETY: System V ABI passes 3rd pointer arg in register identically for `fcntl64`.
            Some(f) => unsafe { f(fd, cmd, arg) },
            // SAFETY: falls back to `fcntl` if glibc omits `fcntl64`.
            None => unsafe { fcntl_ptr(fd, cmd, arg) },
        }
    }

    pub unsafe fn ioctl_ptr(fd: c_int, req: IoctlReq, arg: *mut c_void) -> c_int {
        type F = unsafe extern "C" fn(c_int, IoctlReq, *mut c_void) -> c_int;
        match resolve_fn!(c"ioctl", F) {
            // SAFETY: System V ABI passes 3rd pointer arg in register identically for variadic `ioctl`.
            Some(f) => unsafe { f(fd, req, arg) },
            None => -1,
        }
    }

    pub unsafe fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut socklen_t,
    ) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, c_int, *mut c_void, *mut socklen_t) -> c_int;
        match resolve_fn!(c"getsockopt", F) {
            // SAFETY: caller upholds `getsockopt(2)` invariants.
            Some(f) => unsafe { f(fd, level, optname, optval, optlen) },
            None => -1,
        }
    }

    pub unsafe fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: socklen_t,
    ) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, c_int, *const c_void, socklen_t) -> c_int;
        match resolve_fn!(c"setsockopt", F) {
            // SAFETY: caller upholds `setsockopt(2)` invariants.
            Some(f) => unsafe { f(fd, level, optname, optval, optlen) },
            None => -1,
        }
    }

    pub unsafe fn getsockname(fd: c_int, addr: *mut sockaddr, addrlen: *mut socklen_t) -> c_int {
        type F = unsafe extern "C" fn(c_int, *mut sockaddr, *mut socklen_t) -> c_int;
        match resolve_fn!(c"getsockname", F) {
            // SAFETY: caller upholds `getsockname(2)` invariants.
            Some(f) => unsafe { f(fd, addr, addrlen) },
            None => -1,
        }
    }

    pub unsafe fn getpeername(fd: c_int, addr: *mut sockaddr, addrlen: *mut socklen_t) -> c_int {
        type F = unsafe extern "C" fn(c_int, *mut sockaddr, *mut socklen_t) -> c_int;
        match resolve_fn!(c"getpeername", F) {
            // SAFETY: caller upholds `getpeername(2)` invariants.
            Some(f) => unsafe { f(fd, addr, addrlen) },
            None => -1,
        }
    }

    pub unsafe fn shutdown(fd: c_int, how: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int) -> c_int;
        match resolve_fn!(c"shutdown", F) {
            // SAFETY: caller upholds `shutdown(2)` invariants.
            Some(f) => unsafe { f(fd, how) },
            None => -1,
        }
    }

    pub unsafe fn close(fd: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int) -> c_int;
        match resolve_fn!(c"close", F) {
            // SAFETY: caller upholds `close(2)` invariants.
            Some(f) => unsafe { f(fd) },
            None => -1,
        }
    }

    pub unsafe fn dup(fd: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int) -> c_int;
        match resolve_fn!(c"dup", F) {
            // SAFETY: caller upholds `dup(2)` invariants.
            Some(f) => unsafe { f(fd) },
            None => -1,
        }
    }

    pub unsafe fn dup2(oldfd: c_int, newfd: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int) -> c_int;
        match resolve_fn!(c"dup2", F) {
            // SAFETY: caller upholds `dup2(2)` invariants.
            Some(f) => unsafe { f(oldfd, newfd) },
            None => -1,
        }
    }

    #[cfg(target_os = "linux")]
    pub unsafe fn dup3(oldfd: c_int, newfd: c_int, flags: c_int) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, c_int) -> c_int;
        match resolve_fn!(c"dup3", F) {
            // SAFETY: caller upholds `dup3(2)` invariants.
            Some(f) => unsafe { f(oldfd, newfd, flags) },
            None => -1,
        }
    }

    #[cfg(target_os = "linux")]
    pub unsafe fn epoll_ctl(
        epfd: c_int,
        op: c_int,
        fd: c_int,
        event: *mut libc::epoll_event,
    ) -> c_int {
        type F = unsafe extern "C" fn(c_int, c_int, c_int, *mut libc::epoll_event) -> c_int;
        match resolve_fn!(c"epoll_ctl", F) {
            // SAFETY: caller upholds `epoll_ctl(2)` invariants.
            Some(f) => unsafe { f(epfd, op, fd, event) },
            None => -1,
        }
    }

    #[cfg(target_os = "linux")]
    pub unsafe fn epoll_wait(
        epfd: c_int,
        events: *mut libc::epoll_event,
        maxevents: c_int,
        timeout: c_int,
    ) -> c_int {
        type F = unsafe extern "C" fn(c_int, *mut libc::epoll_event, c_int, c_int) -> c_int;
        match resolve_fn!(c"epoll_wait", F) {
            // SAFETY: caller upholds `epoll_wait(2)` invariants.
            Some(f) => unsafe { f(epfd, events, maxevents, timeout) },
            None => -1,
        }
    }

    #[cfg(target_os = "linux")]
    pub unsafe fn epoll_pwait(
        epfd: c_int,
        events: *mut libc::epoll_event,
        maxevents: c_int,
        timeout: c_int,
        sigmask: *const sigset_t,
    ) -> c_int {
        type F = unsafe extern "C" fn(
            c_int,
            *mut libc::epoll_event,
            c_int,
            c_int,
            *const sigset_t,
        ) -> c_int;
        match resolve_fn!(c"epoll_pwait", F) {
            // SAFETY: caller upholds `epoll_pwait(2)` invariants.
            Some(f) => unsafe { f(epfd, events, maxevents, timeout, sigmask) },
            None => -1,
        }
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub unsafe fn read_chk(fd: c_int, buf: *mut c_void, nbytes: size_t, buflen: size_t) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *mut c_void, size_t, size_t) -> ssize_t;
        match resolve_fn!(c"__read_chk", F) {
            // SAFETY: caller upholds glibc `__read_chk` invariants.
            Some(f) => unsafe { f(fd, buf, nbytes, buflen) },
            // SAFETY: fallback to real `read`.
            None => unsafe { read(fd, buf, nbytes) },
        }
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub unsafe fn recv_chk(
        fd: c_int,
        buf: *mut c_void,
        len: size_t,
        buflen: size_t,
        flags: c_int,
    ) -> ssize_t {
        type F = unsafe extern "C" fn(c_int, *mut c_void, size_t, size_t, c_int) -> ssize_t;
        match resolve_fn!(c"__recv_chk", F) {
            // SAFETY: caller upholds glibc `__recv_chk` invariants.
            Some(f) => unsafe { f(fd, buf, len, buflen, flags) },
            // SAFETY: fallback to real `recv`.
            None => unsafe { recv(fd, buf, len, flags) },
        }
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub unsafe fn recvfrom_chk(
        fd: c_int,
        buf: *mut c_void,
        len: size_t,
        buflen: size_t,
        flags: c_int,
        src: *mut sockaddr,
        addrlen: *mut socklen_t,
    ) -> ssize_t {
        type F = unsafe extern "C" fn(
            c_int,
            *mut c_void,
            size_t,
            size_t,
            c_int,
            *mut sockaddr,
            *mut socklen_t,
        ) -> ssize_t;
        match resolve_fn!(c"__recvfrom_chk", F) {
            // SAFETY: caller upholds glibc `__recvfrom_chk` invariants.
            Some(f) => unsafe { f(fd, buf, len, buflen, flags, src, addrlen) },
            // SAFETY: fallback to real `recvfrom`.
            None => unsafe { recvfrom(fd, buf, len, flags, src, addrlen) },
        }
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub fn chk_fail() -> ! {
        type F = unsafe extern "C" fn() -> !;
        match resolve_fn!(c"__chk_fail", F) {
            // SAFETY: invokes glibc's canonical `_FORTIFY_SOURCE` buffer-overflow abort handler.
            Some(f) => unsafe { f() },
            None => std::process::abort(),
        }
    }
}

pub use imp::*;
