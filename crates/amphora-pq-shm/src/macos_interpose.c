#ifdef __APPLE__

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <libproc.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/event.h>
#include <sys/ioctl.h>
#include <sys/proc_info.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

/* Rust interposer entry points (defined in src/interpose.rs). */
extern int amphora_interpose_connect(int fd, const struct sockaddr *addr, socklen_t addrlen);
extern ssize_t amphora_interpose_read(int fd, void *buf, size_t count);
extern ssize_t amphora_interpose_readv(int fd, const struct iovec *iov, int iovcnt);
extern ssize_t amphora_interpose_recv(int fd, void *buf, size_t len, int flags);
extern ssize_t amphora_interpose_recvfrom(
    int fd,
    void *buf,
    size_t len,
    int flags,
    struct sockaddr *src_addr,
    socklen_t *addrlen
);
extern ssize_t amphora_interpose_recvmsg(int fd, struct msghdr *msg, int flags);
extern ssize_t amphora_interpose_write(int fd, const void *buf, size_t count);
extern ssize_t amphora_interpose_send(int fd, const void *buf, size_t len, int flags);
extern ssize_t amphora_interpose_sendto(
    int fd,
    const void *buf,
    size_t len,
    int flags,
    const struct sockaddr *dest_addr,
    socklen_t addrlen
);
extern ssize_t amphora_interpose_sendmsg(int fd, const struct msghdr *msg, int flags);
extern ssize_t amphora_interpose_writev(int fd, const struct iovec *iov, int iovcnt);
extern int amphora_interpose_poll(struct pollfd *fds, nfds_t nfds, int timeout);
extern int amphora_interpose_select(
    int nfds,
    fd_set *readfds,
    fd_set *writefds,
    fd_set *exceptfds,
    struct timeval *timeout
);
extern int amphora_interpose_pselect(
    int nfds,
    fd_set *readfds,
    fd_set *writefds,
    fd_set *exceptfds,
    const struct timespec *timeout,
    const sigset_t *sigmask
);
extern int amphora_interpose_kevent(
    int kq,
    const struct kevent *changelist,
    int nchanges,
    struct kevent *eventlist,
    int nevents,
    const struct timespec *timeout
);
extern int amphora_interpose_kevent64(
    int kq,
    const struct kevent64_s *changelist,
    int nchanges,
    struct kevent64_s *eventlist,
    int nevents,
    unsigned int flags,
    const struct timespec *timeout
);
extern int amphora_interpose_fcntl_getfl(int fd);
extern int amphora_interpose_fcntl_setfl(int fd, int flags);
extern int amphora_interpose_fcntl_dupfd(int fd, int cmd, int min_fd);
extern int amphora_interpose_ioctl_fionbio(int fd, int *val);
extern int amphora_interpose_getsockopt(
    int fd,
    int level,
    int optname,
    void *optval,
    socklen_t *optlen
);
extern int amphora_interpose_setsockopt(
    int fd,
    int level,
    int optname,
    const void *optval,
    socklen_t optlen
);
extern int amphora_interpose_getsockname(int fd, struct sockaddr *addr, socklen_t *addrlen);
extern int amphora_interpose_getpeername(int fd, struct sockaddr *addr, socklen_t *addrlen);
extern int amphora_interpose_shutdown(int fd, int how);
extern int amphora_interpose_close(int fd);
extern int amphora_interpose_dup(int oldfd);
extern int amphora_interpose_dup2(int oldfd, int newfd);
extern int amphora_is_shm_fd(int fd);

/* Direct non-interposed libSystem wrappers called by Rust (`src/real_unix.rs`). */
int amphora_real_connect(int fd, const struct sockaddr *addr, socklen_t addrlen) {
    return connect(fd, addr, addrlen);
}
ssize_t amphora_real_read(int fd, void *buf, size_t count) {
    return read(fd, buf, count);
}
ssize_t amphora_real_readv(int fd, const struct iovec *iov, int iovcnt) {
    return readv(fd, iov, iovcnt);
}
ssize_t amphora_real_recv(int fd, void *buf, size_t len, int flags) {
    return recv(fd, buf, len, flags);
}
ssize_t amphora_real_recvfrom(
    int fd,
    void *buf,
    size_t len,
    int flags,
    struct sockaddr *src_addr,
    socklen_t *addrlen
) {
    return recvfrom(fd, buf, len, flags, src_addr, addrlen);
}
ssize_t amphora_real_recvmsg(int fd, struct msghdr *msg, int flags) {
    return recvmsg(fd, msg, flags);
}
ssize_t amphora_real_write(int fd, const void *buf, size_t count) {
    return write(fd, buf, count);
}
ssize_t amphora_real_send(int fd, const void *buf, size_t len, int flags) {
    return send(fd, buf, len, flags);
}
ssize_t amphora_real_sendto(
    int fd,
    const void *buf,
    size_t len,
    int flags,
    const struct sockaddr *dest_addr,
    socklen_t addrlen
) {
    return sendto(fd, buf, len, flags, dest_addr, addrlen);
}
ssize_t amphora_real_sendmsg(int fd, const struct msghdr *msg, int flags) {
    return sendmsg(fd, msg, flags);
}
ssize_t amphora_real_writev(int fd, const struct iovec *iov, int iovcnt) {
    return writev(fd, iov, iovcnt);
}
int amphora_real_poll(struct pollfd *fds, nfds_t nfds, int timeout) {
    return poll(fds, nfds, timeout);
}
int amphora_real_select(
    int nfds,
    fd_set *readfds,
    fd_set *writefds,
    fd_set *exceptfds,
    struct timeval *timeout
) {
    return select(nfds, readfds, writefds, exceptfds, timeout);
}
int amphora_real_pselect(
    int nfds,
    fd_set *readfds,
    fd_set *writefds,
    fd_set *exceptfds,
    const struct timespec *timeout,
    const sigset_t *sigmask
) {
    return pselect(nfds, readfds, writefds, exceptfds, timeout, sigmask);
}
int amphora_real_kevent(
    int kq,
    const struct kevent *changelist,
    int nchanges,
    struct kevent *eventlist,
    int nevents,
    const struct timespec *timeout
) {
    return kevent(kq, changelist, nchanges, eventlist, nevents, timeout);
}
int amphora_real_kevent64(
    int kq,
    const struct kevent64_s *changelist,
    int nchanges,
    struct kevent64_s *eventlist,
    int nevents,
    unsigned int flags,
    const struct timespec *timeout
) {
    return kevent64(kq, changelist, nchanges, eventlist, nevents, flags, timeout);
}

/* Verifies via XNU libproc whether `pid` (same UID) owns a TCP LISTEN socket on loopback or
 * wildcard for `port`. Used by ambient loopback auto-discovery so a stale or unrelated
 * `/tmp/.s.PGSQL.<port>.shm` socket owned by another server never hijacks `127.0.0.1:<port>`.
 */
int amphora_macos_pid_listens_tcp_port(pid_t pid, uint16_t port) {
    if (pid <= 0 || port == 0) {
        return 0;
    }
    int needed = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, NULL, 0);
    if (needed <= 0) {
        return 0;
    }
    /* Bound allocation to 65,536 descriptors (kernel per-process open-file ceiling). */
    size_t max_bytes = (size_t)65536 * sizeof(struct proc_fdinfo);
    size_t buf_bytes = (size_t)needed + 16 * sizeof(struct proc_fdinfo);
    if (buf_bytes > max_bytes) {
        buf_bytes = max_bytes;
    }
    struct proc_fdinfo *fds = (struct proc_fdinfo *)malloc(buf_bytes);
    if (fds == NULL) {
        return 0;
    }
    int actual = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, fds, (int)buf_bytes);
    if (actual <= 0) {
        free(fds);
        return 0;
    }
    size_t count = (size_t)actual / sizeof(struct proc_fdinfo);
    int matched = 0;
    for (size_t i = 0; i < count; i++) {
        if (fds[i].proc_fdtype != PROX_FDTYPE_SOCKET) {
            continue;
        }
        struct socket_fdinfo si;
        memset(&si, 0, sizeof(si));
        int got = proc_pidfdinfo(
            pid,
            fds[i].proc_fd,
            PROC_PIDFDSOCKETINFO,
            &si,
            (int)sizeof(si)
        );
        if (got < (int)sizeof(si)) {
            continue;
        }
        if (si.psi.soi_kind != SOCKINFO_TCP) {
            continue;
        }
        if (si.psi.soi_proto.pri_tcp.tcpsi_state != TSI_S_LISTEN) {
            continue;
        }
        uint16_t lport = ntohs((uint16_t)si.psi.soi_proto.pri_tcp.tcpsi_ini.insi_lport);
        if (lport != port) {
            continue;
        }
        if (si.psi.soi_family == AF_INET) {
            uint32_t addr = si.psi.soi_proto.pri_tcp.tcpsi_ini.insi_laddr.ina_46.i46a_addr4.s_addr;
            if (addr == htonl(INADDR_ANY) || addr == htonl(INADDR_LOOPBACK)) {
                matched = 1;
                break;
            }
        } else if (si.psi.soi_family == AF_INET6) {
            const struct in6_addr *a6 = &si.psi.soi_proto.pri_tcp.tcpsi_ini.insi_laddr.ina_6;
            if (IN6_IS_ADDR_UNSPECIFIED(a6) || IN6_IS_ADDR_LOOPBACK(a6)) {
                matched = 1;
                break;
            }
            if (IN6_IS_ADDR_V4MAPPED(a6)) {
                uint32_t v4 = 0;
                memcpy(&v4, &a6->s6_addr[12], sizeof(v4));
                if (v4 == htonl(INADDR_ANY) || v4 == htonl(INADDR_LOOPBACK)) {
                    matched = 1;
                    break;
                }
            }
        }
    }
    free(fds);
    return matched;
}
int amphora_real_fcntl_0(int fd, int cmd) {
    return fcntl(fd, cmd);
}
int amphora_real_fcntl_int(int fd, int cmd, int arg) {
    return fcntl(fd, cmd, arg);
}
int amphora_real_ioctl_ptr(int fd, unsigned long req, void *arg) {
    return ioctl(fd, req, arg);
}
int amphora_real_getsockopt(
    int fd,
    int level,
    int optname,
    void *optval,
    socklen_t *optlen
) {
    return getsockopt(fd, level, optname, optval, optlen);
}
int amphora_real_setsockopt(
    int fd,
    int level,
    int optname,
    const void *optval,
    socklen_t optlen
) {
    return setsockopt(fd, level, optname, optval, optlen);
}
int amphora_real_getsockname(int fd, struct sockaddr *addr, socklen_t *addrlen) {
    return getsockname(fd, addr, addrlen);
}
int amphora_real_getpeername(int fd, struct sockaddr *addr, socklen_t *addrlen) {
    return getpeername(fd, addr, addrlen);
}
int amphora_real_shutdown(int fd, int how) {
    return shutdown(fd, how);
}
int amphora_real_close(int fd) {
    return close(fd);
}
int amphora_real_dup(int oldfd) {
    return dup(oldfd);
}
int amphora_real_dup2(int oldfd, int newfd) {
    return dup2(oldfd, newfd);
}

/* Apple ARM64-ABI-exact variadic trampoline for fcntl(2). */
static int amphora_shim_fcntl(int fd, int cmd, ...) {
    va_list ap;
    va_start(ap, cmd);

    if (amphora_is_shm_fd(fd)) {
        if (cmd == F_GETFL) {
            va_end(ap);
            return amphora_interpose_fcntl_getfl(fd);
        }
        if (cmd == F_SETFL) {
            int flags = va_arg(ap, int);
            va_end(ap);
            return amphora_interpose_fcntl_setfl(fd, flags);
        }
        if (cmd == F_DUPFD
#ifdef F_DUPFD_CLOEXEC
            || cmd == F_DUPFD_CLOEXEC
#endif
        ) {
            int min_fd = va_arg(ap, int);
            va_end(ap);
            return amphora_interpose_fcntl_dupfd(fd, cmd, min_fd);
        }
    }

    int rc;
    switch (cmd) {
        case F_GETFD:
        case F_GETFL:
        case F_GETOWN:
        case F_FULLFSYNC:
#ifdef F_BARRIERFSYNC
        case F_BARRIERFSYNC:
#endif
#ifdef F_GETNOSIGPIPE
        case F_GETNOSIGPIPE:
#endif
#ifdef F_GETPROTECTIONCLASS
        case F_GETPROTECTIONCLASS:
#endif
#ifdef F_GETCONFINED
        case F_GETCONFINED:
#endif
#ifdef F_FREEZE_FS
        case F_FREEZE_FS:
#endif
#ifdef F_THAW_FS
        case F_THAW_FS:
#endif
            rc = fcntl(fd, cmd);
            break;

        case F_DUPFD:
#ifdef F_DUPFD_CLOEXEC
        case F_DUPFD_CLOEXEC:
#endif
        case F_SETFD:
        case F_SETFL:
        case F_SETOWN:
#ifdef F_SETNOSIGPIPE
        case F_SETNOSIGPIPE:
#endif
#ifdef F_RDAHEAD
        case F_RDAHEAD:
#endif
#ifdef F_NOCACHE
        case F_NOCACHE:
#endif
#ifdef F_GLOBAL_NOCACHE
        case F_GLOBAL_NOCACHE:
#endif
#ifdef F_SINGLE_WRITER
        case F_SINGLE_WRITER:
#endif
#ifdef F_SETPROTECTIONCLASS
        case F_SETPROTECTIONCLASS:
#endif
#ifdef F_SETCONFINED
        case F_SETCONFINED:
#endif
#ifdef F_SETBACKINGSTORE
        case F_SETBACKINGSTORE:
#endif
#ifdef F_FLUSH_DATA
        case F_FLUSH_DATA:
#endif
        {
            int arg = va_arg(ap, int);
            rc = fcntl(fd, cmd, arg);
            break;
        }

        default: {
            void *arg = va_arg(ap, void *);
            rc = fcntl(fd, cmd, arg);
            break;
        }
    }
    va_end(ap);
    return rc;
}

/* Apple ARM64-ABI-exact variadic trampoline for ioctl(2). */
static int amphora_shim_ioctl(int fd, unsigned long req, ...) {
    va_list ap;
    va_start(ap, req);
    if (req == FIONBIO && amphora_is_shm_fd(fd)) {
        int *val = va_arg(ap, int *);
        va_end(ap);
        return amphora_interpose_ioctl_fionbio(fd, val);
    }
    int rc;
    if ((req & (IOC_IN | IOC_OUT)) != 0) {
        void *arg = va_arg(ap, void *);
        rc = ioctl(fd, req, arg);
    } else {
        rc = ioctl(fd, req);
    }
    va_end(ap);
    return rc;
}

typedef struct {
    const void *replacement;
    const void *replacee;
} amphora_interpose_entry_t;

__attribute__((used)) static const amphora_interpose_entry_t amphora_interpose_table[]
    __attribute__((section("__DATA,__interpose"))) = {
        { (const void *)amphora_interpose_connect,     (const void *)connect     },
        { (const void *)amphora_interpose_read,        (const void *)read        },
        { (const void *)amphora_interpose_readv,       (const void *)readv       },
        { (const void *)amphora_interpose_recv,        (const void *)recv        },
        { (const void *)amphora_interpose_recvfrom,    (const void *)recvfrom    },
        { (const void *)amphora_interpose_recvmsg,     (const void *)recvmsg     },
        { (const void *)amphora_interpose_write,       (const void *)write       },
        { (const void *)amphora_interpose_send,        (const void *)send        },
        { (const void *)amphora_interpose_sendto,      (const void *)sendto      },
        { (const void *)amphora_interpose_sendmsg,     (const void *)sendmsg     },
        { (const void *)amphora_interpose_writev,      (const void *)writev      },
        { (const void *)amphora_interpose_poll,        (const void *)poll        },
        { (const void *)amphora_interpose_select,      (const void *)select      },
        { (const void *)amphora_interpose_pselect,     (const void *)pselect     },
        { (const void *)amphora_interpose_kevent,      (const void *)kevent      },
        { (const void *)amphora_interpose_kevent64,    (const void *)kevent64    },
        { (const void *)amphora_shim_fcntl,            (const void *)fcntl       },
        { (const void *)amphora_shim_ioctl,            (const void *)ioctl       },
        { (const void *)amphora_interpose_getsockopt,  (const void *)getsockopt  },
        { (const void *)amphora_interpose_setsockopt,  (const void *)setsockopt  },
        { (const void *)amphora_interpose_getsockname, (const void *)getsockname },
        { (const void *)amphora_interpose_getpeername, (const void *)getpeername },
        { (const void *)amphora_interpose_shutdown,    (const void *)shutdown    },
        { (const void *)amphora_interpose_close,       (const void *)close       },
        { (const void *)amphora_interpose_dup,         (const void *)dup         },
        { (const void *)amphora_interpose_dup2,        (const void *)dup2        },
    };

#endif /* __APPLE__ */
