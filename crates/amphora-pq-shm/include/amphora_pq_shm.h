#ifndef AMPHORA_PQ_SHM_H
#define AMPHORA_PQ_SHM_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque handle for an HRTSHM01 shared-memory PostgreSQL wire connection. */
typedef struct AmphoraShmConn AmphoraShmConn;

/*
 * Connect to an Amphora `--pg-shm` rendezvous socket at `path`.
 * Returns NULL on failure (errno is set when available).
 */
AmphoraShmConn *amphora_shm_connect(const char *path);

/*
 * Send up to `len` raw PostgreSQL v3 wire bytes over the shared-memory ring.
 * Returns bytes sent (>0), or -1 on error (errno = EAGAIN on non-blocking full ring,
 * EPIPE on disconnect, EINVAL on null/invalid handle).
 */
ptrdiff_t amphora_shm_send(AmphoraShmConn *conn, const uint8_t *buf, size_t len);

/*
 * Receive up to `len` raw PostgreSQL v3 wire bytes from the shared-memory ring.
 * Returns bytes read (>0), 0 on clean peer EOF, or -1 on error (errno = EAGAIN on
 * non-blocking empty ring, ECONNRESET on peer corruption/disconnect, EINVAL on null).
 */
ptrdiff_t amphora_shm_recv(AmphoraShmConn *conn, uint8_t *buf, size_t len);

/*
 * Close the shared-memory connection, notify the peer, unmap rings, and free `conn`.
 * Passing NULL is a no-op.
 */
void amphora_shm_close(AmphoraShmConn *conn);

/*
 * Return the underlying OS doorbell descriptor/socket handle for `poll()`/`WSAPoll()`,
 * or -1 if `conn` is NULL or closed.
 */
int64_t amphora_shm_poll_fd(const AmphoraShmConn *conn);

/*
 * Toggle non-blocking mode on `conn` (0 = blocking, non-zero = non-blocking).
 * Returns 0 on success, -1 on NULL handle.
 */
int amphora_shm_set_nonblocking(AmphoraShmConn *conn, int nonblocking);

/*
 * Returns 1 if unread bytes or EOF are immediately available in the RX ring without blocking,
 * 0 otherwise (or if `conn` is NULL).
 */
int amphora_shm_has_readable(const AmphoraShmConn *conn);

/*
 * Returns the cumulative number of local PostgreSQL sockets transparently upgraded to
 * `--pg-shm` by the interposer in this process.
 */
uint64_t amphora_shm_interpose_upgrades(void);

#ifdef _WIN32
/*
 * Installs or refreshes Windows PE32+ IAT Winsock2 hooks across all loaded modules in the current
 * process (invoked automatically from DllMain and after dynamic LoadLibrary* calls).
 * Returns the number of IAT slots patched (>= 0), or -1 on error.
 */
int amphora_pq_shm_install_hooks(void);
#endif

#ifdef __cplusplus
}
#endif

#endif /* AMPHORA_PQ_SHM_H */
