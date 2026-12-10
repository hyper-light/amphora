//! Safe, portable cross-process shared-memory SPSC ring transport.
//!
//! All operating-system `unsafe` (shared-memory mapping, seal verification, descriptor transfer,
//! and cross-process wake primitives) is encapsulated inside this module so downstream crates remain
//! 100% `unsafe`-free.
//!
//! # Untrusted-Peer Safety Guarantees
//! - **Copy-out before parse:** shared-memory data bytes are accessed exclusively through atomic
//!   loads/stores and copied into caller-owned buffers; raw `&[u8]` slices over shared memory are
//!   never exposed, preventing concurrent-writer TOCTOU and Rust data-race UB.
//! - **Locally validated bounded indices:** each endpoint caches its local head/tail cursors and
//!   validates the peer's atomic cursor for monotonicity and ring-capacity bounds before every read
//!   or write; corrupt indices or frame lengths return typed [`ShmError`] values without panicking.
//! - **Kernel-enforced mapping immutability & boundary:** Linux enforces `F_SEAL_SHRINK` on
//!   `memfd_create` before `mmap`; macOS verifies XNU POSIX `shm_open` immutability (`fstat` +
//!   `ftruncate == EINVAL`) before `mmap`; Windows creates a session-local (`Local\`) pagefile-backed
//!   section via `CreateFileMappingW(INVALID_HANDLE_VALUE, ...)` with an unguessable 128-bit CSPRNG
//!   name (rejecting `ERROR_ALREADY_EXISTS` to prevent name squatting), verifies `VirtualQuery`
//!   (`MEM_MAPPED`, `RegionSize >= expected`) on open, and relies on the authenticated same-user
//!   `AF_UNIX` control socket (directory ACL + [`ShmChannel::peer_identity`]) since Win32
//!   `VirtualQuery` does not distinguish pagefile-backed from file-backed `MEM_MAPPED` sections.
//!
//! # Waiting
//!
//! A side that finds nothing in its ring looks again for as long as a sleep costs it in CPU, which it measures
//! (the shard's own measured park cost on a shard), then announces that it sleeps, looks once more and sleeps in
//! the kernel at `0%` CPU. The other side rings the doorbell, a byte on the paired `AF_UNIX` control socket,
//! only for an announcement, which it claims, so a side awake is never rung and a sleep is rung once: two sides
//! that keep up with each other make no system call. The same socket on all three OSes (`kqueue`, `epoll`, AFD;
//! never Windows's process-local `WaitOnAddress`) ends with the peer, so a peer killed while this side sleeps
//! ends the sleep at once. On a shard the socket is registered with an edge-triggered driver once, and its
//! doorbells are left unread but for a buffer of them; before a sleep it is asked for the peer's end unless a
//! ring of the peer's just found it open, since an end that came in a doorbell's own edge is told only once.
//!
//! A side looks only while looking costs its waits no more than sleeping would: where its peer takes longer over
//! an answer than a sleep costs, as over a long pipeline, it sleeps at once, and says so in the mapping, where
//! its peer, which would then have to wake it, does the same. Each learns it from its own waits, slept through
//! or not, since a side that rings says when it did and since when it had been awake. Where the OS keeps no fine
//! per-thread CPU clock (Windows), a side always sleeps at once.

mod layout;
mod os;
mod ring;

pub use layout::{MAX_RING_BYTES, MIN_RING_BYTES, ShmError};
#[cfg(unix)]
pub use os::validate_sealed_fd;
pub use ring::{ShmChannel, ShmListener};
