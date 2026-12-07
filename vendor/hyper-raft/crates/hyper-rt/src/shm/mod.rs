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
//! - **Zero-spin cross-process wakes:** Linux uses `eventfd` + paired `AF_UNIX` liveness socket;
//!   macOS and Windows use a paired `AF_UNIX` control socket (`poll`/`kqueue`/`WSAPoll`/IOCP AFD —
//!   never Windows process-local `WaitOnAddress`), delivering 0% idle CPU while parked and immediate
//!   peer-death (`SIGKILL`) disconnect detection.

mod layout;
mod os;
mod ring;

pub use layout::{MAX_RING_BYTES, MIN_RING_BYTES, ShmError};
#[cfg(unix)]
pub use os::validate_sealed_fd;
pub use ring::{ShmChannel, ShmListener};
