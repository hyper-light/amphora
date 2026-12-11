# PostgreSQL `--pg-shm` Client Library, Drop-In Interposer & Launcher

`amphora-pq-shm` is a standalone, cross-OS client library (`rlib` + `cdylib`), drop-in socket interposer (`libamphora_pq_shm.dylib` / `libamphora_pq_shm.so` / `amphora_pq_shm.dll`), and unified launcher CLI (`amphora-pq-shm-run`) that transparently upgrades local PostgreSQL v3 connections—over both Unix domain sockets (`AF_UNIX`) and local TCP loopback (`127.0.0.1:<port>` / `::1:<port>`)—to Amphora's `HRTSHM01` shared-memory rings (`--pg-shm`). Stock clients (`psql`, `pgbench`, `psycopg`/`psycopg3`, `asyncpg`, `tokio-postgres`, `pgx`, Node `pg`, Ruby `pg`, C/C++ `libpq`) require zero SQL, driver, or binary changes and fall back transparently to regular OS sockets whenever no matching `.shm` listener exists.

## Quick Start

### 1. Build the library and unified launcher (< 3 seconds, zero `amphora-engine` dependency)

```bash
# macOS arm64, Linux glibc (x86_64 / aarch64), Windows (x86_64 / aarch64)
cargo build --manifest-path crates/amphora-pq-shm/Cargo.toml --release

# Alpine / musl Linux (enable dynamic cdylib for LD_PRELOAD)
RUSTFLAGS="-C target-feature=-crt-static" \
  cargo build --manifest-path crates/amphora-pq-shm/Cargo.toml --release \
  --target x86_64-unknown-linux-musl   # or aarch64-unknown-linux-musl
```

Outputs (under `target/release/`):
- Launcher CLI: `amphora-pq-shm-run` (`amphora-pq-shm-run.exe` on Windows)
- Interposer library: `libamphora_pq_shm.dylib` (macOS), `libamphora_pq_shm.so` (Linux glibc & musl), `amphora_pq_shm.dll` (Windows x64 & ARM64)
- C header: `crates/amphora-pq-shm/include/amphora_pq_shm.h`

### 2. Start Amphora with `--pg-shm`

```bash
# Standalone PG listener:
amphora postgres \
  --listen 127.0.0.1:5432 \
  --roles ./roles \
  --database ./data/pg.db \
  --pg-unix-dir /tmp/amphora-pg \
  --pg-shm /tmp/amphora-pg/.s.PGSQL.5432.shm

# Or full Amphora node:
amphora start \
  --data ./data \
  --pg 127.0.0.1:5432 \
  --pg-unix-dir /tmp/amphora-pg \
  --pg-shm /tmp/amphora-pg/.s.PGSQL.5432.shm
```

### 3. Run any unmodified PostgreSQL client via `amphora-pq-shm-run`

One command works identically on **macOS arm64**, **all major Linux distros (glibc & musl)**, and **Windows (x64 & ARM64)**:

```bash
# Auto-upgrade Unix domain socket (discovers <unix_dir>/.s.PGSQL.<port>.shm)
amphora-pq-shm-run -- psql -h /tmp/amphora-pg -p 5432 -U amphora -c "SELECT 1"

# Auto-upgrade local TCP loopback (127.0.0.1 / ::1) with explicit --shm or --shm-dir
amphora-pq-shm-run --shm /tmp/amphora-pg/.s.PGSQL.5432.shm -- \
  psql -h 127.0.0.1 -p 5432 -U amphora -c "SELECT 1"

amphora-pq-shm-run --shm-dir /tmp/amphora-pg -- \
  pgbench -h 127.0.0.1 -p 5432 -U amphora -n -S -M prepared -c 32 -j 16 -T 3

# Enable stderr diagnostics on upgrades and fallbacks
amphora-pq-shm-run --log -- psql -h /tmp/amphora-pg -p 5432 -U amphora -c "SELECT 1"
```

Direct OS invocation without the launcher:
- **macOS:** `DYLD_INSERT_LIBRARIES=/path/to/libamphora_pq_shm.dylib psql ...`
- **Linux (glibc & musl):** `LD_PRELOAD=/path/to/libamphora_pq_shm.so psql ...`
- **Windows (in-process C/FFI):** load `amphora_pq_shm.dll` (`DllMain` patches all loaded modules' PE32+ IAT automatically; call `amphora_pq_shm_install_hooks()` to re-scan manually) or use `amphora-pq-shm-run.exe` which spawns suspended (`CreateProcessW(CREATE_SUSPENDED)`), injects `amphora_pq_shm.dll` via `LoadLibraryW`, and resumes before `main()`.

### Direct C / Rust Client API

```c
#include "amphora_pq_shm.h"

AmphoraShmConn *conn = amphora_shm_connect("/tmp/amphora-pg/.s.PGSQL.5432.shm");
ptrdiff_t sent = amphora_shm_send(conn, pg_wire_bytes, len);
ptrdiff_t got  = amphora_shm_recv(conn, out_buf, sizeof(out_buf));
int64_t   fd   = amphora_shm_poll_fd(conn);
amphora_shm_close(conn);
```

### Launcher Flags & Environment Variables

| Flag / Variable | Behavior | Default |
|---|---|---|
| `--shm <path>` / `AMPHORA_PG_SHM` | Explicit `--pg-shm` rendezvous socket path for `.s.PGSQL.<port>` and **port-scoped** loopback TCP (`127.0.0.1`/`::1`) `SOCK_STREAM` connections. Set `AMPHORA_PG_SHM=off`, `none`, or `0` to disable SHM auto-upgrade. | Auto-discover |
| `--pg-port <port>` / `--port <port>` / `AMPHORA_PG_PORT` | Explicit PostgreSQL TCP port scoped for loopback SHM upgrades. Precedence for `--shm` loopback scoping: `--pg-port`/`AMPHORA_PG_PORT` -> port in `.s.PGSQL.<port>.shm` filename -> `PGPORT` -> `5432`. `amphora-pq-shm-run` also infers ports from `-p`/`--port` on known PG CLI binaries (`psql`, `pgbench`, `pg_dump`, etc.), `postgres(ql)://` URIs, and libpq conninfo strings without touching unrelated tools or ports. | Inferred / `PGPORT` / `5432` |
| `--shm-dir <dir>` / `AMPHORA_PG_SHM_DIR` | Directory searched first for `.s.PGSQL.<port>.shm` on loopback TCP (and fallback directory for UDS). | Platform PG socket dirs (`/run/postgresql`, `/var/run/postgresql`, `/tmp` on Unix; `%TEMP%` / `%TMP%` on Windows) |
| `--lib <path>` / `AMPHORA_PG_SHM_LIB` | Explicit interposer shared library path for `amphora-pq-shm-run`. | Sibling `<exe_dir>/<lib>` then `<exe_dir>/../lib/<lib>` |
| `--log` / `AMPHORA_PG_SHM_LOG` | Set to `1` to write stderr diagnostics on every SHM upgrade, TLS fallback, or OS socket fallback. | Silent (`0` / unset) |
| `PGSSLMODE` / `AMPHORA_PG_SHM_TLS_REQUIRED` | When `PGSSLMODE` is `require`, `verify-ca`, or `verify-full` (or inferred from wrapped URI/conninfo), loopback TCP bypasses SHM immediately so TLS runs end-to-end. Direct preload without `PGSSLMODE` also detects 8-byte `SSLRequest` (`00 00 00 08 04 d2 16 2f`) on the first send and hot-swaps back to TCP if the loopback server responds `'S'`. | `prefer` (uses SHM) |
| `PGCONNECT_TIMEOUT` | Honored in seconds as the bounded handshake deadline for blocking connects. Non-blocking sockets (`O_NONBLOCK`, used by `libpq`'s `connect_timeout`) return `EINPROGRESS` immediately and advance the handshake inside `poll`/`select`/`kevent`/`epoll` so arbitrary caller timeouts are honored exactly. | Unbounded (matches `libpq`) |

## Cross-OS Platform Matrix

All 8 target triples compile cleanly with `cargo clippy --offline --all-targets -- -D warnings` and the strict `-F` production forbid pass (zero `unwrap`/`expect`/`panic!`/slice indexing/unchecked arithmetic/lossy casts):

| Platform & Target Triple | Interposition Engine | Wait / Async Surface | Loopback & UDS | Page Size & Container Notes |
|---|---|---|---|---|
| **macOS arm64** (`aarch64-apple-darwin`) | `DYLD_INSERT_LIBRARIES` + `__DATA,__interpose` (`src/macos_interpose.c` handles Apple ARM64 `<stdarg.h>` variadic ABI for `fcntl`/`ioctl` and XNU `libproc` listener checks) | `poll`, `select`, `pselect`, **`kevent` / `kevent64`** (`EVFILT_READ`/`EVFILT_WRITE`, `EV_ADD`/`EV_DELETE`/`EV_ENABLE`/`EV_DISABLE`/`EV_ONESHOT`/`EV_CLEAR`/`EV_DISPATCH`/`EV_RECEIPT`/`EV_EOF`, round-robin fairness, `EVFILT_USER` cross-thread wake), `read`/`readv`/`recv`/`recvfrom`/`recvmsg`, `write`/`writev`/`send`/`sendto`/`sendmsg` | `AF_UNIX` `.s.PGSQL.<port>` + port-scoped `127.0.0.1` / `::1` TCP | 16 KiB Apple Silicon pages; validates XNU POSIX SHM (`S_IFMT == 0 && st_dev == 0 && st_ino == 0` + `ftruncate == EINVAL`). Homebrew `psql`/`pgbench`, Python `KqueueSelector`, and Node `libuv` work directly; SIP-protected `/usr/bin/*` ignore `DYLD_INSERT_LIBRARIES`. |
| **Linux glibc amd64 & arm64** — Debian, Ubuntu, Fedora, RHEL, Rocky, Arch, openSUSE (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`) | `LD_PRELOAD` + `dlsym(RTLD_NEXT, ...)`, pure Rust (zero C compiler). Exports glibc `-D_FORTIFY_SOURCE=2/3` wrappers (`__read_chk`, `__recv_chk`, `__recvfrom_chk`, `__poll_chk`, `__ppoll_chk`) + `fcntl64`. | `poll`, `ppoll`, `select`, `pselect`, **`epoll_ctl` / `epoll_wait` / `epoll_pwait`** (`EPOLLIN`/`EPOLLOUT`/`EPOLLHUP`/`EPOLLRDHUP`/`EPOLLERR`/`EPOLLET`/`EPOLLONESHOT`, round-robin fairness, per-`epfd` `eventfd` cross-thread wakeup), `readv`/`writev`/`sendmsg`/`recvmsg`/`dup3` | `/run/postgresql`, `/var/run/postgresql`, `/tmp`, custom `--pg-unix-dir`, + port-scoped `127.0.0.1` / `::1` TCP | Supports **4 KiB and 64 KiB arm64 page kernels** (zero hardcoded 4K page assumptions in `mapping.rs` / `os_unix.rs`). Never touches `/dev/shm` (uses sealed `memfd_create` + `SCM_RIGHTS` + `F_SEAL_SHRINK` check before `mmap`); falls back cleanly if container seccomp blocks sealing. |
| **Linux musl amd64 & arm64** — Alpine Linux (`x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`) | `LD_PRELOAD` + `dlsym(RTLD_NEXT, ...)`, pure Rust (`RUSTFLAGS="-C target-feature=-crt-static"` for `.so` output; matches musl `c_int` `ioctl` & `socklen_t` `msghdr`/`cmsghdr` ABIs) | Full POSIX + Linux `ppoll` / `epoll_ctl` / `epoll_wait` / `epoll_pwait` (with `eventfd` cross-thread wakeup) / `dup3` | `/run/postgresql`, `/var/run/postgresql`, `/tmp`, custom `--pg-unix-dir`, + port-scoped `127.0.0.1` / `::1` TCP | Same 4 KiB / 64 KiB page and sealed-memfd container safety as Linux glibc. |
| **Windows amd64 & arm64** — MSVC & LLVM/MinGW (`x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc`, `aarch64-pc-windows-gnullvm`) | **Architecture-independent PE32+ IAT Hook Engine** (`src/pe_iat.rs` + `src/interpose_win.rs`) in pure Rust (zero C compiler, zero x86/ARM64 assembly detours). Patches both name-imported and fixed-ordinal (`@3..@22`) `WS2_32.dll`/`WSOCK32.dll` slots plus `LoadLibraryA/W/ExA/ExW` hooks for dynamically loaded drivers (e.g. Python `psycopg`). Launched via `amphora-pq-shm-run.exe` (`CreateProcessW(CREATE_SUSPENDED)` + `LoadLibraryW`). | `select`, `WSAPoll`, **`WSAEventSelect` + `WSAWaitForMultipleEvents` + `WSAEnumNetworkEvents`** (PostgreSQL `libpq` `pgwin32_waitforsinglesocket`), `connect`/`WSAConnect`, `recv`/`recvfrom`/`WSARecv`, `send`/`sendto`/`WSASend`, `ioctlsocket(FIONBIO)`, `getsockopt`/`setsockopt`/`getsockname`/`getpeername`/`shutdown`/`closesocket` | Windows `AF_UNIX` `.s.PGSQL.<port>` + **`127.0.0.1` / `::1` TCP** (Windows PostgreSQL default -> `%TEMP%\.s.PGSQL.<port>.shm` or `AMPHORA_PG_SHM` / `AMPHORA_PG_SHM_DIR`) | Validates named section via `OpenFileMappingW` + `MapViewOfFile` + `VirtualQuery` (`MEM_MAPPED`, `RegionSize >= expected`). Preserves pre-connect `ioctlsocket(FIONBIO)` non-blocking state used by `libpq`. |

## Architecture

### Transparent Auto-Upgrade & Fallback Flow

```mermaid
flowchart TD
    A["Client calls connect(sock, addr)"] --> B{"AF_UNIX .s.PGSQL.<port>\nOR SOCK_STREAM 127.0.0.1 / ::1?"}
    B -- No --> F["real OS connect(sock, addr)"]
    B -- Yes --> C{"AMPHORA_PG_SHM ==\noff / none / 0?"}
    C -- Yes --> F
    C -- No --> D["Resolve ordered candidates:\nAMPHORA_PG_SHM / <uds>.shm /\nAMPHORA_PG_SHM_DIR / platform PG dirs"]
    D --> E["connect(ctrl, shm_path)\n+ HRTSHM01 handshake\n+ seal/VirtualQuery check BEFORE map"]
    E -- Failure / ENOENT --> G["close(ctrl)\nleave caller sock untouched"] --> F
    E -- Success --> H["Unix: dup2(ctrl, fd) + FD_DIR\nWindows: own ctrl + sharded SOCKET_TABLE\nSave peer sockaddr; honor TCP_NODELAY/SO_KEEPALIVE"]
    H --> I["return 0\n(SO_ERROR=0; getsockname/getpeername preserved)"]
```

Key design invariants:
1. **Unix `dup2(ctrl_fd, fd)` unification & Windows handle preservation:** On Unix, `dup2(ctrl_fd, fd)` keeps `fd` as a single connected OS doorbell socket (preserving `FD_CLOEXEC`, pre-connect `O_NONBLOCK`, and `FD_SETSIZE` budget). On Windows, where sockets cannot be `dup2`'d, `ShmWinConn` owns `ctrl_sock` while keeping the caller's original `SOCKET` live in the OS handle table (preventing handle reuse) until `closesocket()` closes both cleanly; pre-connect `ioctlsocket(FIONBIO)` state is preserved automatically.
2. **Port-scoped loopback TCP & ambient discovery identity verification:**
   - Setting `--shm` / `AMPHORA_PG_SHM` upgrades loopback `127.0.0.1:<port>` / `::1:<port>` `SOCK_STREAM` sockets **only** when `<port>` matches the resolved PostgreSQL port (`AMPHORA_PG_PORT` -> `.s.PGSQL.<port>.shm` filename -> `PGPORT` -> `5432`); every other local TCP service (HTTP APIs, metrics, admin ports) passes straight through untouched.
   - Auto-discovered `.shm` paths in shared directories (`/tmp/.s.PGSQL.<port>.shm`) are validated before and after `connect(2)`: `lstat` rejects symlinks and non-sockets (`S_IFSOCK` required) and requires `st_uid == geteuid()`, and the connected peer credential (`getpeereid` + `LOCAL_PEERPID` + XNU `libproc` TCP-LISTEN check on macOS; `SO_PEERCRED` + `/proc/<pid>/fd` + `/proc/net/tcp{,6}` TCP-LISTEN check on Linux; fail-closed on ambient Windows loopback) must prove the `.shm` peer owns a TCP listener on `<port>` before accepting the SHM mapping—preventing an unrelated server's `.shm` file from hijacking a different server on `127.0.0.1:<port>`.
   - `setsockopt(IPPROTO_TCP, ...)` / `setsockopt(SOL_SOCKET, SO_KEEPALIVE)` succeed cleanly (`0`), `getpeername`/`getsockname` return the preserved loopback `sockaddr`, and `sslmode=require`/`verify-ca`/`verify-full` bypasses SHM (via `PGSSLMODE` / URI / conninfo detection) or hot-swaps transparently back to loopback TCP on first-frame `SSLRequest` (`00 00 00 08 04 d2 16 2f`) via `MSG_PEEK` probe when the loopback TCP server responds `'S'`.
3. **Fork & `vfork` ownership safety (`owner_pid` + `pthread_atfork`):** Every registered `FdEntry` records `owner_pid = getpid()`, `fork_gen` (incremented via `pthread_atfork` child hook), and `doorbell_dev_ino = fstat(fd)`. `FdSlot` stores a lock-free `owner_gen: AtomicU64`, so a forked child calling `close(fd)` (including `subprocess.run` fd-closing loops in multi-threaded processes) executes a 100% lock-free, allocation-free, async-signal-safe `real_unix::close(fd)` without ever setting the shared SHM closed flag or calling `shutdown()` on the parent's wake socket. Non-owner child I/O or `shutdown()` on an inherited SHM fd fails closed with `EPERM`, while freshly opened fds reusing the same fd number after `close()`/`closefrom()` pass through cleanly because `fstat` `(st_dev, st_ino)` no longer matches.
4. **Non-blocking `connect()` (`EINPROGRESS`) & exact `connect_timeout`:** When the caller's socket is `O_NONBLOCK` (standard for `libpq` `connect_timeout` and `libuv`), `connect()` starts the `SCM_RIGHTS` handshake non-blockingly and returns `-1` (`EINPROGRESS`) immediately if the peer has not replied yet, registering `FdEntry::Pending`. Subsequent `poll`/`ppoll`/`select`/`pselect`/`kevent`/`kevent64`/`epoll_wait`/`getsockopt(SO_ERROR)` calls advance the handshake incrementally, promote to `FdEntry::Connected` on completion, fall back cleanly to the real non-blocking OS socket on error/rejection, and honor arbitrary caller deadlines without blocking inside `connect()`.
5. **Independent full-duplex TX/RX paths with coordinated single-doorbell wakeups (`src/wait_mux.rs`):** `ShmTxState` and `ShmRxState` hold separate per-direction mutexes (`tx`, `rx`) and lock-free cached adaptive thresholds on `ShmCore` (`Costs` lock is never held across spins or kernel waits), so a thread blocked in `recv`/`read` never blocks a concurrent thread calling `send`/`write` on the same SHM connection. Because both directions share one server-to-client doorbell (`ctrl_fd` on Unix; Winsock `AF_UNIX` `ctrl` on Windows), `WakeChannel` embeds a pure-Rust `WaitMux` Leader-Follower coordinator (`Mutex` + `Condvar`, zero extra FDs/handles on both 1-waiter and concurrent `send_blocking` + `recv_blocking` paths): at most one unwakered OS poller watches `ctrl_fd` at a time while sibling direct waiters sleep on `Condvar`, reference-counted `ParkGuard`s capture the monotonic wake `epoch` before arming the Dekker SHM parked flag + `SeqCst` fence (closing the arm-vs-drain window), and draining `ctrl_fd` advances `epoch` and wakes all `Condvar` followers plus concurrently parked external multiplexers (`kqueue` `EVFILT_USER`, Linux `eventfd`, on-demand colliding `poll` wake fd, Windows `WSAEVENT`) with zero stolen wakeups and zero FD leaks across `close()`/`fork()`.
6. **Lock-free fd, `kq`, & `epfd` tables + macOS `kevent`/`kevent64` & Linux `epoll` cross-thread wakeups:** Unix uses lock-free 2-level directories (`FD_DIR`, `KQ_DIR` on macOS, `EPFD_DIR` on Linux; `4096 × 256 = 1,048,576` fds, `#[repr(align(128))]` slots).
   - **macOS `kevent` / `kevent64`** (`src/kqueue_state.rs` + `src/macos_interpose.c`): tracks per-`kq` `(fd, filter)` SHM registrations (`EV_ADD`/`EV_DELETE`/`EV_ENABLE`/`EV_DISABLE`/`EV_ONESHOT`/`EV_CLEAR`/`EV_DISPATCH`/`EV_RECEIPT`/`EV_EOF`), registers only `EVFILT_READ` kernel doorbells (never `EVFILT_WRITE`), evaluates readiness against atomic SHM ring cursors with round-robin fairness, uses matching `kevent`/`kevent64` `EVFILT_USER` triggers for cross-thread wakeups (respecting XNU's per-`kq` `KQ_KEV32` vs `KQ_KEV64` binding), and arms Dekker `ParkGuard` flags before blocking.
   - **Linux `epoll_ctl` / `epoll_wait` / `epoll_pwait`** (`src/epoll_state.rs`): enforces level-triggered, edge-triggered (`EPOLLET`), `EPOLLONESHOT`, and round-robin fairness when `ready > maxevents`; tags doorbells with a per-process nonce; and attaches a lazy `eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)` per `epfd` signaled on `epoll_ctl` ADD/MOD so a thread already sleeping in `epoll_wait` wakes immediately when another thread adds or modifies an SHM descriptor.
   - **Linux glibc `_FORTIFY_SOURCE=2/3`:** `__read_chk`, `__recv_chk`, `__recvfrom_chk`, `__poll_chk`, and `__ppoll_chk` enforce exact buffer-length bounds (invoking glibc `__chk_fail` on overflow before touching SHM).
7. **Zero-allocation user-space waiting:** Instant atomic ring check -> adaptive look-while-paying spin (`ParkCost` + Wilks `MIN_SAMPLES = 59` + 2-competitive bound + 2-bit Smith hysteresis `Looking` synced via `SaidOffsets`) -> Dekker `ParkGuard` (`Release` + `SeqCst` + recheck) before kernel doorbell wait (`0%` idle CPU, zero lost wakeups, immediate peer `SIGKILL` EOF, trailing-frame drain before EOF).
8. **Windows PE32+ IAT safety (`x86_64` & `aarch64`):** `src/pe_iat.rs` validates every PE header offset and RVA against `SizeOfImage` with checked arithmetic, matches both name imports and fixed Winsock2 BSD ordinals (`closesocket@3`, `connect@4`, `getpeername@5`, `getsockname@6`, `getsockopt@7`, `ioctlsocket@12`, `recv@16`, `recvfrom@17`, `select@18`, `send@19`, `sendto@20`, `setsockopt@21`, `shutdown@22`) cross-checked against `ws2_32.dll`'s live export directory, supports `OriginalFirstThunk == 0` bound IATs via `GetProcAddress`, and swaps pointers atomically under `VirtualProtect` + `FlushInstructionCache`. `DllMain` calls only loader-lock-safe APIs (`DisableThreadLibraryCalls`, `K32EnumProcessModules`, `GetModuleHandleW`, `VirtualQuery`, `VirtualProtect`, `FlushInstructionCache`).
9. **Atomic-only SHM access & kernel shrink-seal verification:** `Mapping` accesses shared memory exclusively through `AtomicU64`/`AtomicU32`/`AtomicU8` loads/stores (never creating `&[u8]`/`&mut [u8]` over shared memory) and verifies kernel shrink protection before mapping (`F_GET_SEALS & F_SEAL_SHRINK` + `fstat` on Linux; XNU `shm_open` + `ftruncate == EINVAL` on macOS; `VirtualQuery` `MEM_MAPPED` + `RegionSize` on Windows).

### Adaptive Look-While-Paying State Machine

```mermaid
stateDiagram-v2
    [*] --> ColdStart: sleep_window == None
    ColdStart --> LookActive: first kernel park measures thread CPU cost\n(earned = 2 * SLEEP, own_says.sleeps = 0)
    LookActive --> LookActive: reply arrives within window\n(0 syscalls; skip io lock when earned == 2*SLEEP)
    LookActive --> LookActive: 1 late wait\n(earned -= SLEEP, still >= SLEEP)
    LookActive --> ParkImmediately: 2 consecutive late waits OR peer_says.sleeps == 1\n(earned < SLEEP, own_says.sleeps = 1)
    ParkImmediately --> ParkImmediately: slow / idle waits\n(0% idle CPU via kernel doorbell wait)
    ParkImmediately --> LookActive: 2 fast waits measured via peer SaidOffsets\n(earned >= SLEEP, own_says.sleeps = 0)
```

## Wire Protocol Compatibility (`HRTSHM01`)

Matches `vendor/hyper-raft/crates/hyper-rt/src/shm/{layout.rs,os.rs,ring.rs}` byte for byte:
- **Handshake (Unix):** 16-byte LE `[magic: u64 = 0x48525453484D3031 ("HRTSHM01"), version: u32 = 1, ring_bytes: u32]` + 1 `SCM_RIGHTS` sealed SHM descriptor (`MSG_CMSG_CLOEXEC` on Linux).
- **Handshake (Windows):** 16-byte LE header + `name_len: u16 LE` (`1..=256`) + UTF-8 `Local\hyper-rt-shm-*` section name; client opens via `OpenFileMappingW`, validates via `VirtualQuery`, and writes 1-byte ACK `0xAC`.
- **Host clock alignment:** `SaidOffsets` (`rang_ns`, `awake_ns`) shares `hyper-rt::machine::clock::shard_clock_ns`'s exact clock domain (`mach_continuous_time` scaled by `mach_timebase_info` on macOS, `CLOCK_BOOTTIME` on Linux, `QueryInterruptTimePrecise` on Windows).

## Measured Live Results (Apple M5 Max, 18 cores, 128 GiB RAM, macOS 25.4.0)

Tested with unmodified Homebrew `psql (19.0)` and `pgbench (19.0)` launched via `amphora-pq-shm-run` against pre-built Amphora `52f453d9` (`--pg-unix-dir <dir> --pg-shm <dir>/.s.PGSQL.<port>.shm`):

| Workload (`pgbench -M prepared`, scale 1) | Transport / Launch | Result | Latency / Notes |
|---|---|---:|---|
| `psql -h <dir>` UDS auto-upgrade | `amphora-pq-shm-run --log -- psql ...` | `1` (`0` errors) | Upgraded `UnixSocket -> .shm` |
| `psql -h 127.0.0.1` loopback upgrade | `amphora-pq-shm-run --shm <shm> --log -- psql ...` | `42` (`0` errors) | Upgraded `LoopbackTcp -> .shm` (default `sslmode=prefer`) |
| `psql -h 127.0.0.1` loopback dir discovery | `amphora-pq-shm-run --shm-dir <dir> --log -- psql ...` | `99` (`0` errors) | Auto-discovered `.s.PGSQL.<port>.shm` |
| `psql -h 127.0.0.1` fallback (`off` / `ENOENT`) | `AMPHORA_PG_SHM=off` & missing `--shm` path | `7` / `8` (`0` errors) | Transparent fallback to TCP |
| `pgbench -i -s 1` (100k `COPY` + `VACUUM` + PK) | `amphora-pq-shm-run -- pgbench -h <dir> ...` | `0.13 s` (`0` errors) | 100k tuples in `0.02 s` |
| SELECT-only `c=32 j=16 T=3` (UDS auto-upgrade) | `amphora-pq-shm-run -- pgbench -h <dir> ...` | **`5,305,790 TPS`** | `15,894,662` txns, `0.006 ms` avg latency |
| SELECT-only `c=32 j=16 T=3` (`127.0.0.1` loopback) | `amphora-pq-shm-run --shm <shm> -- pgbench -h 127.0.0.1 ...` | **`5,250,788 TPS`** | `15,725,848` txns, `0.006 ms` avg latency |
| Baseline Amphora UDS (no shim, `c=32 j=16 T=4`) | Direct `pgbench -h <dir>` | `343,368 TPS` | **`15.4×` speedup** over UDS (`15.1×` over PG 19 UDS `~352k TPS`) |
| Idle interactive `psql` (`1.5 s` pause over SHM) | `DYLD_INSERT_LIBRARIES` | `0.00s user`, `0.00s sys` | `0%` idle CPU via Dekker kernel park |
