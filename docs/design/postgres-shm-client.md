# PostgreSQL `--pg-shm` Client Library & Drop-In `libpq` Interposer

`amphora-pq-shm` is a standalone, cross-OS (`aarch64-apple-darwin`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-pc-windows-gnullvm`, `x86_64-pc-windows-msvc`) client library (`rlib` + `cdylib`) and drop-in Unix socket interposer (`libamphora_pq_shm.dylib` / `libamphora_pq_shm.so` / `amphora_pq_shm.dll`) that upgrades local PostgreSQL v3 connections to Amphora's `HRTSHM01` shared-memory rings (`--pg-shm`). Stock `libpq` clients (`psql`, `pgbench`, `psycopg`, Ruby `pg`, C/C++ binaries) require zero SQL, driver, or binary changes and fall back transparently to OS sockets whenever no `.shm` listener exists.

## Quick Start

### 1. Build the standalone library (< 2 seconds, zero `amphora-engine` dependency)

```bash
cargo build --manifest-path crates/amphora-pq-shm/Cargo.toml --release
```

Outputs:
- macOS: `target/release/libamphora_pq_shm.dylib`
- Linux: `target/release/libamphora_pq_shm.so`
- Windows: `target/release/amphora_pq_shm.dll`
- C header: `crates/amphora-pq-shm/include/amphora_pq_shm.h`

### 2. Start Amphora with sibling `--pg-unix-dir` and `--pg-shm`

```bash
amphora start \
  --data ./data \
  --pg 127.0.0.1:5432 \
  --pg-unix-dir /tmp/amphora-pg \
  --pg-shm /tmp/amphora-pg/.s.PGSQL.5432.shm
```

### 3. Run unmodified `psql` / `pgbench` / `psycopg` over `--pg-shm`

**macOS (`DYLD_INSERT_LIBRARIES` via `__DATA,__interpose`):**

```bash
DYLD_INSERT_LIBRARIES=/path/to/libamphora_pq_shm.dylib \
  psql -h /tmp/amphora-pg -p 5432 -U amphora -c "SELECT 1"

DYLD_INSERT_LIBRARIES=/path/to/libamphora_pq_shm.dylib \
  pgbench -h /tmp/amphora-pg -p 5432 -U amphora -n -S -M prepared -c 32 -j 16 -T 4
```

**Linux (`LD_PRELOAD` via `dlsym(RTLD_NEXT, ...)`):**

```bash
LD_PRELOAD=/path/to/libamphora_pq_shm.so \
  psql -h /tmp/amphora-pg -p 5432 -U amphora -c "SELECT 1"
```

**C / Rust / Windows direct client API:**

```c
#include "amphora_pq_shm.h"

AmphoraShmConn *conn = amphora_shm_connect("/tmp/amphora-pg/.s.PGSQL.5432.shm");
ptrdiff_t sent = amphora_shm_send(conn, pg_wire_bytes, len);
ptrdiff_t got  = amphora_shm_recv(conn, out_buf, sizeof(out_buf));
int64_t   fd   = amphora_shm_poll_fd(conn);
amphora_shm_close(conn);
```

### Environment Variables

| Variable | Behavior | Default |
|---|---|---|
| `AMPHORA_PG_SHM` | Explicit `--pg-shm` rendezvous path override for `.s.PGSQL.<port>` connections. Set to `off`, `none`, or `0` to disable SHM auto-upgrade. | Auto-discover `<uds_path>.shm` |
| `AMPHORA_PG_SHM_LOG` | Set to `1` to emit stderr diagnostics on every SHM upgrade or UDS fallback. | Silent (`0` / unset) |
| `PGCONNECT_TIMEOUT` | Honored in seconds as the bounded handshake deadline when set to a positive integer. | Unbounded (matches `libpq`) |

## Architecture

### Transparent Auto-Upgrade & Fallback Flow

```mermaid
flowchart TD
    A["libpq calls connect(fd, AF_UNIX path)"] --> B{"basename starts with\n.s.PGSQL.?"}
    B -- No --> F["real_connect(fd, addr, addrlen)"]
    B -- Yes --> C{"AMPHORA_PG_SHM ==\noff / none / 0?"}
    C -- Yes --> F
    C -- No --> D["Resolve shm_path:\nAMPHORA_PG_SHM or <path>.shm"]
    D --> E["connect(ctrl_fd, shm_path)\n+ HRTSHM01 handshake\n+ validate_sealed_fd BEFORE mmap"]
    E -- Failure / ENOENT --> G["close(ctrl_fd)\nleave fd untouched"] --> F
    E -- Success --> H["dup2(ctrl_fd, fd)\nrestore FD_CLOEXEC\nregister Arc<ShmFdConn> in lock-free FD_DIR"]
    H --> I["return 0\n(getsockopt SO_ERROR=0, getsockname/getpeereid work natively)"]
```

Key design invariants:
1. **`dup2(ctrl_fd, fd)` unification:** After a successful `HRTSHM01` handshake on a temporary `ctrl_fd`, the interposer atomically `dup2`s `ctrl_fd` onto the caller's `fd` (restoring `FD_CLOEXEC` and preserving pre-connect `O_NONBLOCK` from `F_GETFL`). This uses 1 OS descriptor per connection (critical for `FD_SETSIZE = 1024` in macOS `select()`), lets `getsockname`, `getpeername`, `setsockopt`, and `getpeereid` (`requirepeer`) work natively on the real connected `AF_UNIX` kernel socket, and avoids fd-reuse collisions when `close(fd)` runs.
2. **Lock-free 2-level fd table (`FD_DIR`):** `4096 × 256` entries (`1,048,576` descriptors) backed by lazily allocated leaf pages and `#[repr(align(128))]` per-fd slots. Non-SHM descriptors (`stdout`, files, pipes, TCP sockets) take one `Acquire` load (`~0.5 ns`) and forward directly to the OS. Multi-threaded `pgbench -c 32 -j 16` workers never share cache lines or contend on a global lock or XNU's `p_fd.fd_lock`.
3. **Zero-allocation user-space `poll`/`ppoll`/`select`:** When all watched descriptors are registered SHM fds (100% of `pgbench` worker threads and `libpq`'s `PQsocketPoll`), `WatchList` collects up to 64 watches on the stack (`0` heap allocations) and executes:
   - Instant atomic ring check (`rx_carried_avail > 0 || rx.tail != rx_head_shadow || peer_closed || ctrl_eof`).
   - Adaptive look-while-paying spin bounded by learned OS sleep+doorbell CPU cost (`ParkCost` + Wilks `MIN_SAMPLES = 59` + Karlin-Li-Manasse-Owicki 2-competitive bound + 2-bit Smith hysteresis `Looking` synced with `SaidOffsets` in SHM).
   - Dekker `ParkGuard` (`Release` store of `cons_parked`/`prod_parked` + `SeqCst` fence + ring recheck) before calling OS `poll()` on the doorbell fds (`POLLIN | POLLHUP | POLLERR`) for `0%` idle CPU and immediate wakeup on peer `SIGKILL`.
4. **Mixed-fd `poll`/`select`:** Mixed sets (e.g., interactive `psql` watching `stdin` + PG socket) check SHM rings immediately and substitute doorbell `POLLIN | POLLHUP | POLLERR` into the OS `poll()` call while arming `ParkGuard`s, restoring caller `events` afterward.
5. **Stream semantics over `HRTF` frames:** `ShmIoState` handles arbitrary caller read/write boundaries over 8-byte-aligned `HRTF` frames: zero-copy direct copy into `dst` with multi-frame coalescing when frames fit, reusable `carried` buffer for partial reads smaller than a frame (e.g. 5-byte PG message headers), `MSG_PEEK`, `writev`, and streaming write chunking at `ring_bytes / 2 - 8` so at least two chunks always fit concurrently without deadlock.
6. **Memory safety on shared mappings:** `Mapping` accesses shared memory exclusively through `AtomicU64`/`AtomicU32`/`AtomicU8` loads/stores (never creating `&[u8]`/`&mut [u8]` slices over shared memory). Kernel shrink/truncation protection (`F_GET_SEALS & F_SEAL_SHRINK` on Linux; XNU POSIX SHM `S_IFMT == 0 && st_dev == 0 && st_ino == 0` + `ftruncate == EINVAL` on macOS; `VirtualQuery` `MEM_MAPPED` + `RegionSize` on Windows) is verified before `mmap` / use.

### Adaptive Look-While-Paying State Machine

```mermaid
stateDiagram-v2
    [*] --> ColdStart: sleep_window == None
    ColdStart --> LookActive: first kernel park measures thread CPU cost\n(earned = 2 * SLEEP, own_says.sleeps = 0)
    LookActive --> LookActive: reply arrives within window\n(0 syscalls; skip io lock when earned == 2*SLEEP)
    LookActive --> LookActive: 1 late wait\n(earned -= SLEEP, still >= SLEEP)
    LookActive --> ParkImmediately: 2 consecutive late waits OR peer_says.sleeps == 1\n(earned < SLEEP, own_says.sleeps = 1)
    ParkImmediately --> ParkImmediately: slow / idle waits\n(0% idle CPU via kernel poll on doorbell fd)
    ParkImmediately --> LookActive: 2 fast waits measured via peer SaidOffsets\n(earned >= SLEEP, own_says.sleeps = 0)
```

## Wire Protocol Compatibility (`HRTSHM01`)

Matches `vendor/hyper-raft/crates/hyper-rt/src/shm/{layout.rs,os.rs,ring.rs}` byte for byte:
- **Handshake (Unix):** 16-byte LE `[magic: u64 = 0x48525453484D3031 ("HRTSHM01"), version: u32 = 1, ring_bytes: u32]` + 1 `SCM_RIGHTS` sealed SHM descriptor.
- **Handshake (Windows):** 16-byte LE header + `name_len: u16 LE` (`1..=256`) + UTF-8 `Local\hyper-rt-shm-*` section name; client opens via `OpenFileMappingW`, maps and validates via `VirtualQuery`, and writes 1-byte ACK `0xAC`.
- **Host clock alignment:** `SaidOffsets` (`rang_ns`, `awake_ns`) uses the exact same host clock domain as `hyper-rt::machine::clock::shard_clock_ns` (`mach_continuous_time` scaled by `mach_timebase_info` on macOS, `CLOCK_BOOTTIME` on Linux, `QueryInterruptTimePrecise` on Windows) so cross-process wait attribution agrees to the nanosecond.

## Platform Notes & Constraints

| Platform | Interposer Mechanism | Direct Library / C ABI | Notes |
|---|---|---|---|
| macOS arm64 (`aarch64-apple-darwin`) | `DYLD_INSERT_LIBRARIES` + `__DATA,__interpose` (`src/macos_interpose.c` handles Apple ARM64 `<stdarg.h>` variadic ABI for `fcntl`/`ioctl`) | `libamphora_pq_shm.dylib` / `rlib` | Works out of the box with Homebrew `psql`/`pgbench` (ad-hoc signed, non-hardened). SIP-protected `/usr/bin/*` binaries ignore `DYLD_INSERT_LIBRARIES`. |
| Linux amd64 / arm64 (`*-unknown-linux-gnu`) | `LD_PRELOAD` + `dlsym(RTLD_NEXT, ...)` (includes `ppoll` used by Linux `pgbench`) | `libamphora_pq_shm.so` / `rlib` | Pure Rust (no C compiler required). |
| Windows amd64 / arm64 (`x86_64-pc-windows-msvc`, `aarch64-pc-windows-gnullvm`) | Direct client API / DLL export (`amphora_pq_shm.dll`) | `amphora_pq_shm.dll` / `rlib` | Uses Winsock2 `AF_UNIX`, `OpenFileMappingW`, `VirtualQuery`, `WSAPoll`, and `QueryThreadCycleTime`. |

## Measured Live Results (Apple M5 Max, 18 cores, 128 GiB RAM, macOS 25.4.0)

Tested with unmodified Homebrew `pgbench (PostgreSQL) 19.0` and `psql (PostgreSQL) 19.0` against pre-built Amphora `52f453d9` (`--pg-unix-dir <dir> --pg-shm <dir>/.s.PGSQL.<port>.shm`), comparing identical workloads without vs. with `DYLD_INSERT_LIBRARIES=.../libamphora_pq_shm.dylib`:

| Workload (`pgbench -T 4`, `-M prepared`, scale 1) | Amphora UDS (no shim) | Amphora + `libamphora_pq_shm.dylib` | Speedup vs. UDS | Reference PG 19 (UDS) |
|---|---:|---:|---:|---:|
| SELECT-only `c=1 j=1` (quieter pass) | `119,957 TPS` | `819,097 TPS` | **`6.83×`** | `~91,000 TPS` (`9.0×`) |
| SELECT-only `c=1 j=1` (3-round median, load 13.4) | `63,743 TPS` (`53.4k–73.9k`) | `540,561 TPS` (`510.9k–574.0k`) | **`8.48×`** | — |
| SELECT-only `c=32 j=16` (quieter pass) | `343,368 TPS` | **`5,031,695 TPS`** | **`14.65×`** | `~352,000 TPS` (`14.3×`) |
| SELECT-only `c=32 j=16` (3-round median, load 13.4) | `297,939 TPS` (`296.1k–311.4k`) | `3,687,685 TPS` (`3.65M–4.66M`) | **`12.38×`** | — |
| SELECT-only `c=32 j=8` (quieter pass) | `363,040 TPS` | `4,692,284 TPS` | **`12.92×`** | — |
| SELECT-only `c=32 j=8` (3-round median, load 13.4) | `363,606 TPS` (`363.0k–364.9k`) | `4,352,810 TPS` (`4.20M–4.41M`) | **`11.97×`** | — |
| Pipelined `p=64` `c=32 j=8` (3-round median, `×64` = QPS) | `96,736 TPS` (`6.19M QPS`) | `100,215 TPS` (`6.41M QPS`) | **`1.04×`** (client `libpq` `PGresult` bound) | — |
| Writes `-N` `c=32 j=8` (3-round median, `F_FULLFSYNC`) | `6,656 TPS` (`6,581–6,742`) | `6,772 TPS` (`6,669–6,809`) | **`1.02×`** (disk `F_FULLFSYNC` bound) | — |
| Idle interactive `psql` (`1.5 s` pause over SHM) | — | `real 1.51s`, `user 0.00s`, `sys 0.00s` | `0%` idle CPU | — |
| `pgbench -i -s 1` (100k `COPY` + `VACUUM` + `ADD PRIMARY KEY`) | — | `0.14 s` (100k tuples in `0.02 s`) | 0 errors | — |

Post-optimization `sample` profile at `c=1`:
- `WatchList` / `Vec` allocations inside `select()`: `0` samples (eliminated from `25` samples / `1.1%` wall time).
- Kernel `poll()` inside `select()`: `3` samples over `3,000 ms` (`~0.1%`, `99.9%` zero-syscall user-space waiting).
- Remaining client CPU is dominated by stock `libpq` (`PQisBusy` / `pqParseInput3` / `PQmakeEmptyPGresult` mallocs, `~450 ns/query`) plus server SHM round-trip (`~700 ns/query`), placing stock `pgbench` within `~94%` (`c=1`) and `~89%` (`c=32`) of the physical ceiling.
