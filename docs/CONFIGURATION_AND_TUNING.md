# Amphora Configuration, Self-Tuning Physics & Operations Guide

> **Core philosophy:** Traditional databases hand operators 300+ brittle magic numbers (`shared_buffers`, `checkpoint_timeout`, `election_timeout_ms`, `wal_batch_size`) that go stale the moment traffic shifts or disks age. Amphora rejects arbitrary constants: **every runtime limit, batch wave, eviction tier, concurrency mode, and consensus timeout is derived from live measurements of your actual hardware, filesystem, and network.**
>
> **Companion documents:** [LABS_AND_DEMOS.md](LABS_AND_DEMOS.md) · [INTERNALS.md](INTERNALS.md) · [ARCHITECTURE.md](ARCHITECTURE.md) · [DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md) · [SDKS.md](SDKS.md)

---

## Table of Contents

1. [The Zero-Constant Philosophy: How Amphora Self-Tunes](#1-the-zero-constant-philosophy-how-amphora-self-tunes)
2. [Single-Binary CLI Reference (`amphora` / `amphora.exe`)](#2-single-binary-cli-reference-amphora--amphoraexe)
3. [Security, Authentication & Post-Quantum Hybrid mTLS 1.3](#3-security-authentication--post-quantum-hybrid-mtls-13)
4. [Runtime & Verification Environment Switches (`AMPHORA_*`)](#4-runtime--verification-environment-switches-amphora_)
5. [Platform, OS & Filesystem Guide (Linux, macOS `arm64`, Windows & Edge)](#5-platform-os--filesystem-guide-linux-macos-arm64-windows--edge)
6. [Built-In Observability: `/metrics`, `/healthz` & `/readyz`](#6-built-in-observability-metrics-healthz--readyz)
7. [Production Diagnostic Playbook (Symptom → Metric → Action)](#7-production-diagnostic-playbook-symptom--metric--action)

---

## 1. The Zero-Constant Philosophy: How Amphora Self-Tunes

Why do we refuse to hardcode performance constants inside Amphora? Because a constant tuned on a 256-core NVMe server **breaks** on a 2-core Raspberry Pi, and a timeout tuned on a 0.2 ms LAN **causes election storms** on a 90 ms WAN or a loaded `btrfs`/`NTFS` volume.

Instead, Amphora runs **eight closed-loop, hardware-grounded controllers** that continuously measure physical realities and converge automatically:

```mermaid
flowchart TB
    subgraph Boot ["Boot-Once Hardware Calibration (Zero Hot-Path Syscalls)"]
        MP["MachineProfile & hyper-rt Calibration (40 ms)\nCPU cores · Cache-line size · Physical RAM / cgroup v2\nMonotonic clock resolution · Disk barrier & direct-I/O probe"]
    end

    subgraph StorageLoops ["Local Storage & Execution Controllers"]
        Wave["AdaptiveWaveLaw (WAL Queueing)\nDouble-buffer (k=2) iff cohort apply A > flush F\n2-point affine prediction: T(q) = d1 + ((dm - d1)/(nm - 1))(q - 1)"]
        Cache["SIEVE Page Cache + Unified memory::Budget\n1-bit hand eviction (zero hot-path lock contention)\nHard per-use memory accounting (no OOM surprises)"]
        CC["Online Concurrency Selector (DelayPart / Escrow / SSI)\nTracks live abort rate & key skew -> promotes hot keys\nto Bamboo/Escrow or MV3C partial repair automatically"]
        JIT["Copy-and-Patch JIT Ski-Rental Gate\nCompiles hot VDBE plans (<50 us) only once\nobserved interpreted spend proves payback"]
    end

    subgraph ClusterLoops ["Distributed Consensus & Network Controllers"]
        Live["hyper-liveness + hyper-timing (NFD-E + Lifeguard)\nJointly minimizes unavailability U(eta, alpha, W)\nfrom kernel rx stamps, timer lateness G, flush & MTBF"]
        Patience["Quorum Patience + Late Homework RoundBudget\nLearns follower answer tails & backlog growth rate;\nextends progressing rounds up to election ceiling"]
        Window["2 x BDP Inflight Window + Drain-Bounded Queues\nSizes replication window to 2 repair RTTs;\nbounds LazyLog unordered bytes to target_seal_ns"]
    end

    MP --> StorageLoops
    MP --> ClusterLoops
```

### What Each Self-Tuning Controller Replaces

| Traditional Knob (Other DBs) | Amphora Self-Tuning Replacement | How It Adapts Automatically |
|---|---|---|
| `wal_writer_delay`, `commit_delay` | **`AdaptiveWaveLaw` + Natural Group Commit** | Measures exact cohort apply time ($A$) vs. disk flush time ($F$); coalesces (`k=1`) when disk-bound and double-buffers (`k=2`) whenever $A > F$, with **zero sleep timers** |
| `shared_buffers`, `work_mem` | **Unified Process `memory::Budget` + `SIEVE`** | Reads OS RAM and container **cgroup v2** limits once at startup; charges page cache, sessions, WAL buffers, and FFI handle tables against one shared budget |
| `heartbeat_ms`, `election_timeout_ms` | **`hyper-timing` NFD-E ($\eta, \alpha$) + Ongaro Span ($W$)** | Solves $(\eta, \alpha, W)$ jointly via golden-section search to minimize expected unavailability $U$, grounded in kernel NIC timestamps, timer lateness $G$, disk flush time, and fleet MTBF |
| `rpc_timeout_ms` | **Late Homework `RoundBudget` (`DeadlineExtender`)** | Opens rounds to `max(period, measured_tail)` and grants bounded extensions *only* while `ProgressWitness` proves monotonic replies, never exceeding election ceiling |
| `max_replication_inflight` | **`inflight_window(2 × BDP)`** | Sizes outbound append windows to twice the path's bandwidth-delay product (matching `REPAIR_ROUND_TRIPS = 2`), keeping WAN pipes 100% saturated without bufferbloat |
| `max_wal_size` (replica log) | **Tail-Share Learned Log Limit (`database_log_limit_bytes`)** | Derives database log cap from measured filesystem room and restart-replay share of the `p99.9` tail (`amphora_replica_database_log_limit_bytes`) |
| `max_connections` | **Learned Session Admission Limit (`amphora_daemon_sessions_limit`)** | Derived from file-descriptor budget and per-session memory charge (overridable downward via `--max-connections`) |
| `jit_above_cost` | **Copy-and-Patch Ski-Rental Gate** | Tracks per-statement execution spend and compiles hot plans in `<50 µs` without a single magic planner-cost constant |

---

## 2. Single-Binary CLI Reference (`amphora` / `amphora.exe`)

Amphora ships as **one single self-contained executable** (`amphora` on Linux/macOS `arm64`, `amphora.exe` on Windows `amd64`/`arm64`) containing both the multi-protocol server daemon and the full operator/developer CLI.

### Subcommand Overview

| Subcommand | Role | Examples |
|---|---|---|
| `amphora start` | Runs the unified thread-per-core `hyper-rt` multi-protocol server (PostgreSQL 19 wire + native `Q`/`C`/`R`/`H` mTLS + `AF_UNIX` local owner + `/metrics`, `/healthz`, `/readyz`) | `amphora start --data ./data --pg 127.0.0.1:5432 --metrics 127.0.0.1:9090` |
| `amphora sql` | Interactive REPL or one-shot SQL execution against a local file, data directory, or running daemon (`--dialect sqlite\|postgres`) | `amphora sql ./data --dialect postgres "SELECT version()"` |
| `amphora status` | Inspects health, readiness, active sessions, memory budget, and replica state of a running node | `amphora status 127.0.0.1:9090` |
| `amphora bench` | Runs built-in calibrated OLTP / point-read / write throughput & `p99.9` tail-latency benchmark | `amphora bench --data ./bench-data --rows 100000` |
| `amphora backup` | Archives one database, named by its path, into a new archive directory. Run it with the database closed: while a daemon or an `amphora sql` shell has it open, it is refused with status 2. A path with no database is refused too, and nothing is made. `state.db` and `postgres.db` are archived one at a time | `amphora backup ./data/postgres.db ./backups/2026-12-04-pg` |
| `amphora restore` | Restores an archive as a new database at a path that holds none. `--at-second S` picks the second of an archive that holds several; a PostgreSQL archive holds one | `amphora restore ./backups/2026-12-04-pg ./restored/postgres.db` |
| `amphora serve` / `health` / `ask` / `member` / `drill` | Direct cluster-member operations: Raft membership (`AddLearner`, `Promote`, `Remove`, leadership `transfer`), health checks, and live production fire drills (`drill`) | `amphora health ...` · `amphora member ...` · `amphora drill ...` |
| `amphora postgres` | Standalone PostgreSQL 19 wire listener for a specific database file and roles file | `amphora postgres --listen 127.0.0.1:5432 --roles roles.toml --database app.db` |

### `amphora start` Flag Reference

Every flag in [`crates/amphora/src/daemon.rs`](../crates/amphora/src/daemon.rs). Give each at most once, followed by its value (`--flag VALUE`, never `--flag=VALUE`). An unknown flag, a flag given twice or one without its value ends `amphora start` with status 2 before it opens anything; `amphora start --help` lists them.

| Flag | Default | Description |
|---|---|---|
| `--data DIR` | `./amphora-data` | Data directory holding `state.db` (`SqliteDialect` + `Records` + Raft) and `postgres.db` (`PostgresDialect`). Protected by a single-owner process lock so two daemons can never corrupt the same directory. |
| `--pg ADDR\|off` | `127.0.0.1:5432` (single-node)<br>`off` (when `--peers` is set) | PostgreSQL 19 wire listener address. Supports plaintext (loopback), `SSLRequest` + `SCRAM-SHA-256-PLUS`, and direct TLS with ALPN `postgresql`. |
| `--pg-unix-dir DIR\|off` | `off` | Also serves PostgreSQL 19 on the Unix domain socket `DIR/.s.PGSQL.<port>` (`--pg`'s port, or 5432). `DIR` must be this user's and writable by no one else, as for `--local`. Linux and macOS. |
| `--pg-shm PATH\|off` | `off` | Also serves PostgreSQL 19 to clients on this machine over shared-memory rings, which they reach through the socket `PATH`. Its directory must be this user's and writable by no one else, as for `--local`. |
| `--listen ADDR\|off` | `127.0.0.1:7401` (single-node & peers unless `--listen off`) | Native Amphora wire (`Q`/`C`/`R`/`H`) and Raft peer transport address (TLS 1.3 / mTLS). |
| `--metrics ADDR\|off` | `off` | Lock-free HTTP observability listener serving `/metrics`, `/healthz`, and `/readyz`. |
| `--local PATH\|off\|none` | `<data>/amphora.sock` | Authenticated local `AF_UNIX` owner socket (verifies caller OS UID via peer credentials) for ultra-low-latency same-host CLI and SDK handoff. Bound before storage opens. A socket a killed daemon left at `PATH` is taken over; anything else there (a file, a folder, a link, a live listener) is refused and left as it is. On Linux and macOS the parent directory must be owned by this user and not be writable by its group or others (`chmod go-w`), or the start ends with status 2 before it binds: Amphora removes its sockets only from such a directory, so in any other the next start would find this one's socket in its way. Directories the daemon makes itself are never writable by group or others, whatever the umask. |
| `--peers ID@HOST:PORT,...` | *(single-node)* | Enables replicated Raft cluster mode (`ClusterMode::Replicated`) with the listed peer IDs and addresses. Requires `--node` (refused with exit 2 before opening storage if absent). |
| `--node ID` | *(required with `--peers`)* | Unique, never-reused `u64` Raft node ID for this replica (requires `--peers`). |
| `--durability persisted\|replicated` | `persisted` | Write class of every group this node serves. `persisted`: a commit is acknowledged once it is on a majority's disks. `replicated`: once a majority holds it across `--spanning` fates, some of them in memory. A power loss of every fate at once can then lose the latest acknowledged writes. Requires `--peers` and `--fates`. The folder keeps the class it was made with: a start that states another is refused. |
| `--fates NODE=FATE,...` | *(required with `--durability replicated`)* | What each member fails with (its host, rack or zone), as a label of 1 to 8 ASCII letters, digits, `-` or `_`: `--fates 1=az-a,2=az-b,3=az-c`. Name every member, and state the same labels on every node. Refused with `persisted`. |
| `--spanning N` | `2` | Distinct fates the holders of an acknowledged write must span, at least 2. Refused when the voters span fewer, and with `persisted`. |
| `--region NAME` | *(none)* | Region label used by `Rule::Home` / `Rule::Global` placement and locality-optimized routing (e.g., `us-west`, `eu-central`). |
| `--roles FILE` | loopback default `amphora`/`amphora` | PostgreSQL role & SCRAM credential file. **Mandatory whenever `--pg` binds to a non-loopback address** (fail-closed!). |
| `--max-connections N` | *(auto-derived)* | Caps concurrent client sessions below the auto-derived file-descriptor & memory limit. |
| `--deadline-ms MS` | *(engine default)* | Default server-side operation deadline in milliseconds. |
| `--cert PEM` & `--key PEM` | *(none)* | Server TLS 1.3 certificate chain and private key (must be provided together). Supports live reload without restarting! |
| `--roots PEM` | *(none)* | Client CA bundle enabling **mutual TLS (mTLS)** peer & client certificate verification (`WebPkiClientVerifier`). Requires `--cert` and `--key` (refused with exit 2 before storage opens if either is absent). |
| `--tls-mode required\|optional` | `required` (when `--cert`/`--key` are configured; plaintext without TLS files) | When `--cert` and `--key` are configured, PostgreSQL requires TLS by default unless `--tls-mode optional` is explicitly set. Passing `--tls-mode required` without `--cert` and `--key` fails closed at startup. |
| `--sqlite-engine versioned\|store` | `versioned` on a new standalone folder | Engine that serves `state.db` on a standalone node. A folder stays on the engine that made it, and a replicated node uses the store. |

### Data Directory Layout & Storage Separation

```text
./amphora-data/
├── state.db          # SqliteDialect + Records + native Q/C + Raft replicated state
├── postgres.db       # PostgresDialect + versioned MVCC storage (standalone or Raft-replicated PG 19 wire)
├── raft.log          # hyper-log durable Raft WAL for state.db (barrier-ordered frames, W3D-3b)
├── postgres-raft.log # hyper-log durable Raft WAL for postgres.db (present when --peers + --pg are enabled)
├── secret            # Shared cluster secret, at least 32 bytes: the same file on every node (see "Share the cluster secret")
└── amphora.sock      # Authenticated AF_UNIX local owner handoff socket
```

> **Fail-Closed Safety Note:** Opening two conflicting SQL dialects on the same underlying database file is strictly refused (`s0_3_2_a_second_dialect_on_an_open_database_is_refused`). In replicated cluster mode (`amphora start --peers ...`), `--pg` defaults to `off` so existing SQLite/Records clusters stay unchanged; pass `--pg <addr>` explicitly to enable Raft-replicated PostgreSQL 19 over `<data>/postgres.db` + `<data>/postgres-raft.log`.

### Ready-to-Run Deployment Examples

#### 1. Local Developer / Single-Node Workstation
```bash
# Starts PG 19 wire on 127.0.0.1:5432, local AF_UNIX socket, and Prometheus /metrics on :9090
amphora start \
  --data ./dev-data \
  --pg 127.0.0.1:5432 \
  --metrics 127.0.0.1:9090

# Connect immediately with psql, Python, Node.js, or amphora sql!
psql "postgresql://amphora:amphora@127.0.0.1:5432/postgres"
```

#### 2. Share the cluster secret
Before two nodes exchange a record, each proves to the other that it holds the cluster's secret (HMAC-SHA256 over a fresh challenge; the secret never crosses the link). `amphora start` reads it from `<data>/secret`, and **makes a random one if the file is missing**. Nodes that each made their own refuse each other, the cluster elects no leader, and every query ends at its `--deadline-ms`. So make the file once and copy it into every node's data folder before the first start:

```bash
# On one machine: 64 hex characters, readable by you alone
(umask 077 && openssl rand -hex 32 > secret)

# To each node, as the user that runs amphora
for host in 10.0.1.11 10.0.2.12 10.0.3.13; do
  ssh "$host" 'umask 077 && mkdir -p /var/lib/amphora && cat > /var/lib/amphora/secret' < secret
done
rm secret
```

For three nodes on one machine, [README.md](../README.md) has the commands. mTLS (`--cert`, `--key`, `--roots`) is proved as well as the secret, never in its place. A node that refuses a connection for its secret says so on standard error, at the first refusal and again each time their count doubles:

```text
amphora: refused a connection from 10.0.2.12:52344: it doesn't hold this cluster's secret. Every node needs the same `secret` file in its data folder (1 refused so far)
```

To repair it, stop the nodes, copy one node's `secret` over the others', and start them again.

#### 3. Production 3-Node Multi-Fate Replicated Cluster (Post-Quantum mTLS)
Run one instance per independent physical host / rack / Availability Zone:

```bash
# On Node 1 (Fate / AZ-a: 10.0.1.11)
amphora start \
  --data /var/lib/amphora \
  --node 1 \
  --region us-west-a \
  --listen 10.0.1.11:7432 \
  --peers 1@10.0.1.11:7432,2@10.0.2.12:7432,3@10.0.3.13:7432 \
  --cert /etc/amphora/node1.pem \
  --key /etc/amphora/node1.key \
  --roots /etc/amphora/cluster-ca.pem \
  --tls-mode required \
  --metrics 127.0.0.1:9090
```

---

## 3. Security, Authentication & Post-Quantum Hybrid mTLS 1.3

Amphora is **secure and fail-closed by default**:

1. **Strict TLS 1.3 Only (Zero Downgrade):** Both the daemon (`crates/amphora/src/daemon.rs`) and peer transport (`crates/amphora/src/transport/network.rs`) enforce **TLS 1.3 exclusively** via `hyper-tls` (`aws-lc-rs`) — TLS 1.0, 1.1, and 1.2 are disabled at compile/config time.
2. **Post-Quantum Hybrid Key Exchange by Default:** Protects cluster replication and client traffic against *"harvest now, decrypt later"* quantum adversaries using NIST-standardized ML-KEM hybrid groups in priority order:
   1. **`SECP384R1MLKEM1024`** (ECDH P-384 + ML-KEM-1024 — primary preference)
   2. **`X25519MLKEM768`** (X25519 + ML-KEM-768)
   3. **`SECP256R1MLKEM768`** (ECDH P-256 + ML-KEM-768)
   Paired exclusively with 256-bit AEAD ciphers: **`TLS13_AES_256_GCM_SHA384`** and **`TLS13_CHACHA20_POLY1305_SHA256`**.
3. **Fail-Closed Non-Loopback Authentication:** Binding `--pg` to `0.0.0.0` or any non-loopback IP without `--roles` refuses to start (`NonLoopbackPostgresWithoutRoles`). Over TLS, PostgreSQL clients negotiate **`SCRAM-SHA-256-PLUS`** with TLS channel binding to defeat MITM relay attacks.
4. **Authenticated Peer Identity on Every Raft Frame:** Raft itself does not authenticate RPCs; Amphora binds every Raft `step` to the mTLS verified peer identity, preventing spoofed votes or forged `AppendEntries`.
5. **Live Zero-Downtime Certificate Reload:** Rotating `--cert` / `--key` / `--roots` reloads TLS credentials cleanly in-place without dropping active sessions; every reload attempt increments `amphora_daemon_tls_reloads_total{outcome="ok"|"error"}`.
6. **Authenticated Local `AF_UNIX` Handoff:** `--local` verifies the connecting process's OS UID (`SO_PEERCRED` / `LOCAL_PEERCRED`) and rejects cross-user local connections (`local_peer_rejected`).

---

## 4. Runtime & Verification Environment Switches (`AMPHORA_*`)

Because Amphora self-tunes, production deployments need **almost zero environment variables**. Most `AMPHORA_*` variables belong strictly to CI, chaos testing, and benchmark harnesses:

| Variable | Scope | Purpose |
|---|---|---|
| `AMPHORA_READ_CHECKOUT` | Runtime / A/B | Overrides the reader checkout strategy (`Slots` by default — zero-contention per-core read slots). Keep default in production. |
| `AMPHORA_COMMIT` | Build-time | Embeds exact Git SHA into `amphora --version`. |
| `AMPHORA_POWER_SEEDS` | Verification harness | Seed range `from:count` (default `0:10000`) for the 10,000-seed power-cut durability nemesis (`bench/power_nemesis.sh`). |
| `AMPHORA_POWER_WORKERS` | Verification harness | Parallel worker threads for power-cut nemesis (defaults to host CPU cores). |
| `AMPHORA_ORACLE_SEEDS` | Verification harness | Seeded histories count (default `200`) for the concurrency-control behavioral oracle (`cc_behavioral_oracle.rs`). |
| `AMPHORA_RESHARD_OPS` / `AMPHORA_RESHARD_SEEDS` | Verification harness | Number of automated split/merge/move ops (default `300`) and seeds for resharding zero-loss tests. |
| `AMPHORA_STALL_SECONDS` | Measurement lab | Duration in seconds (default `1800`) for multi-owner disk-stall & quorum-patience measurements. |
| `HYPER_RAFT_SEED` / `HYPER_RAFT_SEEDS` / `HYPER_RAFT_STEPS` | Consensus verification | Reproduces exact deterministic `hyper-raft` simulation schedules (`HYPER_RAFT_SEED=42 cargo test -p hyper-raft`). |

---

## 5. Platform, OS & Filesystem Guide (Linux, macOS `arm64`, Windows & Edge)

Amphora supports **Linux (`amd64`/`arm64`)**, **macOS (`arm64` Apple Silicon ONLY — Intel macOS is not supported)**, and **Windows (`amd64`/`arm64`)** — engineered to scream on both a 2-core edge device and a 256-core NVMe server.

### 5.1 Linux (`amd64` & `arm64` — All Major Distros)

* **Kernel & I/O Ring (`io_uring`):** Use Linux **5.15+** (6.1+ / 6.6+ LTS recommended) to unlock Amphora's registered-buffer **`io_uring`** engine (`CoroBase` async submission + completion rings). On locked-down containers where `io_uring` syscalls are blocked by seccomp, Amphora detects the refusal at boot and falls back cleanly without crashing.
* **NVMe Direct FUA & FDP:** On NVMe drives supporting **Force Unit Access (FUA)** and **Flexible Data Placement (FDP)**, Amphora writes barrier-ordered solo Raft frames in **1 flush** (`W3D-3b`) and tags WAL streams separately from B-tree/columnar compaction streams to slash SSD write amplification.
* **Filesystem Selection (Measured Reality):**
  * **Best overall for production OLTP:** **`ext4`** (mounted `noatime`) or **`XFS`** (mounted `noatime`) on raw NVMe or RAID-10. Predictable `fdatasync` latency (`p99` 1–4 ms).
  * **Caution with `btrfs` & `ZFS` CoW filesystems:** Our real-host stall measurements (`docs/research/owner-stalls.md`) proved that under heavy concurrent load, **`btrfs` `fdatasync` tails spike from 3 ms (calm) to 1.34 s (`p99`) and 5.6 s (`max`)** due to CoW metadata tree serialization! While Amphora's Quorum Patience and `Durability::Replicated(Fates)` absorb those tails safely, for optimal `Persisted` latency on `btrfs` set `chattr +C` (`nodatacow`) on the `--data` directory (before creating files) or place `raft-log/` on a dedicated `ext4`/`XFS` partition.
* **Containers & cgroups v2:** Amphora reads **cgroup v2** memory and CPU quotas directly at startup so `memory::Budget` never exceeds your Kubernetes pod `limits.memory`. Always set `limits.memory == requests.memory` (Guaranteed QoS) and raise file descriptors (`LimitNOFILE=65536` in systemd).
* **Swap & Memory:** Set `vm.swappiness=1` (or disable swap on dedicated DB nodes) so the kernel never pages out `SeqlockPagePool` or Raft state while latency-sensitive writes run.

### 5.2 macOS (`arm64` Apple Silicon Only)

* **Architecture:** Exclusively **`aarch64-apple-darwin`** (M1/M2/M3/M4 series). Intel Macs (`x86_64-apple-darwin`) are explicitly not supported.
* **True Power-Safe 1-Flush Durability (`W3D-3b`):** Plain POSIX `fsync()` on macOS does **not** flush the Apple SSD volatile write cache! Amphora uses **`F_BARRIERFSYNC`** to order WAL frames before confirmation records followed by a **single `F_FULLFSYNC`** — achieving **strict power-cut safety at 1 flush per solo frame** instead of 2!
* **APFS & Memory Hygiene:** Amphora pre-warms its slab allocators and avoids per-commit `mmap`/`madvise(MADV_FREE_REUSE)` thrashing (which our macOS profiling caught burning 15–16% CPU and inflating `libmalloc` magazine RSS by up to 49%). Keep at least 15% free APFS space so APFS copy-on-write metadata allocation never stalls `F_FULLFSYNC`.

### 5.3 Windows (`amd64` & `arm64`)

* **Async I/O Engine:** Automatically probes Windows **`CreateIoRing`** (Windows 11 / Windows Server 2022+) with transparent fallback to **IOCP** on earlier builds.
* **Barriered 1-Flush Durability (`W3D-3b`):** Opens a paired write-through handle directly from the primary handle via Win32 **`ReOpenFile`** (`FILE_FLAG_WRITE_THROUGH`, matching `FILE_FLAG_NO_BUFFERING` policy so Windows Cache Manager never mixes cached and unbuffered handles), racing write-through against `FlushFileBuffers` dynamically via `Costs::flushing_is_cheaper()`.
* **Critical Windows Operator Step — Antivirus Exclusions:** Add your `--data` directory to **Windows Defender real-time scan exclusions** (`Add-MpPreference -ExclusionPath "C:\amphora-data"`). Real-time filter drivers inspecting every WAL write can add 10–50 ms of random `p99` jitter per commit!
* **NTFS Settings:** Disable 8.3 short-name generation and last-access updates (`fsutil behavior set disablelastaccess 1`) on the data volume. Run `amphora.exe start` under Windows Service Control Manager (SCM) with graceful shutdown timeout $\ge 30\text{ s}$ so `Lifecycle` drains in-flight requests cleanly.

### 5.4 Low-Resource / "Toaster" & Edge Deployments (2 Cores, 512 MiB–2 GiB RAM)

Amphora was deliberately engineered to feel effortless on constrained edge devices (Raspberry Pi 4/5 `arm64`, 1–2 vCPU cloud micro-VMs, local developer laptops):
* `MachineProfile` detects core count and available RAM once at boot and scales `hyper-rt` worker shards, `SIEVE` page cache, and `amphora_daemon_sessions_limit` down cleanly — **zero config edits required**.
* Because steady-state queries and Raft heartbeats allocate **0 bytes** and `FfiRowBatch` reuses fixed slabs, RSS stays flat without GC spikes or allocator ballooning.
* On flash/SD-card edge storage, batch writes into transactions of 100–1,000 rows so `AdaptiveWaveLaw` amortizes `fsync` wear across large cohorts.

---

## 6. Built-In Observability: `/metrics`, `/healthz` & `/readyz`

Enabling `--metrics 127.0.0.1:9090` serves three lock-free HTTP endpoints directly from `AtomicU64` counters ([`crates/amphora/src/metrics_http.rs`](../crates/amphora/src/metrics_http.rs)) — **zero locks on the commit path** and strictly bounded label cardinality:

| Endpoint | HTTP Response | Operational Purpose |
|---|---|---|
| `GET /healthz` | `200 OK` | Pure process liveness probe (Kubernetes `livenessProbe`). Returns `200` as long as the daemon event loop is alive. |
| `GET /readyz` | `200 OK` or `503 Service Unavailable` | Traffic readiness probe (Kubernetes `readinessProbe` / load balancer health check). `503` during startup and the graceful `SIGTERM` drain, if a replica is **fenced**, and while a replicated database (`state`, `postgres`) has no leader, since it can then answer no write and no linearizable read. The body says which: `starting`, `draining`, `fenced`, or `postgres: no leader`. The nodes of a new or fully stopped cluster turn ready only once a majority runs, so start them together rather than waiting for each in turn. |
| `GET /metrics` | `200 OK` (Prometheus text 0.0.4) | Full daemon + memory + Raft replica telemetry in standard Prometheus base units (`_total`, `_seconds`, `_bytes`). |

### Complete Prometheus Metric Reference

#### Daemon & Session Metrics
| Metric Name | Type | Labels | Meaning |
|---|---|---|---|
| `amphora_daemon_up` | `gauge` | — | `1` while the daemon process is alive. |
| `amphora_daemon_ready` | `gauge` | — | `1` while `/readyz` answers `200`; `0` when starting, draining, fenced or stopped, or while a replicated database has no leader. |
| `amphora_daemon_sessions_active` | `gauge` | `protocol="pg"\|"native"\|"local"` | Currently open client sessions per protocol. |
| `amphora_daemon_sessions_limit` | `gauge` | — | Current learned (or `--max-connections` capped) session admission ceiling. |
| `amphora_daemon_connections_accepted_total` | `counter` | `protocol="pg"\|"native"\|"local"\|"metrics"` | Total accepted connections since start. |
| `amphora_daemon_connections_refused_total` | `counter` | `reason="full"\|"shutting_down"\|"fenced"\|"memory"` | Refused connections — **alert immediately on rising `fenced` or `memory`!** |
| `amphora_daemon_queries_total` | `counter` | `protocol`, `outcome="ok"\|"error"` | Total executed queries by protocol and outcome. |
| `amphora_daemon_query_duration_seconds_total` | `counter` | `protocol` | Cumulative query duration (divide `rate()` by `rate(queries_total)` for mean latency). |
| `amphora_daemon_inflight_requests` | `gauge` | — | Active operations currently tracked by `Lifecycle` for graceful drain. |
| `amphora_daemon_tls_reloads_total` | `counter` | `outcome="ok"\|"error"` | Live TLS certificate reload attempts — **alert on any `outcome="error"`!** |
| `amphora_daemon_memory_held_bytes` | `gauge` | `use` | Bytes charged to the shared process memory budget broken down by subsystem (`Use`). |
| `amphora_daemon_memory_resident_bytes` | `gauge` | — | OS process Resident Set Size (RSS) in bytes. |
| `amphora_daemon_peer_records_shed_total` | `counter` | — | Outbound Raft peer records shed because a slow/dead peer's queue hit its learned bound (prevents slow followers from OOMing the leader!). |
| `amphora_daemon_metrics_scrapes_total` | `counter` | — | Total `/metrics` scrapes served. |

#### Replicated Consensus & Storage Metrics
| Metric Name | Type | Labels | Meaning |
|---|---|---|---|
| `amphora_replica_commits_total` | `counter` | `db="state"\|"postgres"`, `quorum="classic"\|"held"` | Entries committed as leader per replicated database, split by whether durable disk quorum or multi-fate held quorum won the race! |
| `amphora_replica_flush_backlog_entries` | `gauge` | `db="state"\|"postgres"` | Applied entries waiting on background database-log flush per replicated database. Sustained growth means disk write bandwidth is saturated. |
| `amphora_replica_database_log_bytes` | `gauge` | `db="state"\|"postgres"` | Current replica database log length in bytes per replicated database. |
| `amphora_replica_database_log_limit_bytes` | `gauge` | `db="state"\|"postgres"` | Learned replica database log ceiling derived from filesystem room & restart-tail share per replicated database. |
| `amphora_replica_database_log_restarts_total` | `counter` | `db` | Times the database log was started again from its beginning. |
| `amphora_replica_quorum_patience_seconds` | `gauge` | `db` | How long past its election timeout this leader waits before its quorum check; `0` on a follower. |
| `amphora_replica_quorum_patience_refused_total` | `counter` | `db` | Answer gaps this leader did not learn its patience from, their voter being suspected. |
| `amphora_replica_own_sessions_expired_total` | `counter` | `db` | The owner's own sessions that reached their lease while it led. Many in one term mean the quorum patience is too short. |
| `amphora_replica_local_reads_total` | `counter` | `db` | Reads answered from this replica's own state, asking no leader. |
| `amphora_replica_local_reads_refused_total` | `counter` | `db`, `reason="timeout"\|"fenced"\|"bootstrapping"` | Local reads turned away. |
| `amphora_replica_local_readers_in_use` | `gauge` | `db` | Local readers reading now. |
| `amphora_replica_write_slot_holds_total` | `counter` | `db`, `outcome="forwarded"\|"expired"\|"released"` | Turns this leader held for a follower's refused write, by how each ended. |
| `amphora_replica_write_slot_held_seconds_total` | `counter` | `db` | Seconds this leader held its own writes for those turns. |
| `amphora_replica_write_slot_length_seconds` | `gauge` | `db` | Length of the last such turn. |
| `amphora_replica_apply_yields_total` | `counter` | `db` | Times this replica stopped applying committed entries to take a record from a peer. It rises with write load on a follower, whose applies come in bursts after each log flush. |
| `amphora_replica_raft_log_entries` | `gauge` | `db` | Entries this replica's Raft log holds. |
| `amphora_replica_raft_log_limit_entries` | `gauge` | `db` | The most entries its Raft log retains: what 64 MiB of index finds, 1,048,576. A replica compacts its log before it reaches this. |
| `amphora_replica_raft_log_bytes` | `gauge` | `db` | Bytes of applied entries its Raft log holds. |
| `amphora_replica_raft_log_limit_bytes` | `gauge` | `db` | The most bytes of entries its Raft log retains, 512 MiB. |
| `amphora_replica_raft_log_stalled_seconds_total` | `counter` | `db` | Seconds its Raft log took no write for want of room. Every write waits meanwhile, so a healthy group stays at 0; if it rises, the database's flushes are slower than the writes. |
| `amphora_replica_compactions_total` | `counter` | `db`, `reason="image"\|"filling"\|"stalled"\|"asked"` | Raft log compactions, by why each began. `stalled` is one that came too late. |
| `amphora_replica_snapshots_total` | `counter` | `db`, `direction="out"\|"in"`, `outcome="completed"\|"cancelled"\|"rejected"` | Copies of the whole database sent to a member (`out`) or received (`in`), by how each ended. A member that is new, was away for long, or can't keep up is sent one; a healthy member needs none. |
| `amphora_replica_snapshot_bytes_total` | `counter` | `db`, `direction="out"\|"in"` | Bytes of those copies. |

The five replica histograms are served beside them, each as its `_bucket`, `_sum` and `_count` series with `db`: `amphora_replica_flush_seconds`, `amphora_replica_checkpoint_seconds`, `amphora_replica_batch_writes`, `amphora_replica_wave_seconds`, which adds `part`, and `amphora_replica_record_wait_seconds` ([replication.md, "Metrics"](design/replication.md)).

`amphora_replica_record_wait_seconds` is how long a peer's record waits in this replica's queue. In the `replicated` class a commit with three members needs both followers' answers from memory, so a follower whose p99 rises here slows the leader's commits by as much: the leader shows it as `amphora_replica_wave_seconds{part="quorum"}`.

---

## 7. Production Diagnostic Playbook (Symptom → Metric → Action)

| # | Symptom | Key Metrics to Check First | Likely Root Cause | Immediate Operator Action |
|---|---|---|---|---|
| **1** | **Clients rejected with `MemoryBudget` or `Busy`** | `amphora_daemon_connections_refused_total{reason="full"\|"memory"}` & `amphora_daemon_memory_held_bytes{use}` | Session limit hit, unclosed cursors/branches pinning memory, or container cgroup limit too small | Inspect `use` breakdown; fix leaked client handles (`with` / `await using`); raise container memory limit or add a connection pooler |
| **2** | **Node stops serving traffic (`/readyz` = `503`)** | `amphora_daemon_ready == 0`, `amphora_daemon_connections_refused_total{reason="fenced"}` | Replica was fenced (contradictory fate map, removed from membership, or reshard cutover fence) | Check daemon logs for exact `Refusal::Fenced` reason; reconcile membership / fate config or route traffic to new group owner. When the body is `<db>: no leader`, a majority of that group is down or unreachable: see 11 |
| **3** | **Write `p99` / `p99.9` suddenly jumps from 2 ms to 200+ ms** | `amphora_replica_commits_total` (drop in `held` share), `amphora_replica_flush_backlog_entries` | A peer is suspected by `hyper-liveness` (forcing fallback from fast `Replicated` held quorum to disk flush), OR local disk is stalling (e.g., btrfs CoW / Windows Defender / dying SSD) | Check peer liveness & `dmesg`/SMART on all 3 voters; verify Defender exclusions on Windows or `nodatacow`/ext4 on Linux |
| **4** | **Leader changing repeatedly ("flapping")** | `FlappingStatus` logs, `amphora_daemon_peer_records_shed_total`, `amphora_replica_flush_backlog_entries` | Chronic packet loss, severe asymmetric partition, or extreme host CPU starvation stalling the leader's owner thread | Inspect NIC drops/retransmits (`ethtool -S` / `netstat -s`), check CPU steal/cgroup throttling, verify heartbeats aren't hitting a misconfigured firewall |
| **5** | **Leader shedding peer records** | `rate(amphora_daemon_peer_records_shed_total[5m]) > 0` | One follower is offline or severely slower than leader's write rate; leader is protecting its own RAM by shedding excess outbound frames (follower will catch up via log/snapshot once healthy) | Identify the lagging/down follower via `amphora health`; restore network or replace dead disk |
| **6** | **Follower write retries spiking** | `amphora_daemon_queries_total{outcome="error"}`, `replication.write_slot_*` telemetry | High contention on same hot keys from follower + leader simultaneously | Route heavy hot-key writers directly to the group leader (or batch commutative counter updates so Bamboo/Escrow eliminates conflicts) |
| **7** | **Disk usage growing steadily on a replica** | `amphora_replica_database_log_bytes` approaching `amphora_replica_database_log_limit_bytes` | Background checkpoint/compaction blocked by a long-running open read transaction or abandoned speculative branch | Find and close long-lived idle read transactions/cursors; check disk I/O saturation |
| **8** | **Clients see `UnknownOutcome` (`08007`)** | Correlate with leader transfer, crash, or network blip timestamps | Leader failed or connection dropped *after* write submission and before acknowledgement | Expected under crash/partition — confirm application uses idempotency keys (see [SDKS.md §6](SDKS.md#6-error-model-postgresql-19-sqlstates--safe-retries)) |
| **9** | **TLS certificate rotation failing** | `amphora_daemon_tls_reloads_total{outcome="error"} > 0` | New PEM file unreadable, key/cert mismatch, or expired CA chain (daemon kept previous valid cert live!) | Inspect error log (`native_mtls_failed` / reload error), fix PEM permissions/chain, re-trigger reload before old cert expires |
| **10** | **`Record::Uncertain` or `Corrupt` logged** | Storage / `hyper-log` error logs | Silent disk bit-rot or non-power-safe storage cache violating write barriers | **Take node offline immediately** (add replacement learner → promote → remove bad node); run SMART/NVMe diagnostics on hardware |
| **11** | **A new cluster never elects a leader; every query times out** | `refused a connection ... doesn't hold this cluster's secret` on standard error (event `cluster_secret_refused`) | The nodes hold different `<data>/secret` files: each made its own at its first start | Copy one node's `secret` into every data folder and restart ([Share the cluster secret](#2-share-the-cluster-secret)) |
| **12** | **`amphora start` exits 2 on `SIGTERM`: `stopped with replicated writes answered from memory and not settled on disk`** | Standard error names each database and why | With `--durability replicated`, this node stopped before its disk held all it had acknowledged from memory, within `--deadline-ms` (a stalled disk, or a node itself still catching up after a crash) | Start the group's other nodes first, then this one: it votes again once their leader has shown it where the log ends. If every node reported it, keep every data folder and don't remove any: no majority can prove it holds the last writes |
