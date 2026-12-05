# Amphora Unified Concurrency, Write & Log Architecture (`docs/CONCURRENCY_DESIGN.md`)

> **Status:** Proposed unified architectural plan (standalone design specification; leaves the T1 decision index [docs/design.md](design.md) untouched until phases land and record evidence per `CLAUDE.md §5`).  
> **Scope:** Replaces Amphora's legacy single-writer WAL path, rejected Turso skiplist MVCC (`crates/engine/mvcc/`), global-mutex versioned commit path (`crates/engine/storage/versioned/`), page-level replicated read-sets (`crates/amphora/src/replication/readsets.rs`), and SQL-table cross-group 2PL (`crates/amphora/src/xgroup/`) with **one dialect-agnostic, unbundled, lock-free, event-driven concurrency and log engine** serving **SQLite (`SqliteDialect`)**, **PostgreSQL 19.0 (`PostgresDialect`)**, and **`Records` API** on **one code path** from a toaster laptop to 256-core NVMe servers to 100k–1M shards across global regions.

---

## 0. Architectural Doctrine & Non-Negotiable Engineering Laws

Passing unit tests and a small median bump is a **failure**. Every phase and item in this document is judged against **order-of-magnitude (≥ 10×) competitiveness** at every scale (1 → 10,000+ clients; 1 node → 3 replicas → 100k–1M groups; embedded laptop → multi-region fleet) across **p50, p99, p99.9, max, and dispersion (`σ`, `CV`, `p99 − p50`)**.

### The Five Optimization Laws (Applied in Strict Priority Order)
1. **Don't do the work:** Zero read-bookkeeping on read-only snapshots; zero Resolver validation for read-only transactions; zero `EvalPlanQual` or PG SSI overhead on `SqliteDialect`; zero in-place undo or checkpoint `corrections()` pauses; commutative escrow deltas eliminate read-modify-write conflicts outright.
2. **Do less of the work:** Row-level redo deltas instead of 4 KiB full page images; inline 8-byte `VersionHandle` inside leaf cells instead of side-table hash lookups; O(1) write-buffer truncation for savepoints/aborts instead of B-tree re-descents; encode + checksum commit records **once** and zero-copy forward through log, overlay, storage, columnar, and feeds.
3. **Make the work faster:** Safe-Rust atomic-word seqlocks for B-link page reads (zero shared cache-line dirtying); `#[repr(align(128))]` cache-line isolation (covering both 64 B x86_64 spatial prefetch pairs and 128 B Apple Silicon lines); pre-warmed contiguous dTLB-friendly slab arenas; key-head prefix comparison; flat non-recursive loops.
4. **Do the work later:** Async key-partitioned B-link materialization, async columnar/index upkeep, lazy Steam interval GC off the commit path, copy-on-update checkpoints off the commit path.
5. **Spread the work out:** Core-pinned single-owner Lock-Free Resolvers, per-core redo lanes, hierarchical thread-local memory budget leases, Caracal split-on-demand for skewed batches, regional `Rule::Home` Detock logs.

### The Four Allocation, Tail & Hardware Laws
1. **Allocate as little as possible:** Steady-state OLTP transactions run at **0 heap allocations/txn** (reusable contiguous `TxnArena` slabs, flat offset/len slices, zero nested `Vec<Vec<u8>>`).
2. **Avoid reallocating:** Pre-sized, byte-bounded slabs and power-of-two segmented arrays (`OnceLock<Box<[T]>>`) that grow by appending segments—never copying or moving prior memory, never triggering macOS `libmalloc` magazine fragmentation or per-commit `madvise` VM-lock churn.
3. **Never repeat work:** Encode once, hash once, parse once (statement cache), discover hardware limits once at boot (never `sysconf`/`sysctlbyname` on hot paths), refresh hot resident pages in place on commit (never evict hot pages to force WAL `pread` stampedes).
4. **Curb the tail (`p99.9` and `σ`), not just median:** Every gate treats `σ`, `CV`, `p99 − p50`, `p99.9`, and `max` as first-class release criteria equal to median throughput.

### Absolute Structural Constraints (`CLAUDE.md` + Systems Mandate)
- **Zero runtime `Arc` on hot paths:** Replace `Arc::clone`/refcount ping-pong with epoch-pinned borrowed lifetimes (`&'g T`), generational `u32`/`u64` slab handles, and single-owner core-pinned actors.
- **Zero `Mutex` / `RwLock` on hot paths:** Replace with single-owner sharding, wait-free SPSC/MPSC rings, atomic seqlocks, and core-local atomic slots.
- **100% Event-Driven:** Zero polling loops, zero sleep loops, zero arbitrary timers on any read, write, replication, or contention path. Every wait parks on an intrusive indexed wait-node bell rung directly by the satisfying transition.
- **Zero Arbitrary Constants:** Every queue depth, batching wave split (`A > F`), working-set cache knee (2Q/ARC ghosts), hot-key escalation threshold, and WAN timestamp lookahead is **learned from measured runtime signals** or derived directly from hardware/API bounds.
- **OS & Platform Agnostic Across All Supported Targets (Toaster → Server):** First-class support across **Windows (`amd64`, `arm64`)**, **macOS (`arm64` / Apple Silicon only — Intel macOS `x86_64-apple-darwin` is explicitly not supported)**, and **all major flavors of Linux (`amd64`, `arm64`, 4 KiB / 16 KiB / 64 KiB kernels, ext4 / xfs / btrfs / zfs)**. Zero `unsafe` in engine concurrency/storage logic (only named OS I/O seams behind `cfg` with portable fallbacks per `CLAUDE.md §12`); zero panics (`unwrap`/`expect`/`panic!`/slice-indexing/unchecked arithmetic forbidden per §1); zero runtime recursion (§11); every resource byte-bounded with typed refusals (§2–§3).

---

## 1. End-to-End Unified Architecture

```mermaid
flowchart TD
    subgraph Frontends["Thin Dialect Frontends (Zero Concurrency Logic)"]
        SQLite["SqliteDialect\n(Embedded / serve Write batches / DEFERRED|IMMEDIATE|EXCLUSIVE|CONCURRENT)"]
        PG["PostgresDialect\n(PG 19.0 Wire / RC | RR | SER / FOR UPDATE / EvalPlanQual / Portals)"]
        Rec["Records API\n(Typed CAS / Watches / Merkle Audit)"]
    end

    Policy["Uniform Envelope: (Snapshot, ReadSpans, WriteBuffer, TxnPolicy)"]
    SQLite --> Policy
    PG --> Policy
    Rec --> Policy

    Classifier["HDCC Shape Classifier (Pure Core, Sans-IO)\nRoutes by tx shape & live hot-key EWMA, NOT dialect"]
    Policy --> Classifier

    subgraph LaneA["Lane A: Interactive / Dynamic Execution"]
        BufExec["Buffered MVCC Execution on Safe-Rust Seqlock B-Link Frames\n(0-alloc TxnArena; O(1) savepoint truncation; 0 in-place dirty pages)"]
        LockMgr["Event-Driven Intrusive Row-Lock Wait Queue\n(EvalPlanQual + Bamboo Early Lock Retire + Iterative Deadlock Check)"]
        BufExec --> LockMgr
    end

    subgraph LaneB["Lane B: One-Shot / High-Skew Deterministic Fast Lane"]
        Caracal["Local Contention Engine\n(Caracal Batch-Append + Split-on-Demand + Escrow Commutative Deltas)"]
        Detock["Multi-Region Coordinator\n(Detock Opportunistic HLC Lookahead + Iterative Tarjan SCC)"]
        Caracal --> Detock
    end

    Classifier -->|"Interactive / Dynamic Keys / Portals"| BufExec
    Classifier -->|"One-Shot Known Keys / Hot-Key Escalation"| Caracal

    subgraph Unbundled["Unbundled Transaction Spine (In-Process Laptop -> Sharded Fleet)"]
        Resolvers["Core-Pinned Sharded Lock-Free Resolvers / Adjudicators\n(Single-owner arena interval trees + PG SSI + local RAW reordering)"]
        VLog["Delos-Style VirtualLog\n(Local NVMe Loglets [A>F queueing law] | hyper-raft | Regional/Global Loglets)"]
        Resolvers -->|"Single-Encode Row-Level Redo + Metadata Ops + HLC Stamp"| VLog
    end

    LockMgr --> Resolvers
    Detock --> Resolvers

    subgraph Materialize["Async Zero-Copy Materialization & Read Tier"]
        Overlay["Lock-Free Committed Log-Tail Overlay\n(0-Wait Read-Your-Writes on Leader & Followers)"]
        Storage["Alhomssi-Leis B-Link MVCC\n(Inline 8B VersionHandle + Segmented Undo Slabs + Graveyard Index)"]
        Downstream["Columnar Copies | Merkle Audit | Records Change Feeds"]
        VLog --> Overlay
        VLog --> Storage
        VLog --> Downstream
    end
```

### Current Bottlenecks Explicitly Retired by This Plan
| Existing Bottleneck | Location in Tree Today | Retired By |
|---|---|---|
| Global `Clock::publish: Mutex<Ts>` serializing validation, redo encoding, XXH3, columnar fan-out, and DDL | [version.rs:99,673-686,1691-1736](../crates/engine/storage/versioned/version.rs#L1691-L1736), [durable.rs:990-1009](../crates/engine/storage/versioned/durable.rs#L990-L1009) | **Items 1.5, 3.1, 3.2** |
| Global `Clock::open`, `Clock::writing`, `Budget::held` mutexes & `Versioned::trees` `RwLock<Vec<Arc<VTree>>>` refcount bounce | [version.rs:102-108,176,1434](../crates/engine/storage/versioned/version.rs#L95-L109) | **Items 1.1, 1.2** |
| Unconditional `VTree::heads` `Mutex<FxHashMap<Vec<u8>, Head>>` on `VTree::get` & per-row `Vec<u8>` allocations | [version.rs:931,1000-1003,1117-1150](../crates/engine/storage/versioned/version.rs#L1000-L1003) | **Item 1.3** |
| Shared `RwLock` latch ping-pong on B-link leaves & per-commit `madvise` VM-lock churn | [pool.rs:42-52](../crates/engine/storage/versioned/pool.rs#L42-L52), [buffer_pool.rs](../crates/engine/storage/buffer_pool.rs) | **Item 1.4** |
| First-Writer-Wins abort storms, missing `READ COMMITTED`/EvalPlanQual, in-place abort re-descents, dual-pager header split | [version.rs:1112,2025-2050](../crates/engine/storage/versioned/version.rs#L1112-L1115), [switch.rs:11-16](../crates/engine/storage/versioned/switch.rs#L11-L16) | **Items 1.5, 2.1–2.4** |
| Single-writer SQLite WAL `Actor`, P6 `pause_apply`, coarse 4 KiB page `readsets.rs`, SQL-table No-Wait 2PL `__amphora_xg_lock` | [store.rs](../crates/amphora/src/store.rs), [replication.md:2808,3067](design/replication.md#L3067-L3150), [xgroup/coordinator.rs](../crates/amphora/src/xgroup/coordinator.rs) | **Items 3.1–3.4, 4.1–4.4** |

---

## Phase 0: Measurement, Hardware Probes & Behavioral Truth Harness

> **Goal:** Establish mechanical falsification before altering a single concurrency primitive. No phase may land on median-only improvements or noisy time-boxed runs.

### Item 0.1 — Fixed-Work Allocation, Tail-Dispersion, Cache & TLB Gate Harness
**Description:** Build a deterministic, fixed-work benchmark & profiler harness (`bench/cc_gate`) that runs identical warmed transaction counts across both CPU-only (`synchronous=OFF`, `CLOCK_THREAD_CPUTIME_ID`) and full-durability (`synchronous=FULL` / platform flush) regimes. Measures and gates: throughput, `p50`, `p99`, `p99.9`, `max`, `σ`, `CV`, `p99 − p50`, exact global-allocator count and bytes/txn (via counting allocator shim in bench binary), syscall counts (`pread`, `pwrite`, `fsync`, `mmap`, `madvise`), RSS/footprint, and hardware performance counters where available (`dTLB-load-misses`, `LLC-load-misses`, `perf c2c` HITM lines on Linux; Apple PMU / `sample` / `vmmap` on macOS; ETW/PMC on Windows).

**Implementation Example:**
```rust
/// Fixed-work, zero-drift benchmark measurement window (bench-only harness).
/// Separates CPU execution work from OS durability waits and records full dispersion.
#[derive(Debug, Clone, Copy)]
pub struct WorkReport {
    pub txns: u64,
    pub cpu_ns_per_txn_p50: u64,
    pub wall_ns_p50: u64,
    pub wall_ns_p99: u64,
    pub wall_ns_p999: u64,
    pub wall_ns_max: u64,
    pub stddev_ns: f64,
    pub cv: f64,
    pub allocs_per_txn: f64,
    pub alloc_bytes_per_txn: f64,
    pub wal_bytes_per_row: f64,
    pub aborts_total: u64,
    pub rss_peak_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct RegressionGuard {
    /// Rejects any change whose p99, p99.9, σ, or allocs/txn regresses past noise floor.
    pub max_ratio_p50: f64,
    pub max_ratio_p99: f64,
    pub max_ratio_p999: f64,
    pub max_ratio_stddev: f64,
    pub max_alloc_delta_per_txn: f64,
}
```

**Exacting Acceptance Criteria:**
- Re-running the same binary twice on a quiet host (`loadavg < 2`) yields `CV ≤ 3%` on CPU-only fixed-work runs and `≤ 10%` on durable `p99` (`T-T1.2.1`).
- Every run verifies an exact analytical post-state checksum (e.g., conservation of account balances + row count + `PRAGMA integrity_check`) before reporting numbers.
- Harness runs identically across **Linux (`amd64`, `arm64`)**, **macOS (`arm64` Apple Silicon only; Intel macOS unsupported)**, and **Windows (`amd64`, `arm64`)**.
- Any commit with `+0.1` extra allocations/txn on warmed hot paths or `> 1.05×` regression in `p99.9` or `σ` fails the gate automatically, even if median throughput improved.

**Exhaustive Behavioral Test Scenarios:**
- **S0.1.1 (Allocation trap detection):** Inject a single 64-byte `Vec::with_capacity` inside a hot read/write path; expect the gate to catch `+1.0 allocs/txn` deterministically and fail.
- **S0.1.2 (Tail-spike masking detection):** Inject a synthetic 20 ms stall into 0.5% of commits while improving 99.5% of commits by 15%; expect `p50` to improve yet the gate to FAIL on `p99.9` and `σ`.
- **S0.1.3 (Silent corruption detection):** Mutate one committed row's value by `+1` while preserving total row count; expect the analytical post-state oracle to fail before any benchmark score is emitted.
- **S0.1.4 (Toaster hardware portability):** Run under a cgroup/VM constrained to 2 vCPUs and 512 MiB RAM; expect the harness to complete cleanly with zero OOM kills and bounded footprint.

---

### Item 0.2 — Boot-Once Hardware Topology & OS Seam Discovery
**Description:** Replace any scattered or hot-path OS queries (`sysconf`, `sysctlbyname`, `GlobalMemoryStatusEx`) with a single immutable `MachineProfile` initialized once at process start (`OnceLock<MachineProfile>`). Discovers OS virtual page size (4 KiB / 16 KiB / 64 KiB), physical/cgroup memory ceiling, logical core count, L1d/L2d sizes (or portable conservative fallback when OS hides them), and platform durability primitive (`io_uring` linked write+fsync on Linux, `F_BARRIERFSYNC`/`F_FULLFSYNC` on macOS, `FlushFileBuffers`/IOCP on Windows). Exposes zero magic constants: every downstream slab size, shard count, and eviction budget derives from `MachineProfile`.

**Implementation Example:**
```rust
/// Discovered once per process; immutable thereafter (0 syscalls on any hot path).
#[derive(Debug, Clone, Copy)]
pub struct MachineProfile {
    pub cores: usize,
    pub os_page_bytes: usize,
    pub memory_limit_bytes: u64,
    pub l1d_bytes: usize,
    pub l2_bytes: usize,
    pub large_page_bytes: Option<usize>,
    pub durability_kind: DurabilityKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityKind {
    LinuxIoUring,
    PosixFdatasync,
    MacOsFullFsync,
    WindowsFlushBuffers,
}

impl MachineProfile {
    /// Power-of-two shard count matching machine parallelism (min 1, never oversharded on toasters).
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.cores.next_power_of_two().max(1)
    }

    /// Aligns slab allocations to OS page or large-page boundaries to maximize dTLB reach.
    #[must_use]
    pub fn slab_align_bytes(&self) -> usize {
        self.large_page_bytes.unwrap_or(self.os_page_bytes).max(self.os_page_bytes)
    }
}
```

**Exacting Acceptance Criteria:**
- Exactly **0** OS topology/memory syscalls occur during any steady-state query, commit, or allocation reservation.
- On macOS (`arm64` Apple Silicon, 16 KiB OS pages, 128 B cache lines), Linux (`amd64`/`arm64`, 4 KiB / 16 KiB / 64 KiB pages across ext4/xfs/btrfs/zfs), and Windows (`amd64`/`arm64`, 4 KiB pages / large pages, NTFS/ReFS), slab alignment and durability primitives adapt automatically from `MachineProfile` with zero hardcoded magic numbers and zero Intel macOS assumptions.
- When cgroup memory limits are lower than host physical RAM, `memory_limit_bytes` strictly reflects the smaller bound.

**Exhaustive Behavioral Test Scenarios:**
- **S0.2.1 (Hot-path syscall zero):** Trace a 10,000-transaction workload; verify zero `sysconf`/`sysctl`/`meminfo` calls after startup.
- **S0.2.2 (Cgroup v2 / v1 / rlimit clamp):** Feed synthetic `/proc/self/cgroup`, `memory.max`, and `rlimit` inputs to the pure parser; verify the tightest bound always wins and corrupt/missing OS inputs return a typed refusal rather than guessing a constant.
- **S0.2.3 (1-core toaster scaling):** Override `MachineProfile { cores: 1, memory_limit_bytes: 64 * 1024 * 1024, .. }`; verify shard counts collapse to 1 (zero wasted multi-shard memory) and all budgets scale proportionally.

---

### Item 0.3 — Unified Multi-Dialect & Multi-Scale Behavioral Correctness Oracle
**Description:** Unify Amphora's existing correctness verifiers into one reusable black-box behavioral oracle suite run identically across `SqliteDialect`, `PostgresDialect`, and `Records` at 1 node, 3 nodes, and 3 regions:
1. **Elle isolation verifier** (`G0`, `G1a`, `G1b`, `G1c`, `G-single`, `G2`, strict serializability real-time edges) over ≥ 10,000 seeded concurrent histories.
2. **PostgreSQL 19.0 isolation suite** (all 139 specs under `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`) + `pgbench` TPC-B balance conservation.
3. **SQLite concurrency, savepoint, `ON CONFLICT`, and crash-consistency suite** (Turso/SQLite regression tests + `BEGIN DEFERRED|IMMEDIATE|EXCLUSIVE|CONCURRENT`).
4. **Deterministic power-cut / nemesis simulator** crashing at every disk write/flush boundary, packet drop, reorder, and region outage over ≥ 10,000 seeds.

**Implementation Example:**
```rust
/// Black-box behavioral contract every concurrency phase must satisfy identically.
pub trait BehavioralTarget {
    fn dialect(&self) -> DialectKind;
    fn run_history(&mut self, seed: u64, ops: &[HistoryOp]) -> Result<HistoryTranscript, Refusal>;
    fn crash_and_recover(&mut self, cut: PowerCutPoint) -> Result<(), Refusal>;
    fn verify_invariants(&mut self) -> Result<(), InvariantViolation>;
}
```

**Exacting Acceptance Criteria:**
- `0` anomalies across 10,000 Elle seeds on `SERIALIZABLE` (strict serializability across SQLite, PG, and `Records`).
- `0` acknowledged commits lost and `0` uncommitted/aborted mutations visible after crash recovery across 10,000 power-cut seeds.
- Identical observable transcripts across 1-node, 3-node, and 3-region deployments for the same deterministic workload corpus (`AC-T1.11.4`).

**Exhaustive Behavioral Test Scenarios:**
- **S0.3.1 (Non-vacuity mutant checks):** Run the oracle against intentionally weakened controls (Snapshot Isolation for G2 write-skew; dropped `fsync` for lost-commit; stale read without RYW token); expect every mutant to be caught with nonzero anomaly counts.
- **S0.3.2 (Cross-dialect mixed isolation):** Concurrently execute `SqliteDialect`, `PostgresDialect`, and `Records` transactions against overlapping keys on the same underlying database; verify strict serializability across all three clients simultaneously.

---

## Phase 1: Ruthless Lock, `Arc` & Allocation Purge in Local Storage (`crates/engine/storage/versioned/`)

> **Goal:** Eliminate every hot-path `Mutex`, `RwLock`, `Arc`, per-row heap allocation, and in-place uncommitted mutation from the local storage engine while keeping 100% safe Rust and full >RAM NVMe eviction.

### Item 1.1 — Lockless Epoch-Pinned `TreeTable` & Cache-Line-Isolated `WorkerSlot` Watermarks
**Description:**
- Delete `Versioned::trees: RwLock<Vec<Option<Arc<VTree>>>>` ([version.rs:1434](../crates/engine/storage/versioned/version.rs#L1434)). Replace with an append-only segmented `TreeTable` (bucketed `OnceLock<Box<[OnceLock<VTree>]>>`, identical to `pool.rs`'s `Slots`) where each slot carries an `AtomicU8` live/dropped state. Dropping a tree marks it `DROPPED` and retires its memory only once all active worker epochs advance past the drop epoch—returning `&'g VTree` borrowed for the worker's epoch pin (**zero `Arc::clone`, zero `RwLock`, zero cache-line writes**).
- Delete `Clock::open: Mutex<Open>` and `Clock::writing: Mutex<Writing>` ([version.rs:102-106](../crates/engine/storage/versioned/version.rs#L102-L106)). Replace with a cache-line-isolated `#[repr(align(128))]` per-worker slot array (`WorkerTable`). Opening/closing a snapshot or marking a tree write is a single store to the caller's own cache line; GC computes the low watermark and open-snapshot set by reading the bounded slot array asynchronously off the hot path.
- Delete `Clock::states: Vec<Mutex<FxHashMap<u64, State>>>` ([version.rs:101](../crates/engine/storage/versioned/version.rs#L101)). Replace with a direct-indexed lock-free `TxnStatusTable` (segmented `AtomicU64` words encoding `Open | Committed(ts) | Aborted`, reclaimed by epoch)—resolving a writer is **one `AtomicU64::load(Acquire)`**.

**Implementation Example:**
```rust
/// 128-byte aligned to prevent false sharing on both 64B x86_64 (spatial prefetch pair)
/// and 128B Apple Silicon M-series cache lines.
#[repr(align(128))]
pub struct WorkerSlot {
    /// Active snapshot timestamp, or u64::MAX when idle (written only by owning worker).
    snap_ts: AtomicU64,
    /// Active epoch for lockless reclamation (0 = unpinned).
    epoch: AtomicU64,
    /// Bitset/generation for active writer tracking without a global mutex.
    writing_gen: AtomicU64,
}

/// Lifetime-bound pin: borrows trees and undo slabs with zero Arc refcount traffic.
pub struct EpochGuard<'a> {
    slot: &'a WorkerSlot,
    pub snap_ts: u64,
}

impl<'a> EpochGuard<'a> {
    /// Opens a snapshot with one atomic store to the worker's own private cache line.
    /// Re-checks `visible` once after publishing `snap_ts` so GC can never prune
    /// versions needed by this snapshot (zero mutexes, race-free).
    ///
    /// Platform optimization seam: on Linux (`membarrier(PRIVATE_EXPEDITED)`) and Windows
    /// (`FlushProcessWriteBuffers`), the rare GC sweep can issue an asymmetric barrier so
    /// hot readers drop even the hardware `SeqCst` fence to a `Relaxed` store + compiler fence;
    /// macOS (`arm64`) and portable fallback use the `SeqCst` re-check below.
    pub fn enter(slot: &'a WorkerSlot, visible: &AtomicU64, global_epoch: &AtomicU64) -> Self {
        let ep = global_epoch.load(Ordering::Acquire);
        slot.epoch.store(ep, Ordering::Release);
        loop {
            let v1 = visible.load(Ordering::Acquire);
            slot.snap_ts.store(v1, Ordering::SeqCst);
            let v2 = visible.load(Ordering::Acquire);
            if v1 == v2 {
                return Self { slot, snap_ts: v1 };
            }
        }
    }
}

impl Drop for EpochGuard<'_> {
    fn drop(&mut self) {
        self.slot.snap_ts.store(u64::MAX, Ordering::Release);
        self.slot.epoch.store(0, Ordering::Release);
    }
}
```

**Exacting Acceptance Criteria:**
- `0` mutex acquisitions and `0` `Arc::clone` / atomic refcount updates on `snapshot()`, `close_snapshot()`, `tree(id)`, and `resolve(writer)`.
- Snapshot open+close latency ≤ 15 ns p50 and ≤ 50 ns p99.9 at 32–128 concurrent threads with **linear scaling** (no cross-core HITM cache-line bouncing under `perf c2c`).
- Safe against the begin-vs-GC watermark race (`version.rs` line 221) proven under Loom / Shuttle model checking.

**Exhaustive Behavioral Test Scenarios:**
- **S1.1.1 (Concurrent snapshot vs. aggressive GC):** 32 readers open/close snapshots continuously while 32 writers churn 100 keys and an aggressive collector prunes every commit; expect 0 missing versions, 0 torn reads, and bounded memory.
- **S1.1.2 (Concurrent `DROP TABLE` while scanning):** One transaction drops a table while 16 readers scan it on older snapshots; expect every older snapshot to finish reading all rows cleanly, new transactions after drop to receive a typed `NoSuchTable` refusal, and dropped tree memory to reclaim once the last older snapshot closes.
- **S1.1.3 (Worker slot exhaustion / boundedness):** Attempt to open more concurrent workers than the configured descriptor/worker ceiling; expect a typed `TooManyConnections` / `Full` refusal, never unbounded growth or panics.
- **S1.1.4 (Loom/Shuttle concurrency proof):** Exhaustively interleave `EpochGuard::enter` with `Clock::low_watermark` and `TreeTable::drop_tree`; expect 0 race conditions where GC observes a higher watermark than an active snapshot's `snap_ts`.

---

### Item 1.2 — Hierarchical Thread-Local Memory Budget Credit Leases
**Description:** Delete the global `Budget::held: Mutex<Held>` lock on every row mutation and read-span record ([version.rs:176,225-273](../crates/engine/storage/versioned/version.rs#L174-L273)). Replace with a lock-free hierarchical credit allocator:
- Global budget tracks `global_used: AtomicU64` against `limit: u64`.
- Each worker holds a thread-local `LocalCredit { available: u64, quantum: u64 }` inside its `#[repr(align(128))]` slot.
- Reserving `n` bytes checks `if n <= local.available { local.available -= n; return Ok(()); }` — **zero atomics, zero locks, 2 CPU instructions**.
- On miss, the worker CAS-leases a refill `quantum` from `global_used` (where `quantum` adapts dynamically to the worker's measured transaction working set, never a hardcoded constant; on tight headroom near `limit`, leases degrade smoothly to exact-fit `n` and can trigger an event-driven reclaim sweep across idle workers' unused credits before refusing `MemoryBudget`).

**Implementation Example:**
```rust
/// Lock-free per-worker memory credit lease; 0 atomics in steady state.
pub struct CreditLease<'a> {
    global_used: &'a AtomicU64,
    global_limit: u64,
    available: u64,
    ewma_txn_bytes: u64,
}

impl<'a> CreditLease<'a> {
    #[inline]
    pub fn reserve(&mut self, what: &'static str, bytes: u64) -> Result<(), LimboError> {
        if bytes <= self.available {
            self.available = self.available.saturating_sub(bytes);
            return Ok(());
        }
        self.refill_slow(what, bytes)
    }

    #[inline]
    pub fn release(&mut self, bytes: u64) {
        self.available = self.available.saturating_add(bytes);
        // Amortized dynamic-table contraction: return excess only past 4x learned txn working set.
        let high_water = self.ewma_txn_bytes.saturating_mul(4);
        if high_water > 0 && self.available > high_water {
            let give_back = self.available.saturating_sub(self.ewma_txn_bytes.saturating_mul(2));
            self.available = self.available.saturating_sub(give_back);
            self.global_used.fetch_sub(give_back, Ordering::AcqRel);
        }
    }

    #[cold]
    fn refill_slow(&mut self, what: &'static str, needed: u64) -> Result<(), LimboError> {
        // Learned quantum: 2x observed per-txn footprint, clamped to remaining global headroom.
        let target = needed.max(self.ewma_txn_bytes.saturating_mul(2));
        loop {
            let cur = self.global_used.load(Ordering::Acquire);
            let headroom = self.global_limit.saturating_sub(cur);
            if headroom < needed {
                return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                    what,
                    asked: needed,
                    held: cur,
                    limit: self.global_limit,
                })));
            }
            let grant = target.min(headroom);
            let next = cur.checked_add(grant).ok_or(LimboError::IntegerOverflow)?;
            if self
                .global_used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.available = self.available.saturating_add(grant.saturating_sub(needed));
                return Ok(());
            }
        }
    }
}
```

**Exacting Acceptance Criteria:**
- `0` mutex locks and `< 0.01` global atomic operations per row reserved in steady state.
- Sum of `used + leased` across all workers NEVER exceeds `global_limit` by even 1 byte (`CLAUDE.md §2`).
- When one worker holds idle leased credit and another worker hits `global_limit`, credit reclamation returns idle credit via event-driven reclaim before refusing `MemoryBudget` (zero false OOM refusals when global RAM is actually free).

**Exhaustive Behavioral Test Scenarios:**
- **S1.2.1 (Strict ceiling under 64-thread pressure):** Set budget to 4 MiB; spawn 64 concurrent writers inserting 1 KiB rows until refusal; verify total accounted bytes never exceed 4 MiB and every refused mutation leaves database state unchanged (no partial writes, no leaked bytes).
- **S1.2.2 (Idle-worker credit starvation prevention):** Worker A reserves and releases 3.5 MiB (retaining local credit); Worker B requests 3.5 MiB on a 4 MiB budget; expect Worker B to succeed after reclaiming Worker A's idle credit rather than receiving a false `MemoryBudget` error.
- **S1.2.3 (Zero leak over 1-hour soak):** Run mixed commits, rollbacks, savepoint truncations, and budget refusals; after closing all transactions, expect `global_used == 0` exactly.

---

### Item 1.3 — Inline 8-Byte `VersionHandle`, Safe-Rust Segmented Undo Slabs & LeanStore Graveyard Index
**Description:**
- Delete `VTree::heads: Vec<Mutex<FxHashMap<Vec<u8>, Head>>>` ([version.rs:931](../crates/engine/storage/versioned/version.rs#L931)).
- Embed an optional **8-byte `VersionHandle(u64)`** directly in the slotted B-link leaf cell header when `flags.versioned == 1`:
  - `VersionHandle` packs `(worker_id: 12b, segment_id: 20b, byte_offset: 32b)`.
  - Unversioned cells (`flags.versioned == 0`, > 99% of cells) pay **0 extra bytes, 0 extra cache lines, 0 locks, 0 atomics** on both `get` and `scan` (directly fixing [`VTree::get`](../crates/engine/storage/versioned/version.rs#L1000-L1003) unconditionally locking `heads`).
- Store historical undo deltas in **per-worker append-only segmented byte slabs (`UndoSlabBank`)** backed by `OnceLock<Box<[u8]>>` segments:
  - Once written and published via a release fence, an undo record is **100% immutable** — any concurrent reader decodes `VersionHandle` and reads `&segment[offset..end]` in **100% safe Rust with zero locks, zero `Arc`, zero `Vec<u8>` clones, and zero `unsafe`**.
  - Each segment records its `max_commit_ts: AtomicU64`. When `max_commit_ts <= low_watermark`, the entire segment is recycled back to the worker's free-segment pool in O(1) (with Steam interval compaction copying only the few live versions pinned by long-running snapshots into a compacted segment, exactly per Alhomssi & Leis PVLDB 2023).
- Add a **LeanStore Graveyard Index** (per-tree auxiliary B-link tree holding logically deleted tombstones still visible to old snapshots): once a deleted row is committed and its removal timestamp is established, its tombstone moves out of the hot primary B-link leaf into the Graveyard Index, so hot OLTP point lookups and range scans never wade through dead tombstones; only snapshots older than `graveyard_max_ts` consult the Graveyard.

**Implementation Example:**

```text
64-bit Inline VersionHandle (stored directly in B-link leaf cell header when flags.versioned == 1)
+---------------+------------------------+------------------------------------+
| worker (12 b) |   segment_id (20 b)    |        byte_offset (32 b)          |
+---------------+------------------------+------------------------------------+
        │                   │                              │
        ▼                   ▼                              ▼
  UndoSlabBank[w] ──► segments[seg] (OnceLock<Box<[u8]>>) ──► &seg[off..end]
                      (Immutable once written; 0 Mutex, 0 Arc, 0 Vec clones!)
```

```mermaid
flowchart LR
    Cell["B-Link Leaf Cell"] --> Check{"flags.versioned == 1?"}
    Check -->|"No (99%+ fast path)"| Direct["Return cell payload directly\n(0 locks, 0 atomics, 0 extra cache lines)"]
    Check -->|"Yes"| Handle["Read inline 8B VersionHandle"]
    Handle --> Slab["UndoSlabBank[worker].segments[seg]\n(Immutable safe slice read)"]
    Slab --> Walk{"commit_ts <= snap_ts?"}
    Walk -->|"Yes"| Found["Return borrowed UndoDelta slice"]
    Walk -->|"No"| Next["Follow delta.prev handle"]
    Next --> Slab
    Grave["LeanStore Graveyard Index\n(Only consulted if snap_ts < graveyard_max_ts)"] -.->|"Old snapshot deleted rows"| Found
```

```rust
/// Packed 64-bit safe handle into immutable append-only undo segments.
/// 0 = no older version chain.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(transparent)]
pub struct VersionHandle(u64);

impl VersionHandle {
    pub const NONE: Self = Self(0);

    #[inline]
    pub fn pack(worker: u16, segment: u32, offset: u32) -> Result<Self, LimboError> {
        if worker >= (1 << 12) || segment >= (1 << 20) {
            return Err(LimboError::IntegerOverflow);
        }
        let bits = (u64::from(worker) << 52)
            | (u64::from(segment) << 32)
            | u64::from(offset);
        Ok(Self(bits))
    }

    #[inline]
    pub fn unpack(self) -> Option<(usize, usize, usize)> {
        if self.0 == 0 {
            return None;
        }
        let worker = usize::try_from(self.0 >> 52).ok()?;
        let segment = usize::try_from((self.0 >> 32) & 0xF_FFFF).ok()?;
        let offset = usize::try_from(self.0 & 0xFFFF_FFFF).ok()?;
        Some((worker, segment, offset))
    }
}

/// Zero-copy borrowed view over an immutable undo delta record inside a slab segment.
pub struct UndoDelta<'a> {
    pub commit_ts: u64,
    pub prev: VersionHandle,
    pub flags: u8,          // bit 0: removed, bit 1: delta-vs-full
    pub payload: &'a [u8],  // borrowed directly from UndoSlab segment, 0 heap allocs
}
```

**Exacting Acceptance Criteria:**
- `VTree::get` on unversioned rows executes with **0 mutexes, 0 atomics, 0 heap allocations** and matches raw unversioned B-link lookup throughput within `≤ 2%`.
- `VTree::get` on versioned rows walks undo chains with **0 mutexes, 0 heap allocations, 0 `Arc`s**.
- Deleting 90% of a 1,000,000-row table while holding one old analytical snapshot open degrades new-snapshot full-table scan throughput by **≤ 5%** (Graveyard Index isolation).
- Undo memory under 1 long reader + 32 steady writers stays bounded by `O(rows_touched × open_snapshots)` (never `O(total_updates)`), and returns to 0 bytes within one GC sweep after the long reader closes.

**Exhaustive Behavioral Test Scenarios:**
- **S1.3.1 (Multi-version snapshot fidelity across 100 overwrites):** Update the same key 100 times with snapshots pinned at versions 1, 17, 50, 83, and 100; verify every snapshot observes its exact historical value even while Steam compaction recycles intermediate segments.
- **S1.3.2 (Graveyard mass-delete isolation):** Insert 500k rows, open snapshot `S_old`, delete 450k rows, commit, then benchmark and validate scans on `S_new` (sees exactly 50k rows at full scan speed) and `S_old` (sees all 500k rows identically).
- **S1.3.3 (Power-cut cleanliness):** Crash mid-update and mid-graveyard-move across 1,000 seeds; verify reopened database contains zero dangling `VersionHandle`s and exact prefix of committed state.
- **S1.3.4 (Large-row overflow versioning):** Update a 512 KiB overflow row across 10 concurrent snapshots; verify every snapshot reads its exact uncorrupted 512 KiB byte sequence.

---

### Item 1.4 — Safe-Rust Optimistic Seqlock B-Link Frames & dTLB-Friendly Pre-Warmed Slabs
**Description:**
- Upgrade `Pool`'s `Frame` ([pool.rs:42-52](../crates/engine/storage/versioned/pool.rs#L42-L52)) by replacing `RwLock<Box<[u8]>>` on read paths with **Boehm (MSPC 2012) safe-Rust atomic-word seqlocks** (already proven in [`optimistic_pages.rs`](../crates/engine/storage/optimistic_pages.rs#L1-L28)):
  - Each frame stores `[AtomicU64; PAGE_WORDS]` guarded by a `version: AtomicU64` seqlock (odd = writer holds exclusive latch; even = clean) and `tag: AtomicU64`.
  - **Readers (both B-link inner pages AND leaf pages)** read `v1 = version.load(Acquire)`, verify even & matching `tag`, read the needed cell/words via relaxed atomic loads into a stack/worker-local scratch buffer, execute `fence(Ordering::Acquire)`, and check `version.load(Relaxed) == v1`. On mismatch (rare concurrent split/write), retry or fall back cleanly.
  - **Result:** Readers perform **zero writes to any shared cache line** — 1 to 256 cores reading the exact same hot root or hot leaf never cause a single cache-line invalidation (`HITM = 0`)!
- **Eliminate dTLB thrash & VM-lock churn:** Allocate buffer-pool frame runs in **contiguous large-page-aligned slabs** (sized to `MachineProfile::slab_align_bytes()`, e.g., 2 MiB runs on x86_64/Linux, 16 KiB-multiple contiguous runs on macOS), pre-faulted when grown and **recycled in user space**—completely eliminating per-commit `mmap`/`munmap`/`madvise(MADV_FREE_REUSE)` calls that caused 15–16% CPU overhead and kernel `vm_map` tail-latency bombs (verified in `perf-variance-and-alloc-traps`).
- **Self-tuning 2Q/ARC working-set eviction** (carrying forward the proven `Fix-B R3` ghost lists `B1`/`B2` from `compounding-perf-regressions`): decouple per-worker L1 inner-page copy caches from shared pool eviction so shrinking L1 never starves hot catalog/root pages.

**Implementation Example:**

```mermaid
sequenceDiagram
    participant R as Reader Core (0 shared writes!)
    participant F as OptimisticFrame (AtomicU64[512])
    participant W as Writer Core (Exclusive Latch)

    R->>F: s1 = seq.load(Acquire) [even]
    R->>F: verify tag == expected_page
    R->>F: load header + binary-search slots + target cell words (Relaxed, ~2-4 cache lines)
    R->>R: fence(Acquire)
    R->>F: s2 = seq.load(Relaxed)
    alt s1 == s2 (99.9%+ case)
        R-->>R: Consistent row read! (0 HITM cache bounces)
    else Concurrent write bumped seq (odd or s2 != s1)
        W->>F: CAS seq -> s1+1 (odd), mutate words, store s1+2 (Release)
        R->>F: Retry targeted read (no lock wait!)
    end
```

```rust
/// Safe-Rust optimistic B-link page frame: readers write ZERO shared cache lines.
#[repr(align(128))]
pub struct OptimisticFrame {
    /// Even = unlocked generation; odd = exclusively latched by a writer.
    seq: AtomicU64,
    /// Page number currently resident (0 = empty).
    tag: AtomicU64,
    /// 4 KiB page stored as 512 AtomicU64 words (0 unsafe, Boehm MSPC 2012 compliant).
    words: [AtomicU64; 512],
}

impl OptimisticFrame {
    /// Targeted point-read over atomic words: touches ONLY the page header, binary-search
    /// slot words (~2-4 cache lines), and the matching cell's words — NEVER copies all 4 KiB
    /// for a point lookup (0 locks, 0 shared cache-line writes, 0 unsafe, Boehm MSPC 2012).
    /// Returns `Ok(Some(len))` on consistent hit, `Ok(None)` on absent key, `Err(Retry)` on race.
    #[inline]
    pub fn try_read_cell_words(
        &self,
        expected_page: u64,
        word_range: std::ops::Range<usize>,
        out: &mut [u64],
    ) -> Result<u64, RetryRace> {
        let s1 = self.seq.load(Ordering::Acquire);
        if (s1 & 1) != 0 || self.tag.load(Ordering::Relaxed) != expected_page {
            return Err(RetryRace);
        }
        let slice = self.words.get(word_range).ok_or(RetryRace)?;
        let dst = out.get_mut(..slice.len()).ok_or(RetryRace)?;
        for (slot, word) in dst.iter_mut().zip(slice.iter()) {
            *slot = word.load(Ordering::Relaxed);
        }
        std::sync::atomic::fence(Ordering::Acquire);
        let s2 = self.seq.load(Ordering::Relaxed);
        if s1 == s2 { Ok(s1) } else { Err(RetryRace) }
    }
}
```

**Exacting Acceptance Criteria:**
- Hot-page read throughput on a single contended table scales **≥ 0.85× linear** from 1 to 32 cores (and ≥ 0.70× linear to 64+ cores), with `0` `RwLock` acquisitions on cache-hit descents and point reads.
- `0` `mmap`/`munmap`/`madvise` syscalls per transaction in steady state.
- `dTLB-load-misses` per 1,000 point lookups drops by **≥ 40%** vs. scattered per-page `Box<[u8]>` allocations on datasets > 128 MiB.
- Under >RAM workloads (working set 4× memory budget), 2Q/ARC self-tuning eviction keeps hot index roots and catalog pages resident with zero thrashing collapse.

**Exhaustive Behavioral Test Scenarios:**
- **S1.4.1 (Torn-read impossibility under heavy splits):** 16 writers continuously insert/split/evict 200k keys while 32 readers perform point lookups and range scans; every value carries an embedded CRC over `(key, generation)`; expect 0 torn reads, 0 missed committed keys, 0 duplicate keys.
- **S1.4.2 (Loom / TSan verification):** Verify `try_read_consistent` racing with exclusive writers under ThreadSanitizer and Loom; expect 0 data races (UB-free 100% safe Rust).
- **S1.4.3 (>RAM eviction & spill storm):** Cap buffer pool to 8 MiB on a 128 MiB database with Zipfian hot/cold access; verify 100% data integrity, bounded RSS, and zero eviction deadlocks when every frame is actively pinned (typed refusal if pinned frames exhaust pool).

---

### Item 1.5 — Contiguous Reusable `TxnArena`, Buffered Writes & Single-Path Metadata (Killing the Dual Pager)
**Description:**
- **Buffered writes replace in-place uncommitted page mutation:** During execution, a transaction writes exclusively into a **per-worker reusable contiguous `TxnArena`** (flat byte buffer + flat `WriteEntry { tree, key_off, key_len, val_off, val_len, kind }` index + open-addressed Robin Hood index over the buffer for O(1) read-your-own-writes!).
  - **Consequence 1 (0 allocs/txn):** On commit or abort, `arena.reset()` resets cursor lengths to `0` while retaining high-water capacity (shrinking smoothly only when excess sits idle past adaptive contraction threshold).
  - **Consequence 2 (O(1) Savepoints & Aborts):** SQLite statement rollback (`ON CONFLICT ABORT`), PG `ROLLBACK TO SAVEPOINT`, and transaction abort simply truncate `write_entries.truncate(mark)` and unlink entries from the local hash index—**zero B-link re-descents, zero undo page writes, zero checkpoint `corrections()` pauses!**
  - **Consequence 3 (Unbundled-ready):** The `WriteBuffer` is already the exact payload sent to the Sharded Resolver and VirtualLog in Phase 3!
- **Retire the side-by-side SQLite pager ([switch.rs:11-16](../crates/engine/storage/versioned/switch.rs#L11-L16)):** Move database header metadata (`schema_cookie`, `user_version`, `application_id`, `pg_next_oid`, sequence counters) into a reserved system metadata tree / `Op::Header` redo record inside the same versioned log. Both `SqliteDialect` and `PostgresDialect` commit DDL, schema cookies, and OIDs atomically in **one single durability path**.

**Implementation Example:**

```text
Per-Worker Reusable TxnArena (0 heap allocs/txn after warmup; flat contiguous slabs)
┌────────────────────────────────────────────────────────────────────────────┐
│ bytes[]      : [ key0 | val0 | key1 | val1 | key2 | val2 | ... free ... ]  │
│                                            ▲ SavepointMark.bytes_len       │
├────────────────────────────────────────────────────────────────────────────┤
│ writes[]     : [ W0 | W1 | W2 | ... ]      ▲ SavepointMark.writes_len      │
├────────────────────────────────────────────────────────────────────────────┤
│ read_points[]: [ (tree,off,len) | ... ]  read_spans[]: [ (tree,lo,hi) ]    │
├────────────────────────────────────────────────────────────────────────────┤
│ ryow_slots[] : open-addressed index (tree,key) -> writes[] idx (O(1) RYOW) │
└────────────────────────────────────────────────────────────────────────────┘
ROLLBACK TO SAVEPOINT / Statement Abort = truncate writes[] & bytes[] in O(1)!
```

```rust
/// Flat, zero-nested-Vec transaction scratch arena reused across transactions on one worker.
pub struct TxnArena {
    /// Single contiguous backing slab for all keys, values, and read-span bounds.
    bytes: Vec<u8>,
    /// Flat write log in mutation order (savepoint rollback = truncate to saved index).
    writes: Vec<BufferedWrite>,
    /// Flat read-point and read-span index for validation (0 heap allocs per read).
    read_points: Vec<KeySlice>,
    read_spans: Vec<SpanSlice>,
    /// Open-addressed hash table mapping (tree, key) -> latest index in `writes`
    /// for O(1) read-your-own-writes overlay during execution.
    ryow_slots: Vec<u32>,
}

#[derive(Clone, Copy)]
pub struct KeySlice {
    pub tree: u64,
    pub off: u32,
    pub len: u32,
}

#[derive(Clone, Copy)]
pub struct SavepointMark {
    writes_len: usize,
    bytes_len: usize,
}

impl TxnArena {
    #[inline]
    pub fn mark(&self) -> SavepointMark {
        SavepointMark {
            writes_len: self.writes.len(),
            bytes_len: self.bytes.len(),
        }
    }

    /// O(1) savepoint rollback: no B-tree descent, no page latches, no allocations.
    pub fn rollback_to(&mut self, mark: SavepointMark) {
        self.writes.truncate(mark.writes_len);
        self.bytes.truncate(mark.bytes_len);
        self.rebuild_ryow_index_in_place();
    }

    /// Reset for the next transaction while keeping allocated slab memory warm in L2/L3.
    #[inline]
    pub fn reset(&mut self) {
        self.bytes.clear();
        self.writes.clear();
        self.read_points.clear();
        self.read_spans.clear();
        self.ryow_slots.fill(u32::MAX);
    }
}
```

**Exacting Acceptance Criteria:**
- Steady-state read-modify-write transactions perform **0 heap allocations/txn** after warmup (verified by Item 0.1 counting allocator).
- Aborting a 1,000-row transaction or rolling back to a savepoint takes **≤ 5 µs** (≥ 100× faster than B-tree restore) and touches **0 buffer-pool pages**.
- Checkpoints add **≤ 0.2 ms** to `p99.9` commit latency (`AC-T1.4.3` requires ≤ 1 ms) because no uncommitted rows ever exist in B-link pages.
- DDL (`CREATE TABLE`, `DROP TABLE`, `ALTER TABLE`) + `PRAGMA user_version` + `pg_next_oid` commit with zero pager side-files and survive power-cut crash injection across 1,000 seeds.

**Exhaustive Behavioral Test Scenarios:**
- **S1.5.1 (Read-your-own-writes & nested savepoints):** Within one transaction, insert row `K`, savepoint `S1`, update `K` twice, delete `K`, savepoint `S2`, re-insert `K`, rollback to `S2` (expects deleted), rollback to `S1` (expects original insert), commit; verify visible state and index consistency on both SQLite and PG dialects.
- **S1.5.2 (Abort invisibility during checkpoint):** Open 16 writers modifying 10,000 rows each without committing; trigger a checkpoint; crash immediately; recover and verify 0 bytes of any uncommitted transaction exist anywhere in data or indexes.
- **S1.5.3 (Arena budget refusal):** Attempt a single transaction whose buffered writes exceed the worker/process memory budget; expect typed `MemoryBudget` refusal with database completely intact and zero leaked arena memory.
- **S1.5.4 (Rolled-back `CREATE TABLE` OID persistence):** Under `PostgresDialect`, `BEGIN; CREATE TABLE t(a int); ROLLBACK;`, crash/reopen, then `CREATE TABLE t2(a int);`; expect `t2`'s OID to advance strictly past the rolled-back OID (matching PostgreSQL 19.0).

---

## Phase 2: Unified `TxnPolicy` & Event-Driven Contention Engine (SQLite + PostgreSQL 19.0 + `Records`)

> **Goal:** Serve `SqliteDialect`, `PostgresDialect`, and `Records` through **one** transaction engine with zero cross-dialect performance tax, exact PG 19.0 isolation parity, zero failed `pgbench` TPC-B transactions, and order-of-magnitude hot-key throughput.

### Item 2.1 — Zero-Overhead `TxnPolicy` Bitflags & Dialect Adapter
**Description:** Formalize the exact boundary between frontends and the unified concurrency engine as a compact `Copy` `TxnPolicy` value (fits in 8 bytes, passed by value in a register—zero virtual dispatch on hot paths!). Every dialect feature—SQLite's `DEFERRED`/`IMMEDIATE`/`EXCLUSIVE`/`CONCURRENT`, PostgreSQL's `READ COMMITTED`/`REPEATABLE READ`/`SERIALIZABLE` + `FOR UPDATE`/`FOR SHARE`, and `Records`'s `Consistency` + `Cond`—maps directly to `TxnPolicy` flags.

**Implementation Example:**
```rust
/// Passed by value (8 bytes, register-resident); zero dynamic dispatch on any hot path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxnPolicy {
    pub snapshot: SnapshotMode,
    pub validation: ValidationMode,
    pub contention: ContentionMode,
    pub abort_on_stmt_error: bool, // false for SQLite ON CONFLICT ABORT; true for PG 25P02
    pub read_only: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SnapshotMode {
    PerTransaction = 0, // SQLite, PG REPEATABLE READ / SERIALIZABLE, Records
    PerStatement = 1,   // PG READ COMMITTED
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ValidationMode {
    None = 0,           // PG READ COMMITTED (relies on row-lock queue + EvalPlanQual)
    SnapshotOnly = 1,   // PG REPEATABLE READ (write-write check only; 0 read tracking!)
    ResolverRange = 2,  // SQLite serializable & Records (lock-free interval check + RAW reorder)
    PostgresSsi = 3,    // PG 19.0 exact SERIALIZABLE (predicate-lock SIREAD granularity)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ContentionMode {
    OptimisticAbort = 0,     // SQLite BEGIN CONCURRENT / low-contention fast path
    WaitAndRecheck = 1,      // PG READ COMMITTED (row-lock wait + EvalPlanQual)
    WaitThenFailCommit = 2,  // PG REPEATABLE READ / SERIALIZABLE (wait; 40001 only if holder commits)
    BambooEarlyRetire = 3,   // Adaptive hot-row promotion (retire write lock early safely)
    DeterministicLane = 4,   // HDCC Phase 4 (Caracal / Detock / Escrow)
}
```

**Exacting Acceptance Criteria:**
- `SqliteDialect` transactions execute with **0** `EvalPlanQual` checks, **0** per-statement snapshot refreshes, and **0** PG SIREAD tracking overhead.
- `PostgresDialect` `REPEATABLE READ` executes with **0** read-set tracking (`ValidationMode::SnapshotOnly`).
- Read-only transactions across **all** dialects (`read_only == true` outside PG `SERIALIZABLE`) execute with **0** read-bookkeeping, **0** Resolver trips, and **0** shared-memory writes (BOHM's zero-read-bookkeeping property).

**Exhaustive Behavioral Test Scenarios:**
- **S2.1.1 (Dialect isolation matrix):** Run the same concurrent write-skew, lost-update, phantom-read, and read-only-anomaly histories under every `(Dialect, IsolationLevel)` combination; verify each produces the exact SQLite / PostgreSQL 19.0 / `Records` specified outcome.
- **S2.1.2 (Mixed-dialect transaction on shared table):** A `PostgresDialect` `READ COMMITTED` session and a `SqliteDialect` serializable batch update the same table concurrently; verify neither breaks the other's invariants or triggers untyped errors.

---

### Item 2.2 — Event-Driven Intrusive Row-Lock Wait Queue, EvalPlanQual & Iterative Deadlock Detector
**Description:** Build **one** shared, lock-free-fast-path, event-driven row-lock manager used whenever `ContentionMode` requires blocking (PG `READ COMMITTED` / `REPEATABLE READ` / `SELECT FOR UPDATE`, SQLite `BEGIN IMMEDIATE` / `EXCLUSIVE` / `busy_timeout`):
- **Zero locks on uncontended rows:** A sharded, fixed-capacity open-addressed `LockTable` stores `(key_hash -> AtomicU64 { holder_slot | waiter_flag })`. Uncontended lock acquisition/release is **one CAS**, zero heap allocations!
- **Event-driven intrusive wait nodes (zero polling, zero arbitrary timers):** Each worker owns one pre-allocated `WaitNode` (indexed by `worker_id: u16`, zero `Box`/heap alloc!). On contention, the waiter links its `worker_id` into the key's wait list and parks on its own OS/runtime waker (`Condvar` / `hyper-rt` event waker), woken directly on the holder's commit or abort event—and bounded strictly by the caller's explicit `lock_timeout` / request deadline (`55P03` / `SQLITE_BUSY`).
- **Flat iterative deadlock detection (CLAUDE.md §11):** Whenever a waiter blocks, walk the `waiting_on: [AtomicU32; MAX_WORKERS]` edges in a bounded flat loop (no recursion, max steps = `active_waiters`); cycles fail immediately with `40P01` (PG) / `SQLITE_BUSY` (SQLite) choosing the youngest transaction as victim.
- **EvalPlanQual recheck:** For PG `READ COMMITTED`, when woken after the holder commits, re-read the committed version, re-evaluate the statement's `WHERE` predicate on the fresh row, and apply or skip exactly as PostgreSQL 19.0 does.

**Implementation Example:**
```rust
/// Pre-allocated per-worker wait graph edges: flat, bounded, zero heap allocations.
pub struct WaitGraph {
    /// `blocked_by[w]` = holder worker id + 1 (0 = not waiting). Cache-line padded per slot.
    blocked_by: Box<[PaddedAtomicU32]>,
}

impl WaitGraph {
    /// Iterative, allocation-free, recursion-free cycle check (CLAUDE.md §11).
    /// Returns `true` if `waiter` waiting on `holder` closes a deadlock cycle.
    pub fn would_deadlock(&self, waiter: u32, holder: u32) -> bool {
        let limit = self.blocked_by.len();
        let mut cur = holder;
        for _ in 0..limit {
            if cur == waiter {
                return true;
            }
            let Some(slot) = self.blocked_by.get(usize::try_from(cur).unwrap_or(usize::MAX)) else {
                return false;
            };
            let next = slot.0.load(Ordering::Acquire);
            if next == 0 {
                return false;
            }
            cur = next.saturating_sub(1);
        }
        // Exhausting `limit` steps without hitting 0 implies a cycle already exists.
        true
    }
}
```

**Exacting Acceptance Criteria:**
- Uncontended row lock + unlock costs `≤ 25 ns` and `0` heap allocations.
- Wake latency from holder commit/abort to waiter resumption is **≤ 5 µs p99** (zero timer jitter, zero thundering herd—only the head waiter wakes!).
- `pgbench` TPC-B (`-M simple`, `extended`, `prepared`) at 1, 32, 256, and 4,096 clients reports **0 failed transactions** and exact balance agreement across all four tables (`accounts`, `tellers`, `branches`, `history`).
- All 139 PostgreSQL 19.0 isolation specs pass byte-for-byte.

**Exhaustive Behavioral Test Scenarios:**
- **S2.2.1 (Wait-then-succeed on holder abort):** Under PG `REPEATABLE READ`, T1 updates row `X`, T2 blocks on `X`, T1 rolls back; expect T2 to wake immediately and commit its update without `40001`.
- **S2.2.2 (Wait-then-40001 on holder commit):** Repeat S2.2.1 with T1 committing; expect T2 to wake immediately and return `40001` (`serialization_failure`).
- **S2.2.3 (EvalPlanQual predicate flip):** Under PG `READ COMMITTED`, T1 updates `status = 'closed'` on row `X` while T2 runs `UPDATE t SET n = n + 1 WHERE id = X AND status = 'open'`; T1 commits; expect T2 to wake, re-evaluate `WHERE`, match 0 rows, and NOT increment `n`.
- **S2.2.4 (2-cycle and N-cycle deadlocks):** Construct 2-way, 5-way, and 32-way lock cycles; expect instant deterministic deadlock detection (`40P01` / `SQLITE_BUSY`) in `< 1 ms` with no hangs and all remaining transactions committing cleanly.
- **S2.2.5 (`lock_timeout` precision):** Hold a lock in T1; run T2 with `SET lock_timeout = '50ms'`; expect typed `55P03` refusal promptly at deadline with T2's prior locks cleanly released.

---

### Item 2.3 — Bamboo Early Lock Retirement & Commutative Escrow Deltas (Obliterating Hot-Row Skew)
**Description:** Pure 2PL stalls on hot rows (`pgbench_branches`, TPC-C `district`, agentic counters/leases/quotas) for the entire duration of the transaction + network RTT + fsync. Two proven, high-leverage mechanisms remove that ceiling inside the exact same lock manager:
1. **Bamboo Early Lock Retirement (Guo et al., SIGMOD 2021):** When a transaction finishes mutating a hot row (detected adaptively when the key's wait-queue depth ≥ 1—zero arbitrary threshold!) and will not roll back that write internally, it **retires the row's write lock early** to the next waiter while passing a **commit-dependency edge (`T1 → T2`)**:
   - `T2` executes immediately against `T1`'s uncommitted buffered value (pipelining CPU work across cores instead of idling behind `T1`'s remaining statements/fsync!).
   - **Strict recoverability invariant:** `T2`'s commit reply is **never externalized** until every predecessor `T1` in its dependency chain is durable in the VirtualLog; if `T1` aborts, `T2` cascades cleanly by truncating its buffered `TxnArena` and re-running automatically inside the server (transparent to the client for single statements / `READ COMMITTED`!).
2. **Escrow / Commutative Delta Operations (O'Neil 1986; TigerBeetle-style):** When the planner recognizes a commutative numeric update (`UPDATE t SET col = col + ? WHERE pk = ? [AND col + ? >= 0]`) or `Records` counter increment, it emits an `Op::EscrowAdd { tree, key, col, delta, min_bound }` instead of a read-modify-write overwrite:
   - Multiple concurrent transactions reserve escrow bounds lock-free via a single `AtomicI64` per hot key without blocking each other at all—turning 100% write-write conflict on `pgbench_branches` or agent token-quota counters into **zero-conflict, lock-free parallel throughput**!

**Implementation Example:**

```mermaid
sequenceDiagram
    participant T1 as Txn 1 (Hot Row Writer)
    participant LM as Event-Driven Lock Table + Bamboo
    participant T2 as Txn 2 (Next Waiter)
    participant VL as VirtualLog (Durability)

    T1->>LM: Acquire row R (1 CAS, uncontended)
    T1->>T1: Mutate R in TxnArena (10 -> 20)
    T2->>LM: Request row R (links intrusive WaitNode, parks on bell)
    T1->>LM: Retire R early! Pass (value=20, dep=T1)
    LM-->>T2: Ring T2's EventBell immediately (<= 5 us, 0 polling)
    par Pipelined CPU + Log Flush
        T1->>VL: Append T1 CommitEnvelope + flush
        T2->>T2: Execute on value=20 -> 30 (while T1 flushes!)
    end
    alt T1 commits durable in VirtualLog
        VL-->>T1: Durable OK -> reply client 1
        T2->>VL: Commit T2 (strictly ordered after T1) -> reply client 2
    else T1 aborts
        VL-->>LM: T1 aborted -> cascade ring T2
        T2->>T2: Truncate TxnArena in O(1), re-run cleanly on base=10
    end
```

```rust
/// Lock-free escrow slot for hot commutative columns (counters, balances, quotas).
#[repr(align(128))]
pub struct EscrowSlot {
    /// Committed base value plus sum of all active negative reservations (floor check).
    floor: AtomicI64,
    /// Committed base value plus sum of all active positive reservations (ceiling check).
    ceil: AtomicI64,
}

impl EscrowSlot {
    /// Reserves `delta` respecting `min_bound` with 1 CAS loop and 0 row locks.
    /// Guarantees no concurrent combination of commits/aborts can ever violate `min_bound`.
    pub fn try_reserve(&self, delta: i64, min_bound: i64) -> Result<(), LimboError> {
        if delta >= 0 {
            self.ceil.fetch_add(delta, Ordering::AcqRel);
            return Ok(());
        }
        loop {
            let cur = self.floor.load(Ordering::Acquire);
            let next = cur.checked_add(delta).ok_or(LimboError::IntegerOverflow)?;
            if next < min_bound {
                return Err(LimboError::ConstraintViolation);
            }
            if self
                .floor
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(());
            }
        }
    }
}
```

**Exacting Acceptance Criteria:**
- `pgbench` TPC-B at scale factor 1 (1 single hot branch row!) with 32–512 clients achieves **≥ 10× PostgreSQL 19.0** throughput and **≤ 0.1×** PostgreSQL `p99.9` latency, with **0 failed transactions** and exact balance conservation.
- Agentic counter/quota benchmark (1,000 concurrent clients decrementing a shared quota with `CHECK (quota >= 0)`) achieves **≥ 500k ops/s** on a single hot row with **0 false aborts** and **0 negative quota violations**.
- Under injected aborts of a Bamboo lock-retiring predecessor, `0` uncommitted values are ever observed by any externalized client reply (`G1a` / `G1b` = 0 across 10,000 Elle seeds).

**Exhaustive Behavioral Test Scenarios:**
- **S2.3.1 (Bamboo cascading abort safety):** T1 updates hot row `R` from 10→20 and retires lock early; T2 reads 20→30 and enters commit wait; T1 aborts due to a later constraint failure; verify T2 never acknowledges 30, cleanly re-executes on 10→20 (or aborts cleanly under explicit multi-statement txn), and final committed value is 20.
- **S2.3.2 (Escrow non-negativity under 64-thread race):** Initialize balance = 100; 64 threads each attempt 5 withdrawals of `-10` with `CHECK (balance >= 0)`; verify exactly 10 succeed, 54 fail with constraint violation, and final balance is exactly 0 across 1,000 random seeds.
- **S2.3.3 (Escrow + concurrent snapshot read):** While 32 threads run escrow deltas on row `R`, 8 readers run `SELECT balance FROM t WHERE id = R`; verify every reader observes an exact serializable point-in-time balance matching the committed log prefix.
- **S2.3.4 (Power cut mid-Bamboo chain):** Crash after T1 commits to log while T2 is in flight, and conversely crash with neither flushed; verify recovered state is an exact committed prefix with zero orphan dependent commits.

---

### Item 2.4 — PG-Exact SSI & Local Within-Batch RAW Reordering (Harvesting Aria Safely)
**Description:**
- For `ValidationMode::PostgresSsi` (`PostgresDialect` `SERIALIZABLE`), implement PostgreSQL's exact predicate-lock (`SIREAD`) granularity (row → leaf/page → table escalation charged to the worker's `CreditLease`) inside flat arena-backed antidependency tables (no `VecDeque` linear scans under a global lock!), passing all PostgreSQL 19.0 serializable isolation specs byte-for-byte.
- For `ValidationMode::ResolverRange` (`SqliteDialect` serializable & `Records`), apply **Aria's Rule 2 deterministic RAW reordering** (Lu et al., PVLDB 2020) *locally inside a resolver commit batch* (without imposing Aria's global execution epoch barriers!): if transaction `T_i` has a read-after-write overlap with a concurrent committing `T_j` in the same resolver micro-batch, **and `T_i` has no WAW conflict and no opposing WAR edge**, logically serialize `T_i` immediately *before* `T_j` (`ts(T_i) < ts(T_j)`) instead of aborting `T_i`!

**Implementation Example:**
```rust
/// Local micro-batch RAW reordering inside a single Resolver shard (no global epoch barrier).
/// Commits `tx` ahead of a concurrent writer in the same validation wave if doing so creates
/// no WAW overwrite and no rw-cycle (Aria Rule 2 adapted to unbundled Resolver validation).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ResolveVerdict {
    CommitAt(u64),           // Normal commit at wave's high timestamp
    CommitReorderedBefore(u64), // Validated by ordering logically before conflicting writer
    AbortSerialization,
}
```

**Exacting Acceptance Criteria:**
- `0` anomalies (`G0`–`G2`, strict serializability) across 10,000 Elle seeds on both `PostgresSsi` and `ResolverRange` with RAW reordering enabled.
- On read-write skewed serializable workloads (50% read-heavy, 50% hot-key writers), local RAW reordering cuts `SerializationFailure` abort rates by **≥ 40%** compared to strict forward OCC while adding **≤ 200 ns** per transaction.
- All PostgreSQL 19.0 `isolation_schedule` serializable tests pass with identical abort/commit outcomes to PostgreSQL 19.0.

**Exhaustive Behavioral Test Scenarios:**
- **S2.4.1 (Write skew caught in both modes):** Classic two-doctor on-call write skew under `SqliteDialect` (`ResolverRange`) and `PostgresDialect` (`PostgresSsi`); verify exactly one commits and one fails with `SerializationFailure` / `40001`.
- **S2.4.2 (Benign single antidependency commits):** T1 reads `A` (unmodified), T2 writes `A` and commits while T1 writes disjoint `B`; verify RAW reordering / SSI commits BOTH without unnecessary abort.
- **S2.4.3 (Read-only anomaly caught under PG SSI):** Construct the classic 3-transaction read-only serialization anomaly (`T1`, `T2`, read-only `T3`); verify `PostgresSsi` catches it identically to PostgreSQL 19.0.
- **S2.4.4 (Memory-pressure predicate escalation):** Force `SIREAD` memory past budget; verify predicate locks escalate smoothly from row → range → table (refusing more, never allowing a single anomaly!).

---

## Phase 3: Unbundled Log-Centric Spine & Sharded Lock-Free Resolvers (One Code Path: Laptop → Fleet)

> **Goal:** Delete `Clock::publish: Mutex<Ts>`, delete single-writer `Store`/`Actor` + P6 `pause_apply`, delete coarse 4 KiB page `readsets.rs`, and establish the **FoundationDB / Aurora DSQL / Meta Delos** unbundled architecture as Amphora's single unified backbone across 1 node, 3 nodes, and 100k+ shards.

### Item 3.1 — Single-Encode Zero-Copy Commit Envelopes & Core-Pinned Sharded Lock-Free Resolvers
**Description:**
- **Encode once, hash once, zero-copy everywhere:** Before entering conflict resolution, the executing worker serializes its `TxnArena::writes` directly into a flat, self-contained `CommitEnvelope` byte slice (`redo::Op` row deltas + optional `Op::Header` / `Op::EscrowAdd` + XXH3 checksum) inside a pooled slab. That exact immutable byte buffer travels zero-copy through Resolver → `VirtualLog` (`hyper-raft` / NVMe `pwritev`/`io_uring`) → Log-Tail Overlay → Async Storage Materializer → Columnar/Audit/Change-Feed!
- **Core-Pinned Sharded Lock-Free Resolvers (FoundationDB SIGMOD 2021 + Aurora DSQL Adjudicators + CCaaS PVLDB 2025):**
  - Partition the keyspace across `R = MachineProfile::shard_count()` (locally) or `R` sharded Adjudicator actors (cluster-wide) using routing-key ranges (reusing `reshard`'s byte keyspace!).
  - Each Resolver shard is **single-owner, zero-mutex, zero-`Arc`**, consuming batches from a **bounded wait-free MPSC ring** (woken strictly via event bell—zero polling!).
  - Internally, each Resolver maintains a flat **arena-backed versioned interval tree / SkipList** mapping recently committed key ranges `[lo, hi]` → `last_commit_ts`, pruned automatically past `oldest_active_snap` (charged to bounded memory, escalating to coarse prefix ranges under pressure—never unbounded!).
  - **Single-shard commit (common case):** Hits **1 local Resolver**, checks `read_points` and `read_spans` in L1/L2 cache with zero locks, records `write_keys` with `commit_ts`, and forwards the `CommitEnvelope` directly to the `VirtualLog`.
  - **Multi-shard commit:** Touched Resolvers validate in parallel via a lightweight Commit Proxy / Adjudicator lease protocol (Aurora DSQL style), eliminating SQL-table 2PC completely!

**Implementation Example:**

```mermaid
sequenceDiagram
    participant W as Executing Worker
    participant R as Core-Pinned ResolverShard (0 locks)
    participant VL as VirtualLog (NVMe or hyper-raft)
    participant OV as Lock-Free Log-Tail Overlay
    participant M as Parallel SiloR Materializer

    W->>W: Encode CommitEnvelope + XXH3 ONCE (outside any lock)
    W->>R: Push slice ref into wait-free MPSC ring + ring bell
    R->>R: Single-owner interval check (0 mutexes, 0 allocs)
    R->>VL: Forward SAME zero-copy CommitEnvelope + HLC ts
    VL->>VL: Queueing law: k=1 if A<=F, k=2 pipeline if A>F
    VL-->>OV: Publish durable slice ref (0 bytes copied!)
    VL-->>W: Ring durable EventBell -> reply client + Session Token
    Note over OV: Immediate RYW reads hit Overlay in <100 us (0 apply wait!)
    VL-->>M: Async key-partitioned apply to B-link + hot-page in-place refresh
    M-->>OV: Advance materialized_ts -> release Overlay slab ref
```

```rust
/// Single-owner, zero-mutex, zero-Arc Resolver shard pinned to one core / actor.
/// All range intervals live in a pre-allocated slab pool (0 per-commit heap allocations).
pub struct ResolverShard {
    /// Arena-allocated B+ / interval nodes storing (key_lo, key_hi, commit_ts).
    nodes: IntervalArena,
    /// Bounded circular history for O(1) eviction as `oldest_active_snap` advances.
    history_ring: FixedRing<HistoryEntry>,
    /// Live per-key abort EWMA to trigger adaptive HDCC hot-key promotion (Item 4.1).
    hot_tracker: HotKeySketch,
}

impl ResolverShard {
    /// Validates a transaction's read set against all commits > `req.snap_ts`.
    /// Pure single-owner CPU work: 0 mutexes, 0 atomics, 0 heap allocs.
    pub fn resolve_one(
        &mut self,
        req: &ResolveRequest<'_>,
        assigned_commit_ts: u64,
    ) -> ResolveVerdict {
        if req.policy.validation == ValidationMode::ResolverRange
            && self.nodes.any_overlap_after(req.read_points, req.read_spans, req.snap_ts)
        {
            self.hot_tracker.record_conflict(req.write_keys);
            return ResolveVerdict::AbortSerialization;
        }
        if req.policy.validation != ValidationMode::None
            && self.nodes.any_write_conflict_after(req.write_keys, req.snap_ts)
        {
            self.hot_tracker.record_conflict(req.write_keys);
            return ResolveVerdict::AbortSerialization;
        }
        self.nodes.record_writes(req.write_keys, assigned_commit_ts);
        ResolveVerdict::CommitAt(assigned_commit_ts)
    }
}
```

**Exacting Acceptance Criteria:**
- Single Resolver core sustains **≥ 500,000 txn validations/sec** (single-key RMW) with `0` heap allocations/txn and `0` mutex acquisitions.
- Multi-core disjoint-key throughput scales **≥ 15×** at 32 cores over 1 core (crushing `AC-T1.3.5`'s 10× bar).
- `CommitEnvelope` is encoded **once** and checksummed **once** end-to-end (verified via instrumentation counter `encode_calls == committed_txns`).
- Resolver memory never exceeds its byte budget under 1-hour sustained load; excess ranges escalate deterministically with 0 false commits.

**Exhaustive Behavioral Test Scenarios:**
- **S3.1.1 (Phantom insertion detection):** T1 scans range `[100, 200]` finding 5 rows; T2 inserts key `150` and commits; T1 writes key `999` and attempts to commit under `SERIALIZABLE` / SQLite; expect Resolver to detect interval overlap `[100, 200] ∩ {150}` and refuse T1 cleanly.
- **S3.1.2 (Disjoint range parallelism):** 32 clients simultaneously execute range-scan + write transactions on 32 disjoint key ranges; expect 0 aborts and linear throughput scaling.
- **S3.1.3 (Multi-shard atomicity under partial conflict):** Transaction spans Shard A (clean) and Shard B (conflicts with concurrent commit); expect atomic abort across both shards and zero leaked writes in Shard A's conflict history or log.
- **S3.1.4 (Ring backpressure):** Flood a Resolver shard past its bounded wait-free MPSC ring capacity; expect event-driven backpressure or typed `Full` refusal at deadline—zero dropped messages, zero unbounded queue growth.

---

### Item 3.2 — Decentralized HLC Epoch Sequencing & Alhomssi-Leis Write-Set-Free Visibility
**Description:** Avoid FoundationDB's single global Sequencer bottleneck (which breaks active-active multi-region and caps single-node cores) by combining **Aurora DSQL synchronized HLC commit stamps** with **Alhomssi & Leis (PVLDB 2023) low-communication write-set-free commit visibility**:
- **Timestamp assignment without a global mutex:** Each shard/group advances a monotonic **Hybrid Logical Clock (HLC)** (`(physical_us, logical_counter)` — already Amphora's cross-group token domain in [xgroup.md:122-144](design/xgroup.md#L122-L144)). On a single node, per-core epochs advance via a lightweight leaderless epoch barrier or batched atomic increment (once per micro-batch of commits, not once per row!). Across groups/regions, Kulkarni's HLC receive rule keeps commit stamps causally ordered with zero central sequencer round-trips!
- **Write-set-free visibility:** Instead of walking `txn.changed` after commit to lock every row's `Head` and rewrite `head.writer = ts` ([version.rs:1747-1755](../crates/engine/storage/versioned/version.rs#L1747-L1755)), each materialized cell's inline `VersionHandle` points to its commit's `TxnStatus` / commit-batch header; committing a batch flips **one single `AtomicU64` status word** (`BatchState::Committed(commit_ts)`), making all 100–10,000 writes in the batch visible atomically in **O(1)** time!

**Implementation Example:**
```rust
/// O(1) commit publication: flips ONE atomic word to expose an entire transaction's
/// or batch's materialized versions without revisiting every written row.
#[repr(align(128))]
pub struct CommitBatchHeader {
    /// 0 = InFlight, u64::MAX = Aborted, 1..u64::MAX-1 = Committed(hlc_ts).
    pub state: AtomicU64,
    pub durable_bell: EventBell,
}

impl CommitBatchHeader {
    #[inline]
    pub fn publish_committed(&self, hlc_ts: u64) {
        self.state.store(hlc_ts, Ordering::Release);
        self.durable_bell.ring_all();
    }
}
```

**Exacting Acceptance Criteria:**
- Commit publication time is **O(1)** independent of transaction write-set size (a 10,000-row bulk insert publishes in the exact same `≤ 50 ns` as a 1-row insert!).
- Cross-shard / cross-region causal ordering (`T1` finishes before `T2` starts → `ts(T1) < ts(T2)`) holds with **0** violations even under 500 ms synthetic wall-clock skew between nodes.
- Eliminates `Clock::publish: Mutex<Ts>` completely from the codebase (`rg "publish: Mutex"` returns 0 matches).

**Exhaustive Behavioral Test Scenarios:**
- **S3.2.1 (Strict real-time causal order under clock skew):** Inject +2 s clock skew on Node B vs. Node A; commit T1 on Node B, immediately carry session token to Node A and commit T2; verify `ts(T2) > ts(T1)` and all snapshots observe `T1` before `T2`.
- **S3.2.2 (O(1) large-batch atomic visibility):** Commit a 50,000-row transaction while 16 readers concurrently scan the table; expect every reader to observe either 0 or all 50,000 rows (never a partial prefix) and commit-publish CPU time to stay flat vs. 1-row commits.

---

### Item 3.3 — Delos-Style `VirtualLog` & Queueing-Law-Optimal Durability Loglets
**Description:** Factor durability and consensus behind **one pure sans-IO `VirtualLog` trait** (inspired by Meta Delos, OSDI 2020 / SOSP 2021) carrying **row-level `CommitEnvelope`s** (never 4 KiB page images!). One code path runs everywhere:
- **Local Single-Node Loglet (Laptop / Embedded):** Multi-lane NVMe redo loglets using platform-native async durability (`io_uring` linked `WRITE + FSYNC` on Linux, `F_BARRIERFSYNC`/`F_FULLFSYNC` on macOS, `FlushFileBuffers` / overlapped IOCP on Windows).
  - **Enforces the exact closed-form queueing law proved in `compounding-perf-regressions`:** On single-slot fsync-bound devices (`A ≤ F`), coalesce into **1 group-commit wave (`k = 1`)** so backlogs never split into serial fsyncs; split waves (`k = 2` double-buffering) **iff** cohort-level 2-point affine prediction proves `A > F` ($T(q) = d_1 + \frac{d_m - d_1}{n_m - 1}(q - 1)$), releasing `end_flush` strictly before waking `durable()` callers!
- **Replicated Quorum Loglet (Fleet / 3+ Replicas):** `hyper-raft` loglet persisting `CommitEnvelope` directly into `hyper-durable`'s Raft log (`AC-T1.8.L1`: Raft log IS the sole WAL!).
  - **Completely deletes** single-writer `Actor::prepare_traced`, P6's `pause_apply` write-lock hold, and coarse 4 KiB page-level `readsets.rs`! Raft heartbeats, votes, and concurrent session executions NEVER block each other regardless of transaction size (even 16 MiB writes).
- **Virtual Reconfiguration:** Swapping a single-voter local loglet to a 3-voter `hyper-raft` loglet (or live consensus upgrades / resharding splits) seals the old loglet at index `L` and opens the next loglet at `L + 1` with zero state-machine rewrite.

**Implementation Example:**
```rust
/// Delos-style VirtualLog seam: identical API on 1-node NVMe, 3-node Raft, and multi-region.
pub trait VirtualLog: Send + Sync {
    /// Appends a pre-encoded, pre-checksummed CommitEnvelope (zero re-encoding).
    /// Returns a durability ticket whose EventBell rings once quorum/device flush completes.
    fn append(&self, envelope: EnvelopeSlice<'_>, hlc_ts: u64) -> Result<LogTicket, Refusal>;

    /// Event-driven wait until `ticket` is durable (no polling, no timers; honors caller deadline).
    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos, Refusal>;

    /// Truncates/compacts log segments strictly <= `materialized_durable_pos` (never past).
    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<(), Refusal>;
}

/// Closed-form queueing-law wave controller (0 picked constants; 2-point affine cohort model).
pub struct AdaptiveWaveLaw {
    d1_ns: u64,
    dm_ns: u64,
    nm: u64,
    ewma_flush_ns: u64,
}

impl AdaptiveWaveLaw {
    /// Splits backlog into 2 pipelined waves iff predicted cohort apply time A > flush time F.
    #[inline]
    pub fn should_pipeline(&self, queued_batches: u64) -> bool {
        if queued_batches <= 1 || self.nm <= 1 {
            return false;
        }
        let slope_num = self.dm_ns.saturating_sub(self.d1_ns);
        let slope_den = self.nm.saturating_sub(1);
        let predicted_apply = self.d1_ns.saturating_add(
            slope_num
                .saturating_mul(queued_batches.saturating_sub(1))
                .checked_div(slope_den)
                .unwrap_or(0),
        );
        predicted_apply > self.ewma_flush_ns
    }
}
```

**Exacting Acceptance Criteria:**
- WAL bytes written per row drop by **≥ 80%** (`≤ 0.20×`) compared to 4 KiB page-a-frame WAL on random single-row and secondary-index inserts (`engine.md` decision 6 bar: `< 0.25×`).
- Single-node durable `p99` at 32 writers ≤ 2.5 ms (`AC-T1.3.3` ≤ 5 ms, `AC-T1.4.2` ≥ 50% drop), `p99.9` ≤ 10 ms; 3-node LAN persisted quorum `p99` ≤ 5 ms (`AC-T1.8.2`) and replicated-class `p99` ≤ 2 ms (`AC-T1.8.3`).
- Submitting a 16 MiB write on a replicated group causes **0** Raft elections, **0** paused applies for other transactions, and **0** heartbeat stalls.
- Zero regression across both fsync-bound (`k0_b1`, `A ≤ F`) and apply-bound (`insert_batch_100`, `A > F`) regimes on Linux, macOS, and Windows.

**Exhaustive Behavioral Test Scenarios:**
- **S3.3.1 (Power-cut at every I/O instruction):** Run 10,000 crash-injection seeds across 1-lane, multi-lane NVMe, and 3-node `hyper-raft` loglets with torn writes and dropped unflushed sectors; expect `0` acknowledged commits lost and `0` partial/corrupted commits replayed (`T-T1.3.1`, `T-T1.8.5`).
- **S3.3.2 (Large write vs. election stability):** Issue concurrent 16 MiB transactions while 32 small writers hammer the same 3-node group; verify leader stays unchanged (`term == 1`), small-write `p99` stays flat, and 16 MiB write commits cleanly or refuses typed `TooLarge` if past bound.
- **S3.3.3 (Loglet compaction safety fence):** Hold storage materializer flushes artificially while committing 10,000 entries; verify `VirtualLog` refuses to compact past `materialized_durable_pos`, crashes, and replays all 10,000 commits cleanly from the log.
- **S3.3.4 (Single-slot vs. multi-lane queueing verification):** Simulate a slow-fsync toaster disk (`F = 8 ms, A = 0.5 ms`) and a fast NVMe bulk load (`F = 0.3 ms, A = 5 ms`); verify `AdaptiveWaveLaw` converges to `k = 1` on the toaster (never double-fsyncing!) and `k = 2` on the apply-bound NVMe load automatically.

---

### Item 3.4 — Async Key-Partitioned Materializers, In-Place Hot-Page Refresh & Lock-Free Log-Tail Overlay
**Description:** Decouple durability from B-link storage updates while preserving **zero-wait read-your-writes** on every replica:
- **Lock-Free Committed Log-Tail Overlay (spec'd in [replication.md:2959-2970](design/replication.md#L2959-L2970)):** The instant a `CommitEnvelope` becomes durable in the `VirtualLog` (at `commit_ts`), its pre-encoded byte slice is indexed into a **bounded, lock-free sharded in-memory log-tail overlay** (pointing directly into the immutable log slab—zero copying!).
  - Any read carrying a session `Token` (or `Latest` read) whose `snap_ts > materialized_ts` checks the tiny lock-free Bloom/hash filter of the overlay first, merging only keys committed in `(materialized_ts, snap_ts]` over the B-link snapshot!
  - **Result:** **0 ms apply-wait latency** for read-your-writes on both leaders and followers!
- **Parallel Key-Partitioned Materializers (SiloR style):** Background apply workers consume committed `CommitEnvelope`s partitioned by `hash(tree, key) % apply_workers`, applying mutations to the B-link trees in parallel on all cores while updating already-resident hot pages **in place** (carrying forward `Fix-C`'s 19.5× `begin_read_record` elimination—never evicting hot pages on commit!). Once applied, the overlay entry drops in O(1) as `materialized_ts` advances.
- **Zero-Copy Downstream Fan-Out:** The exact same committed `CommitEnvelope` stream drives:
  1. Columnar copies (`crates/columnar`),
  2. RFC 6962 Merkle audit log (`crates/amphora/src/audit.rs`),
  3. `Records` change feeds & PG `LISTEN/NOTIFY` — all strictly after log durability, never before!

**Implementation Example:**
```rust
/// Zero-copy pointer into the immutable committed VirtualLog ring for 0-wait RYW reads.
pub struct OverlayEntry {
    pub commit_ts: u64,
    pub log_slab_ref: SlabSliceRef, // (slab_id, offset, len) -> 0 bytes copied!
}

/// Read fast path: skips overlay completely with 1 relaxed atomic load when storage is caught up.
#[inline]
pub fn needs_overlay(snap_ts: u64, materialized_ts: &AtomicU64) -> bool {
    snap_ts > materialized_ts.load(Ordering::Acquire)
}
```

**Exacting Acceptance Criteria:**
- When storage is caught up (`snap_ts <= materialized_ts`), overlay overhead is **1 atomic load (~1 ns, 0 branches taken)**.
- When a follower or leader has a 10 ms apply backlog, read-your-writes latency with a session token drops to **< 100 µs p99** (zero wait for B-link apply!).
- Coupled mixed read+write benchmark (`k0_b1_read_n` under full unthrottled writes) exhibits **0% WAL `pread` stampede** (hot resident pages updated in place).
- Change feeds, `LISTEN/NOTIFY`, columnar copies, and audit logs NEVER emit an uncommitted or non-durable record, and never lose or reorder a committed record.

**Exhaustive Behavioral Test Scenarios:**
- **S3.4.1 (Zero-wait RYW under stalled materializer):** Artificially stall B-link materialization for 500 ms while committing 1,000 transactions (puts, updates, deletes, range inserts); execute point reads and range scans with session tokens immediately after each commit; verify 100% exact read-your-writes answers with `< 1 ms` read latency.
- **S3.4.2 (Overlay bounded memory & backpressure):** Stall materializer until overlay hits its memory budget; verify new commits experience event-driven backpressure or typed `Full` refusal (never OOM), and resume immediately once materializer drains.
- **S3.4.3 (Multi-consumer stream consistency):** Simultaneously query B-link rows, columnar aggregate copies, `Records::changes()` feed, and Merkle audit inclusion proofs under 32 concurrent writers; verify all four views agree identically at every snapshot timestamp.

---

## Phase 4: HDCC Dual-Lane Agentic Fast Path — Caracal (Local Skew) + Detock (Multi-Region)

> **Goal:** Push beyond standard OCC/2PL ceilings to achieve **Meta-scale agentic performance** (10,000+ concurrent agents hammering hot coordination keys, 100k–1M shards/groups, global multi-region WAN with near-zero aborts).

### Item 4.1 — Dialect-Agnostic HDCC Shape Classifier & Adaptive Contention Escalation
**Description:** Implement **HDCC** (*Hybrid Deterministic and Non-Deterministic Concurrency Control*, Hong et al., PVLDB 2025) as a pure sans-IO classifier sitting above Lanes A and B:
- **Shape classification (dialect-agnostic, 0 allocs):**
  - **One-shot known-key transactions** (`Records::commit`, SQLite `Database::execute` / `serve` atomic batches, PG single-statement autocommit / pipelined batches whose primary/index keys resolve statically from bound parameters) are eligible for **Lane B (Deterministic / Contention-Managed)**.
  - **Interactive / dynamic transactions** (`BEGIN ... COMMIT` spanning client RTTs, dynamic `WHERE` predicates, cursors/portals) run on **Lane A (Buffered Interactive + Sharded Resolvers + Row-Lock Queue)**.
- **Adaptive escalation (zero picked constants):** When `ResolverShard::hot_tracker` observes that a key's conflict rate makes optimistic retry cost exceed deterministic batching cost (`retry_cpu_ns > batch_wait_ns`, measured live per key!), it dynamically promotes that key (and eligible one-shot transactions touching it) into Lane B (`Caracal` / `Escrow` / `Detock`), and demotes it back to zero-wait Lane A once contention cools!
- **Unified serializability across both lanes (HDCC lock-sharing + global validation):** Lane B commits register their write-key timestamps in the exact same `ResolverShard` interval tables and serialize into the exact same `VirtualLog` — guaranteeing **one strictly serializable timeline** across interactive PG SQL, SQLite batches, and `Records`!

**Implementation Example:**
```rust
/// Zero-allocation transaction shape classification derived from compiled plan / Records::Tx.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxShape {
    Interactive,                     // Multi-RTT or data-dependent key set -> Lane A
    OneShotKnownKeys { multi_region: bool }, // Static keys -> eligible for Lane B
    CommutativeEscrow,               // Pure delta/counter -> lock-free Escrow fast path
}

/// Adaptive promotion gate: promotes key to deterministic batching iff measured
/// optimistic abort waste exceeds measured deterministic batching overhead.
#[inline]
pub fn should_promote_hot_key(ewma_abort_cost_ns: u64, ewma_batch_cost_ns: u64) -> bool {
    ewma_abort_cost_ns > ewma_batch_cost_ns
}
```

**Exacting Acceptance Criteria:**
- Mixed workloads running 50% interactive PG 19 transactions + 50% high-skew one-shot SQLite/`Records` transactions simultaneously show **0** serializability anomalies across 10,000 Elle seeds.
- Under low contention, Lane B adds **0 ns** overhead (transactions bypass batching directly to Lock-Free Resolvers).
- Under Zipfian skew (`α = 0.99`, 1,000 concurrent agent writers), adaptive promotion engages automatically within `< 50 ms` without any operator knob and cuts abort rates from `> 80%` to **`< 1%`**.

**Exhaustive Behavioral Test Scenarios:**
- **S4.1.1 (Cross-lane strict serializability):** Run interactive PG `SERIALIZABLE` read-modify-write transactions simultaneously with one-shot SQLite batches and `Records::commit` on the exact same 10 hot keys; verify 0 Elle anomalies (`G0`–`G2` + real-time edges).
- **S4.1.2 (Skew spike & cooldown hysteresis):** Run uniform low-skew workload → inject sudden 100% hot-key spike for 5 s → return to uniform; verify automatic escalation during spike (throughput stays high, aborts drop near 0) and clean de-escalation afterward (tail latency returns to unbatched baseline).

---

### Item 4.2 — Caracal Micro-Epoch Batch-Append & Split-on-Demand Contention Engine
**Description:** Inside a node/region, when Lane B handles hot-key one-shot transactions (agent task-queue pops, lease renewals, goal transitions, hot SQLite/PG autocommit updates), apply **Caracal's** two breakthroughs (Qin et al., SOSP 2021):
1. **Batch Append:** Collect conflicting operations targeting a promoted hot key into a tight, lock-free **micro-batch** (drained on arrival/completion events—never a fixed timer! Batch closes immediately when the prior wave finishes committing, matching the adaptive group-commit principle). Execute the micro-batch sequentially on **one core with the hot key resident in L1d cache** — eliminating 100% of cross-core cache-line bouncing and 100% of abort-retry waste!
2. **Split-on-Demand:** For a transaction touching both a hot key `H` (e.g., global goal counter / branch row) and cold keys `C1..Ck` (e.g., per-session event log / account row), dynamically split execution so the cold pieces execute in parallel across cores while only the minimal hot piece runs in `H`'s L1-local micro-batch!

**Implementation Example:**
```rust
/// Contiguous L1-friendly hot-key micro-batch executed on a single owning core.
/// Zero locks, zero retries, zero cross-core cache-line bounces.
pub struct HotKeyBatch {
    pub key: KeySlice,
    /// Pre-allocated ring of pending one-shot mutations targeting `key`.
    pub ops: FixedRing<HotOpRef>,
}
```

**Exacting Acceptance Criteria:**
- On 99% Zipfian hot-key contention (`α = 0.99`, 32–256 clients), throughput improves **≥ 3×–8×** over optimistic retry with **`< 0.5%` concurrency aborts**.
- Cold-key operations within mixed hot+cold transactions retain **≥ 80%** of uncontended multi-core parallelism via Split-on-Demand.
- On uncontended workloads, `p99.9` latency changes by **`≤ 1%`** (zero epoch-barrier tax when no key is hot).

**Exhaustive Behavioral Test Scenarios:**
- **S4.2.1 (10,000-agent task queue pop storm):** 10,000 concurrent logical agents pop tasks from one shared queue table (`SQLite`, `PG`, and `Records`); verify every task is claimed **exactly once**, 0 duplicates, 0 lost tasks, near-0 aborts.
- **S4.2.2 (Split-on-demand atomicity on failure):** A mixed hot+cold transaction fails a constraint check in its cold piece after its hot piece was queued; verify neither the hot piece nor the cold piece commits (atomic rollback of both halves).

---

### Item 4.3 — Detock Opportunistic HLC Lookahead & Iterative-SCC Abort-Free Multi-Region Coordinator
**Description:** Upgrade Amphora's regional architecture ([docs/design/regions.md](design/regions.md): `Rule::Home` regional groups + `Rule::Global`) with **Detock** (Nguyen, Miller & Abadi, SIGMOD 2023) for cross-region one-shot transactions (`Records::commit`, SQLite/PG known-key batches spanning multiple `Rule::Home` regions):
- **Eliminate global sequencer RTT:** Each region appends incoming multi-home transactions to its own regional `VirtualLog` (`Rule::Home` `hyper-raft` loglet) and broadcasts to participating regions.
- **Learned opportunistic future timestamping (zero picked constants):** Attach an opportunistic execution timestamp `ts = HLC::now() + learned_owd(participating_regions)` where `learned_owd` uses Amphora's existing RFC 6298 smoothed RTT/deviation estimator (`mean + 4 × dev` — zero magic millisecond constants!). Most multi-home transactions arrive at every participating region *before* `ts`, achieving identical conflict order with **zero global consensus round-trip**!
- **Abort-free deadlock resolution via flat iterative Tarjan SCC (`CLAUDE.md §11`):** Each region independently builds the identical deterministic dependency graph over the closed regional log batches, computes its **Strongly Connected Components (SCCs)** iteratively with explicit bounded stacks (zero recursion!), topologically orders the condensation DAG, and deterministically linearizes every cycle inside an SCC by `(opportunistic_ts, origin_region, txn_id)`. **Deadlocks resolve identically on every replica with 0 aborts and 0 extra WAN RPCs!**

**Implementation Example:**

```mermaid
flowchart LR
    subgraph MixedTxn["Caracal Split-on-Demand (Local Skew)"]
        MT["Mixed Txn T\n(Cold K1, Cold K2, Hot H)"] --> Cold1["Cold Piece K1\n(Parallel Core 1)"]
        MT --> Cold2["Cold Piece K2\n(Parallel Core 2)"]
        MT --> HotH["Hot Piece H\n(L1-Local Micro-Batch Core 0\n0 bounces, 0 aborts)"]
    end

    subgraph DetockSCC["Detock Multi-Region Abort-Free Deadlock Resolution"]
        US["US Log: T1 -> T2"] --> Graph["Deterministic DepGraph\n(Cycle: T1 <-> T2)"]
        EU["EU Log: T2 -> T1"] --> Graph
        Graph --> Tarjan["Flat Iterative Tarjan SCC\n(0 recursion, 0 WAN RPCs)"]
        Tarjan --> Linear["Condense SCC & Tie-Break by\n(opportunistic_ts, region, txn_id)\nResult: T1 then T2 (0 Aborts!)"]
    end
```

```rust
/// Non-recursive, heap-reusing iterative Tarjan SCC core (CLAUDE.md §2, §11).
/// Every replica runs this exact pure sans-IO function on the identical deterministic
/// dependency graph to resolve multi-region deadlocks with ZERO aborts and ZERO WAN RPCs.
pub struct IterativeSccScratch {
    index: Vec<u32>,
    lowlink: Vec<u32>,
    on_stack: Vec<bool>,
    tarjan_stack: Vec<u32>,
    /// Explicit call-frame stack: (node_id, next_edge_idx) -> strictly zero runtime recursion!
    dfs_frames: Vec<(u32, usize)>,
    /// Output: SCC slices in reverse topological order.
    scc_members: Vec<u32>,
    scc_offsets: Vec<u32>,
}

impl IterativeSccScratch {
    /// Computes deterministic execution order: topological order of SCC DAG,
    /// with cycles inside each SCC broken deterministically by `(ts, region_id, txn_id)`.
    pub fn linearize_abort_free(
        &mut self,
        graph: &DepGraph<'_>,
        out_order: &mut Vec<u32>,
    ) -> Result<(), LimboError> {
        self.reset_for(graph.node_count())?;
        // 1. Iterative Tarjan DFS over 0..node_count (bounded strictly by graph.node_count()).
        // 2. For each emitted SCC slice, sort members by graph.tie_key(node) (total order).
        // 3. Reverse SCC order to emit valid topological execution sequence into `out_order`.
        Ok(())
    }
}
```

**Exacting Acceptance Criteria:**
- Single-region (`Rule::Home`) commits stay at local-region latency (`p99 ≤ 10 ms` in the 60 ms 3-region lab, `AC-T1.11.2`).
- Cross-region multi-home one-shot transactions commit in **`~1 WAN one-way delay + local quorum`** (beating 2PC's `2+ WAN RTTs`) with **`0%` deadlock aborts** even under adversarial circular multi-region contention!
- `IterativeSccScratch` performs **0 heap allocations** after warmup and **0 recursive calls** (verified structurally and tested on 10,000-node adversarial cycles without stack growth).
- Deterministic simulation over 3 regions with asymmetric packet delays, clock skew, and region failure produces **0** divergence between replicas and **0** Elle anomalies (`AC-T1.11.3`, `AC-T1.11.4`).

**Exhaustive Behavioral Test Scenarios:**
- **S4.3.1 (Adversarial cross-region deadlock storm):** Region US submits `T1(write A@US, write B@EU)` while Region EU simultaneously submits `T2(write B@EU, write A@US)` across 500 concurrent pairs with injected WAN jitter forcing order inversions; verify **0 deadlock aborts**, 100% commit rate, and bit-identical final state across US, EU, and AP replicas.
- **S4.3.2 (Single-region immunity to remote WAN outage):** Partition Region AP completely; verify Region US and Region EU single-home transactions suffer **0 ms** latency degradation and **0** failures; upon AP heal, verify pending multi-home transactions drain cleanly without duplicates.
- **S4.3.3 (Deep cycle stack safety):** Construct a 50,000-node single cycle in `DepGraph`; run `linearize_abort_free` on a 256 KiB OS thread stack; verify completion with 0 stack overflow and deterministic tie-broken order.
- **S4.3.4 (Region loss drill `T-T1.11.1`):** Permanently kill 1 of 3 regions mid-commit across 1,000 seeds; verify 0 acknowledged multi-region commits lost, surviving regions continue committing, and restored region catches up cleanly.

---

### Item 4.4 — Unbundled Cross-Group Interactive Fallback: Adjudicator Parallel Commits + Mako Speculative 2PC (Scaling to 100k–1M Groups)
**Description:** For **interactive multi-RTT SQL transactions** (SQLite or PG `BEGIN ... COMMIT`) spanning multiple groups or regions that cannot use Detock's one-shot deterministic lane:
- **Retire SQL-table 2PL (`__amphora_xg_lock`, `__amphora_xg_data`) and No-Wait 2PL (`Why::Conflict`)** ([xgroup.md](design/xgroup.md)):
  - Validation & short-lived commit leases live purely in the **Sharded Adjudicators / Resolvers** (in memory, replicated only via the commit decision record in the anchor `VirtualLog` using CockroachDB **Parallel Commits** staging — 1 group commit RTT instead of 2!).
  - Replace No-Wait abort storms with **Wound-Wait** priority (older transactions wound younger conflicting leases rather than livelocking!) combined with **Mako-style speculative pipelining** (OSDI 2025: overlap local multi-core validation/execution with WAN replication without exposing uncommitted states).
- **Scale invariance from 3 replicas to 100k–1M groups:**
  - **Zero O(G) coordinator scans!** Today's `xgroup::Coordinator::Scan` scans *every group in the cluster* on coordinator recovery ([xgroup/coordinator.rs:29-30](../crates/amphora/src/xgroup/coordinator.rs#L29-L30)), which dies completely past ~1,000 groups.
  - Replace global scans with **per-transaction anchor self-recovery** (CockroachDB/Spanner style): every staging/prepare lease embeds the `anchor_group_id` and `txn_id` (plus coordinator liveness lease ID). Recovery is **O(1) per conflicted transaction** — an encountering transaction checks *only* the anchor group's decision record; idle groups are never scanned, enabling **100,000 to 1,000,000+ independent groups** with flat memory and O(1) failover!

**Implementation Example:**
```rust
/// O(1) anchor-driven transaction recovery: eliminates O(N_groups) recovery scans so
/// failover cost is identical at 3 groups and at 1,000,000 groups.
#[derive(Clone, Copy, Debug)]
pub struct IntentHeader {
    pub txn_id: u128,
    pub anchor_group: u64,
    pub coordinator_epoch: u64,
    pub commit_hlc_min: u64,
}
```

**Exacting Acceptance Criteria:**
- Cross-group LAN commit latency `p99 ≤ 5 ms` (beating `AC-T1.10.2`'s 10 ms bar) with **0** SQL lock-table writes (`__amphora_xg_lock` deleted).
- Coordinator crash recovery latency is **O(active_in_flight_txns)**, completely **independent of total cluster group count** — measured flat across 3 groups, 1,000 groups, and 100,000 simulated groups (`< 50 ms` recovery).
- Under 32–256 concurrent contending cross-group writers, Wound-Wait + Adjudicator Parallel Commits sustains **≥ 5×** throughput over No-Wait 2PL with **0 livelock starvation** (bounded max retries per transaction).
- `0` anomalies across 10,000 Elle seeds over network transport with injected coordinator crashes, group leader elections, and dropped/duplicated RPCs (`AC-T1.10.5`, `T-T1.10.1`).

**Exhaustive Behavioral Test Scenarios:**
- **S4.4.1 (O(1) scale-invariance recovery drill):** Instantiate a simulated cluster with 100,000 groups and 50 in-flight cross-group transactions; kill the coordinator mid-commit at every protocol step; verify recovery touches only the ≤ 50 anchor/participant groups (never scanning the other 99,900+ groups) and ends every transaction atomically committed or aborted everywhere.
- **S4.4.2 (Wound-Wait starvation immunity):** Run a long 5-group interactive transaction against a storm of short 2-group transactions touching overlapping keys; verify the older transaction is never starved into infinite retries and completes cleanly.
- **S4.4.3 (Cross-group SQLite & PG interactive parity):** Execute interactive `BEGIN ... SELECT ... UPDATE group_1 ... UPDATE group_2 ... COMMIT` through both `SqliteDialect` and `PostgresDialect`; verify atomic all-or-nothing commit, exact RYW session token visibility on lagging followers, and `0` Elle anomalies.
- **S4.4.4 (Split/merge mid-cross-group-commit):** Trigger automatic `reshard` split/move of a participant group while 64 cross-group transactions are mid-flight; verify 0 lost writes, 0 split-brain commits, and cutover pause ≤ 250 ms (`AC-T1.9.2`, `AC-T1.9.3`).

---

## Phase 5: Adversarial Red-Team Self-Audit & Falsification Ledger

> *A design that doesn't try to break itself is playing it safe. Below are the hardest flaws, hidden traps, and Amdahl ceilings this architecture faces—and the exact mechanical defenses required to survive them.*

### 5.1 Harsh Critique: Where This Design Could Still Fail (and How We Kill Each Risk)

1. **Risk: Hidden allocations creeping into Resolver interval trees, Overlay indexes, or SCC graphs.**
   - *Failure mode:* We eliminate `Vec<Vec<u8>>` in `TxnArena` only for `ResolverShard::nodes` or `Overlay` to allocate `Vec<u8>` keys on every commit, recreating macOS `libmalloc` magazine fragmentation and `+30%` CPU churn (`perf-variance-and-alloc-traps`).
   - *Hard defense:* Resolver interval nodes store `(prefix_u64, slab_slice_ref)` referencing the **immutable `CommitEnvelope` slab** directly — zero key bytes copied! Counting-allocator gate (Item 0.1) enforces **`0.0 allocs/txn`** end-to-end across Execution → Resolver → Log → Overlay → Apply.

2. **Risk: Safe-Rust atomic-word seqlock copy cost on 4 KiB leaves for tiny point reads.**
   - *Failure mode:* Copying all 512 `u64` words (4 KiB) on every point lookup burns L1 bandwidth unnecessarily!
   - *Hard defense:* **Don't copy the whole page!** Use Boehm-compliant **targeted atomic-word reads**: read `seq1`, read only the page header + slot array binary-search words (typically 2–4 cache lines!) + the target cell's words, issue `fence(Acquire)`, verify `seq2 == seq1`. Only scans copy sequential runs. This cuts point-read memory traffic **8×–16×** vs. whole-page copies!

3. **Risk: Multi-shard Adjudicator coordination becoming the new `Clock::publish` bottleneck.**
   - *Failure mode:* If 80% of transactions span 2+ Resolver shards and require synchronous two-round coordination between Resolvers, we traded one local mutex for cross-core MPSC round-trips!
   - *Hard defense:* Route secondary indexes co-located with their table's shard (or same-group affinity) whenever possible; use **single-shard fast path** (1 MPSC hop, 0 coordination) for all single-partition transactions; for multi-shard commits, validate all shards **in parallel** in 1 round using Aurora DSQL-style lease timestamps with deterministic commit-version ordering. Measure multi-shard vs. single-shard ratio explicitly in `bench/cc_gate`.

4. **Risk: Long-running analytical portals / slow PG clients pinning `oldest_active_snap` forever.**
   - *Failure mode:* One idle client with an open `DECLARE CURSOR` stalls `UndoSlabBank` segment reclamation, `Graveyard` pruning, and `Resolver` history trimming, eventually exhausting memory budgets.
   - *Hard defense:* (a) **Steam interval compaction** (Item 1.3) keeps at most 1 version per row per pinned snapshot, never O(updates); (b) **spilled version graveyard** on disk (LeanStore spillover) when undo bytes approach budget; (c) **predicate/history escalation** in Resolvers (escalating old history windows to table-level watermark checks so Resolver RAM stays O(1) even if a reader stays open for hours!).

5. **Risk: Detock straggler region stalling multi-home batches.**
   - *Failure mode:* A degraded network link to Region C slows down Region C's batch arrival, stalling SCC closure for multi-home transactions touching `{A, B, C}`.
   - *Hard defense:* (a) Single-home transactions (`Rule::Home`) NEVER wait on remote regions' logs—100% isolated; (b) `DepGraph` closes per participating region subset (a `{US, EU}` transaction NEVER waits on `AP`!); (c) learned RFC 6298 timeout triggers explicit fallback or typed `Timeout`/`Unavailable` refusal rather than silent hangs.

6. **Risk: Toaster & Cross-OS Portability Regressions (Windows / macOS `arm64` / All Major Linux Flavors).**
   - *Failure mode:* Hardcoding 64 shards or 2 MiB slabs wastes 128 MiB on a 2-core / 512 MiB laptop; Linux `io_uring` or ext4 assumptions fail on btrfs (single-flush log serialization), macOS `arm64` `F_FULLFSYNC` / 16 KiB pages, or Windows (`amd64`/`arm64`) `FlushFileBuffers` / IOCP.
   - *Hard defense:* `MachineProfile` scales shard count to `cores.next_power_of_two()` (1 shard on a 1-core toaster!), aligns slabs to the host OS page/large-page size, learns `A > F` dynamically on every filesystem (ext4/xfs/btrfs/zfs/APFS/NTFS), and enforces CI gates across **Linux (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`)**, **macOS (`aarch64-apple-darwin` only; Intel macOS `x86_64-apple-darwin` explicitly unsupported)**, and **Windows (`x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc`)** plus a 2-core / 512 MiB constrained-profile soak in Phase 0.

### 5.2 Why This Design Is Truly Novel (Not Playing It Safe)
Most production databases settle for one siloed point in the trade-off space:
- PostgreSQL / InnoDB: bundled monolith, lock-manager stalls on hot rows, no lock-free unbundled scale-out.
- FoundationDB: unbundled lock-free resolvers, but pure OCC aborts on hot skew, single global sequencer blocks multi-region active-active, 5 s txn cap, no native PG `READ COMMITTED` / `FOR UPDATE`.
- Aurora DSQL: solves FDB's global sequencer, but still pure-OCC (no Bamboo/Caracal/Escrow skew handling, no Detock abort-free multi-region deterministic lane, no embedded laptop mode).
- BOHM / Caracal / Detock / Aria: brilliant academic deterministic engines, but cannot run arbitrary interactive PostgreSQL 19.0 SQL or >RAM NVMe workloads.

**Amphora's unified synthesis breaks that wall** by combining six frontier primitives into **one safe-Rust, zero-hot-`Arc`, zero-hot-`Mutex` code path**:
1. **Targeted safe-Rust atomic-seqlock B-link frames** + **inline 8-byte `VersionHandle` immutable undo slabs** + **LeanStore Graveyard Index** (0 locks, 0 `Arc`, 0 `unsafe`, full >RAM spill).
2. **Unified `TxnPolicy` across `SqliteDialect`, `PostgresDialect` 19.0, and `Records`** (zero cross-dialect tax, zero duplicated concurrency code, dual-pager split eliminated).
3. **Adaptive Contention Escalation (Bamboo Early Lock Retire + Escrow Commutative Deltas + Caracal Split-on-Demand)** — crushing `pgbench` TPC-B, TPC-C, and 10,000-agent Zipfian hot-key skew without abort storms.
4. **Unbundled Sharded Lock-Free Resolvers + Single-Encode Zero-Copy `CommitEnvelope` + Alhomssi-Leis O(1) Commit Publication** — deleting `Clock::publish` and scaling linearly across cores and shards.
5. **Delos-Style `VirtualLog` obeying closed-form `A > F` queueing algebra** + **Lock-Free Committed Log-Tail Overlay** (0-wait RYW on any replica, laptop NVMe → `hyper-raft` → multi-region on one seam).
6. **HDCC Dual-Lane Bridge uniting Interactive Adjudicator/Mako Parallel Commits (O(1) anchor recovery to 1M groups) with Detock Opportunistic HLC + Iterative-SCC Abort-Free Multi-Region Execution**.

### 5.3 Global Phase-Gate Falsification Ledger

| Phase | Primary Competitive Bar | Hard Tail & Efficiency Gate | Correctness Gate |
|---|---|---|---|
| **Phase 0** | Reproducible paired harness (`CV ≤ 3%` CPU, `≤ 10%` durable) | Gates `σ`, `CV`, `p99.9`, `allocs/txn`, `wal_B/row` | Non-vacuous mutants caught 100% |
| **Phase 1** | 32-core read scaling `≥ 0.85×` linear; 32-writer disjoint `≥ 10×` | `0.0` steady-state allocs/txn; `0` hot `Mutex`/`Arc`; checkpoint `p99.9` delta `≤ 0.2 ms` | 10k Elle seeds = 0; 10k crash seeds = 0; Loom/TSan clean |
| **Phase 2** | **≥ 10× PostgreSQL 19.0** on `pgbench` TPC-B & select-only (1–10k clients); `≥ 500k ops/s` single hot counter | **0 failed txns** on `pgbench` TPC-B at all client counts; `p99.9 ≤ 0.1×` PG 19.0 | 139/139 PG 19 isolation specs; full SQLite suite; 0 Bamboo `G1a/G1b` |
| **Phase 3** | Replicated 32-writer matches local NVMe ceiling; WAL `≤ 0.20×` page-WAL bytes; 3-node LAN `p99 ≤ 5 ms` (persisted) / `≤ 2 ms` (replicated) | **1 encode + 1 checksum** per commit; `0` apply-wait RYW latency (`< 100 µs` overlay hit); `0` Raft elections on 16 MiB write | 1-node = 3-node identical transcripts; 10k power-cut seeds = 0 lost |
| **Phase 4** | **≥ 3×–8×** throughput at Zipf `α = 0.99`; cross-region multi-home `~1 WAN OWD + local quorum`; LAN xgroup `p99 ≤ 5 ms` | **`< 1%` aborts** under extreme skew; **`0%` deadlock aborts** in Detock; **O(1)** failover flat from 3 → 100k+ groups | 1-node = 3-node = 3-region identical corpus; 10k Elle + region-loss drills = 0 anomalies |

---

## References (Primary Sources)
1. **Alhomssi & Leis**, *"Scalable and Robust Snapshot Isolation for High-Performance Storage Engines"*, PVLDB 16(6), 2023.
2. **Balakrishnan et al.**, *"Virtual Consensus in Delos"*, OSDI 2020; *"Log-Structured Protocols in Delos"*, SOSP 2021.
3. **Boehm**, *"Can Seqlocks Get Along with Programming Language Memory Models?"*, MSPC 2012.
4. **Faleiro & Abadi**, *"Rethinking Serializable Multiversion Concurrency Control"* (BOHM), PVLDB 8(11), 2015; **Faleiro, Abadi & Hellerstein**, *"High Performance Transactions via Early Write Visibility"* (PWV), PVLDB 10(6), 2017.
5. **Guo, Wu, Yu & Tan**, *"Releasing Locks As Early As You Can: Reducing Contention of Hotspots by Violating Two-Phase Locking"* (Bamboo), SIGMOD 2021.
6. **Haubenschild, Sauer, Neumann & Leis**, *"Rethinking Logging, Checkpoints, and Recovery for High-Performance Storage Engines"*, SIGMOD 2020.
7. **Hong et al.**, *"A Hybrid Approach to Integrating Deterministic and Non-deterministic Concurrency Control in Database Systems"* (HDCC), PVLDB 18(5), 2025.
8. **Leis, Haubenschild, Kemper & Neumann**, *"LeanStore: In-Memory Data Management beyond Main Memory"*, ICDE 2018.
9. **Lu, Yu, Cao & Madden**, *"Aria: A Fast and Practical Deterministic OLTP Database"*, PVLDB 13(12), 2020.
10. **Neumann, Mühlbauer & Kemper**, *"Fast Serializable Multi-Version Concurrency Control for Main-Memory Database Systems"* (HyPer), SIGMOD 2015.
11. **Nguyen, Miller & Abadi**, *"Detock: High Performance Multi-region Transactions at Scale"*, SIGMOD 2023.
12. **O'Neil**, *"The Escrow Transactional Method"*, ACM TODS 11(4), 1986.
13. **Ports & Grittner**, *"Serializable Snapshot Isolation in PostgreSQL"*, PVLDB 5(12), 2012.
14. **Qin, Brown & Goel**, *"Caracal: Contention Management with Deterministic Concurrency Control"*, SOSP 2021.
15. **Taft et al.**, *"CockroachDB: The Resilient Geo-Distributed SQL Database"* (Parallel Commits), SIGMOD 2020.
16. **Tu, Zheng, Kohler, Liskov & Madden**, *"Speedy Transactions in Multicore In-Memory Databases"* (Silo), SOSP 2013; **Zheng et al.**, *"SiloR"*, OSDI 2014.
17. **Zhou et al.**, *"FoundationDB: A Distributed Unbundled Transactional Key Value Store"*, SIGMOD 2021; **Amazon Aurora DSQL** architecture (2024–2025); **CCaaS**, *"Concurrency Control as a Service"*, PVLDB 2025; **Mako**, *"Speculative Distributed Transactions with Geo-Replication"*, OSDI 2025.
