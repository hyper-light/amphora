# Amphora Bleeding-Edge Architecture Extension (`docs/CONCURRENCY_DESIGN_PT2.md`)

> **Status:** Companion extension to [docs/CONCURRENCY_DESIGN.md](CONCURRENCY_DESIGN.md) (Phases 0–5). Picks up at **Phase 6 through Phase 13**, covering all **5 bleeding-edge research frontiers**, every single one of the **10+ 2021–2026 breakthroughs**, **Phase 11's standalone single-binary + embeddable library dual-mode delivery**, and **Phase 12's native zero-copy Python & Node.js/TypeScript bindings** as individually scoped, falsifiable items (leaves [docs/design.md](design.md) untouched).  
> **Scope:** Pushes Amphora past lock-free unbundled concurrency into **hardware-physics latency hiding**, **incremental repair & online adaptive CC**, **lazy-order / 1-RTT hangover-free consensus**, **<50 µs Copy-and-Patch execution + 100B-int/s auto-vectorized columnar compression**, and **agentic-native O(1) speculative database branching + zero-copy DBSP reactive streams**—all serving **`SqliteDialect`**, **`PostgresDialect` 19.0**, and **`Records` API** on **one code path**.

---

## 0. Continuity & Unchanged Engineering Doctrine

Every item in Part 2 inherits the exact non-negotiable rules of [docs/CONCURRENCY_DESIGN.md §0](CONCURRENCY_DESIGN.md#0-architectural-doctrine--non-negotiable-engineering-laws):

- **The Five Optimization Laws:** (1) Don't do the work → (2) Do less of the work → (3) Make the work faster → (4) Do the work later → (5) Spread the work out.
- **The Four Allocation & Tail Laws:** (1) Allocate as little as possible (`0.0` steady-state allocs/txn) → (2) Avoid reallocating (pre-warmed contiguous slabs) → (3) Never repeat work (single-encode, single-hash, single-decode) → (4) Curb **`p99.9`, `max`, `σ`, and `CV`** equally with median.
- **Zero Hot-Path `Arc` / `Mutex` / `RwLock`:** Borrowed epoch lifetimes (`&'g T`), generational integer handles, single-owner core-pinned shards, and wait-free rings only.
- **100% Event-Driven, Zero Arbitrary Constants:** Zero polling loops, zero sleep loops, zero magic thresholds—every depth, interleaving factor, deferral window, promotion threshold, and compilation break-even is learned from live hardware/workload telemetry or derived from closed-form competitive rules (e.g., ski-rental break-even).
- **OS & Platform Matrix (First-Class, CI-Gated, Toaster → Server):**
  - **Linux:** All major distributions, kernels (4 KiB / 16 KiB / 64 KiB pages), and filesystems (ext4, xfs, btrfs, zfs) on **`amd64` (`x86_64`)** and **`arm64` (`aarch64`)**.
  - **macOS:** **Apple Silicon `arm64` (`aarch64`) ONLY** (16 KiB pages, 128 B cache lines, `F_BARRIERFSYNC`/`F_FULLFSYNC`, `kqueue`). **Intel macOS (`x86_64-apple-darwin`) is explicitly unsupported.**
  - **Windows:** **`amd64` (`x86_64`)** and **`arm64` (`aarch64`)** (NTFS/ReFS, `CreateIoRing` + `BuildIoRingRegisterBuffers`, IOCP/RIO, `FlushFileBuffers`).
- **Safety & Determinism (`CLAUDE.md`):** Zero panics in production code (§1); bounded resources with typed refusals (§2–§3); zero runtime recursion (§11); zero `unsafe` in engine logic—any OS I/O ring, shared-memory clock, or JIT page mapping sits behind a named `cfg` seam with a 100% safe-Rust portable fallback (§12).

### How Part 2 Extends Part 1 Without Forking the Code Path

```mermaid
flowchart TD
    subgraph Frontends["SQLite Dialect | PostgreSQL 19.0 Dialect | Records API"]
        In["Uniform Envelope + Optional BranchId (Item 10.1)"]
    end

    subgraph Exec["Phase 6 & 9: Latency-Hiding Execution Engine"]
        Coro["Item 6.1: Cooperative Stackless Coroutine Scheduler\n(Adaptive K txns/core; hides DRAM & NVMe stalls)"]
        Tier["Item 9.1: Adaptive Tiered Executor\n(Vectorized Safe Interpreter -> <50us Copy-and-Patch Stencils)"]
        Coro --> Tier
    end

    subgraph CC["Phase 7: Zero-Waste Adaptive Concurrency"]
        Select["Item 7.3: Online Cost-Minimizing CC Selector + DelayPart"]
        Repair["Item 7.1: TxnArena Statement-Level Partial Repair (MV3C)"]
        Oze["Item 7.2: Oze Decentralized MVSG (Long-Running Updaters)"]
        Select --> Repair
        Select --> Oze
    end

    subgraph Log["Phase 8: Pluggable VirtualLog & Bounded Time"]
        Clock["Item 8.2a: Shm ClockBound / Huygens [earliest, latest] (~15ns)"]
        Lazy["Item 8.1: LazyLog Loglet (Decoupled Durability vs. Lazy Order)"]
        Fast["Item 8.2b: Autobahn / Accord 1-RTT Hangover-Free Loglet"]
        Clock --> Lazy
        Clock --> Fast
    end

    subgraph Storage["Phase 6, 9 & 10: Hardware-Sympathetic Storage & Agentic Streams"]
        Ring["Item 6.2: Registered-Buffer I/O Rings\n(Linux io_uring+FDP | Win CreateIoRing | macOS arm64 kqueue)"]
        Page["Item 6.3: SIEVE/S3-FIFO Eviction + Fence-Key/Prefix/1-Line-Hint Pages"]
        Col["Item 9.2: FastLanes (1024-bit Safe Auto-SIMD) + BtrBlocks Columnar"]
        Branch["Item 10.1: O(1) CoW Speculative Branch Overlays + Prolly Diffs"]
        DBSP["Item 10.2: Zero-Copy Streaming DBSP Reactive Views (XXH3-128)"]
    end

    In --> Exec --> CC --> Log
    Log --> Page --> Ring
    Log --> Col
    Log --> Branch
    Log --> DBSP
```

### Complete 5-Frontier / 10-Breakthrough Coverage Map
| Frontier | Bleeding-Edge Breakthrough | Part 2 Phase & Item |
|---|---|---|
| **1. Memory, Cache & Ring I/O Physics** | 1. Cooperative Coroutine Interleaving + Prefetching (`CoroBase` / `LeanStore`) | **Phase 6 — Item 6.1** |
| **1. Memory, Cache & Ring I/O Physics** | 2. Registered-Buffer I/O Rings (`io_uring`+FDP / Win `CreateIoRing` / `Aeolia` seam) | **Phase 6 — Item 6.2** |
| **1. Memory, Cache & Ring I/O Physics** | 3. `SIEVE` / `S3-FIFO` Zero-Lock Eviction + LeanStore Fence-Keys/Prefix/Hints | **Phase 6 — Item 6.3** |
| **2. Beyond Full Aborts & Static CC** | 4a. Statement-Level Partial Rollback & Transaction Repair (`MV3C`) | **Phase 7 — Item 7.1** |
| **2. Beyond Full Aborts & Static CC** | 4b. `Oze` Decentralized MVSG for Long-Running Updaters | **Phase 7 — Item 7.2** |
| **2. Beyond Full Aborts & Static CC** | 5. Online Adaptive CC Selector (`Polyjuice` space) + `DelayPart` Deferral | **Phase 7 — Item 7.3** |
| **3. Consensus & Clock Latency Floors** | 6. `LazyLog` Decoupled Durability vs. Lazy Global Ordering | **Phase 8 — Item 8.1** |
| **3. Consensus & Clock Latency Floors** | 7. `ClockBound`/`Huygens` Shm Time + `Autobahn`/`Accord` 1-RTT Loglets | **Phase 8 — Item 8.2** |
| **4. Interpreter & Scan Ceilings** | 8. Adaptive Tiered Execution + `<50 µs` Copy-and-Patch Stencil JIT | **Phase 9 — Item 9.1** |
| **4. Interpreter & Scan Ceilings** | 9. `FastLanes` Auto-Vectorized 1024-bit Layout + `BtrBlocks` Columnar | **Phase 9 — Item 9.2** |
| **5. Native Agentic Superpowers** | 10a. O(1) CoW Speculative Database Branching (`GenericVC` / Prolly Trees) | **Phase 10 — Item 10.1** |
| **5. Native Agentic Superpowers** | 10b. Zero-Copy Streaming `DBSP` Continuous Reactive Views | **Phase 10 — Item 10.2** |
| **Product Delivery: Single Binary + Library** | Unified Thread-per-Core `amphora` Binary (Server + CLI) & Embeddable Crate | **Phase 11 — Items 11.1–11.2** |
| **Language Ecosystem: Python & Node.js/TS** | Shared Zero-Copy FFI/Arrow Core + PyO3 (`abi3`/No-GIL) + Node-API v9 (`napi-rs`) | **Phase 12 — Items 12.1–12.3** |

---

## Phase 6: Hardware-Sympathetic Memory, Cache & Ring-I/O Physics (Frontier 1)

> **Goal:** Eliminate the two physical bottlenecks that remain even after every mutex and heap allocation is gone: **L3/DRAM pointer-chase stalls** and **kernel I/O-submission / SSD-GC tail stalls**.

### Item 6.1 — Cooperative Stackless Coroutine Interleaving & Software Prefetching (`CoroBase` / `LeanStore`)
**Description:** On modern multi-core CPUs, 50%–70% of OLTP CPU cycles sit stalled on LLC/DRAM misses during B-link tree descents and index lookups; on >RAM workloads, blocking `pread` wastes thousands of microseconds per page miss. Model every B-link descent and VDBE lookup loop as a **flat, stackless, zero-allocation state machine** (`ProbeTask` stored in a fixed per-core ring of `K` slots) and multiplex `K` concurrent transactions cooperatively on **one physical core** (`CoroBase`, PVLDB 2021; `LeanStore` Cooperative Async I/O, PVLDB 2024):
- **DRAM miss hiding:** Before dereferencing a child B-link frame index or `UndoSlabBank` segment offset, issue a portable non-faulting read prefetch hint and advance the core's round-robin cursor to `task[(i + 1) % K]` in **~5 ns** (zero OS context switch).
- **NVMe miss hiding:** On a buffer-pool miss, enqueue an async fixed-buffer read into the core's I/O ring (`Item 6.2`), park the `ProbeTask` in `WaitingIo(io_id)`, and immediately step ready tasks; the I/O completion event flips the task back to `Ready` with **zero polling**.
- **Adaptive concurrency factor `K` (zero picked constants):** `K` starts at `1` (adding **0 ns** overhead for single-client latency!) and adapts continuously to live ready-queue depth and measured stalls-per-instruction / in-flight NVMe queue depth, capped strictly by the core's L1/L2 task-state footprint (`MachineProfile::l2_bytes`).

**Implementation Example:**

```text
Single-Core Execution Timeline: Blocking vs. CoroBase/LeanStore Cooperative Interleaving (K=4)

Sequential Blocking (1 txn at a time — CPU stalled ~65% on L3/DRAM & NVMe):
[T1 cmp][---- DRAM stall ----][T1 cmp][-------- NVMe read stall --------][T1 done]

Cooperative Stackless Interleaving (K=4 on 1 core — zero OS context switches):
[T1 pref][T2 pref][T3 pref][T4 pref][T1 L1 hit][T2 L1 hit][T3 io-sub][T4 L1 hit][T1 done]...
         ▲ ~5 ns user-space switch hides T1's DRAM miss   ▲ T3 parks on ring; T4 runs!
```

```mermaid
stateDiagram-v2
    [*] --> Descend
    Descend --> Prefetched: Frame resident (issue prefetch, yield ~5ns)
    Descend --> WaitingIo: Pool miss (submit async ring read, clear ready_mask bit)
    Prefetched --> Descend: Next inner level (L1 hit!)
    Prefetched --> Done: Leaf cell found
    WaitingIo --> Descend: OS Ring Completion Event sets ready_mask bit
    Done --> [*]
```

```rust
/// Flat, zero-alloc, non-recursive coroutine state for one B-link point/range probe.
/// Stored inline inside a core-local pre-allocated array (0 heap allocs, 0 Box<dyn Future>).
pub enum ProbeStep {
    /// Need to inspect page `page_id` at B-link level `level`.
    Descend { page_id: u64, level: u8 },
    /// Prefetch hint issued for `frame_idx`; resume next micro-turn once line lands in L1.
    Prefetched { frame_idx: u32, page_id: u64, level: u8 },
    /// Async I/O submitted under `ring_token`; parked until OS completion event fires.
    WaitingIo { ring_token: u32, page_id: u64, level: u8 },
    /// Leaf cell resolved; hand control back to VDBE / Records operator.
    Done { found: bool },
}

/// Core-local cooperative multiplexer: zero locks, zero Arc, zero OS thread switches.
pub struct CoreCoroScheduler {
    tasks: Box<[ProbeSlot]>, // pre-allocated once per core, sized from MachineProfile::l2_bytes
    ready_mask: u64,         // bitset of ready slots (O(1) trailing_zeros dispatch!)
    active_k: usize,         // learned concurrency depth (1 when single client -> 0 ns tax)
}

impl CoreCoroScheduler {
    /// Runs one cooperative dispatch pass; exits immediately when `ready_mask == 0`
    /// and parks on the core's EventBell / I/O ring completion (100% event-driven).
    pub fn step_ready(&mut self, pool: &OptimisticPool, ring: &mut dyn IoRingBackend) -> usize {
        let mut completed = 0usize;
        while self.ready_mask != 0 {
            let idx = usize::try_from(self.ready_mask.trailing_zeros()).unwrap_or(0);
            let Some(slot) = self.tasks.get_mut(idx) else {
                break;
            };
            match slot.advance(pool, ring) {
                StepOutcome::YieldPrefetch => {
                    // Stays ready, rotates behind other ready slots in next pass.
                }
                StepOutcome::ParkedOnIo => {
                    self.ready_mask &= !(1u64 << idx);
                }
                StepOutcome::Finished => {
                    self.ready_mask &= !(1u64 << idx);
                    completed = completed.saturating_add(1);
                }
            }
        }
        completed
    }
}
```

**Exacting Acceptance Criteria:**
- At 1 client (`active_k == 1`), point-read `p50` and `p99.9` latency delta vs. direct non-interleaved descent is **`≤ 1%`** (`0 ns` coroutine tax when idle/single-client).
- On pointer-heavy in-memory secondary-index joins / random lookups over a working set > L3 cache (32–256 clients), CPU throughput increases by **`≥ 1.6×`** with **`0.0` extra allocations/txn**.
- On >RAM random point reads (dataset 4× RAM on NVMe), single-core IOPS increases by **`≥ 4×`** over blocking `pread` while keeping OS thread count equal to physical core count (`MachineProfile::cores`).
- Passes identically on Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`).

**Exhaustive Behavioral Test Scenarios:**
- **S6.1.1 (Interleaved split safety):** Multiplex 32 cooperative read/write probes on 1 core against a rapidly splitting B-link tree; verify every probe yields exact linearizable results matching a reference `BTreeMap` with 0 torn keys or lost tasks.
- **S6.1.2 (NVMe stall isolation):** Inject a simulated 15 ms I/O latency on 1% of pages while 99% hit RAM; verify cached transactions on the same core finish in `< 50 µs` without head-of-line blocking behind the slow I/O task.
- **S6.1.3 (Single-client collapse):** Run 1 client exclusively; assert `active_k == 1` and zero round-robin dispatch overhead.
- **S6.1.4 (Cancellation & deadline while parked):** Cancel a transaction / expire its `statement_timeout` while `ProbeStep::WaitingIo` is in flight; verify the in-flight I/O completion is safely drained without use-after-free or leaked slot bits and the caller receives typed `Timeout`/`Cancelled`.

---

### Item 6.2 — Cross-Platform Registered-Buffer I/O Rings & NVMe FDP (`io_uring` / Windows `CreateIoRing` / `Aeolia` Seam)
**Description:** Eliminate per-I/O kernel page pinning, file-descriptor validation, and SSD erase-block write-amplification tail spikes behind **one portable `IoRingBackend` seam** (zero `unsafe` outside named OS modules per `CLAUDE.md §12`):
- **Pre-registered contiguous buffer-pool & log slabs:** Register our pre-warmed Phase 1 slab banks and `VirtualLog` file descriptors with the kernel **once at open**:
  - **Linux (`amd64`, `arm64`):** `io_uring_register_buffers` + `io_uring_register_files` + `IORING_OP_READ_FIXED` / `WRITE_FIXED` + linked `WRITE_FIXED → FSYNC`. Where the NVMe controller exposes **Flexible Data Placement (FDP)** reclaim units (PVLDB/SIGMOD 2024–2025), tag `VirtualLog` writes (`RUH 0`: short-lived sequential), spill evictions (`RUH 1`: ephemeral), and checkpoint pages (`RUH 2`: long-lived) into separate NAND reclaim units—eliminating SSD GC mixing and crushing `p99.9` flash stalls! Also expose a clean `CompletionWake` seam ready for Linux **Aeolia (SOSP 2025)** hardware user-interrupt (`UINTR`) delivery once mainstream kernels ship it.
  - **Windows (`amd64`, `arm64`):** Probe Windows 11 / Server 2022+ I/O Rings (`CreateIoRing`, `BuildIoRingRegisterBuffers`, `BuildIoRingRegisterFileHandles`, `BuildIoRingReadFile` / `WriteFile` / `FlushFile`) for zero-syscall-per-op storage batching, falling back automatically on older Windows builds to overlapped IOCP (`FILE_FLAG_OVERLAPPED | FILE_FLAG_NO_BUFFERING`)—while keeping IOCP/RIO for TCP sockets!
  - **macOS (`arm64` Apple Silicon):** 16 KiB-aligned pre-warmed contiguous buffers + `F_NOCACHE` (when direct spill beats page cache, learned by bench) + `F_BARRIERFSYNC`/`F_FULLFSYNC` + `kqueue` async event wakeup.

**Implementation Example:**

```mermaid
flowchart LR
    Slabs["Pre-Warmed Contiguous Slab Banks\n(Registered ONCE at startup -> 0 per-IO VA pinning)"]

    subgraph OS["Portable IoRingBackend Seam"]
        Lin["Linux amd64 / arm64\nio_uring_register_buffers + FDP hints\n(Aeolia UINTR seam ready)"]
        Win["Windows amd64 / arm64\nCreateIoRing + BuildIoRingRegisterBuffers\n(IOCP fallback pre-Win11)"]
        Mac["macOS arm64 (Apple Silicon)\n16 KiB aligned + F_FULLFSYNC + kqueue"]
    end

    subgraph NVMe["NVMe FDP Reclaim Unit Isolation (WAF <= 1.25x)"]
        RU0["RUH 0: VirtualLog Append\n(Short-lived sequential)"]
        RU1["RUH 1: Buffer Spill\n(Ephemeral dirty eviction)"]
        RU2["RUH 2: Checkpoint Image\n(Long-lived cold pages)"]
    end

    Slabs --> Lin
    Slabs --> Win
    Slabs --> Mac
    Lin --> RU0
    Lin --> RU1
    Lin --> RU2
```

```rust
/// Placement hint mapping logical Amphora write streams to distinct NVMe FDP reclaim units.
/// Ignored harmlessly on devices/OSes without FDP (0 overhead, 100% portable).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WriteStreamHint {
    VirtualLogAppend = 0, // Short-lived sequential; truncated on checkpoint
    BufferSpill = 1,      // Ephemeral dirty eviction; never read on crash recovery
    CheckpointImage = 2,  // Long-lived cold data file pages
}

/// Registered slab handle returned once at open (avoids per-op VA pinning & FD lookup).
#[derive(Clone, Copy, Debug)]
pub struct RegisteredSlice {
    pub file_idx: u16,
    pub buf_idx: u16,
    pub buf_offset: u32,
    pub len: u32,
}

/// Portable OS ring seam: Linux io_uring, Windows CreateIoRing/IOCP, macOS arm64 kqueue,
/// and deterministic in-memory crash-injecting simulator.
pub trait IoRingBackend: Send {
    fn submit_read(&mut self, token: u32, file_off: u64, dst: RegisteredSlice) -> Result<(), LimboError>;
    fn submit_write_and_sync(
        &mut self,
        token: u32,
        file_off: u64,
        src: RegisteredSlice,
        hint: WriteStreamHint,
        sync: bool,
    ) -> Result<(), LimboError>;
    /// Submits queued SQEs and parks on OS completion event (0 polling, honors deadline).
    fn flush_and_wait(&mut self, min_complete: usize, out: &mut [IoCompletion]) -> Result<usize, LimboError>;
}
```

**Exacting Acceptance Criteria:**
- On Linux (`io_uring` fixed buffers) and Windows (`CreateIoRing` registered buffers), kernel CPU time per 100k random 4 KiB reads drops by **`≥ 35%`** vs. unregistered `pread`/IOCP, with **0** per-I/O heap allocations.
- On FDP-capable NVMe SSDs under sustained 2-hour write+checkpoint+spill soak, device Write Amplification Factor (WAF) drops from `≥ 2.5×` to **`≤ 1.25×`** and SSD-induced `p99.9` write spikes drop by **`≥ 50%`**.
- Identical crash-injection behavior (`0` lost acknowledged commits across 10,000 seeds) on all 3 OS backends + deterministic simulator.
- Cleanly falls back when `io_uring` is disabled by container seccomp (`ENOSYS`/`EPERM`) or on pre-Win11 Windows with typed capability logging and zero panics.

**Exhaustive Behavioral Test Scenarios:**
- **S6.2.1 (Seccomp / older-OS fallback):** Simulate `EPERM`/`ENOSYS` on `io_uring_setup` (Linux) and `ERROR_NOT_SUPPORTED` on `CreateIoRing` (Windows); verify automatic fallback to POSIX/IOCP backend with identical ACID durability and 0 errors.
- **S6.2.2 (Torn write & crash injection across backends):** Crash at every submission/completion boundary on Linux (`dm-flakey`), macOS `arm64` (VM power-off, `F_FULLFSYNC`), and Windows (hard power-off, `FlushFileBuffers`); verify 0 lost acknowledged commits and 0 corrupt pages.
- **S6.2.3 (Registered buffer lifetime / resize safety):** Dynamically grow the buffer pool by adding a new slab bank while I/O is in flight on existing registered banks; verify zero data corruption and zero stalled completions.

---

### Item 6.3 — Zero-Lock `SIEVE` / `S3-FIFO` Eviction & Native LeanStore Fence-Keys, Prefix Compression & 1-Cache-Line Hints
**Description:**
1. **Replace 2Q/ARC pointer-list eviction with `SIEVE` (NSDI 2024) + optional `S3-FIFO` entry filter (SOSP 2023 Best Paper):**
   - Each buffer-pool frame carries a single `visited: AtomicBool` bit inside its cache-line header; eviction runs over a flat ring of frame indices with a single `hand` cursor.
   - **Cache hit fast path:** `if !frame.visited.load(Ordering::Relaxed) { frame.visited.store(true, Ordering::Relaxed); }` — **0 locks, 0 pointer swaps, 0 cache-line writes on hot frames**!
   - Outperforms LRU and matches/beats ARC on skewed Zipfian and scan-polluted workloads while scaling **6× faster** under 32–256 concurrent readers. Keep `S3-FIFO` (small 10% entry FIFO filter + main FIFO + ghost ring) behind a reversible A/B switch for scan-heavy HTAP testing.
2. **Native LeanStore B-Link Page Format (`storage/versioned/page.rs`, *Evolution of LeanStore*, BTW 2023):**
   - Retires the auxiliary out-of-page [`key_heads.rs`](../crates/engine/storage/key_heads.rs) directory on versioned trees by baking all four structural wins **directly into every B-link page**:
     - **Immutable lower & upper fence keys** stored in the page header (validating splits/scans without external metadata).
     - **Automatic common-prefix truncation** computed from `lcp(lower_fence, upper_fence)`: strips repetitive prefixes (e.g., `(namespace, family)` in `Records`, composite index leading columns!) from every cell on the page—increasing keys/page 1.5×–3× and shrinking B-tree height!
     - **Inline 4-byte normalized key head** stored inside each 8-byte slot descriptor (compared as a single `u32` integer before touching variable-length cell bytes!).
     - **16-entry `Hints` array (`[u32; 16]`, exactly 64 bytes = 1 cache line!)** at the page header sampling evenly spaced slot key-heads—narrowing intra-page binary search to `≤ N/16` contiguous slots in **1 L1 cache-line read**!

**Implementation Example:**

```text
Native LeanStore B-Link Page Layout (4 KiB Atomic-Word Seqlock Frame)
┌──────────────────────────────────────────────────────────────────────────────┐
│ Header: fences(lo,hi) | prefix_len=LCP(lo,hi) | slot_count | right_sibling   │
├──────────────────────────────────────────────────────────────────────────────┤
│ Hints[16] : [ u32 x 16 ]  <-- EXACTLY 64 BYTES = 1 L1 CACHE LINE!           │
│             Binary search Hints first -> narrows lookup to 1/16th of page!   │
├──────────────────────────────────────────────────────────────────────────────┤
│ KeySlots[]: [ head:u32 | off:u16 | flags:u16 ]  (8B each; prefix stripped!)  │
├──────────────────────────────────────────────────────────────────────────────┤
│                         ... contiguous free space ...                        │
├──────────────────────────────────────────────────────────────────────────────┤
│ Variable Cells (growing downward): [ suffix_key | (opt 8B VersionHandle) | V ]│
└──────────────────────────────────────────────────────────────────────────────┘

SIEVE Zero-Lock Eviction Ring (NSDI 2024):
  New inserts -> [Head: v=0] [v=1] [v=0] [v=1] [Tail: v=0]
                                     ▲ Hand sweeps left:
                                     - if v==1: clear to 0, advance (second chance)
                                     - if v==0: EVICT! (Cache hit = 1 Relaxed bit check!)
```

```rust
/// Native LeanStore-style slotted B-link page header (fits cleanly inside atomic-word seqlock).
/// Hints occupy 1 single 64B cache line -> binary search narrows to 1/16th of page immediately.
#[repr(C)]
pub struct PageHeader {
    pub lower_fence_off: u16,
    pub lower_fence_len: u16,
    pub upper_fence_off: u16,
    pub upper_fence_len: u16,
    pub prefix_len: u16,    // LCP(lower_fence, upper_fence) stripped from every cell key!
    pub slot_count: u16,
    pub free_bytes: u16,
    pub flags: u16,
    pub right_sibling: u64,
    /// 16 evenly sampled 4-byte normalized key heads (64 bytes = 1 cache line).
    pub hints: [u32; 16],
}

/// 8-byte compact slot descriptor: compare `head` as a single u32 before touching cell bytes!
#[repr(C)]
#[derive(Clone, Copy)]
pub struct KeySlot {
    pub key_head: u32,   // Big-endian normalized 4 bytes immediately after `prefix_len`
    pub cell_off: u16,   // Byte offset inside page
    pub cell_flags: u16, // versioned, removed, overflow bits
}

/// SIEVE zero-lock cache hit: zero mutexes, zero list manipulation, zero dirty writes when hot.
#[inline]
pub fn sieve_touch(visited: &AtomicBool) {
    if !visited.load(Ordering::Relaxed) {
        visited.store(true, Ordering::Relaxed);
    }
}
```

**Exacting Acceptance Criteria:**
- On composite-key tables (like `__amphora_versions(namespace, family, key, rev)` and TPC-C `(w_id, d_id, o_id)`), prefix truncation cuts B-tree page count by **`≥ 35%`** and increases point-lookup throughput by **`≥ 1.5×`**.
- `SIEVE` buffer-pool hit path executes **0** locks and **0** shared writes on hot pages; under a simultaneous 10 GB sequential table scan + 32 hot OLTP point readers on a 64 MiB pool, hot OLTP `p99` degrades by **`≤ 10%`** (scan resistance).
- Zero auxiliary `KeyHeads` heap memory allocated for versioned B-link trees.

**Exhaustive Behavioral Test Scenarios:**
- **S6.3.1 (Prefix-compression & collation edge cases):** Insert keys sharing 0-byte, 3-byte, 64-byte, and 500-byte prefixes under `BINARY`, `NOCASE`, `RTRIM`, `DESC`, and PostgreSQL UTF-8/C collations across repeated splits and merges; compare every point seek (`LT`, `LE`, `EQ`, `GE`, `GT`) and full range scan against an uncompressed reference oracle.
- **S6.3.2 (Scan-pollution immunity):** Pin a Zipfian OLTP workload inside a constrained buffer pool, then fire 4 concurrent full-table scans over a cold 8×-RAM table; verify hot OLTP hit ratio stays `≥ 90%` under `SIEVE` / `S3-FIFO` (with LRU mutant failing as non-vacuity control).
- **S6.3.3 (Hint & prefix invariance across deletes/re-inserts):** Randomly insert, update, delete, and compact 100,000 keys on a single tree; verify `hints` remain monotonically ordered and every lookup finds the exact cell or insertion gap.

---

## Phase 7: Beyond Full Aborts & Static Concurrency Control (Frontier 2)

> **Goal:** Stop throwing away valid work on partial conflicts, stop starving long-running update transactions, and replace static CC choices with a live zero-constant cost-minimizing selector.

### Item 7.1 — Statement-Level Partial Rollback & Incremental Transaction Repair (`MV3C` / Fine-Grained Re-Execution)
**Description:** In multi-statement atomic batches (SQLite `Database::execute`, `amphora serve` `Write` batches, PostgreSQL pipelined batches, and `Records::commit` multi-op transactions), a conflict on statement `j` currently aborts and discards statements `0..j`. Leverage Phase 1's `TxnArena` (`SavepointMark` + flat `read_points` / `read_spans` tagged with `stmt_idx: u16`) to perform **zero-allocation Partial Transaction Repair** (`MV3C`, Dashti et al., SIGMOD):
- When `ResolverShard` detects a conflict on key `K`, it returns the **conflicting key/range** (not just a bare `SerializationFailure`).
- The execution worker scans its own flat `TxnArena::read_points` / `read_spans` in L1 cache to find the earliest `stmt_idx = c` whose reads overlap `K` (and checks dataflow dependency on prior statements' outputs).
- If `c > 0` and statements `0..c` had no conflicting reads and no side effects externalized to the client yet: truncate `TxnArena` to `stmt_marks[c]` in **O(1)**, refresh the conflict-window snapshot for statements `c..N`, and **re-execute ONLY statements `c..N`** (bounded by an adaptive retry budget derived from elapsed deadline—zero infinite loops!).

**Implementation Example:**

```mermaid
flowchart LR
    subgraph FullAbort["Traditional OCC/MVCC Full Abort"]
        FA["Stmts 0..7 (OK) + Stmt 8 (Conflict on K) + Stmt 9"] --> FDrop["Discard ALL 10 stmts & burn client RTT"]
    end

    subgraph PartialRepair["Item 7.1: MV3C TxnArena Partial Repair"]
        PR["Stmts 0..7 (OK) + Stmt 8 (Conflict witness K)"] --> Scan["Scan L1 read_points[]\nEarliest reader of K = Stmt 8"]
        Scan --> Trunc["O(1) TxnArena::rollback_to(mark[8])\nStmts 0..7 stay intact!"]
        Trunc --> Reexec["Re-execute ONLY Stmts 8..9\non fresh snapshot (0 allocs)"]
    end
```

```rust
/// Per-statement boundary stored in flat array inside TxnArena (0 extra allocs).
#[derive(Clone, Copy)]
pub struct StmtCheckpoint {
    pub stmt_idx: u16,
    pub mark: SavepointMark,
    pub read_points_start: u32,
    pub read_spans_start: u32,
    pub outputs_len: u32, // buffered client rows produced before this stmt
}

/// Finds earliest invalidated statement index from Resolver's conflict witness.
/// Pure flat scan over L1-resident read slices: O(reads), 0 allocations.
pub fn earliest_conflicting_stmt(
    arena: &TxnArena,
    conflict_tree: u64,
    conflict_key: &[u8],
) -> Option<u16> {
    arena.read_points_iter()
        .filter(|r| r.tree == conflict_tree && arena.slice(r) == conflict_key)
        .map(|r| r.stmt_idx)
        .min()
}
```

**Exacting Acceptance Criteria:**
- On a 10-statement batch (e.g., TPC-C NewOrder touching 9 cold stock rows + 1 hot district/item row in statement #10), partial repair cuts wasted CPU cycles per conflict by **`≥ 70%`** and increases effective commit throughput by **`≥ 2×`** vs. full-batch abort-and-restart.
- Performs **0** extra heap allocations on repair (reuses the exact same `TxnArena` slab).
- Strictly preserves full serializability (`0` anomalies across 10,000 Elle seeds—never mixes reads from two incompatible snapshots across non-commuting statements!).

**Exhaustive Behavioral Test Scenarios:**
- **S7.1.1 (Prefix preservation + suffix repair):** Run a 10-statement atomic SQLite and PG pipelined batch where statements 1–8 insert cold rows and statement 9 updates a contended hot key; inject concurrent conflict on statement 9; verify statements 1–8 execute once, statement 9–10 re-execute cleanly, final state matches strict serial execution, and client sees exact consistent output.
- **S7.1.2 (Cross-statement data dependency safety):** Statement 1 reads `X` into a temp/output variable used by statement 5; inject conflict on `X`; verify earliest invalidated statement resolves to `stmt_idx = 0` (full re-exec, NEVER repairing only statement 5 against stale `X`!).
- **S7.1.3 (Externalized output guard):** Under interactive PG protocol where statement 1's `DataRow`s were already flushed to the client socket, verify partial repair is strictly disabled (falls back cleanly to standard `40001` error so the client never sees contradictory result rows).

---

### Item 7.2 — `Oze` Decentralized Multi-Version Serialization Graph for Long-Running Update Transactions (`Oze`, PVLDB 2025)
**Description:** Precision Locking, OCC, and even SSI suffer severe false-positive aborts when **long-running update transactions** (bulk agent re-planning, online backfill batches, multi-table financial/inventory rollups) run alongside thousands of short OLTP transactions—often causing the long updater to starve forever. Integrate **`Oze`'s (PVLDB 2025)** decentralized Multi-Version Serialization Graph (MVSG) as an **opt-in / auto-promoted tier for long-running writers** (auto-activated only when an open writer's age crosses the live commit-rate conflict horizon—zero cost to short OLTP transactions!):
- Short transactions continue using our zero-lock Phase 3 `ResolverShard` fast path.
- Only long-running updaters register a lightweight node in a bounded, shard-local **MVSG** tracking exact `wr`/`ww`/`rw` precedence edges with concurrent writers.
- At commit, instead of blindly aborting because *some* read key changed (Precision Locking) or because of a false-positive `in -> pivot -> out` dangerous structure (SSI), Oze performs a **flat iterative cycle check** (`CLAUDE.md §11`, zero recursion!) on the MVSG: if no actual serialization cycle exists, the long updater **commits cleanly** by inserting itself at a valid topological position in the serial order!

**Implementation Example:**

```mermaid
flowchart LR
    TLong["Long Updater T_long\n(Scans 50k rows, updates 500)"]
    TS1["Short OLTP T1\n(Writes row A read by T_long)"]
    TS2["Short OLTP T2\n(Reads row B written by T_long)"]

    TLong -->|"rw edge (T_long < T1)"| TS1
    TS2 -.->|"No path back to T_long"| TLong
    Note["Precision Locking / SSI: FALSE ABORT!\nOze MVSG: Iterative cycle check finds NO cycle\n-> Places T_long topologically before T1 -> COMMITS!"]
```

```rust
/// Bounded, non-recursive MVSG node for long-running update transactions (Oze, PVLDB 2025).
/// Zero overhead on short transactions (allocated from fixed pool only on long-writer promotion).
pub struct MvsgNode {
    pub txn_slot: u32,
    /// Lower/upper bounds on valid topological serialization slot relative to concurrent commits.
    pub min_order: AtomicU64,
    pub max_order: AtomicU64,
    /// Bounded inline edge list (escalates to standard abort if degree exceeds bound -> §2).
    pub in_edges: FixedVec<u32, 64>,
    pub out_edges: FixedVec<u32, 64>,
}
```

**Exacting Acceptance Criteria:**
- A 10-second analytical update transaction touching 50,000 rows alongside 32 concurrent OLTP writers running 50,000 TPS commits on its **first attempt (`≥ 95%` first-try commit rate)** whenever no true dependency cycle exists (vs. `< 5%` under Precision Locking / OCC).
- Short OLTP throughput and `p99.9` latency change by **`≤ 1%`** when no long updater is active (`0 ns` fast-path overhead).
- `0` serializability anomalies across 10,000 Elle seeds mixing long updaters and short OLTP writers.

**Exhaustive Behavioral Test Scenarios:**
- **S7.2.1 (Long updater vs. OLTP storm, acyclic):** Run a long updater scanning 10,000 rows and updating 500 disjoint rows while 32 OLTP writers continuously update other rows in the same table; verify the long updater commits without starvation and all balances/invariants hold.
- **S7.2.2 (Long updater true cycle rejection):** Construct an explicit true `T_long -> T_short -> T_long` cycle; verify Oze detects the cycle iteratively and refuses `T_long` with typed `SerializationFailure` / `40001`.
- **S7.2.3 (Graph degree bound safety):** Force > 64 distinct concurrent edges on one long updater; verify bounded refusal/fallback to standard abort with zero unbounded memory growth (`CLAUDE.md §2`).

---

### Item 7.3 — Online Adaptive CC Policy Selector (`Polyjuice` Action Space) & `DelayPart` Contextual Deferral (SIGMOD 2025)
**Description:**
1. **Online Cost-Minimizing CC Policy Selector (replacing static policies and offline Polyjuice RL):** Each shard's `HotKeySketch` continuously tracks EWMA cost per committed transaction across five concrete actions from the Polyjuice (OSDI 2021) policy space: `{OptimisticAbort, RowWait, BambooEarlyRetire, CaracalBatch, Escrow}` (filtered strictly by what the transaction's `TxnPolicy` legally permits—e.g., never violating PostgreSQL 19.0 isolation guarantees!). When a hot key's live measured `(abort_reexec_ns)` exceeds `(wait_or_batch_ns)`, the shard switches that key's policy online within milliseconds—**zero picked thresholds, zero offline training, zero operator knobs**.
2. **`DelayPart` ("Wait and See", SIGMOD 2025) Contextual Deferral inside Lane B:** When a Lane B Caracal/Detock micro-batch contains a small subset of transactions with contextual conflicts (e.g., 5% of a batch collides with an earlier transaction in the batch), instead of stalling the whole batch or aborting them, **defer only the conflicting subset** into the immediately following micro-wave while dispatching the 95% conflict-free partition at full multi-core parallelism!

**Implementation Example:**

```mermaid
stateDiagram-v2
    [*] --> OptimisticAbort: Default low contention (0 lock overhead)
    OptimisticAbort --> RowWait: abort_cost > wait_cost (PG/SQLite)
    RowWait --> BambooEarlyRetire: wait_queue_depth >= 1 on hot row
    OptimisticAbort --> CaracalBatch: One-shot hot key skew spike
    CaracalBatch --> DelayPart: Contextual conflict subset (defer <= 1 wave)
    DelayPart --> CaracalBatch: Promoted to head of next wave
    OptimisticAbort --> Escrow: Pure commutative numeric delta (0 conflicts)
    BambooEarlyRetire --> OptimisticAbort: Contention cools (EWMA drops)
    CaracalBatch --> OptimisticAbort: Contention cools (EWMA drops)
```

```rust
/// Live per-key-bucket cost telemetry (all values in nanoseconds EWMA; zero magic constants).
#[derive(Clone, Copy, Default)]
pub struct PolicyCostTelemetry {
    pub optimistic_eff_ns: u64, // exec_ns / commit_probability
    pub lock_wait_eff_ns: u64,  // exec_ns + wait_ns
    pub bamboo_eff_ns: u64,     // exec_ns + cascade_penalty_ns
    pub batch_eff_ns: u64,      // queue_ns + l1_serial_exec_ns
}

impl PolicyCostTelemetry {
    /// Picks the minimum-cost legal ContentionMode allowed by `allowed_mask`.
    #[inline]
    pub fn choose_lowest_cost(&self, allowed_mask: u8) -> ContentionMode {
        let mut best = (u64::MAX, ContentionMode::OptimisticAbort);
        let candidates = [
            (0u8, self.optimistic_eff_ns, ContentionMode::OptimisticAbort),
            (1u8, self.lock_wait_eff_ns, ContentionMode::WaitAndRecheck),
            (2u8, self.bamboo_eff_ns, ContentionMode::BambooEarlyRetire),
            (3u8, self.batch_eff_ns, ContentionMode::DeterministicLane),
        ];
        for (bit, cost, mode) in candidates {
            if (allowed_mask & (1 << bit)) != 0 && cost < best.0 {
                best = (cost, mode);
            }
        }
        best.1
    }
}
```

**Exacting Acceptance Criteria:**
- Across a dynamic 4-phase workload shift (uniform read-heavy → uniform write-heavy → Zipf `α = 0.99` hotspot → mixed TPC-C), the online selector stays within **`≥ 92%`** of an oracle that knew the best static policy for each phase in advance, converging within **`≤ 100 ms`** of each regime shift.
- `DelayPart` contextual deferral boosts Lane B throughput on 10%–30% conflict-rate batches by **`≥ 1.4×`** while bounding max deferral count per transaction to prevent starvation (guaranteed promotion to head of next wave after 1 deferral!).
- Never violates dialect isolation rules (e.g., never bypasses PG `40001` rules or `READ COMMITTED` EvalPlanQual).

**Exhaustive Behavioral Test Scenarios:**
- **S7.3.1 (Regime-shift adaptation):** Run uniform → hotspot → uniform workload continuously; verify automatic mode switching without drops, hangs, or serializability anomalies (`0` Elle anomalies across transition boundaries!).
- **S7.3.2 (Deferral starvation immunity):** Submit a transaction that conflicts with every incoming wave on a hot key; verify `DelayPart` defers it at most once before pinning it to the head of the next wave so its `p99.9` tail stays strictly bounded.

---

## Phase 8: Breaking the Consensus, Clock & Ordering Latency Floors (Frontier 3)

> **Goal:** Push Amphora's distributed `VirtualLog` beyond classic leader-bottlenecked, eager-ordered Raft—achieving 1-RTT WAN commits, zero election hangovers, and microsecond-tight clock uncertainty on commodity clouds.

### Item 8.1 — `LazyLog` Pluggable Lazy-Order Loglet (`LazyLog`, SOSP 2024)
**Description:** Add a pluggable **`LazyOrderLoglet`** behind Phase 3's `VirtualLog` trait for append-dominated agentic streams (conversation logs, event feeds, telemetry, bulk imports, audit appends, multi-shard inserts) where agents ingest at massive write rates and readers consume asynchronously:
- **Decoupled durability vs. ordering:** On `append()`, the writer replicates the `CommitEnvelope` durably to a fault-tolerant shard quorum immediately (`1 local RTT`, zero global/cross-shard sequencer lock!) and receives a durable `UnorderedTicket`.
- **Lazy linearizable binding:** The instant *any* reader (or conflicting transaction) accesses a key range / log tail past `ordered_frontier`, the loglet runs a fast **lazy-seal barrier** that binds all durable unordered shards into a single deterministic, linearizable total order before the read returns—guaranteeing **100% strict linearizability** for every reader while eliminating eager ordering contention on the write critical path!

**Implementation Example:**

```mermaid
sequenceDiagram
    participant W1 as Agent Writer 1
    participant W2 as Agent Writer 2
    participant S1 as Shard 1 Quorum (US)
    participant S2 as Shard 2 Quorum (US)
    participant R as Reader / Conflicting Txn

    par Decoupled Durable Ingestion (0 Global Sequencer Stall!)
        W1->>S1: Append E1 (1 local quorum RTT)
        S1-->>W1: Durable UnorderedTicket(S1, #42)
        W2->>S2: Append E2 (1 local quorum RTT)
        S2-->>W2: Durable UnorderedTicket(S2, #19)
    end
    Note over S1,S2: No eager cross-shard consensus paid during burst ingestion!
    R->>S1: Read past ordered_frontier
    R->>S2: Lazy-Seal Barrier (binds S1:#42, S2:#19 into 1 deterministic linearizable order)
    S1-->>R: Exact strictly-linearizable stream [E1, E2]
```

```rust
/// Pluggable VirtualLog mode selected per group/stream class (never weakens linearizability).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOrderingMode {
    /// Standard eager ordering (hyper-raft / Autobahn): ideal for immediate-read OLTP.
    Eager,
    /// LazyLog (SOSP 2024): durable quorum ingest first; linearizable total order bound
    /// lazily on first read or conflicting write (ideal for 1M+ ev/s agentic event streams).
    LazyOnRead,
}
```

**Exacting Acceptance Criteria:**
- On multi-shard append-heavy agentic ingestion (64+ concurrent writers across 16 shards), `LazyOrderLoglet` slashes write `p99` by **`≥ 2×`** and `p99.9` by **`≥ 3×`** vs. eager globally-sequenced logs while sustaining linear write scaling across shards.
- Every read after a durable write observes **strict linearizability** (never misses a durable write, never observes two different orders across two readers or across crashes).
- Bound on un-ordered durable backlog (`max_unordered_bytes`, derived from memory budget) triggers automatic event-driven sealing before read latency can spike.

**Exhaustive Behavioral Test Scenarios:**
- **S8.1.1 (Linearizability across concurrent readers & crashes):** Write 10,000 events across 8 shards via `LazyOrderLoglet`; concurrently fire readers from 3 replicas and kill 1 replica per shard at random steps; verify all surviving replicas agree on **one identical total order** containing every acknowledged event (`0` linearizability violations).
- **S8.1.2 (Read-after-write latency bound):** Ingest 100k events with zero readers, then issue an immediate read; verify bounded auto-sealing kept the lazy-seal latency within the target read `p99` budget (no latency cliff!).

---

### Item 8.2 — Shared-Memory Microsecond Clock Bounds (`ClockBound` / `Huygens`) & Leaderless 1-RTT / Hangover-Free Loglets (`Accord` / `Nezha` / `Autobahn`)
**Description:**
1. **Shared-Memory Bounded Time Seam (`BoundedClock`):** Expose a zero-syscall, lock-free shared-memory time reader (`~15 ns` per read via seqlock over a single cache line!) supporting:
   - **AWS `ClockBound` / Linux PTP `phc` / `chrony` shm** on cloud VMs & bare metal (typical uncertainty `ε ≈ 15–100 µs`),
   - **Huygens-style software peer-probe calibration** (NSDI 2018) over Amphora's existing node transport when hardware PTP/ClockBound isn't installed,
   - **Pure HLC fallback** on isolated laptops (`ε = 0` locally).
   - Feeds directly into Phase 3's **Aurora DSQL Adjudicators** (cutting uncertainty-window retries near zero), Phase 4's **Detock opportunistic timestamps** (shrinking WAN lookahead slack), and **follower closed-time reads**!
2. **Leaderless 1-RTT & Hangover-Free `FastPathLoglet` (`Accord` CEP-15; `Nezha`, VLDB 2023; `Autobahn`, SOSP 2024):**
   - Implement a second consensus loglet alongside `hyper-raft` behind `VirtualLog` that separates **parallel asynchronous data dissemination** from **fast-path ordering** (Autobahn's blip-immune pipelining + Accord/Nezha's leaderless 1-RTT quorum path for unconflicted entries).
   - Eliminates Raft's **2-RTT follower-write penalty** (client → leader → quorum → leader → client) AND eliminates Raft's **multi-hundred-millisecond election hangover** after transient WAN blips!

**Implementation Example:**

```mermaid
sequenceDiagram
    participant C as Client (EU Region)
    participant EU as EU Replica
    participant US as US Leader / Replica
    participant AP as AP Replica

    Note over C,AP: Classic Raft (2 WAN RTTs from follower region = ~120 ms)
    C->>EU: Write X
    EU->>US: Forward to Leader (0.5 RTT)
    US->>EU: AppendEntries (0.5 RTT)
    US->>AP: AppendEntries
    EU-->>US: Quorum Ack (0.5 RTT)
    US-->>EU: Commit Reply (0.5 RTT)
    EU-->>C: Done (~2 WAN RTTs)

    Note over C,AP: Item 8.2 FastPathLoglet (Accord/Nezha/Autobahn = 1 WAN RTT = ~60 ms!)
    C->>EU: Write Y (stamped via 15 ns ClockBound shm)
    par 1-RTT Fast-Path Quorum Multicast
        EU->>US: PreAccept(Y, ts)
        EU->>AP: PreAccept(Y, ts)
    end
    US-->>EU: Fast-Path Ack (0.5 + 0.5 = 1 RTT)
    EU-->>C: Durable Commit! (0 leader hop, 0 election hangover)
```

```rust
/// Lock-free ~15 ns bounded time interval [earliest_ns, latest_ns] read from shm seqlock.
#[derive(Clone, Copy, Debug)]
pub struct TimeInterval {
    pub earliest_ns: u64,
    pub latest_ns: u64,
}

impl TimeInterval {
    #[inline]
    pub fn uncertainty_ns(self) -> u64 {
        self.latest_ns.saturating_sub(self.earliest_ns)
    }

    /// Strict external-consistency check: true iff `self` definitely happened before `other`.
    #[inline]
    pub fn strictly_before(self, other: Self) -> bool {
        self.latest_ns < other.earliest_ns
    }
}

/// Pure sans-IO seam: implemented by ClockBound shm, Huygens peer calibration,
/// or deterministic simulator clock (with injectable drift/skew faults).
pub trait BoundedClock: Send + Sync {
    fn now_bounds(&self) -> TimeInterval;
}
```

**Exacting Acceptance Criteria:**
- `BoundedClock::now_bounds()` executes in **`≤ 25 ns`**, **0 syscalls**, **0 heap allocations**, and **0 locks** across Linux, macOS `arm64`, and Windows.
- With `FastPathLoglet` enabled on a 3-region 60 ms WAN lab, unconflicted writes originating in *any* region commit in **`1 WAN RTT` (~60 ms)** instead of 2 WAN RTTs (~120 ms for a follower region in Raft), with **0** leader bottleneck.
- Under a synthetic 150 ms network blip to 1 node, `FastPathLoglet` recovers to steady-state `p99` within **`≤ 20 ms`** after the blip ends (zero Raft election hangover!).
- `0` safety/linearizability violations across 10,000 simulated seeds with simultaneous clock drift, packet loss, reordering, and node crashes.

**Exhaustive Behavioral Test Scenarios:**
- **S8.2.1 (Clock-step / excessive-drift safety):** Inject a sudden `+500 ms` clock jump and an expired ClockBound lease (`DISRUPTED` status); verify the engine widens uncertainty / falls back to HLC/quorum ordering cleanly and NEVER commits an out-of-order timestamp.
- **S8.2.2 (Transient blip hangover comparison):** Inject periodic 100 ms packet-drop blips on a 3-node LAN and 3-region WAN; compare `hyper-raft` vs. `FastPathLoglet`; verify `FastPathLoglet` exhibits 0 leader elections and `≥ 5×` lower `p99.9` latency during recovery.
- **S8.2.3 (Live VirtualLog hot-swap):** Upgrade a live group from `hyper-raft` loglet to `FastPathLoglet` (and back) at log index `L` under continuous load; verify 0 dropped writes, 0 duplicated commits, and identical state on all replicas.

---

## Phase 9: Eliminating Interpreter & Columnar Scan Ceilings (Frontier 4)

> **Goal:** Once concurrency and I/O bottlenecks are gone, ensure Amphora's **query execution** and **columnar analytics** also clear the 10×–50× bar against PostgreSQL 19.0 and DuckDB without JIT compilation stalls or hand-written SIMD lock-in.

### Item 9.1 — Adaptive Tiered Execution with `< 50 µs` Copy-and-Patch Stencil Compilation (`Umbra Flying Start` / `Copy-and-Patch`)
**Description:** Amphora's VDBE bytecode interpreter (`crates/engine/vdbe/execute.rs`) still pays indirect dispatch and register-boxing overhead on tight predicate filters, expression evaluation, hash-probe loops, and high-frequency prepared OLTP statements.
- **Tier 0 (`0 µs` compile):** Existing vectorized safe-Rust bytecode interpreter executes immediately on first run (never stalls short ad-hoc OLTP queries with LLVM's 10–100 ms compile latency!).
- **Tier 1 (`< 50 µs` compile — Copy-and-Patch, Xu & Kjolstad OOPSLA 2021):** At build time, compile small, self-contained C/Rust operator stencils (predicate comparisons, arithmetic, tuple decode, hash-join probe, aggregation step) for **`amd64`** and **`arm64`** into embedded immutable stencil tables with relocation hole descriptors. At runtime, when a prepared statement or long scan's cumulative interpreter time crosses its **learned ski-rental break-even** (total interpreted time ≥ measured stencil stitch time—zero magic constants!), stitch the stencils by `memcpy` + immediate patching into a pre-allocated W^X code arena (`MAP_JIT` + `pthread_jit_write_protect_np` on macOS `arm64`, `VirtualAlloc` + `VirtualProtect` on Windows `amd64`/`arm64`, `mmap`/`mprotect` on Linux `amd64`/`arm64`)!
- **Portability & safety invariant:** Code-memory mapping lives strictly inside one named `cfg` seam (`crates/engine/vdbe/jit_mem.rs`); on restricted environments where executable memory is disallowed (e.g., locked-down containers / W^X-enforced sandboxes), execution stays seamlessly on Tier 0 with **zero errors and zero semantic difference**.

**Implementation Example:**

```mermaid
flowchart LR
    SQL["Prepared / Scan Plan"] --> T0["Tier 0: Vectorized Safe VDBE\n(0 us compile; runs immediately)"]
    T0 --> Gate{"cumulative_interp_ns >=\nmeasured_stitch_ns?\n(Ski-Rental Break-Even)"}
    Gate -->|"No (short ad-hoc query)"| Done["Return rows (0 compile tax!)"]
    Gate -->|"Yes (hot stmt / long scan)"| Stitch["Copy-and-Patch Stitcher (<50 us)\nmemcpy pre-compiled amd64/arm64 stencils\n+ patch Imm/Reg holes into W^X Arena"]
    Stitch --> T1["Tier 1: Native Stencil Execution\n(2.5x-6x faster; 0 runtime LLVM)"]
```

```rust
/// Build-time generated stencil metadata (pure immutable static data; 0 runtime LLVM).
pub struct StencilMeta {
    pub bytes: &'static [u8],
    pub holes: &'static [PatchHole],
}

#[derive(Clone, Copy)]
pub struct PatchHole {
    pub offset: u16,
    pub kind: HoleKind, // Imm64, Imm32, RelBranch32, RegOffset
    pub operand_slot: u8,
}

/// Adaptive ski-rental tiering decision (0 arbitrary execution-count thresholds!).
#[inline]
pub fn should_promote_to_stencil(cumulative_interp_ns: u64, measured_stitch_ns: u64) -> bool {
    cumulative_interp_ns >= measured_stitch_ns
}
```

**Exacting Acceptance Criteria:**
- Stencil compilation latency for a 20-operator SQL filter/aggregate/OLTP plan is **`≤ 50 µs` p99** (≥ 200× faster than LLVM `-O3`), with **0** per-query heap allocations (fixed ring of reusable code-arena slots).
- Compute-bound OLTP prepared statements and TPC-H / JOB scan-filter-aggregate pipelines run **`≥ 2.5×–6×`** faster than Tier 0 VDBE interpretation and **`≥ 10×`** faster than PostgreSQL 19.0.
- Byte-for-byte identical query results, NULL propagation, integer overflow errors (`22003` in PG vs. real promotion in SQLite), and division-by-zero semantics between Tier 0 and Tier 1 across the entire SQLite and PG 19 regression suites!

**Exhaustive Behavioral Test Scenarios:**
- **S9.1.1 (Differential Tier 0 vs. Tier 1 oracle):** Run every statement in the PG 19 regression suite (243 files) and SQLite corpus through BOTH Tier 0 (forced interpreter) and Tier 1 (forced stencil) on Linux `amd64`/`arm64`, macOS `arm64`, and Windows `amd64`/`arm64`; expect **0** differing rows, types, or error codes.
- **S9.1.2 (Mid-scan adaptive promotion):** Run a 5M-row analytical scan starting on Tier 0; verify promotion to Tier 1 occurs seamlessly mid-query at the ski-rental break-even point with exact identical aggregate output.
- **S9.1.3 (No-exec sandbox fallback):** Disable executable page allocation (simulate `EACCES` / macOS hardened runtime without JIT entitlement); verify transparent fallback to Tier 0 with 0 panics and 0 failed queries.
- **S9.1.4 (Code-arena bounded eviction):** Prepare 50,000 distinct statements under a 4 MiB JIT code-arena budget; verify old stencils evict safely via epoch reclamation (never freeing code while an active worker executes inside it!).

---

### Item 9.2 — Portable Auto-Vectorized `FastLanes` + `BtrBlocks` Columnar Copies (`FastLanes` PVLDB 2023; `BtrBlocks` SIGMOD 2023)
**Description:** Upgrade Amphora's snapshot-exact columnar copies (`crates/columnar`, `crates/engine/storage/versioned/columns*.rs`) fed from `VirtualLog`'s zero-copy `CommitEnvelope` stream:
- **`FastLanes` Unified Transposed 1024-Bit Layout (Afroozeh & Boncz, PVLDB 2023):** Store columnar numeric/dictionary vectors in transposed 1024-value mini-blocks using **100% safe, portable Rust loops** structured so LLVM auto-vectorizes across AVX2, AVX-512, and ARM NEON with **zero platform-specific SIMD intrinsics**—decoding `> 100 billion integers/sec` (~40 values/cycle) and fusing predicate evaluation directly over compressed bit-packed vectors!
- **`BtrBlocks` Sampling Cost Cascade (Kuschewski et al., SIGMOD 2023):** When sealing a columnar block from the commit stream, sample a small fixed fraction of values to select the cheapest encoding cascade (`Constant` / `RLE` / `Dictionary` / `Frame-of-Reference + FastLanes Bit-Packing` / `FSST` fast symbol-table string compression) by measured compression-ratio × decode-speed cost—**zero picked encoding heuristics**.

**Implementation Example:**

```text
FastLanes 1024-Value Unified Transposed Layout (Safe Rust Auto-SIMD on AVX2/AVX-512/NEON)

Logical stream: [v0, v1, v2, ..., v1023]
Transposed into 32 independent vertical SIMD lanes (32 rows x 32 lanes = 1024 vals):
  Lane 0   Lane 1   Lane 2   ...  Lane 31
 ┌────────┬────────┬────────┬───┬────────┐
 │  v0    │  v32   │  v64   │...│  v992  │  Row 0  ──► 1 parallel SIMD register unpack!
 │  v1    │  v33   │  v65   │...│  v993  │  Row 1  ──► 0 loop-carried dependencies!
 │  ...   │  ...   │  ...   │...│  ...   │  ...
 │  v31   │  v63   │  v95   │...│  v1023 │  Row 31 ──► >40 values decoded / CPU cycle!
 └────────┴────────┴────────┴───┴────────┘
```

```rust
/// 1024-value FastLanes transposed mini-block (100% safe Rust; auto-vectorizes on amd64 & arm64).
/// Unpacks `bit_width`-bit values with fused Frame-of-Reference `base` addition at >40 vals/cycle.
pub fn fastlanes_unpack_add_u32(
    packed: &[u32],
    bit_width: u8,
    base: u32,
    out: &mut [u32; 1024],
) -> Result<(), LimboError> {
    if bit_width > 32 {
        return Err(LimboError::Corrupt("fastlanes: invalid bit width".into()));
    }
    let mask = if bit_width == 32 { u32::MAX } else { (1u32 << bit_width).saturating_sub(1) };
    // Transposed 32-lane inner loop: zero loop-carried dependencies -> full SIMD codegen
    // on x86_64 AVX2/AVX-512 and aarch64 NEON without a single `unsafe` intrinsic.
    for row in 0..32usize {
        for lane in 0..32usize {
            let idx = row.saturating_mul(32).saturating_add(lane);
            let val = extract_lane_bits(packed, row, lane, bit_width, mask);
            if let Some(slot) = out.get_mut(idx) {
                *slot = base.wrapping_add(val);
            }
        }
    }
    Ok(())
}
```

**Exacting Acceptance Criteria:**
- Columnar integer scan + filter throughput reaches **`≥ 40 billion values/sec`** per core (or memory-bandwidth saturation on the host machine) in 100% safe Rust on both `amd64` and `arm64`.
- Columnar copy RAM footprint drops by **`≥ 3×`** vs. uncompressed columnar blocks on TPC-H SF 10 and JOB datasets, allowing 3× more tables to stay resident inside the shared process memory budget.
- Exact snapshot parity: every analytical query answered from FastLanes/BtrBlocks columnar copies returns **bit-identical** results to row-store scans at every snapshot timestamp (`AC-CB.4.2`).

**Exhaustive Behavioral Test Scenarios:**
- **S9.2.1 (Round-trip fuzzing across all encodings):** Fuzz every bit-width (`0..=64`), NULL bitmap pattern, negative/extreme `i64`/`f64`, and UTF-8 string distribution (including empty, NUL-bearing, and high-entropy blobs) through `BtrBlocks` encode → `FastLanes` decode + fused filter; assert exact equality on 100,000 random blocks.
- **S9.2.2 (Snapshot consistency under concurrent updates):** Continuously mutate rows across 32 writers while running TPC-H / JOB aggregates on `FastLanes` columnar copies; verify every query matches the exact row-store answer at its pinned `snap_ts`.

---

## Phase 10: Native Agentic Database Superpowers (Frontier 5)

> **Goal:** Build the two capabilities that separate an **agentic Meta-scale database** from every legacy RDBMS on Earth: **sub-millisecond O(1) speculative database branching** and **zero-copy streaming DBSP continuous views**.

### Item 10.1 — Instant O(1) CoW Speculative Database Branching & Structural Diff/Merge (`GenericVC` / Overlay Forks / Prolly Digests)
**Description:** Autonomous AI agents executing MCTS / Tree-of-Thoughts planning, speculative schema migrations, or parallel tool trials need instant, isolated, writable database sandboxes—without cloning gigabytes of storage or spinning up containers. Unify MVCC and Git-style branching (`GenericVC`, Yilmaz & Dittrich, CIDR 2025; Neon LSN-overlay branching) directly on top of Phase 3's `VirtualLog` + `Log-Tail Overlay`:
- **O(1) Branch Fork (`< 10 µs`, 0 bytes copied):** Creating branch `B` from parent `P` at `fork_ts` allocates one tiny `BranchDescriptor { id, parent_id, fork_ts, overlay_budget }`! Reads on `B` consult `B`'s lock-free `BranchOverlay` first, falling through to `P` pinned at `fork_ts` (recursive chains flattened iteratively into a bounded ancestor array—zero runtime recursion per `CLAUDE.md §11`!).
- **Full ACID SQLite, PG 19 & `Records` inside every branch:** Every branch runs the exact same `TxnArena`, `TxnPolicy`, savepoints, and indexes—and dropping a failed speculative world simply releases `B`'s overlay slab in **O(1)** (`< 1 µs`)!
- **Atomic Conflict-Checked Merge / Promotion:** Merging branch `B` back into `main` feeds `B`'s net `(read_set, write_set, fork_ts)` directly through Phase 3's **Sharded Resolver**: if no conflicting write landed on `main` in `(fork_ts, now]`, `B`'s `CommitEnvelope` commits atomically into `main`'s `VirtualLog`; on conflict, returns a typed conflict diff listing the exact colliding keys for semantic resolution!
- **Optional Prolly-Tree / Merkle-Search-Tree Digests:** On sync/audit/branch-diff trees, content-defined rolling-hash chunk boundaries yield history-independent tree hashes, enabling **O(Δ log N)** cryptographic diffs between branches and ultra-fast offline-laptop reconnect sync (`T-T1.8.1`).

**Implementation Example:**

```mermaid
flowchart TD
    Main0["main @ T0 (100 GB Base B-Link)"] -->|"0 bytes copied (<10 us fork!)"| BA["branch-A Overlay\n(Agent Plan 1: failed test)"]
    Main0 -->|"0 bytes copied (<10 us fork!)"| BB["branch-B Overlay\n(Agent Plan 2: wrote row X)"]
    Main0 -->|"0 bytes copied (<10 us fork!)"| BC["branch-C Overlay\n(Agent Plan 3: disjoint rows Y,Z)"]
    Main0 --> Main1["main @ T1 (concurrently updated row X)"]

    BA -->|"O(1) Drop (<50 us)"| Freed["Overlay Slab Recycled"]
    BB -->|"Merge check via Sharded Resolver"| Conf["Typed MergeOutcome::Conflicts(X)\n(main untouched!)"]
    BC -->|"Merge check via Sharded Resolver"| Main2["main @ T2\n(Atomic CommitEnvelope Append!)"]
```

```rust
/// O(1) writable database branch descriptor: 0 bytes copied at fork time.
pub struct BranchDescriptor {
    pub id: u64,
    pub parent_id: Option<u64>,
    /// Immutable snapshot timestamp of `parent_id` where this branch forked.
    pub fork_ts: u64,
    /// Bounded depth (iterative lookup over flat ancestor chain; zero recursion!).
    pub depth: u8,
    /// Branch-local lock-free overlay slab charged strictly to process memory budget.
    pub overlay_id: u32,
}

/// Atomic merge outcome when promoting a speculative agent branch into its parent.
pub enum MergeOutcome<'a> {
    Committed { new_parent_ts: u64 },
    Conflicts { colliding_keys: &'a [KeySlice] }, // exact witness for agentic 3-way merge
    Refused(Refusal),
}
```

**Exacting Acceptance Criteria:**
- Forking a 100 GB database takes **`≤ 10 µs` p99** and **`≤ 1 KiB`** initial memory (`0` bytes of base data copied).
- Running **1,000 concurrent speculative agent branches** on one node adds **`≤ 2%`** overhead to `main` branch OLTP throughput.
- Dropping a failed speculative branch frees 100% of its overlay memory in **`≤ 50 µs`**.
- Merging a non-conflicting branch into `main` is strictly atomic and serializable (`0` anomalies across 10,000 Elle seeds); merging a conflicting branch never silently overwrites `main`'s newer writes!

**Exhaustive Behavioral Test Scenarios:**
- **S10.1.1 (100-way parallel agent MCTS exploration):** Fork 100 writable branches off `main` at `T0`; each branch runs conflicting DDL + 500 DML writes through both `SqliteDialect` and `PostgresDialect`; verify complete isolation between all 100 branches and `main`; drop 99 losing branches; merge the 1 winner atomically into `main`; verify exact expected state and zero leaked memory.
- **S10.1.2 (Merge conflict detection):** Fork `B` at `T0`; `B` updates row `X`; concurrently `main` updates row `X` at `T1 > T0`; attempt merge of `B → main`; expect `MergeOutcome::Conflicts` naming `X` with `main` completely untouched.
- **S10.1.3 (Nested branch depth & memory bound):** Attempt to create nested branches past max depth or fill a runaway branch overlay past its budget; expect typed `TooDeep` / `MemoryBudget` refusal with parent and sibling branches completely unaffected.
- **S10.1.4 (Crash recovery of durable branches):** Persist an active branch's overlay to `VirtualLog`, crash at random write points across 1,000 seeds; verify branch state recovers intact or cleanly rolled back with zero corruption to `main`.

---

### Item 10.2 — Zero-Copy Streaming `DBSP` Continuous Reactive Views (Upgrading `crates/engine/incremental/dbsp.rs`)
**Description:** Autonomous agents currently burn massive read CPU polling tables for state changes ("any ready goals?", "any failing deploys?", "top 20 pending tasks?"). Amphora already contains an initial DBSP engine ([crates/engine/incremental/dbsp.rs](../crates/engine/incremental/dbsp.rs)), **but inspecting lines 41–60 reveals massive hot-path overhead**: `Hash128::hash_values` allocates a `String` + per-integer `to_string()` on every row and hashes via **SHA-1 (`UUID v5`)**, storing Z-sets in heap-heavy `BTreeMap`/`HashMap`s!
- **Rewrite the DBSP hot core for zero-alloc streaming:**
  - Replace `String` formatting + SHA-1 with **streaming hardware-accelerated XXH3-128** directly over borrowed `CommitEnvelope` / record slices (**0 heap allocations, ~100× faster hashing!**).
  - Replace `BTreeMap`/`HashMap` per-operator Z-sets with **flat arena-backed sorted delta runs (`ZSetSlab`: `(key_slice, weight: i64)`)** reused across steps!
  - Wire DBSP circuits directly as **zero-copy downstream subscribers to `VirtualLog`'s committed `CommitEnvelope` stream** (alongside columnar copies and `Records` feeds).
  - Supports incremental joins, filters, projections, grouped aggregations, top-K, and recursive CTEs (`DBSP`, Budiu et al., PVLDB 2023 Best Paper) across **both `SqliteDialect` and `PostgresDialect`**, pushing exact `O(Δ)` delta notifications to subscribed agents/drivers over event bells (`AC-T1.5.4`: goal-edit to driver reaction `p99 ≤ 50 ms`, crushed to **`< 1 ms`**!).

**Implementation Example:**

```mermaid
flowchart LR
    VL["VirtualLog\n(Zero-Copy CommitEnvelope)"] -->|"Borrowed slices (0 allocs)"| Hash["Streaming XXH3-128\n(Replaces String + SHA-1 UUIDv5!)"]
    Hash --> ZSlab["Reusable ZSetDeltaSlab\n(sorted by hash128, weight +/-1)"]
    ZSlab --> Op1["Incremental Filter / Project\nO(|delta|)"]
    Op1 --> Op2["Incremental Join / GroupBy / Top-K\n(DBSP algebraic differentiation)"]
    Op2 --> Bell["EventBell Push Notification\n(<= 1 ms p99 to subscribed Agents!\n0 polling queries!)"]
```

```rust
/// Zero-alloc streaming XXH3-128 hash directly over borrowed record bytes
/// (replaces String-building + SHA-1 UUID v5 in `crates/engine/incremental/dbsp.rs:41-60`).
#[inline]
pub fn hash_borrowed_record(cols: &[BorrowedVal<'_>]) -> u128 {
    let mut h = twox_hash::XxHash3_128::with_seed(0);
    for col in cols {
        h.write(&[col.type_tag()]);
        h.write(col.raw_bytes());
    }
    h.finish_128()
}

/// Flat contiguous Z-set delta batch reused across DBSP circuit steps (0 allocs steady state).
pub struct ZSetDeltaSlab {
    bytes: Vec<u8>,
    entries: Vec<ZEntry>, // sorted by (hash128, key_bytes) for O(Δ) merge-join!
}

#[derive(Clone, Copy)]
pub struct ZEntry {
    pub hash128: u128,
    pub key_off: u32,
    pub key_len: u32,
    pub weight: i64, // +1 insert, -1 delete; cancellation -> 0 drops entry!
}
```

**Exacting Acceptance Criteria:**
- Eliminates `String` allocation and SHA-1 hashing completely from `crates/engine/incremental/dbsp.rs`; `hash_borrowed_record` runs **`≥ 50×`** faster with **`0` heap allocations/row**.
- Maintaining 100 live multi-table incremental SQL views (joins + `GROUP BY` + `ORDER BY ... LIMIT`) under 50,000 OLTP row updates/sec consumes **`O(|Δ|)`** CPU (flat latency regardless of base table size from 10k to 100M rows!) and delivers agent delta wakeups in **`≤ 1 ms` p99** (`AC-T1.5.4` asks `≤ 50 ms`).
- Exact mathematical equivalence: at every committed `commit_ts`, every DBSP view's materialized state equals re-executing the full SQL query from scratch on `snap_ts = commit_ts` (`0` drift across 100,000 random inserts/updates/deletes).

**Exhaustive Behavioral Test Scenarios:**
- **S10.2.1 (DBSP vs. full-recompute differential oracle):** Define 20 complex views (multi-way inner/left joins, `SUM`/`COUNT`/`MIN`/`MAX`, `HAVING`, `DISTINCT`, `UNION`, recursive reachability) over tables receiving 100,000 random concurrent inserts, updates, deletes, and rolled-back transactions; after every 100 commits, assert byte-for-byte equality against fresh full-SQL execution.
- **S10.2.2 (Aborted transaction non-leakage):** Run 1,000 aborted transactions and rolled-back savepoints modifying base tables; verify DBSP views emit **0** delta events for uncommitted/aborted mutations.
- **S10.2.3 (Bounded view-state refusal):** Define a Cartesian-product / runaway-join view exceeding the memory budget; verify typed `MemoryBudget` refusal on the offending view with zero impact on OLTP commits or other views (`CLAUDE.md §2–§3`).

---

## Phase 11: First-Class Standalone Single Binary & Embeddable Library Dual-Mode Delivery

> **Goal:** Ship Amphora as **both** a zero-dependency standalone single binary (`amphora` / `amphora.exe`) anyone can run immediately (from a laptop dev server to a 100k-group production fleet) **and** a lean embeddable Rust library (`amphora` + `amphora-api`) — sharing **100% of the same concurrency, write, resolver, and `VirtualLog` core** with zero duplicated logic and zero thread-per-connection bottlenecks.

### Item 11.1 — Unified Thread-per-Core `hyper-rt` Multi-Protocol Daemon & Zero-Config Single-Binary CLI
**Description:** Today, [`crates/amphora/src/main.rs`](../crates/amphora/src/main.rs) splits networking across two disconnected shells: [`serve.rs`](../crates/amphora/src/serve.rs) (thread-per-connection `std::net::TcpListener` with a picked `const OUTGOING_MESSAGES: usize = 4096;` on line 85) and [`postgres/listener.rs`](../crates/amphora/src/postgres/listener.rs) (event-driven `hyper-rt` loop serving PG wire alone). Unify them into **one core-pinned, event-driven `amphora` daemon** backed by the exact same embedded `amphora::Engine` crate:
- **Dual-mode crate split (zero bloat for embedded callers):**
  - `amphora` library (`lib`): pure embedded engine (`Database`, `Records`, `SqliteDialect`, `PostgresDialect`, `VirtualLog`, `Branch`, `DBSP`, local owner transport) — zero CLI arg parsing, zero daemon signal loops, zero TCP listeners compiled unless opted in.
  - `amphora` binary (`bin`, zero external runtime deps, single executable across Linux `amd64`/`arm64`, macOS `arm64`, Windows `amd64`/`arm64`): a thin event-driven shell over `amphora::Engine` offering a complete, zero-config operator & developer surface:
    - **`amphora start [--data DIR] [--pg ADDR] [--listen ADDR] [--peers ...]`** (alias `serve`): Starts **one** thread-per-core `hyper-rt` daemon hosting **all enabled listeners simultaneously** over the shared memory budget (`MachineProfile`) and shared `VirtualLog`:
      1. **PostgreSQL 19.0 wire protocol** (default `127.0.0.1:5432` when `--pg` enabled; SCRAM-SHA-256 / OAUTHBEARER / direct TLS),
      2. **Native Amphora protocol (`Q` SQLite/PG typed batches, `C` Records/control, local Unix socket / Windows named pipe owner link)**,
      3. **Peer cluster transport (`R` log records, `H` heartbeats/votes, mTLS 1.3 / `hyper-quic`)** — defaulting to a **1-voter local node with zero config** on a laptop, and scaling seamlessly to 3-node / multi-region clusters by passing `--peers` / `--join`!
    - **`amphora sql [TARGET] [--dialect sqlite|postgres]`**: Interactive REPL & one-shot query CLI speaking either SQLite or PostgreSQL dialect directly against an **embedded local data directory** (no daemon required!) OR a remote `amphora` server.
    - **`amphora branch create|list|diff|merge|drop`**: First-class CLI for Phase 10's `<10 µs` O(1) CoW speculative branches.
    - **`amphora status | health | backup | restore | drill | bench`**: Self-contained fleet diagnostics, point-in-time backup/restore, fire drills, and Phase 0's built-in fixed-work verification bench.
- **Retire thread-per-connection & picked queue bounds in `serve.rs`:** Every client socket (`PG`, `Q`, `C`) and peer link (`R`, `H`) runs as a lightweight, byte-budgeted state machine on `hyper-rt` (`MachineProfile::cores` worker loops), using learned drain-rate queue bounds instead of `OUTGOING_MESSAGES = 4096`.

**Implementation Example:**

```mermaid
flowchart TD
    subgraph Bin["Single Executable: amphora / amphora.exe (Zero External Runtime Deps)"]
        CLI["Subcommands: start/serve | sql (SQLite/PG REPL) | branch | health | backup/restore | drill | bench"]
        Daemon["Thread-per-Core hyper-rt Event Loop (MachineProfile::cores workers, 0 thread-per-conn)"]
        PGW["PG 19.0 Wire\n(5432 / TLS)"]
        NatW["Native Q/C + Local Owner\n(Unix Socket / Win Named Pipe)"]
        PeerW["Cluster Peer Link R/H\n(mTLS 1.3 / hyper-quic)"]
        CLI --> Daemon
        Daemon --> PGW
        Daemon --> NatW
        Daemon --> PeerW
    end

    subgraph Lib["Embeddable Rust Crate: amphora + amphora-api"]
        App["Embedded Callers (kiln, Rust apps, C-ABI bindings)\nDirect in-process calls (0 network, 0 daemon threads)"]
    end

    Core["Unified Engine Core (Phases 1-10)\nSqliteDialect | PostgresDialect | Records -> HDCC -> Sharded Resolvers -> VirtualLog -> Storage/DBSP/Branches"]

    PGW --> Core
    NatW --> Core
    PeerW --> Core
    App --> Core
```

```rust
/// Unified single-binary runtime topology: zero-config laptop defaults, scales to fleet
/// by adding peers/regions — exact same Engine core embedded callers invoke directly.
pub struct ServerSpec {
    pub data_dir: std::path::PathBuf,
    pub pg_listen: Option<std::net::SocketAddr>,
    pub native_listen: Option<std::net::SocketAddr>,
    pub local_owner: Option<LocalEndpoint>, // Unix socket (Linux/macOS arm64) or Named Pipe (Windows)
    pub cluster: ClusterMode,               // SingleVoterLocal | Replicated { node_id, peers, region }
    pub tls: Option<TlsPaths>,
}

/// Core-pinned listener admission: 10,000+ concurrent clients without spawning 10,000 OS threads.
/// Every session state machine is charged strictly to the shared process memory budget.
pub struct CoreIngress {
    pub core_id: usize,
    pub active_sessions: u32,
    /// Learned descriptor + memory bound (zero picked connection constants).
    pub max_sessions: u32,
}
```

**Exacting Acceptance Criteria:**
- A fresh user runs **`amphora start --data ./demo`** (zero config file!) on Linux (`amd64`/`arm64`), macOS (`arm64`), or Windows (`amd64`/`arm64`) and can immediately connect simultaneously with **`psql` (PostgreSQL 19.0)**, **`amphora sql --dialect sqlite`**, and a **`Records` client** against the exact same durable database.
- Running **`amphora sql ./demo.db "SELECT 1"`** operates directly in **embedded library mode** with zero background daemon and `< 5 ms` cold CLI startup.
- Handling **10,000 concurrent idle + active clients** (`PG` + native `Q`/`C` combined) uses **≤ `MachineProfile::cores` + I/O-worker OS threads** (zero thread-per-connection growth), **≤ 4 KiB** steady-state session overhead per idle connection, and meets the **10× PostgreSQL 19.0** throughput & `p99.9` bar.
- Embedded callers linking `amphora` crate without the `server`/`cli` feature pay **0** daemon startup threads and **0** listener binary/memory bloat.
- Binary links cleanly with zero external runtime shared libraries required beyond standard OS system libraries (`libc`/kernel32/libSystem) on Linux `amd64`/`arm64`, macOS `arm64`, and Windows `amd64`/`arm64`.

**Exhaustive Behavioral Test Scenarios:**
- **S11.1.1 (Simultaneous multi-protocol convergence):** Start one `amphora start` process; write rows via `psql` (`PostgresDialect`), update overlapping rows via `amphora sql --dialect sqlite`, and read the change feed via `Records` simultaneously; verify strict serializability (`0` anomalies) and immediate RYW visibility across all three protocols.
- **S11.1.2 (10,000-connection storm without thread explosion):** Open 10,000 concurrent PG + native connections against one `amphora start` binary; verify OS thread count remains constant (`O(cores)`), RSS stays within process memory budget, and the 10,001st connection past budget receives a clean typed `53300` (`too_many_connections`) / `Refused::Full` without degrading existing sessions.
- **S11.1.3 (Embedded ↔ Binary interoperability):** Create and populate a database embedded via the Rust `amphora::Database` API; close cleanly; start `amphora start --data ...` over the exact same directory; query via `psql` and `amphora sql`; verify 100% identical rows, schemas, OIDs, and branches.
- **S11.1.4 (Local owner handoff):** Open a database embedded in Process A, then connect from Process B using `amphora sql` against the same path; verify Process B attaches over the authenticated local owner endpoint (Unix socket / Windows named pipe) without opening a second conflicting storage engine.

---

### Item 11.2 — Graceful Lifecycle, Signal Handling, Live Cert Reload, Rolling Upgrades & Observability
**Description:** Make the standalone `amphora` binary battle-ready for production service managers (`systemd`, `launchd`, Windows SCM, Kubernetes, `kiln`) with zero dropped commits and zero polling:
- **Event-driven OS shutdown & leadership handoff:** Catch `SIGTERM`/`SIGINT` (Linux/macOS `arm64`) and `CTRL_C_EVENT`/`CTRL_SHUTDOWN_EVENT`/SCM stop (Windows `amd64`/`arm64`) directly in the event reactor: stop admitting new requests (`Refused::ShuttingDown` / PG `57P01`), drain in-flight `CommitEnvelope`s to durability, **hand off Raft leadership cleanly** to a healthy voter (`AC-T1.8.M2`), flush final checkpoint metadata, and exit `0` — bounded strictly by shutdown budget.
- **Zero-downtime TLS & config reload:** `SIGHUP` or `amphora reload` atomically swaps the mTLS/PG TLS acceptor config (epoch-reclaimed, zero lock contention on active connections!) so expiring certificates rotate with zero dropped sessions.
- **Zero-downtime rolling upgrades:** Wire formats (`PG`, native `Q`/`C`, peer `R`/`H`, `CommitEnvelope`, `VirtualLog`) change strictly **append-only with version negotiation**; mixed-version clusters roll forward one member at a time using `VirtualLog` loglet handoff with zero cluster pause.
- **Built-in observability (`CLAUDE.md §10`):** Optional lightweight HTTP/socket `/metrics` (Prometheus/OpenMetrics text exposing `amphora_*` counters/histograms in base units `_total`, `_seconds`, `_bytes` with zero high-cardinality labels) and `/healthz` / `/readyz` readiness probes driven directly from live atomic counters (0 locks, 0 impact on commit path).

**Implementation Example:**

```mermaid
sequenceDiagram
    participant SM as OS / Service Manager (systemd / launchd / Win SCM)
    participant D as amphora Daemon (Leader)
    participant P as Peer Voters
    participant C as Active Clients

    SM->>D: SIGTERM / SCM Stop Event (wakes reactor bell)
    D->>C: Stop new admission (typed 57P01 / ShuttingDown)
    D->>D: Drain in-flight CommitEnvelopes to VirtualLog durability
    D->>P: Transfer Leadership (AC-T1.8.M2) before closing links
    P-->>D: New Leader Elected (0 election timeout stall!)
    D->>D: Flush clean checkpoint tail + close I/O rings
    D-->>SM: Exit(0) — 0 acknowledged writes lost, 0 client hangovers!
```

**Exacting Acceptance Criteria:**
- Graceful `SIGTERM` / Windows SCM stop of a replicated leader under 1,000 TPS write load completes with **0 lost acknowledged commits**, **0** Raft election timeout stalls (immediate leadership transfer `< 100 ms`), and clean exit code `0`.
- `kill -9` / hard power-off during active traffic recovers to an exact committed prefix with **0** acknowledged writes lost and rejoins cluster automatically on restart (`AC-T1.8.4`, `AC-T1.8.5`).
- `SIGHUP` / `amphora reload` rotates TLS certificates cleanly with **0** dropped active connections and immediate adoption on the next TLS handshake.
- Scraping `/metrics` at 10 Hz under 100k TPS load adds **`< 0.1%`** CPU overhead and allocates zero per-request high-cardinality label strings.

**Exhaustive Behavioral Test Scenarios:**
- **S11.2.1 (Rolling restart under continuous load):** On a 3-node cluster serving continuous SQLite + PG + `Records` writes, gracefully stop and restart Node 1 → Node 2 → Node 3 in sequence; verify 0 acknowledged writes lost, leader transfers cleanly ahead of each shutdown, and `p99` write latency never spikes to an election timeout.
- **S11.2.2 (Live TLS certificate rotation):** Rotate server & peer leaf certs under a shared CA while 500 clients stay connected; trigger `SIGHUP` / `amphora reload`; verify existing 500 connections stay alive uninterrupted while new connections immediately present the rotated cert.
- **S11.2.3 (Cross-OS graceful shutdown):** Execute graceful stop & abrupt `kill -9` / `TerminateProcess` drills on Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`); verify identical exit semantics and zero corruption on reopen.

---

## Phase 12: Native Python & Node.js / TypeScript Bindings (Zero-Copy Embedded & Client)

> **Goal:** Bring Amphora's full engine (embedded in-process *and* remote cluster client, `SqliteDialect` + `PostgresDialect` 19.0 + `Records` + `<10 µs` CoW Branches + Streaming DBSP) directly to **Python** and **Node.js / TypeScript (Node, Bun, Deno)** with **zero-copy bulk/columnar transfer**, **zero GIL / V8 main-thread blocking**, **zero FFI panics**, and **prebuilt wheels/addons** across **Linux (`amd64`/`arm64`)**, **macOS (`arm64` Apple Silicon only)**, and **Windows (`amd64`/`arm64`)**.

### Item 12.1 — Shared Zero-Copy FFI & Arrow C Data Exchange Core (`crates/amphora-ffi`)
**Description:** Factor every language-independent FFI concern into one lean, zero-panic Rust bridge crate (`crates/amphora-ffi`) consumed identically by both Python (`crates/amphora-py`) and Node.js/TypeScript (`crates/amphora-node`):
- **Eliminate per-cell FFI chatter:** Never cross the FFI boundary once per cell. OLTP results serialize into a **reusable flat `FfiRowBatch` slab** (compact type-tag header + contiguous column/value buffer, reset with `len = 0` between calls); analytical/bulk/agentic vector scans export **zero-copy via the Apache Arrow C Data Interface** (`ArrowArray` + `ArrowSchema` referencing immutable `FastLanes` / columnar buffers with epoch-tracked release callbacks — `0` bytes copied!).
- **Handle tables without runtime `Arc` churn:** Language wrappers hold compact generational handles (`DbHandle(u32)`, `TxnHandle(u32)`, `StmtHandle(u32)`, `BranchHandle(u32)`) into bounded per-process handle tables—making deterministic `close()` / `dispose()` O(1) and preventing forgotten GC objects from pinning MVCC snapshots indefinitely (explicit close + safety-net finalizer + typed budget/lease warnings).
- **Zero-panic typed error marshaling:** Every Rust `Refusal` / `LimboError` maps deterministically to a compact `FfiError { code, sqlstate: [u8; 5], message, conflict_key_slice }` — **never unwinding across `extern "C"` / PyO3 / N-API**.
- **Event-driven async completion bridge (zero polling):** One shared completion-ring wake adapter turns Amphora's `EventBell` wakeups (commit durability, lock wait, DBSP delta arrival, `Records` watch) directly into Python `asyncio` `loop.call_soon_threadsafe` or libuv `uv_async_t` batched wakeups — **0 background polling timers, 0 OS threads spawned per awaited query**.

**Implementation Example:**

```mermaid
flowchart LR
    subgraph Py["Python (PyO3 abi3 + PEP 703 No-GIL)"]
        PyAPI["PEP 249 Sync + asyncio Native\nasync with db.branch() | async for d in view"]
        PyArrow["Zero-Copy __arrow_c_stream__ / memoryview\n(Polars, DuckDB, PyArrow, NumPy, PyTorch)"]
    end

    subgraph JS["Node.js / TypeScript (Node-API v9 / napi-rs — Node, Bun, Deno)"]
        JSAPI["Sync Embedded (<2 us) + Promise/AsyncIterable\nawait using b = await db.branch()"]
        JSBuf["Zero-Copy Uint8Array / BigInt64Array / Arrow IPC"]
    end

    subgraph FFI["Shared crates/amphora-ffi (0 Panics Across FFI)"]
        Slab["Reusable FfiRowBatch Slab\n(0 per-cell FFI crossings)"]
        ArrowC["Arrow C Data Interface Export\n(0 bytes copied from columnar slabs!)"]
        Wake["Batched EventBell -> asyncio / uv_async_t Bridge\n(0 polling, 0 threads-per-query)"]
        Handles["Bounded Generational Handle Table\n(Deterministic dispose + O(1) close)"]
    end

    Core["amphora::Engine (Embedded In-Process OR Native Remote Client)\nSqliteDialect | PostgresDialect 19.0 | Records | CoW Branches | DBSP"]

    PyAPI --> Slab
    PyAPI --> Wake
    PyArrow --> ArrowC
    JSAPI --> Slab
    JSAPI --> Wake
    JSBuf --> ArrowC
    Slab --> Handles --> Core
    ArrowC --> Core
    Wake --> Core
```

```rust
/// Compact, zero-unwind FFI error envelope shared by Python and Node.js bindings.
#[derive(Debug)]
pub struct FfiError {
    pub kind: ErrorKind,          // Conflict, Serialization, Timeout, MemoryBudget, UnknownOutcome...
    pub sqlstate: [u8; 5],        // Exact PG 19 SQLSTATE (e.g. *b"40001", *b"55P03", *b"53200")
    pub message: String,          // Allocated only on cold error path
    pub conflict_key: Option<Vec<u8>>, // Optional witness for application / agentic merge
}

/// Generational handle preventing use-after-close and Arc refcount churn across FFI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct HandleId(u64); // (generation: 32b | slot_idx: 32b)
```

**Exacting Acceptance Criteria:**
- Zero `unsafe` panics or unwinds across FFI under fuzzing and hostile inputs (`abort` count = 0).
- Exporting a 1,000,000-row columnar result via Arrow C Data Interface copies **0 bytes** of payload data and completes FFI handoff in **`≤ 50 µs`**.
- Steady-state prepared point lookup across FFI performs **0** Rust-side heap allocations (`FfiRowBatch` reused in place).
- Batched `EventBell` → async runtime bridge wakes 10,000 concurrent pending promises/coroutines using **1 single reactor wakeup**, with **`≤ 15 µs` p99** wakeup overhead and **0** polling threads.

**Exhaustive Behavioral Test Scenarios:**
- **S12.1.1 (Use-after-close & double-close safety):** Close a `DbHandle`, `TxnHandle`, `StmtHandle`, or `BranchHandle` explicitly, then invoke every method on the stale handle from multiple concurrent threads; expect typed `Closed` exception/error every time with 0 UB, 0 leaks, and 0 panics.
- **S12.1.2 (Zero-copy Arrow lifetime safety):** Export an Arrow C Data stream to Python/JS, close the originating `Statement` while the consumer still holds the Arrow array; verify the underlying columnar slab remains valid via epoch/release-callback until the consumer releases the Arrow array, then reclaims 100% of bytes immediately.
- **S12.1.3 (All Refusal variants mapped cleanly):** Trigger `SerializationFailure`, `WriteWriteConflict`, `Timeout`, `MemoryBudget`, `UnknownOutcome`, `TooLarge`, and `NotLeader`; verify both Python and TypeScript receive the exact typed subclass and SQLSTATE.

---

### Item 12.2 — Native Python Bindings (`amphora` via PyO3 `abi3` + PEP 703 Free-Threaded No-GIL)
**Description:** Ship a first-class, self-contained Python package (`amphora` on PyPI, `crates/amphora-py`) built with **PyO3** supporting **both** standard CPython (`abi3` stable ABI for Python 3.10+) **and** **Free-Threaded Python 3.13+/3.14+ (`Py_GIL_DISABLED`, `gil_used = false`)**:
- **Zero GIL stalls:** Every embedded storage operation, Resolver validation, `VirtualLog` flush, DBSP step, and network RPC releases the GIL (`py.allow_threads(...)`), allowing 32 Python threads on Free-Threaded Python (or `asyncio` tasks on standard CPython) to drive all CPU cores at native Rust throughput!
- **Ergonomic sync + native `asyncio` APIs:**
  - **PEP 249 (DB-API 2.0)** compliance for drop-in compatibility with SQLAlchemy, dbt, and existing Python tooling (selecting `dialect="sqlite"` or `dialect="postgres"`).
  - **Native `asyncio` API** backed directly by `Item 12.1`'s `EventBell` bridge (zero thread-pool emulation, zero polling!).
  - **Agentic-native context managers:** `with db.branch("plan-a") as b:` / `async with db.branch("plan-a") as b:` guarantees O(1) `< 50 µs` branch cleanup on exception unless `b.merge()` succeeds; `async for delta in db.watch_view("ready_goals"):` streams zero-copy DBSP deltas directly into agent event loops!
  - **Zero-copy scientific/AI stack interop:** Implements Python's **`__arrow_c_stream__` PyCapsule protocol** (native zero-copy into **Polars, DuckDB, PyArrow, Pandas 2+, PyTorch**) and `memoryview` buffer protocol for `Records` BLOBs.
- **Prebuilt wheels across all supported targets:** `manylinux`/`musllinux` (`x86_64`, `aarch64`), `macosx_arm64` (**Apple Silicon only; no `x86_64` Intel macOS wheel**), and `win_amd64` / `win_arm64`.

**Implementation Example:**
```python
import amphora
import polars as pl

# 1. Embedded mode (in-process, 0 server, full multi-core lock-free engine)
#    OR remote cluster mode: await amphora.connect("amphora://127.0.0.1:7401")
async with await amphora.open("./agent.db", dialect="postgres") as db:
    # Prepared batch + RYW session token (GIL released; 0 polling)
    stmt = db.prepare("INSERT INTO tasks(id, status) VALUES ($1, $2)")
    token = await stmt.execute_many([(1, "ready"), (2, "ready")])

    # Zero-copy Arrow C Data Interface straight into Polars / PyArrow / NumPy (0 bytes copied!)
    df = pl.from_arrow(db.query_arrow("SELECT id, status FROM tasks", token=token))

    # <10 us O(1) speculative agent branch — auto-dropped on exception if merge() isn't called!
    async with await db.branch("try-plan-a") as b:
        await b.execute("UPDATE tasks SET status = 'claimed' WHERE id = $1", (1,))
        if await verify_agent_plan(b):
            await b.merge()  # Atomic Sharded-Resolver conflict check into main!

    # Zero-copy streaming DBSP continuous view (push-driven via EventBell, <=1 ms p99!)
    async for delta in db.watch_view("ready_tasks"):
        handle_ready_delta(delta)
```

**Exacting Acceptance Criteria:**
- Embedded Python point lookups & prepared updates outperform Python `sqlite3` by **`≥ 3×–10×`** under multi-threaded / `asyncio` concurrency (and beat `psycopg`/`asyncpg` against PostgreSQL 19.0 by **`≥ 10×`** on both embedded and remote paths).
- On Free-Threaded Python (`3.13t`/`3.14t`, `Py_GIL_DISABLED`), 16 Python worker threads executing disjoint writes scale **`≥ 10×`** over 1 thread with 0 GIL contention.
- Exporting 1M rows to Polars / PyArrow via `query_arrow()` copies **0 bytes** of column payloads and takes **`< 1 ms`** total wall time.
- Wheels install and pass the full behavioral suite with zero compiler required on Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`).

**Exhaustive Behavioral Test Scenarios:**
- **S12.2.1 (GIL non-blocking proof):** Run a blocking long query/flush in Thread A while Thread B runs a tight pure-Python CPU loop; verify Thread B suffers `≤ 2%` slowdown (proving GIL is released throughout engine execution).
- **S12.2.2 (Exception-safe speculative branch disposal):** Raise a Python exception inside `async with await db.branch("tmp") as b:` after writing 10,000 rows; verify branch overlay memory returns to 0 immediately (`< 1 ms`) and `main` is untouched.
- **S12.2.3 (PEP 249 & dialect parity):** Run standard DB-API 2.0 conformance suite under both `dialect="sqlite"` and `dialect="postgres"` plus concurrent `Records` CAS and DBSP `watch_view` subscriptions; verify 0 anomalies across 1,000 concurrent `asyncio` tasks.
- **S12.2.4 (Free-threaded stress & GC race):** Under `Py_GIL_DISABLED`, spawn 32 threads creating/dropping statements, snapshots, branches, and Arrow views while forcing `gc.collect()` continuously; verify 0 segfaults, 0 leaked handles, and 0 data corruption.

---

### Item 12.3 — Native Node.js / TypeScript Bindings (`@amphora/db` via Node-API v9 / `napi-rs`)
**Description:** Ship a first-class, strictly typed native TypeScript/Node.js package (`@amphora/db`, `crates/amphora-node`) built on **Node-API v9 (`napi-rs`)** — ABI-stable across **Node.js 20/22/24+**, **Bun**, and **Deno** with zero C++ `node-gyp` build steps:
- **Dual sync + async execution tailored to JS physics:**
  - **Embedded ultra-fast sync API (`getSync`, `allSync`, `runSync`):** Executes directly inline on the caller thread (`< 2 µs` p50, matching `better-sqlite3` ergonomics while unlocking full multi-core MVCC, PostgreSQL 19.0 dialect, and `Records`!).
  - **Non-blocking `Promise` & `AsyncIterable` API (`execute`, `query`, `transaction`, `branch`, `watchView`):** Never blocks the V8/libuv event loop; offloads to Amphora's core-pinned workers and resolves Promises via `Item 12.1`'s batched `uv_async_t` wake bridge (0 per-query OS threads, 0 polling!).
- **TC39 Explicit Resource Management (`using` / `await using`):** Transactions, snapshots, prepared statements, and speculative branches implement `Symbol.dispose` and `Symbol.asyncDispose` so lexical scope exit deterministically rolls back uncommitted transactions and drops speculative agent branches in O(1)—eliminating JS GC-finalizer snapshot pinning!
- **Zero-copy binary & columnar views:** `Records` values and `FastLanes` columnar vectors expose **zero-copy external `Uint8Array` / `BigInt64Array` / `Float64Array` / Arrow IPC** buffers backed by epoch-tracked Rust slabs (zero UTF-8/JSON re-encoding!).
- **Strict TypeScript types & prebuilt platform packages:** Auto-generated `.d.ts` covering typed rows, `TxnPolicy`, `Refusal`/SQLSTATE error classes, `SessionToken`, `Branch`, and `Records`; prebuilt optional platform packages for `linux-x64-gnu`, `linux-arm64-gnu`, `linux-x64-musl`, `linux-arm64-musl`, `darwin-arm64` (**Apple Silicon only — no `darwin-x64`**), `win32-x64-msvc`, and `win32-arm64-msvc`.

**Implementation Example:**
```typescript
import { open, AmphoraConflictError } from "@amphora/db";

// Embedded in-process OR remote: await connect("amphora://127.0.0.1:7401")
await using db = await open("./agent.db", { dialect: "sqlite" });

// Ultra-fast embedded sync prepared lookup (<2 us p50)
const findTask = db.prepare<{ id: number }, { status: string }>(
  "SELECT status FROM tasks WHERE id = ?1"
);
const row = findTask.getSync({ id: 1 });

// Speculative O(1) agent branch — `await using` guarantees O(1) drop on throw!
{
  await using branch = await db.branch("plan-b");
  await branch.execute("UPDATE tasks SET status = ?1 WHERE id = ?2", ["running", 1]);
  try {
    await branch.merge(); // Atomic conflict-checked merge via Sharded Resolver
  } catch (err) {
    if (err instanceof AmphoraConflictError) {
      console.error("Conflicting keys:", err.conflictKeys, err.sqlstate);
    }
  }
} // branch automatically disposed here in <50 us if not merged!

// Zero-copy push-driven DBSP reactive view (0 polling; wakes via batched uv_async_t)
for await (const delta of db.watchView("ready_tasks")) {
  // delta.payload is a zero-copy Uint8Array / typed column batch
  processAgentDelta(delta);
}
```

**Exacting Acceptance Criteria:**
- Sync embedded point lookups achieve **`≤ 2 µs` p50** and beat `better-sqlite3` on single-thread reads while beating it **`≥ 10×`** under concurrent multi-worker / worker-thread writes (where SQLite serializes to 1 writer).
- Async remote & embedded workloads sustain **10,000 concurrent in-flight Promises** with **`≤ 1 ms` event-loop lag** on the V8 main thread (measured via `monitorEventLoopDelay`).
- Zero-copy `Uint8Array` / `TypedArray` columnar transfers copy **0 bytes** across N-API for payloads ≥ 4 KiB.
- Prebuilt packages load and pass the full TypeScript test suite on **Node.js**, **Bun**, and **Deno** across Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`) with zero native compiler installed.

**Exhaustive Behavioral Test Scenarios:**
- **S12.3.1 (V8 event-loop responsiveness under heavy DB load):** Drive 5,000 concurrent async DB writes + DBSP view streams while measuring `monitorEventLoopDelay` on the main JS thread; verify `p99` event-loop lag stays `≤ 2 ms`.
- **S12.3.2 (`await using` deterministic cleanup):** Throw inside 1,000 nested `await using branch = await db.branch(...)` blocks; verify 0 leaked `BranchHandle`s and 0 pinned snapshots immediately upon unwinding without invoking V8 GC.
- **S12.3.3 (Node `worker_threads` concurrent multi-writer):** Spawn 16 Node `worker_threads` sharing one embedded Amphora database (both `sqlite` and `postgres` dialects); run Elle-style concurrent transfer workload; verify 0 anomalies, exact balance conservation, and linear scaling.
- **S12.3.4 (Multi-runtime portability):** Run the identical TypeScript conformance suite under Node.js, Bun, and Deno on Linux `amd64`/`arm64`, macOS `arm64`, and Windows `amd64`/`arm64`; verify 100% pass rate and 0 ABI crashes.

---

## Phase 13: Part 2 Adversarial Red-Team Audit, Rejected Tech & Falsification Ledger

### 13.1 Harsh Critique: Where Part 2 Could Still Shoot Us in the Foot (and Hard Defenses)

1. **Risk: Cooperative coroutine interleaving (`Item 6.1`) adding latency jitter to 1-client / low-load workloads.**
   - *Failure mode:* Scheduling overhead hurts single-client `p50` if a task always enters the multiplexer queue even when no other task is waiting.
   - *Hard defense:* Fast-path bypass when `active_k == 1` (`0 ns` scheduler tax); coroutine batching activates strictly when concurrent runnable tasks ≥ 2 on a core, gated by `Item 0.1` single-client `p50`/`p99.9` regression guard (`≤ 1%`).

2. **Risk: `LazyLog` (`Item 8.1`) creating a tail-latency cliff when a reader hits a huge unordered write backlog.**
   - *Failure mode:* 500,000 unordered writes accumulate across 16 shards; the first reader triggers a massive lazy-seal barrier and suffers a 200 ms `p99.9` spike!
   - *Hard defense:* Bound the unordered window strictly by **drain rate & target seal latency** (not a picked constant—derived from live seal-bandwidth measurement, identical to Amphora's learned queue drain bound in `replication.md`!), triggering asynchronous background sealing *before* a single read can hit a large backlog.

3. **Risk: Copy-and-Patch JIT (`Item 9.1`) breaking OS security policies (macOS `arm64` W^X / `MAP_JIT`, Windows CFG/ACG, Linux SELinux `execmem`) or leaking code pages.**
   - *Failure mode:* Hardened runtime kills the process with `SIGBUS`/`STATUS_ACCESS_VIOLATION`, or repeated ad-hoc statements leak executable pages.
   - *Hard defense:* (a) Fixed-size, pre-allocated, epoch-reclaimed code arena (never unbounded `mmap`); (b) strict per-OS W^X write-xor-execute flipping (`pthread_jit_write_protect_np` on macOS `arm64`, `VirtualProtect` on Windows, `mprotect` on Linux); (c) automatic silent degradation to Tier 0 safe-Rust vectorized interpreter if executable allocation is refused by OS policy; (d) ski-rental promotion ensures one-off ad-hoc queries NEVER stitch a single stencil!

4. **Risk: Speculative Agent Branches (`Item 10.1`) starving `main` GC or exhausting RAM.**
   - *Failure mode:* 500 runaway agents fork branches and never close them, pinning `fork_ts` watermarks across the entire database forever!
   - *Hard defense:* (a) Every branch is charged to an explicit `BranchBudget` (both overlay bytes AND pinned-version bytes via Steam compaction); (b) branches carry explicit lease/TTL ownership (integrating with kiln's leased-work fencing `AC-T1.6.1`); (c) cold/long-lived branches spill their immutable `fork_ts` snapshot into the LeanStore disk graveyard so `main`'s hot RAM stays O(1)!

5. **Risk: `SIEVE` eviction (`Item 6.3`) deadlocking or spinning when dirty/pinned frames dominate a tiny toaster pool.**
   - *Failure mode:* On a 64 MiB toaster pool under heavy writes, `SIEVE`'s hand sweeps past pinned or dirty frames indefinitely.
   - *Hard defense:* Hard step budget (`≤ 2 × frame_count` per eviction scan per `CLAUDE.md §11`), kicking async dirty-spill flush on the first dirty victim encountered, and returning a typed `BufferPoolBusy` refusal if every frame is genuinely pinned (never spinning!).

6. **Risk: `FastLanes` auto-vectorization silently regressing to scalar code on a compiler upgrade or `arm64` target.**
   - *Failure mode:* A subtle bounds check inside the inner loop defeats LLVM's loop vectorizer, quietly dropping throughput 8× on `aarch64`!
   - *Hard defense:* Compile-time fixed-size array slicing (`&[u32; 1024]`, `&[u32; 32]`) eliminates inner-loop bounds checks cleanly in 100% safe Rust, AND `Item 0.1` gates `FastLanes` throughput (`≥ 40B ints/s/core` or host memory-bandwidth saturation) on BOTH `amd64` and `arm64` CI runners!

7. **Risk: Python / V8 garbage collectors delaying finalization of forgotten handles and pinning MVCC snapshots or branches.**
   - *Failure mode:* A Python or JS script opens a snapshot/branch without `with` / `using`; the runtime GC doesn't collect it for minutes, pinning `oldest_active_snap` and growing undo/overlay memory.
   - *Hard defense:* (a) First-class `with`/`async with` (Python) and `using`/`await using` (TS) idioms; (b) explicit bounded handle-table ceilings + lease/idle-timeout reclamation hooks on `BranchHandle`/`SnapshotHandle`; (c) Steam interval compaction + disk graveyard ensure even a pinned snapshot never causes O(updates) memory blowup.

---

### 13.2 Explicitly Rejected / Deferred Bleeding-Edge Ideas ("Bleed vs. Bloat")

| Frontier Concept | Why It's Exciting | Why Explicitly Rejected / Deferred Here |
|---|---|---|
| **`vmcache` + `exmap` (SIGMOD 2023)** | Hardware MMU PID→VA translation | Requires out-of-tree Linux kernel module (`exmap`), breaks Windows & macOS `arm64` portability. Amphora's safe-Rust direct slot array ([`pool.rs`](../crates/engine/storage/versioned/pool.rs#L93), [`reach/direct.rs`](../crates/engine/storage/reach/direct.rs)) already achieves O(1) translation portably across all OSes. |
| **Pure `SVCC` (Single-Version CC, 2025)** | Drops version chains | Incompatible with PG 19 MVCC (`REPEATABLE READ`), non-blocking HTAP scans, and O(1) CoW branching. Part 1's inline 8-byte `VersionHandle` already gives **0 overhead on unversioned rows**. |
| **Mandatory RDMA / DPDK / CXL** | Sub-µs hardware bypass | Violates toaster-to-cloud portability; only acceptable later as an optional pluggable transport under `VirtualLog`/`Nodes`, never assumed by the core. |
| **Offline RL CC (`Polyjuice` raw)** | Tuned static TPC-C gains | Offline training fails on non-stationary agentic workloads; we harvest its *policy action space* driven by our online zero-constant cost selector (`Item 7.3`). |
| **Intel macOS (`x86_64-apple-darwin`)** | Legacy Mac hardware | Explicitly out of scope; dropping it lets macOS target Apple Silicon `arm64` cleanly (16 KiB pages, 128 B cache lines, ARMv8 LSE atomics). |

---

### 13.3 Part 2 Phase-Gate Falsification Ledger

| Phase | Primary Competitive Bar | Hard Tail, Efficiency & Portability Gate | Behavioral Correctness Gate |
|---|---|---|---|
| **Phase 6** | `≥ 1.6×` CPU on pointer-heavy >L3 lookups; `≥ 4×` >RAM NVMe IOPS/core; `≥ 1.5×` prefix-compressed point reads | `≤ 1%` 1-client tax; `0` locks on `SIEVE` hit; `≥ 35%` lower kernel I/O CPU on Linux `io_uring` & Win `CreateIoRing`; FDP WAF `≤ 1.25×` | 0 torn reads under interleaved splits; 10k crash seeds = 0 lost on Linux/macOS `arm64`/Windows |
| **Phase 7** | `≥ 2×` throughput on partial-conflict batches; `≥ 95%` first-try commit for acyclic long updaters; `≥ 92%` of oracle on shifting workloads | `≥ 70%` less wasted CPU on conflict; `0.0` allocs on repair; `≤ 1%` short-OLTP overhead from `Oze`; `≤ 1` deferral bound in `DelayPart` | 10k Elle seeds = 0 across all modes & live regime transitions; exact PG 19 isolation parity |
| **Phase 8** | `≥ 2×` lower write `p99` on `LazyLog` streams; **`1 WAN RTT`** unconflicted multi-region commits via `FastPathLoglet` | `≤ 25 ns` / `0` syscall `BoundedClock`; `≤ 20 ms` blip recovery (0 Raft election hangovers); bounded lazy-seal read `p99` | 10k linearizability + clock-jump + live loglet hot-swap seeds = 0 violations |
| **Phase 9** | `≥ 2.5×–6×` over VDBE interpreter (`≥ 10×–50×` PG 19 on scan/filter/prepared); `≥ 40B ints/s/core` `FastLanes` | `≤ 50 µs` p99 Copy-and-Patch stitch; `≥ 3×` smaller columnar RAM via `BtrBlocks`; 100% safe-Rust `FastLanes` auto-SIMD on `amd64` + `arm64` | 0 row/type/error diffs across all 243 PG 19 files + SQLite corpus (Tier 0 vs. Tier 1 & row vs. columnar) |
| **Phase 10** | **`≤ 10 µs`** O(1) branch fork on 100 GB DB; **`≥ 50×`** faster DBSP hashing; **`≤ 1 ms`** p99 agent delta wakeup | `0` base bytes copied at fork; `≤ 2%` `main` overhead at 1,000 live branches; `0.0` allocs/row in DBSP; O(\|Δ\|) view upkeep to 100M rows | 100-way branch isolation + conflict-checked merge = 0 Elle anomalies; 100k-commit DBSP = 0 drift vs. full SQL |
| **Phase 11** | Single binary serves 10,000+ concurrent PG + SQLite + Records clients at `≥ 10×` PG 19; `< 5 ms` embedded CLI startup | `O(cores)` OS threads (0 thread-per-conn); `≤ 4 KiB`/idle session; `< 100 ms` graceful leadership handoff; `< 0.1%` metrics overhead | Simultaneous PG+SQLite+Records strict serializability; zero-loss rolling restart & live TLS reload across Linux/macOS `arm64`/Windows |
| **Phase 12** | Python `≥ 3×–10×` vs `sqlite3` / `≥ 10×` vs `psycopg`+PG19; No-GIL 16t `≥ 10×`; JS sync `≤ 2 µs` / `≥ 10×` concurrent vs `better-sqlite3` | `0` bytes copied on Arrow/TypedArray columnar handoff; `≤ 15 µs` async wake; `≤ 2 ms` V8 loop lag at 5k ops; `0` FFI panics | PEP 249 + Node/Bun/Deno parity; use-after-close safety; `with`/`await using` 0-leak branch disposal on Linux/macOS `arm64`/Windows |

---

## References (Primary Sources — Part 2)
1. **Afroozeh & Boncz**, *"The FastLanes Compression Layout: Decoding >100 Billion Integers per Second with Scalar Code"*, PVLDB 16(9), 2023.
2. **Alhomssi, Haubenschild & Leis**, *"The Evolution of LeanStore"*, BTW 2023; **Leis et al.**, *"LeanStore: A High-Performance Storage Engine for NVMe SSDs"* (retrospective & async I/O), PVLDB 2024.
3. **Budiu, Chajed, McSherry, Ryzhyk & Tannen**, *"DBSP: Automatic Incremental View Maintenance for Rich Query Languages"* (Best Paper), PVLDB 16(7), 2023.
4. **Dashti et al.**, *"Transaction Repair for Multi-Version Concurrency Control"* (MV3C), SIGMOD 2017.
5. **Geng, Sivaraman, Prabhakar & Rosenblum**, *"Nezha: Deployable and High-Performance Consensus Using Synchronized Clocks"*, PVLDB 16(4), 2023; **Geng et al.**, *"Huygens: Exploiting a Natural Network Effect for Scalable, Fine-grained Clock Synchronization"*, NSDI 2018; **Li et al.**, *"Sundial: Fault-tolerant Clock Synchronization for Datacenters"*, OSDI 2020; **AWS ClockBound** (`github.com/aws/clock-bound`).
6. **Giridharan, Suri-Payer, Abraham, Alvisi & Crooks**, *"Autobahn: Seamless High Speed BFT"*, SOSP 2024; **Apache Cassandra CEP-15 (Accord)**, leaderless 1-RTT multi-partition consensus.
7. **He, Lu, Wang et al.**, *"CoroBase: Coroutine-Oriented Main-Memory Database Engine"*, PVLDB 14(3), 2021.
8. **Kersten, Leis & Neumann**, *"Tidy Tuples and Flying Start: Fast Compilation and Fast Execution of Relational Queries in Umbra"*, VLDBJ 2021; **Xu & Kjolstad**, *"Copy-and-Patch Compilation: A Fast Compilation Algorithm for High-Level Languages and Bytecode"*, OOPSLA 2021.
9. **Kuschewski, Sauerwein, Alhomssi & Leis**, *"BtrBlocks: Efficient Columnar Compression for Data Lakes"*, SIGMOD 2023.
10. **Luo, Bhat, Hu, Alagappan & Ganesan**, *"LazyLog: A New Shared Log Abstraction for Low-Latency Applications"*, SOSP 2024.
11. **Nemoto, Kambayashi, Hoshino & Kawashima**, *"Oze: Decentralized Graph-based Concurrency Control for Long-running Update Transactions"*, PVLDB 18, 2025.
12. **Sui, Yang, Wang, Zhang & Zheng**, *"Wait and See: A Delayed Transactions Partitioning Approach in Deterministic Database Systems for Better Performance"* (DelayPart), SIGMOD 2025.
13. **Wang, Ding, Wang et al.**, *"Polyjuice: High-Performance Transactions via Learned Concurrency Control"*, OSDI 2021.
14. **Yang, Zhang, Qiu, Yue & Rashmi**, *"FIFO Queues are All You Need for Cache Eviction"* (S3-FIFO, Best Paper), SOSP 2023; **Zhang et al.**, *"SIEVE is Simpler than LRU"*, NSDI 2024.
15. **Yilmaz & Dittrich**, *"Generic Version Control: Configurable Versioning for Application-Specific Requirements"* (GenericVC), CIDR 2025; **Aeolia**, *"A Fast and Secure Userspace Interrupt-Based Storage Stack"*, SOSP 2025; **Microsoft Windows I/O Rings (`ioringapi.h`)** & **Linux `io_uring` Registered Buffers / NVMe FDP**.
