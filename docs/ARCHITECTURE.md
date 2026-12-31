# Amphora Architecture & Systems Engineering Guide

> **Audience:** Engineers building on, operating, or contributing to Amphora — and anyone who wants to understand *why* modern high-performance databases look radically different from 1990s textbook designs.  
> **Companion docs:** [Engineering Deep-Dive Monographs](deep-dives/README.md) · [Deep Database Internals](INTERNALS.md) · [Distributed Architecture & Raft Masterclass](DISTRIBUTED_ARCHITECTURE.md) · [Hands-On Labs & Demos](LABS_AND_DEMOS.md) · [SDK Guide (Python, TypeScript & Rust)](SDKS.md) · [Configuration, Tuning & Operations](CONFIGURATION_AND_TUNING.md) · [Implementation Plans](CONCURRENCY_DESIGN.md)

---

## 1. First Principles: Why Classical Databases Hit Hard Walls

Before looking at a single Amphora module, it helps to understand **the five physical realities of modern hardware and agentic workloads** that quietly cripple traditional database engines (even heavily tuned ones). Every seemingly exotic mechanism in Amphora exists to eliminate one of these five walls.

### Wall 1: Cache-Coherence Traffic (`MESI` / `HITM`) Kills Shared Locks and `Arc`
On a single core, acquiring a `RwLock::read()` or cloning an `Arc` takes ~3 nanoseconds. On 32–256 cores reading the exact same hot B-tree root or buffer-pool shard, **every reader writes to the same 64- or 128-byte cache line** (incrementing the reader count or atomic refcount). The CPU's coherence protocol must bounce that line exclusively between cores (`HITM` — Hit Modified), turning a 3 ns operation into a **100–400 ns cross-socket stall**.
- **Classical mistake:** "Readers share a `RwLock`, so reads scale linearly!"
- **Physical reality:** Readers taking a shared lock *are actually writing* to the lock word. True read scalability requires **zero writes to any shared cache line on a read hit**.

### Wall 2: Memory & Storage Stalls Dominate Even Lock-Free CPUs
Modern CPUs execute 4–8 instructions per clock cycle, yet a single L3/DRAM cache miss costs **~200–300 cycles**, and a random NVMe page miss costs **~50,000–200,000 cycles**. Walking a pointer-heavy B-tree or version chain one transaction at a time leaves the execution units **idle 50%–70% of the time** even when every lock is gone.
- **Amphora's answer:** Shrink tree height via fence-key prefix compression, narrow page binary search to **1 single cache line (`Hints[16]`)**, and cooperatively interleave multiple stackless transaction state machines per core (`CoroBase` / `LeanStore`) so one transaction's DRAM or NVMe stall is filled by another transaction's useful work.

### Wall 3: Per-Row Heap Allocations & Kernel VM-Lock Churn Destroy `p99.9`
Hidden `Vec`/`String`/`Box` allocations inside hot execution or conflict paths don't just burn CPU—they fragment per-thread allocator magazines (on macOS `libmalloc`, concurrent reader/writer threads can waste 40%+ of RSS in magazine fragmentation) and trigger kernel `mmap`/`madvise` VM-lock contention + cross-core TLB shootdowns that manifest as mysterious **10–100 ms `p99.9` tail spikes**.
- **Amphora's answer:** Pre-warmed, OS-page/large-page-aligned contiguous slabs (`TxnArena`, `UndoSlabBank`, `FfiRowBatch`, `ZSetDeltaSlab`) reset by moving a single length cursor (`0.0` heap allocations/txn in steady state).

### Wall 4: The Single-Handle `fsync` Queueing Law ($A \le F$ vs. $A > F$)
Suppose applying a batch of writes takes time $A$ and flushing the log to NVMe takes time $F$. If you split a queued backlog into $k = 2$ pipelined waves:
- Throughput is $N / \max(A, 2F)$ versus unsplit $N / (A + F)$.
- Simple algebra proves **double-buffering beats unsplit coalescing if and only if $A > F$!**
- When a disk is fsync-bound ($A \le F$, typical on macOS APFS `F_FULLFSYNC` or small commits), naively splitting waves causes **two serial fsyncs instead of one**, cutting throughput nearly in half and inflating `p50`/`p99`!
- **Amphora's answer:** Never pick a magic batch size or wave count—measure cohort apply duration $A$ and flush duration $F$ live with a 2-point affine backlog model (`AdaptiveWaveLaw`) and split waves *strictly* when $A > F$.

### Wall 5: Agentic Workloads Break Both Pure-2PL and Pure-OCC
Autonomous AI agents create a brutal **bimodal workload**:
1. **Interactive / Ad-Hoc SQL** (PostgreSQL 19.0 ORMs, multi-round-trip `BEGIN ... SELECT ... UPDATE ... COMMIT`, dynamic predicates, portals, analytical HTAP scans).
2. **Extreme-Skew One-Shot Coordination** (10,000 agents popping from one shared task queue, renewing leases, incrementing counters/quotas, or updating cross-region goal state).
- **Pure 2PL** stalls into lock convoys and deadlocks on hot rows (like `pgbench_branches` or a global queue head).
- **Pure OCC** (like vanilla FoundationDB or Aurora DSQL) collapses into **95%+ abort storms** on hot keys.
- **Pure Deterministic Engines** (like Calvin, BOHM, or Aria) cannot execute interactive multi-RTT PostgreSQL SQL with data-dependent read/write sets.
- **Amphora's answer:** **Unbundle** execution, conflict resolution, consensus logging, and storage materialization—and run an **adaptive HDCC dual-lane concurrency layer** so interactive SQL, hot-key contention, and global one-shot batches each take their physically optimal path over **one unified serializable timeline**.

### Amphora's Five Optimization Laws (In Priority Order)
Whenever you design or profile a subsystem in Amphora, apply these five rules in order:
1. **Don't do the work** (zero read-bookkeeping on read-only snapshots; skip EvalPlanQual on SQLite; Escrow counters skip RMW; DBSP views replace agent polling).
2. **Do less of the work** (row-level redo deltas instead of 4 KiB pages; inline 8-byte `VersionHandle` instead of hash maps; O(1) buffer truncation for savepoints; encode + hash each commit **once**).
3. **Make the work faster** (safe-Rust atomic-word seqlocks; 128 B cache-line isolation; `Hints[16]`; `< 50 µs` Copy-and-Patch stencils; `FastLanes` 1024-bit safe auto-SIMD).
4. **Do the work later** (async SiloR B-link materialization, async columnar/DBSP/audit upkeep, lazy Steam GC, off-path copy-on-update checkpoints).
5. **Spread the work out** (core-pinned single-owner Lock-Free Resolvers, per-core redo lanes, hierarchical `CreditLease` budgets, Caracal Split-on-Demand, regional `Rule::Home` Detock logs).

---

## 2. The Big Picture: One Binary, One Code Path, Three Frontends

Amphora ships as **one standalone executable (`amphora` / `amphora.exe`)** *and* **embeddable libraries (Rust, Python, Node.js/TypeScript)** running the **exact same engine code** across a 2-core laptop, a 3-node LAN cluster, and a 1,000,000-group global deployment.

```mermaid
flowchart TD
    subgraph Frontends["Thin Frontends (Zero Duplicated Concurrency Logic)"]
        PG["PostgresDialect\n(PG 19.0 Wire 3.0/3.2, exact grammar,\npg_catalog, RC / RR / PG-SSI, FOR UPDATE)"]
        SQ["SqliteDialect\n(Embedded / serve batches,\nDEFERRED / IMMEDIATE / EXCLUSIVE / CONCURRENT)"]
        RC["Records API\n(Typed CAS, Watches, RFC 6962 Merkle Audit)"]
    end

    Pol["Uniform Transaction Envelope\n(Snapshot, TxnArena, 8-Byte TxnPolicy, Optional BranchId)"]
    PG --> Pol
    SQ --> Pol
    RC --> Pol

    subgraph Exec["Execution & Latency-Hiding Tier"]
        Coro["CoreCoroScheduler (CoroBase / LeanStore)\nAdaptive K txns/core hides DRAM & NVMe misses"]
        Tier["Adaptive Tiered Executor\nTier 0 Vectorized Safe VDBE -> Tier 1 <50us Copy-and-Patch Stencils"]
        Coro --> Tier
    end

    subgraph CC["Adaptive HDCC Concurrency Tier"]
        Sel["Online Cost Selector + HDCC Shape Classifier"]
        LaneA["Lane A: Interactive / Dynamic SQL\nBuffered MVCC + Intrusive Row-Lock Queue + EvalPlanQual\n+ Bamboo Early Lock Retire + MV3C Partial Repair + Oze MVSG"]
        LaneB["Lane B: One-Shot / High-Skew Fast Path\nCaracal Batch-Append & Split-on-Demand + DelayPart Deferral\n+ Lock-Free Escrow Deltas + Detock Iterative-SCC Multi-Region"]
        Sel --> LaneA
        Sel --> LaneB
    end

    subgraph Spine["Unbundled Transaction Spine (In-Process Laptop -> Sharded Fleet)"]
        Res["Core-Pinned Sharded Lock-Free Resolvers / Adjudicators\n(Single-owner arena interval trees + PG SSI + Aria RAW reorder)"]
        Clk["~15ns Shm BoundedClock (ClockBound / Huygens) + HLC"]
        VLog["Delos-Style VirtualLog (Row-Level Zero-Copy CommitEnvelopes)\nLocal NVMe Registered Rings/FDP | Fate-Aware hyper-raft | LazyLog | 1-RTT Autobahn/Accord"]
        Clk --> Res
        Res --> VLog
    end

    subgraph Materialize["Async Zero-Copy Materialization & Agentic Streams"]
        Ov["Lock-Free Log-Tail Overlay\n(0-Wait Read-Your-Writes + <10us CoW Branch Overlays)"]
        Store["Alhomssi-Leis B-Link MVCC\n(Targeted Seqlock Frames, Inline 8B VersionHandle, UndoSlabBank, Graveyard, SIEVE, Fence/Prefix/Hints)"]
        Cols["FastLanes + BtrBlocks Columnar Copies"]
        DBSP["Zero-Copy Streaming XXH3-128 DBSP Reactive Views + Merkle Audit + Change Feeds"]
        VLog --> Ov
        VLog --> Store
        VLog --> Cols
        VLog --> DBSP
    end

    Pol --> Exec --> Sel
    LaneA --> Res
    LaneB --> Res
```

### How Two SQL Dialects + `Records` Share One Engine Without Tax
Traditional multi-model databases either bolt on a slow translation layer or fork their storage engine. Amphora's [`Dialect`](../crates/engine/dialect/mod.rs) trait handles syntax, schema formatting, type lowering, and catalog virtual tables (`pg_catalog` vs. `sqlite_schema`), while **every concurrency difference collapses into an 8-byte `Copy` struct (`TxnPolicy`) passed in a CPU register**:

| Engine Mechanism (Built Once) | `SqliteDialect` | `PostgresDialect` (PG 19.0) | `Records` API |
|---|---|---|---|
| **Snapshot Refresh** | Once per transaction | Per-statement (`READ COMMITTED`) or per-txn (`RR` / `SER`) | Once per commit / `Consistency` |
| **Resolver Validation** | `ResolverRange` (interval check + RAW reorder; 0 cost for read-only) | Per-txn: `None` (`RC`), `SnapshotOnly` (`RR`), or `PostgresSsi` (`SER`) | Exact CAS (`Cond::Absent` / `Cond::At`) |
| **Write-Write Contention** | Optimistic buffered (deadlock-free) or shared row-wait / `EXCLUSIVE` fence | `RC`: wait + `EvalPlanQual` + Bamboo; `RR`/`SER`: wait, `40001` only if holder commits | Adaptive `Escrow` / `Caracal` / `Detock` |
| **Savepoints & Rollback** | Per-statement `ON CONFLICT ABORT` = **O(1) `TxnArena` truncate** | `SAVEPOINT` / `ROLLBACK TO` = **same O(1) truncate**; stmt error → `25P02` | All-or-nothing |
| **One-Shot Fast Lane (HDCC)** | Autocommit, `Database::execute`, `serve` `Write` batches qualify automatically! | Single-stmt autocommit & pipelined batches qualify automatically! | Always eligible (explicit keys!) |

**Result:** SQLite never pays a single cycle for `EvalPlanQual`, per-statement snapshots, or PG predicate locks—while automatically inheriting multi-core writers, row-level Raft replication, and global cross-group atomicity.

---

## 3. End-to-End Walkthroughs: How Amphora Actually Works

The fastest way to build deep intuition for Amphora is to trace **six concrete operations** from the caller all the way down to silicon and NVMe flash.

---

### 3.1 Life of a Point Read (Zero Locks, Zero Allocations, Zero Cache-Line Dirtying)

Imagine 64 cores simultaneously executing `SELECT payload FROM items WHERE id = ?` on a hot table.

```mermaid
sequenceDiagram
    participant W as Worker Core (Private Cache Line)
    participant P as OptimisticPool + SIEVE
    participant L as B-Link Leaf (AtomicU64[512])
    participant U as UndoSlabBank (ArcSwapOption + AtomicU64)

    W->>W: EpochGuard::enter() — 1 store to own 128B WorkerSlot (0 shared locks!)
    Note over W: Check LogTailOverlay (1 Relaxed atomic load: snap_ts <= materialized_ts -> SKIP!)
    W->>P: Direct slot lookup (page_id -> frame_idx, O(1), 0 hash mutex)
    alt Page not resident (NVMe miss)
        W->>P: CoreCoroScheduler submits fixed-buffer io_uring/CreateIoRing read & yields (~5ns)
    end
    W->>L: s1 = seq.load(Acquire) [must be even]
    W->>L: Read 64B Hints[16] (1 L1 line) -> narrow binary search to 1/16th of page
    W->>L: Compare 4B KeySlot.key_head (u32) -> read target cell words (Relaxed)
    W->>W: fence(Acquire) -> assert seq.load(Relaxed) == s1
    W->>P: sieve_touch: if !visited { visited.store(true, Relaxed) } (0 writes when hot!)
    alt flags.versioned == 0 (99%+ of cells)
        W-->>W: Return cell payload directly (0 atomics, 0 allocations!)
    else flags.versioned == 1 (recent concurrent write)
        W->>U: Unpack inline 8B VersionHandle(worker, seg, off) -> immutable slice walk
        W-->>W: Return newest version with commit_ts <= snap_ts (0 locks, 0 Arc!)
    end
```

**Why every step is engineered this way:**
1. **Zero shared writes on snapshot open (`epoch_slots.rs`):** Every worker owns a 128-byte-aligned `WorkerSlot` (padded to 128 B so neither x86_64 64 B spatial prefetch pairs nor Apple Silicon 128 B cache lines ever false-share). Opening a snapshot writes *only* to the worker's private cache line. On Linux (`membarrier`) and Windows (`FlushProcessWriteBuffers`), even the hardware fence can be offloaded from readers onto rare GC sweeps!
2. **Zero `Arc` refcount bouncing (`TreeTable`):** Looking up a table's B-link tree borrows `&'guard VTree` directly from an append-only segmented table pinned by `EpochGuard`—no `RwLock::read`, no `Arc::clone`.
3. **Safe-Rust targeted atomic-word seqlocks (`seqlock_pool.rs`, Boehm MSPC 2012):** Instead of latching a frame with a `RwLock` (which writes the lock word on every read) or copying all 4 KiB on a point lookup, readers check an even sequence number, read **only the 2–4 cache lines needed** (header + `Hints[16]` + binary-search slots + target cell words) as relaxed `AtomicU64` loads, issue an `Acquire` fence, and confirm the sequence number didn't move. **Zero `unsafe`, zero shared cache-line dirtying (`HITM = 0`).**
4. **Native LeanStore page layout (`sieve_page.rs`):** Every page stores immutable lower/upper fence keys, strips their longest common prefix (`prefix_len`) from all keys on the page (shrinking composite-key trees by 35%+), keeps a 4-byte normalized key head inside each 8-byte slot, and packs **16 evenly sampled key heads into a 64-byte `Hints[16]` array** right in the header. Binary search narrows to 1/16th of the page on the *first cache line*.
5. **Inline 8-byte `VersionHandle` (`undo_slab.rs`):** Unlike hash-table side maps (which lock and hash even on unversioned rows), 99%+ of cells have `flags.versioned == 0` and touch **zero extra metadata**. When a cell *is* versioned, an 8-byte handle sits inline right next to the cell and indexes directly into immutable, append-only, per-worker `OnceLock` undo segments—100% safe Rust, zero locks, zero `Vec<u8>` clones!
6. **Zero-lock `SIEVE` eviction (`sieve_page.rs`, NSDI 2024):** Traditional LRU/2Q/ARC updates doubly-linked list pointers under a lock on cache hits. `SIEVE` uses a single FIFO ring, one sifting hand, and 1 `visited` bit per frame: a hot page hit does `if !visited { visited = true; }` (**zero writes once hot!**), resists full-table scan pollution natively, and scales **6× faster** under contention.
7. **LeanStore Graveyard Index:** Deleted rows still needed by an old analytical snapshot are moved out of hot B-link leaves into a tiny auxiliary Graveyard tree—so deleting 90% of a table never poisons OLTP point reads or scans with tombstones.

---

### 3.2 Life of a Write Transaction (Single-Encode, Unbundled, Zero-Copy, O(1) Commit)

Now trace an OLTP read-modify-write transaction—whether from SQLite, PostgreSQL, or `Records`.

```text
  [1. Execute in TxnArena]      [2. Encode ONCE]      [3. Resolve Lock-Free]     [4. VirtualLog]       [5. Publish O(1)]
  Flat reusable byte slab  ──►  CommitEnvelope   ──►  Core-pinned single-   ──►  NVMe Rings (A>F)  ──► Flip 1 AtomicU64
  0 heap allocs/txn             Row deltas + XXH3     owner ResolverShard        OR hyper-raft         + Ring EventBell
  O(1) savepoint truncate       (outside all locks!)  Interval tree + RAW        (row-level, NOT       ──► Overlay (0ms RYW)
  0 in-place dirty pages                              reordering (0 mutex!)       4 KiB pages!)        ──► SiloR B-Link Apply
                                                                                                       ──► Columnar / DBSP
```

**Why this destroys traditional bundled engines:**
1. **Buffered writes in a reusable `TxnArena` (`txn_arena.rs`):** During execution, writes never mutate B-link pages in place. They append into one contiguous per-worker byte slab with an O(1) open-addressed read-your-own-writes index.
   - *Savepoints & aborts are O(1):* SQLite `ON CONFLICT ABORT`, PG `ROLLBACK TO SAVEPOINT`, and `40001` aborts just move `bytes.len` and `writes.len` back—**0 B-tree re-descents, 0 undo writes, 0 checkpoint `corrections()` pauses!**
   - *Zero memory-budget lock (`credit_lease.rs`):* Each worker reserves bytes from its own local `CreditLease` (2 CPU instructions, 0 atomics!), refilling via CAS from the global `AtomicU64` only once per adaptive working-set quantum.
2. **Encode once, hash once (`commit_envelope.rs`):** Before touching any shared queue, the worker encodes its row-level redo deltas (`Op::Put`, `Op::Remove`, `Op::EscrowAdd`, `Op::Header`) + XXH3 checksum into one immutable `CommitEnvelope` byte slice. **That exact byte slice** flows zero-copy into the Resolver, the `VirtualLog`, the `LogTailOverlay`, the B-link materializer, columnar copies, Merkle audit, and DBSP views!
3. **Sharded Lock-Free Resolvers (`resolver.rs` — FoundationDB + Aurora DSQL + CCaaS):** Instead of a global `Clock::publish` mutex, the keyspace is sharded across core-pinned, single-owner `ResolverShard` actors fed by bounded wait-free MPSC rings. Each shard checks `(read_points, read_spans)` against its arena-backed interval map of recent commits in L1/L2 cache (**zero mutexes, zero heap allocations, ≥ 500k validations/sec/core**). For serializable conflicts with a single RAW overlap and no WAW/WAR cycle, **Aria's Rule 2 local reordering** (`ssi_raw.rs`) logically places the reader *before* the writer instead of aborting!
4. **Delos-Style `VirtualLog` (`virtual_log.rs`, `virtual_log_raft.rs`):** Durability and consensus sit behind one sans-IO `VirtualLog` trait carrying row-level `CommitEnvelope`s (cutting WAL bytes **≥ 80%** vs. 4 KiB page logs):
   - *Single node:* Local registered-buffer NVMe loglets (`io_uring` + NVMe FDP on Linux, `CreateIoRing` on Windows, `16 KiB` `F_FULLFSYNC` on macOS `arm64`) governed by the closed-form `A > F` `AdaptiveWaveLaw`.
   - *Replicated fleet:* Fate-aware `hyper-raft` loglets (`persisted` fsync quorum or `replicated` failure-domain-safe fast quorum, read-without-write, early heartbeats) where the Raft log *is* the sole WAL—eliminating single-writer `Actor` stalls forever!
5. **O(1) Write-Set-Free Publication & 0-Wait Read-Your-Writes (`log_overlay.rs`):** Flipping **one single `AtomicU64`** (`CommitBatchHeader`) atomically publishes all rows in a batch regardless of whether it touched 1 row or 50,000 rows (Alhomssi & Leis, PVLDB 2023). Simultaneously, the durable `CommitEnvelope` registers in the lock-free **`LogTailOverlay`** (0 bytes copied), so any reader carrying a `SessionToken` sees its own writes in **`< 100 µs`** even if async SiloR B-link materialization is behind—while background materializers refresh hot resident B-link pages **in place** (eliminating WAL `pread` stampedes!).

---

### 3.3 Life of a Hot-Key Storm (Why Amphora Doesn't Collapse on `pgbench` or 10,000 Agents)

What happens when 500 clients simultaneously update the single `pgbench_branches` row, or 10,000 AI agents pop from one global task queue?

```mermaid
stateDiagram-v2
    [*] --> OptimisticAbort: Low contention (0 lock overhead)
    OptimisticAbort --> Escrow: Commutative numeric delta (col = col + ?) -> 1 AtomicI64 CAS, 0 conflicts!
    OptimisticAbort --> RowWait: Interactive PG/SQLite conflict (abort_cost > wait_cost)
    RowWait --> BambooEarlyRetire: wait_queue_depth >= 1 on hot row (retire lock early + dep edge!)
    OptimisticAbort --> CaracalBatch: One-shot hot-key skew spike (HDCC Lane B promotion)
    CaracalBatch --> DelayPart: Contextual conflict subset (defer <= 1 wave, run rest parallel!)
    DelayPart --> CaracalBatch: Promoted to head of next wave (starvation-free)
    BambooEarlyRetire --> OptimisticAbort: Contention cools (EWMA drops)
    CaracalBatch --> OptimisticAbort: Contention cools (EWMA drops)
```

Amphora combines **six complementary anti-skew defenses**, selected automatically by the **online cost-minimizing selector (`adaptive_cc.rs`)** with zero magic thresholds:
1. **Escrow Commutative Deltas (`escrow_bamboo.rs`, O'Neil 1986):** Updates of the form `SET balance = balance + ? WHERE id = ? AND balance + ? >= 0` (balances, quotas, token budgets, counters) never take a row write lock at all—they reserve bounds lock-free against an `EscrowSlot { floor: AtomicI64, ceil: AtomicI64 }`, turning 100% write-write contention into **500k+ ops/sec on a single hot row**!
2. **Intrusive Event-Driven Row-Lock Queue + EvalPlanQual (`row_locks.rs`):** For interactive PG `READ COMMITTED` / `FOR UPDATE` and SQLite blocking locks, uncontended locks cost 1 CAS; contended waiters link a pre-allocated per-worker `WaitNode` and park on an `EventBell` (≤ 5 µs wake, zero polling, flat iterative cycle detection for `40P01` deadlocks).
3. **Bamboo Early Lock Retirement (`escrow_bamboo.rs`, SIGMOD 2021):** When a hot row has waiters queued, the holder retires its write lock *as soon as it finishes mutating that row*—passing its buffered value + a commit-dependency edge `T1 → T2` so `T2` executes in parallel while `T1` flushes to disk! `T2`'s reply is strictly held until `T1` is durable; if `T1` aborts, `T2` truncates its `TxnArena` in O(1) and re-runs transparently.
4. **HDCC + Caracal Batch-Append & Split-on-Demand (`hdcc_caracal.rs`, PVLDB 2025 / SOSP 2021):** When one-shot transactions (`Records::commit`, SQLite batches, PG autocommit) hammer a hot key, HDCC promotes that key to **Lane B**: Caracal splits mixed transactions so cold keys run in parallel across cores while the hot piece executes in an L1-local micro-batch (**0 cross-core bounces, < 1% aborts**), and **DelayPart** (SIGMOD 2025) defers small conflicting subsets by at most 1 wave instead of stalling the whole batch!
5. **MV3C Statement-Level Partial Repair (`mv3c_repair.rs`):** If statement #9 of a 10-statement batch conflicts, the Resolver returns the exact conflicting key witness; Amphora truncates `TxnArena` *only* back to statement #9's `SavepointMark` and re-executes just the invalidated suffix—preserving statements #1–#8 with **0 allocations**.
6. **Oze Decentralized MVSG (`oze_mvsg.rs`, PVLDB 2025):** Long-running bulk updaters (schema backfills, agent sweeps) running beside 50k TPS OLTP writers auto-promote to a bounded, iterative-cycle-checked multi-version serialization graph—committing cleanly whenever no true serialization cycle exists instead of starving on Precision/SSI false positives!

---

### 3.4 Life of a Multi-Region Global Commit (1 WAN Delay, Zero Deadlock Aborts, 1M-Group Recovery)

> **Deep dive:** For a first-principles Raft masterclass, Lifeguard + NFD-E failure detection, the Late Homework Protocol, Fate-Aware Fast Acknowledgement, Quorum Patience, Write Slots, fenced resharding, and full operator failure runbooks, read **[docs/DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md)**.

Amphora places regional data into home-region Raft groups (`Rule::Home`) and global metadata into a multi-region root (`Rule::Global`, [docs/design/regions.md](design/regions.md)). On top of this topology, Amphora deploys **four distributed breakthroughs**:

1. **~15 ns Shared-Memory Bounded Clocks (`shm_clock.rs` & `bounded_clock.rs`):** Reads `[earliest_ns, latest_ns]` from a lock-free shared-memory seqlock (AWS `ClockBound` / Linux PTP / `chrony` shm, or `Huygens` software peer calibration)—giving low-double-digit microsecond clock uncertainty with **0 syscalls**.
2. **Detock Abort-Free Multi-Region One-Shot Transactions (`detock_scc.rs`, SIGMOD 2023):**
   - Instead of paying a centralized global sequencer RTT, each region logs multi-home one-shot transactions locally stamped with an **opportunistic future HLC timestamp** (`now + learned_owd` via RFC 6298 mean + 4 × dev).
   - When WAN jitter still creates cross-region inversions (e.g., US orders `T1 → T2` while EU orders `T2 → T1`), every region independently runs **flat iterative Tarjan Strongly Connected Components (SCC)** (`CLAUDE.md §11`, zero recursion!) on the identical deterministic dependency graph, topologically sorts the DAG, and tie-breaks cycles inside each SCC identically by `(ts, origin_region, txn_id)`—resolving cross-region deadlocks with **0 aborts and 0 extra WAN RPCs**!
3. **Adjudicator Parallel Commits + O(1) Anchor Recovery for Interactive SQL (`adjudicator_2pc.rs`):**
   - For interactive multi-RTT SQL spanning groups/regions, Amphora retires SQL lock tables (`__amphora_xg_lock`) and No-Wait 2PL in favor of in-memory Adjudicator leases, **CockroachDB Parallel Commits** (1 commit RTT), **Wound-Wait** priority, and **Mako-style speculative pipelining** (OSDI 2025).
   - **Scale-invariant to 1,000,000 groups:** Every intent embeds its `(txn_id, anchor_group)` so coordinator failover recovers **only active in-flight transactions in O(1)**—never scanning idle groups!
4. **Pluggable `LazyLog` (SOSP 2024) & `Autobahn`/`Accord` 1-RTT Loglets (`lazy_log.rs`, `fast_path_log.rs`):**
   - **`LazyOrderLoglet`:** For 1M+ ev/s append-heavy agent streams (conversations, logs, telemetry), decouples durable quorum ingest from eager cross-shard ordering, binding linearizable order lazily on read/conflict.
   - **`FastPathLoglet`:** Separates parallel data dissemination from 1-RTT leaderless fast-path ordering—cutting follower-region WAN commits from **2 WAN RTTs (Raft) down to 1 WAN RTT** with **zero election hangovers** after transient network blips!

---

### 3.5 Life of an Analytical Scan & Copy-and-Patch Execution

Once locks, allocations, and I/O vanish, the SQL bytecode interpreter becomes the next bottleneck:
- **Adaptive Tiered Execution (`copy_patch.rs`, `jit_mem.rs` — Umbra Flying Start + Copy-and-Patch OOPSLA 2021):** Short ad-hoc queries start immediately on Tier 0 vectorized VDBE (`0 µs` compile). Once a prepared statement or long scan's cumulative interpreter time reaches its learned **ski-rental break-even** (`cumulative_interp_ns >= measured_stitch_ns`), Amphora stitches pre-compiled native `amd64`/`arm64` stencils via `memcpy` + immediate patching into a bounded, epoch-reclaimed W^X code arena in **`< 50 µs`** (200× faster than LLVM `-O3`, automatic Tier 0 fallback if OS blocks execmem!).
- **`FastLanes` + `BtrBlocks` Columnar Copies (`crates/columnar/src/{pack,cascade,fsst}.rs` — PVLDB/SIGMOD 2023):** Snapshot-exact columnar copies fed zero-copy from `CommitEnvelope` store numeric columns in **FastLanes's 1024-value transposed 32×32 layout** (100% safe Rust that LLVM auto-vectorizes across AVX2, AVX-512, and ARM NEON to `> 40B ints/s/core`!) and strings via **BtrBlocks's sampling cascade + FSST**—cutting analytical RAM footprint **≥ 3×** while scanning at raw DRAM bandwidth.

---

### 3.6 Life of an Agentic Speculative Branch & Streaming DBSP View

Autonomous agents don't just query data—they **explore hypotheses** and **react continuously to state changes**:

```mermaid
flowchart LR
    subgraph Branching["<10 us O(1) Speculative CoW Branching (branching.rs)"]
        Main["main @ T0\n(100 GB Base)"] -->|"0 bytes copied"| B1["branch: try-migration\n(Isolated Overlay)"]
        B1 -->|"Failed test -> O(1) drop"| Drop["<50 us Freed"]
        B1 -->|"Passed -> Sharded Resolver check"| Merge["Atomic Merge into main\n(or Typed Conflict Keys!)"]
    end

    subgraph Streaming["Zero-Copy Streaming DBSP Views (incremental/dbsp.rs)"]
        CE["VirtualLog\nCommitEnvelope"] -->|"Borrowed slices"| XH["Streaming XXH3-128\n(0 allocs!)"]
        XH --> ZS["Reusable ZSetDeltaSlab\n(key, weight +/-1)"]
        ZS --> Circ["Incremental Join / GroupBy / Top-K\nO(|delta|) regardless of table size!"]
        Circ --> Push["EventBell Push (<1 ms p99)\nto Python / TS / Rust Agents"]
    end
```

- **O(1) CoW Speculative Branching (`branching.rs`, GenericVC CIDR 2025):** Forking a 100 GB database creates one `BranchDescriptor { id, parent_id, fork_ts }` + a branch-local budget-isolated overlay (`< 10 µs`, `0` base bytes copied!). An agent runs arbitrary SQLite/PG DDL & DML inside the branch, discards failed attempts in `< 50 µs`, or merges winning branches atomically through the Sharded Resolver (catching any concurrent conflict on `main` since `fork_ts`!). Optional Prolly-tree digests enable O(Δ log N) branch diffs and offline-laptop sync.
- **Zero-Copy Streaming `DBSP` (`crates/engine/incremental/dbsp.rs`, PVLDB 2023 Best Paper):** Replaces polling SQL queries with push-driven, exact `O(|Δ|)` incremental materialized views (filters, joins, `GROUP BY`, top-K, recursive CTEs) fed directly from `CommitEnvelope` using streaming XXH3-128 and reusable `ZSetDeltaSlab` arenas (`0.0` allocs/row, `< 1 ms` agent wakeup).

---

## 4. Field Guide to Amphora's Cutting-Edge Concepts (Engineering Glossary)

Use this table as a rapid learning map into the codebase and the peer-reviewed literature behind every subsystem:

| Concept | Problem It Solves | How It Works (Intuition) | Where in Amphora | Primary Paper |
|---|---|---|---|---|
| **Boehm Atomic Seqlock Frames** | `RwLock` read-latch cache-line ping-pong | Store page as `[AtomicU64; 512]` under an odd/even sequence word; readers read target words relaxed + `Acquire` fence + recheck sequence (`0` shared writes, `0 unsafe`) | `engine/storage/versioned/seqlock_pool.rs` | Boehm, MSPC 2012 |
| **Inline 8B `VersionHandle` + `UndoSlabBank`** | Side-table MVCC hash locks & per-row allocs | Unversioned cells pay 0 overhead; versioned cells carry 8B `(worker, seg, off)` pointing into immutable `OnceLock` undo slabs + Steam interval pruning | `engine/storage/versioned/undo_slab.rs` | Alhomssi & Leis, PVLDB 2023 |
| **LeanStore Graveyard + Fence/Prefix/Hints** | Tombstone scan slowdowns & B-tree cache misses | Move old-snapshot tombstones to auxiliary tree; strip LCP of page fences; pack 16 sampled 4B heads into 1 cache line (`Hints[16]`) | `engine/storage/versioned/sieve_page.rs` | Leis et al., BTW 2023 |
| **`SIEVE` / `S3-FIFO` Eviction** | LRU lock contention & scan pollution | Single FIFO ring + hand + 1 `visited` bit; hot cache hit writes nothing; evicts one-hit-wonder scans immediately | `engine/storage/versioned/sieve_page.rs` | Zhang et al., NSDI 2024; Yang et al., SOSP 2023 |
| **`CoroBase` Cooperative Interleaving** | 50–70% CPU cycles stalled on DRAM/NVMe misses | Multiplex adaptive `K` flat stackless probe state machines per core; prefetch/submit ring I/O and yield in ~5 ns | `engine/storage/versioned/coro_sched.rs` | He et al., PVLDB 2021; Leis et al., PVLDB 2024 |
| **Registered I/O Rings + NVMe FDP** | Per-I/O kernel pinning & SSD GC `p99.9` spikes | Pre-register slab banks once (`io_uring` / Windows `CreateIoRing`); isolate WAL, spill, and checkpoint NAND reclaim units | `engine/storage/versioned/io_ring.rs` | PVLDB/SIGMOD 2024–2025 |
| **`TxnArena` + `CreditLease`** | Per-row `Vec`/`Budget` mutex churn & slow aborts | Flat reusable per-worker byte slab (O(1) savepoint truncate) + thread-local memory credit bucket reconciled via CAS only on refill | `engine/storage/versioned/{txn_arena,credit_lease}.rs` | Amphora design |
| **Bamboo Early Lock Retirement** | 2PL hot-row serialization behind disk flushes | Retire hot-row lock early with a commit-dependency edge so next writer pipelines CPU work; never externalize until predecessor is durable | `engine/storage/versioned/escrow_bamboo.rs` | Guo et al., SIGMOD 2021 |
| **Escrow Commutative Deltas** | 100% write conflict on counters/balances/quotas | Reserve `+/-` delta bounds via lock-free `AtomicI64` floor/ceil instead of locking the row | `engine/storage/versioned/escrow_bamboo.rs` | O'Neil, ACM TODS 1986 |
| **MV3C Partial Transaction Repair** | Discarding 9 good statements when #10 conflicts | Resolver returns conflicting key witness; truncate `TxnArena` only to earliest reader statement & re-run suffix | `engine/storage/versioned/mv3c_repair.rs` | Dashti et al., SIGMOD 2017 |
| **Oze Decentralized MVSG** | False-positive starvation of long updaters | Auto-promote long writers to bounded iterative-cycle-checked serialization graph | `engine/storage/versioned/oze_mvsg.rs` | Nemoto et al., PVLDB 2025 |
| **HDCC + Caracal + DelayPart** | Choosing between deterministic & interactive CC | Run interactive SQL (Lane A) and hot one-shot batches (Lane B: Split-on-Demand + contextual deferral) over one serializable timeline | `engine/storage/versioned/{hdcc_caracal,adaptive_cc}.rs` | Hong et al., PVLDB 2025; Qin et al., SOSP 2021; Sui et al., SIGMOD 2025 |
| **Sharded Lock-Free Resolvers + `VirtualLog`** | Global commit mutex & bundled storage/consensus | Single-owner core-pinned interval-tree Resolvers + Delos-style pluggable loglets (`NVMe`, `hyper-raft`, `LazyLog`, `FastPath`) + O(1) commit publish | `engine/storage/versioned/{resolver,virtual_log}.rs` | Zhou et al. (FDB), SIGMOD 2021; Aurora DSQL; Balakrishnan (Delos), OSDI 2020 |
| **Detock Iterative-SCC Multi-Region** | WAN 2PC round trips & cross-region deadlocks | Opportunistic HLC lookahead + deterministic flat iterative Tarjan SCC cycle linearization (**0 deadlock aborts, 0 extra WAN RPCs**) | `amphora/src/xgroup/detock_scc.rs` | Nguyen, Miller & Abadi, SIGMOD 2023 |
| **`LazyLog` + `Autobahn`/`Accord` + `ClockBound`** | Eager ordering bottlenecks & 2-RTT Raft hangovers | Lazy linearizable read-binding (`LazyLog`), ~15 ns shm clock bounds, 1-RTT hangover-free consensus loglets | `amphora/src/replication/{lazy_log,fast_path_log,bounded_clock}.rs` | Cao et al., SOSP 2024; Giridharan et al., SOSP 2024; Geng et al., PVLDB 2023 |
| **Lifeguard + NFD-E + Flush Proofs (`hyper-liveness`)** | Accuser-is-sick suspicion storms & wedged SSD grey failures | Kernel NIC receive stamps, own-disk `OwnProof` gate, durable flush-proof heartbeats, and joint unavailability minimization $U(\eta, \alpha, W)$ | `vendor/hyper-raft/crates/{hyper-liveness,hyper-timing}` | Dadgar et al. (Lifeguard), DSN 2018; Chen et al. (NFD-E), IEEE TC 2002 |
| **Late Homework Protocol (`RoundBudget`)** | Fixed RPC timeouts killing live WAN/loaded work or hanging on dead peers | Progress-gated extensions (`ProgressWitness` + `DeadlineExtender`) bounded by election ceiling + period-budgeted `ProgressDeadline` | `vendor/hyper-raft/crates/hyper-timing/src/{round,progress}.rs` | Hyperscale AD-26 (original Amphora/Hyperscale design) |
| **Fate-Aware Fast Ack (`Durability::Replicated`)** | Disk `fsync` tails vs. correlated rack/power RAM loss | Commit on first of classic durable quorum or memory-held quorum spanning $\ge k$ independent failure domains (fates), stripped instantly on peer suspicion | `amphora/src/database/replicated.rs` | Alagappan et al. (SAUCR), OSDI 2018 + Amphora Fates |
| **Copy-and-Patch Tier-1 JIT** | Bytecode dispatch ceiling vs. slow LLVM compile | Stitch pre-compiled `amd64`/`arm64` operator stencils in `< 50 µs` past ski-rental break-even | `engine/vdbe/{copy_patch,jit_mem}.rs` | Xu & Kjolstad, OOPSLA 2021; Kersten et al., VLDBJ 2021 |
| **`FastLanes` + `BtrBlocks` Columnar** | CPU-bound decompression & RAM bloat in HTAP | Transposed 1024-bit safe-Rust auto-SIMD layout (`>40B ints/s/core`) + sampling encoding cascade + FSST | `crates/columnar/src/{pack,cascade,fsst}.rs` | Afroozeh & Boncz, PVLDB 2023; Kuschewski et al., SIGMOD 2023 |
| **CoW Speculative Branching (`GenericVC`)** | Slow DB cloning for parallel agent exploration | O(1) `(parent, fork_ts)` + branch overlay (`<10 µs`, 0 bytes copied); atomic Resolver merge or `<50 µs` drop | `engine/storage/versioned/branching.rs` | Yilmaz & Dittrich, CIDR 2025 |
| **Streaming `DBSP` Continuous Views** | Thousands of agents polling repeated SQL queries | Algebraic `O(|Δ|)` incremental circuits over borrowed `CommitEnvelope` via streaming XXH3-128 & `ZSetDeltaSlab` | `engine/incremental/dbsp.rs` | Budiu et al., PVLDB 2023 |

---

## 5. Next Steps

- Want the byte-level engine deep dive (reads, writes, all 14 fast paths, 10,000-agent traffic, misses/faults, cost-based planner, worked concurrency traces, and the Master Data Structures & Algorithms Atlas)? Read **[docs/INTERNALS.md](INTERNALS.md)**.
- Want a first-principles Raft masterclass, Lifeguard, the Late Homework Protocol, worked cluster traces, and failure runbooks? Read **[docs/DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md)**.
- Ready to write application or agent code? Head to **[docs/SDKS.md](SDKS.md)** for full Python, TypeScript/Node.js, and Rust guides.
- Deploying, benchmarking, or diagnosing tail latency? Head to **[docs/CONFIGURATION_AND_TUNING.md](CONFIGURATION_AND_TUNING.md)** for the complete CLI, self-tuning physics, `AMPHORA_*` switches, OS setup, and Prometheus playbook.
