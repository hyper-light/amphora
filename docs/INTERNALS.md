# Amphora Database Internals: Reads, Writes, Fast Paths, Agentic Traffic, Faults, Planner & Core Algorithms

> **What this guide is:** A complete, byte-level, example-driven engineering textbook on *everything inside an Amphora database node*. It answers seven fundamental engineering questions directly from Amphora's real Rust codebase:
>
> 1. **[How do we manage reads?](#1-how-amphora-manages-reads-end-to-end)**
> 2. **[How do we manage writes?](#2-how-amphora-manages-writes-end-to-end)**
> 3. **[What are our fast paths, and exactly when does each kick in?](#3-the-fast-path-atlas-when-each-fast-path-kicks-in--falls-back)**
> 4. **[How do we handle agentic traffic?](#4-how-amphora-handles-agentic-traffic-worked-10000-agent-scenario)**
> 5. **[How do we handle misses and faults (from L1 cache miss to torn SSD sectors)?](#5-how-amphora-handles-misses-and-faults-every-layer)**
> 6. **[How does our cost-based query planner work?](#6-how-amphoras-cost-based-query-planner-works)**
> 7. **[What underlying key data structures & algorithms power Amphora?](#15-master-atlas-of-key-data-structures--algorithms)**
>
> Plus complete byte-level layouts and step-by-step worked numerical traces for B-link/LeanStore pages, Boehm Seqlocks, `CAR`/`SIEVE`/`S3-FIFO`, `UndoSlabBank`, `CoroBase`, Escrow, Bamboo, Fibonacci Row Locks, SSI/Oze/MV3C, HDCC/Caracal/DelayPart, the $A > F$ WAL Queueing Law, W3D-3b 1-Flush Barriers, Copy-and-Patch JIT, `FastLanes`/`BtrBlocks`/`FSST`, `<10 µs` CoW Branching, DBSP Z-Set Math, and RFC 6962 Merkle Audit Logs.
>
> **Companion documents:** [LABS_AND_DEMOS.md](LABS_AND_DEMOS.md) (10 runnable labs & live scalability demos) · [ARCHITECTURE.md](ARCHITECTURE.md) (executive overview) · [DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md) (Raft masterclass, Lifeguard, Late Homework, worked cluster traces & runbooks) · [SDKS.md](SDKS.md) · [CONFIGURATION_AND_TUNING.md](CONFIGURATION_AND_TUNING.md)

---

## Table of Contents

1. [How Amphora Manages Reads (End-to-End)](#1-how-amphora-manages-reads-end-to-end)
2. [How Amphora Manages Writes (End-to-End)](#2-how-amphora-manages-writes-end-to-end)
3. [The Fast-Path Atlas: When Each Fast Path Kicks In & Falls Back](#3-the-fast-path-atlas-when-each-fast-path-kicks-in--falls-back)
4. [How Amphora Handles Agentic Traffic (Worked 10,000-Agent Scenario)](#4-how-amphora-handles-agentic-traffic-worked-10000-agent-scenario)
5. [How Amphora Handles Misses and Faults (Every Layer)](#5-how-amphora-handles-misses-and-faults-every-layer)
6. [How Amphora's Cost-Based Query Planner Works](#6-how-amphoras-cost-based-query-planner-works)
7. [Anatomy of a 4 KiB Page & Latch-Free B-Link Trees](#7-anatomy-of-a-4-kib-page--latch-free-b-link-trees)
8. [Zero-Lock Buffer Pool: Boehm Seqlocks, `CAR`, `SIEVE` & `S3-FIFO`](#8-zero-lock-buffer-pool-boehm-seqlocks-car-sieve--s3-fifo)
9. [MVCC Internals: 8-Byte `VersionHandle`, `UndoSlabBank` & `GraveyardIndex`](#9-mvcc-internals-8-byte-versionhandle-undoslabbank--graveyardindex)
10. [Hiding DRAM & NVMe Stalls: `CoroBase` & Registered I/O Rings / FDP](#10-hiding-dram--nvme-stalls-corobase--registered-io-rings--fdp)
11. [Concurrency Control Internals — Six Complete Worked Traces](#11-concurrency-control-internals--six-complete-worked-traces)
12. [WAL, The $A > F$ Queueing Law, Barriered 1-Flush Durability & Recovery](#12-wal-the-a--f-queueing-law-barriered-1-flush-durability--recovery)
13. [SQL Execution: Flat-Loop PG 19 Parser, VDBE & `<50 µs` Copy-and-Patch JIT](#13-sql-execution-flat-loop-pg-19-parser-vdbe--50-µs-copy-and-patch-jit)
14. [Columnar HTAP (`FastLanes`/`BtrBlocks`/`FSST`), CoW Branching, DBSP & RFC 6962 Audit](#14-columnar-htap-fastlanesbtrblocksfsst-cow-branching-dbsp--rfc-6962-audit)
15. [Master Atlas of Key Data Structures & Algorithms](#15-master-atlas-of-key-data-structures--algorithms)

---

## 1. How Amphora Manages Reads (End-to-End)

In classical engines, a "read-only" query actually **writes** to shared memory 4–6 times per page: taking a shared reader-pool mutex, incrementing an `RwLock` reader count, cloning `Arc<Page>`, bumping an LRU doubly-linked list pointer, and looking up an MVCC side-table lock. In Amphora's own 32-client profile (`docs/research/read-path.md`), taking one shared `RwLock` over WAL state (`find_frame` + `wal_header`) burned **79.2% of total user CPU cycles**!

Amphora's read path is engineered around one iron rule (LeanStore's Law): **a read hit must perform ZERO writes to any memory cache line shared with another core.**

```mermaid
flowchart TB
    Start["Incoming Read Query\n(SQL / Records / Arrow Scan)"] --> Dist{"Replicated Cluster?"}
    Dist -->|"Single-Node / Embedded"| Checkout
    Dist -->|"Linearizable"| ReadIdx["Leader ReadIndex\n(Batched via ReadRounds:\nN concurrent reads = 1 heartbeat!)"]
    Dist -->|"SessionToken (RYW)"| SessWait["Event-Driven Follower Wait\n(Park on EventBell until applied >= token)"]
    Dist -->|"ClosedTimestamp"| Closed["Local Follower @ T_closed\n(0 leader RTT!)"]

    ReadIdx --> Checkout
    SessWait --> Checkout
    Closed --> Checkout

    Checkout["1. Per-Thread Read Slot Checkout\nReadCheckout::Slots (128B aligned Slot<R>)\n0 shared cache-line writes!"]
    Checkout --> Epoch["2. Lockless Epoch & Snapshot Pin\nEpochGuard::enter -> publish_stable(snap_ts)\n128B WorkerSlot + Asymmetric SeqCst GC Barrier"]
    Epoch --> Overlay{"3. LogTailOverlay Check\nneeds_overlay(snap_ts)?\n(1 atomic load)"}
    Overlay -->|"snap_ts <= materialized_ts\n(Common Case: 0 overhead!)"| Tree
    Overlay -->|"Ahead of tree materializer"| Filter{"256-bit Key Filter\nKey in uncommitted tail?"}
    Filter -->|"No (1 load!)"| Tree
    Filter -->|"Yes"| Merge["Zero-Copy Overlay Merge\nSlice ACE1 CommitEnvelope directly!"]

    Tree["4. Latch-Free B-Link Descent\nSeqlockPagePool (Boehm AtomicU64 words)\n+ LeanStore Hints[16] (1 cache line)\n+ CoroBase prefetch if runnable > 1"]
    Tree --> Version{"5. Cell bit 14\nFLAG_HAS_OLDER_VERSIONS?"}
    Version -->|"0 (99% Common Case)"| Return["Return Borrowed Row / Arrow Slab\n(0 MVCC overhead, 0 heap allocs!)"]
    Version -->|"1 (Concurrent Writer)"| Undo["Walk 8B VersionHandle -> UndoSlabBank\n8B-aligned Box<[AtomicU64]> wait-free decode\n+ Skip GraveyardIndex if snap_ts >= max_ts"]
    Undo --> Return
    Merge --> Return
```

### Step-by-Step Breakdown of Every Read Stage

1. **Per-Thread Cache-Line-Isolated Reader Checkout (`crates/amphora/src/store/checkout.rs`):**
   * `ReadCheckout::Slots` (default) assigns each reader to a `#[repr(align(128))] struct Slot<R>` (aligned to 128 bytes — a cache-line pair — defeating hardware adjacent-line prefetch false sharing on both `x86_64` and Apple Silicon `aarch64`!).
   * A thread acquires only its own slot index; `waiting: AtomicUsize` is read-only unless all slots are full. **No reader ever bounces another reader's cache line.**
2. **Lockless Epoch & Snapshot Pinning (`crates/engine/storage/versioned/epoch_slots.rs`):**
   * `EpochGuard::enter` writes `(epoch, snap_ts)` into the thread's private 128-byte `WorkerSlot`, issues `fence(SeqCst)`, and calls `publish_stable` until the value stored before the fence matches the global `visible` clock after it.
   * **Why this math is airtight:** Background GC (`WorkerTable::gc_snapshot`) loads `(visible, global_epoch)` and issues an asymmetric `SeqCst` barrier *before* scanning `WorkerSlot`s. In every possible CPU interleaving, GC can **never** advance the low watermark above any live reader's `snap_ts` or drop an exact Steam pruning snapshot!
   * **Zero Read-Bookkeeping for Read-Only Transactions:** Read-only transactions use `ValidationMode::None` — they record **zero** keys into any read set and never touch the Sharded Resolver!
3. **Instant Post-Commit Visibility via `LogTailOverlay` (`log_overlay.rs`):**
   * Because Amphora unbundles durable logging (`VirtualLog`) from B-link tree materialization (`KeyPartitionedMaterializer`), a commit becomes durable and readable *before* its bytes finish updating B-link pages!
   * How do reads see it without slowing down normal queries? First, `LogTailOverlay::needs_overlay(snap_ts)` checks `snap_ts > materialized_ts` in **1 atomic load**. If false, the overlay is skipped completely. If true, a **256-bit key filter** rejects untouched keys in **1 more load**; matching keys merge zero-copy straight from the immutable `"ACE1"` `CommitEnvelope` slab!
4. **Latch-Free Optimistic Page Reads (`seqlock_pool.rs`) + `Hints[16]` (`sieve_page.rs`):**
   * Every page read reads only the sequence word (`Acquire`), the specific `AtomicU64` words of the header/hints/slots/cell (`Relaxed`), an `Acquire` fence, and the sequence word again.
   * Hot hits under `SIEVE` (`sieve_touch`) check `visited` before writing — executing **0 cache-line writes** on hot pages.
5. **MVCC Visibility & `GraveyardIndex` Fast Skip (`undo_slab.rs`):**
   * Unversioned cells (`bit 14 == 0`) return immediately with zero version check.
   * Versioned cells follow the inline 8-byte `VersionHandle` into wait-free 8B-aligned `Box<[AtomicU64]>` undo segments (`ArcSwapOption<Segment>`) and check `CommitBatchHeader` (1 `AtomicU64` load).
   * Deleted tombstones live in `GraveyardIndex`; any snapshot with `snap_ts >= graveyard_max_ts` skips the graveyard in **1 atomic load**.
6. **Wait-Free Distributed Read Tiers:**
   * **Linearizable (`ReadIndex` + `ReadRounds`):** Concurrent leader reads share **1** quorum heartbeat round (`0` WAL writes).
   * **Read-Your-Writes (`query_session` + `SessionToken`):** Any follower parks event-driven on `EventBell` until `applied_index >= token.commit_index`, then serves locally.
   * **Zero-Leader-RTT Follower Read (`query_closed`):** Reads locally at the group's closed timestamp $T_{\text{closed}}$ with **0 network hops**.

---

## 2. How Amphora Manages Writes (End-to-End)

Write paths fail in two ways: **CPU serialization** (global locks/allocations starving multi-core writers) and **I/O serialization** (issuing 1 `fsync` per client instead of natural group commit). Amphora separates **execution**, **conflict resolution**, **durable logging**, and **tree materialization** so every stage runs at peak hardware speed.

```mermaid
flowchart TB
    W["Client Write\n(SQL Txn / Autocommit INSERT / Records CAS)"] --> Shape{"Classify TxShape\n(txn_policy.rs + hdcc_caracal.rs)"}

    Shape -->|"Commutative Delta\n(col = col +/- ?)"| Escrow["Escrow Fast Path\n1 AtomicI64 CAS on floor/ceil\n(0 row locks!)"]
    Shape -->|"Plain PG Autocommit INSERT\nwhile fsync in flight"| Coal["PG Autocommit Coalescer\nWaveKey batch -> 1 bulk_insert_rows\nIterative Savepoint Split on Error!"]
    Shape -->|"Hot One-Shot Batch\n(HotKeySketch triggered)"| LaneB["HDCC Lane B (Caracal + DelayPart)\nSplit cold keys (parallel) vs hot keys (L1 batch)"]
    Shape -->|"Interactive SQL / General Txn"| Arena["Worker TxnArena + CreditLease\n0 heap allocs; O(1) SavepointMark\nRowLock stripes / Bamboo / SSI / Oze"]

    Escrow --> Env
    Coal --> Env
    LaneB --> Env
    Arena --> Env

    Env["Encode & Hash ONCE -> CommitEnvelope ('ACE1' 48B header)\nXXH3-128 checksum + reusable EnvelopeSlabPool"]
    Env --> Resolve["Core-Pinned Sharded ResolverCluster\nSingle-shard = 1 hop; Multi-shard = atomic parallel\nIterative AVL IntervalArena + HlcClock (48b us | 16b seq)"]
    Resolve -->|"Conflict"| Repair{"MV3C Partial Repair?"}
    Repair -->|"Repairable suffix"| Trunc["Truncate TxnArena to SavepointMark[k]\nRe-execute ONLY invalidated statements!"]
    Repair -->|"True conflict / 40001"| Abort["Flip CommitBatchHeader = ABORTED\nReturn typed Serialization / Conflict"]
    Trunc --> Env

    Resolve -->|"Validated (commit_ts)"| Log["VirtualLog Durable Append\n• Local NVMe: AdaptiveWaveLaw (k=1 vs k=2 iff A > F)\n  + W3D-3b 1-Flush Barriered Confirm + NVMe FDP Stream 1\n• Replicated: HyperRaftLoglet (C4 overlay + W3D-1 pipeline\n  + Fate-Aware Fast Ack) | LazyOrderLoglet | FastPathLoglet"]
    Log --> Publish["O(1) Commit Visibility!\n1. Flip CommitBatchHeader = commit_ts (1 AtomicU64!)\n2. Index slab in LogTailOverlay (0 copies!)\n3. Reply OK + SessionToken to client!"]
    Publish --> AsyncMat["Off-Critical-Path KeyPartitionedMaterializer\n• Parallel per-key B-link page updates\n• Hot Resident Page Refresh (19.5x less WAL pread!)\n• DownstreamSinks: FastLanes Columnar, DBSP Views, Audit"]
```

### The Six Pillars of Amphora's Write Engine

1. **Zero-Allocation Execution Staging (`TxnArena` + `CreditLease`):**
   Every mutation buffers inside the worker's contiguous `TxnArena` slab, accounted against a thread-local `CreditLease` bucket (avoiding global `Budget` mutex contention on every row). Rolling back a savepoint or aborting simply rewinds a single `u32` cursor.
2. **PostgreSQL 19 Event-Driven Autocommit `INSERT` Coalescer (`crates/amphora/src/postgres/coalesce.rs`):**
   * If no `fsync` is currently running, an eligible autocommit `INSERT` dispatches **immediately with 0 µs timer delay**!
   * Concurrent plain `INSERT`s arriving *while* the disk is flushing coalesce automatically under a strict canonical **`WaveKey`** `(database_id, namespace_oid, relation_oid, target_columns, conflict_mode, effective_role, search_path, schema_version, foreign_keys_enabled)` and execute together in **one `Connection::bulk_insert_rows` + one single `fsync`**!
   * **What if 1 of 200 coalesced inserts violates a `UNIQUE` or `CHECK` constraint?** Amphora runs a **non-recursive iterative arrival-order savepoint binary split** — isolating the exact failing client(s) with their exact PostgreSQL 19 `SQLSTATE` (`23505`, `23514`, etc.) while committing every single valid client in strict arrival order! (`ON CONFLICT` fails closed out of the coalescer so cross-client `SQLSTATE 21000` can never leak.)
3. **Encode Once, Fan Out Zero-Copy (`CommitEnvelope`):**
   The 48-byte `"ACE1"` header + compact ops payload + XXH3 checksums are written once into an `EnvelopeSlabPool` slot and borrowed by the Resolver, `VirtualLog`, `LogTailOverlay`, Columnar store, Audit log, and DBSP views without copying or re-hashing.
4. **Core-Pinned Sharded Validation & O(1) Commit Flip (`resolver.rs`):**
   Core-pinned `ResolverShard`s validate read/write intervals in a lock-free iterative AVL `IntervalArena` (`MAX_AVL_STACK = 64`), assign a monotonic `HlcClock` timestamp `(48b physical_us | 16b logical)`, and publish up to 50,000+ rows atomically by flipping **one 128B-aligned `CommitBatchHeader` `AtomicU64`**.
5. **Replicated Leader Pipelining (`C4`, `W3D-1`, `W3D-3a`, `W3D-3b`):**
   * **C4 Read-Overlay Staging:** A leader stages a full batch of writes over an in-memory read overlay (one entry each) without waiting for prior entries to apply to disk.
   * **W3D-1 Pipelined Leader Batches:** Multiple leader commit waves stay in flight concurrently across the Raft log and transport (`advance_issued` / `on_persist`), bounded by `2 × BDP`.
   * **W3D-3a Natural Group Commit + Peer Busy-Time Carriage:** Concurrent writes naturally pack into the next Raft append wave while the previous wave flushes — zero artificial batching timers.
   * **W3D-3b 1-Flush Solo Frame Confirm:** Barrier-ordered solo frames complete with **1** `F_FULLFSYNC`/FUA/write-through flush instead of 2.
6. **Follower Write Fairness (Read Sets + Write Slots):**
   Followers validate disjoint-key writes optimistically via `replication/readsets.rs`; if a follower still loses a base race under heavy leader traffic, `database/slot.rs` automatically grants a learned, demand-driven **Write Slot** on the follower's next retry barrier so followers **never starve**.

---

## 3. The Fast-Path Atlas: When Each Fast Path Kicks In & Falls Back

Performance engineering without crisp invariants is guesswork. Below is **every single fast path in Amphora**, its **exact activation condition**, what it skips, and its **exact fallback/deopt condition** (every fallback is deterministic and preserves 100% correctness):

| # | Fast Path | Exact Trigger (When It Kicks In) | What It Skips / Saves | Exact Fallback / Deopt Condition |
|---|---|---|---|---|
| **1** | **Unversioned Leaf Cell Read** | Leaf cell `bit 14 == 0` (`FLAG_HAS_OLDER_VERSIONS` clear) | Skips `VersionHandle`, `UndoSlabBank`, and `CommitBatchHeader` completely | `bit 14 == 1` → follows 8B `VersionHandle` into lock-free `UndoSlabBank` |
| **2** | **`LogTailOverlay` 1-Load Skip** | `snap_ts <= materialized_ts` (1 atomic load) | Skips overlay merge completely (0 hash/map probes) | `snap_ts > materialized_ts` → checks 256-bit filter (1 load); merges only if bit set |
| **3** | **`GraveyardIndex` 1-Load Skip** | `snap_ts >= graveyard_max_ts` (1 `Acquire` load) | Never touches tombstone graveyard during primary scans | Old backup/analytical snapshot (`snap_ts < graveyard_max_ts`) → merges graveyard |
| **4** | **LeanStore `Hints[16]` + Prefix Compression** | Page kind `3`/`4` AND `KeyOrder::bytewise` (`BINARY`) | Narrows 160-slot search to ~10 slots in **1 cache line**; 4B integer `KeySlot.head` binary search | Non-bytewise collations (`NOCASE`/`RTRIM`) → stores full keys & uses exact SQL collation |
| **5** | **Zero-Write `SIEVE` Cache Hit** | `frame.visited.load(Relaxed) == true` | **0 cache-line writes** and 0 locks on hot buffer-pool hits | `visited == false` → 1 relaxed store `true`; miss → `SIEVE`/`S3-FIFO` scan |
| **6** | **Single-Probe `CoroBase` Direct Bypass** | `CoreCoroScheduler` has `runnable == 1` probe | Skips `prefetch_read` and coroutine dispatch completely (0 single-client tax!) | `runnable >= 2` → interleaves flat stackless `ProbeStep` machines across DRAM/NVMe stalls |
| **7** | **1-CAS Uncontended Row Lock (`row_locks.rs`)** | Fibonacci-hashed `AtomicU64` stripe is `0` | **1 CAS acquire, 1 CAS release, 0 mutexes, 0 allocs** | Contended stripe → FIFO `WaitNode` queue + publish-before-walk deadlock check |
| **8** | **Escrow Commutative Delta (`escrow_bamboo.rs`)** | `TxShape::CommutativeEscrow` (`col = col +/- ?` + bound check) & `ActionMask::legal_for` | **0 row locks, 0 write-write aborts** — 1 `AtomicI64` CAS on `floor`/`ceil` | Bound would violate (`floor - d < min`) or non-commutative read → waits / falls back to row lock |
| **9** | **Bamboo Early Lock Retirement** | Hot row `wait_queue_depth >= 1` AND `PolicyCostTelemetry` selects `BambooEarlyRetire` | Retires write lock *before* disk flush; next writer pipelines CPU work behind `fsync` | Predecessor aborts → cascade abort + O(1) `TxnArena` truncate & re-run |
| **10** | **HDCC Lane B (`Caracal` + `DelayPart`)** | `TxShape::OneShotKnownKeys` AND `HotKeySketch` conflict EWMA beats Lane A cost | Splits hot vs cold keys (L1-local batch, <1% aborts); defers conflicting subset $\le 1$ wave | Interactive multi-RTT SQL or cooled EWMA → stays in / returns to Lane A |
| **11** | **Single-Shard 1-Hop Resolver + Read-Only Bypass** | Read-only (`ValidationMode::None`) OR writes map to 1 `ResolverShard` | Read-only skips Resolver 100%; 1-shard skips cross-shard coordination | Multi-shard write → atomic parallel validation across touched shards |
| **12** | **PG Autocommit `INSERT` Coalescer** | Plain `INSERT` matching `WaveKey` arriving while commit flush is in flight | Packs $N$ concurrent client inserts into **1** `bulk_insert_rows` + **1** `fsync` (0 µs wait if idle!) | `ON CONFLICT`, explicit `BEGIN`, or schema mismatch → direct path; error → iterative savepoint binary split |
| **13** | **Tier-1 Copy-and-Patch JIT (`copy_patch.rs`)** | Ski-rental break-even: `cumulative_interp_ns >= measured_stitch_ns` on supported ISA + execmem allowed | Stitches native `aarch64`/`x86_64` stencils in `<50 µs` into W^X `CodeArena` | Overflow / div-by-zero / NaN / `ExecDenied` → deterministic Tier-0 deopt (exact PG/SQLite semantics!) |
| **14** | **Distributed Fast Paths (Cluster)** | (a) `Durability::Replicated(Fates)` with $\ge k$ unsuspected fates;<br>(b) `FastPathLoglet` unconflicted key;<br>(c) `Parallel Commits` `Staging`;<br>(d) `ClosedTimestamp` follower read | (a) Commits on first of held RAM quorum vs disk;<br>(b) **1 WAN RTT** leaderless commit;<br>(c) **1 RTT** cross-group 2PC;<br>(d) **0 leader RTT** follower read | (a) Peer suspected by `hyper-liveness` → instant fallback to durable disk quorum;<br>(b) Concurrent key conflict → 2-RTT `Accept`;<br>(c) Coordinator crash → O(1) Anchor recovery;<br>(d) Needs fresher than $T_{\text{closed}}$ → `SessionToken` / `ReadIndex` |

---

## 4. How Amphora Handles Agentic Traffic (Worked 10,000-Agent Scenario)

Autonomous AI agents are the **worst-case stress test ever invented for classical relational databases**. Unlike human web users clicking once every 10 seconds, a swarm of 10,000 LLM agents produces **six simultaneous pathology patterns**:

1. **Extreme hot-key skew:** 10,000 agents popping from **one** shared work queue, renewing leases, and decrementing **one** org-level token/dollar budget row.
2. **Speculative trial-and-error:** Agents want to try a schema migration, code refactor, or financial rebalance against live state, inspect the consequences, and throw away 90% of attempts without polluting production.
3. **Relentless polling storms:** Agents loop `SELECT * FROM tasks WHERE status = 'ready'` every 100 ms, burning 90% of DB CPU when zero rows changed.
4. **Massive bursty write telemetry:** Every tool call, reasoning trace, and audit event fires 100,000+ append-only events/sec.
5. **Leaky, erratic connection/cursor lifetimes:** Crashed or timed-out agent sandboxes leave open cursors, idle statements, and dangling snapshots.
6. **Mixed transactional + analytical + vector workloads:** The same agent runs interactive PostgreSQL ORM state transitions, atomic `Records` leases, and Polars/PyTorch zero-copy feature scans.

### Worked Walkthrough: How One Amphora Cluster Absorbs All Six Simultaneously

```mermaid
flowchart TB
    subgraph Agents ["10,000 Concurrent Autonomous Agents (Python No-GIL / TS / Rust)"]
        A1["Org Token Quota Updates\nUPDATE orgs SET tokens = tokens - $1"]
        A2["Global Task Queue Pops\nRecords CAS / One-Shot Claim"]
        A3["200 Parallel What-If Explorers\nasync with db.branch()"]
        A4["500 Reactive Watchers\nNo Polling!"]
        A5["1M ev/s Reasoning & Tool Traces\nTamper-Evident Audit"]
        A6["ML Feature & Eval Scans\nPolars / DuckDB / PyTorch"]
    end

    subgraph Defenses ["Purpose-Built Amphora Subsystems"]
        D1["Escrow Commutative Deltas\nAtomicI64 floor/ceil -> 500k ops/s\n0 row locks, 0 aborts!"]
        D2["HDCC Lane B + Caracal + DelayPart\nCold task payloads parallel across cores;\nHot queue head in L1 micro-batch!"]
        D3["<10 us O(1) CoW Branching\nSeparate speculative_budget + Cold Spill\n(Runaway agents NEVER stall main!)"]
        D4["Streaming DBSP + WakeBatcher\nO(|delta|) Z-Set push via EventBell\n500 completions -> 1 event-loop wake!"]
        D5["LazyOrderLoglet (LazyLog) +\nRFC 6962 Audit Merkle Tree\nUnordered shard ingest + tamper proofs"]
        D6["FastLanes / BtrBlocks Columnar +\nArrow C Stream (__arrow_c_stream__)\nTRUE zero-copy into Polars/PyTorch!"]
    end

    A1 --> D1
    A2 --> D2
    A3 --> D3
    A4 --> D4
    A5 --> D5
    A6 --> D6
```

**Why runaway agents can NEVER take down production (`main`):**
* **Budget Isolation (`branching.rs`):** Speculative agent branches draw strictly from `speculative_budget`, never `main_budget`. If 500 agents fork branches and write gigabytes of junk, cold leaf branches automatically spill to `BranchSpillSink` or evict oldest-lease branches — `main` never stalls for a microsecond!
* **Automatic Handle & Lease Reclamation (`handles.rs`):** Every Python/TS/Rust FFI handle carries an optional `idle_lease_ns` and 28-bit generation counter inside a bounded `HandleTable`. Abandoned agent cursors get reclaimed cleanly (`FfiErrorKind::Closed`) instead of leaking RAM or pinning MVCC garbage collection forever!
* **Zero Polling CPU Waste (`dbsp.rs` + `wake.rs`):** Replacing 500 polling loops with Streaming DBSP views + `Records::watch` eliminates 99% of wasted read CPU while dropping reaction latency from polling-interval seconds down to **`< 1 ms p99`**!
* **Zero Alloc / Zero Lock Telemetry:** Every admission refusal increments `amphora_daemon_connections_refused_total{reason}` and `amphora_daemon_memory_held_bytes{use}` lock-free so operators instantly see which agent subsystem hit its budget.

---

## 5. How Amphora Handles Misses and Faults (Every Layer)

Real databases spend their hardest engineering hours on what happens when things **miss** or **break**. Amphora handles misses and faults systematically at every single layer — with **zero panics (`CLAUDE.md §1`)**, **zero silent corruption**, and **zero thundering herds**:

```mermaid
flowchart TB
    L1["Layer 1: CPU L1/L2 Cache Miss"] -->|"Hints[16] narrows to 1 line;\nCoroBase prefetch_read + yield"| L2["Layer 2: Buffer-Pool Page Miss (Disk)"]
    L2 -->|"Reserve frame as Loading;\nDrop residency lock BEFORE I/O;\nCoalesce 50 readers onto 1 NVMe read!\nCoroBase parks on io_ring token"| L3["Layer 3: Storage / OS / Hardware Fault"]
    L3 -->|"fail_io() wakes parked probe cleanly;\nF_BARRIERFSYNC ENOTSUP -> fallback;\nBit-flip CRC -> Record::Uncertain"| L4["Layer 4: Concurrency / Execution Fault"]
    L4 -->|"Seqlock odd/mismatch -> ~15ns retry;\nMV3C partial suffix repair;\nRowLock publish-before-walk deadlock;\nCoalescer iterative savepoint split;\nJIT overflow -> Tier-0 deopt"| L5["Layer 5: Node / Network / Cluster Fault"]
    L5 -->|"Lifeguard + Flush Proofs + OwnProof;\nLate Homework RoundBudget;\nQuorum Patience + QuorumGuard;\nO(1) Anchor Recovery + Holding Fence"| Safe["Zero Panics · Zero Corruption · Typed Refusal"]
```

### Layer-by-Layer Miss & Fault Mechanics

#### Layer 1: CPU Cache Misses
* LeanStore `Hints[16]` packs 16 sampled key heads into **1 single 64-byte cache line** to cut intra-page binary search misses from 5–6 down to 1–2.
* When `runnable >= 2` probes are active on a core, `CoreCoroScheduler` issues hardware `prefetch_read` for the next B-link level and yields (~5 ns) so another probe executes while DRAM fetches the line.

#### Layer 2: Buffer-Pool Page Misses (Defeating the Cold-Page Thundering Herd!)
Suppose 50 concurrent threads request cold Page `P8892` from NVMe simultaneously:
1. Thread 1 misses the pool, acquires the short residency lock, selects a victim via **`CAR`** / **`SIEVE`** / **`S3-FIFO`** (scanning at most `2 × resident` frames — never spinning!), reserves the frame slot marked **`Loading`**, and **immediately drops the residency lock *before* issuing disk I/O!**
   * Unrelated cache hits and misses on all other pages proceed at 100% speed while NVMe reads `P8892`!
   * If the evictor encounters a dirty victim, it never blocks the scan — it emits `EvictDecision::KickDirtyWriteback` to flush asynchronously while selecting a clean frame.
   * If every frame in the pool is pinned across both passes, it refuses cleanly with `LimboError::MemoryBudget` / `LimboError::Busy` (never deadlocks or OOMs!).
2. Threads 2–50 arrive for `P8892`, see state **`Loading`**, and **park event-driven on `load_ready`** (or on a `CoroBase` ring token). **Only 1 NVMe read is issued — never 50!**
3. When the single NVMe read completes, `P8892` transitions to `Resident`, its sequence becomes even, and all 50 waiting threads wake together!

#### Layer 3: Disk, OS & Hardware I/O Faults
* **Async I/O Error (`CoroProbeBackend::fail_io`):** If `io_uring` or `CreateIoRing` returns an OS error (`EIO`, `ENOSPC`), `fail_io(ring_token)` releases the reserved frame cleanly, wakes every coalesced reader with `LimboError::Io` / `StorageFull`, and frees the coroutine slot.
* **Dynamic Barrier Capability Fallback (`W3D-3b`):** If a filesystem or container mount returns `ENOTSUP`/`EOPNOTSUPP`/`EINVAL` on `F_BARRIERFSYNC`, `hyper-log` transparently latches `Barrier::Unsupported` and falls back to the classic 2-flush path without failing a single write!
* **Silent Media Bit-Rot (`Record::Uncertain`):** Every `CommitEnvelope` and `hyper-log` frame carries XXH3 / CRC checksums. A post-acknowledgement bit-flip on NAND surfaces explicitly as `Record::Uncertain` (AGL+18 §3.3.3) / `FfiErrorKind::Corrupt` — never silently returning corrupted rows!
* **Executable Memory Blocked (`CodeArenaError::ExecDenied`):** If SELinux, hardened macOS runtime, or Windows Arbitrary Code Guard denies `mprotect(PROT_EXEC)`, Copy-and-Patch JIT stays transparently on Tier-0 safe Rust with zero errors!

#### Layer 4: Concurrency, Constraint & Execution Faults
* **Seqlock Torn Read:** Sequence odd or `s1 != s2` after `Acquire` fence → reader discards relaxed words and retries immediately (~15 ns).
* **Row-Lock Stripe Collision (`row_locks.rs`):** Two different keys hashing to the same Fibonacci stripe wait briefly, but on wakeup the waiter receives `Acquired::Free` if the holder only mutated a *different* row — zero false aborts!
* **Deadlock (`row_locks.rs`):** Publish-before-walk cycle detection guarantees simultaneous cycle-closers pick the **exact same youngest victim** (`SQLSTATE 40P01`).
* **Mid-Transaction Read Conflict (`mv3c_repair.rs`):** Truncates `TxnArena` in O(1) only to the earliest invalidated statement and repairs the suffix.
* **Coalesced Batch Constraint Error (`postgres/coalesce.rs`):** Iterative non-recursive savepoint binary split isolates the 1 offending client's exact PG 19 `SQLSTATE` while committing the other 199 clients cleanly.
* **JIT Arithmetic Overflow / Div0 / NaN (`copy_patch.rs`):** Deterministic Tier-0 deopt without overwriting inputs so PG `22003`/`22012` vs SQLite real/NULL rules execute identically.

#### Layer 5: Distributed Node, Disk & Network Faults
Covered exhaustively with worked traces and operator runbooks in **[DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md)**: Lifeguard (`OwnProof` + kernel receive stamps), Flush Proofs (wedged-disk detection), Late Homework (`RoundBudget` + `ProgressDeadline`), Quorum Patience, `QuorumGuard` (no `3 → 2` cliffs, `FrozenSystemic` eviction freeze), `Holding` reshard fences, and $O(1)$ Anchor Recovery!

---

## 6. How Amphora's Cost-Based Query Planner Works

Amphora's query planner (`crates/engine/translate/optimizer/`, fully documented with 30+ empirical decisions in `docs/design/planner.md`) is a modern **cost-based, statistics-driven, adaptive optimizer** that shares one unified core across both `SqliteDialect` and `PostgresDialect`.

```mermaid
flowchart TB
    AST["Parsed & Analyzed Query\n(PG 19 Flat LR / SQLite Parser)"] --> Rewrite["1. Algebraic Rewrites\n• Correlated Subquery Unnesting (Worklist PL.10)\n• Mirrored RIGHT JOIN -> LEFT JOIN\n• GLOB / LIKE Literal Prefix -> Index Range Bounds\n• Equivalence Classes & Implied Constraints"]
    Rewrite --> Stats["2. Statistics & Selectivity Engine\n• ANALYZE distinct counts + real table samples\n• Joint multi-column filter eval on sample (else backoff)\n• Closed range = 0.5% (no stats); Mackert-Lohman cache model\n• Degree-sequence upper bounds (pl11)"]
    Stats --> Access["3. Per-Table Access Path Enumeration\n• PK / Rowid / WITHOUT ROWID covering scans\n• Secondary Index Seek & Row-Value Range Seeks\n• Index Skip-Scan (when >= 18 rows per leading value!)\n• Ordered vs Unordered (Sort charged ONLY to unordered!)"]
    Access --> JoinSearch{"4. Two-Speed Join Search\n(Connected Subsets + Bushy Plans)"}
    JoinSearch -->|"Immediate Interactive Reply"| Fast["Fast Plan (Budgeted DP / Greedy)\n(Zero planning latency stall!)"]
    JoinSearch -->|"Background / Idle Worker"| Exact["Exact DP Bushy Search +\nHardware-Fitted Weights (pl7)\n+ Verified Held-Out Hints (g6s3)"]
    Fast --> Exec["5. Adaptive Runtime Execution\n• Custom -> Generic plan cache (pl12)\n• Runtime NLJ -> Hash Join switch past break-even (pl13)\n• Sized Build-Key Bloom Filters (qs5-9)\n• Live Star-Join Filter Ordering (qs5-18)\n• Live Row-Count Drift Re-Plan (pl9)"]
    Exact -.->|"Swap in better plan"| Exec
```

### Key Planner Mechanisms That Make Real Queries 100×–1,000× Faster

1. **Multi-Column Sample Selectivity + Degree-Sequence Upper Bounds (Decisions 20, 21, `pl11`):**
   Classical optimizers assume column independence (`P(city='Seattle' AND state='WA') = 0.01 × 0.02 = 0.0002` — wildly wrong by 50×!). `ANALYZE` stores distinct counts **plus a real row sample** of each table. When a query has multiple predicates on a table, Amphora evaluates them **together on the actual sample**, capturing real correlations directly — and guards every joined-subset estimate with **degree-sequence upper bounds** so pathological skew never triggers catastrophic nested loops!
2. **Closed-Range Selectivity = 0.5% (Decision 1):**
   Before this decision, `join_pk` (20 consecutive IDs joined to 4,000 owners) estimated an unindexed closed range as 32,000 rows, scanning all 4,000 owners and 200,000 index entries (`71 queries/sec`). Treating an unmeasured closed range as `0.5%` flipped the join order — jumping `join_pk` from **71 → 94,710 statements/sec (1,334× faster!)**.
3. **Index Skip-Scan (`>= 18` rows per leading value, Decision 4):**
   Suppose you have an index `(tenant_id, created_at)` and query `WHERE created_at >= '2026-12-01'` without mentioning `tenant_id`. If `ANALYZE` saw $\ge 18$ rows per distinct `tenant_id` (e.g., 20 tenants × 1,500 rows), Amphora **automatically skip-scans** the index: seeking to the first `tenant_id`, jumping directly to `created_at >= '2026-12-01'`, then executing `SeekGT` on `tenant_id` alone to leap straight to the next tenant!
4. **Mackert-Lohman Buffer-Aware Lookup Costing (Decisions 5 & 6):**
   Instead of pricing every index-to-table lookup as a cold random disk read, the planner reads `Pager::cached_page_capacity` at prepare time and applies Mackert & Lohman's finite-buffer equation to price true expected page fetches.
5. **Worklist-Driven Correlated Subquery Unnesting (Decision 22, PL.10):**
   Correlated subqueries (`WHERE x > (SELECT avg(y) FROM t2 WHERE t2.k = t1.k)`) are systematically torn apart into dependent joins via a flat iterative worklist (zero recursion!) — converting $O(N \times M)$ nested loops into single-pass hash/merge joins!
6. **Connected-Subset Bushy DP + Two-Speed Planning (`pl8-9`, `pl8-17`):**
   Enumerates connected join subsets (avoiding useless Cartesian products) including **bushy join trees** (`(A ⋈ B) ⋈ (C ⋈ D)`) and `LEFT JOIN`s inside bushy runs. To prevent planning latency from hurting short queries, Amphora runs a fast bounded plan immediately and lets an idle/background planner refine complex queries with exact DP + hardware-fitted weights (`pl7`) + held-out-verified plan hints (`g6s3`).
7. **Adaptive Runtime Execution (`pl13`, `qs5-9`, `pl12`, `pl9`):**
   * **Runtime Nested-Loop → Hash-Join Switch (`pl13`):** Monitors live row counts during execution; if the outer side overflows the learned break-even, switches mid-flight to a hash join and triggers re-planning!
   * **Sized Bloom Filters (`qs5-9`):** Hash joins construct a bounded Bloom filter sized to the build side's actual keys, discarding non-matching probe rows in L1 cache before probing the hash table.
   * **Custom → Generic Prepared Plans (`pl12`):** Executes custom parameter-specialized plans first (like PostgreSQL `plan_cache_mode = auto`), graduating to a shared generic plan only when its cost proves competitive.
   * **Inspect Any Plan:** Run `EXPLAIN QUERY PLAN FORMAT=JSON <sql>` to inspect exact access methods, estimated vs. actual row counts (Decision 12), and join order!

#### Worked Planner Example: 3-Table Join (`orders ⋈ customers ⋈ regions`)
```sql
SELECT r.name, SUM(o.amount)
FROM orders o
JOIN customers c ON o.cust_id = c.id
JOIN regions r   ON c.region_id = r.id
WHERE o.created_at BETWEEN '2026-12-01' AND '2026-12-02'
  AND r.code = 'us-west'
GROUP BY r.name;
```
1. **Selectivity:** `o.created_at BETWEEN ...` is a closed range (`0.5%` or exact `ANALYZE` sample fraction → ~500 rows out of 100,000); `r.code = 'us-west'` matches 1 of 10 regions (10% → 1 row).
2. **Connected Subsets:** DP avoids crossing `o × r` (no direct join edge!). It compares `(o ⋈ c) ⋈ r` vs. `(r ⋈ c) ⋈ o`:
   * Starting from `o` (500 rows via index range seek on `idx_orders_created`) → PK lookup into `c` (Mackert-Lohman predicts 98% buffer hit → 500 lookups, ~0 disk reads) → PK lookup into `r` (10 rows, 100% cached, filtered by `r.code = 'us-west'`) → Hash `GROUP BY` (Decision 7: 1 hash probe/row, zero sort!).
   * Starting from `r` (1 row) → `c` (50,000 customers in `us-west`) → 50,000 index probes into `orders` = 100× more work!
3. **Winning Plan:** `SEARCH orders USING idx_orders_created (created_at>? AND created_at<?) -> PK SEARCH customers (id=?) -> PK SEARCH regions (id=?) -> HASH GROUP BY`, promoted to Tier-1 Copy-and-Patch JIT once executed repeatedly!

---

## 7. Anatomy of a 4 KiB Page & Latch-Free B-Link Trees

Every table, secondary index, catalog, and `Records` namespace lives in sorted **4,096-byte (`PAGE_SIZE = 4096`) B-link tree pages** (`crates/engine/storage/versioned/page.rs` and `sieve_page.rs`).

### Why B-Link Trees (Lehman & Yao, 1981)?
Classic B+ trees hold parent + child latches during splits ("latch crabbing"), serializing 64-core trees near the root. A **B-link tree** adds two header fields — **`high` key** (exclusive upper fence) and **`right_sibling` pointer** — so readers stay 100% latch-free during splits:

* **Worked Split Trace:** Leaf `P10` (`["a", "m")`) splits into `P10` (`["a", "g")`, `high = "g"`, `right_sibling = P25`) and `P25` (`["g", "m")`, `high = "m"`). Even *before* the parent internal node learns about separator `"g"`, any reader looking for `"j"` arrives at `P10`, checks `"j" >= P10.high ("g")`, follows `right_sibling → P25`, and finds `"j"` with zero parent locks!

### Byte-for-Byte Page Layouts (`page.rs` vs. LeanStore `sieve_page.rs`)

#### Classic Versioned Page (`page.rs`, kinds `1` leaf / `2` inner, 24-byte header)
```text
Offset   Size   Field
─────────────────────────────────────────────────────────────────────────
0        1 B    kind: 1 = Leaf, 2 = Inner
1        1 B    level: 0 = Leaf, 1+ = Inner levels above leaf
2..4     2 B    cell_count (u16 LE)
4..6     2 B    cells_begin (u16 LE, downward-growing cells start)
6..8     2 B    high_cell (u16 LE offset of upper-bound key; 0 = none)
8..16    8 B    right_sibling (PageId u64 LE; 0 = rightmost page)
16..24   8 B    first_child (Inner page only: child for keys < slot[0].key)
─────────────────────────────────────────────────────────────────────────
Cell key_len (u16 LE):
  bits 0..13 (0x3FFF) -> key length in bytes (MAX_CELL = (4096-24)/4 - 2 = 1016 B)
  bit  14             -> FLAG_HAS_OLDER_VERSIONS (inline 8B VersionHandle follows)
  bit  15             -> FLAG_TOMBSTONE (logical delete)
```

#### LeanStore Slotted Page (`sieve_page.rs`, kinds `3` leaf / `4` inner, 104-byte header)
```text
0                                                                           4095
┌─────────────────────────────┬──────────────────┬────────────┬────────────────┐
│   LeanPageHeader (104 B)    │ KeySlot[0..N]    │ FREE SPACE │ Cells + Fences │
│  • kind (3=leaf, 4=inner)   │ (8 B each,       │            │ (grow DOWN     │
│  • prefix_len (LCP bytes)   │  sorted order,   │            │  from 4095)    │
│  • lower_fence / upper_fence│  grows UP)       │            │                │
│  • right_sibling (8 B)      │ ┌──────────────┐ │            │ [suffix_len:u16│
│  • hints[16]: [u32; 16]     │ │ head: u32 BE │ │            │  val_len: u16  │
│    (64 B = 1 CACHE LINE!)   │ │ offset: u16  │ │            │  suffix bytes  │
│                             │ │ len:    u16  │ │            │  value bytes]  │
└─────────────────────────────┴─┴──────────────┴─┴────────────┴────────────────┘
```

* **Worked Example (160 keys `"tenant:acme:orders:2026:0000"`..`"9999"`):**
  1. **LCP Prefix Truncation** strips the 24-byte shared fence prefix from every key on the page (2×–4× higher fanout, shorter tree height!).
  2. **`Hints[16]`** scans 16 evenly sampled 4-byte suffix heads in **1 single 64-byte cache line**, collapsing `[0..160]` straight to `[110..120]` (10 slots).
  3. **Inline `KeySlot.head`** compares 4-byte big-endian `u32` integers across those 10 slots (80 bytes = 1–2 adjacent lines), reaching exact slot `114` without touching any other cell payload!
  4. Under non-bytewise collations (`NOCASE`, `RTRIM`), the page automatically keeps whole keys and compares with the exact SQL collation.

---

## 8. Zero-Lock Buffer Pool: Boehm Seqlocks, `CAR`, `SIEVE` & `S3-FIFO`

In `crates/engine/storage/versioned/seqlock_pool.rs`, every resident 4 KiB page lives inside a 128-byte-aligned **`OptimisticFrame`** containing `[AtomicU64; 512]` and an odd/even `sequence: AtomicU64`. Storing the page as atomic words makes relaxed concurrent reads **100% free of data races and `unsafe`** (Boehm, MSPC 2012):

| Step | Reader (Core 12) | Writer (Core 3) | Cache-Line / Ordering Effect |
|---|---|---|---|
| 1 | `s1 = sequence.load(Acquire)` → `42` (even) | *(idle)* | Shared (`S`) cache line — **0 writes!** |
| 2 | Loads **only** the ~6 `AtomicU64` words of `hints` + `KeySlot` + target cell (`Relaxed`) | Sets `sequence = 43` (`Release`, **ODD!**), mutates words (`Relaxed`), `fence(Release)`, sets `sequence = 44` (`Release`, **EVEN!**) | Torn words are 100% legal in Rust's memory model because every load is atomic |
| 3 | `fence(Ordering::Acquire)` | *(done)* | Orders all step-2 word loads strictly before step-4 check |
| 4 | `s2 = sequence.load(Relaxed)` → `44 != 42`! | — | **Torn read caught deterministically!** Retries (~15 ns) and succeeds cleanly with `s1 == s2 == 44` |

Frames live in doubling `OnceLock` segments faulted in whole on creation (never `mmap`/`munmap`/`madvise` in steady state). Eviction runs **`CAR`** (`seqlock_pool.rs`) or live-switchable **`SIEVE` / `S3-FIFO`** (`sieve_page.rs`):
* **`SIEVE` Worked Trace (`[Head → E, D, C, B, A ← Tail]`):** Hot hit on `C` reads `C.visited == true` → **0 writes!** On miss for `F`, `hand` clears `A.visited` (`1 → 0`, leaving `A` in place with 0 list splicing!), advances to `B` (`visited == 0`), evicts `B`, and inserts `F` at `Head` (`visited = 0`). One-hit-wonder scans die on their first sweep while hot B-tree roots stay resident!
* **`S3-FIFO`:** Routes new arrivals through a 10% Small FIFO; only re-hit pages promote to the 90% Main FIFO, while evicted Small-FIFO pages leave metadata in a Ghost Ring so returning working-set pages jump straight to Main FIFO.

---

## 9. MVCC Internals: 8-Byte `VersionHandle`, `UndoSlabBank` & `GraveyardIndex`

When an older snapshot is open and a row mutates, bit 14 (`FLAG_HAS_OLDER_VERSIONS`) activates an inline **8-byte `VersionHandle`** inside the leaf cell (`undo_slab.rs`):

```text
VersionHandle (u64 — 0 = VersionHandle::NONE)
┌─────────────────┬─────────────────────────┬───────────────────────────────────┐
│ worker_id (12b) │   segment_id (20b)      │         byte_offset (32b)         │
│  (0..4,095)     │    (0..1,048,575)       │         (0..4 GiB / seg)          │
└─────────────────┴─────────────────────────┴───────────────────────────────────┘
```

* Active segments inside each worker's **`UndoSlabBank`** store 8-byte-aligned `Box<[AtomicU64]>` words published via `ArcSwapOption<Segment>` so the worker appends new deltas at higher 8-byte-aligned offsets while 63 other cores decode older deltas concurrently with **0 reader locks, 0 `Vec<u8>` clones, and 0 `unsafe`**.
* **Worked Timeline (`acct:1` starts at `ts=10, val=100`):**
  1. Snapshot reader `R1` pins `snap_ts = 15` in its 128B `WorkerSlot`.
  2. `T1` (`commit_ts = 20`) appends `U1 = {ts:10, val:100, prev:NONE}` to Worker 1's slab, updates leaf to `(val=150, handle=U1)`, and flips `CommitBatchHeader[T1] = 20`.
  3. `T2` (`commit_ts = 30`) appends `U2 = {ts:20, val:150, prev:U1}`, updates leaf to `(val=220, handle=U2)`, and flips `CommitBatchHeader[T2] = 30`.
  4. `R1` reads `acct:1` → sees `30 > 15` → follows `U2 (20 > 15)` → follows `U1 (10 <= 15)` → returns `100` lock-free!
* **Steam Interval GC & `GraveyardIndex`:** Steam drops any intermediate version whose `[born_ts, dead_ts)` interval straddles no active `WorkerSlot` snapshot. Logical tombstones move out of hot B-link leaves into `GraveyardIndex`, skipped in 1 `Acquire` load whenever `snap_ts >= graveyard_max_ts`.

---

## 10. Hiding DRAM & NVMe Stalls: `CoroBase` & Registered I/O Rings / FDP

* **`CoreCoroScheduler` (`coro_sched.rs`):** Packs B-link descents as flat stackless `ProbeStep` enums in a pre-allocated slot table. When `runnable >= 2`, each probe calls `prefetch_read` for the next B-link frame and yields (~5 ns) so 3–8 probes overlap their 90 ns DRAM misses on one core (3×+ higher throughput!). When `runnable == 1`, it bypasses prefetch & dispatch completely for zero single-client latency overhead!
* **Registered I/O Rings & NVMe FDP (`io_ring.rs`):** Buffer slabs register once (`io_uring` `IORING_REGISTER_BUFFERS` on Linux; `CreateIoRing` on Windows). Write paths tag NVMe 2.0 TP4146 Flexible Data Placement streams (`WriteStreamHint`: `1 = VirtualLogAppend`, `2 = BufferSpill`, `3 = CheckpointImage`) so short-lived WAL writes never share SSD erase blocks with cold checkpoint images.

---

## 11. Concurrency Control Internals — Six Complete Worked Traces

Every SQL dialect and `Records` mode lowers into an **8-byte `Copy` `TxnPolicy`** (`txn_policy.rs`) passed in a register (`SnapshotMode`, `ValidationMode`, `ContentionMode`), while `PolicyCostTelemetry` (`adaptive_cc.rs`) measures live nanoseconds/committed-txn across Polyjuice's 5 `CcAction`s gated by `ActionMask::legal_for(policy, shape)`.

### Trace 1: Fibonacci-Striped 1-Word Row Locks & Deadlock Detection (`row_locks.rs`)
* Each lock stripe is ONE `AtomicU64` word `[reheld | waiters | holds | holder + 1]`, indexed by `RowKey`'s Knuth Fibonacci hash.
* **Uncontended:** Acquire = **1 CAS**, Release = **1 CAS** (`0` mutexes, `0` allocs).
* **Contended + Deadlock:** `T1` (`begun=100`) holds Row `A`, wants Row `B`; `T2` (`begun=105`) holds Row `B`, wants Row `A`. Each waiter **publishes its wait-for edge into `WaitGraph` BEFORE walking** iteratively from the holder. Even if both park on the exact same nanosecond, at least one sees the cycle `T1 → T2 → T1` and both deterministically pick the **youngest** transaction (`T2`, `begun=105`) as the `SQLSTATE 40P01` deadlock victim!

### Trace 2: Escrow Commutative Deltas (`escrow_bamboo.rs`, O'Neil 1986)
Inventory row `sku=42` has `stock = 100` (`CHECK (stock >= 0)`). `EscrowSlot { floor, ceil }` starts at `(100, 100)`:

| Step | Concurrent Transaction | `floor` (worst-case min) | `ceil` (worst-case max) | Outcome |
|---|---|---|---|---|
| 1 | `T1`: `stock = stock - 30` (`100 - 30 >= 0`) | **`70`** | `100` | Admitted lock-free (1 CAS)! |
| 2 | `T2`: `stock = stock - 40` (`70 - 40 >= 0`) | **`30`** | `100` | Admitted concurrently with `T1`! |
| 3 | `T3`: `stock = stock + 25` | `30` | **`125`** | Admitted concurrently (raises `ceil` only!) |
| 4 | `T4`: `stock = stock - 60` (`30 - 60 = -30 < 0`!) | `30` | `125` | Safely refused/waits (cannot rely on uncommitted `T3`!) |
| 5 | `T1` commits `-30`, `T3` commits `+25`, `T2` aborts `-40` | **`95`** | **`95`** | Final `stock = 95`, **0 row locks, 0 spurious aborts!** |

### Trace 3: Bamboo Early Lock Retirement (`escrow_bamboo.rs`, SIGMOD 2021)
`T1` updates hot row `id=1` (`500 → 600`) while `T2` waits (`wait_queue_depth >= 1`). Instead of holding the write lock through `T1`'s 2,500 µs NVMe flush, `T1` **retires the lock early** with commit-dependency edge `T1 → T2` and passes buffered value `600` to `T2`. `T2` runs its SQL (`600 → 650`) *in parallel* with `T1`'s disk flush, holding its client reply strictly until `T1` is durable. If `T1` aborts, `T2` receives a cascade abort, truncates its `TxnArena` in O(1), and transparently re-runs from `500 → 550`!

### Trace 4: Write Skew, PostgreSQL SSI (`ssi_raw.rs`) & `Oze` MVSG (`oze_mvsg.rs`)
Two on-call doctors (`Alice`, `Bob`) both query `count(*) WHERE on_call = true` (`= 2`) at `snap_ts = 10` and update disjoint rows (`Alice = false`, `Bob = false`). Snapshot Isolation allows both (0 doctors left!).
* **SSI** tracks SIREAD predicate locks and detects the dangerous structure `T1 --rw--> T2 --rw--> T1`, aborting `T2` with `SQLSTATE 40001`.
* **Oze MVSG (PVLDB 2025):** When long-running bulk updaters suffer SSI *false positives* (two consecutive `rw` edges `T1 --rw--> T2 --rw--> T3` with *no actual cycle*), Amphora promotes them to a bounded, flat iterative-cycle-checked multi-version serialization graph so cycle-free bulk updaters commit cleanly!

### Trace 5: `MV3C` Statement-Level Partial Repair (`mv3c_repair.rs`, SIGMOD 2017)
Statement #9 of a 10-statement batch collides on `k_hot`. Instead of discarding statements #1–#8, the Sharded Resolver returns witness `k_hot`; Amphora truncates `TxnArena` in O(1) back to `SavepointMark[9]` and re-executes **only** statements #9–#10 with zero allocations!

### Trace 6: HDCC + Caracal Split-on-Demand + `DelayPart` (`hdcc_caracal.rs`, `adaptive_cc.rs`)
100 one-shot commits touch `{cold_i, hot_head}`. `HotKeySketch` flips `hot_head` to Lane B: Caracal splits cold pieces across all cores in parallel while executing `hot_head` in one L1-local micro-batch (**0 cache bounces, <1% aborts**). If 4 of 64 batch items still conflict, **`DelayPart` (SIGMOD 2025)** runs the 60 non-conflicting items immediately and defers those 4 by **at most 1 wave**, pinning them to the head of the next wave (starvation-free!).

---

## 12. WAL, The $A > F$ Queueing Law, Barriered 1-Flush Durability & Recovery

1. **Closed-Form Single-Handle `fsync` Queueing Law (`AdaptiveWaveLaw`):**
   * Unsplit coalescing (`k = 1`) cycle time = $A + F$. Double-buffering (`k = 2`) cycle time = $\max(A, 2F)$.
   * **Double-buffering wins if and only if $A > F$!**
   * *Numeric example:* On macOS `F_FULLFSYNC` ($A = 0.8\text{ ms}, F = 3.2\text{ ms}$), `k = 1` takes `4.0 ms` vs `k = 2` taking `6.4 ms` (**1.6× faster** by coalescing!). On large NVMe batches ($A = 4.5\text{ ms}, F = 1.5\text{ ms}$), `k = 2` takes `4.5 ms` vs `6.0 ms` (**1.33× faster** by overlapping CPU with flush!). Amphora fits a 2-point affine backlog model $T(q) = d_1 + \frac{d_m - d_1}{n_m - 1}(q - 1)$ live and switches dynamically with zero magic constants.
2. **W3D-3b Barrier-Ordered 1-Flush Solo Confirm (`hyper-log`):**
   Writes `frame S` + `record S (confirms = S-1)` → issues lightweight ordering barrier (`F_BARRIERFSYNC` on macOS, FUA on Linux, paired `ReOpenFile(FILE_FLAG_WRITE_THROUGH)` on Windows) → writes `confirm S` → issues **1 single `sync_data()`** → *only after `Ok(())`* publishes completion and acknowledges the client! Verified in `hyper-sim`'s ordered-epoch crash model across real 512-byte sectors so `confirm S` can **never** survive a power cut unless every sector of `frame S` survived.
3. **Hot Resident Page Refresh:** Refreshing resident dirty pages in place on commit cut WAL `pread` CPU overhead **19.5×** (`56.1% → 2.88%`). Non-blocking background checkpointing runs off the commit path bounded by `database_log_limit_bytes`.

---

## 13. SQL Execution: Flat-Loop PG 19 Parser, VDBE & `<50 µs` Copy-and-Patch JIT

* **Flat-Loop PostgreSQL 19.0 Parser (`crates/pg-parser`):** Official PG 19 grammar compiled into flat shift/reduce LR tables (`gram_tables.rs`, `scan_tables.rs`) on a bounded heap stack — zero recursion, zero stack overflow on 10,000 nested expressions, verified differentially against `vendor/postgres` (`crates/pg-oracle`). `NUMERIC` lowers into an ascending binary key with trailing zeros folded into the exponent (`1.0 == 1.00`, `-Infinity < finite < +Infinity < NaN`).
* **Tier-0 VDBE + Tier-1 Copy-and-Patch JIT (`copy_patch.rs`, `jit_mem.rs`):**
  1. Queries start instantly on safe-Rust vectorized Tier-0 VDBE (`0 µs` compile).
  2. Past the ski-rental break-even (`cumulative_interp_ns >= measured_stitch_ns`), Tier 1 `memcpy`s pre-assembled `StencilMeta` templates into an OS-page-aligned W^X **`CodeArena`** slot (`jit_mem.rs` — the *only* `unsafe` file in Tier 1!) and patches `PatchHole`s (`A64Imm16`, `A64Imm64`, `A64Cond`, `X64Imm32`, `X64Imm64`, `X64Cond`) in **`<50 µs`** with zero heap allocations!
  3. Protected by `EpochSlotGuard` + per-slot monotonic generations; any integer overflow, div-by-zero, or NaN triggers a clean deterministic Tier-0 deopt without mutating inputs, keeping PostgreSQL `22003`/`22012` vs SQLite real/NULL semantics 100% exact!

---

## 14. Columnar HTAP (`FastLanes`/`BtrBlocks`/`FSST`), CoW Branching, DBSP & RFC 6962 Audit

1. **`FastLanes` 1,024-Bit Safe Auto-SIMD (`crates/columnar/src/pack.rs`):** Transposes every 1,024-value vector into **16 lanes × 64 rows** (`&[u64; 16]`) or **32 lanes × 32 rows** (`&[u32; 32]`), eliminating serial delta dependencies and inner-loop bounds checks so LLVM auto-vectorizes across AVX2, AVX-512, and Apple Silicon NEON in 100% safe Rust (>40B ints/sec/core!).
2. **`BtrBlocks` Flat Cascade & `FSST` (`cascade.rs`, `fsst.rs`):** Non-recursive sample-driven cascade choosing across `One`, `Rle`, `Dict`, `Delta`, `Packed`, `Decimal`, `Fsst`, and `Raw`. `FSST` builds a 255-symbol 1-to-8B string table (`0xFF` literal escape) enabling random-access single-string decompression in nanoseconds!
3. **`<10 µs` O(1) CoW Branching (`branching.rs`):** Allocates 1 `BranchDescriptor` + empty `BranchOverlay` (`0` base bytes copied, up to `MAX_BRANCH_DEPTH = 255` walked iteratively over `CHAIN_CAP = 256` with zero recursion). Isolated `speculative_budget` + cold spill frames (`ROLE_WRITE/READ/READ_RANGE/BASE`) guarantee speculative branches never stall `main`; atomic merges validate against the Sharded Resolver at `fork_ts`!
4. **Streaming `DBSP` Z-Set Algebra (`incremental/dbsp.rs`):** Represents changes as signed-weight Z-sets (`+1` insert, `-1` delete) using zero-alloc `BorrowedVal<'a>`, streaming XXH3-128, and reusable `ZSetDeltaSlab`. Incremental joins evaluate $\Delta(A \bowtie B) = (\Delta A \bowtie B) + (A \bowtie \Delta B) + (\Delta A \bowtie \Delta B)$ in $O(|\Delta|)$ — updating a 10M-row join + `GROUP BY SUM` in `<1 ms` by touching **1 row**!
5. **RFC 6962 Cryptographic Audit Log (`crates/amphora/src/audit.rs`):** Stores head `b"h"`, events `b"e" || idx_be`, and write-once perfect subtrees `b"n" || level || idx_be` directly in `Records`, verifying per-read inclusion proofs (`Tamper::Leaf`, `Tamper::Inclusion`) and cross-time `Checkpoint` consistency proofs (`Tamper::RolledBack`, `Tamper::Inconsistent`).

---

## 15. Master Atlas of Key Data Structures & Algorithms

| Subsystem | Key Data Structure / Algorithm | Time / Space Profile | Concurrency & Allocation Model | Source Path |
|---|---|---|---|---|
| **B-Link Storage** | Lehman-Yao B-Link Tree + LeanStore Slotted Pages (`Hints[16]`, LCP Prefix Truncation, `KeySlot.head`) | $O(\log_B N)$ search; 1 cache line narrows 160 slots → ~10 | 100% latch-free readers across splits; 0 allocs | `crates/engine/storage/versioned/{page,sieve_page}.rs` |
| **Buffer Pool** | Boehm Atomic-Word Seqlock (`OptimisticFrame` `[AtomicU64; 512]`) + Doubling `OnceLock` Slabs | $O(1)$ frame lookup; ~15 ns torn-read retry | **0 shared writes on read hit**, 0 `unsafe`, 0 steady-state `mmap`/`madvise` | `crates/engine/storage/versioned/seqlock_pool.rs` |
| **Page Eviction** | **`CAR`** (FAST 2004), **`SIEVE`** (NSDI 2024) & **`S3-FIFO`** (SOSP 2023) in flat index-linked `EvictionRing` | $O(1)$ amortized evict (bounded $\le 2N$ scan) | 0 lock / 0 write on hot `sieve_touch`; async `KickDirtyWriteback` | `crates/engine/storage/versioned/{seqlock_pool,sieve_page}.rs` |
| **Reader Checkout** | `ReadCheckout::Slots` (`#[repr(align(128))] Slot<R>`) | $O(1)$ local slot acquire | 0 cross-core cache-line bouncing across 32–256 readers | `crates/amphora/src/store/checkout.rs` |
| **Epoch & GC** | `WorkerTable` 128B `WorkerSlot` + `publish_stable` Asymmetric `SeqCst` Barrier + `TreeTable` (`OnceLock` buckets) | $O(1)$ enter/exit; $O(W)$ async GC watermark | 0 locks, 0 `Arc::clone`, provably safe Steam intervals | `crates/engine/storage/versioned/epoch_slots.rs` |
| **MVCC History** | Inline 8B `VersionHandle (12b|20b|32b)` + `UndoSlabBank` (`Box<[AtomicU64]>`, `ArcSwapOption`) + `GraveyardIndex` + O(segments) & Steam GC | $O(1)$ unversioned cell; 1-load graveyard skip | Wait-free concurrent append + read; 0 `unsafe`, 0 `Vec` clones | `crates/engine/storage/versioned/undo_slab.rs` |
| **Stall Hiding** | `CoreCoroScheduler` Flat Stackless `ProbeStep` Coroutines + `io_uring`/`CreateIoRing` + NVMe FDP (`WriteStreamHint`) | Hides 60%+ DRAM/NVMe stalls (3× MLP) | Pre-allocated fixed slot table; single-probe 0-overhead bypass | `crates/engine/storage/versioned/{coro_sched,io_ring}.rs` |
| **Txn Memory** | Contiguous `TxnArena` + `SavepointMark` + Thread-Local `CreditLease` + 48B `"ACE1"` `CommitEnvelope` | $O(1)$ savepoint/abort; 1 encode+hash per txn | 0 steady-state heap allocs; CAS refill only on empty bucket | `crates/engine/storage/versioned/{txn_arena,credit_lease,commit_envelope}.rs` |
| **Validation & Commit** | Core-Pinned `ResolverShard` + Iterative AVL `IntervalArena` (`MAX_AVL_STACK=64`) + `HlcClock (48b|16b)` + 128B `CommitBatchHeader` + Safe Vyukov `BoundedMpscRing` + `HotKeySketch` + `EventBell` | $O(\log K)$ interval check; **$O(1)$ 1-word batch commit** | Single-owner 0-mutex shard; 0 recursion; 0 polling | `crates/engine/storage/versioned/resolver.rs` |
| **Log-Tail Reads** | `LogTailOverlay` (256-bit key filter + zero-copy `"ACE1"` slab views) + `KeyPartitionedMaterializer` | 1 atomic load bypass; parallel per-key apply | 0 byte copies; strict common-prefix `materialized_ts` | `crates/engine/storage/versioned/log_overlay.rs` |
| **Row Locking** | Knuth Fibonacci-Hashed 1-Word `AtomicU64` Stripes + Pre-Allocated FIFO `WaitNode` + Publish-Before-Walk Iterative `WaitGraph` | 1 CAS uncontended; deterministic youngest victim | 0 allocs/mutexes uncontended; `Acquired::Free` immune to hash collision | `crates/engine/storage/versioned/row_locks.rs` |
| **Skew & Contention** | **Escrow** (`AtomicI64` `floor`/`ceil`), **Bamboo** Early Lock Retirement, **PG SSI** (`SIREAD`), **`Oze`** MVSG, **`MV3C`** Suffix Repair, **HDCC + Caracal + `DelayPart`**, Polyjuice `PolicyCostTelemetry` | $O(1)$ Escrow; $O(|\text{suffix}|)$ repair; <1% hot-key aborts | Strictly gated by 8B `TxnPolicy` + `ActionMask::legal_for` | `crates/engine/storage/versioned/{escrow_bamboo,ssi_raw,oze_mvsg,mv3c_repair,hdcc_caracal,adaptive_cc,txn_policy}.rs` |
| **Write Coalescing** | `AdaptiveWaveLaw` (2-point affine $A > F$) + PG Autocommit `Coalescer` (strict `WaveKey` + Iterative Savepoint Binary Split) + W3D-3b Barriered 1-Flush Confirm | 1 `fsync` per cohort / 1 flush per solo frame | 0 timer sleeps; non-recursive error isolation | `crates/amphora/src/{store.rs,postgres/coalesce.rs}` · `vendor/hyper-raft/crates/hyper-log` |
| **Parser & Planner** | Flat-Loop LR PG 19 Parser + Connected-Subset Bushy DP / Greedy + `ANALYZE` Sample & Degree Bounds + Mackert-Lohman Cache Cost + Index Skip-Scan + Worklist Unnesting + Adaptive NLJ→Hash + Sized Bloom Filters | Zero stack overflow; 2-speed non-blocking planning | Bounded heap stacks; live drift re-plan & held-out verified hints | `crates/pg-parser` · `crates/engine/translate/optimizer/` |
| **Execution / JIT** | Vectorized VDBE + `<50 µs` Copy-and-Patch `StencilMeta` Stitcher + OS-Page W^X `CodeArena` (`EpochSlotGuard`) | `<50 µs` compile; 0 allocs/stitch | Ski-rental gated; deterministic Tier-0 deopt on overflow/div0/NaN | `crates/engine/vdbe/{copy_patch,jit_mem}.rs` |
| **Columnar HTAP** | `FastLanes` 1,024-Bit Interleaved Transpose (`16×64` / `32×32`) + Flat `BtrBlocks` Cascade + `FSST` 255-Symbol String Codec | >40B ints/s/core safe auto-SIMD; 3×–5× smaller RAM | 100% safe Rust, zero recursion; zero-copy Arrow C Stream | `crates/columnar/src/{pack,cascade,fsst}.rs` · `crates/amphora-ffi/src/arrow_c.rs` |
| **Branching & DBSP** | O(1) `BranchDescriptor`/`BranchOverlay` (`CHAIN_CAP=256`, `speculative_budget` spill) + Streaming XXH3-128 `ZSetDeltaSlab` DBSP Circuits | `<10 µs` fork; $O(|\Delta|)$ view update (`<1 ms p99`) | Zero base copies; zero recursion; 0 allocs/row steady state | `crates/engine/storage/versioned/branching.rs` · `crates/engine/incremental/dbsp.rs` |
| **Consensus & Liveness** | Sans-IO `hyper-raft` (Pre-Vote, Check-Quorum, Joint Consensus, `Ahead`, Fast Track) + **Lifeguard / NFD-E / Flush Proofs / `OwnProof`** + **Late Homework `RoundBudget`/`ProgressDeadline`** + **Quorum Patience** + **`QuorumGuard`** (Scaled GCRA) + **Write Slots** | $O(\text{nodes})$ liveness; joint unavailability minimization $U(\eta,\alpha,W)$ | Pure sans-IO, deterministic by seed (`hyper-sim`), 0 hot allocs | `vendor/hyper-raft/crates/{hyper-raft,hyper-liveness,hyper-timing,hyper-durable}` |
| **Scale-Out & XGroup** | FNV-1a+`fmix64` Fenced Resharding (`Holding`) + **Adjudicator Parallel Commits** (Wound-Wait, $O(1)$ Anchor Recovery, Presumed Abort) + **Detock** Flat Iterative Tarjan SCC + **`LazyLog`** + **`Autobahn`/`Accord`** | 1-RTT WAN/XGroup; $O(\text{in-flight})$ recovery to 1M groups | 0 recursion; 0 global O(G) coordinator scans | `crates/amphora/src/{reshard,xgroup,replication}/` |
| **FFI & Audit** | 28-Bit Retiring `HandleTable` + 3-Slab `FfiRowBatch` + `WakeBatcher` (`AtomicU64` bitmap) + RFC 6962 Merkle Tree Audit Log | 1 FFI crossing/batch; $N$ wakes → 1; $O(\log N)$ inclusion/consistency proof | 0 panics/unwinds across FFI; tamper-evident on every read | `crates/amphora-ffi/src/*` · `crates/amphora/src/audit.rs` |
