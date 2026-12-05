# Deep Dive 02: The $A > F$ Queueing Law, 1-Flush Barriered WALs, and Adaptive Concurrency

> **Engineering Monograph · Amphora Write Engine, Durability Physics & Concurrency Control**  
> *Why naive double-buffering loses 38% throughput on Apple Silicon `F_FULLFSYNC`, how barrier-ordered solo WAL frames cut flushes in half without risking torn sectors, how a 15-line pure Rust function unifies PostgreSQL `READ COMMITTED` EvalPlanQual with SQLite and `Records`, and how Escrow, Bamboo, SSI/Oze, MV3C, HDCC, and iterative savepoint binary splitting keep writes flying under extreme contention.*
>
> **Series Navigation:** [01 Zero-Lock Storage & Memory Physics](01-zero-lock-storage-and-memory-physics.md) · **02 Writes, Concurrency & The `fsync` Law** (you are here) · [03 Planner, Copy-and-Patch JIT & `FastLanes`](03-query-planner-copy-and-patch-and-fastlanes.md) · [04 Raft, Lifeguard, Late Homework & Scale](04-raft-lifeguard-late-homework-and-scale.md)

---

## 1. The Single-Handle `fsync` Queueing Law ($A > F$)

Most database engineers assume that **double-buffering (pipelining)** commits — applying wave 2 on CPU while wave 1 flushes to NVMe — is *always* faster than coalescing all queued commits into one big wave.

We believed that too — until we proved mathematically (and verified empirically on real NVMe + macOS APFS `F_FULLFSYNC` drives) that **pipelining actively destroys throughput whenever your disk flush exceeds your CPU apply time**.

### The Exact Closed-Form Derivation

Suppose $N$ concurrent commits are queued behind one WAL file handle. Let:
- $A$ = total CPU time to apply all $N$ commits in memory,
- $F$ = duration of one durable disk flush (`F_FULLFSYNC` / `fdatasync` / `FlushFileBuffers`).

Compare the two scheduling policies over the same $N$ commits:
1. **Unsplit Coalescing ($k = 1$):** Apply all $N$ commits in one cohort, then issue **1** flush.
   $$\text{Cycle}_{k=1} = A + F \implies \text{Throughput}_{k=1} = \frac{N}{A + F}$$
2. **Double-Buffering ($k = 2$):** Split into two waves of $N/2$ commits (apply time $A/2$ each) so Wave 2 applies on CPU *while* Wave 1 flushes on disk, then Wave 2 flushes.
   $$\text{Cycle}_{k=2} = \max(A,\; 2F) \implies \text{Throughput}_{k=2} = \frac{N}{\max(A,\; 2F)}$$

Solve $\text{Cycle}_{k=2} < \text{Cycle}_{k=1}$:

$$\max(A,\; 2F) < A + F \iff (A < A + F \;\land\; 2F < A + F) \iff \mathbf{A > F}$$

Look at what that single inequality means on real production hardware:

| Hardware Regime | Cohort Apply ($A$) | Flush Time ($F$) | Unsplit ($k=1$: $A+F$) | Double-Buffer ($k=2$: $\max(A,2F)$) | Winner & Magnitude |
|---|---|---|---|---|---|
| **macOS Apple Silicon `F_FULLFSYNC` (OLTP small commits)** | `0.8 ms` | `3.2 ms` | **`4.0 ms`** | `6.4 ms` (2 serial flushes!) | **`k=1` wins by 1.60×!** (Naive `k=2` loses 38% throughput!) |
| **Linux NVMe `fdatasync` (heavy batch / multi-index write)** | `4.5 ms` | `1.5 ms` | `6.0 ms` | **`4.5 ms`** (CPU hides flush!) | **`k=2` wins by 1.33×!** |
| **Crossover boundary** | `2.0 ms` | `2.0 ms` | `4.0 ms` | `4.0 ms` | Exact indifference point ($A = F$) |

**How Amphora implements this with zero magic constants (`AdaptiveWaveLaw`):**
Instead of picking a static wave count or a `wal_writer_delay` sleep timer (which adds artificial latency when a single writer is idle!), Amphora fits a **2-point affine backlog predictor** directly from observed solo ($d_1$) and multi-commit ($d_m$ at cohort size $n_m$) apply durations:

$$T(q) = d_1 + \frac{d_m - d_1}{n_m - 1}(q - 1)$$

For any live queue depth $q$, Amphora evaluates $T(q)$ against its live measured flush latency $F$ and splits into $k = 2$ waves **if and only if $T(q) > F$**. Zero sleep timers, zero config knobs, optimal across a 2-core Raspberry Pi SD card and a 256-core PCIe Gen5 NVMe server alike!

---

## 2. Cutting Solo WAL Flushes in Half Without Risking Torn Sectors (W3D-3b)

For a single solo client writing one transaction at a time, group commit has nothing to coalesce. Every microsecond of latency is pure disk flush overhead.

Why do power-safe write-ahead logs historically pay **two full flushes** per solo Raft frame?
1. Write `frame S` + `record S (confirms = S-1)` → **Flush #1** (`F_FULLFSYNC` / `fdatasync`).
2. Write `confirm S (confirms = S)` → **Flush #2** (`F_FULLFSYNC` / `fdatasync`).

If you skipped Flush #1 and simply wrote `frame S` followed by `confirm S` and called `sync_data()` once, an NVMe controller or OS page cache is legally allowed to **reorder writes** and persist the 512-byte sector containing `confirm S` onto NAND *before* `frame S`'s payload sectors land! Pull the power plug at that microsecond, and on reboot your log reads `confirm S` pointing at zeroed/garbage payload bytes!

### Amphora's W3D-3b Deferred-Publication Barriered Confirm (`hyper-log`)

Modern storage stacks offer a crucial primitive that is **much cheaper than a full cache flush**: an **ordering barrier** (guaranteeing every sector written before the barrier hits media strictly *before* any sector written after it, without stalling to drain the entire device cache twice!).

```mermaid
sequenceDiagram
    participant Log as "hyper-log Device::frame()"
    participant OS as "OS / Storage Controller"
    participant Client as "Caller / Raft Quorum"

    Note over Log: "Solo frame S (no successor queued yet)"
    Log->>OS: "1. Write frame S + record S (confirms = S-1)"
    Log->>OS: "2. barrier_data() [macOS F_BARRIERFSYNC | Linux FUA | Win32 ReOpenFile WRITE_THROUGH]"
    Note over Log: "DO NOT publish Completion::Frame or ack caller yet!"
    Log->>OS: "3. Write confirm S (confirms = S)"
    Log->>OS: "4. ONE single sync_data() [F_FULLFSYNC / fdatasync / FlushFileBuffers]"
    OS-->>Log: "Ok(()) — BOTH frame S and confirm S are on non-volatile NAND!"
    Log->>Client: "5. Publish Completion::Frame & ack durable (flushes += 1, NOT 2!)"
```

Look at the exact cross-platform systems engineering across all five targets (`docs/design/replication.md`, Decision W3D-3b):
- **macOS (`arm64` Apple Silicon / APFS):** Calls `fcntl(fd, F_BARRIERFSYNC)` (orders sectors inside APFS/NVMe without draining the full cache) → writes `confirm S` → calls **one** `fcntl(fd, F_FULLFSYNC)`. If a mount returns `ENOTSUP`/`EOPNOTSUPP`/`EINVAL`, `hyper-log` cleanly latches `Barrier::Unsupported` and falls back to the 2-flush path without failing a single write!
- **Linux (`amd64` / `arm64`):** Uses direct I/O + NVMe **Force Unit Access (FUA)** paired with Linux 6.16+ `io_uring` **NVMe 2.0 TP4146 Flexible Data Placement (FDP)** stream hints (`io_ring.rs` `WriteStreamHint`: `1 = VirtualLogAppend`, `2 = BufferSpill`, `3 = CheckpointImage`) so WAL appends never share SSD erase blocks with cold checkpoint images!
- **Windows (`amd64` / `arm64`):** Reopens a paired write-through handle directly from the primary handle via Win32 **`ReOpenFile`** (`FILE_GENERIC_WRITE`, matching `FILE_FLAG_NO_BUFFERING | FILE_FLAG_WRITE_THROUGH` when `Direct` or `FILE_FLAG_WRITE_THROUGH` alone when `Buffered` — so both handles bind to the exact same kernel file object across concurrent renames and **Windows Cache Manager never mixes cached and unbuffered handles**!), dynamically racing write-through against `write_all_at + FlushFileBuffers` via `Costs::flushing_is_cheaper()`.
- **Formal Crash Verification (`hyper-sim` Ordered-Epoch Model):** `hyper-sim::storage::Device` models barrier-sealed epochs (`sealed: Vec<BTreeMap<u64, Vec<u8>>>`) ahead of the dirty open epoch across real **512-byte sectors** (`Crash::Partial { complete_epochs }`). No sector of `confirm S` (epoch $k+1$) can survive unless every sector of `frame S` (epoch $\le k$) survived — while accurately modeling a torn `confirm S` sector over `record S` and proving post-ack NAND bit-flips surface as `Record::Uncertain` (AGL+18 §3.3.3)!

---

## 3. PostgreSQL 19 Event-Driven Autocommit `INSERT` Coalescing — And Iterative Error Isolation

Under 64–256 concurrent PostgreSQL clients firing autocommit `INSERT INTO events VALUES (...)` statements, even with a 1-flush WAL, running 256 separate SQL executor passes + 256 individual commits burns massive CPU.

In [`crates/amphora/src/postgres/coalesce.rs`](../../crates/amphora/src/postgres/coalesce.rs), Amphora implements a **zero-timer, strict-eligibility autocommit coalescer**:
1. **Zero Timer Tax When Idle:** If no commit is currently in flight, an eligible autocommit `INSERT` dispatches **immediately** (0 µs sleep!).
2. **Strict Canonical `WaveKey` Grouping:** Concurrent `INSERT`s arriving *while* the prior commit's `F_FULLFSYNC`/`fdatasync` is running accumulate in a `Budget`-bounded (`Use::Queues`) wave keyed by **all 10 exact semantic fields**:
   ```rust
   pub(super) struct WaveKey {
       pub(super) database_id: usize,
       pub(super) namespace_oid: u32,
       pub(super) relation_oid: u32,
       pub(super) table_name: String,
       pub(super) columns: Vec<String>,
       pub(super) conflict_mode: ConflictMode, // Plain ONLY; ON CONFLICT fails closed!
       pub(super) effective_role: String,
       pub(super) search_path: Vec<u32>,
       pub(super) schema_version: u32,
       pub(super) foreign_keys_enabled: bool,
   }
   ```
   **Why `ConflictMode::Plain` ONLY?** In PostgreSQL, if a single `INSERT ... ON CONFLICT DO UPDATE` statement affects the same constrained row twice, PostgreSQL must raise `SQLSTATE 21000` (*"ON CONFLICT DO UPDATE command cannot affect row a second time"*). Merging two separate clients' `ON CONFLICT` statements into one `bulk_insert_rows` could illegally leak `21000` between unrelated clients! Failing closed at the eligibility boundary makes inter-client `21000` leakage structurally impossible.
3. **Iterative Savepoint Binary Split on Error (Zero Recursion, Exact PG 19 Semantics!):**
   Suppose 128 clients coalesce into one `bulk_insert_rows` wave `[C0..C127]`, and **Client `C73`** violates a `UNIQUE` constraint (`23505`):
   - A naive batcher would abort all 128 clients (wrong!) or fall back to executing 128 separate commits one-by-one (terrible tail latency!).
   - Amphora runs a **flat, non-recursive arrival-order savepoint binary split** inside the same transaction:
     - Roll back to savepoint → split `[0..128]` into `[0..64)` and `[64..128)`.
     - `[0..64)` succeeds in **1** bulk call!
     - `[64..128)` fails → split `[64..96)` (fails) and `[96..128)` (pending) → narrows in $\log_2(128) = 7$ splits right onto **`C73`** → records `C73`'s exact `23505` `PgError`, skips `C73`, bulk-inserts `[74..128)` cleanly, and commits all **127 valid clients in strict arrival order in ONE single durable flush**!

---

## 4. Encode Once, Validate Lock-Free, Expose 50,000 Rows in 3 Nanoseconds

Inside Amphora's versioned MVCC engine (`commit_envelope.rs`, `resolver.rs`, `log_overlay.rs`), a transaction's write set flows through four tightly coupled, zero-allocation structures:

### 4.1 The 48-Byte `"ACE1"` `CommitEnvelope` & Generational `SlabSliceRef`

Every commit encodes and checksums its write operations **once** into a pre-warmed `EnvelopeSlabPool`:

```text
Offset  Size   Field (ENVELOPE_HEADER_BYTES = 48, little-endian)
─────────────────────────────────────────────────────────────────────────
0..4    4 B    magic = 0x3145_4341 ("ACE1")
4       1 B    version = 1
5       1 B    flags
6..8    2 B    reserved
8..12   4 B    op_count (u32)
12..16  4 B    payload_len (u32)  <-- peek_envelope_payload_len() slices stream!
16..24  8 B    txn_id (u64)
24..32  8 B    snap_ts (u64)
32..40  8 B    payload_checksum (u64 XXH3)
40..48  8 B    header_checksum  (u64 XXH3 covering bytes 0..40)
─────────────────────────────────────────────────────────────────────────
Followed by `op_count` flat EnvelopeOps: Put | Remove | Header | EscrowAdd
```

Every downstream consumer (Sharded Resolver, `VirtualLog`, `LogTailOverlay`, Columnar store, DBSP views) references the envelope via a **16-byte `Copy` `SlabSliceRef { slab_id: u32, generation: u32, offset: u32, len: u32 }`** — **zero `Arc`, zero byte copies**, with `generation` ensuring a stale handle into a recycled slab fails closed instead of aliasing newer bytes!

### 4.2 Core-Pinned `ResolverShard` & The 1-Word O(1) `CommitBatchHeader`

Instead of a global `Clock::publish: Mutex<Ts>`, keys hash via `key_prefix_u64` (packing the first 8 key bytes big-endian so integer comparison preserves lexicographic order for every key $\le 8$ bytes!) onto `R` core-pinned, single-owner `ResolverShard` threads connected by safe-Rust **Vyukov `BoundedMpscRing`s** + **`EventBell`s** (0 polling!):
- Because each `ResolverShard` has **one owner**, its iterative AVL **`IntervalArena`** (`MAX_AVL_STACK = 64` covers up to $2^{32}$ nodes with zero recursion!) touches **zero locks and zero atomics** internally!
- Every row written by the transaction points at one 128-byte-aligned **`CommitBatchHeader`**:
  - `0` = `BATCH_STATE_IN_FLIGHT`
  - `u64::MAX` = `BATCH_STATE_ABORTED`
  - `1..u64::MAX-1` = committed `HlcClock` timestamp `(physical_us: 48b | logical: 16b)`!
- **O(1) Commit Publication:** Flipping that **one single `AtomicU64`** makes 1 to 50,000+ rows atomically visible in **~3 nanoseconds** — no post-commit write-set walk!
- **Instant Post-Commit Reads (`LogTailOverlay`):** Once durable in the `VirtualLog`, the immutable `"ACE1"` slab registers in `LogTailOverlay` (0 copies!). Readers whose `snap_ts <= materialized_ts` skip the overlay in **1 atomic load (`needs_overlay`)**; ahead-of-tree readers check a **256-bit key filter** in 1 more load, merging only matching keys while `KeyPartitionedMaterializer` applies updates to B-link trees in parallel per key and advances `materialized_ts` strictly over the common completed prefix!

---

## 5. Unifying SQLite, PostgreSQL 19 & `Records` Behind an 8-Byte Register (`TxnPolicy`)

How does one storage engine enforce **SQLite `BEGIN DEFERRED`**, **SQLite `BEGIN IMMEDIATE`**, **PostgreSQL `READ COMMITTED` + EvalPlanQual**, **PostgreSQL `REPEATABLE READ`**, **PostgreSQL `SERIALIZABLE` (SSI)**, and **`Records` CAS** without `if dialect == ...` branches littering every hot loop?

Every dialect mode lowers at `BEGIN` into an **8-byte `Copy` `TxnPolicy`** (`SnapshotMode`, `ValidationMode`, `ContentionMode`). Look at how clean the real code in [`crates/engine/storage/versioned/row_locks.rs`](../../crates/engine/storage/versioned/row_locks.rs) is:

```rust
/// Decides what a statement does with a row it now holds: `fresh` is the row's latest committed
/// version (`None` if deleted) and `matches` the statement's `WHERE` on it.
pub fn eval_plan_qual_recheck<R: ?Sized>(
    policy: TxnPolicy,
    acquired: Acquired,
    fresh: Option<&R>,
    matches: impl FnOnce(&R) -> bool,
) -> EpqAction {
    match (acquired, policy.contention) {
        (Acquired::Free | Acquired::AfterHolder(ReleaseOutcome::Aborted), _) => EpqAction::Apply,
        (Acquired::AfterHolder(ReleaseOutcome::Committed(_)), ContentionMode::WaitAndRecheck) => {
            match fresh {
                Some(row) if matches(row) => EpqAction::Apply,
                Some(_) | None => EpqAction::SkipRow,
            }
        }
        (
            Acquired::AfterHolder(ReleaseOutcome::Committed(_)),
            ContentionMode::OptimisticAbort
            | ContentionMode::WaitThenFailCommit
            | ContentionMode::BambooEarlyRetire
            | ContentionMode::DeterministicLane,
        ) => EpqAction::SerializationFailure,
    }
}
```

### Fibonacci-Hashed 1-Word Row Locks & Zero-False-Abort Stripe Collisions (`row_locks.rs`)

Look at how `row_locks.rs` implements locking for modes that wait:
- **1 `AtomicU64` Word Per Stripe:** Indexed by `RowKey`'s Knuth Fibonacci hash (TAOCP vol. 3 §6.4), packing `[reheld | waiters | holds | holder + 1]`. Uncontended acquire = **1 CAS**, uncontended release = **1 CAS**, **0 mutexes, 0 heap allocations!**
- **Zero False Aborts on Hash Collisions (`Acquired::Free`):** What if Row A and Row B hash to the same stripe, Thread 1 holds Row A, and Thread 2 waits for Row B? When Thread 1 commits Row A and hands off the stripe, `row_locks.rs` checks whether Thread 1 ever held *Row B* (tracked via `reheld` + single-key identity). If not, Thread 2 receives **`Acquired::Free`** — so `eval_plan_qual_recheck` returns `EpqAction::Apply` instead of falsely firing `40001`!
- **Publish-Before-Walk Deterministic Deadlock Detection (`WaitGraph`):** Every worker has its own 128-byte-padded `GraphSlot { blocked_by: AtomicU32, begun: AtomicU64 }`. Before parking on its `EventBell`, a waiter **publishes its `blocked_by` edge FIRST, then iteratively walks `WaitGraph`**. Why? If `T1` and `T2` close a cycle on the exact same nanosecond, publishing before walking guarantees *at least one* sees both edges — and because both compare `(begun, worker)`, **both deterministically abort the exact same youngest victim (`SQLSTATE 40P01`)**!

---

## 6. Adaptive Contention Control: The Six Anti-Skew Defenses

On top of `TxnPolicy`, `PolicyCostTelemetry` (`adaptive_cc.rs`) measures **actual effective nanoseconds per committed transaction** per key bucket across Polyjuice's 5 `CcAction`s (OSDI 2021) — strictly masked by **`ActionMask::legal_for(policy, shape)`** so an adaptive optimization can *never* produce an outcome illegal for PostgreSQL `40001` or `READ COMMITTED`!

```mermaid
flowchart LR
    Key["Hot Key Contention\nObserved Online (EWMA)"] --> Mask{"ActionMask::legal_for\n(TxnPolicy, TxShape)"}
    Mask -->|"Commutative +/- delta\n(balances, quotas, counts)"| Esc["EscrowSlot\nAtomicI64 (floor, ceil)\n0 row locks, 0 aborts!"]
    Mask -->|"Interactive PG / SQLite\nwait_queue_depth >= 1"| Bam["Bamboo Early Lock Retire\nPass buffered val + dep T1->T2\nOverlap CPU with fsync!"]
    Mask -->|"One-Shot Known Keys\n(Records / Autocommit)"| HDCC["HDCC Lane B: Caracal + DelayPart\nSplit cold (parallel) vs hot (L1 batch)\nDefer conflicts <= 1 wave!"]
    Mask -->|"Multi-stmt suffix conflict"| MV3C["MV3C Partial Repair\nO(1) TxnArena truncate to stmt k\nKeep stmts 1..k-1 intact!"]
    Mask -->|"Long updater hit by\nSSI false positives"| Oze["Oze Decentralized MVSG\nExact iterative cycle check\nCommit cycle-free backfills!"]
```

### Quick Reference of Exact Mechanics (Verified in Code)
1. **Escrow (`escrow_bamboo.rs`, O'Neil 1986):** Maintains `floor` (worst-case minimum if all active decrements commit and all increments abort) and `ceil` (worst-case maximum). Decrement `-d` checks `floor - d >= min_bound` in **1 CAS**; increment `+d` raises `ceil` only until commit. Multiple concurrent debits and credits execute lock-free on a single hot row (`org_quotas`, `pgbench_branches`) with **zero write-write aborts** while strictly upholding `CHECK (balance >= 0)`!
2. **Bamboo Early Lock Retirement (`escrow_bamboo.rs`, SIGMOD 2021):** When `wait_queue_depth >= 1`, `T1` retires its write lock *immediately after mutating the row* (before `fsync`!), passing its buffered image and a commit-dependency edge `T1 → T2`. `T2` executes CPU work in parallel with `T1`'s disk flush, holding its client reply strictly until `T1` is durable; if `T1` aborts, `T2` truncates `TxnArena` in O(1) and re-runs transparently.
3. **PostgreSQL SSI (`ssi_raw.rs`) + `Oze` Decentralized MVSG (`oze_mvsg.rs`, PVLDB 2025):** SSI catches true Write Skew (`T1 --rw--> T2 --rw--> T1` → `40001`). When long-running bulk updaters starve on SSI's conservative 2-edge false positives (`T1 --rw--> T2 --rw--> T3` with no cycle back to `T1`), Amphora promotes them to `Oze`'s bounded iterative-cycle-checked serialization graph — committing every genuinely serializable backfill!
4. **`MV3C` Statement-Level Suffix Repair (`mv3c_repair.rs`, SIGMOD 2017):** Resolver returns the exact conflicting key witness; Amphora finds the earliest statement that read it, rewinds `TxnArena` to `SavepointMark[k]` in O(1), and re-executes *only* statements `k..N`.
5. **HDCC + Caracal + `DelayPart` (`hdcc_caracal.rs`, `adaptive_cc.rs`, SIGMOD 2025):** `HotKeySketch` promotes skewed one-shot keys to Lane B; Caracal splits cold keys across all cores while batching hot pieces L1-locally (<1% aborts); `DelayPart` dispatches non-conflicting transactions immediately and defers conflicting subsets by **at most 1 wave**, pinned to the head of the next wave (zero starvation!).

---

**Next in the Series:** [Deep Dive 03: Inside Amphora's Query Engine — Planner, `<50 µs` Copy-and-Patch Machine Code & 100% Safe-Rust `FastLanes` Auto-SIMD →](03-query-planner-copy-and-patch-and-fastlanes.md)
