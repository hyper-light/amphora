# amphora

**Hyperscale, dual-dialect, agentic-native transactional database — one single binary, embeddable Rust library, and native Python & Node.js/TypeScript bindings on one code path from a laptop to 1,000,000 shards across global regions.**

Amphora is an unbundled, lock-free, event-driven OLTP/HTAP database engineered for autonomous agents and high-concurrency production workloads. It speaks **PostgreSQL 19.0** (`PostgresDialect` + PG wire protocol 3.0/3.2), **SQLite** (`SqliteDialect` + embedded/batch protocol), and **typed `Records`** (CAS, watches, RFC 6962 Merkle audit) over **one unified concurrency, storage, and log engine** — running embedded in-process, as a zero-config standalone server binary, or as a globally replicated multi-region fleet.

Bytes belong to object storage (Mantle); Amphora keeps every durable transactional record.

---

## Architecture at a Glance

```mermaid
flowchart TD
    subgraph Mode["Delivery: Single Executable (amphora) + Embedded Rust Crate + Native Python & Node.js/TS Bindings"]
        Bin["Standalone Single Binary: amphora start | sql | branch | health | backup | restore | drill | bench\n(Thread-per-Core hyper-rt Event Loop: PG 19 Wire | Native Q/C | Local Owner | mTLS/QUIC Peers)"]
        Lib["Embedded Rust Crate (amphora + amphora-api) & Native FFI Bindings\n(Python PyO3 abi3/No-GIL + Arrow C Data | Node/Bun/Deno Node-API v9 + Zero-Copy TypedArrays)"]
    end

    subgraph Frontends["Thin Dialect Layer (Zero Duplicated Concurrency Logic)"]
        Dialects["SqliteDialect | PostgresDialect 19.0 | Records API  -->  8-Byte TxnPolicy + Optional BranchId"]
    end

    subgraph Engine["Unified Lock-Free, Zero-Alloc Engine Core (One Code Path: Laptop -> Global)"]
        Exec["Cooperative Coroutine Scheduler (CoroBase/LeanStore) + Adaptive Tiered Execution (<50us Copy-and-Patch)"]
        HDCC["HDCC Adaptive Concurrency Layer\nLane A: Buffered MVCC + Intrusive Row-Lock Queue + Bamboo + MV3C Partial Repair + Oze MVSG\nLane B: Caracal Batch-Append / Split-on-Demand + Escrow Deltas + Detock Iterative-SCC Multi-Region"]
        Spine["Unbundled Transaction Spine\nCore-Pinned Sharded Lock-Free Resolvers/Adjudicators + ~15ns Shm BoundedClock + Delos-Style VirtualLog\n(Local NVMe Registered Rings/FDP | Fate-Aware hyper-raft | LazyLog | 1-RTT Autobahn/Accord)"]
        Mat["Zero-Copy Materialization & Agentic Streams\nInline 8B VersionHandle B-Link + SIEVE Eviction + Fence/Prefix/1-Line-Hint Pages + Graveyard Index\nLock-Free Log-Tail RYW Overlay | FastLanes/BtrBlocks Columnar | <10us CoW Branches | Streaming DBSP"]
    end

    Bin --> Dialects
    Lib --> Dialects
    Dialects --> Exec --> HDCC --> Spine --> Mat
```

---

## What Makes Amphora Different

- **One binary *and* one embeddable library, one code path:** Run `amphora start` on a 2-core laptop with zero config (1-voter durable `VirtualLog`), link `amphora` directly into your Rust binary in-process, or add `--peers` to scale seamlessly to 3 replicas and 100k–1M sharded groups across regions. Every scale passes the exact same differential correctness suite.
- **Dual SQL dialect + typed `Records` on one engine:**
  - **PostgreSQL 19.0 (`PostgresDialect`):** Full PG 19.0 wire protocol (3.0/3.2, SCRAM-SHA-256/PLUS, OAUTHBEARER, direct TLS), exact PG 19.0 grammar/scanner tables, `pg_catalog`/`information_schema`, `READ COMMITTED` + EvalPlanQual, `REPEATABLE READ`, and PG-exact `SERIALIZABLE` (SSI) — engineered for **≥ 10× PostgreSQL 19.0** throughput and latency from 1 to 10,000+ clients.
  - **SQLite (`SqliteDialect`):** Minimalist, zero-overhead SQLite semantics and atomic batches without paying a single cycle for PostgreSQL features it does not use — inheriting multi-core writers, row-level replication, and cross-group atomicity automatically.
  - **Typed `Records`:** Compare-and-set transactions, revision-ordered change feeds, and RFC 6962 Merkle audit proofs verified on every read.
- **Zero hot-path `Arc`, `Mutex`, `RwLock`, or steady-state heap allocations:**
  - Pre-warmed contiguous `TxnArena` slabs (`0.0` allocs/txn steady state, O(1) savepoint truncation), lockless epoch-pinned `TreeTable` & 128 B cache-line-isolated `WorkerSlot` watermarks, hierarchical thread-local `CreditLease` memory budgeting.
  - Targeted safe-Rust Boehm atomic-word seqlock B-link frames (zero shared cache-line writes on reads), inline 8-byte `VersionHandle` immutable undo slabs, LeanStore Graveyard Index, zero-lock `SIEVE` eviction, and native fence-key prefix-compressed pages with 1-cache-line `Hints[16]`.
- **Contention-immune across both interactive SQL and extreme agentic skew:**
  - **HDCC dual-lane execution** + online cost-minimizing policy selection dynamically combining buffered MVCC, intrusive event-driven row-lock queues, **Bamboo** early lock retirement, **Escrow** lock-free commutative counters/quotas, **MV3C** statement-level partial repair, **Oze** decentralized MVSG for long updaters, and **Caracal** micro-epoch batch-append + split-on-demand.
- **Unbundled log-centric consensus & global multi-region scale:**
  - Single-encode zero-copy `CommitEnvelope` flowing through core-pinned **Sharded Lock-Free Resolvers/Adjudicators** (FoundationDB / Aurora DSQL architecture) into a Delos-style **`VirtualLog`** supporting:
    - Local NVMe registered-buffer I/O rings (`io_uring` + NVMe FDP on Linux, `CreateIoRing` on Windows, `16 KiB` `F_FULLFSYNC`/`kqueue` on macOS `arm64`) obeying closed-form `A > F` queueing algebra,
    - **Fate-aware `hyper-raft`** (`replicated` and `persisted` durability classes, read-without-write, early heartbeats, mandatory durable WAL),
    - **`LazyLog`** decoupled-order loglets for 1M+ ev/s agentic event streams,
    - **1-RTT hangover-free `FastPathLoglet` (`Autobahn`/`Accord`/`Nezha`)** + **Detock** opportunistic HLC lookahead with flat iterative Tarjan SCC abort-free multi-region deadlock resolution + O(1) anchor-driven recovery across 100k–1M groups.
- **Hardware-sympathetic execution & analytics:**
  - Cooperative stackless coroutine interleaving (`CoroBase` / `LeanStore`) hiding both DRAM and NVMe misses; adaptive `< 50 µs` Copy-and-Patch stencil compilation; 100% safe-Rust auto-vectorized **`FastLanes` + `BtrBlocks`** snapshot-exact columnar copies.
- **Native agentic database superpowers:**
  - **`< 10 µs` O(1) Copy-on-Write speculative database branching** (`amphora branch create|diff|merge|drop`) for parallel agent exploration (MCTS / dry-runs / sandboxes) with atomic conflict-checked merge and optional Prolly-tree diffs.
  - **Zero-copy streaming `DBSP` incremental materialized views** (streaming XXH3-128 + reusable `ZSetDeltaSlab`) pushing exact `O(|Δ|)` SQL deltas to agents in `< 1 ms` with zero polling.
- **Hard reliability & verification bar (`CLAUDE.md`):**
  - Zero panics in production code (`unwrap`/`expect`/`panic!`/slice indexing/unchecked arithmetic denied); zero runtime recursion; 100% event-driven (zero polling, zero arbitrary timers); zero arbitrary constants (learned/adaptive control laws); bounded memory with typed refusals; deterministic simulation (`hyper-sim`), 10,000-seed crash/power-cut injection, and 10,000-seed Elle strict-serializability verification.

---

## Supported Platforms

Amphora is built to be as fast and lean on a 2-core laptop as on a 256-core NVMe fleet, with first-class CI gates across:

| OS | Architectures | Native Storage & Event Stack |
|---|---|---|
| **Linux** (all major distributions; ext4, xfs, btrfs, zfs) | `amd64` (`x86_64`), `arm64` (`aarch64`) | `io_uring` registered buffers + NVMe FDP hints + `epoll` / `membarrier` (POSIX fallback) |
| **macOS** *(Apple Silicon only; Intel macOS unsupported)* | `arm64` (`aarch64`) | `16 KiB`-aligned pre-warmed slabs + `F_BARRIERFSYNC`/`F_FULLFSYNC` + `kqueue` |
| **Windows** | `amd64` (`x86_64`), `arm64` (`aarch64`) | `CreateIoRing` + `BuildIoRingRegisterBuffers` (IOCP fallback) + `FlushFileBuffers` / RIO |

---

## Running Amphora (Single Binary & Embedded Library)

### Standalone Single Binary

```sh
# Zero-config local server (1-voter durable VirtualLog, PostgreSQL 19.0 + native SQLite/Records)
amphora start --data ./mydb --pg 127.0.0.1:5432 --listen 127.0.0.1:7401

# Connect with any standard PostgreSQL 19 client (psql, pgbench, libpq, pgx, psycopg, JDBC)
psql "postgres://127.0.0.1:5432/main"

# Interactive SQLite or PostgreSQL REPL (against a running server OR directly embedded on a path)
amphora sql ./mydb --dialect sqlite
amphora sql ./mydb --dialect postgres

# O(1) speculative agent branches (<10 us fork, 0 bytes copied)
amphora branch create ./mydb plan-a
amphora branch diff   ./mydb main plan-a
amphora branch merge  ./mydb plan-a

# Multi-node / multi-region cluster (same binary, same code path)
amphora start --config ./node-1.conf
amphora health --config ./node-1.conf
```

### Embeddable Libraries (Rust, Python, Node.js / TypeScript)

- **Rust:** Link `amphora` (or `amphora-api` for the trait seam + in-memory deterministic simulator) directly in-process with zero server threads or network overhead — see [`crates/amphora/examples/quickstart.rs`](crates/amphora/examples/quickstart.rs).
- **Python (`pip install amphora`):** Native PyO3 `abi3` + Free-Threaded No-GIL (`Py_GIL_DISABLED`) wheels for Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`). Supports PEP 249 sync, native `asyncio`, zero-copy `__arrow_c_stream__` into Polars/DuckDB/PyArrow/NumPy/PyTorch, `async with db.branch(...)`, and streaming DBSP views (`async for delta in db.watch_view(...)`).
- **Node.js / TypeScript (`npm install @amphora/db`):** Prebuilt Node-API v9 (`napi-rs`) native addons for Node.js, Bun, and Deno across Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`). Provides `< 2 µs` sync embedded calls, non-blocking `Promise` / `AsyncIterable` APIs, `await using` deterministic branch/transaction disposal, and zero-copy `Uint8Array`/Arrow columnar views.

```python
# Python — embedded OR remote, zero-copy Arrow, speculative branch, push DBSP
async with await amphora.open("./agent.db", dialect="postgres") as db:
    async with await db.branch("plan-a") as b:
        await b.execute("UPDATE tasks SET status = $1 WHERE id = $2", ("running", 1))
        await b.merge()
```

```typescript
// TypeScript (Node / Bun / Deno) — embedded OR remote, await using disposal
await using db = await open("./agent.db", { dialect: "sqlite" });
await using branch = await db.branch("plan-a");
await branch.execute("UPDATE tasks SET status = ?1 WHERE id = ?2", ["running", 1]);
await branch.merge();
```

---

## From a clone to a working Amphora

These steps take a fresh machine (Linux `amd64`/`arm64`, macOS `arm64`, or Windows `amd64`/`arm64`) to a built and tested Amphora. Each says what you see when it worked.

### 1. Prerequisites

- **git**, with access to `github.com/hyper-light/amphora`.
- **rustup** (https://rustup.rs). Don't install a toolchain by hand: `rust-toolchain.toml` pins the exact one (its version, `rustfmt`, `clippy`, and the cross-platform targets the gates lint), and the first `cargo` command in the clone installs it.
- **A C compiler and linker**: `cc` or `clang` on Linux (`build-essential` on Debian and Ubuntu), Xcode command-line tools on macOS (`xcode-select --install`), Visual Studio Build Tools on Windows.
- **python3**, for the vendoring check (`scripts/vendor.py`).
- **bash**, for `scripts/` (Git Bash on Windows).
- **Disk**: a debug build and its tests take several GB under `target/`. Put `CARGO_TARGET_DIR` somewhere with room if the clone's disk is small.

### 2. Clone

```sh
git clone git@github.com:hyper-light/amphora.git
cd amphora
```

Everything Amphora builds from is in the clone: its engine (`crates/engine*`) and what it vendors (`vendor/`, patched in through `Cargo.toml`'s `[patch.crates-io]`). Nothing else to fetch by hand.

### 3. Build

```sh
cargo build --release      # target/release/amphora (or target/release/amphora.exe on Windows)
target/release/amphora --version
```

Worked when it prints `amphora 0.1.0 (unknown commit)` (CI sets the commit).

### 4. A working Amphora

```sh
mkdir -p ~/.cache/amphora-try
cargo run -p amphora --example quickstart -- ~/.cache/amphora-try/notes.db
```

[`crates/amphora/examples/quickstart.rs`](crates/amphora/examples/quickstart.rs) opens a database file, gives it a table, writes a row and reads the rows back in one atomic batch. Worked when it prints `[Integer(1), Text("hello from Amphora")]`; each run adds a row. That file is the shortest correct use of the embedded API: start from it.

### 5. Test

The tests of what you change first, then the gates.

```sh
cargo test -p amphora --locked                       # the amphora crate
cargo test -p amphora --locked --test design_index   # docs/design.md against the records
bash scripts/gates.sh                                # every gate, as CI runs them
```

`scripts/gates.sh` runs, in order, and stops at the first failure: requirement check; `cargo fmt --all --check`; clippy across Linux, macOS `arm64`, and Windows targets; `scripts/check-production.sh` (zero panics in production code, `CLAUDE.md §1`); `cargo test --workspace --locked`; corpus checks; and `python3 scripts/vendor.py check`. Worked when it exits 0. On a shared machine run heavy suites with `nice -n 10` and your own `CARGO_TARGET_DIR`.

---

## Where things are

| Path | What |
|---|---|
| `CLAUDE.md` | Non-negotiable engineering rules: zero panics, bounded resources, typed refusals, zero recursion, cited decisions, gates. |
| `crates/amphora` | The standalone `amphora` binary and embeddable database library: unified engine shell, `Records`, PostgreSQL 19 listener, native/peer transport, replication, sharding, cross-group transactions, regions, backup/restore, audit. |
| `crates/api` | `amphora-api`: the traits others reach Amphora through (`Records`), deterministic simulator, and conformance suite. |
| `crates/engine*` | Amphora's SQL & storage engine: `SqliteDialect`, `PostgresDialect`, VDBE/Copy-and-Patch executor, versioned B-link storage, DBSP incremental views. |
| `crates/pg-parser`, `crates/pg-catalog`, `crates/pg-oracle` | PostgreSQL 19.0 flat-loop LR parser/scanner, catalog virtual tables, and differential parser oracle. |
| `crates/columnar`, `crates/corpus` | Snapshot-exact columnar analytics (`FastLanes`/`BtrBlocks`) and the cross-dialect query corpus. |
| `docs/ARCHITECTURE.md` | Executive Architecture & Systems Engineering Guide: the 5 hardware/agentic walls, Optimization Laws, unified `TxnPolicy`, 6 end-to-end "Life of a..." walkthroughs, and cutting-edge concept glossary. |
| `docs/INTERNALS.md` | **Deep Database Internals Textbook:** end-to-end Read & Write management, 14-row Fast-Path Atlas, worked 10,000-agent traffic guide, 5-layer Miss & Fault handling, Cost-Based Query Planner deep dive, byte-level B-link/LeanStore pages, Boehm Seqlocks, `CAR`/`SIEVE`/`S3-FIFO`, `UndoSlabBank`, 6 worked concurrency traces (Fibonacci Row Locks, Escrow, Bamboo, SSI/Oze/MV3C, HDCC/Caracal/DelayPart), WAL $A>F$ Queueing Law, Copy-and-Patch JIT, `FastLanes`/`BtrBlocks`/`FSST`, DBSP Z-set math, RFC 6962 Audit Merkle trees, and a 20-row Master Data Structures & Algorithms Atlas. |
| `docs/DISTRIBUTED_ARCHITECTURE.md` | Raft Masterclass, Distributed Architecture & Failure-Handling Guide: why we chose Raft, Lifeguard + NFD-E + flush proofs, the Late Homework Protocol, Fate-Aware Fast Ack, Quorum Patience, Write Slots, fenced resharding, Adjudicator Parallel Commits, Detock, LazyLog/Autobahn/Accord, and operator failure runbooks. |
| `docs/SDKS.md` | Complete Python (`amphora`), TypeScript/Node.js/Bun/Deno (`@amphora/db`), and Rust (`amphora`/`amphora-api`) SDK guide: zero-copy Arrow/TypedArrays, `WakeBatcher`, `<10 µs` branching, streaming DBSP, SQLSTATE retry contracts, and anti-patterns. |
| `docs/CONFIGURATION_AND_TUNING.md` | Zero-constant self-tuning physics, complete `amphora` CLI reference, post-quantum hybrid mTLS 1.3, `AMPHORA_*` switches, Linux/macOS `arm64`/Windows/edge tuning, Prometheus `/metrics`, and diagnostic playbook. |
| `docs/LABS_AND_DEMOS.md` | **10 Hands-On Labs & Scalability Demonstrations:** live 1→1,024-client lock-free read-slot A/B, interactive planner `EXPLAIN` & SSI Write Skew, 500-agent Python swarm demo (Escrow + `<10 µs` branches + DBSP + zero-copy Polars), live 3-node PQ-mTLS cluster with all 7 chaos fire drills (`cluster.sh`/`drills.sh`), Parallel Commits vs 2PC & 10k-seed Elle proof, 3-region lab, fenced resharding, 10k-seed power-cut nemesis, RFC 6962 audit cost & PITR restore. |
| `docs/deep-dives/` | **Engineering Monograph Series (PlanetScale / ClickHouse caliber):** deep post-mortems, exact Rust & AArch64 machine-code dissections, cache-line layouts, formal proofs, and real host telemetry ([01 Storage & Memory Physics](docs/deep-dives/01-zero-lock-storage-and-memory-physics.md), [02 Writes, Concurrency & `fsync` Law](docs/deep-dives/02-writes-concurrency-and-the-fsync-law.md), [03 Planner, Copy-and-Patch JIT & `FastLanes`](docs/deep-dives/03-query-planner-copy-and-patch-and-fastlanes.md), [04 Raft, Lifeguard, Late Homework & Scale](docs/deep-dives/04-raft-lifeguard-late-homework-and-scale.md)). |
| `docs/design/DISTRIBUTED.md` | **Sovereign Planet-Scale Distributed Design & Phased Implementation Plan (Phases 14–18, Items `14.1`–`18.4`: 1 → 1,000,000+ Nodes):** Decisions 1–9 + full implementation specifications, Rust structs/traits, acceptance criteria, and test scenarios covering replicated PG 19, 5-role disaggregation (`--role all, gateway, resolver, log, cache, chunk`), built-in `LRC(12, 2, 2)`/`Clay(14, 10)` chunk mesh (zero cloud dependency!), 3-level Meta-Ranges + Cells + Copysets + load-aware Shard Manager, Rapid expander membership, `QuorumGuard` repair, PTP/Graham/Sundial/Huygens clocks, `hyper-quic`/UEC 1.0/Falcon transports, Mako/PigPaxos, CXL 3.0 `SIDLE`, distributed MPP `FastLanes`/Arrow Flight, Google F1 schema, SPIFFE PQ-mTLS, hierarchical `HdrHistogram` telemetry & QoS, and 100k-node `hyper-sim` (indexed in `docs/design.md`). |
| `docs/CONCURRENCY_DESIGN.md` | Unified phased architecture plan (Part 1, Phases 0–5): lock/Arc/alloc purge, unified `TxnPolicy`, Bamboo/Escrow, unbundled Sharded Resolvers + `VirtualLog`, HDCC + Caracal + Detock. |
| `docs/CONCURRENCY_DESIGN_PT2.md` | Bleeding-edge extension, single-binary & bindings plan (Part 2, Phases 6–13): `CoroBase`/registered I/O rings/FDP/`SIEVE`/LeanStore pages, `MV3C`/`Oze`/`DelayPart`, `LazyLog`/`ClockBound`/`Autobahn`/`Accord`, Copy-and-Patch/`FastLanes`, O(1) CoW branching, zero-copy `DBSP`, unified `amphora` binary, and native Python & Node.js/TypeScript bindings. |
| `docs/design.md` | T1 decision index and client-protocol research comparison, checked by `design_index`. |
| `docs/design/` | Area-by-area decision records with sources, evidence, and falsifiers. |
| `docs/research/` | Primary source notes cited by design records. |
| `docs/requirements.toml` | Requirement registry (`CP-T1.n`, `AC-T1.n.k`, `T-T1.n.k`). |
| `STATUS.md` | Implementation status and open work. |
| `bench/` | Fixed-work paired benchmarks against named competitors and recorded runs. |
| `scripts/` | CI gates (`gates.sh`, `check-production.sh`), cluster scripts, and vendoring verification (`vendor.py`). |
| `vendor/` | Vendored dependencies (`hyper-raft` 15-crate stack, PostgreSQL 19.0 grammar/catalog files; `vendor/MANIFEST.toml`). |

MIT licensed (`LICENSE`).
