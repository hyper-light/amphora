# Amphora SDK Guide: Python, TypeScript (Node.js / Bun / Deno) & Rust

> **What this guide teaches:** Not just *how* to call Amphora from Python, TypeScript/JavaScript, and Rust, but *why* Amphora's SDK layer (`crates/amphora-ffi`) is architected to cross language boundaries at native C/Rust speed — without GIL stalls, without Node.js event-loop blocking, without per-cell FFI marshalling, and with **true zero-copy Apache Arrow / `TypedArray`** data exchange.
>
> **Companion documents:** [LABS_AND_DEMOS.md](LABS_AND_DEMOS.md) · [INTERNALS.md](INTERNALS.md) · [ARCHITECTURE.md](ARCHITECTURE.md) · [DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md) · [CONFIGURATION_AND_TUNING.md](CONFIGURATION_AND_TUNING.md)

---

## Table of Contents

1. [Supported Platforms & Installation](#1-supported-platforms--installation)
2. [Under the Hood: Why Amphora's FFI Never Stalls Your Runtime](#2-under-the-hood-why-amphoras-ffi-never-stalls-your-runtime)
3. [Python SDK (`amphora`) — PyO3 `abi3` & Free-Threaded No-GIL](#3-python-sdk-amphora--pyo3-abi3--free-threaded-no-gil)
4. [TypeScript / Node.js / Bun / Deno SDK (`@amphora/db`) — Node-API v9](#4-typescript--nodejs--bun--deno-sdk-amphoradb--node-api-v9)
5. [Rust Native SDK (`amphora` & `amphora-api`)](#5-rust-native-sdk-amphora--amphora-api)
6. [Error Model, PostgreSQL 19 SQLSTATEs & Safe Retries](#6-error-model-postgresql-19-sqlstates--safe-retries)
7. [Performance Anti-Patterns (And How to Fix Them)](#7-performance-anti-patterns-and-how-to-fix-them)

---

## 1. Supported Platforms & Installation

Every prebuilt Python wheel (`abi3` + PEP 703 free-threaded `cp313t`/`cp314t`) and Node-API v9 native addon targets Amphora's exact supported platform matrix:

| Operating System | Supported Architectures | Notes |
|---|---|---|
| **Linux** | `x86_64` (`amd64`), `aarch64` (`arm64`) | Both `manylinux` (glibc) and `musllinux` (Alpine/musl) prebuilt binaries |
| **macOS** | `arm64` (Apple Silicon) **only** | Intel macOS (`x86_64-apple-darwin`) is explicitly **not supported** |
| **Windows** | `x86_64` (`amd64`), `aarch64` (`arm64`) | Native MSVC ABI + `CreateIoRing` / IOCP async engine |

### Quick Install

```bash
# Python 3.10+ (including Python 3.13t / 3.14t Free-Threaded No-GIL)
pip install amphora-db

# TypeScript / Node.js 20+ / Bun 1.1+ / Deno 2.0+
npm install @amphora/db
# or: pnpm add @amphora/db  |  bun add @amphora/db

# Rust (Cargo.toml)
cargo add amphora amphora-api
```

> **One Engine, Every Mode:** Every SDK lets you open an **embedded local database** (zero external daemon, zero TCP serialization, running the full MVCC/B-tree/Copy-and-Patch JIT/columnar/branching/DBSP engine directly in-process) *or* connect over **mTLS / PostgreSQL 19 wire / `AF_UNIX` local owner socket** to a standalone `amphora start` server or multi-region cluster — using the **exact same SQL dialects (`sqlite` or `postgres`), `Records` API, and error semantics**.

---

## 2. Under the Hood: Why Amphora's FFI Never Stalls Your Runtime

Most "native" Python and Node.js database bindings leave 5×–20× performance on the table for four classic reasons:
1. Crossing the FFI boundary **once per cell** (100,000 rows × 10 columns = 1,000,000 C/FFI calls + 1,000,000 heap allocations).
2. Holding Python's **GIL** or blocking Node.js's single-threaded **libuv event loop** while waiting on `fsync` or network consensus.
3. Waking the host event loop once per completion (or worse, polling a mutex in a background timer).
4. Passing raw pointers across garbage-collected runtimes, turning a closed handle into a segfault or use-after-free.

Amphora solves all four permanently in one shared, sans-IO Rust crate: [`crates/amphora-ffi`](../crates/amphora-ffi/src/lib.rs).

```mermaid
flowchart TB
    subgraph Host ["Host Language Runtime"]
        Py["Python (PyO3 abi3 / No-GIL)\nasyncio · Polars · DuckDB · PyTorch"]
        TS["Node.js / Bun / Deno (napi-rs)\nlibuv · TypeScript · TypedArray · Arrow JS"]
    end

    subgraph FFI ["Shared Zero-Panic FFI Layer (crates/amphora-ffi)"]
        Handles["HandleTable (handles.rs)\n64-bit Generational IDs (28-bit gen + kind tag)\nSlot retires at 2^28 - 1 (zero ABA / UAF)"]
        Batch["FfiRowBatch (row_batch.rs)\n3 Reusable Flat Slabs: tags[] · ends[] · values[]\n1 FFI crossing per batch, 0 steady-state allocs"]
        Arrow["Arrow C Data & Stream (arrow_c.rs)\n__arrow_c_stream__ · Arc-pinned column buffers\nTRUE zero-copy into Polars/DuckDB/NumPy"]
        Wake["WakeBatcher (wake.rs)\nAtomicU64 Ready Bitmap + Armed Flag\nN completions -> 1 event-loop wakeup, 0 polling"]
        Err["FfiError (error.rs)\n27 FfiErrorKind variants + PG 19 SQLSTATEs\nZero panics / zero Rust unwinds across FFI"]
    end

    subgraph Engine ["Amphora Core Engine (hyper-rt Thread-Per-Core)"]
        Core["SQLite & PG 19 Dialects · Records · MVCC\nCopy-and-Patch JIT · CoW Branches · DBSP · Raft"]
    end

    Host <--> FFI
    FFI <--> Engine
```

### The Five FFI Invariants Every SDK User Benefits From

1. **Generational Handle Safety ([`handles.rs`](../crates/amphora-ffi/src/handles.rs)):**
   Every open database, connection, prepared statement, branch, or watch is addressed by a 64-bit `HandleId` packing a **type tag**, a **28-bit monotonic generation counter**, and a **slot index** inside a bounded power-of-two bucket table (`HandleBudget`). If your Python/JS code accidentally uses a closed statement or branch (or its idle lease was reclaimed), `HandleTable` deterministically returns `FfiErrorKind::Closed` — never a segfault. When a slot reaches generation `2^28 - 1`, it transitions to `Slot::Retired` rather than wrapping around, making ABA handle collisions mathematically impossible.

2. **Flat 3-Buffer Row Batches ([`row_batch.rs`](../crates/amphora-ffi/src/row_batch.rs)):**
   For OLTP row fetches, results never cross FFI cell-by-cell. `FfiRowBatch` packs an entire batch into three contiguous, reusable buffers bounded by `budget_bytes`:
   * `tags: Vec<u8>` — 1 byte per cell (`Null=0, Int64=1, Float64=2, Text=3, Blob=4, Numeric=5`), acting as both type tag and null bitmap.
   * `ends: Vec<u32>` — byte end-offset of each cell inside `values` (cell `i` starts at `ends[i - 1]`).
   * `values: Vec<u8>` — packed 8-byte little-endian `i64`/`f64` words, UTF-8 text/numeric decimals, and raw blob bytes.
   Calling `FfiRowBatch::reset()` clears lengths while keeping buffer capacity, achieving **zero steady-state allocations** across repeated queries.

3. **Zero-Copy Apache Arrow C Data & Stream Interface ([`arrow_c.rs`](../crates/amphora-ffi/src/arrow_c.rs)):**
   For analytical scans, ML feature pipelines, and vector/embedding queries, Amphora exports columnar batches straight from its `FastLanes` / `BtrBlocks` storage via the standard **Arrow C Data Interface** (`ArrowArray` + `ArrowSchema`) and **Arrow C Stream Interface** (`ArrowArrayStream`). Each exported buffer holds an internal `Arc` reference to Amphora's columnar memory, so zero bytes are copied — and memory remains safely valid even if you close the statement before Polars/DuckDB/PyArrow finishes reading, releasing automatically when the consumer invokes the Arrow `release` callback.

4. **Coalesced, Event-Driven Async Wakeups ([`wake.rs`](../crates/amphora-ffi/src/wake.rs)):**
   When `asyncio` or Node.js awaits durability, a lock, a watch, or a streaming DBSP delta, Amphora releases the GIL / returns to libuv immediately. Whenever Amphora's engine rings an `EventBell`, `WakeBatcher::complete(id)` sets a single bit in a cache-line-friendly `AtomicU64` bitmap and performs an `armed.swap(true)` check:
   * Only the **first** completion since the last drain invokes Python's `loop.call_soon_threadsafe` or libuv's `uv_async_send`.
   * If 500 concurrent queries finish while the JS/Python event loop is busy, they coalesce into **1 single wakeup** and drain together in one pass — **0 allocations, 0 polling, 0 wakeup storms!**

```mermaid
sequenceDiagram
    participant Loop as "Python asyncio / Node.js libuv Thread"
    participant Wake as "WakeBatcher (AtomicU64 Bitmap)"
    participant Core as "Amphora Engine (hyper-rt Worker)"

    Loop->>Core: "Submit 200 concurrent async queries (releases GIL / yields to libuv)"
    Note over Loop: "Event loop stays 100% responsive for HTTP/WebSockets/UI"
    Core->>Wake: "complete(id=17): fetch_or bit 17; armed false->true -> fire 1 wakeup!"
    Core->>Wake: "complete(id=42): fetch_or bit 42; armed already true (0 syscalls!)"
    Core->>Wake: "complete(id=199): fetch_or bit 199; armed already true (0 syscalls!)"
    Wake-->>Loop: "Single call_soon_threadsafe / uv_async_send"
    Loop->>Wake: "drain(): armed=false, swap non-zero u64 words -> resolve all 200 Futures/Promises!"
```

5. **Zero Unwinds Across FFI ([`error.rs`](../crates/amphora-ffi/src/error.rs)):**
   A Rust panic unwinding across C/Python/Node FFI is Undefined Behavior (instant process abort). `crates/amphora-ffi` forbids `unwrap`, `expect`, `panic!`, and unchecked indexing in production code: every single `Refusal` and `LimboError` maps cleanly to a typed `FfiError` carrying an exact `FfiErrorKind`, PostgreSQL 19 `SQLSTATE`, human message, and optional `conflict_key`.

---

## 3. Python SDK (`amphora`) — PyO3 `abi3` & Free-Threaded No-GIL

The Python SDK provides **both** a synchronous **PEP 249 (DB-API 2.0)** interface (drop-in friendly for scripts, pytest, SQLAlchemy, and data notebooks) and a native **`asyncio`** interface (built on `WakeBatcher`), with full **PEP 703 Free-Threaded Python (`3.13t` / `3.14t`)** multi-core scaling.

### 3.1 Embedded Quickstart (SQLite & PostgreSQL 19 Dialects)

```python
import amphora

# Embedded PostgreSQL 19 dialect (MVCC + SSI + PG types, zero daemon!)
with amphora.open("./app.db", dialect="postgres") as db:
    db.execute("""
        CREATE TABLE IF NOT EXISTS accounts (
            id         BIGINT PRIMARY KEY,
            owner      TEXT NOT NULL,
            balance    NUMERIC(18, 2) NOT NULL CHECK (balance >= 0),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)

    # Prepared statement reused across calls (compiles plan once, 0 re-parse overhead)
    insert = db.prepare(
        "INSERT INTO accounts (id, owner, balance) VALUES ($1, $2, $3) "
        "ON CONFLICT (id) DO UPDATE SET balance = EXCLUDED.balance"
    )
    with db.transaction():
        insert.execute((1, "ada", "1250.00"))
        insert.execute((2, "grace", "980.50"))

    # Batch-fetched rows (1 FFI crossing per batch via FfiRowBatch)
    rows = db.query_all("SELECT id, owner, balance FROM accounts ORDER BY id")
    for row in rows:
        print(row)  # (1, 'ada', Decimal('1250.00'))

# Embedded SQLite dialect (same engine, SQLite syntax & pragmas)
with amphora.open("./legacy.sqlite", dialect="sqlite") as sqlite_db:
    sqlite_db.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v BLOB)")
    sqlite_db.execute("INSERT INTO kv VALUES (?, ?)", ("hello", b"world"))
```

### 3.2 Async Cluster Client with Read-Your-Writes (`SessionToken`) & Closed-Timestamp Follower Reads

```python
import asyncio
import amphora

async def main() -> None:
    # Connect to a clustered Amphora deployment over post-quantum hybrid mTLS
    async with await amphora.connect_async(
        "amphora://db-cluster.internal:7432",
        dialect="postgres",
        tls_cert="/etc/amphora/client.pem",
        tls_key="/etc/amphora/client.key",
        tls_roots="/etc/amphora/ca.pem",
    ) as db:
        # Write on leader -> returns a lightweight SessionToken (group_epoch, commit_index)
        result = await db.execute(
            "UPDATE accounts SET balance = balance - $1 WHERE id = $2",
            ("50.00", 1),
        )
        token = result.session_token

        # Read-Your-Writes on ANY local follower (waits event-driven only until applied >= token)
        row = await db.query_one(
            "SELECT balance FROM accounts WHERE id = $1",
            (1,),
            consistency=amphora.Consistency.session(token),
        )
        print("Guaranteed fresh balance on follower:", row)

        # Zero-leader-RTT analytical / dashboard read at Closed Timestamp
        stats = await db.query_one(
            "SELECT count(*), sum(balance) FROM accounts",
            consistency=amphora.Consistency.closed_timestamp(),
        )
        print("Zero-RTT follower aggregate:", stats)

asyncio.run(main())
```

### 3.3 True Zero-Copy Apache Arrow Interop (Polars, DuckDB, PyArrow, NumPy, PyTorch)

Every Amphora query cursor implements the standard Python **Arrow PyCapsule Interface** (`__arrow_c_stream__` / `__arrow_c_schema__`), backed directly by [`crates/amphora-ffi/src/arrow_c.rs`](../crates/amphora-ffi/src/arrow_c.rs):

```python
import amphora
import polars as pl
import duckdb
import pyarrow as pa
import torch

with amphora.open("./telemetry.db", dialect="postgres") as db:
    stream = db.query_arrow(
        "SELECT sensor_id, ts, temperature, pressure "
        "FROM readings WHERE ts >= now() - INTERVAL '1 hour'"
    )

    # 1. Polars: zero bytes copied from Amphora's columnar slabs!
    df = pl.from_arrow(stream)
    print(df.group_by("sensor_id").agg(pl.col("temperature").mean()))

    # 2. DuckDB: query Amphora's Arrow stream directly in-memory
    stream2 = db.query_arrow("SELECT sensor_id, temperature FROM readings")
    con = duckdb.connect()
    summary = con.execute("SELECT sensor_id, quantile_cont(temperature, 0.99) FROM stream2 GROUP BY 1").fetchall()

    # 3. PyArrow -> NumPy -> PyTorch tensor (zero copy across all layers!)
    stream3 = db.query_arrow("SELECT embedding_x, embedding_y FROM features")
    table = pa.RecordBatchReader.from_stream(stream3).read_all()
    tensor_x = torch.from_numpy(table["embedding_x"].to_numpy(zero_copy_only=True))
```

### 3.4 Typed `Records` API: Compare-and-Swap (CAS) & Event-Driven Watches

For coordination state, leader leases, job queues, and configuration metadata where SQL parsing overhead is unnecessary, use Amphora's native `Records` namespace API (linearizable, MVCC-versioned by `Rev`):

```python
import asyncio
import amphora

async def lease_example() -> None:
    async with await amphora.open_async("./coord.db") as db:
        ns = db.namespace("orchestrator")

        # Atomic Compare-and-Swap: claim lock ONLY if key is absent
        try:
            rev = await ns.commit(
                conditions=[amphora.Cond.absent("leases", b"job-42")],
                writes=[amphora.Put("leases", b"job-42", b"worker-a")],
            )
            print(f"Acquired lease at revision {rev}")
        except amphora.ConflictError as err:
            print(f"Lost race on key {err.conflict_key!r} (SQLSTATE {err.sqlstate})")

        # Event-driven watch: wakes instantly via WakeBatcher (zero polling!)
        async for event in ns.watch("leases", after_rev=0):
            print(f"Revision {event.rev}: {event.key!r} -> {event.value!r}")
            break

asyncio.run(lease_example())
```

### 3.5 `<10 µs` Speculative Agent Branching (`O(1)` CoW Branches)

AI agents, CI sandboxes, and what-if planners can fork an entire multi-gigabyte database in **under 10 microseconds** (zero data copied — only the root epoch metadata pointer is cloned!), run arbitrary mutations/DDL, verify assertions, and either discard instantaneously or promote:

```python
import asyncio
import amphora

async def speculative_agent_plan() -> None:
    async with await amphora.open_async("./prod_mirror.db", dialect="postgres") as db:
        # O(1) Copy-on-Write branch — takes <10 µs regardless of DB size!
        async with await db.branch(name="agent-plan-7") as branch:
            await branch.execute("ALTER TABLE orders ADD COLUMN priority INT DEFAULT 0")
            await branch.execute("UPDATE orders SET priority = 1 WHERE total > 1000")

            check = await branch.query_one(
                "SELECT count(*) FROM orders WHERE priority = 1"
            )
            if check[0] > 0:
                print(f"Plan validated on {check[0]} rows — promoting cleanly!")
                # Optional: export validated SQL diff / merge cleanly
        # Exiting the `async with` block reclaims branch dirty pages in O(1)!

asyncio.run(speculative_agent_plan())
```

### 3.6 Streaming DBSP Incremental Materialized Views

Subscribe to live incremental deltas ($O(|\Delta|)$ compute per commit, never re-scanning base tables!):

```python
import asyncio
import amphora

async def watch_risk_dashboard() -> None:
    async with await amphora.open_async("./trading.db", dialect="postgres") as db:
        await db.execute("""
            CREATE INCREMENTAL VIEW high_exposure AS
            SELECT desk_id, SUM(notional) AS total_exposure
            FROM positions
            GROUP BY desk_id
            HAVING SUM(notional) > 1000000
        """)

        # Receives ONLY exact Z-set (+1 insert / -1 delete) row deltas on every commit!
        async for delta in db.subscribe_view("high_exposure"):
            for change in delta.changes:
                sign = "+" if change.weight > 0 else "-"
                print(f"[{delta.commit_rev}] {sign} desk={change.row[0]} exposure={change.row[1]}")

asyncio.run(watch_risk_dashboard())
```

### 3.7 Free-Threaded Python (PEP 703 No-GIL) Parallelism

On Python 3.13t / 3.14t (`python3.13t`), Amphora declares `Py_MOD_GIL_NOT_USED` and shares lock-free `SeqlockPagePool` + per-core read slots across OS threads with **linear multi-core scaling**:

```python
from concurrent.futures import ThreadPoolExecutor
import amphora

db = amphora.open("./hot.db", dialect="postgres")

def worker(worker_id: int) -> int:
    stmt = db.prepare("SELECT sum(balance) FROM accounts WHERE id BETWEEN $1 AND $2")
    total = 0
    for i in range(10_000):
        total += stmt.query_one((worker_id * 100, worker_id * 100 + 99))[0] or 0
    return total

# Scales across all physical cores with ZERO GIL contention!
with ThreadPoolExecutor(max_workers=8) as pool:
    results = list(pool.map(worker, range(8)))
```

---

## 4. TypeScript / Node.js / Bun / Deno SDK (`@amphora/db`) — Node-API v9

`@amphora/db` compiles via `napi-rs` against **Node-API v9** — one ABI-stable binary per OS/architecture that works seamlessly across **Node.js 20+**, **Bun**, and **Deno** without recompiling on V8 upgrades, with full `AsyncDisposable` (`await using`) resource management and zero-copy `TypedArray` / Arrow JS buffers.

### 4.1 Embedded & Remote TypeScript Quickstart

```typescript
import { Amphora, Consistency } from "@amphora/db";

// 1. Embedded PostgreSQL 19 dialect (in-process, zero daemon)
await using db = await Amphora.open("./app.db", { dialect: "postgres" });

await db.execute(`
  CREATE TABLE IF NOT EXISTS users (
    id         BIGINT PRIMARY KEY,
    email      TEXT UNIQUE NOT NULL,
    credits    BIGINT NOT NULL DEFAULT 0
  )
`);

// Prepared statement (compiled once, reused across calls with typed rows)
interface UserRow {
  id: bigint;
  email: string;
  credits: bigint;
}

await using upsert = db.prepare(
  "INSERT INTO users (id, email, credits) VALUES ($1, $2, $3) " +
  "ON CONFLICT (id) DO UPDATE SET credits = users.credits + EXCLUDED.credits"
);

await db.transaction(async (tx) => {
  await tx.run(upsert, [1n, "ada@example.com", 500n]);
  await tx.run(upsert, [2n, "linus@example.com", 250n]);
});

const users = await db.queryAll<UserRow>(
  "SELECT id, email, credits FROM users ORDER BY id"
);
console.log(users);
```

### 4.2 Remote Cluster with Read-Your-Writes (`SessionToken`) & Closed-Timestamp Reads

```typescript
import { Amphora, Consistency } from "@amphora/db";

await using cluster = await Amphora.connect("amphora://db.internal:7432", {
  dialect: "postgres",
  tls: {
    certPath: "/etc/amphora/client.pem",
    keyPath: "/etc/amphora/client.key",
    rootsPath: "/etc/amphora/ca.pem",
  },
});

// Mutate on leader and capture the exact causal SessionToken
const write = await cluster.execute(
  "UPDATE users SET credits = credits - $1 WHERE id = $2",
  [50n, 1n]
);

// Serve the next read on ANY local follower with guaranteed Read-Your-Writes
const fresh = await cluster.queryOne<{ credits: bigint }>(
  "SELECT credits FROM users WHERE id = $1",
  [1n],
  { consistency: Consistency.session(write.sessionToken) }
);

// Zero-leader-RTT follower read at the group's closed timestamp
const totals = await cluster.queryOne<{ total_users: bigint }>(
  "SELECT count(*) AS total_users FROM users",
  [],
  { consistency: Consistency.closedTimestamp() }
);
```

### 4.3 Zero-Copy Columnar `TypedArray` / Apache Arrow Streaming

Instead of allocating millions of JS objects on V8's garbage-collected heap, `queryColumns()` exposes Amphora's native columnar buffers directly as zero-copy `BigInt64Array` / `Float64Array` / `Uint8Array` views (external `ArrayBuffer` backed by `Arc`-pinned Rust memory, freed cleanly by Node-API finalizers):

```typescript
import { Amphora } from "@amphora/db";

await using db = await Amphora.open("./metrics.db", { dialect: "postgres" });

// Zero V8 object allocation per row — streams columnar TypedArrays directly!
let sum = 0;
let count = 0;
for await (const batch of db.queryColumns(
  "SELECT latency_us, payload_bytes FROM requests WHERE status = $1",
  [200]
)) {
  const latencies = batch.float64("latency_us"); // Zero-copy Float64Array view!
  for (let i = 0; i < latencies.length; i++) {
    sum += latencies[i];
  }
  count += latencies.length;
}
console.log(`Mean latency: ${(sum / count).toFixed(2)} us across ${count} rows`);
```

### 4.4 Typed `Records` CAS, Watches, Speculative Branches (`await using`) & Streaming DBSP

```typescript
import { Amphora, Cond, Put, ConflictError } from "@amphora/db";

await using db = await Amphora.open("./agent-state.db", { dialect: "postgres" });

// 1. Typed Records CAS + Event-Driven Watch (AsyncIterable via WakeBatcher)
const ns = db.namespace("agents");
try {
  const rev = await ns.commit({
    conditions: [Cond.absent("locks", Buffer.from("task-99"))],
    writes: [Put("locks", Buffer.from("task-99"), Buffer.from("agent-3"))],
  });
  console.log("Claimed lock at rev:", rev);
} catch (err) {
  if (err instanceof ConflictError) {
    console.warn("Race lost on key:", err.conflictKey, "SQLSTATE:", err.sqlstate);
  } else {
    throw err;
  }
}

// 2. <10 us O(1) Copy-on-Write Speculative Branch (auto-reclaimed on scope exit!)
{
  await using sandbox = await db.branch("simulation-42");
  await sandbox.execute("DELETE FROM tasks WHERE expired = true");
  const remaining = await sandbox.queryOne<{ n: bigint }>("SELECT count(*) AS n FROM tasks");
  console.log("Simulated remaining tasks:", remaining?.n);
} // <-- branch dirty pages reclaimed immediately in O(1); parent untouched!

// 3. Streaming DBSP Incremental View subscription
const controller = new AbortController();
for await (const delta of db.subscribeView("active_alerts", { signal: controller.signal })) {
  for (const { weight, row } of delta.changes) {
    console.log(weight > 0 ? "ALERT OPENED:" : "ALERT CLEARED:", row);
  }
}
```

### 4.5 Node.js `worker_threads` Sharing

In Node.js, a single embedded `Amphora` instance can share its underlying generational handle ID across `worker_threads` via `db.cloneHandle()`, allowing background workers to execute parallel queries against the exact same lock-free `SeqlockPagePool` without opening duplicate database files!

---

## 5. Rust Native SDK (`amphora` & `amphora-api`)

Rust callers link directly against [`crates/amphora`](../crates/amphora/src/lib.rs) and [`crates/api`](../crates/api/src/lib.rs) with **zero FFI overhead** — the exact same types power Amphora's own server daemon, deterministic simulator, and integration tests.

### 5.1 Embedded Local Database (SQL + Migrations + `Records` CAS)

```rust
use std::path::Path;
use std::time::{Duration, Instant};

use amphora::database::Database;
use amphora_api::{Cond, Migration, Put, Statement, Tx, Value};

fn main() -> Result<(), amphora_api::Refusal> {
    let deadline = || Instant::now() + Duration::from_secs(5);
    let db = Database::open(Path::new("./app.db"), deadline())?;

    // Idempotent, strictly verified migration (reusing a name with different SQL is refused!)
    db.migrate(
        Migration {
            name: "001_init".into(),
            sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)".into(),
        },
        deadline(),
    )?;

    // Parameterized SQL execution
    let result = db.execute(
        vec![Statement {
            sql: "INSERT INTO items (id, name) VALUES (?1, ?2)".into(),
            params: vec![Value::Integer(1), Value::Text("amphora".into())],
        }],
        deadline(),
    )?;
    assert_eq!(result.affected, 1);

    // Typed Records namespace with Compare-and-Swap
    let ns = db.namespace("coord")?;
    let tx = Tx {
        conds: vec![Cond::Absent {
            family: "leases".into(),
            key: b"leader".to_vec(),
        }],
        puts: vec![Put {
            family: "leases".into(),
            key: b"leader".to_vec(),
            value: b"node-1".to_vec(),
        }],
        deletes: vec![],
    };
    let rev = ns.commit(tx, deadline())?;
    println!("Committed Records CAS at revision {rev}");
    Ok(())
}
```

### 5.2 Opening a Replicated Multi-Fate Group & Session-Consistent Reads

```rust
use std::path::Path;
use std::time::{Duration, Instant};

use amphora::database::Database;
use amphora_api::replication::{Durability, Fates, QuorumPolicy, ReplicaConfig};
use amphora_api::{Statement, Value};

fn open_replicated_node() -> Result<Database, amphora_api::Refusal> {
    let deadline = || Instant::now() + Duration::from_secs(10);

    // 3 voters across 3 independent physical failure domains (fates 10, 20, 30)
    let config = ReplicaConfig {
        node_id: 1,
        voters: vec![1, 2, 3],
        learners: vec![],
        bootstrap: None,
    };

    // Fast ack once >= 2 distinct fates hold the write (or classic disk quorum, whichever wins!)
    let durability = Durability::Replicated(Fates {
        of: vec![(1, 10), (2, 20), (3, 30)],
        spanning: 2,
    });

    // Strict quorum protection: blocks 3->2 even-quorum cliffs & freezes eviction on partitions
    let policy = QuorumPolicy::strict();

    let db = Database::open_replicated_with_policy(
        Path::new("./node-1-data"),
        config,
        durability,
        policy,
        deadline(),
    )?;

    // Execute a write and read back with session RYW guarantee on any follower:
    let (res, token) = db.execute_session(
        vec![Statement {
            sql: "INSERT INTO ledger (id, amount) VALUES (?1, ?2)".into(),
            params: vec![Value::Integer(42), Value::Integer(1000)],
        }],
        deadline(),
    )?;
    let _ = res;

    // Causal Read-Your-Writes (event-driven wait on follower until commit_index reached)
    let _rows = db.query_session(token, deadline(), |conn| {
        conn.query_row("SELECT amount FROM ledger WHERE id = 42", [], |r| r.get::<_, i64>(0))
    })?;

    Ok(db)
}
```

---

## 6. Error Model, PostgreSQL 19 SQLSTATEs & Safe Retries

Every Amphora SDK exposes the **exact same 27 error categories** defined in [`crates/amphora-ffi/src/error.rs`](../crates/amphora-ffi/src/error.rs), paired with standard **PostgreSQL 19 `SQLSTATE` codes** (`vendor/postgres/src/backend/utils/errcodes.txt`, `REL_19_0`).

Knowing **which errors are safe to retry blindly** versus **which require reconciliation** is essential for correctness in any distributed database:

| `FfiErrorKind` | Python Class | TypeScript Class | PG 19 `SQLSTATE` | Safe to Retry Blindly? | Exact Action |
|---|---|---|---|---|---|
| `Serialization` | `SerializationError` | `SerializationError` | `40001` | **Yes** (whole txn) | Re-run the entire transaction closure with bounded exponential jitter |
| `Busy` | `BusyError` | `BusyError` | `55P03` | **Yes** (whole txn) | Contended lock held; retry with jitter (Wound-Wait prevents starvation) |
| `SnapshotTooOld` | `SnapshotTooOldError` | `SnapshotTooOldError` | `72000` | **Yes** (read txn) | Restart read on a fresh snapshot |
| `NotLeader` | `NotLeaderError` | `NotLeaderError` | `57P03` | **Yes** (reroute) | Refresh leader route (SDK auto-routes when connected to cluster) |
| `Unavailable` | `UnavailableError` | `UnavailableError` | `08006` | **Yes** (if idempotent / before submit) | Reconnect / fail over to healthy peer |
| `Conflict` | `ConflictError` | `ConflictError` | `40001` | **Application logic** | Records CAS condition failed on `err.conflict_key`; re-read & recompute |
| **`UnknownOutcome`** | **`UnknownOutcomeError`** | **`UnknownOutcomeError`** | **`08007`** | **NO! Reconcile first!** | Connection/leader died *after* submit; the commit **may have succeeded**! Check your idempotency key before retrying! |
| **`Timeout`** | **`TimeoutError`** | **`TimeoutError`** | **`57014`** | **NO on writes! Reconcile!** | Deadline elapsed; an already-submitted write may still commit |
| `Constraint` | `ConstraintError` | `ConstraintError` | `23000`/`23502`/`23503`/`23505`/`23514` | **No** | Fix violating input (unique, FK, NOT NULL, CHECK) |
| `SchemaChanged` | `SchemaChangedError` | `SchemaChangedError` | `0A000`/`42P01` | **Re-prepare** | Re-compile prepared statement against new schema |
| `Fenced` | `FencedError` | `FencedError` | `57P01` | **No (on this handle)** | Replica or shard span was fenced (reshard/stale term); reopen/reroute |
| `MemoryBudget` / `TooLarge` / `StorageFull` | `MemoryBudgetError` / `TooLargeError` / `StorageFullError` | `MemoryBudgetError` / `TooLargeError` / `StorageFullError` | `53200`/`54000`/`53100` | **No (shrink batch)** | Reduce batch size, close idle cursors, or free disk space |
| `Closed` | `ClosedError` | `ClosedError` | `08003` | **No** | Handle was closed or idle-reclaimed; open a fresh handle |
| `Corrupt` / `Io` / `Internal` | `CorruptError` / `IoError` / `InternalError` | `CorruptError` / `IoError` / `InternalError` | `XX001`/`58030`/`XX000` | **No** | Page an operator immediately; inspect disk/SMART and logs |

### Production-Grade Idempotent Transaction Helper (Python & TypeScript)

Notice how this helper handles **both** `SerializationError` (blind retry) and `UnknownOutcomeError` (safe idempotency-key reconciliation):

```python
import asyncio, random, uuid
import amphora

async def transfer_idempotent(
    db: amphora.AsyncDatabase,
    from_id: int,
    to_id: int,
    amount_cents: int,
    idempotency_key: str | None = None,
) -> str:
    key = idempotency_key or str(uuid.uuid4())
    for attempt in range(8):
        try:
            async with db.transaction() as tx:
                # 1. Record idempotency key atomically inside the SAME transaction
                inserted = await tx.execute(
                    "INSERT INTO idempotency_keys (key) VALUES ($1) ON CONFLICT DO NOTHING",
                    (key,),
                )
                if inserted.affected == 0:
                    return key  # Already committed on an earlier uncertain attempt!

                # 2. Perform the non-idempotent transfer
                await tx.execute(
                    "UPDATE accounts SET balance_cents = balance_cents - $1 WHERE id = $2",
                    (amount_cents, from_id),
                )
                await tx.execute(
                    "UPDATE accounts SET balance_cents = balance_cents + $1 WHERE id = $2",
                    (amount_cents, to_id),
                )
            return key
        except (amphora.SerializationError, amphora.BusyError, amphora.NotLeaderError):
            await asyncio.sleep((0.002 * (2 ** attempt)) * random.uniform(0.5, 1.5))
        except (amphora.UnknownOutcomeError, amphora.TimeoutError):
            # Safe to loop ONLY because idempotency_keys guards against double execution!
            await asyncio.sleep((0.01 * (2 ** attempt)) * random.uniform(0.5, 1.5))
    raise RuntimeError(f"transfer {key} exhausted retries")
```

```typescript
import {
  Amphora,
  SerializationError,
  BusyError,
  NotLeaderError,
  UnknownOutcomeError,
  TimeoutError,
} from "@amphora/db";
import { randomUUID } from "node:crypto";

export async function transferIdempotent(
  db: Amphora,
  fromId: bigint,
  toId: bigint,
  amountCents: bigint,
  idempotencyKey = randomUUID()
): Promise<string> {
  for (let attempt = 0; attempt < 8; attempt++) {
    try {
      await db.transaction(async (tx) => {
        const res = await tx.execute(
          "INSERT INTO idempotency_keys (key) VALUES ($1) ON CONFLICT DO NOTHING",
          [idempotencyKey]
        );
        if (res.affected === 0n) return; // Already committed!
        await tx.execute(
          "UPDATE accounts SET balance_cents = balance_cents - $1 WHERE id = $2",
          [amountCents, fromId]
        );
        await tx.execute(
          "UPDATE accounts SET balance_cents = balance_cents + $1 WHERE id = $2",
          [amountCents, toId]
        );
      });
      return idempotencyKey;
    } catch (err) {
      const retryable =
        err instanceof SerializationError ||
        err instanceof BusyError ||
        err instanceof NotLeaderError ||
        err instanceof UnknownOutcomeError ||
        err instanceof TimeoutError;
      if (!retryable || attempt === 7) throw err;
      const delayMs = 2 * 2 ** attempt * (0.5 + Math.random());
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  throw new Error(`transfer ${idempotencyKey} exhausted retries`);
}
```

---

## 7. Performance Anti-Patterns (And How to Fix Them)

| Anti-Pattern | Why It Hurts Performance | The Amphora Fix |
|---|---|---|
| **Looping `execute("INSERT ...")` without a transaction** | Every single statement triggers its own durable WAL commit + Raft consensus round trip | Batch 100–5,000 rows inside one `with db.transaction():` or use `executemany()` / `COPY` so all rows share **1 single group-commit flush** |
| **Re-parsing identical SQL strings inside a hot loop** | Pays parser + planner + VDBE compilation cost on every call | Call `db.prepare(sql)` once and reuse the prepared handle (also unlocks Copy-and-Patch JIT promotion after hot-loop threshold!) |
| **Pulling 1,000,000 rows as Python dicts or JS objects for analytics** | Allocates millions of Python/V8 heap objects and stalls GC | Use `db.query_arrow()` (Python `__arrow_c_stream__` → Polars/DuckDB/NumPy) or `db.queryColumns()` (JS zero-copy `TypedArray`) |
| **Polling a table with `SELECT ...` every 50 ms for state changes** | Burns CPU, I/O, and Raft `ReadIndex` heartbeats when nothing changed | Use **event-driven `ns.watch()`** for `Records` or **`db.subscribe_view()`** (streaming DBSP) — wakes in microseconds with 0 polling |
| **Sending read-only dashboard queries to the leader with `Linearizable`** | Consumes leader CPU and adds cross-region RTT for analytics that tolerate 100 ms freshness | Pass `Consistency.closed_timestamp()` for **0-leader-RTT local follower reads**, or `Consistency.session(token)` when you only need Read-Your-Writes |
| **Leaking open cursors, statements, or branches without `with` / `await using`** | Pins MVCC snapshot epochs (delaying garbage collection) and fills the bounded `HandleTable` (`MemoryBudgetError`) | Always scope handles with Python `with` / `async with` or TypeScript `using` / `await using` |
| **Using `SELECT` + compute + `UPDATE` on hot global counters under 500 writers** | Turns an associative counter into a read-modify-write conflict hotspot | Use direct atomic `UPDATE counters SET n = n + $1 WHERE id = $2` — Amphora's **Escrow / Bamboo** engine detects commutative delta updates automatically and achieves near-zero aborts! |
| **Blindly retrying `UnknownOutcomeError` without an idempotency key** | Can execute non-idempotent financial/billing mutations **twice**! | Always write an idempotency key inside the same transaction (or use `Records` `Cond::Absent`) before retrying `UnknownOutcome` / `Timeout` |
