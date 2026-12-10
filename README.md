# amphora

**SQLite's simplicity. PostgreSQL's power. Multi-core and distributed scale — in one self-contained binary.**

Embed Amphora directly in your app like SQLite with zero server setup, point any PostgreSQL 19 client at it over the wire, or link nodes into a fault-tolerant Raft cluster. Same binary, same engine, zero cloud lock-in.

[Quickstart](#try-it-in-60-seconds) · [Why Amphora](#why-use-amphora) · [Build from Source](#from-a-clone-to-a-working-amphora) · [Hands-On Labs](docs/LABS_AND_DEMOS.md) · [Documentation](#explore-the-docs)

---

## Why Use Amphora?

Most teams end up duct-taping four systems together: SQLite for local dev, PostgreSQL for production, Redis or Kafka for reactive updates, and a separate analytical store once queries slow down. Amphora replaces that glue with one fast, self-tuning database.

- **No single-writer wall.** Embedded databases are effortless until concurrency hits `SQLITE_BUSY`. Amphora runs parallel, multi-core reads and writes on a single machine — measured at **53.75M SQL reads/s** and **4.45M durable (`F_FULLFSYNC`) writes/s** — with zero GC pauses and zero hot-path locks.
- **Speak PostgreSQL 19 or SQLite — use your existing tools.** Connect `psql`, `pgbench`, `psycopg`, `pgx`, SQLAlchemy, Drizzle, or Prisma directly over the PostgreSQL 19.0 wire protocol, or embed Amphora in-process with lightweight SQLite semantics and atomic batches — plus typed compare-and-set `Records` with built-in cryptographic audit proofs.
- **Start on one file, scale to a cluster without rewriting your app.** Begin locally with `Database::open` or standalone `amphora start` (which runs a single Versioned node). When you need high availability, pass `--peers` on a fresh data directory for Raft replication (restarting an existing standalone folder with `--peers` is refused for Versioned storage and fenced for Store storage without an explicit bootstrap source; see [`docs/design/daemon.md`](docs/design/daemon.md)), adding `--cert`, `--key`, and `--roots` for post-quantum hybrid peer mTLS 1.3 — no Docker Compose stack, no external coordinator, no required cloud service.
- **Built for AI agents and reactive apps from day one.**
  - **Instant `<10 µs` database branches:** Let parallel agents explore competing plans, dry-run migrations, or isolate risky work against live data with zero bytes copied — merge atomically if it succeeds, drop in microseconds if it fails.
  - **Live reactive queries:** Stream incremental SQL view changes in `<1 ms` with zero polling loops and zero external CDC pipeline.
  - **Zero-copy analytics:** Pass transactional query results straight into Polars, DuckDB, PyArrow, or PyTorch via the Arrow C Data Interface with no ETL lag.
- **Zero tuning knobs, 100% sovereign.** No 80-line config file to babysit: Amphora measures your CPU cores, memory ceiling, page size, and disk flush speed at startup and tunes itself continuously. Runs offline on bare metal, VMs, Firecracker microVMs, and containers.
- **Verified like avionics.** Zero `unwrap()` or panics in production code, strict byte-bounded memory with typed refusals, deterministic fault simulation, 10,000-seed power-cut crash injection, and Elle strict-serializability checking.

---

## Try It in 60 Seconds

### 1. Run a zero-config PostgreSQL 19 server

```sh
# Start one self-contained server (PostgreSQL 19 wire + native protocol + Prometheus /metrics)
amphora start --data ./mydb --pg 127.0.0.1:5432 --listen 127.0.0.1:7401 --metrics 127.0.0.1:9100

# Connect with any standard PostgreSQL client
psql "postgres://127.0.0.1:5432/main"
```

Or run one-off SQL and a quick local throughput check straight from the CLI:

```sh
amphora sql ./mydb/postgres.db --dialect postgres -c "SELECT 'hello from Amphora'"
amphora bench --rows 10000
```

### 2. Embed directly in your app (zero server, zero network hops)

**Rust** ([`crates/amphora/examples/quickstart.rs`](crates/amphora/examples/quickstart.rs)):

```rust
use std::time::{Duration, Instant};
use amphora::database::Database;
use amphora_api::{Migration, Statement, Value};

let deadline = Instant::now() + Duration::from_secs(30);
let db = Database::open("./notes.db", deadline)?;

db.migrate(Migration {
    name: "001-notes".into(),
    sql: "CREATE TABLE notes(id INTEGER PRIMARY KEY, text TEXT NOT NULL)".into(),
}, deadline)?;

let rows = db.execute(vec![
    Statement { sql: "INSERT INTO notes(text) VALUES (?1)".into(), params: vec![Value::Text("hello".into())] },
    Statement { sql: "SELECT id, text FROM notes ORDER BY id".into(), params: vec![] },
], deadline)?;
```

**Python & TypeScript** *(see the full [SDK Guide](docs/SDKS.md) for zero-copy Arrow, No-GIL Python, and Node/Bun/Deno)*:

```python
async with await amphora.open("./agent.db", dialect="postgres") as db:
    async with await db.branch("try-plan-a") as b:
        await b.execute("UPDATE tasks SET status = $1 WHERE id = $2", ("running", 1))
        await b.merge()  # Atomic conflict-checked merge; auto-dropped in <10 us on exception!
```

```typescript
await using db = await open("./agent.db", { dialect: "sqlite" });
await using branch = await db.branch("try-plan-a");
await branch.execute("UPDATE tasks SET status = ?1 WHERE id = ?2", ["running", 1]);
await branch.merge();
```

### 3. Grow into a fault-tolerant 3-node cluster (same binary)

```sh
# Run a live 3-node mTLS Raft cluster locally with one script (plus 7 interactive chaos fire drills):
bash scripts/cluster.sh

# Or launch individual nodes directly. Every node must hold the same `secret` file: a node started
# without one makes its own, and the others refuse it.
(umask 077 && mkdir -p n1 n2 n3 && openssl rand -hex 32 | tee n1/secret n2/secret n3/secret > /dev/null)
PEERS=1@127.0.0.1:7401,2@127.0.0.1:7402,3@127.0.0.1:7403
amphora start --data ./n1 --node 1 --peers "$PEERS" --listen 127.0.0.1:7401 --pg 127.0.0.1:5433 &
amphora start --data ./n2 --node 2 --peers "$PEERS" --listen 127.0.0.1:7402 --pg 127.0.0.1:5434 &
amphora start --data ./n3 --node 3 --peers "$PEERS" --listen 127.0.0.1:7403 --pg 127.0.0.1:5435 &

# Any node takes reads and writes:
psql "postgresql://amphora:amphora@127.0.0.1:5434/amphora" -c "SELECT 1"
```

---

## One Binary, Every Scale

| Stage | How You Run It | What You Get |
|---|---|---|
| **Embedded** | `Database::open(...)` / Python / TS | In-process, zero server threads, multi-core parallel writes, `<5 ms` startup |
| **Single Server** | `amphora start --data ./db` | Drop-in PG 19 + SQLite + `Records`, `/metrics` + `/healthz`, online `backup`/`restore` |
| **Replicated Cluster** | `amphora start --node 1 --peers ... [--cert ... --key ... --roots ...]` | Raft + Lifeguard + Late Homework, PQ hybrid peer mTLS 1.3 (with `--cert`, `--key`, `--roots`), cross-group Parallel Commits, fenced resharding |
| **Sovereign Fleet** | [Planet-Scale Design](docs/design/DISTRIBUTED.md) | 5-role disaggregation, built-in LRC/Clay erasure-coded storage, F1 online schema, SPIFFE identity, zero cloud dependency |

### Supported Platforms

| OS | Architectures | Native I/O & Durability |
|---|---|---|
| **Linux** *(ext4, xfs, btrfs, zfs)* | `amd64`, `arm64` | `io_uring` registered buffers + NVMe FDP hints + `epoll` (POSIX fallback) |
| **macOS** *(Apple Silicon only; Intel unsupported)* | `arm64` | `16 KiB`-aligned slabs + `F_BARRIERFSYNC` / `F_FULLFSYNC` + `kqueue` |
| **Windows** *(NTFS, ReFS)* | `amd64`, `arm64` | `CreateIoRing` registered buffers (IOCP fallback) + `FlushFileBuffers` |

---

## From a clone to a working Amphora

These steps take a fresh machine (Linux `amd64`/`arm64`, macOS `arm64`, or Windows `amd64`/`arm64`) to a built and tested Amphora. Each says what you see when it worked.

### 1. Prerequisites

- **git**, with access to `github.com/hyper-light/amphora`.
- **rustup** (https://rustup.rs) — `rust-toolchain.toml` pins the exact toolchain, `rustfmt`, `clippy`, and cross-targets automatically.
- **A C compiler and linker** (`build-essential` on Debian/Ubuntu, `xcode-select --install` on macOS, Visual Studio Build Tools on Windows).
- **python3** (for `scripts/vendor.py` and `scripts/test_requirements.py`) and **bash** (Git Bash on Windows).
- **Disk:** a debug build and test artifacts take several GB under `target/` (set `CARGO_TARGET_DIR` if needed).

### 2. Clone & Build

```sh
git clone git@github.com:hyper-light/amphora.git
cd amphora
cargo build --release      # target/release/amphora (or target/release/amphora.exe on Windows)
target/release/amphora --version
```

Everything builds from the clone (`crates/` + `vendor/`); nothing else to fetch by hand. Worked when it prints `amphora 0.1.0 (unknown commit)`.

### 3. A working Amphora

```sh
mkdir -p ~/.cache/amphora-try
cargo run -p amphora --example quickstart -- ~/.cache/amphora-try/notes.db
```

[`crates/amphora/examples/quickstart.rs`](crates/amphora/examples/quickstart.rs) opens a database file, applies a named migration once, inserts a row, and reads all rows back in one atomic batch. Worked when it prints `[Integer(1), Text("hello from Amphora")]` (each subsequent run appends a new row).

### 4. Test

```sh
cargo test -p amphora --locked                       # core crate tests
cargo test -p amphora --locked --test design_index   # docs/design.md verification
bash scripts/gates.sh                                # full CI gate suite
```

`scripts/gates.sh` runs requirements checks, `rustfmt`, cross-platform `clippy` (Linux, macOS `arm64`, Windows), zero-panic production checks (`scripts/check-production.sh`), the full workspace test suite, corpus checks, and vendoring verification. Worked when it exits `0`.

---

## Explore the Docs

Pick your path depending on what you want to do next:

### Use & Operate Amphora
| Guide | What's Inside |
|---|---|
| [Hands-On Labs & Demos](docs/LABS_AND_DEMOS.md) | 10 runnable labs: 1→1,024-client scaling, agent swarms, 3-node chaos drills, multi-region & power-cut testing |
| [SDK & Driver Guide](docs/SDKS.md) | Rust, Python (No-GIL + Polars/Arrow), and TypeScript (Node/Bun/Deno) patterns, branches, live views, error handling |
| [Configuration & Operations](docs/CONFIGURATION_AND_TUNING.md) | CLI reference, zero-constant self-tuning, PQ hybrid mTLS 1.3, OS tuning, `/metrics`, and incident playbooks |

### Understand How It Works
| Guide | What's Inside |
|---|---|
| [Architecture Guide](docs/ARCHITECTURE.md) | The big picture: end-to-end "Life of a Query / Write / Branch" walkthroughs and core design principles |
| [Database Internals](docs/INTERNALS.md) | Reads, writes, 14 fast paths, query planner, seqlock B-link storage, concurrency protocols, JIT, columnar, and Merkle audit |
| [Distributed Systems & Raft](docs/DISTRIBUTED_ARCHITECTURE.md) | First-principles Raft guide, Lifeguard, Late Homework, Quorum Patience, Parallel Commits, Detock, and failure runbooks |
| [Engineering Deep Dives](docs/deep-dives/README.md) | Flamegraphs, AArch64 Copy-and-Patch disassembly, cache-line proofs, and real stall telemetry ([01](docs/deep-dives/01-zero-lock-storage-and-memory-physics.md) · [02](docs/deep-dives/02-writes-concurrency-and-the-fsync-law.md) · [03](docs/deep-dives/03-query-planner-copy-and-patch-and-fastlanes.md) · [04](docs/deep-dives/04-raft-lifeguard-late-homework-and-scale.md)) |

### Design Specifications & Repository Map
| Path | What's Inside |
|---|---|
| [docs/design/DISTRIBUTED.md](docs/design/DISTRIBUTED.md) | Sovereign planet-scale design & phased plan (Phases 14–18: 1 → 1,000,000+ nodes, zero cloud dependency) |
| [docs/CONCURRENCY_DESIGN.md](docs/CONCURRENCY_DESIGN.md) · [Part 2](docs/CONCURRENCY_DESIGN_PT2.md) | Full phased concurrency, storage, execution, binary, and bindings specifications (Phases 0–13) |
| [docs/design.md](docs/design.md) · [`docs/design/`](docs/design/) | Decision index and area-by-area architecture decision records verified by CI |
| [`CLAUDE.md`](CLAUDE.md) · [`STATUS.md`](STATUS.md) | Non-negotiable engineering rules (zero panics, bounded resources, determinism) and live implementation status |
| [`crates/`](crates/) · [`vendor/`](vendor/) · [`bench/`](bench/) | Core binary/engine/PG/columnar/erasure/FFI crates, vendored `hyper-raft` + PG 19 grammar, and paired benchmarks |

MIT licensed ([`LICENSE`](LICENSE)).
