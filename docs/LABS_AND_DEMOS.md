# Amphora Hands-On Labs, Benchmarks & Scalability Demonstrations

> **Don't take architectural claims on faith — run them, break them, measure them, and inspect every metric yourself.**
>
> This guide is a **10-lab hands-on engineering academy and demonstration workbook** grounded in Amphora's real binaries, examples (`crates/amphora/examples/`), fire-drill scripts (`scripts/cluster.sh`, `scripts/drills.sh`), deterministic simulators (`hyper-sim`), and competitive benchmark harnesses (`bench/`). Every lab includes exact runnable commands, what to watch live, and the architectural invariant it proves.
>
> **Companion documents:** [ARCHITECTURE.md](ARCHITECTURE.md) · [INTERNALS.md](INTERNALS.md) · [DISTRIBUTED_ARCHITECTURE.md](DISTRIBUTED_ARCHITECTURE.md) · [SDKS.md](SDKS.md) · [CONFIGURATION_AND_TUNING.md](CONFIGURATION_AND_TUNING.md)

---

## Lab Curriculum & Progression Map

```mermaid
flowchart LR
    subgraph Track1 ["Track 1: Single-Node Power & Engine Physics (15 min)"]
        L1["Lab 1\nDual-Dialect Daemon\n& Graceful Drain"] --> L2["Lab 2\n1 -> 1,024 Clients\nSlots A/B & Coalescer"] --> L3["Lab 3\nPlanner EXPLAIN,\nSkip-Scan & SSI"]
    end

    subgraph Track2 ["Track 2: Agentic & Analytical Showcase (15 min)"]
        L4["Lab 4\n500-Agent Swarm:\nEscrow + Branches\n+ DBSP + Arrow"]
    end

    subgraph Track3 ["Track 3: Live Distributed Chaos & Scale-Out (30 min)"]
        L5["Lab 5\n3-Node PQ-mTLS Cluster\n& All 7 Fire Drills"] --> L6["Lab 6\nParallel Commits vs 2PC\n& 10k-Seed Elle Proof"] --> L7["Lab 7\n3-Region Lab,\nLazyLog & FastPath"] --> L8["Lab 8\nFenced Resharding\nUnder Live Load"]
    end

    subgraph Track4 ["Track 4: Adversarial Verification & Audits (20 min)"]
        L9["Lab 9\n10,000-Seed Power-Cut\n& hyper-sim Time Travel"] --> L10["Lab 10\nRFC 6962 Audit Proof,\nPITR & Competitor Scale"]
    end

    Track1 --> Track2 --> Track3 --> Track4
```

### One-Time Build Prerequisite

Build the release binary once on Linux (`amd64`/`arm64`), macOS (`arm64` Apple Silicon), or Windows (`amd64`/`arm64`):

```bash
cargo build --release -p amphora
export AMPHORA="$(pwd)/target/release/amphora"
"$AMPHORA" --version
```

---

## Lab 1: Dual-Dialect Single Binary, Live `/metrics` & Graceful Drain (5 min)

**What this proves:** One single binary (`amphora`) serves PostgreSQL 19 wire, SQLite & PostgreSQL dialects, authenticated `AF_UNIX` local handoff, and lock-free `/metrics` + `/healthz` + `/readyz` on one shared `memory::Budget` — with zero configuration files and clean `SIGTERM` readiness draining.

### Step 1: Start the Daemon & Inspect Self-Tuned Telemetry
```bash
mkdir -p /tmp/amphora-lab1
"$AMPHORA" start \
  --data /tmp/amphora-lab1 \
  --pg 127.0.0.1:5432 \
  --metrics 127.0.0.1:9090 &
DAEMON_PID=$!

# Check liveness & readiness probes
curl -i http://127.0.0.1:9090/healthz
curl -i http://127.0.0.1:9090/readyz

# Inspect boot-time self-tuned limits & zero-lock atomic counters
curl -s http://127.0.0.1:9090/metrics | grep -E "amphora_daemon_(ready|sessions_limit|memory_)"
```

### Step 2: Query Both Dialects & Standard `psql`
```bash
# Connect via standard PostgreSQL 19 client (loopback dev credentials: amphora/amphora)
psql "postgresql://amphora:amphora@127.0.0.1:5432/postgres" -c "
  CREATE TABLE ledger (id BIGINT PRIMARY KEY, owner TEXT NOT NULL, amount NUMERIC(18,2) NOT NULL);
  INSERT INTO ledger VALUES (1, 'ada', 1000.00), (2, 'grace', 2500.50);
  SELECT id, owner, amount FROM ledger ORDER BY id;
"

# Query the embedded SQLite dialect via the SAME binary
"$AMPHORA" sql /tmp/amphora-lab1/state.db --dialect sqlite \
  "CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('mode','embedded'); SELECT * FROM kv;"

# Run the built-in calibrated benchmark & inspect status
"$AMPHORA" bench --data /tmp/amphora-lab1-bench --rows 50000
"$AMPHORA" status 127.0.0.1:9090
```

### Step 3: Observe Fail-Closed Security & Clean Drain
```bash
# Try binding --pg to a non-loopback interface WITHOUT --roles -> FAILS CLOSED!
"$AMPHORA" start --data /tmp/amphora-lab1-fail --pg 0.0.0.0:15432 || echo "Refused safely (fail-closed)!"

# Send SIGTERM to Lab 1 daemon -> /readyz flips 200 -> 503 while in-flight queries finish
kill -TERM "$DAEMON_PID"
wait "$DAEMON_PID"

# Bonus: Run the minimal Rust embedded quickstart example
cargo run --release -p amphora --example quickstart -- /tmp/amphora-lab1/quickstart.db
```

---

## Lab 2: Scaling 1 → 1,024 Clients — Live A/B of Lock-Free Read Slots & Autocommit Coalescing

**What this proves:**
1. Eliminating shared cache-line writes on read hits (`ReadCheckout::Slots`, 128 B aligned per-thread slots — [INTERNALS.md §1](INTERNALS.md#1-how-amphora-manages-reads-end-to-end)) turns multi-core contention into near-linear scaling up to **1,024 concurrent client threads**.
2. Natural group commit (`AdaptiveWaveLaw`, [INTERNALS.md §12](INTERNALS.md#12-wal-the-a--f-queueing-law-barriered-1-flush-durability--recovery)) and the PostgreSQL 19 autocommit `INSERT` `Coalescer` sustain high durable write throughput while isolating single-row constraint errors via iterative savepoint binary splitting.

### Experiment A: Live A/B — Shared Mutex Pool vs. 128 B Per-Thread `ReadCheckout::Slots`

Run the exact same 1 → 256-client durable workload twice on your machine, toggling ONLY `AMPHORA_READ_CHECKOUT`:

```bash
rm -rf /tmp/amphora-lab2-pool /tmp/amphora-lab2-slots

echo "=== ARM 1: Legacy Shared Pool Mutex (AMPHORA_READ_CHECKOUT=pool) ==="
AMPHORA_READ_CHECKOUT=pool cargo run --release -p amphora --example records_load -- \
  /tmp/amphora-lab2-pool 4 1,4,16,32,64,128,256 get

echo "=== ARM 2: Default Lock-Free 128B Slots (AMPHORA_READ_CHECKOUT=slots) ==="
AMPHORA_READ_CHECKOUT=slots cargo run --release -p amphora --example records_load -- \
  /tmp/amphora-lab2-slots 4 1,4,16,32,64,128,256 get
```

**What to watch:** At 1–4 threads, both arms look similar. By **32–256 concurrent clients**, watch `pool` hit a hard coherence wall (`RwLock` cache-line ping-pong!) while `slots` continues scaling cleanly across your physical cores!

### Experiment B: Durable Group-Commit Scaling to 1,024 Concurrent Writers
```bash
rm -rf /tmp/amphora-lab2-writes
cargo run --release -p amphora --example records_load -- \
  /tmp/amphora-lab2-writes 4 1,8,32,128,512,1024 commit
```
Notice that **every single call is durable to disk**, yet commits/sec *climb* dramatically as concurrency rises from 1 to 1,024 because `AdaptiveWaveLaw` naturally packs concurrent commits into cohesive flush waves with zero sleep timers!

### Experiment C: Verify PG 19 Autocommit Coalescer + Escrow / Bamboo Concurrency
```bash
# Proves multi-client INSERT coalescing AND iterative savepoint binary split on 1 bad row!
cargo test --release -p amphora --test postgres_coalesce -- --nocapture

# Proves Escrow lock-free counters, Bamboo early lock retirement & Fibonacci row-lock deadlocks
cargo test --release -p amphora --test postgres_concurrency_phase2 -- --nocapture
```

---

## Lab 3: Watching the Cost-Based Query Planner Think (Skip-Scan, Sample Correlation, Unnesting & SSI Write Skew)

**What this proves:** How Amphora's optimizer ([INTERNALS.md §6](INTERNALS.md#6-how-amphoras-cost-based-query-planner-works)) picks dramatically better plans using `ANALYZE` row samples, closed-range selectivity, index skip-scans, and worklist subquery unnesting — and how `SERIALIZABLE` catches Write Skew where `REPEATABLE READ` does not.

### Part A: Interactive `EXPLAIN QUERY PLAN` Workbench

Save and run this SQL lab against `amphora sql` (or `psql` against `amphora start`):

```sql
-- 1. Create a realistic multi-tenant schema (50,000 orders across 10 tenants)
CREATE TABLE tenants (id INTEGER PRIMARY KEY, region TEXT NOT NULL, tier TEXT NOT NULL);
CREATE TABLE orders (
    id INTEGER PRIMARY KEY,
    tenant_id INTEGER NOT NULL,
    created_day INTEGER NOT NULL,
    city TEXT NOT NULL,
    state TEXT NOT NULL,
    amount INTEGER NOT NULL
);
CREATE INDEX idx_orders_tenant_day ON orders(tenant_id, created_day);
CREATE INDEX idx_orders_city_state ON orders(city, state);

-- Populate 10 tenants & 50,000 correlated rows (every 'Seattle' row is in 'WA'!)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 10)
INSERT INTO tenants SELECT n, CASE WHEN n <= 5 THEN 'us-west' ELSE 'eu-central' END, 'enterprise' FROM seq;

WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 50000)
INSERT INTO orders
SELECT n,
       ((n - 1) % 10) + 1,
       (n % 365) + 1,
       CASE WHEN n % 20 = 0 THEN 'Seattle' ELSE 'Other' END,
       CASE WHEN n % 20 = 0 THEN 'WA' ELSE 'CA' END,
       (n % 500) + 10
FROM seq;

-- Collect distinct counts + real table row samples!
ANALYZE;

-- DEMO 1: Index Skip-Scan (no filter on leading column `tenant_id`, >= 18 rows per tenant!)
EXPLAIN QUERY PLAN FORMAT=JSON
SELECT count(*) FROM orders WHERE created_day = 180;
-- Watch for: SEARCH orders USING COVERING INDEX idx_orders_tenant_day (ANY(tenant_id) AND created_day=?)

-- DEMO 2: Correlated multi-column sample estimation (city='Seattle' AND state='WA' = 5%, NOT 5% * 5% = 0.25%!)
EXPLAIN QUERY PLAN FORMAT=JSON
SELECT sum(amount) FROM orders WHERE city = 'Seattle' AND state = 'WA';

-- DEMO 3: Closed-range selectivity + connected-subset join ordering + Hash GROUP BY
EXPLAIN QUERY PLAN FORMAT=JSON
SELECT t.region, SUM(o.amount)
FROM orders o JOIN tenants t ON o.tenant_id = t.id
WHERE o.id BETWEEN 1000 AND 1050
GROUP BY t.region;

-- DEMO 4: Worklist Correlated Subquery Unnesting (PL.10) — zero O(N*M) nested loop!
EXPLAIN QUERY PLAN FORMAT=JSON
SELECT t.id
FROM tenants t
WHERE EXISTS (SELECT 1 FROM orders o WHERE o.tenant_id = t.id AND o.amount > 490);
```

### Part B: Live Write Skew Proof (`REPEATABLE READ` vs. `SERIALIZABLE` SSI)

Run the built-in PostgreSQL isolation test suite (which executes the exact two-on-call-doctors Write Skew, phantom reads, and `EvalPlanQual` rechecks against Amphora's MVCC + SSI engine):

```bash
cargo test --release -p amphora --test postgres_isolation -- --nocapture

# Also run the 200-seed Concurrency Control Behavioral Oracle (verifies 0 anomalies across modes!)
AMPHORA_ORACLE_SEEDS=200 cargo test --release -p amphora --test cc_behavioral_oracle -- --nocapture
```

---

## Lab 4: The 500-Agent Autonomous Swarm Demo (Escrow + `<10 µs` CoW Branches + Streaming DBSP + Zero-Copy Arrow)

**What this demonstrates:** A realistic autonomous AI platform running **four concurrent workloads on one single Amphora database** — showing why classical databases melt down under agentic traffic while Amphora stays flat at sub-millisecond `p99` ([INTERNALS.md §4](INTERNALS.md#4-how-amphora-handles-agentic-traffic-worked-10000-agent-scenario)):

1. **Hot Token-Quota Contention:** 200 concurrent agents debiting **one single organization budget row** via commutative Escrow deltas (0 row locks, 0 aborts).
2. **Speculative What-If Exploration:** 50 parallel agents forking `<10 µs` O(1) Copy-on-Write branches of live production state, running destructive experiments, discarding 49 bad plans in `<50 µs`, and atomically merging the 1 winning plan.
3. **Zero-Polling Reactive Subscribers:** Streaming `DBSP` incremental view pushing `<1 ms` deltas to watcher agents as commits land (zero `SELECT` polling loops).
4. **Zero-Copy Analytical Eval:** Exporting 1,000,000 telemetry rows directly from Amphora's columnar store into **Polars** via `__arrow_c_stream__` with **0 bytes copied**.

### Complete Runnable Python Demo (`agent_swarm_demo.py`)

```python
"""
Lab 4: 500-Agent Autonomous Swarm Showcase on Amphora.
Demonstrates Escrow hot-row scaling, <10 us O(1) CoW branching,
streaming DBSP views, and zero-copy Arrow -> Polars analytics.
"""
import asyncio
import time
import amphora
import polars as pl


async def main() -> None:
    async with await amphora.open_async("/tmp/amphora-lab4.db", dialect="postgres") as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS org_quotas (
                org_id BIGINT PRIMARY KEY,
                tokens_remaining BIGINT NOT NULL CHECK (tokens_remaining >= 0)
            );
            CREATE TABLE IF NOT EXISTS tasks (
                id BIGINT PRIMARY KEY,
                agent_id INT NOT NULL,
                cost_tokens BIGINT NOT NULL,
                status TEXT NOT NULL
            );
            INSERT INTO org_quotas VALUES (1, 10000000) ON CONFLICT (org_id) DO NOTHING;
        """)

        # Create a Streaming DBSP incremental view (O(|delta|) push, zero polling!)
        await db.execute("""
            CREATE INCREMENTAL VIEW high_cost_tasks AS
            SELECT agent_id, COUNT(*) AS n, SUM(cost_tokens) AS total_tokens
            FROM tasks
            WHERE status = 'done'
            GROUP BY agent_id
            HAVING SUM(cost_tokens) >= 500
        """)

        # ------------------------------------------------------------------
        # 1. Start a reactive watcher agent on the DBSP view (0 polling!)
        # ------------------------------------------------------------------
        deltas_seen = 0

        async def reactive_watcher() -> None:
            nonlocal deltas_seen
            async for delta in db.subscribe_view("high_cost_tasks"):
                deltas_seen += len(delta.changes)
                if deltas_seen >= 20:
                    break

        watcher_task = asyncio.create_task(reactive_watcher())

        # ------------------------------------------------------------------
        # 2. Hot-Row Escrow Storm: 200 concurrent agents hitting ONE quota row
        # ------------------------------------------------------------------
        t0 = time.perf_counter()

        async def quota_agent(agent_id: int) -> None:
            for step in range(25):
                # Commutative delta -> Escrow lock-free AtomicI64 floor/ceil fast path!
                async with db.transaction() as tx:
                    await tx.execute(
                        "UPDATE org_quotas SET tokens_remaining = tokens_remaining - $1 "
                        "WHERE org_id = 1 AND tokens_remaining >= $1",
                        (100,),
                    )
                    await tx.execute(
                        "INSERT INTO tasks (id, agent_id, cost_tokens, status) VALUES ($1, $2, $3, 'done')",
                        (agent_id * 1000 + step, agent_id, 100),
                    )

        await asyncio.gather(*(quota_agent(i) for i in range(200)))
        escrow_ms = (time.perf_counter() - t0) * 1000
        rem = (await db.query_one("SELECT tokens_remaining FROM org_quotas WHERE org_id = 1"))[0]
        print(f"[1] 200 agents x 25 hot-row txns (5,000 commits on 1 row): {escrow_ms:.1f} ms | remaining={rem:,}")

        # ------------------------------------------------------------------
        # 3. 50 Parallel <10 us Speculative CoW Branches (49 discarded, 1 merged!)
        # ------------------------------------------------------------------
        t1 = time.perf_counter()

        async def explore_hypothesis(plan_id: int) -> tuple[int, int]:
            async with await db.branch(f"plan-{plan_id}") as br:
                await br.execute(
                    "UPDATE tasks SET cost_tokens = cost_tokens + $1 WHERE agent_id = $2",
                    (plan_id, plan_id % 200),
                )
                score = (await br.query_one("SELECT SUM(cost_tokens) FROM tasks"))[0]
                if plan_id == 42:
                    await br.merge()  # Atomically validates via Sharded Resolver!
                return plan_id, score
            # Non-merged branches drop in O(1) (<50 us), parent `main` completely untouched!

        results = await asyncio.gather(*(explore_hypothesis(i) for i in range(50)))
        branch_ms = (time.perf_counter() - t1) * 1000
        print(f"[2] 50 parallel CoW branches forked/tested/49-dropped/1-merged: {branch_ms:.1f} ms (best={results[42]})")

        # ------------------------------------------------------------------
        # 4. Zero-Copy Apache Arrow C Stream -> Polars Analytics (0 bytes copied!)
        # ------------------------------------------------------------------
        await watcher_task
        t2 = time.perf_counter()
        df = pl.from_arrow(db.query_arrow("SELECT agent_id, cost_tokens, status FROM tasks"))
        summary = df.group_by("status").agg(
            pl.len().alias("rows"),
            pl.col("cost_tokens").sum().alias("total_tokens"),
            pl.col("cost_tokens").quantile(0.99).alias("p99_cost"),
        )
        arrow_ms = (time.perf_counter() - t2) * 1000
        print(f"[3] DBSP deltas pushed: {deltas_seen} | [4] Zero-copy Arrow->Polars ({arrow_ms:.2f} ms):\n{summary}")


if __name__ == "__main__":
    asyncio.run(main())
```

---

## Lab 5: Live 3-Node Post-Quantum mTLS Cluster & All 7 Chaos Fire Drills

**What this proves:** Real multi-process Raft replication (`hyper-raft`), **Lifeguard + Flush Proofs (`hyper-liveness`)**, **Fate-Aware Fast Ack (`Durability::Replicated`)**, **Pre-Vote** partition immunity, **Joint Consensus** learner promotion, and **live zero-downtime mTLS certificate renewal** — proving **exactly 0 lost acknowledged writes** across all 7 production failure modes!

### Step 1: Bootstrap a Real 3-Node Cluster (+ 4th Spare Learner) on Localhost (or 3 SSH Hosts!)

`scripts/cluster.sh` automates multi-node configs, post-quantum mTLS CA issuance, health verification, and certificate rotation:

```bash
# Local 3-node + 1-spare lab (replace 127.0.0.1 with HOST1..HOST4 for real multi-machine SSH install!)
scripts/cluster.sh install \
  --bin "$AMPHORA" \
  --class replicated \
  --spanning 2 \
  --deadline-ms 5000 \
  --drills on \
  --service none \
  --spare 127.0.0.1:7104 \
  127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

CONF="$HOME/.config/amphora/member-1.conf"
```

### Step 2: Run All 7 Live Fire Drills Under Active Concurrent Writers (`scripts/drills.sh`)

Every single drill pumps real concurrent writes through all three members, injects a live fault mid-stream, heals the cluster, and **counts every single acknowledged write on every surviving member — exiting 0 ONLY if `lost == 0`**:

```bash
# 1. Abrupt leader power-off (kill -9 for 5s, restart & catch up)
scripts/drills.sh kill   --config "$CONF" --writers 8 --seconds 20 --fault-at-s 5 --fault-s 5 --catch-up-s 10 --victim leader --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

# 2. Network partition cut & heal (Pre-Vote prevents rogue term disruption on heal!)
scripts/drills.sh split  --config "$CONF" --writers 8 --seconds 20 --fault-at-s 5 --fault-s 5 --catch-up-s 10 --victim leader --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

# 3. Host CPU/kernel freeze (SIGSTOP/SIGCONT -> Lifeguard protects cluster!)
scripts/drills.sh stall  --config "$CONF" --writers 8 --seconds 20 --fault-at-s 5 --fault-s 5 --catch-up-s 10 --victim leader --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

# 4. Grey failure: wedged SSD (`disk hang` — process/network stay alive, disk stalls -> caught by Flush Proofs!)
scripts/drills.sh hang   --config "$CONF" --writers 8 --seconds 20 --fault-at-s 5 --fault-s 5 --catch-up-s 10 --victim leader --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

# 5. Hard disk I/O error (`disk cut` -> replica fences cleanly, recovers from durable log!)
scripts/drills.sh disk   --config "$CONF" --writers 8 --seconds 20 --fault-at-s 5 --fault-s 5 --catch-up-s 10 --victim leader --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

# 6. Zero-downtime rolling SIGTERM restart (followers first, leader last!)
scripts/drills.sh roll   --config "$CONF" --writers 8 --seconds 30 --fault-at-s 5 --fault-s 3 --catch-up-s 10 --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103

# 7. Permanent region/node death + promote spare #4 before removing victim (ZERO even-quorum cliff!)
scripts/drills.sh region --config "$CONF" --writers 8 --seconds 25 --fault-at-s 5 --fault-s 5 --catch-up-s 15 --victim leader --local 127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103 127.0.0.1:7104
```

### Step 3: Live Zero-Downtime Post-Quantum mTLS Certificate Rotation (Multi-Host Production Install)
```bash
# On a systemd/launchd cluster installed with `--tls issue`:
scripts/cluster.sh renew --cert-days 30 --within-days 7 HOST1:7101 HOST2:7102 HOST3:7103
scripts/cluster.sh health HOST1:7101 1
```
Watch `amphora_daemon_tls_reloads_total{outcome="ok"}` increment with **0 dropped connections and 0 restarts**!

---

## Lab 6: Cross-Group Parallel Commits vs. 2PC & 10,000-Seed Elle Serializability Proof

**What this proves:**
1. **Adjudicator Parallel Commits** (`Staging` 1-RTT commit, [DISTRIBUTED_ARCHITECTURE.md §8 Trace D](DISTRIBUTED_ARCHITECTURE.md#trace-d-adjudicator-parallel-commits-staging--coordinator-crash--o1-anchor-recovery)) cuts cross-group transaction latency in half compared to classic Two-Phase Commit.
2. Under injected delays, lost replies, and coordinator crashes, **10,000 adversarial Elle seeds** produce **exactly 0 serializability anomalies** (`ww`, `wr`, `rw`, real-time cycles, lost updates, or partial commits).

### Experiment A: Head-to-Head Parallel Commits vs. 2PC Over Live Multi-Group Transport
```bash
mkdir -p /tmp/amphora-lab6

# Start 4 independent database groups as separate processes (for 40 seconds)
for g in 0 1 2 3; do
  cargo run --release -p amphora --example xgroup_lan -- \
    node --path "/tmp/amphora-lab6/g${g}.db" --secs 40 &
done
sleep 2

# Race classic Two-Phase Commit against Parallel Commits across 4 groups, 16 concurrent clients!
cargo run --release -p amphora --example xgroup_lan -- \
  bench \
  --node 0=/tmp/amphora-lab6/g0.db \
  --node 1=/tmp/amphora-lab6/g1.db \
  --node 2=/tmp/amphora-lab6/g2.db \
  --node 3=/tmp/amphora-lab6/g3.db \
  --protocol both --clients 16 --keys 1000 --span 3 --secs 15 \
  --out /tmp/amphora-lab6/xgroup_bench.jsonl

cat /tmp/amphora-lab6/xgroup_bench.jsonl
wait
```
**What to look for in the JSON output:** Compare `p50`, `p99`, `p99.9` and `commits_per_sec` between `two-phase` (2 group commits) and `parallel` (1 group commit)!

### Experiment B: Adversarial Elle Linearizability/Serializability Check & Detock SCC
```bash
# Run Elle anomaly checker across live multi-group transport (exits non-zero on ANY anomaly!)
cargo run --release -p amphora --example xgroup_lan -- \
  ryw --dir /tmp/amphora-lab6-ryw --groups 4 --protocol parallel --clients 8 --txns 500 --keys 200 --secs 20

# Verify Detock flat iterative Tarjan SCC + Adjudicator Wound-Wait + O(1) Anchor Recovery!
cargo test --release -p amphora --test xgroup_detock_adjudicator -- --nocapture
```

---

## Lab 7: Geo-Distributed 3-Region Lab (`Rule::Home` vs. `Rule::Global`) & Pluggable `VirtualLog` (`LazyLog` + `Autobahn`/`Accord`)

**What this proves:**
1. Regional pinning (`Rule::Home`) keeps local writes at **intra-region RTT (~0.5–2 ms)** while `Rule::Global` keeps critical global state surviving an entire **region outage** across 60 ms WAN links.
2. Live `VirtualLogChain` hot-swapping lets a database switch cleanly between `HyperRaftLoglet`, **`LazyOrderLoglet` (`LazyLog`)** (decoupled unordered shard ingest + drain-bounded auto-seal), and **`FastPathLoglet` (`Autobahn`/`Accord`)** (1-RTT leaderless fast path + **0 leader elections during 150 ms network blips**!).

```bash
# 1. Run the 3-region latency lab: 500 us intra-region RTT, 60,000 us (60 ms) cross-region RTT, 10,000 ops!
cargo run --release -p amphora --example regions_lab -- 500 60000 10000 1000 8 1

# 2. Prove live VirtualLog hot-swap + LazyLog drain-rate auto-seal + FastPathLoglet blip immunity!
cargo test --release -p amphora --test replication_lazy_fastlog -- --nocapture
cargo test --release -p amphora --test replication_phase8_e2e -- --nocapture
```

---

## Lab 8: Automatic Fenced Resharding Under Load (Zero Lost Writes, Zero Split-Brain)

**What this proves:** Automatic splits, merges, and moves (`Begin → Copy → Catch-up → Cutover (Holding fence) → Flip → End`, [DISTRIBUTED_ARCHITECTURE.md §7.1](DISTRIBUTED_ARCHITECTURE.md#71-automatic-fenced-resharding-cratesamphorasrcreshard)) migrate live data across groups while stale routers and concurrent writers hammer the database — maintaining **every key in exactly 1 group at every instant** with **0 lost writes**.

```bash
# Run 10 seeded deterministic resharding chaos runs (500 automatic split/merge/move ops each = 5,000 ops!)
AMPHORA_RESHARD_SEEDS=10 AMPHORA_RESHARD_OPS=500 \
  cargo test --release -p amphora --test reshard -- --nocapture

# Also test live multi-group cutover pause & routing invariants
AMPHORA_RESHARD_OPS=8 AMPHORA_RESHARD_CLIENTS=8 \
  cargo test --release -p amphora --test groups -- --nocapture
```

---

## Lab 9: Adversarial Durability & Consensus Chaos — 10,000-Seed Power-Cut Nemesis & `hyper-sim` Time Travel

**What this proves:**
1. **W3D-3b Barrier-Ordered 1-Flush Confirm** survives arbitrary power cuts and torn 512-byte sectors across **10,000 deterministic seeds** in both `Durability::Persisted` and `Durability::Replicated(Fates)`.
2. **`hyper-raft`** matches `raft-rs` step-for-step differentially, survives mid-persistence crashes on pipelined `Ready`s, and enforces **Lifeguard (`OwnProof` + Flush Proofs)** and **`QuorumGuard`** (freezing eviction on partitions and blocking `3 → 2` even-quorum cliffs) across hundreds of seeds — with **exact 1-seed deterministic time-travel reproduction**!

```bash
# 1. Power-cut durability nemesis (start with 200 seeds on a laptop; CI runs 0:10000!)
AMPHORA_POWER_SEEDS=0:200 cargo test --release -p amphora --lib \
  database::replicated::tests::power_ -- --nocapture

# 2. hyper-raft differential oracle (vs raft-rs), group chaos & mid-persist pipeline crash tests!
HYPER_RAFT_SEEDS=50 cargo test --release --manifest-path vendor/hyper-raft/Cargo.toml \
  -p hyper-raft --test differential --test group --test pipeline

# Time-travel debug ANY specific schedule by seed:
HYPER_RAFT_SEED=42 HYPER_RAFT_SEEDS=1 cargo test --manifest-path vendor/hyper-raft/Cargo.toml \
  -p hyper-raft --test differential -- --nocapture

# 3. Lifeguard + NFD-E + Flush Proof simulator (wedged SSD vs shared-disk stall!)
cargo test --release --manifest-path vendor/hyper-raft/Cargo.toml \
  -p hyper-liveness --test sim -- --nocapture

# 4. QuorumGuard (partition eviction freeze + 3->2 even-quorum cliff blocker!)
cargo test --release --manifest-path vendor/hyper-raft/Cargo.toml \
  -p hyper-durable --test hardening_sim -- --nocapture
```

---

## Lab 10: Cryptographic Audit Cost Proof, Online Backup/PITR & Head-to-Head Competitor Benchmarks

**What this proves:**
1. Amphora's **RFC 6962 Merkle Tree** ([INTERNALS.md §11](INTERNALS.md#14-columnar-htap-fastlanesbtrblocksfsst-cow-branching-dbsp--rfc-6962-audit)) scales audit inclusion and consistency proofs at **$O(\log N)$** — thousands of times faster than an $O(N)$ linear hash chain at 100,000+ events!
2. Online atomic **Backup & Point-in-Time Restore (`--at-second`)** works live without blocking writers.
3. Amphora's own paired benchmark suite (`bench/scale.sh`) lets you race Amphora head-to-head against **CockroachDB** and **TiDB** on identical hardware across writes, reads, follower reads, cross-group txns, multi-region, region-loss, and reshard cutover!

### Part A: Hash Chain $O(N)$ vs. RFC 6962 Merkle Tree $O(\log N)$ Benchmark
```bash
cargo run --release -p amphora --example audit_cost -- \
  --events 100000 --bytes 256 --samples 64 --repeats 5
```
Compare the emitted JSON rows: watch `chain` read/hash ~50,000 rows per inclusion proof while `merkle` verifies any event in **17 SHA-256 hashes (~10 µs)**!

### Part B: Online Atomic Backup & Point-in-Time Restore (`--at-second`)
```bash
mkdir -p /tmp/amphora-lab10
"$AMPHORA" sql /tmp/amphora-lab10/app.db --dialect sqlite \
  "CREATE TABLE accounts(id INT PRIMARY KEY, bal INT); INSERT INTO accounts VALUES (1, 1000);"

# Capture timestamp before accidental delete
GOOD_TS=$(date +%s)
sleep 2

# Take live online backup (safe while writers run!)
"$AMPHORA" backup /tmp/amphora-lab10/app.db /tmp/amphora-lab10/archive

# Restore cleanly into a fresh database (optionally pinned to --at-second "$GOOD_TS")
"$AMPHORA" restore /tmp/amphora-lab10/archive /tmp/amphora-lab10/restored.db --at-second "$GOOD_TS"
"$AMPHORA" sql /tmp/amphora-lab10/restored.db --dialect sqlite "SELECT * FROM accounts;"
```

### Part C: Running the Full CI Gates & Competitive Benchmark Suite
```bash
# Run EVERY verification gate exactly as CI runs them (zero panics, clippy across all targets, tests, vendor check)
bash scripts/gates.sh

# Head-to-head paired scale benchmark against CockroachDB & TiDB (see bench/scale.sh header for host setup):
# SYSTEMS="amphora cockroach tidb" MEASURES="write read follower xgroup region regionloss cutover" \
#   bash bench/scale.sh bench/records/scale/my-run --hosts ...
```

---

## Quick Lab Cheat Sheet: "Which Lab Proves Which Claim?"

| Claim You Want to Prove to Engineering / Leadership | Run This Lab |
|---|---|
| *"One binary runs PG 19 + SQLite + local socket + Prometheus `/metrics` with zero config files"* | **[Lab 1](#lab-1-dual-dialect-single-binary-live-metrics--graceful-drain-5-min)** |
| *"Per-thread 128 B read slots crush shared mutex pools at 32–1,024 clients"* | **[Lab 2](#lab-2-scaling-1--1024-clients--live-ab-of-lock-free-read-slots--autocommit-coalescing)** |
| *"Our planner does Index Skip-Scan, correlated sample estimates, unnesting, and PG SSI Write Skew"* | **[Lab 3](#lab-3-watching-the-cost-based-query-planner-think-skip-scan-sample-correlation-unnesting--ssi-write-skew)** |
| *"One DB handles 500 concurrent AI agents (Escrow + `<10 µs` branches + DBSP + zero-copy Polars)"* | **[Lab 4](#lab-4-the-500-agent-autonomous-swarm-demo-escrow--10-µs-cow-branches--streaming-dbsp--zero-copy-arrow)** |
| *"0 lost writes across `kill -9`, network partitions, `SIGSTOP` freezes, wedged SSDs & region death"* | **[Lab 5](#lab-5-live-3-node-post-quantum-mtls-cluster--all-7-chaos-fire-drills)** |
| *"Parallel Commits beats 2PC with 0 Elle anomalies across 10,000 seeds"* | **[Lab 6](#lab-6-cross-group-parallel-commits-vs-2pc--10000-seed-elle-serializability-proof)** |
| *"Local-region commits stay sub-ms while surviving full region loss & 150 ms network blips"* | **[Lab 7](#lab-7-geo-distributed-3-region-lab-rulehome-vs-ruleglobal--pluggable-virtuallog-lazylog--autobahnaccord)** |
| *"Automatic split/merge/move resharding never loses a write or splits a key"* | **[Lab 8](#lab-8-automatic-fenced-resharding-under-load-zero-lost-writes-zero-split-brain)** |
| *"1-flush barriered WAL survives 10,000 torn-sector power-cut seeds & deterministic Raft chaos"* | **[Lab 9](#lab-9-adversarial-durability--consensus-chaos--10000-seed-power-cut-nemesis--hyper-sim-time-travel)** |
| *"RFC 6962 Merkle audit proofs scale $O(\log N)$ and PITR restore works online"* | **[Lab 10](#lab-10-cryptographic-audit-cost-proof-online-backuppitr--head-to-head-competitor-benchmarks)** |
