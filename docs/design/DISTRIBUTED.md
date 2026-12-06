# Sovereign Planet-Scale Distributed Design: 1 → 1,000,000+ Nodes (`Phases 14–18`)

> **Status:** Architectural Design Record & Phased Implementation Blueprint (extending `docs/CONCURRENCY_DESIGN.md` Phases 0–5 and `docs/CONCURRENCY_DESIGN_PT2.md` Phases 6–13).  
> **Mandate:** Scale Amphora from a single embedded binary on a 2-core laptop or Raspberry Pi (`--role all`) to **thousands and millions of globally distributed nodes** across bare metal, VMs, Firecracker microVMs, containers, Linux (`amd64`/`arm64`), macOS (`arm64` Apple Silicon), and Windows (`amd64`/`arm64`) — **100% sovereign, zero assumed cloud connectivity, zero cloud-vendor lock-in**, while preserving sub-millisecond local latency, strict serializability, and zero single-node regression.
>
> **Companion documents:** [CONCURRENCY_DESIGN.md](../CONCURRENCY_DESIGN.md) · [CONCURRENCY_DESIGN_PT2.md](../CONCURRENCY_DESIGN_PT2.md) · [DISTRIBUTED_ARCHITECTURE.md](../DISTRIBUTED_ARCHITECTURE.md) · [INTERNALS.md](../INTERNALS.md) · [Deep-Dive Monographs](../deep-dives/README.md)

---

## Why 1,000,000 Nodes Is a Phase Transition in Physics

Scaling from 3 nodes to 50 nodes is an optimization problem. Scaling from 50 nodes to 1,000,000 nodes is a **phase transition**:

1. **Failure becomes continuous background radiation.** At a 3–5% annual hardware failure rate, a 1,000,000-node bare-metal fleet loses **60–100 hosts every single hour** alongside continuous switch flaps, grey SSD stalls, kernel panics, and rolling upgrades. Some fraction of the cluster is *always* degraded or partitioned.
2. **Every $O(N)$ global structure or barrier collapses mathematically.** One monolithic Raft directory (`DirectoryMachine`), one centralized `reshard::plan()` loop, one global `ALTER TABLE` barrier, random replica placement across all hosts, or one central Prometheus scraper dies well before 10,000 nodes.
3. **Consensus groups NEVER grow to 1,000,000 voters.** A million-node database is a **cellular federation of millions of small (3–7 voter) consensus loglets**, decoupled from **hundreds of thousands of stateless compute nodes**, backed by **Amphora's own sovereign erasure-coded chunk mesh**.
4. **Sovereign self-containment (zero cloud dependency).** Cloud-only databases outsourced two primitives to AWS S3/GCS: cheap (~1.3× overhead) immutable bulk storage and atomic Compare-and-Swap on manifest pointers (`If-None-Match`/`If-Match`). **Amphora already owns sub-millisecond atomic CAS consensus natively (`hyper-raft` + `Records` `Cond::At`/`Cond::Absent`)** and already vendors **`hyper-block` + `hyper-seal` + `hyper-quic`**. Building Amphora's own erasure-coded chunk mesh (`--role chunk`) gives exabyte-scale, 1.3×-overhead immutable storage on air-gapped bare metal, VMs, microVMs, and containers alike.

### Seams Amphora Already Owns (Zero Throwaway Work)

| Million-Node Prerequisite | Already Built in Amphora Today | Exact Code Seam |
|---|---|---|
| **$O(1)$ cross-shard crash recovery** (no $O(G)$ scan) | **Adjudicator Parallel Commits** with `IntentHeader { txn_id, anchor_group }` | `crates/amphora/src/xgroup/adjudicator_2pc.rs` |
| **Split-brain immunity under 1M stale routers** | Durable Raft-logged **`Mutation::Holding`** fence per group | `crates/amphora/src/reshard/holding.rs` |
| **Unbundled log vs. execution vs. storage** | Delos **`VirtualLog`** + single-encoded 48 B **`"ACE1"` `CommitEnvelope`** | `crates/engine/storage/versioned/{virtual_log,commit_envelope}.rs` |
| **Horizontally sharded lock-free conflict validation** | Single-owner core-pinned **`ResolverShard`** + O(1) `CommitBatchHeader` | `crates/engine/storage/versioned/resolver.rs` |
| **Node-pair multiplexed liveness** ($O(\text{peers})$, not $O(\text{groups})$) | **`hyper-liveness`** (NFD-E + Lifeguard + Flush Proofs) | `vendor/hyper-raft/crates/hyper-liveness/` |
| **~15 ns shared-memory bounded physical time** | **`BoundedClock`** + **`HlcClock`** | `crates/amphora/src/replication/bounded_clock.rs` |
| **Authenticated encryption at rest & direct block I/O** | **`hyper-seal`** + **`hyper-block`** (`io_uring` / `CreateIoRing` / APFS) | `vendor/hyper-raft/crates/{hyper-seal,hyper-block}/` |
| **Zero-copy SIMD columnar analytics & stream wire** | **`FastLanes` + `BtrBlocks` + `FSST`** + **Arrow C Stream** | `crates/columnar/` · `crates/amphora-ffi/src/arrow_c.rs` |
| **Sans-IO consensus + out-of-order buffer + QUIC** | **`hyper-raft`** (`Ahead` buffer) + **`hyper-quic`** + **`hyper-sim`** | `vendor/hyper-raft/crates/` |

---

## System Topology: 100% Sovereign 5-Role Cellular Fabric

One single `amphora` binary runs every role via `--role all|gateway|resolver|log|cache|chunk`. On a laptop, Raspberry Pi, or 3-node edge cluster, `--role all` runs every tier in-process with zero network hops; at 10,000–1,000,000 nodes, operators scale each role independently across bare metal, VMs, Firecracker microVMs, and containers:

```mermaid
flowchart TB
    subgraph Edge ["Global Clients · AI Agent Swarms · Edge PoPs (Millions of Connections)"]
        Clients["PG 19 / Native / Python / TS / Arrow Flight Clients"]
    end

    subgraph Tier1 ["Role 1: Elastic Stateless Gateways & MPP Compute (1 -> 500,000 Nodes)"]
        GW["amphora --role gateway (Bare Metal / VM / Firecracker / Container)\n• Flat PG 19 Parser + Distributed DP Planner + <50 us Copy-and-Patch JIT\n• TxnArena + <10 us CoW BranchOverlays + Lazy Meta-Range Cache\n• MPP Shuffle Workers (Arrow Flight / FastLanes over hyper-quic / UEC 1.0)"]
    end

    subgraph Cell ["Autonomous 500–2,000-Node Cell (Bounded Blast Radius · Copysets · Rapid Expander Graph)"]
        subgraph Tier2 ["Role 2: Elastic Sharded Adjudicator & Resolver Fleet (RAM / CXL 3.0)"]
            Res["amphora --role resolver\n• Single-owner AVL IntervalArena + Mako Speculative 2PC Watermarks\n• Recovers active conflict window from VirtualLog tail on crash"]
        end

        subgraph Tier3 ["Role 3: Hot NVMe VirtualLog Journal Cells (3–7v Copysets)"]
            Log["amphora --role log (Hot Rolling NVMe Window)\n• HyperRaftLoglet | LazyOrderLoglet | FastPathLoglet (Autobahn/Accord)\n• Streams closed ACE1 CommitEnvelope segments continuously to Chunk Mesh"]
        end

        subgraph Tier4 ["Role 4: Shared Distributed NVMe Cache & Pushdown Tier"]
            Cache["amphora --role cache (Consistent-Hashed SIEVE / S3-FIFO NVMe Pool)\n• Eliminates cold-start latency for elastic Tier-1 gateways\n• Pushes FastLanes filter_interleaved & partial aggregates down to storage!"]
            CXL["Optional Pod-Local CXL 3.0 GFAM Pool (SIDLE Node-Grained Tiering)\n• Local DDR5: Hints[16] + Upper B-Link + Seq/Tag Line 0\n• CXL Pool: Cold Leaves + UndoSlabBank + Hash-Join Build Tables"]
        end

        subgraph Tier5 ["Role 5: Sovereign Erasure-Coded Chunk Mesh (Zero Cloud Dependency!)"]
            Chunk["amphora --role chunk (Meta Tectonic + LRC / Clay Codes + hyper-seal)\n• Immutable content-addressed LeanStore pages + FastLanes/AnyBlox segments\n• Striped across distinct Fates at 1.25x–1.4x overhead (vs 3x Raft!)\n• Atomic Manifest CAS in cell-local hyper-raft Meta2 (sub-ms, air-gapped!)\n• Optional SegmentBackend adapter for external S3/MinIO/NFS if desired"]
        end
    end

    subgraph Control ["Hierarchical Sovereign Control Plane (Zero Global Locks)"]
        Meta["3-Level Meta-Range B-Tree (Meta0 -> Meta1 -> Meta2)\n+ Cell-Local Shard Manager + Rapid Expander Cut Detection + QuorumGuard\n+ Google F1 Lease Schema + SPIFFE PQ-mTLS + PTP/Graham/Sundial/Huygens Time"]
    end

    Clients -->|"PQ-mTLS / 0-RTT hyper-quic"| Tier1
    Tier1 <-->|"hyper-quic / UEC 1.0 / Falcon"| Tier2
    Tier2 -->|"Validated ACE1 Envelopes"| Tier3
    Tier1 <-->|"Hot Pages / Pushdown Scans"| Tier4
    Tier3 -->|"Async Materialize + Continuous Archive"| Tier4
    Tier3 -->|"Closed Immutable Segments"| Tier5
    Tier4 <-->|"Cache Miss / Writeback"| Tier5
    Control -.->|"Lazy Range Lookup / Cell Placement / F1 Leases"| Cell
```

---

## 1. Five-role sovereign disaggregation and built-in LRC / Clay-code chunk mesh

**Decision.** Unify `PostgresDialect` onto Raft-replicated `VirtualLog` storage (closing `ReplicatedPostgresUnsupported`), expose five independently scalable roles from the single `amphora` binary (`--role all|gateway|resolver|log|cache|chunk`), introduce a consistent-hashed shared NVMe cache (`--role cache`, `SIEVE`/`S3-FIFO`), and build Amphora's own content-addressed, `hyper-seal`-encrypted **Erasure-Coded Chunk Mesh (`--role chunk`)** backed by **Local Reconstruction Codes (`LRC`)** for hot/warm repair locality and **Clay Codes (`Coupled-Layer MSR`)** for bandwidth-optimal cold archives — with atomic manifest CAS living inside cell-local `hyper-raft` (`Meta2`) and external S3-compatible/NFS storage strictly as an optional `SegmentBackend` adapter.

**Why.** Coupled shared-nothing nodes cannot scale stateless SQL compute without copying terabytes of Raft snapshots, and 3× Raft replication of petabyte cold data wastes >50% of disk fleet capacity. Relying on AWS S3/GCS breaks Amphora's bare-metal, air-gapped, multi-OS sovereignty.

**Exact LRC Stripe Geometry (`LRC(12, 2, 2)` — 1.33× Overhead, 3-Failure Tolerance, 2× Faster Repair):**

```text
Immutable 64 MiB Segment (LeanStore page run / FastLanes columnar block / closed ACE1 WAL)
  ├── Local Group A (6 data chunks across Fates F1..F6):  [D0] [D1] [D2] [D3] [D4] [D5]  + [L_A = XOR(D0..D5) on F13]
  ├── Local Group B (6 data chunks across Fates F7..F12): [D6] [D7] [D8] [D9] [D10][D11] + [L_B = XOR(D6..D11) on F14]
  └── Global Reed-Solomon Parities (Fates F15, F16):      [G0] [G1]
      • Storage overhead: 16 / 12 = 1.33x (vs 3.00x for 3-way Raft!)
      • Any 1 dead disk/host -> repairs from ONLY 6 local peers (half the network bandwidth of RS(12,4)!)
      • Survives ANY 3 arbitrary simultaneous disk/rack/Fate failures (plus most 4-failure patterns)!
      • Every chunk content-addressed (XXH3-128 / BLAKE3) & authenticated-encrypted via `hyper-seal`!
```

**Sources.** Pan et al., *"Tectonic: Facebook's Filesystem: Efficiency from Exascale"* (USENIX FAST 2021); Huang et al., *"Erasure Coding in Windows Azure Storage"* (USENIX ATC 2012, LRC); Vajha et al., *"Clay Codes: Moulding MDS Codes to Yield an MSR Code"* (USENIX FAST 2018); Marc Brooker, *Amazon Aurora DSQL Architecture* (2024–2025); ClickHouse Cloud *SharedMergeTree & Distributed Cache* (2025); Neon *Pageserver & Safekeeper* (2024–2025).

**Falsified by.** `--role all` regressing single-node embedded latency/throughput by `> 1%` or idle RSS `> 15 MiB`; any external cloud dependency required to pass Phases 14–18; dead `--role gateway` or `--role cache` replacement requiring Raft snapshot copies instead of `< 1 s` manifest mount; or an LRC `(12, 2, 2)` stripe failing to survive any 3-Fate outage in `hyper-sim`.

---

## 2. Three-level meta-range directory, autonomous cells, copysets, and load-aware shard management

**Decision.** Replace the monolithic single-Raft `DirectoryMachine` (`reshard/replicated.rs`) and centralized `reshard::plan()` with a **3-level Meta-Range B-tree (`Meta0 → Meta1 → Meta2 → Data Groups`)**, partition million-node fleets into **autonomous 500–2,000-node Cells**, restrict replica placement to Fate-disjoint **Copysets** (`max_peers <= 64` per node), and drive shard splitting, merging, movement, and `QuorumGuard`-gated automated repair via **cell-local load-aware shard managers** balancing measured CPU, RAM, and IOPS rather than raw shard counts.

**Why.** At 1,000,000 nodes × 50 groups/node (50M groups), a single `Directory` snapshot is gigabytes and a single Raft group cannot process tens of thousands of splits/moves per second. Uniform random replica placement explodes peer meshes ($O(N^2)$) and guarantees triple-correlated data loss during simultaneous power events.

```mermaid
flowchart TB
    M0["Meta0 (Global Root Raft Group · PigPaxos Observers)\nMaps Macro-Key Ranges -> ~100 Meta1 Groups"]
    M0 --> M1A["Meta1 Shard A\nMaps Sub-Ranges -> Cell Meta2 Groups"]
    M0 --> M1B["Meta1 Shard B\nMaps Sub-Ranges -> Cell Meta2 Groups"]

    M1A --> M2A["Cell 1 Meta2 (500–2,000 Nodes)\n• Copyset Placement (max_peers <= 64)\n• Load-Aware Shard Manager (CPU/RAM/IOPS)\n• QuorumGuard Bandwidth-Capped Auto-Repair"]
    M1B --> M2B["Cell 2 Meta2 (500–2,000 Nodes)\n• Independent Failure Blast Radius\n• Independent Application Floor Canary"]

    M2A --> G1["Data Groups (3–7v Copyset Loglets)\nEnforce Authoritative Raft Mutation::Holding Fence!"]
    M2B --> G2["Data Groups (3–7v Copyset Loglets)\nLazy Gateway Leaf Caches Bounce Safely on Stale Route"]
```

**Sources.** Lê et al., *"Shard Manager: A Generic Shard Management Framework for Geo-distributed Applications"* (ACM SOSP 2021); Cidon et al., *"Copysets: Reducing the Frequency of Data Loss in Cloud Storage"* (USENIX ATC 2013); Corbett et al., *"Spanner: Google's Globally-Distributed Database"* (OSDI 2012).

**Falsified by.** Any node exceeding `O(1)` (`max_peers = 64`) liveness peer streams as cluster size grows from 1,000 to 100,000+ nodes; stale gateway range cache causing a split-brain write or stale read past a `Mutation::Holding` fence; or a single-cell control-plane fault cascading across cell boundaries.

---

## 3. Expander-graph cell membership (Rapid) paired with copyset Lifeguard and Late Homework

**Decision.** Run a strict **two-tier failure detection architecture**: keep Amphora's zero-constant **`hyper-liveness`** (NFD-E + Cantelli + Allan $T_c$ + kernel NIC stamps + durable **Flush Proofs** + storage-level Lifeguard **`OwnProof`**) on the data plane across each node's bounded `16..64`-peer copyset neighborhood, while running **Rapid** expander-graph multi-process cut detection for **strongly consistent, linearized cell membership** across each 500–2,000-node cell — gating long cell-wide repairs and shuffles with the **Late Homework Protocol** (`RoundBudget` + Hyperscale AD-26 multi-witness BOCPD/K-S).

**Why.** Vanilla random-gossip SWIM is weakly consistent and flaps violently under asymmetric switch drops, firewall bugs, and grey failures at thousands of nodes, leaving different nodes with contradictory membership views. Rapid's sparse expander graph (`{K, H, L}`, constant degree per node) requires corroborating multi-source alerts before suspecting a node or process group and commits one linearized view change via leaderless consensus.

**Sources.** Suresh, Malkhi et al., *"Stable and Consistent Membership at Scale with Rapid"* (USENIX ATC 2018); Dadgar, Phillips & Currey, *"Lifeguard"* (DSN 2018); Chen, Toueg & Aguilera, *"NFD-E"* (IEEE TC 2002); Hyperscale `AD-26` & `AD-30`.

**Falsified by.** An asymmetric single-link drop or flip-flopping switch causing divergent cell membership views or false peer eviction; or cell-level membership state growing super-linearly per node.

---

## 4. Sovereign sub-microsecond global time (PTP, Graham thermal modeling, Sundial, and Huygens)

**Decision.** Feed Amphora's existing ~15 ns [`BoundedClock`](../../crates/amphora/src/replication/bounded_clock.rs) shared-memory seqlock from a **100% sovereign multi-layer time stack**: commodity NIC IEEE 1588 **PTP** + **Sundial** pre-computed fault-tolerant backup sync trees (~100 ns uncertainty), **Graham** onboard thermal-sensor crystal-drift calibration (cutting worst-case assumed drift **2,000×** from `200 ppm` to **`100 ppb`** on standard bare metal!), and **Huygens** pure-software coded-probe + SVM mesh synchronization for VMs, Firecracker microVMs, containers, macOS `arm64`, and Windows without hardware PTP. Cloud-vendor clock hooks (e.g., EC2 ClockBound) remain strictly optional auto-detected adapters. Extend regional routing hierarchically so 32–64 macro-regions run `Detock` SCC while unlimited edge PoPs attach as `ClosedTimestamp` / `SessionToken` / `Rule::Home` satellites.

**Why.** External Consistency (`commit-wait`) under ordinary NTP (`10–100 ms` uncertainty) kills write latency, while hardcoding AWS ClockBound breaks bare-metal and air-gapped sovereignty. Graham's thermal crystal calibration keeps clock uncertainty within single-digit microseconds even across multi-second sync outages!

**Sources.** Najafi & Wei, *"Graham: Synchronizing Clocks by Leveraging Local Clock Properties"* (USENIX NSDI 2022, **Best Paper**); Li et al., *"Sundial: Fault-tolerant Clock Synchronization for Datacenters"* (USENIX OSDI 2020); Geng et al., *"Huygens"* (USENIX NSDI 2018).

**Falsified by.** Any linearizability / external-consistency violation under injected clock-sync partition + temperature ramp in `hyper-sim`; or commit-wait exceeding `500 µs` on healthy PTP+Graham bare-metal clusters.

---

## 5. Commodity-Ethernet incast-proof transports (`hyper-quic` and UEC 1.0 / Falcon multipath spraying)

**Decision.** Promote already-vendored **`hyper-quic`** as the universal WAN and cross-OS inter-node transport (priority-separated multiplexed streams defeating TCP head-of-line blocking, **0-RTT TLS 1.3 resumption** eliminating ML-KEM-1024 reconnect storms, and **Swift / BBRv3** delay-based congestion control), and add an open-standard **multipath packet-spraying reliable datagram transport** (`UEC 1.0` / Google `Falcon`-style IPv6 flow-label ECMP spraying over **lossy commodity Ethernet** with zero switch-level Priority Flow Control) behind `hyper-transport`, feeding directly into `hyper-raft`'s existing out-of-order **`Ahead`** buffer. Cloud-proprietary NIC transports (e.g., AWS SRD/EFA) remain strictly optional plugins.

**Why.** TCP collapses into 200 ms RTO Incast stalls during 5,000-way distributed analytical fan-ins and serializes heartbeats behind bulk appends; classic RoCEv2 relies on switch-level PFC, which triggers fabric-wide pause deadlocks at scale.

**Sources.** Google, *"Falcon: A Hardware Transport Protocol for General-Purpose Ethernet Datacenters"* (ACM SIGCOMM 2025); *Ultra Ethernet Consortium Specification 1.0* (June 2025); Kumar et al., *"Swift: Delay is Simple and Effective for Congestion Control in the Datacenter"* (ACM SIGCOMM 2020).

**Falsified by.** A 1,000-way fan-in shuffle suffering `> 1%` RTO stalls or a rolling cluster restart saturating CPU on PQ-mTLS handshakes.

---

## 6. Geo-scale speculative transactions (Mako), observer relays (PigPaxos), and pluggable loglets

**Decision.** Upgrade `xgroup/adjudicator_2pc.rs` with **Mako** speculative 2PC + per-shard dependency vector clocks and **vectorized geo-replication watermarks** (decoupling multi-core local shard execution from WAN consensus while strictly bounding cascading aborts), add **PigPaxos** random follower relay aggregation for high-fan-out global metadata groups (`Meta0`, `Rule::Global` with 50–100+ regional observers), and retain per-table/per-tenant live hot-swapping across `HyperRaftLoglet`, `LazyOrderLoglet` (LazyLog), and `FastPathLoglet` (Autobahn/Accord).

**Why.** Even with 1-RTT Parallel Commits, blocking interactive multi-shard execution inside a single datacenter on cross-ocean consensus caps multi-core throughput; and broadcasting global metadata from 1 leader to 100 regional learners saturates the leader's NIC.

**Sources.** *"Mako: Speculative Distributed Transactions with Geo-Replication"* (USENIX OSDI 2025); Charapko et al., *"PigPaxos: Devouring the Communication Bottlenecks in Distributed Consensus"* (ACM SIGMOD 2021); Cao et al., *"LazyLog"* (SOSP 2024); Giridharan et al., *"Autobahn"* (SOSP 2024).

**Falsified by.** Any unbounded cascading abort, externalization of un-watermarked speculative state on datacenter crash, or any Elle serializability anomaly across 10,000 geo-replicated seeds.

---

## 7. Pod-scale CXL 3.0 pooled memory with `SIDLE` node-grained tiering

**Decision.** On bare-metal CXL 3.0 racks providing Global Fabric-Attached Memory (GFAM, 150–400 ns sub-microsecond remote memory), add **node-grained heterogeneous memory placement (`SIDLE`)** inside `SeqlockPagePool`, `UndoSlabBank`, `BranchOverlay`, and MPP hash-join builders: strictly pin upper B-link internal pages, `OptimisticFrame` Line 0 (`seq`, `tag`, `Hints[16]`), `TxnArena`s, and `WorkerSlot`s in local DDR5 while allocating cold leaves, historical undo slabs, speculative branch overlays, and multi-terabyte hash-join tables from CXL pooled memory with per-tenant QoS. Every compute node attached to the same CXL fabric switch **shares one Raft `fate` ID** so consensus quorums never place all copies inside one shared-memory blast radius.

**Why.** Naive OS page-level tiering migrates B-tree nodes blindly and causes severe `p99` spikes; tree-structure-aware placement captures 10–100 TB pod-scale working sets without cross-network sharding serialization taxes.

**Sources.** *"SIDLE: Tree-Structure Aware Indexes for CXL-Based Heterogeneous Memory"* (PVLDB 2026); Li et al., *"Pond: CXL-Based Memory Pooling Systems for Cloud Platforms"* (ASPLOS 2023); *Octopus / Pasha* CXL memory pooling (CIDR / VLDB 2024–2025).

**Falsified by.** Enabling CXL tiering causing `> 10%` `p99.9` point-read regression on hot working sets, or two replicas of a `Durability::Replicated` group silently sharing one CXL switch fate.

---

## 8. Distributed MPP query execution, `FastLanes` / Arrow Flight shuffles, and `AnyBlox` archival codecs

**Decision.** Extend Amphora's connected-subset bushy DP optimizer (`crates/engine/translate/optimizer`) with **physical distribution properties** (`HashPartitioned(cols)`, `RangePartitioned`, `Broadcast`, `Singleton`) and costed **`Exchange` / `Shuffle`** operators; push Copy-and-Patch JIT filters, `FastLanes` `filter_interleaved` (O(1) whole-vector skipping), and partial aggregates directly onto `--role cache` and `--role chunk` storage nodes; stream surviving compressed `FastLanes` / **Apache Arrow Flight** vectors zero-copy between stateless Tier-1 MPP workers while merging live `LogTailOverlay` + MVCC deltas on the fly for **strongly consistent zero-ETL HTAP**; and support optional sandboxed **AnyBlox** WebAssembly self-decoding blocks for multi-decade cold archival segments.

**Why.** Single-coordinator execution OOMs and saturates one NIC on 100 TB–10 PB analytical joins and aggregations; pushing vectorized filters down to storage cuts shuffle bytes by 10×–100×.

**Sources.** *Google Spanner Columnar Engine* (2024–2025); *AnyBlox: Self-Decoding Datasets* (VLDB / DuckDB 2024–2026); *Apache Arrow Flight*.

**Falsified by.** Any discrepancy between distributed MPP results and single-node exact snapshot answers on the differential query corpus, or a 100 TB shuffle exhausting gateway memory budgets.

---

## 9. Zero-global-lock sovereign control plane (F1 schema, SPIFFE PQ-mTLS, hierarchical telemetry, and multi-cell `hyper-sim`)

**Decision.** Implement **Google F1 online asynchronous lease-based schema transitions** (`Absent → Delete-Only → Write-Only → Public`) so DDL never takes a global barrier across 1,000,000 nodes; scope `replication/floor.rs` `Application Floor` bumps and canary rollouts strictly per cell (`1 canary cell → 1% → 10% → 100%`); automate short-lived PQ-mTLS certificates via self-hosted **SPIFFE / SPIRE** (or Amphora's embedded authority) into live zero-downtime TLS reload (`amphora_daemon_tls_reloads_total`); replace central metric scraping (3.3M samples/sec at 1M nodes!) with **hierarchical cell-level HdrHistogram aggregation**; enforce distributed per-tenant QoS token buckets across shared tiers; and extend **`hyper-sim`** to multi-cell 100,000-node deterministic chaos simulation.

**Sources.** Rae et al., *"Online, Asynchronous Schema Change in F1"* (PVLDB 2013); *SPIFFE / SPIRE*; *FoundationDB / Antithesis Deterministic Simulation*.

**Falsified by.** Any DDL blocking on an unreachable/partitioned node; a canary bug escaping its canary cell; or certificate rotation dropping an active connection.

---

## Phased Implementation Roadmap (Phases 14–18)

Every phase and item below strictly inherits the engineering doctrine of [CONCURRENCY_DESIGN.md §0](../CONCURRENCY_DESIGN.md#0-architectural-doctrine--non-negotiable-engineering-laws) and [CONCURRENCY_DESIGN_PT2.md §0](../CONCURRENCY_DESIGN_PT2.md#0-continuity--unchanged-engineering-doctrine):

- **The Five Optimization Laws & Four Tail/Allocation Laws:** `0.0` steady-state heap allocations/txn on local & gateway fast paths; single-encode `"ACE1"` `CommitEnvelope` across log, overlay, cache, and chunk mesh; `p99.9`, `max`, `σ`, and `CV` gated equally with median throughput.
- **Zero Hot-Path `Arc` / `Mutex` / `RwLock`, 100% Event-Driven, Zero Arbitrary Constants:** Single-owner core-pinned actors, lock-free epoch-pinned handles, `EventBell`-driven waiting (zero polling/sleep loops), and self-tuning controllers derived from live telemetry (`MachineProfile`, RFC 6298 RTT/dev, `RoundBudget`, `QuorumGuard` GCRA headroom, and closed-form queueing bounds).
- **100% Sovereign & Zero Embedded Regression (`--role all`):** Every phase builds and passes all chaos, recovery, and scale gates completely air-gapped on bare metal, VMs, Firecracker microVMs, and containers across **Linux (`amd64`/`arm64`, 4/16/64 KiB pages, ext4/xfs/btrfs/zfs)**, **macOS (`arm64` Apple Silicon only — Intel macOS explicitly unsupported)**, and **Windows (`amd64`/`arm64`, NTFS/ReFS)**, with `<= 1%` overhead on `--role all` single-node embedded runs.
- **Safety & Determinism (`CLAUDE.md`):** Zero panics/unwraps/unchecked indexing/overflow (§1), byte-bounded arenas and queues with typed refusals (§2–§3), zero runtime recursion (§11), and zero `unsafe` outside named `cfg` OS/hardware seams with 100% safe-Rust portable fallbacks (§12).

### Scale Horizon Overview

| Phase | Scale Horizon | Core Deliverables (Foundational + Cutting-Edge, 100% Sovereign) | Hard Falsification Gate |
|---|---|---|---|
| **Phase 14** | **50 → 2,000 nodes** *(Multi-Rack / Multi-AZ)* | `14.1` Replicated `PostgresDialect`; `14.2` 2-level Meta-Ranges + lazy gateway cache + `Holding` fences; `14.3` Copysets (`max_peers <= 64`) + load-aware Shard Manager; `14.4` Sovereign `LRC(12, 2, 2)` Chunk Mesh (`--role chunk`, `hyper-seal`, Meta2 CAS); `14.5` `hyper-quic` 0-RTT priority transport; `14.6` Google F1 online lease schema; `14.7` Automated SPIFFE PQ-mTLS | 2,000-node sim & 64-node bare-metal cluster: 0 lost writes on triple-fault drills, `<1 s` compute/cache replacement with 0 Raft snapshot copy, 1.33× cold storage overhead, 0 DDL stalls under partition |
| **Phase 15** | **2,000 → 20,000 nodes** *(Disaggregated Multi-Cell)* | `15.1` 5-Role Single-Binary Disaggregation (`--role all, gateway, resolver, log, cache, chunk`); `15.2` Consistent-hashed Shared Distributed NVMe Cache (`SIEVE`/`S3-FIFO` + bounded-load Maglev); `15.3` Rapid expander-graph cell membership + copyset Lifeguard + Late Homework; `15.4` `QuorumGuard` autonomous bandwidth-capped LRC repair & scrubbing | Elastic Tier-1 scale `10 → 500` gateways in `<10 s`; asymmetric switch partition causes 0 false cell evictions; dead-disk LRC repair saturates `<25%` foreground OLTP `p99.9` budget; `--role all` regression `<= 1%` |
| **Phase 16** | **20,000 → 100,000 nodes** *(Global HTAP & MPP)* | `16.1` Sovereign sub-µs `BoundedClock` (`PTP` + `Graham` + `Sundial` + `Huygens`) + hierarchical edge PoPs; `16.2` Distribution-aware bushy DP optimizer (`Exchange`/`Shuffle`) + MPP workers; `16.3` Storage-side `Copy-and-Patch`/`FastLanes` pushdown, Arrow Flight shuffles, zero-ETL live MVCC merge & optional `AnyBlox`; `16.4` `Mako` speculative geo-2PC watermarks + `PigPaxos` observer relays | `<500 µs` commit-wait on PTP+Graham bare metal; 100 TB distributed TPC-H/ClickBench shuffle completes with `<1%` Incast retries & `10×–100×` pushdown byte reduction; cross-continent Mako TPC-C scales linearly with 0 unbounded cascading aborts & 0 Elle anomalies |
| **Phase 17** | **100,000 → 1,000,000+ nodes** *(Planet-Scale Cell Fabric)* | `17.1` 3-Level Meta-Ranges (`Meta0 → Meta1 → Meta2`), autonomous 500–2,000-node Cells & cell-scoped `Application Floor` canaries; `17.2` `UEC 1.0`/`Falcon` multipath packet-spraying commodity Ethernet (0 PFC); `17.3` CXL 3.0 GFAM `SIDLE` node-grained tiering + shared-fate guard; `17.4` Clay Codes MSR cold tier + cross-cell incremental PITR; `17.5` Hierarchical `HdrHistogram` telemetry & multi-tenant QoS | Multi-cell `hyper-sim` at 100k+ simulated nodes: continuous 60-node/hr steady-state failure radiation with 0 data loss, 0 global blast radius, `<250 ms` p99 reshard cutover, 3×–4× lower Clay repair traffic vs RS, `p99.9` noisy-neighbor isolation verified |
| **Phase 18** | **Red-Team Audit & Hardening** | `18.1` Multi-cell 100k-node deterministic chaos nemesis (10,000 seeds); `18.2` Adversarial critique & mechanical defenses; `18.3` Explicitly rejected cloud-dependent anti-patterns; `18.4` Global Phase-Gate Falsification Ledger & physical limits | Zero safety anomalies across all 10,000 seeds; zero external cloud dependency; `--role all` binary stays `<15 MiB` idle RSS & `<5 ms` cold start with zero regression on embedded Quickstart & CI gates |

---

## Phase 14: Sovereign Multi-Rack & Multi-AZ Foundation (50 to 2,000 Nodes)

> **Goal:** Eliminate every single-cluster ceiling that breaks past ~50 nodes — closing `ReplicatedPostgresUnsupported`, retiring the monolithic `DirectoryMachine` and $O(N)$ peer meshes, establishing Amphora's zero-cloud `LRC(12, 2, 2)` chunk mesh and `hyper-quic` priority transport, and removing global DDL and TLS bottlenecks.

### Item 14.1 — Replicated `PostgresDialect` Unification over `VirtualLog` & `CommitEnvelope`
**Description:** Unify PostgreSQL 19.0 execution ([`crates/amphora/src/postgres/{execute,coalesce,session,portal}.rs`](../../crates/amphora/src/postgres/execute.rs)) onto the exact same Raft-replicated `VirtualLog` + `"ACE1"` `CommitEnvelope` + `LogTailOverlay` + `SessionToken` spine used by `SqliteDialect` and `Records`, permanently retiring `ReplicatedPostgresUnsupported`:
- **Replicated PG `Coalescer` & `COPY FROM`:** Extend [`postgres/coalesce.rs`](../../crates/amphora/src/postgres/coalesce.rs) so autocommit `INSERT` waves and `COPY FROM STDIN` streams encode directly into a single `"ACE1"` `CommitEnvelope` routed through the group's `VirtualLog`, inheriting automatic iterative savepoint binary-split isolation for poisoned rows and Fate-Aware Fast Ack (`Durability::Replicated(Fates)` / `__amphora_class`) without duplicating write paths.
- **Distributed `READ COMMITTED` (`EvalPlanQual`), `REPEATABLE READ`, `SERIALIZABLE` (SSI), & `FOR UPDATE`:** Run `EvalPlanQual` re-evaluation, `SELECT ... FOR UPDATE [NOWAIT | SKIP LOCKED]` row-lock queues, and PG SSI `rw`-antidependency validation on the group's `ResolverShard` before proposing the `"ACE1"` envelope to `hyper-raft`. On failover, uncommitted row locks and portals abort cleanly with exact PG 19 SQLSTATEs (`40001` serialization failure, `55P03` lock unavailable, `57P01` admin shutdown / leader move) while committed `SessionToken`s guarantee zero stale reads on lagging followers via `LogTailOverlay`.
- **Replicated `SAVEPOINT`, `LISTEN/NOTIFY`, & `CREATE SEQUENCE`:** Savepoints remain O(1) `TxnArena` write-buffer truncations (never hitting Raft until `COMMIT`); `NOTIFY` payloads travel inside the transaction's `"ACE1"` metadata section so listeners observe notifications *if and only if* the transaction commits (`0` phantom notifications on rollback or leader crash); sequences allocate leased cache ranges via Raft CAS (`Cond::At`) so `nextval()` stays local at sub-microsecond speed.

**Implementation Example:**
```rust
/// Uniform replicated PG 19.0 commit payload embedded directly inside an "ACE1" CommitEnvelope.
/// Zero extra serialization pass; zero dialect-specific Raft state machine forks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PgIsolationTag {
    ReadCommitted = 1,
    RepeatableRead = 2,
    SerializableSsi = 3,
}

#[derive(Debug, Clone)]
pub struct ReplicatedPgCommit {
    pub isolation: PgIsolationTag,
    pub durability_class: u8,          // Maps to __amphora_class (Local / Replicated(Fates) / Persisted)
    pub read_snapshot_hlc: u64,        // Snapshot HLC validated by ResolverShard
    pub session_token: u64,            // Causal RYW fence carried back to PG client
    pub notify_offsets: (u32, u32),    // Slice into CommitEnvelope payload; emitted atomically on apply
    pub envelope_bytes: u32,           // Single-encoded "ACE1" payload length (bounded by MaxTxnBytes)
}
```

**Exacting Acceptance Criteria:**
- **139/139** PostgreSQL 19.0 isolation specs pass identically on a 3-node replicated cluster as on a 1-node embedded engine (`AC-T1.11.4` parity).
- 3-node LAN replicated `pgbench` TPC-B (`32–256` clients) sustains **`≥ 5×`** PostgreSQL 19.0 synchronous streaming replication throughput with **`0` failed transactions** and `p99 ≤ 5 ms` (`Persisted`) / `≤ 2 ms` (`Replicated`).
- Replicated `COPY FROM` and coalesced autocommit `INSERT` perform **1 encode + 1 checksum** per wave and **`0.0` extra heap allocations/row** over single-node execution.
- `NOTIFY` exhibits `0` phantom deliveries on transaction abort or mid-commit leader kill across 1,000 crash seeds.

**Exhaustive Behavioral Test Scenarios:**
- **S14.1.1 (Leader kill mid-`FOR UPDATE` / `EvalPlanQual`):** Run 64 PG sessions contending on 16 hot accounts via `SELECT ... FOR UPDATE` and `UPDATE` while killing the Raft leader every 200 ms; verify exact balance conservation, `0` lost acknowledged commits, and exact PG SQLSTATE classification on interrupted txns.
- **S14.1.2 (Cross-dialect replicated serializability):** Concurrently execute `PostgresDialect` (`SERIALIZABLE`), `SqliteDialect` (`BEGIN CONCURRENT`), and `Records::commit` against overlapping rows in one 3-node Raft group; verify `0` Elle anomalies across 5,000 seeds.
- **S14.1.3 (Transactional `LISTEN/NOTIFY` atomicity):** Execute 1,000 transactions issuing `NOTIFY ch, payload` where 50% roll back or lose leadership pre-commit; verify listeners receive 100% of committed payloads in commit order and `0` aborted payloads.
- **S14.1.4 (Follower RYW `SessionToken`):** Commit via PG wire protocol on Leader A, immediately issue a read-only `SELECT` routed to a lagging Follower B carrying the returned `SessionToken`; verify Follower B either serves exact committed state from `LogTailOverlay` or waits event-driven on `EventBell` (never returning stale data).

---

### Item 14.2 — Two-Level Meta-Range Directory (`Meta1 → Meta2`), Lazy Gateway Leaf Caching & Fenced Split/Merge
**Description:** Retire the monolithic single-Raft `DirectoryMachine` ([`crates/amphora/src/reshard/replicated.rs`](../../crates/amphora/src/reshard/replicated.rs)) that bottlenecks past ~1,000 groups by introducing a **2-level hierarchical range directory (`Meta1 → Meta2 → Data Groups`)** (extended to 3-level `Meta0 → Meta1 → Meta2` in Item 17.1) paired with lazy lock-free router caching:
- **Range Descriptor Hierarchy:** Each `Meta1` shard (one 5-voter Raft group per macro key-space partition) maps `[start_key, end_key)` to a `Meta2` group ID (`u64`); each `Meta2` shard maps `[start_key, end_key)` to a Data Group descriptor `(group_id, range_epoch, holding_state, replica_endpoints, copyset_id)`.
- **Zero-Broadcast Lazy Leaf Caching:** Gateways and clients NEVER subscribe to a global directory firehose. Each gateway keeps a fixed-byte-bounded lock-free `MetaCache` (`SIEVE`-evicted, indexed by `BTree`/sorted prefix slab) populated lazily on demand. Every request carries the caller's cached `range_epoch: u64`.
- **Authoritative Data-Plane Fencing (`Mutation::Holding`):** Data Groups themselves remain the single source of truth via Raft-logged `Mutation::Holding` ([`crates/amphora/src/reshard/holding.rs`](../../crates/amphora/src/reshard/holding.rs)). If a stale gateway routes a read or write using an obsolete `range_epoch`, the Data Group rejects it in O(1) with `Refusal::StaleRange { actual_epoch, hint }` — **making split-brain mathematically impossible even if 100,000 gateways hold stale caches simultaneously**.
- **Online Split & Merge Without Global Pause:** Splitting a hot group `[A, C)` into `[A, B)` and `[B, C)` replicates a `SplitIntent` into the source group's Raft log (fencing `[B, C)` via `Mutation::Holding`), atomically registers the child descriptor in `Meta2` via Raft CAS (`Cond::At(meta2_epoch)`), and lifts the fence in **`< 250 ms` p99** with zero cluster-wide lock.

**Implementation Example:**
```text
Lazy Range Lookup & Stale-Router Fence Flow (0 Global Directory Broadcasts)

Gateway (1 of N)                 Meta2 Shard               Data Group G (Authoritative!)
   │                                  │                               │
   ├── 1. Lookup key K in local       │                               │
   │      SIEVE MetaCache (hit: 40ns) │                               │
   ├── 2. RPC(K, range_epoch=7) ─────────────────────────────────────>│
   │                                  │    Compare 7 vs local epoch 8 │
   │<──── 3. Refusal::StaleRange { actual_epoch: 8, hint: G_right } ──┤  (Fenced by Raft
   │                                  │                               │   Mutation::Holding!)
   ├── 4. Refresh [K] from Meta2 ────>│                               │
   │<──── 5. Descriptor(G_right, ep=8)┤                               │
   └── 6. Retry RPC(K, ep=8) on G_right ─────────────────────────────>│  (Succeeds!)
```

```rust
/// Fixed-footprint, epoch-fenced range descriptor cached lazily in gateway SIEVE MetaCache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeDescriptor {
    pub group_id: u64,
    pub range_epoch: u64,
    pub start_key_off: u32,    // Offset into MetaCache contiguous key slab (0 per-entry Vec)
    pub start_key_len: u16,
    pub end_key_off: u32,
    pub end_key_len: u16,
    pub copyset_id: u32,
    pub replica_count: u8,
    pub replicas: [ReplicaLoc; 7], // Fixed inline array; supports 3..7 voter groups with 0 allocs
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaLoc {
    pub node_id: u64,
    pub fate_id: u32,
    pub cell_id: u32,
    pub is_voter: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteRefusal {
    /// Caller's cached range_epoch is stale; includes authoritative hint without extra Meta2 hop
    /// when known locally, or instructs caller to refresh Meta2.
    StaleRange {
        expected_epoch: u64,
        actual_epoch: u64,
        redirect_group: Option<u64>,
    },
    /// Key falls inside a Holding fence during active split/move cutover.
    RangeHolding {
        group_id: u64,
        retry_after_us: u32, // Derived from live cutover EWMA (zero fixed constant)
    },
}
```

**Exacting Acceptance Criteria:**
- Cached gateway route lookup runs in **`≤ 100 ns` p99** with **`0.0` heap allocations** and zero locks (`OptimisticSeqlock` / epoch-pinned slab).
- `Meta2` sustains **`≥ 10,000` range lookups/sec per shard** and scales horizontally across `Meta1` shards with `O(1)` memory per gateway (capped strictly by `MetaCacheBudget`, never $O(\text{total groups})$).
- Live group split or merge completes cutover in **`≤ 250 ms` p99** with **`0` lost writes**, **`0` stale reads**, and **`0` cluster-wide pauses**.
- Injecting 100% stale `MetaCache` epochs across 500 concurrent gateways during continuous splits produces **`0` split-brain commits** and converges within `≤ 1` extra RTT per stale key.

**Exhaustive Behavioral Test Scenarios:**
- **S14.2.1 (Stale router storm during split):** Freeze `MetaCache` invalidation on 100 gateways while splitting a range 20 times in succession; verify every stale write is rejected by `Mutation::Holding` / `StaleRange` and succeeds cleanly after refresh with `0` lost or misrouted keys.
- **S14.2.2 (Crash mid-split atomic recovery):** Crash the `reshard` driver, the source group leader, and the `Meta2` leader at every single state transition between `SplitIntent` and fence release across 2,000 seeds; verify every range ends cleanly either pre-split or post-split with zero overlapping or missing key intervals.
- **S14.2.3 (Bounded gateway memory under 500k ranges):** Simulate a cluster with 500,000 active ranges accessed with Zipfian skew from a gateway given a 16 MiB `MetaCacheBudget`; verify RSS stays strictly `<= 16 MiB`, `SIEVE` hit rate stays `≥ 98%`, and `0` OOM refusals occur.

---

### Item 14.3 — Fate-Disjoint Copyset Placement (`max_peers <= 64`) & Multi-Dimensional Load-Aware Shard Manager
**Description:** Replace raw group-count balancing ([`crates/amphora/src/reshard/plan.rs`](../../crates/amphora/src/reshard/plan.rs)) and unconstrained random replica scatter with two foundational scale-out invariants:
1. **Fate-Disjoint Copysets (Cidon et al., USENIX ATC 2013):** Partition every cell's storage/log hosts into pre-computed **Copysets** — disjoint tuples of `R` (typically 3 or 5) nodes whose **`fate_id`s** (rack, power PDU, ToR switch, CXL switch, AZ) are strictly pairwise distinct, with bounded scatter width `S` such that **every node participates in copysets touching at most `max_peers <= 64` distinct peers**.
   - *Data-loss math:* Under random scatter across 2,000 nodes (`R = 3`), a simultaneous 3-node correlated power failure has $\approx \binom{2000}{3}$ combinations — almost *every* triple failure destroys at least one Raft group! With Copysets (`S = 16..64`), the probability of a random 3-node failure hitting an entire copyset drops by **`> 100×`**, while bounding `hyper-liveness` peer tracking per node to **`O(1)` (`<= 64` peers)** regardless of whether the cluster has 100 or 1,000,000 nodes!
2. **Multi-Dimensional Load-Aware Shard Manager (Lê et al., ACM SOSP 2021):** Replace equal-group-count placement with a cell-local Shard Manager solving bounded-step multi-resource balancing over live measured 5-tuple load vectors `(cpu_ns_s, ram_bytes, disk_bytes, read_iops, write_bytes_s)` reported on existing heartbeats:
   - Splits hot ranges automatically when a single group exceeds its host's measured CPU/IOPS headroom (learned from `MachineProfile`, zero arbitrary QPS threshold).
   - Moves leaders (`TransferLeader`, zero disk copy!) before moving replicas (learner catch-up + atomic cutover), strictly gated by `QuorumGuard` so rebalancing NEVER compromises quorum durability or saturates disk I/O.
   - Enforces **anti-oscillation hysteresis** using a learned cost-benefit threshold: a replica move fires only when projected sustained imbalance reduction outweighs measured move bandwidth + cutover cost.

**Implementation Example:**
```rust
/// Multi-dimensional measured load vector per shard/host (zero arbitrary QPS magic constants).
/// Normalized against each host's boot-discovered MachineProfile & live NVMe ceiling.
#[derive(Debug, Clone, Copy, Default)]
pub struct ResourceVector {
    pub cpu_util_ppm: u32,       // Parts-per-million of host cores (0..1_000_000)
    pub ram_util_ppm: u32,       // Parts-per-million of host memory_limit_bytes
    pub disk_util_ppm: u32,      // Parts-per-million of host usable NVMe capacity
    pub write_bw_ppm: u32,       // Parts-per-million of measured host sustained write ceiling
    pub read_iops_ppm: u32,      // Parts-per-million of measured host random-read ceiling
}

/// Fate-disjoint Copyset descriptor bounding peer fan-out to O(1) (max_peers <= 64).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Copyset {
    pub id: u32,
    pub replication_factor: u8,  // 3, 5, or 7
    pub members: [u64; 7],       // Distinct node_ids
    pub fates: [u32; 7],         // Strictly pairwise-distinct fate_ids (fail-closed verified!)
}

impl Copyset {
    /// Fail-closed placement invariant: no two replicas of a copyset may share a Fate.
    pub fn verify_fate_disjoint(&self) -> Result<(), PlacementViolation> {
        let rf = usize::from(self.replication_factor);
        if rf == 0 || rf > self.fates.len() {
            return Err(PlacementViolation::InvalidReplicationFactor(self.replication_factor));
        }
        for i in 0..rf {
            let fi = self.fates.get(i).copied().ok_or(PlacementViolation::InvalidIndex)?;
            for j in (i.saturating_add(1))..rf {
                let fj = self.fates.get(j).copied().ok_or(PlacementViolation::InvalidIndex)?;
                if fi == fj {
                    return Err(PlacementViolation::SharedFate { fate_id: fi, slot_a: i, slot_b: j });
                }
            }
        }
        Ok(())
    }
}
```

**Exacting Acceptance Criteria:**
- Across 100 → 2,000 simulated nodes, **every node maintains `<= 64` active `hyper-liveness` peer streams** (`O(1)` memory and heartbeat CPU per node).
- Under simulated 3-simultaneous-node failure events across 10,000 trials at 1,000 nodes (`R = 3`), Copyset placement suffers **`≥ 50×` fewer data-loss events** than unconstrained uniform random placement.
- Under a 90/10 hot-shard write skew on a 32-node cluster, the Load-Aware Shard Manager restores host CPU/write-bandwidth variance (`CV`) from `> 80%` to **`≤ 15%`** within `< 60 s` using leader transfers first and `QuorumGuard`-throttled splits/moves second, with **`0` ping-pong move oscillations** over a 1-hour soak.
- Attempting to form a copyset with two nodes sharing a `fate_id` (rack, PDU, or CXL switch) fails closed with `PlacementViolation::SharedFate`.

**Exhaustive Behavioral Test Scenarios:**
- **S14.3.1 (Shared-fate fail-closed guard):** Configure a 6-node cluster across only 2 racks (`fate_id = 1, 2`) and request `R = 3` strict Fate-disjoint placement; verify fail-closed typed refusal rather than silently placing two replicas on one rack.
- **S14.3.2 (Leader-transfer-first skew relief):** Inject a 10× read/write hotspot onto 3 groups whose leaders all sit on Node 1 while followers on Nodes 2–6 are idle; verify the Shard Manager migrates 2 leaders via `TransferLeader` (`0` bytes copied, `< 10 ms` cutover) before triggering any heavy replica copy.
- **S14.3.3 (Correlated rack outage survival):** Kill an entire rack (`fate_id = 3`, 20 hosts simultaneously) in a 200-node Copyset cluster; verify **100% of groups retain quorum (`≥ 2/3` or `≥ 3/5`)** with `0` unavailable ranges and `0` lost writes.

---

### Item 14.4 — Sovereign Erasure-Coded Chunk Mesh (`--role chunk`, Meta Tectonic + `LRC(12, 2, 2)` + `hyper-seal`) & Cell-Local Raft Manifest CAS
**Description:** Build Amphora's own **100% sovereign, zero-cloud-dependency immutable bulk storage engine (`--role chunk`)** — replacing AWS S3/GCS with built-in exabyte-grade erasure coding running directly on bare metal, VMs, Firecracker microVMs, and containers:
- **Content-Addressed Encrypted Chunks:** Closed 64 MiB immutable segments (checkpointed LeanStore 4 KiB page runs, `FastLanes`/`BtrBlocks` columnar stripes, historical `UndoSlabBank` runs, and archived `"ACE1"` WAL segments) are split into `k = 12` data chunks (`~5.33 MiB` each), encoded with **Local Reconstruction Codes `LRC(12, 2, 2)`** (Huang et al., USENIX ATC 2012) producing `2` local XOR parities (`L_A = XOR(D0..D5)`, `L_B = XOR(D6..D11)`) + `2` global Reed-Solomon parities (`G0, G1` over $GF(2^8)$ using portable table/SIMD multiply, 100% safe Rust + optional NEON/AVX2 seam). Every chunk is authenticated-encrypted at rest with **`hyper-seal`** (already vendored!) and addressed by its 128-bit/256-bit cryptographic digest (`ChunkId = BLAKE3(ciphertext)`), stored via **`hyper-block`** (`io_uring` / Windows `CreateIoRing` / APFS) across **16 strictly Fate-disjoint `--role chunk` hosts**.
- **Storage Overhead & Repair Physics:** Total storage overhead is **`16 / 12 = 1.33×`** (cutting petabyte disk fleet cost by **`56%`** vs. `3.0×` Raft!). Any single dead host/disk repairs by reading only **6 local group peers** (half the cross-rack repair bandwidth of classic `RS(12, 4)`), while surviving **any 3 arbitrary simultaneous disk/host/rack failures** (and 86% of 4-failure patterns!).
- **Sub-Millisecond Air-Gapped Atomic Manifest CAS:** Because cloud databases rely on S3 `If-None-Match`/`If-Match` conditional PUTs for atomic manifest commits, Amphora instead stores immutable **Manifest Snapshots** (listing active segment IDs, key bounds, LRC chunk placements, and `commit_hlc`) directly inside each cell's **`Meta2` `hyper-raft` group** using `Records` `Cond::At(manifest_epoch)` — achieving **sub-millisecond linearizable manifest commits with ZERO external cloud connectivity**!
- **Optional External Cold Adapter (`SegmentBackend` trait):** Operators who *already* operate MinIO, Ceph RGW, NFS, or S3-compatible archives can optionally attach an external `SegmentBackend` tier for multi-year compliance archival, while core Amphora never requires it.

**Implementation Example:**
```text
Sovereign LRC(12, 2, 2) Stripe Layout & Cell-Local Raft Manifest CAS (Zero Cloud!)

Immutable 64 MiB Segment (LeanStore Pages / FastLanes Columnar / Closed ACE1 WAL)
  │
  ├── Local Group A (Fates F1..F6)   : [D0][D1][D2][D3][D4][D5] + [L_A = XOR(D0..D5) on F13]
  ├── Local Group B (Fates F7..F12)  : [D6][D7][D8][D9][D10][D11]+ [L_B = XOR(D6..D11) on F14]
  └── Global RS Parities (F15, F16)  : [G0][G1]  (GF(2^8) Vandermonde / Cauchy MDS parities)
        │
        ├── Each chunk sealed with hyper-seal AEAD + BLAKE3 ChunkId
        ├── Written in parallel via hyper-quic to 16 Fate-disjoint `--role chunk` hosts
        └── Once all 16 chunk ACKs return:
              Atomic Manifest CAS -> cell-local Meta2 hyper-raft (`Cond::At(epoch)`)!
              • Sub-millisecond commit, 100% air-gapped!
              • Dead gateway/cache mounts manifest in <1 s -> 0 GB Raft snapshot copy!
```

```rust
/// Sovereign immutable segment manifest committed atomically via cell-local Meta2 Raft CAS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentManifest {
    pub group_id: u64,
    pub manifest_epoch: u64,
    pub durable_hlc: u64,
    pub codec: ErasureCodec,
    pub segments: Vec<SealedSegmentRef>, // Bounded by MaxSegmentsPerGroup (compacted continuously)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ErasureCodec {
    /// Hot/warm sovereign stripe: 12 data + 2 local XOR + 2 global RS (1.33x overhead, 3-fault tolerant).
    Lrc12_2_2 = 1,
    /// Small-cluster sovereign stripe (6..9 hosts): 4 data + 2 local + 1 global (1.75x overhead, 2-fault tolerant).
    Lrc4_2_1 = 2,
    /// Cold MSR archival stripe (Phase 17.4): Clay(14, 10, 13) (1.40x overhead, 4-fault tolerant, MSR repair).
    Clay14_10 = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedSegmentRef {
    pub segment_id: u128,
    pub digest_blake3: [u8; 32],       // Verified end-to-end on every read & background scrub
    pub logical_bytes: u32,
    pub min_hlc: u64,
    pub max_hlc: u64,
    pub stripe_id: u64,                // Resolves deterministically to 16 Fate-disjoint ChunkHosts
}

/// Optional storage seam: Default is SovereignChunkMesh (`--role chunk`); external S3/MinIO/NFS
/// is strictly an optional cold-archive adapter implementing this same trait.
pub trait SegmentBackend: Send + Sync {
    fn put_sealed_segment(&self, meta: &SealedSegmentRef, bytes: &[u8]) -> Result<(), ChunkRefusal>;
    fn get_page_range(
        &self,
        meta: &SealedSegmentRef,
        offset: u32,
        len: u32,
        dst: &mut [u8],
    ) -> Result<usize, ChunkRefusal>;
    fn verify_stripe_health(&self, stripe_id: u64) -> Result<StripeHealth, ChunkRefusal>;
}
```

**Exacting Acceptance Criteria:**
- `LRC(12, 2, 2)` achieves **`1.33×`** net storage overhead (excluding tiny fixed chunk headers `< 0.5%`), encodes at **`≥ 4 GiB/s` per core** (safe-Rust SIMD/table GF(2^8) + XOR), and repairs any single lost chunk by reading **exactly `6` peer chunks** (50% less cross-rack traffic than `RS(12, 4)`).
- Survives **100% of arbitrary 3-simultaneous-Fate outages** (`\binom{16}{3} = 560` exhaustive combinations tested mechanically!) with `0` unavailable segments and `0` bit errors after `hyper-seal` decryption + BLAKE3 verification.
- Atomic manifest CAS inside cell-local `Meta2` completes in **`≤ 2 ms` p99** on LAN with zero external cloud services.
- Killing a `--role gateway` or `--role cache` host and spinning up a replacement mounts the latest `SegmentManifest` and serves live queries in **`< 1 s`** with **`0 GB` of Raft snapshot copy**.

**Exhaustive Behavioral Test Scenarios:**
- **S14.4.1 (Exhaustive 3-of-16 erasure matrix):** Encode a 64 MiB LeanStore + FastLanes segment into `LRC(12, 2, 2)`, then exhaustively delete **every possible 3-chunk subset (all 560 combinations)** and reconstruct; verify bit-identical output and `hyper-seal` MAC pass on all 560/560 cases!
- **S14.4.2 (Silent bit-rot / malicious chunk tamper):** Flip 1 random bit inside a stored chunk on disk on `--role chunk` host #4; verify the reader immediately detects the `hyper-seal` / BLAKE3 mismatch, transparently reconstructs the clean chunk from Local Group A (`6` peers) on the same request (`0` user-visible error!), and flags chunk #4 for immediate quarantine and repair.
- **S14.4.3 (Air-gapped manifest CAS race):** Two compactor workers race to commit competing `SegmentManifest` updates for the same group at `manifest_epoch = 42` in a network-isolated cluster; verify `Meta2` `Cond::At(42)` accepts exactly one, rejects the loser with `Conflict`, and leaves zero orphaned unreferenced chunks after GC sweep.
- **S14.4.4 (Small-cluster automatic degradation):** Run on a 6-host cluster where 16 distinct Fates do not exist; verify automatic selection of `Lrc4_2_1` (or 3-way Raft on 3-host clusters) without user-tuned magic flags.

---

### Item 14.5 — `hyper-quic` Priority-Separated Multiplexed Transport, 0-RTT Resumption & Swift/BBRv3 Congestion Control
**Description:** Promote already-vendored [`vendor/hyper-raft/crates/hyper-quic/`](../../vendor/hyper-raft/crates/hyper-quic) to Amphora's default inter-node transport across Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`) behind [`crates/amphora/src/transport/network.rs`](../../crates/amphora/src/transport/network.rs):
- **Four Strict Priority Stream Classes (Zero Head-of-Line Blocking):** Replace single-socket TCP multiplexing with QUIC independent streams scheduled by strict priority + deficit round-robin (DRR) within class:
  - `P0 (Control/Liveness):` `hyper-liveness` probes, Raft `RequestVote`/`PreVote`/Heartbeats, `FlushProof`s, Rapid membership alerts — **NEVER queued behind WAL bulk appends or chunk repairs!**
  - `P1 (Interactive OLTP):` SQL/PG/Records RPCs, Adjudicator 2PC prepare/commit, `Meta2` lookups.
  - `P2 (Replication Stream):` `VirtualLog` `"ACE1"` appends, `LogTailOverlay` streaming, `ClosedTimestamp` ticks.
  - `P3 (Bulk / Background):` LRC/Clay chunk repair, MPP shuffles, PITR backup shipping, compaction reads.
- **0-RTT TLS 1.3 Session Resumption (Defeating PQ-mTLS Reconnect Storms):** Cache bounded per-peer replay-protected TLS 1.3 resumption tickets (bound strictly to idempotent/fenced Amphora RPCs — `MetaCache` reads, Raft heartbeats, idempotent `txn_id`-fenced retries) so a rolling switch flap or restart across 2,000 nodes avoids saturating CPUs with full `SECP384R1MLKEM1024` handshakes!
- **Delay-Based Congestion Control (Swift / BBRv3):** Use RTT-gradient delay-based pacing (Kumar et al., SIGCOMM 2020 `Swift` inside datacenters; `BBRv3` across WAN) to keep switch queues near-empty, eliminating bufferbloat and protecting `P0` heartbeat `p99.9` even when `P3` repairs saturate 95% of NIC line rate.

**Implementation Example:**
```rust
/// Strict QUIC stream traffic classes eliminating TCP head-of-line blocking across all tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum StreamPriority {
    P0ControlLiveness = 0, // Preempts all data streams; guarantees heartbeat p99.9 under bulk load
    P1InteractiveOltp = 1, // Sub-ms OLTP, Meta2 lookup, Adjudicator 2PC
    P2ReplicationLog  = 2, // VirtualLog ACE1 appends & LogTailOverlay streaming
    P3BulkBackground  = 3, // LRC/Clay repair, MPP shuffle, PITR backups (yields to P0..P2)
}

/// Zero-copy priority scheduler sitting above hyper-quic connection streams (0 Mutex, single-owner).
pub struct PriorityTransportLane {
    pub peer_id: u64,
    pub smoothed_rtt_us: u64,  // RFC 6298 SRTT feeding Swift target delay (zero hardcoded constants)
    pub min_rtt_us: u64,       // Baseline propagation RTT tracked over sliding window
    pub cwnd_bytes: u64,       // Delay-paced congestion window
    pub pending_by_prio: [u32; 4],
}
```

**Exacting Acceptance Criteria:**
- Saturating a 25 Gbps / 100 Gbps NIC at 95% with `P3` LRC repair + backup traffic increases `P0` Raft heartbeat and `P1` OLTP `p99.9` latency by **`≤ 15%`** (vs. `5×–20×` spike on unprioritized TCP) and triggers **`0` spurious Raft elections**.
- Simultaneous reconnect of 2,000 PQ-mTLS peers (`SECP384R1MLKEM1024`) completes in **`≤ 2 s`** via 0-RTT resumption tickets without saturating CPU (`≤ 40%` peak).
- Runs identically on Linux (`amd64`/`arm64`, UDP GSO/GRO fast path), macOS (`arm64`), and Windows (`amd64`/`arm64`), falling back seamlessly to PQ-mTLS over TCP when an enterprise firewall blocks UDP.

**Exhaustive Behavioral Test Scenarios:**
- **S14.5.1 (Bulk-flood heartbeat immunity):** Launch 16 parallel 64 MiB LRC chunk transfers on `P3` across a throttled 1 Gbps link while running Raft heartbeats (`P0`) and 1,000 TPS OLTP (`P1`); verify `0` Raft elections, `0` false `hyper-liveness` suspicions, and `P1` `p99` stays within `1.2×` idle baseline.
- **S14.5.2 (0-RTT replay safety):** Capture and replay an encrypted 0-RTT packet containing a mutating write RPC; verify non-idempotent mutations reject 0-RTT early data (`EarlyDataRejected`) and force 1-RTT while idempotent fenced RPCs execute safely.
- **S14.5.3 (UDP-blocked enterprise fallback):** Drop 100% of UDP packets between two racks via `iptables`/sim filter; verify automatic typed fallback to PQ-mTLS TCP within 1 RFC 6298 probe window with zero session loss.

---

### Item 14.6 — Google F1 Online Asynchronous Lease-Based Schema Changes
**Description:** Eliminate any cluster-wide synchronous DDL lock by implementing **Google F1 online asynchronous schema evolution** (Rae et al., PVLDB 2013) across both `SqliteDialect` and `PostgresDialect`:
- **Bounded-Lease Two-Version Invariant:** Every gateway, resolver, and storage node holds a short-lived **Schema Lease** (`schema_version`, `lease_expiry_hlc`, bounded by `BoundedClock`). A node MUST NOT execute or validate transactions against a table after its local schema lease expires (`Refusal::SchemaLeaseExpired`). Because the schema coordinator waits strictly until `now > previous_lease_expiry_hlc` before advancing from state $S_i$ to $S_{i+1}$, **at most two adjacent schema states can EVER coexist across 1,000,000 nodes simultaneously** — without contacting unreachable or dead nodes!
- **Four-State Monotonic State Machine (`ADD COLUMN` / `CREATE INDEX` / `ADD CONSTRAINT`):**
  1. `Absent` → no node knows about the index/column.
  2. `Delete-Only` → nodes delete entries on `DELETE`/`UPDATE` (preventing orphaned index entries) without exposing or writing new entries yet.
  3. `Write-Only` → nodes maintain the index/column on all writes (`INSERT`/`UPDATE`/`DELETE`) while background distributed backfill populates pre-existing rows idempotently (`PutIfAbsent`) using `QuorumGuard`-paced scans; queries cannot read it yet.
  4. `Public` → backfill verified complete at `backfill_hlc`; optimizer and readers immediately see the new index/column! (`DROP` runs the exact reverse trajectory: `Public → Write-Only → Delete-Only → Absent`.)

**Implementation Example:**
```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> DeleteOnly: Meta2 CAS + Wait(lease_expiry)
    DeleteOnly --> WriteOnly: Meta2 CAS + Wait(lease_expiry) + Start Paced Backfill
    WriteOnly --> Public: Backfill Complete @ backfill_hlc + Wait(lease_expiry)
    Public --> WriteOnly: DROP Phase 1 (Stop Reads)
    WriteOnly --> DeleteOnly: DROP Phase 2 (Stop Writes)
    DeleteOnly --> Absent: DROP Phase 3 (GC Storage)
```

```rust
/// Google F1 online asynchronous schema element state (at most 2 adjacent states live cluster-wide).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum SchemaElementState {
    Absent = 0,
    DeleteOnly = 1,
    WriteOnly = 2,
    Public = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaLease {
    pub table_id: u64,
    pub version: u64,
    pub lease_expiry_hlc: u64, // Checked against BoundedClock::latest() (~15 ns, 0 syscalls)
}

impl SchemaLease {
    /// Fail-closed lease check on every statement begin: guarantees the two-version F1 invariant
    /// even if this node has been completely partitioned from Meta2.
    #[inline]
    pub fn assert_valid(&self, now_latest_hlc: u64) -> Result<(), SchemaRefusal> {
        if now_latest_hlc >= self.lease_expiry_hlc {
            return Err(SchemaRefusal::LeaseExpired {
                table_id: self.table_id,
                version: self.version,
            });
        }
        Ok(())
    }
}
```

**Exacting Acceptance Criteria:**
- `ALTER TABLE ADD COLUMN`, `CREATE INDEX CONCURRENTLY`, and `DROP INDEX` execute with **`0 ms` foreground OLTP write stalls** and **NEVER block on unreachable, partitioned, or dead nodes**.
- Across 10,000 concurrent OLTP writes + online `CREATE INDEX` + `DROP INDEX` cycles in `hyper-sim` with injected partitions and clock uncertainty, **`0` orphaned index entries**, **`0` missing index entries**, and **`0` constraint violations** occur (`PRAGMA integrity_check` + index-table equivalence = 100%).
- Lease validation adds **`≤ 20 ns`** (`1` `BoundedClock` atomic load, `0` syscalls, `0` allocations) per statement.

**Exhaustive Behavioral Test Scenarios:**
- **S14.6.1 (Partitioned stale gateway during `CREATE INDEX`):** Partition Gateway B while `CREATE INDEX` advances `Absent → DeleteOnly → WriteOnly → Public`; verify Gateway B refuses local execution the instant its `SchemaLease` expires (never writing unindexed rows into a `Public` index!) and resumes cleanly after healing.
- **S14.6.2 (Concurrent `UPDATE`/`DELETE` vs. index backfill race):** Mutate and delete keys actively being scanned by the `WriteOnly` background backfill; verify idempotent MVCC-timestamped backfill never resurrects deleted rows or overwrites newer values with stale snapshots.
- **S14.6.3 (Crash mid-DDL rollback/resume):** Kill the DDL coordinator mid-`WriteOnly` backfill; verify a replacement coordinator resumes cleanly from the durable backfill cursor in `Meta2` or cleanly reverses `WriteOnly → DeleteOnly → Absent` on `CANCEL DDL`.

---

### Item 14.7 — Automated Short-Lived SPIFFE / SPIRE Post-Quantum Hybrid mTLS Identity & Live Rotation
**Description:** Eliminate static long-lived TLS certificates and manual PKI toil across thousands of nodes by wiring [`crates/amphora/src/transport/auth.rs`](../../crates/amphora/src/transport/auth.rs) and [`vendor/hyper-raft/crates/hyper-tls/`](../../vendor/hyper-raft/crates/hyper-tls) to short-lived cryptographic workload identities:
- **Dual Sovereign Identity Sources (Zero Cloud Dependency):**
  1. **Standard SPIFFE Workload API (`unix:///.../agent.sock` or named pipe on Windows):** Automatically fetches and rotates short-lived X.509 SVIDs from any operator-run SPIRE deployment.
  2. **Amphora Embedded Sovereign CA (`amphora ca` inside `Meta0`/`Meta1` Raft):** For air-gapped bare-metal clusters or laptops with zero external PKI infrastructure, Amphora's own Raft-replicated intermediate CA issues short-lived role-scoped SVIDs automatically after one-time bootstrap attestation!
- **Role-Scoped Authorization & PQ-Hybrid Cipher Enforcement:** Every peer certificate encodes `spiffe://<trust-domain>/cell/<cell_id>/role/<role>/node/<node_id>`. `Meta2` and `--role log` nodes enforce least-privilege RBAC cryptographically at the mTLS layer (e.g., a compromised `--role gateway` SVID can NEVER vote in Raft or mutate raw `--role chunk` stripes directly!). Cipher suites default to Post-Quantum Hybrid TLS 1.3 (`SECP384R1MLKEM1024`, `X25519MLKEM768`, `SECP256R1MLKEM768`).
- **Zero-Drop Atomic Rotation:** New SVIDs swap via an epoch-pinned `Arc`-free atomic TLS config slot (`amphora_daemon_tls_reloads_total`), preserving 100% of existing QUIC/TCP streams while signing all new handshakes and 0-RTT tickets with the fresh keypair.

**Implementation Example:**
```rust
/// Cryptographically verified peer identity extracted once per mTLS handshake (0 hot-path allocs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum NodeRole {
    All = 0,
    Gateway = 1,
    Resolver = 2,
    Log = 3,
    Cache = 4,
    Chunk = 5,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifiedSpiffePeer {
    pub trust_domain_hash: u64,
    pub cell_id: u32,
    pub role: NodeRole,
    pub node_id: u64,
    pub not_after_unix_s: u64,
}
```

**Exacting Acceptance Criteria:**
- Short-lived SVID rotation (tested at aggressive 60-second TTLs over a 1-hour soak on 64 nodes) drops **`0` active connections**, triggers **`0` failed transactions**, and increments `amphora_daemon_tls_reloads_total` monotonically.
- Presenting a valid `--role gateway` SVID to a Raft voting RPC or raw `--role chunk` write endpoint fails closed with `AuthRefusal::RoleNotAuthorized` before parsing payload bytes.
- Works out of the box completely air-gapped using Amphora's embedded CA on Linux (`amd64`/`arm64`), macOS (`arm64`), and Windows (`amd64`/`arm64`).

**Exhaustive Behavioral Test Scenarios:**
- **S14.7.1 (Zero-drop rotation under load):** Drive 50,000 TPS across a 16-node cluster while rotating both leaf SVIDs and intermediate trust bundles every 30 s; verify `0` dropped connections and `0` RPC errors.
- **S14.7.2 (Compromised gateway privilege escalation):** Forge a Raft `AppendEntries` and a `ChunkWrite` RPC signed by a legitimate `--role gateway` SVID; verify both are rejected at the transport RBAC boundary and audited to the RFC 6962 audit log.
- **S14.7.3 (Revoked/expired node eviction):** Allow a partitioned node's short-lived SVID to expire while partitioned; upon heal, verify peers reject its stale certificate until it re-attests cleanly.

---

## Phase 15: Five-Role Disaggregation, Shared NVMe Cache & Consistent Cell Membership (2,000 to 20,000 Nodes)

> **Goal:** Break the coupled compute-storage scaling wall so stateless SQL/Agent gateways scale `1 → 500,000` nodes in seconds with `0 GB` Raft snapshot copies, crush cold-start latency via a shared NVMe cache, and stabilize cell-wide failure detection and automated repair.

### Item 15.1 — Five-Role Single-Binary Disaggregation (`--role all, gateway, resolver, log, cache, chunk`) & Zero-Tax `--role all` Collapse
**Description:** Refactor [`crates/amphora/src/daemon.rs`](../../crates/amphora/src/daemon.rs) and [`crates/amphora/src/main.rs`](../../crates/amphora/src/main.rs) so the **exact same single `amphora`/`amphora.exe` binary** runs either in-process (`--role all`, default) or disaggregated across any subset of five stateless/stateful tiers:
1. **`--role gateway` (100% Stateless Compute):** Hosts PG 19 / SQLite / `Records` / Arrow Flight listeners, Flat PG Parser, Cost-Based DP Planner, `<50 µs` Copy-and-Patch JIT, `TxnArena`, `<10 µs` CoW `BranchOverlay`, and bounded `MetaCache`. Holds **zero durable local state** — starts in `< 500 ms` on bare metal, VMs, Firecracker microVMs, or containers and mounts any table/range via `Meta2` manifests with **`0 GB` Raft snapshot copy**!
2. **`--role resolver` (Elastic Sharded Conflict Validation):** Runs core-pinned single-owner `ResolverShard`s (`IntervalArena` + PG SSI + `EvalPlanQual` row-lock queues + Mako watermarks). On crash, a fresh replacement `--role resolver` recovers its active conflict window purely by replaying the last `conflict_window` seconds of closed `"ACE1"` envelopes from `--role log` in `< 500 ms`!
3. **`--role log` (Hot Rolling NVMe `VirtualLog` Loglets):** Runs 3–7 voter Copyset `HyperRaftLoglet` / `LazyOrderLoglet` / `FastPathLoglet` instances over local NVMe (`hyper-block`). Retains only a bounded hot rolling WAL window; once closed `"ACE1"` segments are materialized to `--role cache` and erasure-coded into `--role chunk` with a committed `Meta2` `SegmentManifest`, `--role log` truncates its local NVMe tail immediately — keeping Raft recovery & snapshot costs tiny even on petabyte databases!
4. **`--role cache` (Consistent-Hashed Shared NVMe Read/Pushdown Pool):** Detailed in Item 15.2.
5. **`--role chunk` (Sovereign LRC / Clay Erasure-Coded Bulk Storage):** Detailed in Items 14.4 & 17.4.
- **Zero-Tax `--role all` Seam:** Each inter-tier boundary is a generic static-dispatch Rust trait (`ResolverClient`, `LogClient`, `PageCacheClient`, `ChunkClient`). Under `--role all`, the compiler monomorphizes every hop to direct in-process borrowed calls (`0` sockets, `0` framing, `0` copies).

**Implementation Example:**
```rust
/// Static-dispatch tier seam: compiles to zero-overhead direct calls under `--role all`,
/// and priority-multiplexed hyper-quic RPCs under disaggregated `--role gateway|resolver|log|cache|chunk`.
pub trait ResolverSeam: Send + Sync {
    /// Single-round parallel conflict validation of an encoded "ACE1" CommitEnvelope slice.
    fn validate_and_stamp(
        &self,
        shard_id: u32,
        read_snap_hlc: u64,
        envelope_ref: &[u8],
    ) -> Result<ResolverDecision, Refusal>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolverDecision {
    /// Approved with authoritative commit_hlc; gateway or resolver forwards directly to VirtualLog.
    Approved { commit_hlc: u64, log_term: u64 },
    /// Exact conflict witness for MV3C partial repair (Phase 7) or PG 40001 / SQLite BUSY.
    Conflict { key_hash: u64, conflicting_hlc: u64 },
}
```

**Exacting Acceptance Criteria:**
- `--role all` single-node embedded latency, throughput, and idle RSS (`< 15 MiB`) regress by **`≤ 1%`** compared to the pre-disaggregation baseline (verified by `bench/cc_gate` Item 0.1).
- Scaling `--role gateway` from `10 → 500` nodes completes in **`≤ 10 s`** with **`0 GB`** Raft snapshot transfer and immediate linear read/write throughput scaling.
- Killing a `--role resolver` node mid-workload triggers replacement recovery from `--role log` tail in **`≤ 1 s`** with **`0` lost commits** and **`0` serializability violations**.
- Killing a `--role log` leader while holding a 10 TB cold dataset completes Raft catch-up using only the hot rolling WAL window (`< 2 GiB`) rather than copying 10 TB of cold pages!

**Exhaustive Behavioral Test Scenarios:**
- **S15.1.1 (Zero-state gateway churn chaos):** Continuously kill and respawn 20% of `--role gateway` nodes every 15 seconds during a 30-minute mixed SQLite + PG 19 + `Records` workload; verify `0` lost acknowledged commits, `0` Elle anomalies, and `< 1 s` time-to-first-query on fresh gateways.
- **S15.1.2 (Resolver crash-recovery conflict fidelity):** Commit transaction `T1` writing key `K`, kill the owning `--role resolver` node before `T1` leaves the conflict window, respawn resolver, then submit `T2` with `read_snap_hlc < T1.commit_hlc` reading `K`; verify the recovered resolver catches the conflict from replayed `"ACE1"` tail and rejects `T2` with `40001` (zero silent write skew!).
- **S15.1.3 (Monolithic `--role all` parity):** Run the entire Phase 0–12 embedded benchmark and correctness suite under `--role all` on Linux `amd64`/`arm64`, macOS `arm64`, and Windows `amd64`/`arm64`; verify zero behavioral drift and `≤ 1%` perf delta.

---

### Item 15.2 — Consistent-Hashed Shared Distributed NVMe Cache (`--role cache`, Sharded `SIEVE` + Bounded-Load Maglev)
**Description:** Eliminate the classic disaggregated-storage cold-start cliff (where spinning up 500 fresh stateless gateways triggers a thundering-herd miss storm against bulk storage) with a dedicated **Shared Distributed NVMe Cache Tier (`--role cache`)** in [`crates/amphora/src/chunk_cache/`](../../crates/amphora/src/chunk_cache/mod.rs), modeled on ClickHouse Cloud's Distributed Cache:
- **Bounded-Load Maglev Consistent Hashing (`maglev.rs`):** Gateways locate the owning `--role cache` host for any validated immutable `(segment_id, block_offset, block_len)` (`CacheBlockKey`) in **O(1)** using a precomputed prime Maglev lookup table (`MAGLEV_TABLE_SIZE = 655_373`, compact `MAGLEV_COMPACT_TABLE_SIZE = 65_537`; Eisenbud et al., NSDI 2016) with Mirrokni et al. exact rational **Bounded Load (`5/4 = 1.25×` average load cap)** so hot partitions spill deterministically to secondary/next healthy cache hosts without saturating one host. Membership updates rebuild the table off-lock and swap an `Arc<ClusterSnapshot>` under a `RwLock`, while per-gateway `ClusterHandle` / `MaglevHandle` handles serve steady-state reads with one `Acquire` epoch load and zero view-lock traffic.
- **Portable Sharded `RwLock` RAM `SIEVE` & Circular `std::fs::File` Disk Tier (`sieve.rs`, `mod.rs`):** Each `--role cache` host (`CacheNode`) pairs 128-byte-aligned `RwLock`-sharded RAM `SIEVE` queues (Zhang et al., NSDI 2024; atomic `visited` bits updated under shared read locks, bounded `SIEVE` eviction under per-shard write locks, accounted against `crate::memory::Budget` `Use::Caches` per `AC-MB.1.2` with external-RSS pressure protection) with an optional local circular NVMe backing file (`DiskTierConfig`). The disk tier opens its file exclusively via `OpenOptions::create_new(true)` (never silently truncating an existing file) and serializes `std::fs::File` seek/read/write calls under a `Mutex` with **zero `fsync`/`sync_data` durability barriers** and zero `unsafe` or platform-specific `#[cfg]` code across Linux, macOS, and Windows. Every block admitted or read back is verified in constant time (`CtOutput<Sha256>`) against its committed **FIPS 180-4 SHA-256** `BlockDigest` from `SegmentManifest::shard_hashes`; corrupt or I/O-faulted local entries are evicted immediately and healed from upstream.
- **Sharded Event-Driven Request Coalescing (`single_flight.rs`, `cluster.rs`):** When hundreds of gateways miss on the same cold block simultaneously, the owning `CacheNode` coalesces all concurrent callers onto **1 single upstream `ChunkFetcher` read** via sharded `Mutex<HashMap<..>>` + `Condvar` (`SingleFlight`, zero polling/sleeps) with event-driven `CancelToken` cancellation, waiter deadlines, leader-abandonment takeover, and explicit `max_in_flight` bulkheads. `CacheCluster` also maintains a bounded fallback `SingleFlight` for total cache-tier outages and normalizes upstream `ChunkFetcher` failures into `CacheError::Upstream` so upstream faults never amplify across cache hosts.
- **Dual-Mode Warm-Up & Pushdown Ready:** `CacheNode::warm` supports proactive write-through warming of verified immutable blocks (`--role log` warming newly closed segments as they archive to `--role chunk`), and verified `CachedBlock` buffers directly prepare for Item 16.3's vectorized `FastLanes` pushdown filters.

**Implementation Reference (`crates/amphora/src/chunk_cache/maglev.rs`, `mod.rs`):**
```rust
/// Validated immutable block address (`block_len > 0`, `block_offset + block_len <= u32::MAX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CacheBlockKey {
    segment_id: SegmentId,
    block_offset: u32,
    block_len: u32,
}

/// Deterministic O(1) Maglev consistent-hash ring with Mirrokni 5/4 bounded-load spill.
/// `CacheCluster` swaps `Arc<ClusterSnapshot>` under `RwLock` only on membership changes;
/// steady-state `ClusterHandle` reads check `epoch: AtomicU64` with `Acquire` and take no lock.
pub struct MaglevRing {
    table: Box<[u16]>,        // Default prime M = 655_373 (compact M = 65_537)
    nodes: Box<[NodeSlot]>,   // Sorted by NodeId, carrying atomic liveness & active_load
    healthy_count: AtomicUsize,
    total_load: AtomicU64,
    factor: BoundedLoadFactor,
}

impl MaglevRing {
    /// Returns `(primary, secondary)` over all ring members in O(1) (short-circuits 1-node rings).
    #[inline]
    pub fn route_pair(&self, key: CacheBlockKey) -> Option<(NodeId, NodeId)> {
        let len = self.table.len();
        if len == 0 || self.nodes.is_empty() {
            return None;
        }
        if self.nodes.len() == 1 {
            let only = self.nodes.first()?.node_id;
            return Some((only, only));
        }
        let idx1 = self.slot_index(key)?;
        let n1 = usize::from(*self.table.get(idx1)?);
        let p1 = self.nodes.get(n1)?.node_id;
        let mut step: usize = 1;
        while step < len {
            let idx2 = idx1.checked_add(step)?.checked_rem(len)?;
            let n2 = usize::from(*self.table.get(idx2)?);
            if n2 != n1 {
                let p2 = self.nodes.get(n2)?.node_id;
                return Some((p1, p2));
            }
            step = step.checked_add(1)?;
        }
        Some((p1, p1))
    }
}
```

**Exacting Acceptance Criteria:**
- Adding 200 brand-new cold `--role gateway` nodes hits **`≥ 95%` cache hit rate** on the shared `--role cache` pool on query #1 (`p99` page fetch `≤ 800 µs` on LAN NVMe vs. multi-ms erasure-decode misses).
- 500 concurrent gateways requesting the exact same cold 64 KiB stripe trigger **exactly `1` chunk-mesh read** (single-flight coalescing verified via counter).
- Adding or removing 1 `--role cache` host in a 100-node cache pool disrupts **`≤ 1.5%`** of cached key mappings (Maglev minimal disruption) and causes **`0` query errors**.
- Every block read back from `--role cache` verifies its constant-time FIPS 180-4 SHA-256 `BlockDigest` against `SegmentManifest::shard_hashes` (`0` silent cache corruption possible).

**Exhaustive Behavioral Test Scenarios:**
- **S15.2.1 (Thundering-herd cold stripe storm):** Launch 1,000 concurrent gateways querying the exact same uncached analytical table simultaneously; assert chunk-mesh read count equals `1 × stripe_count` (not `1,000×`) and `p99.9` stays bounded.
- **S15.2.2 (Cache host kill mid-read):** Kill 3 `--role cache` hosts instantaneously during heavy mixed OLTP/HTAP reads; verify affected gateways fail over cleanly to secondary cache host / `--role chunk` with `0` user-visible errors.
- **S15.2.3 (Hot-partition bounded-load spill):** Direct 100% of reads at a single 4 KiB hot index root page across 64 cache hosts; verify bounded-load spill spreads load cleanly across primary + secondary cache hosts without saturating one host's NIC.

---

### Item 15.3 — Rapid Expander-Graph Consistent Cell Membership Paired with Copyset Lifeguard & Late Homework
**Description:** Build Amphora's **two-tier sovereign failure detector** so a 2,000-node cell never suffers SWIM-style split views, asymmetric-link flapping, or false evictions during grey disk/network brownouts:
1. **Data-Plane Copyset Tier (Already Built, Kept Zero-Constant):** Retain [`vendor/hyper-raft/crates/hyper-liveness/`](../../vendor/hyper-raft/crates/hyper-liveness) (NFD-E + Cantelli + Allan $T_c$ + Jeffreys MTBF + durable **Flush Proofs** + storage-level Lifeguard **`OwnProof`** + kernel NIC stamps) exclusively over each node's bounded **`<= 64`-peer copyset neighborhood** — giving sub-second local Raft leader failover with `O(1)` peer overhead.
2. **Cell-Plane Membership Tier — Rapid Expander-Graph Multi-Process Cut Detection (Suresh, Malkhi et al., USENIX ATC 2018):**
   - Arrange all `500..2,000` nodes in a cell into `K` pseudo-random rings forming a **constant-degree expander graph** (`K = 10` monitors watch each subject; every node monitors only `K` others — strictly $O(K)$ probes/node regardless of cell size!).
   - **Multi-Source Corroboration & Almost-Everywhere Cut Detector (`{K, H, L}`):** A single observer's alert NEVER triggers suspicion (eliminating asymmetric single-link drops!). A subject enters the *unstable* band once `L` monitors report alerts and enters the *stable cut* only once `≥ H` monitors corroborate; a view proposal waits until **no subject remains in the unstable `(L, H)` band**, batching correlated rack/switch failures into **one single clean view change**!
   - **Leaderless Strongly Consistent Consensus:** Every cell member commits the exact same linearized membership sequence `ViewId(1, 2, 3, ...)` via Rapid's 1-RTT Fast-Paxos consensus (falling back to cell `Meta2` Raft only on rare tie conflict) — **100% of healthy cell members agree on who is in the cell at every `ViewId`**.
3. **Late Homework Integration (`hyper-timing::round` + Hyperscale AD-26):** Any cell-wide drain, chunk-repair wave, or slow-but-making-progress node publishes signed **`ProgressWitness`** heartbeats into **`DeadlineExtender`** (`RoundBudget::derive`), extending grace windows dynamically when verifiable I/O/network progress is ongoing while failing closed immediately if a hard progress stall or BOCPD/K-S anomaly is confirmed.

**Implementation Example:**
```mermaid
flowchart LR
    subgraph RapidGraph["Rapid Expander Graph (K=10 Monitors / Subject -> O(1) Probes/Node)"]
        M1["Monitor 1"] -.->|"Edge Alert"| Sub["Subject Node X"]
        M2["Monitor 2"] -.->|"Edge Alert"| Sub
        MK["Monitor K"] -.->|"Edge Alert"| Sub
    end

    Cut["Multi-Process Cut Detector\n• < L alerts: Ignore (asymmetric drop!)\n• L..H alerts: Unstable (defer cut)\n• >= H alerts + 0 unstable: Stable Cut!"]
    LH["Late Homework Gate\n(ProgressWitness / RoundBudget\nprotects slow-but-working nodes)"]
    Cons["1-RTT Leaderless Fast-Paxos\n(Fallback: Cell Meta2 Raft)"]
    View["Linearized Cell ViewId(v+1)\nUpdates MaglevRing & ShardManager"]

    RapidGraph --> Cut --> LH --> Cons --> View
```

```rust
/// Rapid multi-process cut detector state per cell membership epoch (sans-IO pure core).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectCutState {
    Healthy,
    /// Between L and H corroborating alerts: hold view proposal to batch correlated rack faults.
    Unstable { alert_count: u8 },
    /// Reached >= H corroborating monitors (and failed Late Homework progress witness check).
    StableRemove { alert_count: u8 },
}

#[derive(Debug, Clone, Copy)]
pub struct RapidCutConfig {
    pub monitors_per_subject: u8, // K (default derived from cell expander degree, e.g. 10)
    pub high_watermark: u8,       // H (e.g. 9: requires strong multi-path corroboration)
    pub low_watermark: u8,        // L (e.g. 3: filters single-link asymmetric drops)
}

impl RapidCutConfig {
    #[inline]
    pub fn classify(&self, alert_count: u8, has_fresh_progress_witness: bool) -> SubjectCutState {
        if alert_count < self.low_watermark || has_fresh_progress_witness {
            SubjectCutState::Healthy
        } else if alert_count < self.high_watermark {
            SubjectCutState::Unstable { alert_count }
        } else {
            SubjectCutState::StableRemove { alert_count }
        }
    }
}
```

**Exacting Acceptance Criteria:**
- Injecting asymmetric single-link packet drops (`100%` loss on `1..2` edges), flip-flopping ToR links (10 Hz up/down), or 1-node GC/disk pauses with valid `ProgressWitness` causes **`0` false cell evictions** and **`0` divergent membership views**.
- Simultaneous failure of an entire 40-node rack in a 2,000-node cell converges to **one single linearized view change** across 100% of surviving 1,960 nodes in **`≤ 2 s`**.
- Per-node membership probe bandwidth stays strictly **`O(K)` (`< 50 KiB/s`)** as cell size scales from 50 to 2,000 nodes.

**Exhaustive Behavioral Test Scenarios:**
- **S15.3.1 (Asymmetric grey partition immunity):** Drop 100% of packets between Node X and 2 of its 10 Rapid monitors while keeping the other 8 healthy; run for 10 minutes; assert `0` view changes and `0` spurious suspicions.
- **S15.3.2 (Correlated 40-node rack death batching):** Kill 40 nodes simultaneously in a 1,000-node `hyper-sim` cell; verify Rapid coalesces all 40 removals into `≤ 2` linearized view changes (not 40 cascading thrashing view storms!) and every surviving node sees identical `ViewId`.
- **S15.3.3 (Late Homework slow-repair protection):** Throttle Node Y's disk bandwidth by 10× while it actively streams verifiable `ProgressWitness` chunks during a heavy compaction; verify Node Y is NOT evicted while making monotonic progress, yet IS evicted promptly within `1` `RoundBudget` once its disk stalls completely (`0` progress).

---

### Item 15.4 — `QuorumGuard`-Gated Autonomous LRC Reconstruction, Background Scrubbing & Graceful Drain
**Description:** Make large fleets **self-healing without human midnight pager duty** while strictly guaranteeing repair storms can never take down foreground OLTP:
- **Redundancy-Priority Repair Scheduler:** Cell-local repair coordinators subscribe to linearized Rapid `ViewId` changes (Item 15.3) and scan `Meta2` `SegmentManifest`s to enqueue degraded stripes into a strict 3-tier priority heap:
  - `Tier 0 (Emergency):` Stripes missing `≥ 2` chunks (1 fault away from unrecoverable loss!) — reconstructed immediately.
  - `Tier 1 (Degraded):` Stripes missing `1` chunk — repaired after a brief `QuorumGuard` churn-dampening grace window (avoiding wasted rebuilds on brief 30 s host reboots!).
  - `Tier 2 (Rebalance / Proactive Scrub):` Planned host drains (`amphora node drain`) and continuous background BLAKE3 scrubbing verifying 100% of stored chunks on every host cyclically.
- **Foreground-Headroom Dynamic Throttling (Zero Fixed MB/s Constants):** Extend [`vendor/hyper-raft/crates/hyper-durable/src/quorum_guard.rs`](../../vendor/hyper-raft/crates/hyper-durable/src/quorum_guard.rs) (`EvictionLimiter` scaled-ns GCRA + `EvenQuorumCliff`) with a **closed-loop PID/AIMD repair pacer** watching live foreground `P1` OLTP `p99` and NVMe queue depth. When OLTP traffic spikes, `Tier 1`/`Tier 2` repair rates smoothly yield to near-zero; when foreground traffic drops, repair ramps automatically up to full measured NIC/NVMe ceiling!
- **Graceful Zero-Impact Node Drain:** `amphora node drain` marks a host `Draining` in Rapid + `Meta2`, transfers all Raft leadership off in `< 100 ms`, replicates live Raft learners and `LRC` chunks onto Fate-disjoint replacements within `QuorumGuard` limits, and signals `SafeToPowerOff` once zero live replicas or sole chunks remain.

**Implementation Example:**
```rust
/// Priority key for autonomous self-healing repair (strictly prioritizes stripes closest to loss).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RepairPriority {
    /// Higher missing_chunks sorts first (Emergency 2-missing > Degraded 1-missing > Drain 0-missing).
    pub missing_chunks: u8,
    /// Lower remaining_fault_margin sorts first (0 = next single failure loses data!).
    pub inv_fault_margin: u8,
    pub stripe_id: u64,
}
```

**Exacting Acceptance Criteria:**
- Losing 1 full `--role chunk` node holding 4 TB of `LRC(12, 2, 2)` chunks across a 64-node cell triggers **parallel many-to-many reconstruction** across all 63 surviving hosts (reading only `6` local-group peers per stripe) and completes full redundancy restoration at **`≥ 80%`** of aggregate spare cluster disk/NIC headroom while raising foreground `P1` OLTP `p99.9` by **`≤ 25%`**.
- Transient 20-second host reboot triggers **`0` wasted bulk chunk copies** (dampened cleanly by `QuorumGuard` grace window).
- Continuous bit-rot scrubber detects and auto-heals 100% of injected silent single-bit disk corruptions without user intervention or read failure.
- `amphora node drain` completes with **`0` dropped queries**, **`0` unavailable ranges**, and **`0` violated Fate constraints**.

**Exhaustive Behavioral Test Scenarios:**
- **S15.4.1 (Double-failure priority preemption):** Start repairing 10,000 `1-missing` degraded stripes after Host A dies, then kill Host B causing 50 stripes to become `2-missing`; verify the repair queue immediately preempts `Tier 1` and repairs all 50 `Tier 0` stripes first!
- **S15.4.2 (Foreground OLTP spike yield):** While `Tier 1` chunk repair runs at full speed, inject a sudden 5× OLTP write burst; verify the AIMD/GCRA pacer throttles repair bandwidth automatically within `< 500 ms` so OLTP `p99.9` remains within SLA, then resumes repair once the burst ends.
- **S15.4.3 (Reboot flap vs. permanent death):** Reboot 5 hosts sequentially for 15 seconds each; verify `0` bulk data transfers start during the grace window and full health resumes cleanly upon rejoin.

---

## Phase 16: Sovereign Global Time, Distributed MPP HTAP & Geo-Scale Speculative Transactions (20,000 to 100,000 Nodes)

> **Goal:** Achieve sub-microsecond bounded global time on sovereign hardware without AWS ClockBound, unlock petabyte-scale distributed SQL analytics directly over live MVCC data without ETL, and scale interactive multi-shard geo-transactions across continents.

### Item 16.1 — Sovereign Sub-Microsecond Global Time (`PTP` + `Graham` Thermal Modeling + `Sundial` + `Huygens`) & Hierarchical Edge PoPs
**Description:** Upgrade [`crates/amphora/src/replication/bounded_clock.rs`](../../crates/amphora/src/replication/bounded_clock.rs) (keeping its ~15 ns zero-syscall shared-memory seqlock reader fast path unchanged!) with a **4-layer 100% sovereign time synchronization engine** that delivers TrueTime-class external consistency on bare metal, VMs, Firecracker microVMs, containers, Linux, macOS `arm64`, and Windows with **zero required cloud clock APIs**:
1. **Layer 1 — Commodity IEEE 1588 PTP + Hardware NIC Timestamps:** On bare-metal Linux hosts with PTP Hardware Clocks (`PHC`, `SO_TIMESTAMPING`), synchronize pairwise clocks to `~100 ns` precision directly from local grandmaster switches/GNSS antennas.
2. **Layer 2 — Sundial Fault-Tolerant Backup Sync Trees (Li et al., OSDI 2020):** Pre-compute edge-disjoint backup spanning trees inside every cell so grandmaster or spine-switch failures fail over in **`< 1 ms`** without uncertainty blowup.
3. **Layer 3 — Graham Onboard Thermal Crystal Calibration (Najafi & Wei, NSDI 2022 Best Paper):** Continuously fit each host's quartz oscillator frequency drift against its onboard CPU/NIC thermal sensors (standard `hwmon`/ACPI sensors). Cuts worst-case assumed crystal drift **`2,000×`** — from `200 ppm` (`200 µs/s`) down to **`100 ppb` (`0.1 µs/s`)** — keeping `BoundedClock` uncertainty `ε` inside **single-digit microseconds** even across a 10-second PTP sync outage!
4. **Layer 4 — Huygens Software Coded-Probe + SVM Mesh (Geng et al., NSDI 2018):** On VMs, Firecracker microVMs, containers, macOS `arm64`, and Windows lacking hardware PTP NICs, run pairwise coded-probe UDP timestamps filtered by a lightweight Support Vector Machine (discarding queuing-delayed packets) + network-effect triangulation to achieve `~10–50 µs` uncertainty purely in software! *(Optional cloud adapters such as EC2 ClockBound auto-detect if present, never required.)*
- **Hierarchical Edge PoP Scaling:** Cap active `Detock` SCC participation to **32–64 macro-regions**, while unlimited edge PoPs (hundreds/thousands globally) attach as read/local-home satellites using `ClosedTimestamp`, causal `SessionToken`, and `Rule::Home` local groups!

**Implementation Example:**
```rust
/// Shared-memory lock-free BoundedClock snapshot updated by sovereign time daemon
/// (PTP+Graham+Sundial on bare metal; Huygens SVM mesh on VMs/containers/macOS/Windows).
/// Reader hot path: 1 seqlock read + 1 monotonic counter read (~15 ns, 0 syscalls, 0 allocs).
#[repr(C, align(128))]
pub struct SovereignClockShm {
    pub seq: AtomicU64,               // Even = stable, odd = writer updating
    pub ref_mono_ns: AtomicU64,       // Monotonic TSC/CNTVCT baseline at last sync
    pub ref_utc_ns: AtomicU64,        // Synchronized UTC nanoseconds at ref_mono_ns
    pub base_err_ns: AtomicU64,       // Measured sync uncertainty at last sample
    pub drift_ppb: AtomicU32,         // Graham thermally-calibrated bound (100 ppb bare metal;
                                      // conservative fallback 200_000 ppb if uncalibrated!)
    pub source_tier: AtomicU8,        // 1=PTP+Graham, 2=Sundial, 3=Huygens, 4=FailClosedUnsynced
    pub valid_until_mono_ns: AtomicU64, // Hard lease expiry: fail closed if daemon dies!
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeWindow {
    pub earliest_ns: u64,
    pub latest_ns: u64,
}
```

**Exacting Acceptance Criteria:**
- `BoundedClock::now()` executes in **`≤ 25 ns` p99** with **`0` syscalls** and **`0` allocations** across Linux, macOS `arm64`, and Windows.
- On PTP+Graham bare-metal clusters, `commit-wait` (`2ε`) stays **`≤ 500 µs` p99** under healthy operation and **`≤ 2 ms`** even during a 10-second grandmaster outage with a 15°C host temperature ramp!
- On VMs/containers/macOS/Windows without hardware PTP, Huygens mesh maintains **`≤ 200 µs` p99** LAN clock error (vs. `10–50 ms` NTP).
- If the time daemon freezes past `valid_until_mono_ns` or exceeds max safe uncertainty, the node **fails closed** (`ClockRefusal::Unsynchronized`) rather than ever violating External Consistency!

**Exhaustive Behavioral Test Scenarios:**
- **S16.1.1 (PTP partition + thermal ramp linearizability):** Sever the PTP grandmaster in `hyper-sim` while ramping simulated host crystal temperature by `+20°C` over 30 seconds; run 10,000 strict-serializable cross-shard read-after-write histories; verify **`0` real-time linearizability violations** (true time stays strictly inside `[earliest_ns, latest_ns]`).
- **S16.1.2 (Time daemon crash fail-closed):** `SIGKILL` the local time-sync daemon; verify the engine continues safely until `valid_until_mono_ns` expires, then refuses external-consistency commits cleanly with `ClockRefusal::Unsynchronized` (never silently fabricating timestamps!).
- **S16.1.3 (Huygens queue-delay filtering):** Inject 5 ms queuing spikes onto 30% of probe packets across a 32-node container mesh; verify the Huygens SVM filter rejects delayed probes and keeps `ε ≤ 250 µs`.

---

### Item 16.2 — Distribution-Aware Bushy DP Query Optimizer (`Exchange` / `Shuffle`) & Distributed MPP Execution Engine
**Description:** Extend Amphora's connected-subset bushy DP cost-based optimizer ([`crates/engine/translate/optimizer/`](../../crates/engine/translate/optimizer/OPTIMIZER.md)) from single-node plans into a **full massively parallel processing (MPP) distributed optimizer and execution runtime**:
- **Physical Distribution Properties (System R* / Orca / Calcite style):** Annotate every DP memo group (`DpState`) with required and delivered physical distribution properties: `HashPartitioned(col_indices)`, `RangePartitioned(col_indices)`, `ReplicatedBroadcast`, and `Singleton(coordinator)`.
- **Costed `Exchange` Operators & Partition-Wise Zero-Shuffle Joins:** Insert `Exchange(HashShuffle | RangeShuffle | Broadcast | Gather)` operators only when a parent operator's required distribution mismatches its child's delivered distribution, costing exact network serialization + NIC bandwidth bytes from `ANALYZE` multi-column cardinality estimates + `MachineProfile` NIC speed! When two tables are co-partitioned on the join key (`RangePartitioned` or `HashPartitioned` over matching `Meta2` boundaries), the optimizer automatically emits a **0-shuffle local partition-wise join**!
- **Stateless Tier-1 MPP Fragment Scheduler:** Break physical plans into pipelined execution **Stages** separated by `Exchange` boundaries and schedule fragment workers elastically across stateless `--role gateway` nodes.
  - Every hash-join build table and hash-aggregation state runs inside a strict per-stage `MemoryBudget` with **automatic Grace-hash NVMe spill** (never OOMing gateways on 100 TB joins!).
  - Integrates with **Late Homework (`RoundBudget`)** stage monitoring: straggler stateless MPP fragments are speculatively hedged on an idle gateway after exceeding the stage's learned `p95` completion curve!

**Implementation Example:**
```mermaid
flowchart TB
    Coord["Coordinator Gateway (Gather Singleton + Final ORDER BY / LIMIT)"]
    Ex2["Exchange: Gather (Compressed FastLanes / Arrow Flight over hyper-quic)"]
    Stage2["MPP Stage 2: Stateless Gateway Workers (1..W)\n• HashJoin + Partial GroupBy (Spill-to-NVMe Bounded RAM)\n• Co-Located Partition-Wise Joins Skip Shuffle Completely!"]
    Ex1["Exchange: HashShuffle(join_key) OR Broadcast (Small Build Side)"]
    Stage1["MPP Stage 1: Storage-Side Pushdown on --role cache / --role chunk\n• Copy-and-Patch Predicates + FastLanes filter_interleaved\n• Live LogTailOverlay + MVCC Snapshot Merge @ read_hlc"]

    Stage1 --> Ex1 --> Stage2 --> Ex2 --> Coord
```

```rust
/// Physical distribution property tracked per DP memo state in crates/engine/translate/optimizer.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DistributionProp {
    /// Any distribution acceptable (e.g., local projection / filter).
    Any,
    /// All tuples collected on the coordinator gateway (final LIMIT / ORDER BY).
    Singleton,
    /// Small build side replicated to every worker in the stage (costed against BroadcastThreshold).
    Broadcast,
    /// Hash-partitioned on exact expression column ordinals (matching keys eliminate shuffles!).
    HashPartitioned(SmallColVec),
    /// Range-partitioned aligned with Meta2 range descriptors (enables 0-shuffle range joins!).
    RangePartitioned(SmallColVec),
}

/// Costed physical Exchange operator injected by the DP property enforcer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeOp {
    pub target: DistributionProp,
    pub wire_codec: ShuffleCodec, // FastLanesZeroCopy | ArrowFlightIpc
    pub est_rows: u64,
    pub est_wire_bytes: u64,      // Accounts for BtrBlocks/FSST compression ratio!
}
```

**Exacting Acceptance Criteria:**
- Differential equivalence test against single-node exact execution produces **`0` row, NULL, ordering, or rounding discrepancies** across the entire TPC-H (22 queries), TPC-DS subset, ClickBench (43 queries), and PG 19 regression query corpus!
- Co-partitioned table joins emit **0 `Exchange` shuffle bytes** (verified mechanically via `EXPLAIN QUERY PLAN FORMAT=JSON`).
- Scaling a 10 TB distributed analytical scan/join from `8 → 128` `--role gateway` MPP workers achieves **`≥ 0.80×` linear speedup** with **`0` OOM kills** even when intermediate hash tables exceed gateway RAM by 4× (automatic Grace-hash NVMe spill verified).

**Exhaustive Behavioral Test Scenarios:**
- **S16.2.1 (Skewed join key anti-OOM spill):** Run a distributed join where 50% of build rows share one skewed key (`id = 0`) across 32 MPP workers constrained to 512 MiB RAM each; verify automatic Grace-hash partitioning + spill completes cleanly with exact output and `0` OOM crashes.
- **S16.2.2 (Mid-shuffle MPP worker kill):** Kill 3 stateless MPP fragment workers mid-query during a 100 GB aggregation; verify the stage scheduler deterministically reschedules the failed fragments on surviving gateways and returns exact results with `0` user-visible error.
- **S16.2.3 (Small-table broadcast vs. large-table hash shuffle cost selection):** Run a join between a 10 KB dimension table and a 1 TB fact table; verify the DP optimizer automatically chooses `Broadcast` for the 10 KB table (`0` shuffle of the 1 TB fact table!), then flip table sizes and verify `HashShuffle` is selected cleanly.

---

### Item 16.3 — Storage-Side Pushdown (`Copy-and-Patch` + `FastLanes`), Zero-Copy Arrow Flight Shuffles & Zero-ETL Live MVCC Merge
**Description:** Eliminate network saturation on 100 TB–10 PB queries by pushing vectorized computation down to the data and merging live OLTP deltas on the fly:
- **Storage-Side Vectorized Pushdown (`--role cache` & `--role chunk`):** Gateways ship compact, verified, side-effect-free pushdown descriptors (predicate stencil IDs + `FastLanes` range bounds + partial aggregate specs) directly to `--role cache` / `--role chunk` nodes. Storage workers evaluate:
  1. Zone-map min/max pruning per 64 MiB segment and per 1,024-value `FastLanes` vector (`filter_interleaved` O(1) whole-vector skip!);
  2. `<50 µs` Copy-and-Patch compiled filter stencils over `BtrBlocks`/`FSST`-compressed columns (never decompressing rejected rows or unreferenced columns!);
  3. Partial aggregates (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG` pairs) before touching the NIC — cutting shuffle traffic by **`10×–100×`**!
- **Zero-Copy Compressed `FastLanes` & Apache Arrow Flight Wire Shuffles:** Transmit surviving batches directly in compressed `FastLanes` / Arrow IPC buffers over `hyper-quic` `P3` streams, plugging straight into Phase 12's [`crates/amphora-ffi/src/arrow_c.rs`](../../crates/amphora-ffi/src/arrow_c.rs) zero-copy C Stream Interface for Polars, DuckDB, PyArrow, and PyTorch consumers!
- **Strongly Consistent Zero-ETL Live MVCC Merge:** Every analytical scan carries an exact `read_hlc` snapshot timestamp. While `--role cache`/`--role chunk` streams immutable compacted `FastLanes` segments up to `manifest.durable_hlc`, the scanner merges live committed `"ACE1"` row deltas from `LogTailOverlay` / `UndoSlabBank` in `(manifest.durable_hlc, read_hlc]` on the fly — guaranteeing **exact Strict Serializable / Snapshot Isolated HTAP reads over live OLTP writes with zero ETL pipeline lag**!
- **Optional Sandboxed `AnyBlox` Archival Codecs:** For multi-decade cold archives with custom compression schemes, optionally execute untrusted decoder kernels inside a deterministic, byte-bounded WebAssembly sandbox (`AnyBlox`, VLDB 2024–2026) with zero host syscall access.

**Implementation Example:**
```rust
/// Compact, side-effect-free pushdown program shipped from Tier-1 MPP worker to --role cache / --role chunk.
/// Strictly bounded step count and zero host side effects (CLAUDE.md §2, §11).
#[derive(Debug, Clone)]
pub struct StoragePushdownRequest {
    pub segment_ref: SealedSegmentRef,
    pub read_snapshot_hlc: u64,
    pub projected_cols: SmallColVec,          // Late materialization: only touch needed columns!
    pub zone_predicates: Vec<ZoneBound>,      // Evaluated O(1) via FastLanes filter_interleaved
    pub filter_bytecode: Vec<u8>,             // Verified bounded expression bytecode -> Copy-and-Patch
    pub partial_aggs: Vec<PartialAggSpec>,    // Optional storage-side pre-aggregation
    pub max_output_bytes: u32,                // Hard wire backpressure cap per batch
}
```

**Exacting Acceptance Criteria:**
- Selective analytical queries (`1%` selectivity on 1 TB dataset) cut bytes transmitted across the datacenter fabric by **`≥ 25×`** compared to shipping raw pages to gateways.
- Zero-ETL live HTAP scan at `read_hlc` reflects commits acknowledged **`< 1 ms`** earlier with **`0` phantom rows**, **`0` dirty reads**, and **`0` stale reads** compared to a reference row-store scan at the identical `read_hlc`.
- Arrow Flight client streaming 10,000,000 rows from an MPP cluster sustains **`≥ 10 GiB/s`** aggregate throughput with **`0` extra server-side payload copies** per batch.

**Exhaustive Behavioral Test Scenarios:**
- **S16.3.1 (Live OLTP + Petabyte HTAP consistency):** Continuously run 20,000 TPS OLTP updates/deletes/inserts while 16 concurrent analytical MPP queries scan the exact same tables at pinned `read_hlc` snapshots spanning immutable `LRC` chunks + hot `LogTailOverlay`; verify every analytical query matches the exact analytical invariant at its `read_hlc` with `0` drift!
- **S16.3.2 (Pushdown vs. no-pushdown differential equivalence):** Execute all 43 ClickBench + 22 TPC-H queries twice — once with storage pushdown enabled and once with raw scan — and verify bit-identical result sets across `NULL`s, UTF-8 collations, `NaN`/`Inf`, and decimal overflows.
- **S16.3.3 (Hostile `AnyBlox` Wasm fuel limit):** Feed an intentionally infinite-looping archival Wasm decoder into the `AnyBlox` sandbox; verify fuel exhaustion aborts cleanly in `< 1 ms` with typed `CodecRefusal::FuelExhausted` and zero impact on sibling requests.

---

### Item 16.4 — `Mako` Speculative Geo-Replicated 2PC Watermarks & `PigPaxos` Observer Relays
**Description:** Break the two remaining geo-scale consensus bottlenecks — single-datacenter WAN stalls during multi-shard interactive commits and leader NIC saturation on high-fan-out global metadata groups:
1. **Mako Speculative Geo-Replicated 2PC with Vectorized Watermarks (OSDI 2025):** Upgrade [`crates/amphora/src/xgroup/adjudicator_2pc.rs`](../../crates/amphora/src/xgroup/adjudicator_2pc.rs) so interactive multi-shard transactions inside a datacenter execute and commit speculatively across local `ResolverShard`s at LAN latency (`< 500 µs`), stamping each shard's local dependency vector clock while replicating `"ACE1"` envelopes asynchronously across WAN `VirtualLog` loglets.
   - **Strict Externalization Fence:** A client response is released ONLY once the **vectorized geo-watermark** `W[shard]` across every participating shard catches up past the transaction's dependency vector — guaranteeing **zero uncommitted/speculative state is ever externally visible on datacenter crash**!
   - **Bounded Speculation Depth (Zero Unbounded Cascading Aborts):** Cap speculative chain depth per key dynamically from measured WAN RTT and failover frequency; if a WAN leader dies before watermarking, only the tiny bounded un-watermarked tail rolls back cleanly and re-executes internally before ever replying to clients.
2. **PigPaxos Randomized Follower Relay Aggregation (Charapko et al., SIGMOD 2021):** For global metadata and read-heavy groups (`Meta0`, `Rule::Global`) carrying `50–100+` regional learner/observer replicas, replace `1 → N` direct leader fan-out with randomized 2-level **PigPaxos relay trees** (leader sends to $\sqrt{N}$ random relays; each relay forwards to its $\sqrt{N}$ peer group and aggregates ACKs back). Cuts leader outbound NIC bandwidth and ACK interrupt CPU by **`10×`** while automatically bypassing failed relays on the very next round!

**Implementation Example:**
```rust
/// Mako vectorized geo-watermark gating externalization of speculative multi-shard commits.
/// Guarantees zero external visibility of un-replicated state on datacenter failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpeculativeCommitHandle {
    pub txn_id: u128,
    pub origin_shard: u32,
    pub spec_seq: u64,
    /// Compact fixed-cap dependency summary (shard_id, required_durable_seq);
    /// spills to bounded arena slice only for rare >4-shard txns.
    pub deps: [(u32, u64); 4],
    pub dep_len: u8,
}

impl SpeculativeCommitHandle {
    /// Returns true iff every dependency shard's WAN-replicated watermark has reached required_seq.
    #[inline]
    pub fn is_safe_to_externalize(&self, shard_watermarks: &impl Fn(u32) -> u64) -> bool {
        let len = usize::from(self.dep_len).min(self.deps.len());
        for i in 0..len {
            let Some(&(shard, req_seq)) = self.deps.get(i) else {
                return false;
            };
            if shard_watermarks(shard) < req_seq {
                return false;
            }
        }
        true
    }
}
```

**Exacting Acceptance Criteria:**
- On geo-replicated cross-continent TPC-C (3 continents, 80 ms WAN RTT, 16 shards), `Mako` speculative pipelining increases multi-core throughput by **`≥ 4×–10×`** over blocking WAN 2PC while maintaining **`0` Elle serializability anomalies** and **`0` externally leaked speculative commits** across 5,000 datacenter-crash seeds!
- On a 100-observer `Meta0` / `Rule::Global` group, `PigPaxos` cuts leader outbound bandwidth and CPU by **`≥ 8×`** while increasing commit `p99` by `≤ 1` local LAN hop (`< 500 µs`).

**Exhaustive Behavioral Test Scenarios:**
- **S16.4.1 (Datacenter hard power-off under Mako speculation):** Run 10,000 concurrent multi-shard transactions pipelined under `Mako`, then hard-kill an entire leader datacenter at random microsecond offsets across 2,000 seeds; verify **100% of acknowledged clients' writes survive** in the surviving regions and **0% of un-watermarked speculative state leaks** to any reader!
- **S16.4.2 (Cascading-abort depth cap):** Inject continuous conflicting updates on a hot chain during high WAN jitter; verify speculative chain depth stays strictly bounded by the adaptive cap with zero abort-cascade livelock.
- **S16.4.3 (PigPaxos relay node kill):** Kill 20% of relay nodes in a 100-observer `Meta0` group mid-broadcast; verify the leader rotates relay sets cleanly on the next round with `0` stalled observers and `0` lost updates.

---

## Phase 17: Planet-Scale Autonomous Cellular Fabric (100,000 to 1,000,000+ Nodes)

> **Goal:** Scale linearly from 100,000 to 1,000,000+ globally distributed sovereign nodes with ironclad per-cell blast-radius isolation, incast-proof commodity Ethernet, optional CXL 3.0 pod-scale memory pooling, MSR cold-archive economics, hierarchical telemetry, and strict multi-tenant QoS.

### Item 17.1 — Three-Level Meta-Range Hierarchy (`Meta0 → Meta1 → Meta2`), Autonomous 500–2,000-Node Cells & Cell-Scoped Canaries
**Description:** Complete the transition from single-cluster control to a **cellular planet-scale federation**:
- **Three-Level Meta-Range B-Tree (`Meta0 → Meta1 → Meta2 → Data Groups`):**
  - **`Meta0` (Global Root):** Tiny (< 1 MiB) global macro-partition directory mapping top-level tenant/table keyspace bands to `~100` `Meta1` shards, replicated via `PigPaxos` observers so every gateway caches `Meta0` locally with near-zero churn (refreshed only on rare macro splits).
  - **`Meta1` (Regional Routing):** Maps sub-ranges to individual **Cells** and their **`Meta2`** shards.
  - **`Meta2` (Cell Directory):** Authoritative per-cell range descriptors, `SegmentManifest`s, Copysets, and F1 schema leases.
- **Autonomous 500–2,000-Node Cells (Hard Blast-Radius Wall):** Every Cell owns an isolated Rapid expander graph (Item 15.3), isolated Shard Manager (Item 14.3), isolated `QuorumGuard` repair coordinator (Item 15.4), isolated `--role cache` Maglev ring (Item 15.2), isolated `--role chunk` LRC/Clay pool (Item 14.4), and isolated **`Application Floor`** ([`crates/amphora/src/replication/floor.rs`](../../crates/amphora/src/replication/floor.rs)).
- **Canary Wave Rollout Protocol:** Binary and format upgrades roll strictly cell-by-cell (`1 Canary Cell → 1% Cells → 10% Cells → 100%`). A bug, corrupt manifest, or performance regression inside Cell #1 is **physically incapable** of taking down Cells #2..#1,000!

**Implementation Example:**
```rust
/// Globally unique, cell-scoped resource address eliminating flat 1M-node lookup tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GlobalGroupId {
    pub region_id: u16,  // 0..63 macro-regions (+ edge PoP namespace)
    pub cell_id: u32,    // Autonomous 500..2,000-node failure blast-radius unit
    pub local_group: u64,// Unique inside cell's Meta2
}

/// Per-cell upgrade & blast-radius fence (replaces cluster-wide Application Floor bump).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CellFloorState {
    pub cell_id: u32,
    pub active_binary_floor: u32,
    pub target_binary_floor: u32,
    pub canary_cohort: CanaryCohort, // Canary | Wave1Pct | Wave10Pct | General
    pub auto_halt_triggered: bool,   // Set immediately if cell error/p99.9 budget trips
}
```

**Exacting Acceptance Criteria:**
- Routing lookup across `1,000,000` simulated nodes (`500` cells × `2,000` nodes, `50,000,000` data groups) resolves in **`≤ 3` network hops on total cold start** and **`0` network hops (`≤ 100 ns`) on warmed `MetaCache`** with fixed `≤ 64 MiB` gateway routing memory!
- Injecting a catastrophic control-plane bug (corrupted Shard Manager + full `Meta2` partition) inside Cell #1 produces **`0.00%` error-rate increase** and **`≤ 1%` latency impact** on Cells #2..#500.
- Cell-scoped canary deployment automatically halts rollout within `< 30 s` when the canary cell trips its `p99.9` or error-rate SLO gate.

**Exhaustive Behavioral Test Scenarios:**
- **S17.1.1 (Single-cell total annihilation drill):** Simultaneously crash 100% of nodes in Cell #7 of a 100-cell simulated federation; verify the remaining 99 cells continue serving local and unaffected cross-cell traffic with `0` cascading timeouts, `0` Rapid membership ripple outside Cell #7, and `0` `Meta0` instability.
- **S17.1.2 (Canary poison-pill auto-halt):** Deploy a mutant binary that injects a `5%` latency regression into Cell #1 (`Canary`); verify the rollout controller detects the canary cell breach, halts `Wave1Pct` automatically, and cleanly rolls Cell #1 back without advancing its `Application Floor`.
- **S17.1.3 (Cross-cell tenant migration):** Live-migrate a hot tenant's key range from Cell #12 to Cell #45 via `Meta1` CAS + `Mutation::Holding` fence; verify `0` lost writes, `0` stale reads, and `< 250 ms` cutover pause.

---

### Item 17.2 — `UEC 1.0` / `Falcon` Multipath Packet-Spraying Reliable Datagram Transport over Lossy Commodity Ethernet
**Description:** Eliminate 5,000-way MPP shuffle TCP Incast stalls AND RoCEv2 switch-PFC deadlocks on standard commodity Ethernet datacenters by adding an open-standard **multipath packet-spraying reliable datagram transport** behind [`vendor/hyper-raft/crates/hyper-transport/`](../../vendor/hyper-raft/crates/hyper-transport):
- **Per-Packet ECMP Path Spraying (UEC 1.0 June 2025 / Google Falcon SIGCOMM 2025):** Spray individual MTU-sized encrypted datagrams across *all* leaf-spine ECMP paths using randomized UDP source ports / IPv6 flow labels (`entropy_id`), bypassing elephant-flow hash collisions without requiring proprietary NICs or lossless switch Priority Flow Control (PFC).
- **Out-of-Order Tolerance & Direct `hyper-raft::Ahead` Coupling:** Track delivery with compact bitmask Selective ACKs (`SACK`) + receiver-driven delay-based credit pacing (`Swift` / `Falcon` RUE congestion control) and feed out-of-order delivered replication frames directly into `hyper-raft`'s existing out-of-order **`Ahead`** buffer — turning multipath reordering from a TCP catastrophe into a zero-penalty fast path!
- **100% Portable Fallback:** Runs over standard UDP/AF_XDP/io_uring-UDP on Linux bare-metal racks, hardware-offloaded UEC/Falcon NICs when present, and falls back transparently to `hyper-quic` (Item 14.5) across WAN, VMs, macOS `arm64`, and Windows. (Cloud-specific transports like AWS SRD/EFA remain strictly optional plugins.)

**Implementation Example:**
```rust
/// Multipath packet-spraying reliable datagram header (UEC 1.0 / Falcon-inspired, 0 switch PFC).
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct SprayDatagramHeader {
    pub magic_ver: u16,          // 0xAF01
    pub prio_flags: u8,          // Bits 0..1 = StreamPriority (P0..P3), bit 2 = ECN/Trimmed
    pub path_entropy: u8,        // Rotated across ECMP paths on every packet / ECN signal
    pub conn_id: u64,
    pub msg_id: u64,
    pub pkt_seq: u32,
    pub total_pkts: u32,
    pub credit_grant: u32,       // Receiver-driven incast pacing window (packets)
    pub tx_hw_ts_ns: u64,        // Sender timestamp for sub-us Swift/Falcon RTT gradient
}
```

**Exacting Acceptance Criteria:**
- Under a **1,000-to-1** MPP shuffle fan-in on lossy commodity Ethernet (PFC strictly OFF), `SprayDatagram` cuts `p99.9` flow completion time by **`≥ 5×`** vs. TCP, suffers **`< 1%` RTO timeout stalls**, and sustains **`≥ 90%`** aggregate bisection bandwidth.
- Dropping 1 of 8 spine switches mid-shuffle triggers automatic per-path entropy blacklisting within **`< 100 µs`** with **`0` dropped flows** and **`0` 200 ms TCP RTO cliffs**.
- Zero switch-level Priority Flow Control pause frames required (`0` PFC deadlock surface).

**Exhaustive Behavioral Test Scenarios:**
- **S17.2.1 (1,000-way Incast storm):** Simulate 1,000 storage nodes simultaneously blasting 1 MiB `FastLanes` shuffle batches into 1 MPP aggregator gateway over a congested Clos fabric; verify receiver-driven credit pacing eliminates switch buffer collapse and keeps `p99.9` completion time within `1.5×` ideal link serialization time.
- **S17.2.2 (Silent blackhole spine link):** Inject a silent 100% drop on ECMP path #3 out of 8; verify path-entropy probing excludes path #3 within `1` RTT and retransmits lost packets cleanly across paths `{0..2, 4..7}`.
- **S17.2.3 (Cross-OS fallback parity):** Run mixed Linux bare-metal (`SprayDatagram`) + macOS `arm64` / Windows (`hyper-quic`) nodes in one cluster; verify automatic transport capability negotiation with `0` framing errors.

---

### Item 17.3 — Pod-Scale CXL 3.0 Pooled Memory (`GFAM`) with `SIDLE` Node-Grained Tiering & Shared-Fate Guard
**Description:** On bare-metal CXL 3.0 racks providing Global Fabric-Attached Memory (`GFAM`, 150–400 ns sub-microsecond remote memory), exploit 10–100 TB pod-scale working sets without serialization overhead while strictly preserving consensus fault isolation:
- **Tree-Structure-Aware `SIDLE` Placement (PVLDB 2026):** Rather than naive OS page-level tiering (`NUMA` balancing) that randomly migrates hot B-link inner nodes into slower CXL memory, partition Amphora's memory structures explicitly by access physics inside `SeqlockPagePool`, `UndoSlabBank`, `BranchOverlay`, and MPP hash-join builders:
  - **Strictly Pinned in Local DDR5 (`~80 ns`):** `OptimisticFrame` Line 0 (`seq`, `tag`, `Hints[16]`), upper B-link internal routing pages, `TxnArena`s, `WorkerSlot`s, `MetaCache`, and `ResolverShard` hot intervals.
  - **Allocated in CXL 3.0 GFAM Pool (`~200–350 ns`):** Cold B-link leaf pages (`visited == 0` in `SIEVE` hand sweep!), historical `UndoSlabBank` runs older than the hot window, long-lived agent `BranchOverlay` cold segments, and multi-terabyte MPP hash-join build tables!
- **Zero-Copy Pod-Local Handoff:** Inside a CXL 3.0 pod, a `--role cache` or `--role gateway` node can read immutable `SegmentManifest` pages directly from shared CXL GFAM with hardware cache coherence (`CXL.mem` / back-invalidation) — skipping NIC serialization completely!
- **Mandatory Shared-Fate Enforcement (`Fail-Closed`):** Because a CXL 3.0 fabric switch is a single shared failure domain, **every compute node attached to the same CXL switch MUST carry that switch's `cxl_switch_fate_id`** inside its Raft & Copyset placement vector (Item 14.3). Copyset verification refuses to place two replicas of any `Durability::Replicated` group on hosts sharing a CXL switch!

**Implementation Example:**
```rust
/// Hardware memory tier tag guiding SIDLE tree-structure-aware placement (0 overhead when CXL absent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MemoryTier {
    /// Local host DDR5: strictly pinned for OptimisticFrame Line 0, upper B-link inner nodes,
    /// TxnArena, WorkerSlot, and active ResolverShard hot intervals.
    LocalDdr = 0,
    /// Pod-local CXL 3.0 GFAM pool: cold leaves, historical UndoSlabBank, large MPP hash-joins.
    CxlGfamPool = 1,
}

/// Fail-closed hardware fate descriptor attached to every node at boot from MachineProfile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HardwareFateTuple {
    pub rack_fate_id: u32,
    pub pdu_fate_id: u32,
    pub cxl_switch_fate_id: Option<u32>, // If Some(id), Copyset placement forbids same-ID peers!
}
```

**Exacting Acceptance Criteria:**
- On hot working sets fitting in local DDR5, enabling `SIDLE` CXL tiering adds **`≤ 2%` `p99.9` point-read latency** (vs. `> 35%` regression under naive OS NUMA page tiering!).
- On `5×` local-DDR working sets (e.g., 2 TB dataset on 512 GiB DDR + 4 TB CXL GFAM), `SIDLE` achieves **`≥ 8×`** higher throughput and **`≥ 10×`** lower `p99` latency than NVMe paging.
- Attempting to place 2 replicas of any `Durability::Replicated` group onto two hosts reporting identical `cxl_switch_fate_id` fails closed with `PlacementViolation::SharedCxlFate` (100% caught!).
- On hosts without CXL hardware (laptops, VMs, standard servers, macOS, Windows), `MemoryTier::CxlGfamPool` compiles/collapses cleanly to standard local-DDR + NVMe spill with **`0` overhead**.

**Exhaustive Behavioral Test Scenarios:**
- **S17.3.1 (CXL switch pull-the-plug drill):** Simulate catastrophic failure of a CXL 3.0 switch serving 16 compute hosts; verify `0` Raft groups lose quorum (because shared-fate placement guaranteed at most 1 replica per group attached to that CXL switch!) and `0` acknowledged commits are lost.
- **S17.3.2 (Hot-inner vs. cold-leaf placement audit):** Run a Zipfian `α = 0.99` B-link workload with 20% DDR / 80% simulated CXL latency (`+250 ns` delay); assert `100%` of B-link internal routing pages and `OptimisticFrame` Line 0 metadata remain in `LocalDdr` while cold leaves migrate smoothly to `CxlGfamPool`.
- **S17.3.3 (Noisy-tenant CXL bandwidth cap):** Throttle Tenant A's CXL GFAM byte quota while Tenant B executes latency-sensitive OLTP on the same CXL pod; verify Tenant B suffers `≤ 5%` `p99.9` degradation.

---

### Item 17.4 — Clay Codes (`Coupled-Layer MSR`) Cold Archival Tier & Cross-Cell Incremental PITR
**Description:** Push sovereign petabyte cold storage economics to the information-theoretic **Minimum Storage Regenerating (MSR)** limit while extending Amphora's continuous backup & PITR guarantees across 1,000,000 nodes:
- **Clay Codes (`Coupled-Layer`, Vajha et al., USENIX FAST 2018):** As immutable segments inside `--role chunk` age past their hot/warm access window (learned from `SIEVE` hit rate, zero hardcoded day threshold!), background compaction re-encodes them from `LRC(12, 2, 2)` (`1.33×` overhead, 3-fault tolerance) into **`Clay(14, 10, d=13)`** (`1.40×` overhead, **4-simultaneous-Fate fault tolerance**) or **`Clay(15, 12, d=14)`** (`1.25×` overhead, 3-fault tolerance). By pairing sub-chunks across coupled $2 \times 2$ pairwise transforms on top of standard MDS Reed-Solomon, Clay Codes achieve **simultaneously optimal storage overhead AND optimal repair bandwidth** — reducing cross-rack disk repair traffic by **`3×–4×`** compared to classic Reed-Solomon!
- **Cross-Cell HLC-Consistent Incremental PITR & Continuous Restore Drills:** Extend [`crates/amphora/src/backup/{cut,ship,restore,drill}.rs`](../../crates/amphora/src/backup/cut.rs) to operate cell-autonomously across 1,000+ cells:
  - Each cell continuously ships incremental HLC-fenced `SegmentManifest` diffs and closed `"ACE1"` WAL deltas to a remote Disaster-Recovery cell (or optional external `SegmentBackend`).
  - **Global Consistent Cut Across Cells:** Because every cross-group and cross-cell transaction commits with a synchronized `BoundedClock` HLC and an $O(1)$ Adjudicator decision anchor, restoring any 1,000-cell fleet to an exact target second `T` restores each cell independently to `T` and finishes in-flight cross-cell transactions deterministically from their anchor decisions — **zero global stop-the-world backup barrier**!
  - Continuous automated restore drills run inside each cell within a learned CPU/disk budget, mechanically verifying recoverability every hour.

**Implementation Example:**
```rust
/// Coupled-Layer (Clay) MSR stripe geometry for sovereign cold archival storage.
/// Achieves both optimal MDS storage overhead AND 3x-4x lower repair bandwidth than classic RS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClayGeometry {
    pub data_nodes_k: u8,        // e.g. 10 (or 12)
    pub parity_nodes_m: u8,      // e.g. 4  (or 3)
    pub sub_packetization_a: u16,// alpha = m^(ceil((k+m)/m)): sub-chunks read selectively on repair!
}

impl ClayGeometry {
    /// Exact fraction of each helper node's chunk read during single-node MSR repair: 1 / m.
    /// For Clay(14, 10, m=4), each of 13 helpers sends only 25% of its chunk -> 3.25x repair
    /// bandwidth instead of classic RS(14, 10)'s 10.0x (3.08x less network traffic!).
    #[must_use]
    pub const fn repair_subchunk_divisor(&self) -> u8 {
        self.parity_nodes_m
    }
}
```

**Exacting Acceptance Criteria:**
- `Clay(14, 10)` survives **100% of arbitrary 4-simultaneous-Fate outages** (`\binom{14}{4} = 1,001` combinations exhaustively tested!) while cutting single-node repair network traffic by **`≥ 3.0×`** compared to `RS(14, 10)` at the exact same `1.40×` storage overhead.
- Cross-cell incremental PITR cut across 16 simulated cells running active cross-cell `Adjudicator` transactions restores to any chosen whole second `T` with **`0` partial/torn cross-cell transactions**, **`0` lost commits `<= T`**, and **`0` foreground pause** during backup!

**Exhaustive Behavioral Test Scenarios:**
- **S17.4.1 (Exhaustive 4-of-14 Clay erasure matrix):** Encode a 64 MiB archival segment with `Clay(14, 10)`, exhaustively destroy **all 1,001 possible 4-chunk combinations**, reconstruct, and verify bit-identical recovery + `hyper-seal` MAC pass on 1,001/1,001 cases!
- **S17.4.2 (MSR repair bandwidth proof):** Destroy 1 chunk of a `Clay(14, 10)` stripe and measure total bytes transmitted across the simulated network during reconstruction; assert transmitted repair bytes `≤ 3.5 × chunk_size` (vs. `10.0 × chunk_size` for `RS(14, 10)`).
- **S17.4.3 (Multi-cell PITR torn-transaction drill):** Execute 5,000 cross-cell fund transfers across 8 cells while taking continuous incremental cuts; restore all 8 cells to random target second `T` in the middle of the transfer storm; verify global conservation of balances holds with `0` drift!

---

### Item 17.5 — Hierarchical Cell-Level Observability (`HdrHistogram` Rollups) & Multi-Tenant Distributed QoS
**Description:** Make a 1,000,000-node fleet observable and multi-tenant-safe without drowning monitoring infrastructure or letting one noisy tenant wreck neighbor `p99.9` latency:
1. **3-Tier Hierarchical Lossless Telemetry (1,000× Cardinality Reduction):** At 1,000,000 nodes × 50 metrics every 15 s, central Prometheus scraping explodes to `3.3M` samples/sec! Instead:
   - **Node Tier:** Keep [`crates/amphora/src/metrics_http.rs`](../../crates/amphora/src/metrics_http.rs) zero-alloc with fixed-footprint **log-linear `HdrHistogram` sketches** (~4 KiB per metric, exact `p50/p99/p99.9/max/σ` mergeability!).
   - **Cell Aggregator Tier:** Each 500–2,000-node Cell merges its nodes' `HdrHistogram` sketches losslessly in-memory (preserving mathematically exact cell-wide `p99.9` and top-`K` outlier node IDs!) and exposes **one compact summary stream per cell** — shrinking global metric cardinality by **`1,000×`**!
   - **Global Tier & Tail-Sampled Traces:** Global control plane aggregates cell summaries (`~500` streams for 1M nodes!) and captures distributed request traces strictly via **tail-based anomaly sampling** (100% of error/`p99.9`-breaching traces, `0.01%` of fast healthy traces).
2. **Hierarchical Multi-Tenant Distributed QoS (`crates/amphora/src/meter.rs`):** Enforce per-tenant **hierarchical token buckets** across shared gateways, resolvers, caches, and chunk hosts covering 5 orthogonal quotas: `(sql_cpu_us_s, resolver_ops_s, cache_chunk_bw_bytes_s, mpp_ram_bytes, active_branches)`. Tokens lease lazily in small local batches from cell-level quota coordinators (zero per-query global RPC!) and apply **early backpressure (`Refusal::TenantQuotaExceeded { retry_after_us }`)** at Tier-1 gateways before a noisy tenant can queue behind shared NVMe or Raft lanes.

**Implementation Example:**
```rust
/// Multi-resource per-tenant QoS quota enforced via lazily-leased local token buckets
/// (0 per-query global RPCs; prevents noisy neighbors from degrading shared tier p99.9).
#[derive(Debug, Clone, Copy)]
pub struct TenantQuotaEnvelope {
    pub tenant_id: u64,
    pub cpu_us_per_sec: u64,
    pub resolver_commits_per_sec: u64,
    pub storage_bw_bytes_per_sec: u64,
    pub mpp_ram_limit_bytes: u64,
    pub max_live_branches: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct LocalQuotaLease {
    pub remaining_cpu_us: AtomicU64,
    pub remaining_bw_bytes: AtomicU64,
    pub lease_expiry_mono_ns: AtomicU64,
}
```

**Exacting Acceptance Criteria:**
- Cell-merged `HdrHistogram` `p99.9` matches the exact unaggregated global sort of all 2,000 nodes' raw latency samples within **`≤ 1%` relative error**, while cutting monitoring bandwidth and TSDB ingest rate by **`≥ 500×`**.
- Node-local telemetry recording adds **`< 0.1%` CPU overhead** and **`0.0` heap allocations/op**.
- Under a hostile noisy-neighbor storm (Tenant A firing 10× its quota in heavy MPP joins + 1,000 speculative branches + hot writes), Tenant B running latency-sensitive OLTP on the exact same shared gateways, caches, and chunk hosts experiences **`≤ 5%` `p99.9` degradation** and **`0` spurious errors**.

**Exhaustive Behavioral Test Scenarios:**
- **S17.5.1 (Lossless cell histogram accuracy):** Generate 10,000,000 bimodal latency samples across 1,000 simulated nodes (including 1 outlier node spiking to 500 ms); verify the cell-merged `HdrHistogram` reproduces exact `p50`, `p99`, `p99.9`, and `max` within `1%` AND surfaces the exact outlier `node_id` in its top-K report.
- **S17.5.2 (Noisy-neighbor multi-vector isolation):** Simultaneously blast a shared 32-node cluster with Tenant A saturating MPP RAM, chunk read bandwidth, and branch forks while Tenant B runs strict-serializable OLTP; verify Tenant A receives clean `TenantQuotaExceeded` backpressure at the gateway while Tenant B maintains `p99.9` SLA!
- **S17.5.3 (Quota coordinator partition safety):** Partition the cell quota coordinator for 30 seconds; verify tenants continue smoothly on existing `LocalQuotaLease`s with conservative local rate clamps (never freezing healthy tenants during a control-plane blip!).

---

## Phase 18: Multi-Cell Deterministic Chaos Simulation, Red-Team Audit & Falsification Ledger

> **Goal:** Subject every distributed invariant across Phases 14–17 to relentless adversarial simulation, red-team critique, and falsifiable phase-gate proof before claiming planet-scale readiness.

### Item 18.1 — Multi-Cell `hyper-sim` 100,000-Node Deterministic Chaos Harness & Continuous Failure Radiation
**Description:** Extend [`vendor/hyper-raft/crates/hyper-sim/`](../../vendor/hyper-raft/crates/hyper-sim) (deterministic seeded network, disk, clock, and fault scheduler driven by `HYPER_RAFT_SEED`) to verify planet-scale interactions end-to-end on a single developer workstation or CI server:
- **Two-Scale Deterministic Fidelity:**
  1. **Full-Protocol Multi-Cell Cluster Sim (`64–1,024` full engine nodes across `4–16` cells):** Runs real `PostgresDialect`, `SqliteDialect`, `Records`, `ResolverShard`, `VirtualLog`, `Meta0/1/2`, `LRC(12, 2, 2)` / `Clay(14, 10)` chunk mesh, `Rapid` membership, `BoundedClock`, `F1` schema changes, and `Mako` 2PC under deterministic virtual time with **100% replayable seed traces**.
  2. **Control-Plane & Routing Scale Sim (`100,000+` logical nodes across `100` cells):** Exercises `Meta0 → Meta1 → Meta2`, Copyset placement (`max_peers <= 64`), `Rapid` expander-graph view changes, `QuorumGuard` LRC/Clay repair scheduling, `MaglevRing` churn, and continuous **60–100 host deaths/hour** failure radiation across simulated multi-week runs in minutes!
- **Adversarial Nemesis Matrix (All Active Simultaneously):** Correlated rack power cuts, grey SSD `F_FULLFSYNC` stalls (matching real `adacachy` btrfs / `jupiter` NTFS stall profiles), asymmetric switch drops, 1-bit silent chunk corruption, PTP grandmaster partition + thermal drift ramp, rolling binary upgrades with canary poison pills, stale gateway caches during continuous resharding, and live `CREATE/DROP INDEX`.

**Exacting Acceptance Criteria:**
- **10,000 deterministic chaos seeds** pass with **`0` Elle strict-serializability anomalies**, **`0` lost acknowledged commits**, **`0` split-brain writes past `Holding` fences**, **`0` unrecoverable LRC/Clay stripes** (within 3/4-Fate fault tolerance), **`0` F1 index-table mismatches**, and **`0` panics**.
- Any failing seed reproduces bit-for-bit deterministically on a single command (`HYPER_RAFT_SEED=<seed> cargo test ...`) in `< 10 s`.
- 100,000-node multi-cell simulation sustains 30 simulated days of continuous 80-node/hr failure radiation with **`0` cell-boundary cascade faults**, **`0` global directory OOMs**, and steady `O(1)` peer streams (`<= 64`) per node.

**Exhaustive Behavioral Test Scenarios:**
- **S18.1.1 (Kitchen-sink simultaneous nemesis):** Enable *every* nemesis simultaneously (rack power cut + asymmetric switch drop + 1-bit chunk rot + PTP partition + online `CREATE INDEX` + live reshard split + gateway churn) for 1,000 seeds; verify 100% strict serializability and conservation invariants!
- **S18.1.2 (Non-vacuity mutant audit):** Intentionally disable `Mutation::Holding` fencing, break `Rapid` `L/H` hysteresis, disable `hyper-seal` MAC verification, or relax `BoundedClock` drift clamping one by one; confirm `hyper-sim` catches **100% of mutants** within `< 20` seeds!
- **S18.1.3 (Embedded `--role all` sovereignty & footprint gate):** Verify the final Phase 14–18 binary started with `--role all` runs completely offline (`unshare -n` / air-gapped), starts in **`< 5 ms`**, idles at **`< 15 MiB` RSS**, and passes every Phase 0–12 embedded SQLite/PG/`Records` benchmark within `≤ 1%`.

---

### 18.2 Harsh Red-Team Critique: Where Phases 14–17 Could Still Fail (and Hard Mechanical Defenses)

1. **Risk: `Meta0` / `Meta1` becoming a hidden global lookup bottleneck during cold-start thundering herds.**
   - *Failure mode:* 50,000 freshly booted `--role gateway` nodes query `Meta0`/`Meta1` simultaneously, overwhelming the global root Raft group!
   - *Hard defense:* `Meta0` is `< 1 MiB` and replicated via **`PigPaxos` read-only observers** embedded inside every cell (`Meta0` lookups NEVER cross WAN or hit the `Meta0` leader!); gateways fetch initial `Meta0`/`Meta1` snapshots from their local cell's observer with randomized jittered refresh.
2. **Risk: Autonomous `LRC` / `Clay` repair storms triggering secondary disk failures and OLTP tail collapse.**
   - *Failure mode:* Losing 2 racks triggers massive concurrent chunk reconstruction that saturates remaining NVMe drives, raising OLTP `p99.9` by 50× and tipping healthy hosts into false `hyper-liveness` timeouts!
   - *Hard defense:* (a) `hyper-quic` strict **`P0`/`P1` > `P3`** traffic separation ensures heartbeats and OLTP never queue behind repair bytes; (b) `QuorumGuard` closed-loop AIMD/GCRA pacer throttles `Tier 1`/`Tier 2` repair strictly against live foreground `p99` headroom; (c) `LRC(12, 2, 2)` and `Clay(14, 10)` cut repair traffic by `2×–4×` at the math layer!
3. **Risk: `Graham` thermal drift calibration misbehaving on virtualized / container hosts with noisy or missing thermal sensors.**
   - *Failure mode:* A cloud VM or Firecracker microVM exposes fake/constant CPU temperature sensors, causing `Graham` to underestimate crystal drift and violate External Consistency!
   - *Hard defense:* **Fail-closed sensor verification:** `Graham` enables tight `100 ppb` drift bounds *only* when bare-metal hardware PHC + verified varying thermal sensors pass continuous cross-validation against PTP residuals; any VM, container, or sensor anomaly automatically falls back to conservative `200 ppm` + `Huygens` SVM mesh!
4. **Risk: `Mako` speculative pipelining amplifying abort waste on ultra-hot cross-continent rows.**
   - *Failure mode:* 100 transactions speculatively chain on the same global counter across an 80 ms WAN link; a leader failover aborts all 100 in a cascade!
   - *Hard defense:* (a) Strictly cap speculative chain depth per key dynamically from measured failover probability; (b) route hot commutative updates to **`EscrowSlot`** (`Item 2.4`) and hot one-shot multi-region writes to **`Detock`** (`Item 4.3`), reserving `Mako` for interactive multi-shard OLTP.
5. **Risk: `Rapid` expander-graph cut detector stalling view changes forever under continuous low-level packet loss.**
   - *Failure mode:* In a noisy WAN-adjacent cell, 1 node always sits in the `(L, H)` unstable band, blocking legitimate view changes for genuinely dead hosts!
   - *Hard defense:* Rapid's bounded unstable-cut deferral timer is derived from `RoundBudget` (Late Homework); after 1 bounded deferral window, confirmed `≥ H` subjects commit immediately without waiting forever on chronically flapping `(L, H)` edges.
6. **Risk: CXL 3.0 shared-fate misconfiguration silently breaking quorum durability.**
   - *Failure mode:* An operator wires 16 bare-metal blades to one CXL 3.0 switch without configuring `cxl_switch_fate_id`; a single switch crash kills all 3 replicas of a Raft group!
   - *Hard defense:* Boot-time `MachineProfile` probes CXL fabric switch serial/UUID directly from Linux `sysfs` (`/sys/bus/cxl/devices/`) and auto-populates `cxl_switch_fate_id`; if CXL GFAM is enabled without a verifiable hardware switch ID, Amphora refuses CXL tiering fail-closed unless an explicit operator-attested fate ID is supplied!
7. **Risk: Skewed distributed MPP joins exhausting stateless `--role gateway` memory.**
   - *Failure mode:* One skewed join key funnels 80% of a 10 TB shuffle onto 1 MPP worker, triggering OOM kills!
   - *Hard defense:* Runtime skew detection inside `Exchange` splits heavy-hitter keys automatically (broadcasting the small side for heavy keys while hash-shuffling normal keys) AND every MPP operator runs inside a hard `MemoryBudget` with automatic Grace-hash NVMe spill.
8. **Risk: Planet-scale distributed machinery bloating `--role all` single-binary footprint and single-node latency.**
   - *Failure mode:* Embedded Rust/Python/TypeScript users pay extra binary size, background threads, RSS, or mutex hops for features they never enable!
   - *Hard defense:* Every inter-tier boundary compiles to static zero-cost in-process calls under `--role all`; zero distributed control threads spawn in embedded mode; Phase 18.1 gates `< 15 MiB` idle RSS, `< 5 ms` cold start, and `≤ 1%` embedded perf delta on every release!

---

### 18.3 Explicitly Rejected / Deferred Planet-Scale Ideas ("Sovereignty vs. Cloud Lock-In")

| Concept / Shortcut | Why Others Use It | Why Explicitly Rejected / Demoted in Amphora |
|---|---|---|
| **Mandatory AWS S3 / GCS Conditional PUTs** | Offloads erasure coding & manifest CAS to cloud vendors | Breaks bare-metal, air-gapped, VM, Firecracker, and multi-OS sovereignty. Amphora's built-in `--role chunk` (`LRC`/`Clay` + `hyper-seal`) + cell-local `Meta2` `hyper-raft` CAS delivers **sub-ms** manifest commits and `1.25×–1.4×` overhead completely self-contained; external S3/MinIO/NFS is strictly an optional `SegmentBackend` adapter. |
| **Mandatory AWS ClockBound / S3 Express / SRD** | Convenient inside one cloud provider | Vendor lock-in that fails on sovereign bare metal, multi-cloud, edge, macOS, and Windows. Replaced by open-standard **PTP + Graham + Sundial + Huygens** clocks and **`hyper-quic` + UEC 1.0 / Falcon** commodity Ethernet; cloud hooks are strictly optional auto-detected adapters. |
| **Lossless RoCEv2 with Switch PFC** | Low-latency RDMA in tightly controlled racks | Switch Priority Flow Control triggers catastrophic fabric-wide pause deadlocks and head-of-line blocking at scale. Replaced by **UEC 1.0 / Falcon** loss-tolerant multipath spraying over commodity Ethernet (0 PFC). |
| **Monolithic Single-Raft Directory (`DirectoryMachine`)** | Simple for `< 50` nodes | Snapshot bloat and write bottleneck die past ~1,000 groups. Replaced by 3-level `Meta0 → Meta1 → Meta2` + lazy gateway `MetaCache` + authoritative `Mutation::Holding` data-plane fences. |
| **Vanilla Random-Gossip SWIM Membership** | Easy to implement | Weakly consistent; flaps violently under asymmetric drops and grey failures at >1,000 nodes. Replaced by **Rapid** expander-graph cut detection + copyset `hyper-liveness` + Late Homework. |
| **Unconstrained Random Replica Placement** | Simplest balancer | $O(N^2)$ peer mesh explosion and guaranteed triple-correlated data loss on simultaneous power events. Replaced by **Fate-disjoint Copysets (`max_peers <= 64`)**. |
| **Synchronous Global DDL Barriers** | Easy schema consistency | Any 1 dead or partitioned host among 1,000,000 nodes stalls `ALTER TABLE` globally. Replaced by **Google F1** bounded-lease asynchronous schema transitions. |
| **Intel macOS (`x86_64-apple-darwin`)** | Legacy Mac hardware | Explicitly out of scope; macOS support is strictly **Apple Silicon `arm64`** (alongside Linux `amd64`/`arm64` and Windows `amd64`/`arm64`). |

---

### 18.4 Planet-Scale Phase-Gate Falsification Ledger & Physical Limits

| Phase | Primary Scale & Competitive Bar | Hard Tail, Efficiency & Sovereignty Gate | Behavioral Correctness & Chaos Gate |
|---|---|---|---|
| **Phase 14** *(50 → 2k)* | Replicated PG 19 `≥ 5×` PG sync repl; `LRC(12, 2, 2)` `1.33×` storage & `2×` faster local repair; `≤ 100 ns` cached route | `max_peers <= 64` O(1) liveness; `≤ 2 ms` Meta2 CAS; `<1 s` compute mount (`0 GB` Raft copy); `0` DDL write stalls; `0` cloud deps | 139/139 PG isolation specs on 3-node; 560/560 3-of-16 LRC matrix; 0 split-brain on stale routers; 0 dropped conns on 60s SVID rotation |
| **Phase 15** *(2k → 20k)* | Elastic `10 → 500` gateways in `<10 s`; `≥ 95%` warm `--role cache` hit on cold gateway; single-flight `1×` chunk read on 500× miss | `--role all` regression `≤ 1%`; `O(K)` Rapid probe bandwidth (`<50 KiB/s`); LRC repair raises OLTP `p99.9` by `≤ 25%` | 0 false Rapid evictions under asymmetric drops / Late Homework progress; 100% resolver crash-recovery conflict fidelity |
| **Phase 16** *(20k → 100k)* | `≤ 500 µs` PTP+Graham commit-wait; `≥ 0.80×` MPP linear scaling (`8 → 128` workers); `≥ 25×` pushdown byte cut; `≥ 4×` Mako geo TPC-C | `≤ 25 ns` / `0`-syscall `BoundedClock`; `0` OOM on 4×-RAM skewed MPP joins; `≥ 8×` lower `Meta0` leader NIC load via PigPaxos | 0 Elle/linearizability violations under PTP+thermal ramp & datacenter hard kill; 0 row diffs across TPC-H/ClickBench/PG 19 |
| **Phase 17** *(100k → 1M+)* | `≤ 3` cold hops / `0` warm hops across 50M groups; `≥ 5×` faster 1k-way Incast via UEC/Falcon; `≥ 8×` CXL SIDLE vs NVMe; `≥ 3×` Clay repair cut | `≤ 64 MiB` gateway `MetaCache`; `0` switch PFC; `≤ 2%` SIDLE DDR hot-set tax; `≥ 500×` telemetry reduction; `≤ 5%` noisy-neighbor `p99.9` impact | 100% cell blast-radius isolation on full-cell kill; 1,001/1,001 4-of-14 Clay matrix; 0 torn cross-cell PITR cuts; 100% shared-CXL fate rejection |
| **Phase 18** *(Audit)* | 100k-node multi-cell sim survives 30 simulated days @ 80 node deaths/hr; `--role all` `<15 MiB` RSS & `<5 ms` start | 100% deterministic seed replay (`HYPER_RAFT_SEED`); `0` external cloud requirements across Linux/macOS `arm64`/Windows | 10,000 simultaneous-nemesis chaos seeds = 0 anomalies; 100% non-vacuity mutant catch rate |

#### Four Physical Laws That Cannot Be Cheated
1. **Speed of Light on Single-Key Global Contention:** Non-commutative strict-serializable writes hitting the *exact same row* from Tokyo, Frankfurt, and Virginia must pay WAN RTT (~65–150 ms). The only legal escapes are **locality (`Rule::Home`)** or **commutativity / invariant confluence** (`EscrowSlot` + CALM Theorem).
2. **Erasure-Coded Stripes Require Strict Fate Discipline:** `LRC(12, 2, 2)` and `Clay(14, 10)` survive 3–4 simultaneous rack/host failures *only* when every block of a stripe lives in a distinct **Fate** — enforced fail-closed by the cell placement verifier.
3. **CXL 3.0 Shared Memory Is One Shared Fate:** A CXL fabric switch failure takes down its entire memory pool simultaneously; hosts sharing a CXL switch **share one Raft `fate` ID**.
4. **Zero Embedded Core Contamination (`--role all`):** Every disaggregated tier, Meta-Range hop, Rapid overlay, LRC/Clay chunk stripe, and MPP shuffle sits behind zero-cost seams so `amphora` runs completely self-contained on a 2-core air-gapped edge device, a laptop, a Firecracker microVM, a container, or a 1,000,000-node bare-metal fleet.

---

## References (Primary Sources — Distributed & Planet-Scale)

1. **Pan et al.**, *"Tectonic: Facebook's Filesystem: Efficiency from Exascale"*, USENIX FAST 2021.
2. **Huang et al.**, *"Erasure Coding in Windows Azure Storage"* (Local Reconstruction Codes / LRC), USENIX ATC 2012.
3. **Vajha et al.**, *"Clay Codes: Moulding MDS Codes to Yield an MSR Code"*, USENIX FAST 2018.
4. **Lê et al.**, *"Shard Manager: A Generic Shard Management Framework for Geo-distributed Applications"*, ACM SOSP 2021.
5. **Cidon et al.**, *"Copysets: Reducing the Frequency of Data Loss in Cloud Storage"*, USENIX ATC 2013.
6. **Suresh, Malkhi, Gopalan, Ivanova & Zvi**, *"Stable and Consistent Membership at Scale with Rapid"*, USENIX ATC 2018.
7. **Dadgar, Phillips & Currey**, *"Lifeguard: Local Health Awareness for More Accurate Failure Detection"*, IEEE/IFIP DSN 2018; **Chen, Toueg & Aguilera**, *"On the Quality of Service of Failure Detectors"* (NFD-E), IEEE TC 2002.
8. **Najafi & Wei**, *"Graham: Synchronizing Clocks by Leveraging Local Clock Properties"* (Best Paper), USENIX NSDI 2022.
9. **Li et al.**, *"Sundial: Fault-tolerant Clock Synchronization for Datacenters"*, USENIX OSDI 2020; **Geng et al.**, *"Huygens"*, USENIX NSDI 2018.
10. **Google**, *"Falcon: A Hardware Transport Protocol for General-Purpose Ethernet Datacenters"*, ACM SIGCOMM 2025; **Ultra Ethernet Consortium**, *UEC Specification 1.0*, June 2025; **Kumar et al.**, *"Swift: Delay is Simple and Effective for Congestion Control in the Datacenter"*, ACM SIGCOMM 2020.
11. **Eisenbud et al.**, *"Maglev: A Fast and Reliable Software Network Load Balancer"*, USENIX NSDI 2016; **Mirrokni, Thorup & Zadimoghaddam**, *"Consistent Hashing with Bounded Loads"*, SODA 2018.
12. **Mako**, *"Speculative Distributed Transactions with Geo-Replication"*, USENIX OSDI 2025; **Charapko, Ailijiang & Demirbas**, *"PigPaxos: Devouring the Communication Bottlenecks in Distributed Consensus"*, ACM SIGMOD 2021.
13. **SIDLE**, *"Tree-Structure Aware Indexes for CXL-Based Heterogeneous Memory"*, PVLDB 2026; **Li et al.**, *"Pond: CXL-Based Memory Pooling Systems for Cloud Platforms"*, ACM ASPLOS 2023.
14. **Rae et al.**, *"Online, Asynchronous Schema Change in F1"*, PVLDB 6(11), 2013; **Corbett et al.**, *"Spanner: Google's Globally-Distributed Database"*, USENIX OSDI 2012.
15. **AnyBlox**, *"Self-Decoding Datasets"*, VLDB 2024–2026; **ClickHouse Cloud** *SharedMergeTree & Distributed Cache* (2025); **Amazon Aurora DSQL** architecture (2024–2025); **SPIFFE / SPIRE** Workload Identity Specification.
