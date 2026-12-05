# Deep Dive 04: Why Textbook Raft Fails on Real Disks & Networks — Lifeguard, NFD-E, the Late Homework Protocol & Global Scale

> **Engineering Monograph · Amphora Consensus, Failure Detection & Multi-Region Scale**  
> *Real 30-minute stall telemetry from loaded Linux `btrfs` and Windows `NTFS` hosts showing textbook fixed-tick Raft collapsing into 522–686 elections per half-hour; the exact joint-unavailability calculus behind `hyper-liveness` + `hyper-timing` (Lifeguard, NFD-E, Cantelli, Allan $T_c$, Jeffreys MTBF, and Ongaro order statistics); the full story and Rust implementation of the Late Homework Protocol (Hyperscale AD-26 → `RoundBudget`); same-host A/B proof of Quorum Patience (-92% term churn) and Write Slots (0/5 → 5/5 follower promotion); and how Amphora scales from 1 Raft group to 1,000,000 groups across continents.*
>
> **Series Navigation:** [01 Zero-Lock Storage & Memory Physics](01-zero-lock-storage-and-memory-physics.md) · [02 Writes, Concurrency & The `fsync` Law](02-writes-concurrency-and-the-fsync-law.md) · [03 Planner, Copy-and-Patch JIT & `FastLanes`](03-query-planner-copy-and-patch-and-fastlanes.md) · **04 Raft, Lifeguard, Late Homework & Scale** (you are here) · [Planet-Scale Design: 1,000,000 Nodes (`docs/design/DISTRIBUTED.md`)](../design/DISTRIBUTED.md)

---

## 1. The Production Murder Mystery: 522 Elections in 30 Minutes on Healthy Hardware

Textbook Raft (Ongaro & Ousterhout, USENIX ATC 2014) is crystal-clear about safety and maddeningly vague about one critical engineering requirement (§5.6):

$$\text{broadcastTime} \ll \text{electionTimeout} \ll \text{MTBF}$$

Most Raft implementations turn that inequality into two hardcoded guesses (`heartbeat = 50 ms`, `election_timeout = 300 ms`) and ship them to production.

We refused to guess. We ran 30-minute continuous replication stress tests (`production_owner_stalls_measured_on_this_host`, 1 write every 20 ms, `Disk::Flushed`, 3 voters — recorded verbatim in [`docs/research/owner-stalls.md`](../../docs/research/owner-stalls.md)) on our actual Linux (`btrfs`/NVMe) and Windows (`NTFS`) hosts. **Here is what real disks actually did to textbook fixed-tick Raft:**

| Real Host & Workload (1,800 s Run) | `write → durable` p50 / p99 / p99.9 / max | Leader Step-Downs (per member) | Total Raft Elections | Leader Changes Observed | Writes Acked / Refused |
|---|---|---|---|---|---|
| **`adacachy` (Linux 7.2 `btrfs`/NVMe, load med 49.9)** | `53.2 / 1,163 / 3,620 / 7,890 ms` | **113 / 84 / 79** | **522** | **1,090** | 6,464 / 241 |
| **`adacachy` Run 2 (Linux `btrfs`/NVMe, load med 52.3)** | `59.4 / 2,530 / 6,846 / 14,410 ms` | **98 / 85 / 85** | **655** | **1,205** | 3,824 / 223 |
| **`jupiter` (Windows 11 `NTFS`, 1–24/32 cores idle)** | `15.0 / 88.8 / 819.2 / 5,544 ms` | **34 / 14 / 11** | **99** | **215** | 17,213 / 49 |

Not a single machine crashed. Not a single cable was unplugged. Yet on loaded `btrfs`, `fdatasync` tails stretched past **2.5 seconds (`p99`) and 14.4 seconds (`max`)** — causing healthy leaders to panic under fixed-tick `check-quorum`, step down **~100 times in 30 minutes**, and trigger **655 elections** that blew up in-flight writes with `UnknownOutcome`!

### Same-Host A/B Proof: Learned Quorum Patience (`fedora-2`, 30-Min Runs)

Replacing fixed-tick `check-quorum` with **`database::patience` + `hyper-durable::patience`** (measuring actual follower answer-gap tails + backlog growth rate, while strictly excluding peers suspected by `hyper-liveness` so dead peers never stretch patience) produced this dramatic same-host A/B on `fedora-2` (`docs/research/owner-stalls.md`):

| Metric (`fedora-2`, 1,800 s, `nvme1n1` 55–68% busy) | Fixed Ticks Control (`d95462c`) | Quorum Patience (`effcefb`) | Delta |
|---|---|---|---|
| **Leader `check-quorum` step-downs (M1 / M2 / M3)** | `63 / 45 / 43` | **`5 / 8 / 6`** | **-87% fewer step-downs!** |
| **Total Raft term elections** | `307` | **`25`** | **-91.9% fewer elections!** |
| **Writes acknowledged / refused** | `19,693 / 107` | **`28,941 / 11`** | **+47% throughput · -90% refusals!** |
| **Write durability `p99` / `p99.9`** | `122.1 ms / 2,025.7 ms` | **`43.7 ms / 180.0 ms`** | **-64% p99 · -91% p99.9!** |
| **Forced-stall verification loops (load 59–117)** | — | **`0/200` failed** | Partitioned leader still steps down within patience! |

> **Engineering Honesty Caveat (Recorded in `owner-stalls.md`):** On a live shared host, background load cannot be clamped identically between two half-hour windows (`fedora-2`'s control half-hour saw heavier host load, median `29.52` vs. `18.89`, so part of the step-down gap belongs to load variance). Even more importantly, our telemetry revealed a *second* cause of elections: followers campaigning while the **leader's own owner thread** stalled inside an inline `Persisted` disk flush — which directly motivated moving database log flushes off the owner thread (`Flushing` driver)!

---

## 2. The Math & Physics of Failure Detection: Lifeguard + NFD-E + Flush Proofs

Fixing `check-quorum` alone isn't enough. A database with 10,000 Raft groups cannot run 10,000 independent heartbeat timers per node, cannot trust hardcoded timeouts across LAN/WAN, cannot let a sick observer falsely condemn healthy peers, and cannot let a node with a wedged SSD masquerade as healthy by answering TCP pings!

Amphora solves all four in **`vendor/hyper-raft/crates/hyper-liveness`** and **`vendor/hyper-raft/crates/hyper-timing`** with **zero hardcoded timeouts**.

### 2.1 Four Layers of Lifeguard Local Health + Store-Liveness Flush Proofs

```mermaid
flowchart TB
    subgraph PeerB ["Peer B (Sender — 1 Shared Stream Per Node Pair, O(Nodes)!)"]
        DiskB["Log Device\n(durable_count, durable_ns)"] --> Proof{"Flush Proof Gate\ndurable_count moved after\nprev heartbeat was due?"}
        Proof -->|"Yes (Disk Alive)"| HB["Emit Heartbeat\n(monotonic run, seq, due_ns,\nsent_ns, durable_count, echo)"]
        Proof -->|"No (Wedged SSD!)"| Hold["HOLD HEARTBEAT\nEmit Output::flush\n(Grey failure caught like a crash!)"]
    end

    subgraph NodeA ["Node A (Judge — 4 Lifeguard Layers)"]
        L1["Layer 1: Kernel NIC Timestamp (PlaneSocket rx_ns)\nUser-space scheduler stalls NEVER inflate peer lateness!"]
        L2["Layer 2: Measured Timer Lateness G + Lindley Floor\neta >= E[flush] + G; ElectionTimer counts owner periods!"]
        L3["Layer 3: Storage-Level Lifeguard (OwnProof / Local::held)\nIs Node A's OWN flush proof outstanding?"]
        L4["Layer 4: NFD-E Freshness tau_{h+1} = EA_{h+1} + alpha\nCantelli bound + Allan T_c + Jeffreys MTBF + Ongaro W"]
        HB -->|"UDP"| L1 --> L4
        L2 --> L4
        L4 --> L3
        L3 -->|"Own disk stalled!\n(Shared SAN hiccup)"| Wait["Held::Waiting\nDEFER SUSPICION until own disk clears!"]
        L3 -->|"Own disk healthy"| Verdict["Change::Suspected(bound) -> RawNode::suspect_held(B)\nInstantly strips B from held fast-ack quorums!"]
    end
```

Look closely at the engineering details inside `hyper-liveness/src/lib.rs` and `pair.rs`:
1. **Flush Proofs Catch Grey Failures:** Every heartbeat carries `(durable_count, flush_age)`. A receiver rejects (`Refusal::Unproven`) any heartbeat whose durable count failed to advance after the previous heartbeat was due. A wedged NVMe stops heartbeating and is suspected within the exact same bound as a hard power-off!
2. **Storage-Level Lifeguard (`OwnProof`):** If a shared SAN/EBS cluster freezes *all* nodes' disks simultaneously, `Local::held` sees Node A's own flush proof is outstanding and returns `Held::Waiting` — preventing mutual false-suspicion storms!
3. **Monotonic Durable `run` Counter:** Raised on disk with a full directory flush before sending heartbeat #0 on every boot. Late UDP packets from a superseded process run are dropped as `Refusal::Stale`, while a higher `run` fires `Change::Restarted` immediately!
4. **RFC 8085 §3.1.3 Backoff:** To an unresponsive peer sending zero return traffic, heartbeats double smoothly up to `UNANSWERED_NS = 3 s` so dead peers never flood the NIC.

### 2.2 One Joint Minimization — Zero Magic Constants (`hyper-timing/src/qos.rs`)

Instead of picking $\eta$ (heartbeat interval), $\alpha$ (NFD-E freshness margin), and $W$ (randomized election spread) separately, `hyper-timing` minimizes **one physical objective**: by Little's Law (1961), the expected fraction of time $U$ a Raft group cannot commit is:

$$U(\eta, \alpha, W) \;=\; \underbrace{\frac{E(D) + \alpha + \eta + T_E(W)}{\text{MTBF}}}_{\text{real crashes: delay + margin + interval + election}} \;+\; \underbrace{\frac{T_E(W) \cdot \beta(\alpha)}{\eta}}_{\text{false-suspicion elections per interval}}$$

Every single term is measured live from first principles:
- **$\beta(\alpha)$ (False-Suspicion Probability — No Gaussian Fantasy!):** Network & OS stalls are heavy-tailed and bursty. `qos.rs` uses **Cantelli's one-sided inequality** over measured arrival latenesses (mean $\mu$, variance $V$) plus Rényi's (1962) unseen-tail probability $u = 1/(m+1)$, tracking the link's **Allan correlation time $T_c$** so correlated stalls are never treated as independent flips!
- **$\text{MTBF}$:** **Jeffreys Bayesian posterior** (`Exposure`) over observed peer-hours and restarts!
- **$T_E(W)$ (Ongaro Exact Split-Vote Order Statistics):** When $s$ available voters suspect together and draw delays uniformly from $[0, W)$, a split vote occurs iff $c = s - \lfloor n/2 \rfloor + 1$ or more candidates start within one-way latency $l$ of the first. The uniform order-statistic spacing $T_{(c)} - T_{(1)}$ follows $\text{Beta}(c - 1, s - c + 2)$ (David & Nagaraja 2003, §2.5), giving the exact binomial tail:
  $$\Pr(\text{split}) = \Pr\Big(\text{Binomial}(s,\; l/W) \ge c - 1\Big)$$
- **Golden-Section Minimization (`GOLDEN = 0.618033988...`):** Solves $(\eta, \alpha, W)$ jointly. Any configuration with $U \ge 1$ promises zero availability and is refused cleanly!
- **Hampel-Robust `quorum_priority` (`PathRtt`):** Tracks RTT median and MAD over window $2\lceil T_c/\eta \rceil + 1$ (50% breakdown point: an entire stall cannot move the median!). Voter A outranks Voter B *only* if `A.quorum_ns + A.spread_ns < B.quorum_ns - B.spread_ns` — zero noise-driven leader flapping!

---

## 3. The Late Homework Protocol: From Hyperscale AD-26 to `hyper-timing::round`

Every consensus and cross-group system hits the **Fixed Timeout Trap**:
- **Fixed short timeout** → kills live, progressing WAN or loaded rounds right before the final reply arrives (`slates` real bug: `2026-09-14-consensus-round-expires-inside-the-wan-rtt.md`!).
- **Fixed long timeout** → hangs for seconds waiting on genuinely dead peers.

The **Late Homework Protocol** originated in **Hyperscale (`AD-26: Adaptive Healthcheck Extensions`)** and evolved into Amphora's zero-constant, zero-allocation round controller (`vendor/hyper-raft/crates/hyper-timing/src/round.rs` and `progress.rs`):

```rust
// Verbatim from vendor/hyper-raft/crates/hyper-timing/src/round.rs:
pub fn derive(anchors: &RoundAnchors, tail_ns: Option<u64>, ceiling_ns: u64) -> Self {
    let ceiling_ns = ceiling_ns.max(1);
    let period_ns = anchors.heartbeat_ns.clamp(1, ceiling_ns);
    let Some(tail_ns) = tail_ns else {
        return Self::hard(Duration::from_nanos(ceiling_ns)); // Unmeasured peer -> full ceiling!
    };
    let deadline_ns = period_ns.max(tail_ns).min(ceiling_ns);
    let room = ceiling_ns.saturating_sub(deadline_ns);
    let extensions = room.checked_div(period_ns).unwrap_or(0);
    Self {
        deadline_ns,
        lookahead: anchors.lookahead,         // e.g. (3, 4) — integer ratio, zero floats!
        extension_ns: period_ns,
        max_extensions: u32::try_from(extensions).unwrap_or(u32::MAX),
        stall_window_ns: period_ns
            .saturating_mul(u64::from(anchors.stall_periods))
            .max(tail_ns)
            .min(ceiling_ns),
    }
}
```

### Why Every Detail of This State Machine Matters

1. **Two-Phase Judgement Rule (`DeadlineExtender::judgement_ns`):**
   - **While nothing has arrived (`!witness.has_advanced()`):** Judge at **100% of `deadline_ns`** (the measured path tail!). Why? Ending a WAN round at `3/4 × tail` dropped every reply arriving in the last quarter of the round trip!
   - **Once replies start arriving (`witness.has_advanced()`):** Judge at **`lookahead` (`3/4`)**. If `ProgressWitness::is_progressing(now_ns)` proves monotonic growth within `stall_window_ns`, emit **`Verdict::Extend`** (+1 period, strictly bounded by `ceiling_ns = ElectionTiming::base` so no round ever outlasts an election!). If replies went silent for `stall_window_ns`, emit **`Verdict::Expire` immediately** — saving seconds of dead wait!
2. **Zero Polling (`RoundWait::next_judgement_ns`):** Returns the exact nanosecond of the next decision point so the event loop sleeps on that timer + incoming replies.
3. **Hyperscale AD-26 Phase H Statistical Rigor (Long-Running Workflows):**
   For long-running workflows, Hyperscale's AD-26 pairs **geometric grant decay** (`grant = max(min_grant, base / 2^k)`, e.g. `+30s, +15s, +7.5s, +3.75s, +1s`, strictly bounded sum) with a 5-witness `decide()` function:
   - Multi-dimensional monotonic counters (`cores_completed`, `step_transitions`, `actions_completed`: `all_non_regressed AND any_advanced`),
   - **Bayesian Online Change-Point Detector (BOCPD, Adams-MacKay 2007)** over instantaneous progress rate `Δcompleted / Δt` (never cumulative mean!) confirmed by a **two-sample Kolmogorov-Smirnov test** with hierarchical **Benjamini-Hochberg FDR α-budgeting** (`alpha_workflow = alpha_system / active_in_cluster`), catching livelocked workers whose throughput collapsed even if they keep sending fake progress pings!
4. **Period-Budgeted Immunity (`ProgressDeadline` in `hyper-timing/src/progress.rs`):** Budgets waits in *observed owners' execution periods* rather than raw wall-clock seconds, failing only on `Spent::Budget` or `Spent::Frozen` — so a heavily-loaded-but-advancing fleet never spuriously fails out!

---

## 4. Fate-Aware Fast Ack, Follower Write Slots & Partition-Safe `QuorumGuard`

### 4.1 Real-Host Proof for Fate-Aware Fast Ack (`Durability::Replicated(Fates)`)

In [`docs/research/fast-acknowledgement.md`](../../docs/research/fast-acknowledgement.md), we measured real flush latencies against real network RTTs:
- Calm APFS (`studio-2`/`studio-3`): `F_FULLFSYNC` p50 `3.1–3.9 ms`, p99 `5.0–7.6 ms`.
- Calm Linux `btrfs` (`fedora-2`): `fdatasync` p50 `2.9–3.0 ms`, p99 `5.6–6.1 ms`.
- **Loaded `btrfs` (`adacachy` / `fedora-2`):** `fdatasync` p99 spikes to **`1,340 ms` (max `5.6 s`)** — while wired LAN RTT is **`< 0.5 ms`** (and even noisy Wi-Fi p99 is `374–542 ms`)!

Amphora's `Durability::Replicated(Fates)` **races both quorums in parallel** (*"never slower than classic commit"*):
- Commits on **whichever finishes first**: classic durable disk majority **OR** memory-held majority of **unsuspected** voters spanning $\ge \text{spanning}$ ($\ge 2$) distinct failure domains (**Fates** — host/rack/power feed/AZ)!
- **Canonical Log-Recorded Gate (`__amphora_class`, `class::recorded_all`):** What if Node 1 and Node 3 were configured with *different* fate maps for a newly joining Node 4? Compatibility alone isn't enough — two leaders would enforce two different quorum systems! Amphora writes the canonical class entry into the **Raft log itself** and **holds every peer suspected** until every member's fate is committed in `__amphora_class`; any contradictory node is fenced immediately!

### 4.2 Defeating Follower Write Starvation (Read Sets + Kung-Robinson/MOCC Write Slots)

Under exact-base optimistic replication (`base_index == point.index`), a follower's write pays `ReadIndex + prepare + 0.5 RTT` while the leader pays `0 RTT`. In release testing (`docs/design/replication.md`, goal `9c63f7d4`), steady leader writes starved followers **0/5 promoted (`write_again` hitting 64–256 retries → `UnknownOutcome`)**!

Amphora solved this in two surgical layers:
1. **Read-Set Validation (`replication/readsets.rs`):** Intervening writes touching disjoint keys commit concurrently with zero blocking.
2. **Demand-Driven Write Slots (`database/slot.rs`):** On refusal, the leader queues that follower, but **never starts the slot until the follower's next retry barrier actually arrives** (so a caller that walks away never holds the leader!). While held (bounded by a *learned* barrier-to-forward latency, never a picked constant!), the leader pauses its own appends just long enough for the retry to land — or releases immediately if the next barrier wasn't a write. **Result:** **5/5 promoted, 0 `UnknownOutcome`!**

### 4.3 Partition-Safe Automated Eviction (`hyper-durable/src/quorum_guard.rs`)

Automated dead-node eviction is famous for turning a temporary network partition into a catastrophic cluster meltdown. `QuorumGuard` pairs two pure sans-IO, zero-allocation guards:
1. **Scaled-Nanosecond GCRA `EvictionLimiter` (ITU-T I.371):** Tracks `tat_scaled: u128` where `1 ns == max_evictions` ticks (eliminating integer-division rounding drift completely!). Returns **`EvictionDecision::FrozenSystemic`** whenever concurrent fleet suspects hit the systemic threshold (detecting partitions immediately!) and **`FrozenBudget`** when the rate budget is spent.
2. **No-Even-Quorum-Cliff Rule (`ShrinkDecision::EvenQuorumCliff`):** Refuses `3 → 2` or `5 → 4` shrinks unless a replacement learner is promoted inside the exact same joint configuration change!

---

## 5. Scaling From 1 Group to 1,000,000 Groups Across Continents

| Scale-Out Layer | Real Production Defect We Eliminated | Exact Amphora Mechanism |
|---|---|---|
| **Automatic Fenced Resharding (`crates/amphora/src/reshard/`)** | Raw FNV-1a left last-byte changes out of top bits so `k0..k19` all fell in 1 quarter of the hash ring! And stale routers can cause split-brain during shard moves. | **`FNV-1a + MurmurHash3 fmix64`** spreads monotonic keys uniformly. Splits, merges, and moves run one state machine (`Begin → Copy → Catch-up → Cutover(Mutation::Holding) → Flip → End`). Every group checks its own durable Raft-logged **`Holding` fence** — never trusting router caches! Vitess-style per-row copy stamps need zero tombstones. |
| **Cross-Group Interactive SQL (`xgroup/adjudicator_2pc.rs`)** | Classic 2PC pays **2** consensus RTTs, SQL lock tables (`__amphora_xg_lock`) crawl under contention, and `Coordinator::Scan` ($O(G)$ scan across all groups) collapses past ~1,000 groups! | **Adjudicator Parallel Commits**: 1-RTT **`AnchorRecord::Staging`** written alongside in-flight writes + **Wound-Wait** deadlock/starvation freedom + self-describing **`IntentHeader { txn_id, anchor_group, ... }`** giving **$O(1)$ Anchor Recovery** (independent of whether the cluster has 10 or **1,000,000 groups**!) + **Presumed Abort** reclamation. |
| **Geo-Distributed One-Shot Txns (`xgroup/detock_scc.rs`)** | Cross-ocean 2PC pays 2+ WAN RTTs and aborts on transatlantic lock cycles. | **Detock**: Opportunistic HLC (`now + learned_owd`) + **flat non-recursive iterative Tarjan SCC** (`DetockError::OutOfStep` checked at every pop) breaking cross-region cycles identically by `(ts, origin_region, txn_id)` with **0 aborts and 0 extra WAN RPCs**! |
| **Pluggable `VirtualLog` (`replication/{lazy_log,fast_path_log}.rs`)** | Eager ordering bottlenecks 1M ev/s append streams; 150 ms WAN blips cause Raft leader hangovers. | Delos-style `VirtualLogChain` hot-swaps live between **`HyperRaftLoglet`**, **`LazyOrderLoglet`** (LazyLog SOSP 2024: unordered shard durability + linearizable read/conflict seal + **RFC 6298 EWMA drain-rate-bounded auto-seal** `min(mem_budget, seal_bps × target_seal_ns)`), and **`FastPathLoglet`** (Autobahn SOSP 2024 + Accord CEP-15: decoupled parallel dissemination lanes with **0 leader elections during 150 ms blips** + **1-RTT leaderless fast path** via `BoundedClock`!). |

---

### Continue Exploring
- **Next in the Series:** [Sovereign Planet-Scale Design: 1 → 1,000,000+ Nodes (`docs/design/DISTRIBUTED.md`, Phases 14–18) →](../design/DISTRIBUTED.md)
- Ready to test **every single claim** in this series on your own machine or cluster? Jump into **[docs/LABS_AND_DEMOS.md](../LABS_AND_DEMOS.md)** (Labs 1–10)!
- Need the complete operator runbooks & failure-mode matrix? See **[docs/DISTRIBUTED_ARCHITECTURE.md](../DISTRIBUTED_ARCHITECTURE.md)** and **[docs/CONFIGURATION_AND_TUNING.md](../CONFIGURATION_AND_TUNING.md)**.
