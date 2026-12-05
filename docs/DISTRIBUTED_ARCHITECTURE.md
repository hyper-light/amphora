# Amphora Distributed Architecture, Raft Masterclass & Failure Handling

> **Who this guide is for:** Engineers who want to understand *distributed consensus from first principles* (why Raft exists, how it proves safety, and where textbook Raft breaks in production), systems developers studying Amphora's innovations (**Lifeguard**, **NFD-E**, the **Late Homework Protocol**, **Fate-Aware Fast Ack**, **Write Slots**, **Adjudicator Parallel Commits**, **Detock**, **LazyLog**, and **Autobahn/Accord**), and operators running Amphora clusters in production who need exact failure invariants and runbooks.
>
> **Companion documents:** [docs/design/DISTRIBUTED.md](design/DISTRIBUTED.md) (sovereign planet-scale design: 1 → 1,000,000+ nodes, Phases 14–18) · [LABS_AND_DEMOS.md](LABS_AND_DEMOS.md) (live 3-node cluster & 7 chaos fire drills, Elle & power-cut labs) · [INTERNALS.md](INTERNALS.md) · [ARCHITECTURE.md](ARCHITECTURE.md) · [SDKS.md](SDKS.md) · [CONFIGURATION_AND_TUNING.md](CONFIGURATION_AND_TUNING.md)

---

## Table of Contents

1. [First Principles: Why Consensus Is Hard](#1-first-principles-why-consensus-is-hard)
2. [A Masterclass on Raft — And Why Amphora Chose It](#2-a-masterclass-on-raft--and-why-amphora-chose-it)
3. [Where Textbook Raft Breaks in Production — And How `hyper-raft` Fixes It](#3-where-textbook-raft-breaks-in-production--and-how-hyper-raft-fixes-it)
4. [Failure Detection & Liveness: Lifeguard, NFD-E & Flush Proofs](#4-failure-detection--liveness-lifeguard-nfd-e--flush-proofs)
5. [The Late Homework Protocol: Progress-Gated, Converging Deadlines](#5-the-late-homework-protocol-progress-gated-converging-deadlines)
6. [Durability Fates, Quorum Patience, Write Slots & Application Floors](#6-durability-fates-quorum-patience-write-slots--application-floors)
7. [Scaling Beyond One Raft Group: Resharding, Regions, Parallel Commits, Detock & Pluggable Loglets](#7-scaling-beyond-one-raft-group-resharding-regions-parallel-commits-detock--pluggable-loglets)
8. [Five Worked Distributed Protocol Traces (Concrete Numbers & Timelines)](#8-five-worked-distributed-protocol-traces-concrete-numbers--timelines)
9. [Failure Mode Encyclopedia & Operator Runbooks](#9-failure-mode-encyclopedia--operator-runbooks)

---

## 1. First Principles: Why Consensus Is Hard

If you run a database on one machine, durability is a contract between your process and one disk. The moment that machine's motherboard dies, its rack loses power, or its disk silently stops completing writes, your service stops — or worse, your data vanishes.

The obvious cure is **replication**: keep copies of the database on multiple independent machines. The moment you connect those machines over a real network, however, you enter the hostile reality of asynchronous distributed systems:

* **Packets are lost, duplicated, delayed, and reordered.** A message sent 10 seconds ago can arrive *after* a leader died, a new leader was elected, and 50,000 new transactions committed.
* **Machines suffer silent freezes ("grey failures").** A node is not cleanly alive or dead. Its kernel can pause a process for 400 ms under memory pressure, its NVMe SSD can stall inside garbage collection for 2 seconds while TCP pings still return in 0.2 ms, or a switch can drop packets in only *one* direction (an asymmetric partition).
* **Clocks drift and jump.** Wall clocks (`CLOCK_REALTIME`) can jump backwards on NTP adjustments; even monotonic clocks drift relative to each other by tens of parts per million.
* **Disks tear and reorder writes.** Without strict write barriers (`F_BARRIERFSYNC`, `F_FULLFSYNC`, `fdatasync`, FUA), a power cut can persist sector 2 of a commit record while leaving sector 1 all zeroes.

### The Core Abstraction: Replicated State Machines (RSM)

Instead of trying to synchronize arbitrary mutable state across machines, distributed databases reduce the problem to a **Replicated State Machine**:

1. Every replica starts in the exact same initial state (an empty SQLite/PostgreSQL/Records database).
2. A **consensus log** orders every state mutation into one immutable, numbered sequence of entries: `index 1, index 2, index 3, ...`.
3. Every replica applies committed entries in exact index order through a deterministic state machine (`crates/amphora/src/database/replicated.rs`).

Because the inputs are identical and ordered identically, **every surviving replica reaches the exact same state**. Consensus is simply the problem of agreeing on that log despite crashes, partitions, and restarts.

### FLP Impossibility & Why Quorums Matter

Two mathematical theorems govern every distributed database ever built:

1. **FLP Impossibility (Fischer, Lynch & Paterson, 1985):** In a purely asynchronous network where message delays have no upper bound, *no deterministic consensus algorithm can guarantee both safety and liveness if even a single node can crash*.
   * **What this forces:** Every serious consensus protocol (including Raft and Amphora's `hyper-raft`) splits its guarantee cleanly in two:
     * **Unconditional Safety:** Even under arbitrary partitions, packet drops, reordering, clock jumps, and crashes, the system will **never** commit two conflicting entries at the same index, **never** lose an acknowledged write within its fault model, and **never** return a split-brain lie.
     * **Conditional Liveness:** As soon as the network stabilizes enough for a majority of nodes to communicate within bounded time (partial synchrony), the system elects a leader and makes progress.

2. **Quorum Intersection:** In a group of $N$ voting replicas, a **classic majority quorum** requires $Q = \lfloor N/2 \rfloor + 1$ votes. Because any two majorities satisfy:

   $$Q_1 + Q_2 \ge 2\left(\lfloor N/2 \rfloor + 1\right) > N$$

   **any two quorums are guaranteed to share at least one overlapping replica.** That overlap is the entire reason consensus works: if Leader 1 committed entry $E$ on Quorum $Q_1$, and Leader 2 later wins an election from Quorum $Q_2$, at least one voter in $Q_2$ *must* already hold $E$ and will refuse to vote for any candidate whose log is missing $E$.

```text
Cluster Size (N)   Quorum (Q)   Fault Tolerance (N - Q)   Why Odd Sizes Matter
──────────────────────────────────────────────────────────────────────────────────
1                  1            0 failures                No HA (single point of failure)
2                  2            0 failures                WORSE than 1! (2× crash risk, 0 tolerance)
3                  2            1 failure                 Minimum production HA cluster
4                  3            1 failure                 No better fault tolerance than 3, higher write quorum!
5                  3            2 failures                Survives 1 failure DURING planned maintenance
7                  4            3 failures                Survives full region outage + 1 additional node failure
```

> **Operator Rule #1 — Beware the Even-Quorum Cliff:** Shrinking a 3-node cluster to 2 nodes (for example, auto-evicting a suspected node without promoting a replacement) drops your fault tolerance from **1 failure to 0 failures**, leaving a single remaining crash able to wedge the entire group. Amphora's [`QuorumGuard`](../vendor/hyper-raft/crates/hyper-durable/src/quorum_guard.rs) rejects `3 → 2` and `5 → 4` shrinks automatically unless a replacement learner is promoted inside the same joint configuration change.

---

## 2. A Masterclass on Raft — And Why Amphora Chose It

### Why Raft Over Other Consensus Protocols?

Before selecting Raft (Ongaro & Ousterhout, USENIX ATC 2014; Ongaro's Stanford dissertation, 2014) as Amphora's foundational consensus core (`vendor/hyper-raft`), we evaluated the major consensus families:

| Protocol Family | Core Mechanism | Strengths | Why It Was Not Chosen as Amphora's Base Layer |
|---|---|---|---|
| **Single-Decree / Multi-Paxos** (Lamport 1998/2001) | Independent ballot-numbered decrees; leader optimization added afterward | Mathematically minimal; allows out-of-order log holes | Underspecified for production (log compaction, membership change, leader election, and hole-filling are left as exercises, creating subtle implementation bugs across systems) |
| **Viewstamped Replication (VR)** (Oki & Liskov 1988; Liskov & Cowling 2012) | Primary-backup with view changes | Strong theoretical clarity; very close ancestor of Raft | View-change state transfer is heavier and less modular than Raft's log-matching + incremental catch-up |
| **ZAB** (ZooKeeper Atomic Broadcast) | Primary-backup with epoch/zxid recovery | High throughput for small metadata trees | Tightly coupled to ZooKeeper's memory tree and recovery phases; less cleanly decomposable into a sans-IO library |
| **Chain Replication** (van Renesse & Schneider 2004) | Head-to-tail linear pipeline | High read/write throughput in steady state | Requires an external fault-tolerant configuration master (which itself needs Raft/Paxos!) to reconfigure broken chains |
| **Leaderless (EPaxos / Accord)** (Moraru 2013; CEP-15) | Any replica proposes in 1 RTT via dependency graphs | 1-RTT WAN commits from any region | Complex conflict graphs & recovery stalls on hot-key contention — **ideal as an optional pluggable loglet (`FastPathLoglet`), not as the sole base engine** |
| **Raft (`hyper-raft`)** | Strong leader, monotonically increasing terms, contiguous log matching, joint consensus | **Decomposed into independent, provable subproblems**; single-direction log flow; clean membership changes; clean integration with `VirtualLog` | Textbook Raft has production liveness & latency weaknesses — which `hyper-raft` systematically fixes without breaking Raft's simple safety proof! |

**Why Raft won for Amphora:** Raft's brilliance is **structural decomposition**. It separates consensus into three orthogonal subproblems — *Leader Election*, *Log Replication*, and *Safety/Membership* — and enforces **strong leadership**: log entries *only* flow from Leader to Followers. That simplicity makes it feasible to build a **pure sans-IO, zero-allocation, formally testable consensus core** (`vendor/hyper-raft/crates/hyper-raft`), verify it differentially against `raft-rs` across tens of thousands of deterministic simulated schedules, and then layer bleeding-edge optimizations (fate-aware fast acks, Lifeguard + NFD-E failure detection, pluggable `LazyLog` and `Autobahn`/`Accord` loglets) on top without ever compromising the safety bedrock.

### How Raft Works: The Five Core Mechanisms

#### 1. Roles and Terms (Logical Clocks)

Every replica in a Raft group is always in one of three states: **Follower**, **Candidate**, or **Leader** (plus non-voting **Learners** catching up before promotion). Time is divided into monotonically increasing **Terms** (`term 1, term 2, ...`). Every term has **at most one Leader**. Every RPC carries the sender's term:

* If a node sees a **higher term** than its own, it immediately updates its term and reverts to **Follower** (even if it thought it was Leader!).
* If a node receives an RPC with a **stale (lower) term**, it rejects it immediately.

```mermaid
stateDiagram-v2
    [*] --> Follower: "Node boots (durable term & vote loaded)"
    Follower --> PreCandidate: "Liveness detector suspects leader (or election timer fires)"
    PreCandidate --> Follower: "Higher term seen or Pre-Vote denied"
    PreCandidate --> Candidate: "Pre-Vote majority granted (increment term, persist vote for self)"
    Candidate --> Follower: "Leader AppendEntries or higher term received"
    Candidate --> Candidate: "Split vote timeout (randomized span W elapsed)"
    Candidate --> Leader: "Majority votes granted (commit term no-op)"
    Leader --> Follower: "Higher term seen, quorum lost (check-quorum), or TimeoutNow handoff"
```

#### 2. Leader Election — And Why Pre-Vote + Check-Quorum Are Mandatory

In **textbook Raft**, when a follower hears nothing from its leader for an election timeout, it increments its term, votes for itself, and broadcasts `RequestVote`.

**The Textbook Bug (Disruptive Partitioned Node):** Suppose Node 3 is network-partitioned from Nodes 1 and 2 (who are happily committing writes with Node 1 as Leader in `term 5`). Isolated Node 3 keeps timing out, bumping its own term to `6, 7, 8, ..., 42`. When the network heals, Node 3 sends `RequestVote(term=42)`. Even though Node 3's log is horribly out of date and it *cannot* win the election, Node 1 sees `term 42 > 5` and **immediately steps down**, causing a totally unnecessary outage!

**How `hyper-raft` prevents this:**
1. **Pre-Vote (Ongaro §9.6):** Before incrementing its term, a follower enters `PreCandidate` and asks peers: *"If I were to start an election at `term + 1` with my current `(last_log_index, last_log_term)`, would you vote for me?"* Healthy followers that are still hearing from Leader 1 **refuse the Pre-Vote** (and never bump their own terms). Partitioned Node 3's term stays frozen; when the partition heals, Node 3 rejoins silently as a follower with **zero disruption**!
2. **Check-Quorum:** A leader continuously verifies that it has heard from a quorum of voters within its quorum-patience horizon. If a leader is partitioned into the minority, it steps down on its own — guaranteeing it cannot indefinitely serve stale reads!

#### 3. Log Replication & Log Matching

When a client writes to the Leader:
1. The Leader assigns the write the next `(term, index)` in its local WAL.
2. The Leader sends `AppendEntries(term, prev_log_index, prev_log_term, entries, leader_commit)` to all followers in parallel.
3. **The Log Matching Consistency Check:** Each follower checks whether its own log has an entry at `prev_log_index` with term `prev_log_term`.
   * If **yes**, it appends the new entries, persists them to durable storage (`hyper-durable`), and replies `Accept(match_index)`.
   * If **no**, it replies `Reject` with a **conflict hint** (the conflicting term and first index of that term) so the leader jumps back over the entire diverging suffix in one round trip instead of decrementing index-by-index!
4. Once a **quorum** holds the entry (either classically on disk, or in Amphora's `Replicated` class across distinct failure fates — see [Section 6](#6-durability-fates-quorum-patience-write-slots--application-floors)), the Leader advances `commit_index`, applies the entry to the local engine, and acknowledges the client.

```mermaid
sequenceDiagram
    participant C as "Client"
    participant L as "Leader (Node 1, Term 7)"
    participant F2 as "Follower (Node 2, Fate B)"
    participant F3 as "Follower (Node 3, Fate C)"

    C->>L: "Write Txn (SQL / Records)"
    L->>L: "Stage & append (term=7, idx=104) to local WAL"
    par Replicate in parallel
        L->>F2: "AppendEntries(prev=103/t7, entry=104/t7)"
        L->>F3: "AppendEntries(prev=103/t7, entry=104/t7)"
    end
    F2->>F2: "Match prev=103/t7, persist idx=104"
    F2-->>L: "AppendResp(success=true, match=104)"
    Note over L: "Quorum reached (Node 1 + Node 2 = 2/3)!"
    L->>L: "Advance commit_index=104, apply to storage"
    L-->>C: "OK (commit_index=104, SessionToken)"
    F3->>F3: "Match prev=103/t7, persist idx=104"
    F3-->>L: "AppendResp(success=true, match=104)"
    Note over L,F3: "Next AppendEntries/Heartbeat carries leader_commit=104"
```

#### 4. The Five Safety Invariants & The Famous "Figure 8" Commit Trap

Raft's correctness rests on five airtight invariants (Ongaro & Ousterhout, Figure 3):

1. **Election Safety:** At most one leader can be elected in any given term.
2. **Leader Append-Only:** A leader never overwrites or deletes entries in its own log; it only appends new entries.
3. **Log Matching:** If two logs contain an entry with the same index and term, then the logs are identical in all entries up through that index.
4. **Leader Completeness:** If a log entry is committed in a given term, that entry will be present in the logs of the leaders for all higher-numbered terms (enforced by the **voting restriction**: a voter refuses any candidate whose log is less up-to-date than its own, comparing `(last_term, last_index)` lexicographically).
5. **State Machine Safety:** If a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index.

> **The Subtle "Figure 8" Trap (Why Every New Leader Commits a No-Op):**
> Suppose Leader S1 appends entry `X` at `(term=2, index=2)`, replicates it only to S2, and crashes. S5 wins `term 3` (without `X`), appends `Y` at `(term=3, index=2)` locally, and crashes. S1 comes back, wins `term 4`, and replicates its old `(term=2, index=2)` entry `X` onto S3 — so now `X` is on a majority (`S1, S2, S3`)! **Can S1 safely declare `X` committed?**
> **NO!** Because S5's log ends at `term 3 > term 2`, S5 can still legally win an election in `term 5` from `{S2, S3, S4, S5}` and **overwrite `X` with `Y`** — destroying a "committed" entry!
> **Raft's iron rule:** A leader may *only* commit entries from its **current term** by counting replicas. Once an entry of the current term (`term 4`) is committed on a majority, Log Matching automatically and irreversibly commits all preceding entries (`X`) too! That is why a newly elected `hyper-raft` leader immediately appends and commits a lightweight **no-op barrier entry** in its own term before serving linearizable reads.

#### 5. Joint Consensus Membership Changes ($C_{\text{old,new}}$)

Suppose you want to migrate a 3-node cluster `{A, B, C}` to `{D, E, F}`, or grow `{A, B, C}` to `{A, B, C, D, E}`. If you simply tell nodes to switch directly from $C_{\text{old}}$ to $C_{\text{new}}$, messages arrive at different times: at some instant, `{A, B}` still think the cluster is $C_{\text{old}}$ (a majority of 3!) while `{C, D, E}` think the cluster is $C_{\text{new}}$ (a majority of 5!). **Two disjoint majorities can elect two leaders in the same term → instant split-brain!**

**How Amphora solves this (`crates/amphora/src/replication/members.rs` + `hyper-raft`):**
1. **Non-voting Learner catch-up first:** New nodes join as `MemberChange::AddLearner(id)`. They receive log/snapshot streams (`RawNode::catch_up`) without affecting quorum size. A slow or broken new node can *never* stall production commits.
2. **Joint Consensus ($C_{\text{old,new}}$):** Once caught up, the leader commits a joint configuration entry $C_{\text{old,new}}$ requiring a majority of **$C_{\text{old}}$ AND a majority of $C_{\text{new}}$ simultaneously** for both elections and commits. Because every decision must intersect *both* old and new quorums, split-brain is mathematically impossible.
3. **Final Transition ($C_{\text{new}}$):** Once $C_{\text{old,new}}$ is committed, the leader commits $C_{\text{new}}$, completing the transition cleanly. If a leader itself is being removed, it performs a clean **Leadership Transfer (`TimeoutNow`)** (`ReplicaHandle::transfer`) before leaving.

---

## 3. Where Textbook Raft Breaks in Production — And How `hyper-raft` Fixes It

Textbook Raft is an academic proof of safety. Running textbook Raft unmodified on real hardware under real production loads exposes **12 brutal failure modes**. Amphora's vendored `hyper-raft` suite (`vendor/hyper-raft/crates/*`) and `crates/amphora/src/replication/` systematically neutralize every single one:

| # | Textbook Raft Weakness | Production Symptom | Amphora / `hyper-raft` Engineering Fix | Where It Lives |
|---|---|---|---|---|
| **1** | **Per-group heartbeats & election timers** | 10,000 Raft groups = 20,000+ heartbeat timers/sec saturating CPU & NIC | **Node-pair multiplexed liveness (`hyper-liveness`)**: one heartbeat stream per node pair, shared by *all* groups on those two nodes | [`hyper-liveness/src/lib.rs`](../vendor/hyper-raft/crates/hyper-liveness/src/lib.rs) |
| **2** | **Hardcoded election & heartbeat constants** | `150–300 ms` timeouts flap violently on WAN or loaded btrfs/NTFS disks, or sit idle for seconds on fast LAN | **Zero-constant adaptive timing (`hyper-timing`)**: NFD-E interval `η`, margin `α`, and Ongaro election span `W` solved continuously from measured arrivals, timer lateness `G`, flush time, and fleet MTBF | [`hyper-timing/src/qos.rs`](../vendor/hyper-raft/crates/hyper-timing/src/qos.rs) |
| **3** | **Accuser-is-sick false elections** | Local CPU freeze or shared disk stall makes a healthy follower falsely suspect a healthy leader | **Lifeguard local health + kernel receive stamps + `OwnProof` disk guard + period-counted `ElectionTimer`** | [`hyper-liveness/src/pair.rs`](../vendor/hyper-raft/crates/hyper-liveness/src/pair.rs) |
| **4** | **Silent grey failures (wedged disk)** | Node's SSD stalls while RAM/TCP stay alive; follower keeps answering pings and traps fast quorums | **Flush Proofs (store liveness)**: every liveness heartbeat must prove a fresh durable log flush; stalled disk = automatically suspected like a crash | [`hyper-liveness/src/lib.rs`](../vendor/hyper-raft/crates/hyper-liveness/src/lib.rs) |
| **5** | **Fixed RPC/round deadlines** | Short deadline kills live WAN/loaded rounds; long deadline hangs on dead peers | **Late Homework Protocol (`RoundBudget`, `DeadlineExtender`, `ProgressWitness`, `ProgressDeadline`)**: progress-gated extensions bounded by election ceiling | [`hyper-timing/src/round.rs`](../vendor/hyper-raft/crates/hyper-timing/src/round.rs) |
| **6** | **Head-of-line blocking behind big WAL batches** | A 16 MiB write entry blocks heartbeats and votes on the same TCP stream, causing spurious elections | **Priority separation (Lane P9)**: heartbeats & votes bypass bulk entry queues and never wait behind large appends | [`docs/design/replication.md`](design/replication.md) |
| **7** | **Double disk flush on solo WAL frames + blocking apply** | Every solo commit pays 2× `F_FULLFSYNC`/`fdatasync` latency, and synchronous apply stalls consensus | **Pipelined `Ready`s (`advance_issued`/`on_persist`) + W3D-3b barrier-ordered solo confirm**: `F_BARRIERFSYNC` + single `F_FULLFSYNC` (or direct FUA / `ReOpenFile` write-through) = **1 flush per solo frame** | [`hyper-raft/src/node.rs`](../vendor/hyper-raft/crates/hyper-raft/src/node.rs) |
| **8** | **Disk-stall commit tail (2× fsync on critical path)** | Slow btrfs/NTFS `fsync` tails (100 ms – 5 s) spike commit p99 even when 3 independent nodes hold the entry | **Fate-Aware Fast Ack (`Durability::Replicated(Fates)`)**: commit on whichever finishes first — durable disk quorum OR memory-held quorum spanning $\ge k$ independent failure domains | [`database/replicated.rs`](../crates/amphora/src/database/replicated.rs) |
| **9** | **Spurious `check-quorum` step-downs under load** | Transient follower flush jitter triggers leader suicide (45–63 step-downs per 30 min measured!) | **Leader Quorum Patience (`database/patience.rs`, `hyper-durable/patience.rs`)**: learned follower response tail + backlog growth budget cuts spurious step-downs by ~8× | [`hyper-durable/src/patience.rs`](../vendor/hyper-raft/crates/hyper-durable/src/patience.rs) |
| **10** | **Packet reordering & underfilled WAN pipes** | Reordered append triggers full retransmit; fixed 1-batch window leaves WAN bandwidth idle | **`Ahead` out-of-order buffer + dynamic `2 × BDP` byte inflight window** (`inflight_window`, `REPAIR_ROUND_TRIPS = 2`) | [`hyper-raft/src/ahead.rs`](../vendor/hyper-raft/crates/hyper-raft/src/ahead.rs) |
| **11** | **Follower write starvation** | Follower's optimistic writes repeatedly lose to leader's local writes (64–256 retries → timeout) | **Read-set validation + Kung-Robinson/MOCC Write Slots (`database/slot.rs`)**: zero-overhead fast path + automatic fairness reservation on conflict | [`docs/design/replication.md`](design/replication.md) |
| **12** | **Automated eviction death spirals** | Network partition triggers auto-eviction of half the cluster or shrinks `3 → 2` (0 fault tolerance) | **`QuorumGuard` + `EvictionLimiter`**: freezes eviction on systemic suspects (`FrozenSystemic`), GCRA rate-limits evictions, blocks even-quorum cliffs | [`hyper-durable/src/quorum_guard.rs`](../vendor/hyper-raft/crates/hyper-durable/src/quorum_guard.rs) |

### The Sans-IO Architecture (`hyper-raft` + `hyper-durable` + `hyper-sim`)

A defining principle of Amphora is that **consensus logic never touches a syscall**. `hyper-raft` has no `Instant::now()`, no `TcpStream`, and no `File`:

```mermaid
flowchart LR
    subgraph Shell ["Host Shell (Async hyper-rt / mTLS / NVMe OR hyper-sim Deterministic World)"]
        Net["mTLS / UDP Datagram Plane\n(Kernel Receive Stamps)"]
        Disk["hyper-log / hyper-block\n(FUA / F_BARRIERFSYNC / Ordered Epochs)"]
        Clock["Monotonic Clock\n(Real Host OR Simulated ns Clock)"]
    end

    subgraph PureCore ["Pure Sans-IO Cores (Zero Syscalls, Zero Panics, Deterministic by Seed)"]
        Live["hyper-liveness\n(Lifeguard + NFD-E + Flush Proofs)"]
        Time["hyper-timing\n(Adaptive η/α/W + Late Homework RoundBudget)"]
        Raft["hyper-raft RawNode\n(Pre-Vote, Check-Quorum, Joint Consensus,\nAhead Buffer, Fast Track, Pipelined Ready)"]
        Guard["hyper-durable\n(QuorumGuard, Patience, Held-Quorum Gate)"]
    end

    Net -->|"msg + kernel_rx_ns"| Live
    Net -->|"authenticated wire records"| Raft
    Disk -->|"on_durable / on_persist"| Live
    Disk -->|"on_persist"| Raft
    Clock -->|"now_ns"| Live
    Clock -->|"now_ns"| Time
    Live -->|"suspect_held / trust_held / Restarted / Stopped"| Guard
    Time -->|"ElectionTiming / RoundBudget"| Raft
    Guard -->|"durable writes, outgoing msgs, committed_range"| Shell
```

Because the entire stack is pure state machines driven by explicit inputs, **the exact same Rust code** that runs in production on Linux/macOS/Windows runs inside [`hyper-sim`](../vendor/hyper-raft/crates/hyper-sim/src/lib.rs) under deterministic seeded fault injection (packet drops, partitions, clock drift, host freezes, barrier-ordered power cuts, and torn 512-byte sectors). Any failure across 10,000 seeds prints a single `HYPER_RAFT_SEED=<n>` that reproduces the exact nanosecond-by-nanosecond execution locally.

---

## 4. Failure Detection & Liveness: Lifeguard, NFD-E & Flush Proofs

Failure detection is the **most underestimated source of outages in distributed databases**. Raft's safety guarantees never fail because of a bad timeout, *but its availability does*:

* Detect crashes **too slowly** → every leader failure turns into a multi-second write blackout.
* Detect crashes **too aggressively** → transient CPU/GC/disk jitter triggers **false suspicions**, kicking off waves of unnecessary elections, split votes, dropped in-flight writes (`UnknownOutcome`), and cascading cluster overload.

### Why Naive Heartbeats & Vanilla SWIM Fail: The "Accuser Is Sick" Paradox

Classic failure detectors — fixed-interval heartbeats, textbook Raft election timers, and even vanilla SWIM (Das, Gupta & Motivala, DSN 2002) — share a hidden, dangerous assumption: **the node doing the monitoring is always healthy and unstarved.**

Consider what actually happens in production when Node A experiences a 600 ms kernel scheduling pause, heavy compaction I/O, or a shared-volume stall:

1. Healthy Peers B and C send heartbeats to Node A *right on time*.
2. Node A is frozen and does not read its socket for 600 ms.
3. Node A wakes up, checks its wall-clock timer, sees `"600 ms elapsed since last heartbeat from B and C!"`, and **declares both healthy peers B and C dead/suspected**.
4. Node A starts an election or drops B and C from its fast-ack quorum — blaming the healthy cluster for *Node A's own sickness*. Under cluster-wide load spikes, *every* node does this to every other node simultaneously: a **false-positive suspicion storm**.

### Lifeguard (Dadgar, Phillips & Currey, DSN 2018): "Check Your Own Pulse First"

HashiCorp's **Lifeguard** paper solved this paradox for SWIM by introducing **Local Health Awareness (LHA)**, the **Buddy System** (prioritizing gossiping suspicions back to the accused so it can refute immediately), and **Dogpile** (narrowing suspicion timeouts logarithmically only as *independent* peers corroborate the suspicion, rather than letting one sick node condemn a healthy peer).

In **Hyperscale** (AD-30, our sibling distributed orchestrator), Lifeguard's Local Health Multiplier (LHM) dynamically widens both global and per-job suspicion brackets whenever the local event loop lags or misses probes, and eliminates confirmation timer starvation.

In **Amphora (`hyper-liveness` + `hyper-timing`)**, we take Lifeguard's core insight and synthesize it with **two more seminal breakthroughs** — **NFD-E** (Chen, Toueg & Aguilera, IEEE Transactions on Computers 2002) and **Store-Liveness Flush Proofs** (CockroachDB) — while eliminating **every single arbitrary constant**!

### How Amphora's 4-Layer Lifeguard + NFD-E Detector Works

```mermaid
flowchart TB
    subgraph Sender ["Peer B (Sender)"]
        SB_Disk["WAL / Log Device\n(durable_count, durable_ns)"]
        SB_Gate{"Flush Proof Gate\n(Did durable_count advance\nafter prev heartbeat due?)"}
        SB_Send["Emit UDP Heartbeat\n(run_id, seq, due_ns, sent_ns,\ndurable_count, flush_age, echo)"]
        SB_Disk --> SB_Gate
        SB_Gate -->|"Yes (Disk Healthy)"| SB_Send
        SB_Gate -->|"No (Disk Wedged!)"| SB_Hold["HOLD HEARTBEAT!\n(Request Output::flush;\nsilence = grey failure caught)"]
    end

    subgraph Receiver ["Node A (Judge)"]
        NIC["Kernel NIC Timestamp\n(PlaneSocket rx_ns)\n[Immune to user-space lag!]"]
        LHA_Wait["Owner Timer Lateness G\n(Measured wake jitter)\n[Lifeguard Layer 2]"]
        LHA_Disk{"OwnProof Check\nIs Node A's OWN disk\nflush proof stalled?\n[Lifeguard Layer 3]"}
        NFDE["NFD-E LinkEstimator\nFreshness τ = EA_{h+1} + α\n(Cantelli + Allan T_c + MTBF)"]
        Verdict{"Trust Verdict"}
        Feed["hyper-raft Suspicion Feed\n(suspect_held / trust_held)\n& Election Trigger"]

        SB_Send -->|"UDP Datagram"| NIC
        NIC --> NFDE
        LHA_Wait --> NFDE
        NFDE --> LHA_Disk
        LHA_Disk -->|"Own disk stalled!\nSuspend blaming peers"| HoldJudge["DEFER JUDGEMENT\n(Wait for own durable proof)"]
        LHA_Disk -->|"Own disk healthy"| Verdict
        Verdict -->|"Fresh heartbeat"| Trusted["Change::Trusted"]
        Verdict -->|"now > τ_{h+1}"| Suspected["Change::Suspected\n(with clock-drift-free bound)"]
        Trusted --> Feed
        Suspected --> Feed
    end
```

Let's examine every piece of this machine and *why* it is there:

#### Layer 1: Kernel Receive Timestamps (Eliminating User-Space Scheduling Blame)
When a liveness datagram arrives at Node A's NIC, the OS kernel stamps its exact arrival time (`PlaneSocket`). Even if Node A's user-space thread was paused for 200 ms before polling the socket, `hyper-liveness` reads the *kernel* arrival timestamp, not `Instant::now()` when the thread woke up. Node A will **never** blame Peer B for Node A's own scheduler stall.

#### Layer 2: Measured Owner Lateness (`G`) & Period-Counted Election Timers
A node continuously measures `G`, the mean lateness of its own timed wakeups (`Liveness::on_wait`), and enforces Lindley's (1952) stability floor on its heartbeat interval:

$$\eta \ge E[\text{flush}] + G$$

Meanwhile, [`ElectionTimer`](../vendor/hyper-raft/crates/hyper-timing/src/election.rs) counts **owner execution periods rather than raw wall-clock ticks**. Exactly in the Lifeguard direction, a CPU-starved follower stretches its own election horizon instead of falsely campaigning on its own slowness.

#### Layer 3: Flush Proofs & Storage-Level Lifeguard (`OwnProof`)
Why is a pure network ping dangerously incomplete for a database? Because of **grey failures**: a node whose NVMe SSD hangs (or whose filesystem enters read-only/stall state) can keep answering UDP pings for minutes while failing to flush a single WAL frame!

* **The Flush Proof (CockroachDB store liveness):** In default coupled mode, Node B's heartbeat only leaves once its log has completed a durable write *after* the previous heartbeat was due (if no application write arrived, `hyper-liveness` requests a tiny `Output::flush`). Each heartbeat carries `(durable_count, flush_age)`. Node A rejects (`Refusal::Unproven`) any heartbeat whose durable count did not advance. **Result:** a node with a wedged disk automatically stops emitting valid heartbeats and is suspected within the exact same mathematical bound as a crashed node!
* **Storage-Level Lifeguard (`OwnProof`):** Now imagine Nodes A, B, and C share an underlying cloud storage cluster or SAN that hiccups for 500 ms. All three disks pause simultaneously. Without local health awareness, Node A would notice B and C stopped sending flush-proven heartbeats and suspect them both! With `OwnProof` (`vendor/hyper-raft/crates/hyper-liveness/src/pair.rs`), **a judge whose own flush proof is outstanding refuses to condemn any peer until its own disk completes a flush**. Shared storage hiccups never trigger mutual suspicion cascades!
* *(Optional `set_disk_apart` mode):* When operators separate process liveness from disk liveness, heartbeats report the age of the oldest unpersisted write (`pending_ns`), emitting distinct `Change::DiskSlow` / `Change::DiskCaughtUp` signals so leaders can gracefully transfer leadership away from a slow disk without falsely declaring the process dead.

#### Layer 4: Zero-Constant Joint Optimization (NFD-E + Cantelli + Allan Variance + Ongaro Order Statistics)
How does `hyper-timing` choose the heartbeat interval $\eta$, the safety margin $\alpha$, and the randomized election spread $W$ without a single hardcoded timeout?

1. **NFD-E Freshness Point (Chen, Toueg & Aguilera 2002):** From the rolling window of observed arrival offsets, NFD-E predicts the expected arrival $EA_{h+1}$ of the next heartbeat and trusts the peer until freshness point $\tau_{h+1} = EA_{h+1} + \alpha$.
2. **Distribution-Free Cantelli Bound + Allan Correlation Time ($T_c$):** Real network/OS stalls are bursty and correlated — Gaussian tail formulas underestimate them catastrophically. `hyper-timing` uses **Cantelli's one-sided inequality** over observed arrival latenesses (mean $\mu$, variance $V$, unseen-tail probability $u = 1/(m+1)$ via Rényi 1962) and tracks the **Allan correlation time $T_c$** so bursty stalls are never mistaken for independent events.
3. **One Joint Minimization of Expected Unavailability (`configure_arrivals`):** By Little's Law (1961), the expected fraction of time a Raft group cannot commit is:

   $$U(\eta, \alpha, W) = \underbrace{\frac{E(D) + \alpha + \eta + T_E(W)}{\text{MTBF}}}_{\text{real crashes + detection + election}} + \underbrace{\frac{T_E(W) \cdot \beta(\alpha)}{\eta}}_{\text{false-suspicion elections}}$$

   where $\text{MTBF}$ is the **Jeffreys Bayesian posterior** over observed peer-hours and restarts (`Exposure`), and $T_E(W)$ is the expected election duration from Ongaro's exact split-vote order-statistics probability $\Pr(\text{split}) = \Pr(\text{Binomial}(s, l/W) \ge c - 1)$! Golden-section search (`GOLDEN = 0.618...`) solves $(\eta, \alpha, W)$ together continuously.
4. **Hampel-Robust Election Priority (`quorum_priority`):** To ensure the fastest-committing replica becomes leader in geo-distributed clusters without flapping on a single packet spike, `PathRtt` computes the **median and MAD** over a window of size $2\lceil T_c / \eta \rceil + 1$ (breakdown point 50%: one entire stall cannot move the median!). Voter A only outranks Voter B if A's entire confidence interval `quorum_ns + spread_ns` lies strictly below B's `quorum_ns - spread_ns`.

#### Why `run` Monotonicity Prevents Ghost Heartbeats Across Restarts
Every node durably increments a monotonic `run` counter on disk before sending its first heartbeat. Heartbeats from an older `run` arriving late out of the network are instantly discarded (`Refusal::Stale`), while a higher `run` immediately fires `Change::Restarted` — preventing a rebooted node's old delayed packets from confusing peers.

---

## 5. The Late Homework Protocol: Progress-Gated, Converging Deadlines

### The Deadline Dilemma

Every distributed database executes **bounded multi-peer rounds**: waiting for Raft replication acknowledgements, gathering cross-group 2PC prepare votes, running ReadIndex barriers, draining snapshots, or monitoring long-running background compaction and workflows.

Fixed wall-clock timeouts force an impossible trade-off:

* **Pick a short timeout (e.g., 100 ms):** Under a brief WAN spike, a large cross-group batch, or heavy load, a healthy round that was 85% finished gets aborted right before the final reply arrives. The client retries, doubling cluster load — the textbook **retry storm**.
* **Pick a long timeout (e.g., 10 s):** When a peer genuinely crashes or deadlocks, every caller sits frozen for 10 full seconds waiting for a dead silence to time out.

### The Origin & Intuition: Hyperscale AD-26 ("Late Homework")

The **Late Homework Protocol** originated in our distributed execution system, **Hyperscale** (`AD-26: Adaptive Healthcheck Extensions`), and was distilled into a zero-allocation, zero-constant timing primitive in Amphora's consensus engine (`vendor/hyper-raft/crates/hyper-timing/src/round.rs` and `progress.rs`).

The intuition is the exact rule a fair, strict professor uses for late homework:

> **The Late Homework Contract:**
> 1. **Ask before the bell rings (`lookahead`):** Do not wait until the deadline expires to check status; inspect progress at a lookahead fraction (e.g., 75% of the current deadline).
> 2. **Show your work (`ProgressWitness`):** You *only* get an extension if you prove strict monotonic forward progress since the last check (more replies gathered, more steps completed, more bytes transferred). Zero progress = **instant denial**.
> 3. **Diminishing / bounded grants (Hard Ceiling):** Extensions cannot be abused to stall forever. In Hyperscale AD-26, each consecutive grant halves (`base / 2^k` — e.g. `+30s, +15s, +7.5s, +3.75s, +1s`), converging geometrically so total extension is strictly bounded. In Amphora's `hyper-timing::RoundBudget`, extensions advance one measured period at a time and **can never cross `ceiling_ns`** (for consensus rounds, the group's own election timeout `ElectionTiming::base`!).
> 4. **Never cut off an unstarted WAN round early:** If *nothing* has arrived yet because the network RTT simply hasn't elapsed, give the round its full measured tail deadline — never kill a WAN round at 75% while every reply is still on the wire!

```mermaid
sequenceDiagram
    participant C as "Round Controller (RoundWait)"
    participant W as "ProgressWitness"
    participant P as "Peers (P1, P2, P3)"

    Note over C,P: "RoundBudget::derive(anchors, tail_ns, ceiling=election_timeout)"
    C->>P: "Broadcast RPC round at t=0 (initial deadline = max(period, tail_ns))"

    rect rgb(235, 248, 255)
        Note over C,P: "Case A: Healthy Slow / Loaded Round (Progressing)"
        P-->>C: "Reply from P1 at t = 0.6 × deadline"
        C->>W: "observe(gathered=1, t) -> has_advanced = true"
        Note over C: "At lookahead (3/4 × deadline): witness.is_progressing() == TRUE!"
        C->>C: "Verdict::Extend (+1 period, still <= ceiling_ns)"
        P-->>C: "Reply from P2 at t = 1.1 × deadline"
        Note over C: "Quorum complete! Zero wasted retries!"
    end

    rect rgb(255, 238, 238)
        Note over C,P: "Case B: Partial Reply Then Dead Peer (Stalled)"
        P-->>C: "Reply from P1 at t = 0.2 × deadline"
        C->>W: "observe(gathered=1, t)"
        Note over C: "P2 & P3 silent for > stall_window_ns"
        Note over C: "At lookahead: witness.is_progressing() == FALSE!"
        C->>C: "Verdict::Expire IMMEDIATELY (no wasted waiting to ceiling!)"
    end

    rect rgb(255, 248, 230)
        Note over C,P: "Case C: High-RTT WAN Round (Nothing Arrived Yet)"
        Note over C: "At 3/4 × deadline: has_advanced == FALSE"
        C->>C: "Judgement stays at FULL deadline_ns (100% of measured tail)"
        P-->>C: "Replies arrive at 0.88 × deadline -> Quorum complete!"
    end
```

### Exact Mechanics in Amphora (`hyper-timing`)

Amphora enforces the Late Homework philosophy through **two complementary sans-IO state machines**:

#### 1. `RoundBudget` + `DeadlineExtender` + `ProgressWitness` (`hyper-timing/src/round.rs`)
Every round's budget is **derived from live measurements, never guessed**:

* **`deadline_ns`** $= \min(\max(\text{heartbeat\_ns},\; \text{tail\_ns}),\; \text{ceiling\_ns})$ — if no measurements exist yet for a brand-new peer (`tail_ns = None`), the budget degrades safely to `RoundBudget::hard(ceiling_ns)` so an unmeasured peer is never prematurely cut off.
* **`max_extensions`** $= \lfloor (\text{ceiling\_ns} - \text{deadline\_ns}) / \text{heartbeat\_ns} \rfloor$ — automatically bounded by the room remaining beneath the caller's hard ceiling (e.g., the Raft election timeout).
* **`stall_window_ns`** $= \min(\max(\text{stall\_periods} \cdot \text{heartbeat\_ns},\; \text{tail\_ns}),\; \text{ceiling\_ns})$.
* **Event-driven, zero polling:** `RoundWait::next_judgement_ns()` returns the *exact* nanosecond of the next decision point (`started_ns + judgement_ns`). The owner sleeps on that timer and incoming replies — zero spinning!
* **Anti-gaming / Multi-dimensional progress (Hyperscale Phase H lineage):** Progress requires strict monotonic advancement (`measure > previous_measure`, or across multi-dimensional workflow counters `all_non_regressed AND any_advanced`). In Hyperscale's full manager-side protocol, this extends all the way to a **Bayesian Online Change-Point Detector (BOCPD)** with Kolmogorov-Smirnov confirmation to catch nodes whose throughput collapses into a livelock while still emitting fake "1% progress" heartbeats.

#### 2. `ProgressDeadline` (`hyper-timing/src/progress.rs`) — Period-Budgeted Immunity
When an entire fleet runs on saturated hardware (e.g., during massive recovery, compaction, or CI bursts), wall-clock time stretches for *every* owner simultaneously. `ProgressDeadline` budgets waits in **observed owners' execution periods** rather than wall-clock seconds, tracking the *least advance* across all participating owners:
* If every owner is genuinely making forward progress (even slowly, e.g., 50 periods over an extended burst), the wait stays alive (`Ok(())`).
* If the slowest owner exhausts its period budget (`Spent::Budget`) OR stops running periods altogether past the `frozen` guard (`Spent::Frozen`), the wait fails promptly with an exact diagnostic naming how many periods ran and how long the owner froze!

### Why Late Homework Matters to Operators

1. **Zero WAN False Timeouts:** Moving a cluster from 0.3 ms LAN to 80 ms cross-region WAN requires *zero* timeout config edits — `RoundBudget::derive` opens every round to the measured path tail automatically.
2. **Fast Dead-Peer Failover:** Stalled rounds expire at the first lookahead past `stall_window_ns`, never hanging until the hard ceiling.
3. **No Retry Storms Under Load:** Progressing rounds get bounded extensions and finish cleanly instead of aborting at 90% and hammering the leader with duplicate transactions.

---

## 6. Durability Fates, Quorum Patience, Write Slots & Application Floors

Once you have rock-solid Raft (`hyper-raft`), Lifeguard + NFD-E (`hyper-liveness`), and Late Homework (`hyper-timing`), four subtler distributed database realities remain. Amphora addresses each with dedicated, formally tested mechanisms.

### 6.1 Fate-Aware Fast Acknowledgement (`Persisted` vs. `Replicated(Fates)`)

In standard Raft (`Durability::Persisted`, Amphora's safe default), every write waits for a majority of nodes to flush their WAL to non-volatile storage (`F_FULLFSYNC` / `fdatasync` / `FlushFileBuffers`). On busy btrfs or NTFS disks, `fsync` tails routinely hit **100 ms – 5 s**, even when the network round trip between nodes is **0.3 ms**!

Prior research (**SAUCR**, Alagappan et al., OSDI 2018) observed that if a majority of *healthy* nodes hold an entry in RAM, losing one node still preserves the entry in another node's RAM — so you can acknowledge immediately while flushing asynchronously in the background.

**Why SAUCR alone isn't safe enough:** Real data-center failures are **correlated**! If Node 1 and Node 2 sit in the same rack (same top-of-rack switch or PDU) or on the same hypervisor, a single power supply failure wipes *both* nodes' RAM simultaneously — losing an acknowledged write!

**Amphora's Solution — Fates (`api::replication::Durability::Replicated(Fates)`):**
1. **Explicit Failure Domains ("Fates"):** Every replica declares its `fate: u64` — what it fails with (its host, rack, power feed, or Availability Zone).
2. **Dual-Quorum Race (Never Slower Than Classic Raft):** An entry commits on **whichever quorum completes first**:
   * The **classic durable quorum** (a majority of voters have persisted it to disk), **OR**
   * A **held quorum**: a majority of **unsuspected** voters whose declared fates (including the leader's) span at least `fates.spanning` distinct failure domains (`spanning >= 2`) hold the entry in memory!
3. **Suspicion Feed Protection (Instant Degrade to Disk on Failure):** The moment `hyper-liveness` suspects *any* peer (including a wedged disk caught by flush proofs!), `RawNode::suspect_held(peer)` immediately strips that peer from held quorums. When failures strike, Amphora **automatically falls back to durable disk commits** — zero manual intervention!
4. **Canonical Log-Recorded Fates (`__amphora_class`):** What if Node 1 thinks Node 2 is in Fate B, while Node 3 was misconfigured to think Node 2 is in Fate A? Two leaders would use two incompatible quorum systems! Amphora prevents this structurally: the group's durability class and fate map are written into the **Raft log itself** (`__amphora_class`). Until every member's fate is committed in the log, held commits remain gated off; any node opening with a contradictory fate map is **immediately fenced** (`Refusal::Invalid`). A single-node laptop or a cluster whose voters span `< 2` fates **refuses** `Durability::Replicated` at open time (fail-closed!).

| Failure Event (3 Voters: Fate A, Fate B, Fate C; `spanning = 2`) | `Durability::Persisted` | `Durability::Replicated(spanning = 2)` |
|---|---|---|
| **Any 1 follower crashes or loses power** | 0 acknowledged writes lost | **0 acknowledged writes lost** (another fate holds it in RAM or disk) |
| **Leader crashes abruptly** | 0 acknowledged writes lost | **0 acknowledged writes lost** (other holder is in a distinct fate; Raft Leader Completeness elects a holder) |
| **Entire rack / power feed / Fate A dies at once** | 0 acknowledged writes lost | **0 acknowledged writes lost** (every held commit spanned $\ge 2$ distinct fates!) |
| **Simultaneous power loss across ALL fates at once** | 0 acknowledged writes lost | Writes acknowledged *past* all replicas' last background flush can be lost (bounded by background flush lag; explicitly documented in the class contract!) |

### 6.2 The Leader's Quorum Patience (`database/patience.rs` & `hyper-durable/patience.rs`)

During 30-minute stress tests on heavily loaded Linux (`btrfs`) and Windows (`NTFS`) hosts (`docs/research/owner-stalls.md`), we caught a major Raft liveness bug: when followers' disks hit multi-hundred-millisecond `fsync` stalls, a leader using fixed-tick `check-quorum` thought it had lost its quorum and **stepped down 45 to 63 times in 30 minutes** (triggering over 300 term changes!).

**How Quorum Patience fixes this:**
* Every leader measures the actual response-gap distribution of its configured voters (`database/patience.rs`) and its unpersisted log backlog growth rate (`hyper-durable/patience.rs`), passing the learned bound to `hyper_raft::Raft::set_quorum_patience`.
* A peer marked **suspected** by `hyper-liveness` is *excluded* from stretching patience (`Unmeasured::Suspected`), so a genuinely dead peer never delays step-down.
* In head-to-head A/B runs on the exact same loaded hardware, Quorum Patience cut spurious leader step-downs from **43–63 down to 5–8** and term changes from **307 down to 25** — while still stepping down cleanly within its patience bound whenever a leader is genuinely partitioned!

### 6.3 Defeating Follower Write Starvation (Read Sets + Kung-Robinson / MOCC Write Slots)

When a client submits a write to a **follower**, the follower must run a `ReadIndex` barrier, prepare its transaction on that base revision, and forward the prepared entry to the leader. Meanwhile, the leader can execute local writes with zero network round trips. Under exact-base optimistic validation (`base_index == point.index`), every leader write invalidates the follower's base — starving the follower through **64 to 256 consecutive retries** until timeout (`docs/research/follower-write-starvation.md`).

Amphora solves this in two clean layers:
1. **Read-Set Validation (`crates/amphora/src/replication/readsets.rs`):** Entries record what they read alongside what they wrote; if intervening commits touched disjoint keys/pages, the follower's write commits directly without conflict.
2. **The Write Slot (`database/slot.rs`, Kung-Robinson / MOCC fallback):** When a follower's write *is* refused due to a stale base, the leader queues that follower. The moment the follower's **next retry barrier** arrives (never before — so a caller that walks away never holds the leader!), the leader briefly pauses its own local appends for a **learned slot window** (derived from measured barrier-to-forward latency, never a picked constant) so the follower's retry lands cleanly. If the follower's next barrier turns out to be a read or aborted write, it sends a zero-wire-change release signal ending the slot immediately. In release A/B benchmarks, this lifted follower promotion success from **0/5 (64–256 retries, timeouts) to 5/5 (0 unknown outcomes)**.

### 6.4 Linearizable Reads, Closed Timestamps & Read-Your-Writes (`SessionToken`)

Consensus reads come in three explicit consistency tiers so applications never pay for stronger coordination than they need:

1. **Linearizable Leader Read (`ReadIndex` + `ReadRounds`):** The leader confirms it is still leader via one lightweight quorum heartbeat round and serves the read once `applied_index >= read_index`. Concurrent reads arriving in the same window are **batched into one single heartbeat round** (`ReadRounds`), costing 0 WAL writes!
2. **Zero-Leader-RTT Follower Read at Closed Timestamp (`replication/closed.rs`):** Following CockroachDB & Spanner's safe-time principle, the leader periodically advances and broadcasts a **closed timestamp** $T_{\text{closed}}$ — a promise that it will never accept any new write with timestamp $\le T_{\text{closed}}$. Any follower whose applied state has reached $T_{\text{closed}}$ serves consistent snapshot reads **locally with zero network hops**!
3. **Causal Read-Your-Writes (`SessionToken` / `query_session`):** Every write returns a lightweight `SessionToken` carrying the committed `(group_epoch, commit_index)`. Passing that token to a read on *any* follower causes the follower to wait (event-driven, zero polling) only until its local applied index catches up to `token.commit_index` — giving users strict Read-Your-Writes on followers without hitting the leader!

### 6.5 The Replicated Application Floor (`replication/floor.rs`)

Rolling upgrades are a notorious corruption vector: if Node 1 upgrades to v2 and starts writing a v2 schema/entry format while Node 3 is still on v1 (or an operator accidentally joins an old v1 binary), Node 3 crashes or misinterprets the log. CockroachDB's own upgrade RFC (#24670) left an out-of-band joiner race open.

Amphora closes that race completely:
* Every member declares its `Application { name, version }` capability in the group.
* Raising the cluster's version **floor** executes as an **exact-base replicated transaction inside the Raft log itself**, reading every member's proven capability in the exact same transaction. If any membership change committed concurrently, the stale-base rule automatically aborts the bump!
* Once committed, the floor **only moves monotonically upward**. Any stale binary attempting to join or write below the floor is refused cleanly before touching state.

---

## 7. Scaling Beyond One Raft Group: Resharding, Regions, Parallel Commits, Detock & Pluggable Loglets

A single Raft group scales vertically to hundreds of thousands of writes/sec on one leader, but a single log cannot hold petabytes or keep local latency low across 5 continents. Amphora scales horizontally via **Multi-Raft** — thousands to a million independent Raft groups coordinated without a central bottleneck.

```mermaid
flowchart TB
    Client["Client / SQL / Records / Agent SDK"]

    subgraph Routing ["Zero-Bottleneck Routing & Placement"]
        Dir["Directory (FNV-1a + fmix64 Spans)\nEvery key in exactly 1 group"]
        Reg["Regional Placement\nRule::Home (Data Sovereignty) | Rule::Global"]
        Reshard["Fenced Resharding Driver\nBegin -> Copy -> Catch-up -> Cutover(Holding) -> Flip -> End"]
    end

    subgraph XGroup ["Cross-Group Distributed Transactions (crates/amphora/src/xgroup)"]
        Adj["Adjudicator Parallel Commits\n1-RTT Staging + Wound-Wait + O(1) Anchor Recovery"]
        Detock["Detock Deterministic Engine\nOpportunistic HLC + Flat Iterative Tarjan SCC"]
    end

    subgraph VLog ["Pluggable VirtualLog Loglets (Delos Architecture)"]
        direction LR
        RaftLog["HyperRaftLoglet\n(Strict Raft + Lifeguard + Fates)"]
        LazyLog["LazyOrderLoglet (LazyLog)\n(Decoupled Unordered Ingest\n+ Drain-Bounded Auto-Seal)"]
        FastLog["FastPathLoglet (Autobahn / Accord)\n(Blip-Immune Dissemination\n+ 1-RTT Leaderless Fast Path)"]
    end

    Client --> Routing
    Routing --> XGroup
    XGroup --> VLog
    Reshard -.->|"Holding Fence Entry in Raft Log"| RaftLog
```

### 7.1 Automatic Fenced Resharding (`crates/amphora/src/reshard/`)

Nobody ever manually chooses shard counts or split keys in Amphora. A database starts as one group covering `[0, u64::MAX]`, hashed via `FNV-1a + MurmurHash3 fmix64` (eliminating monotonic timestamp hot-spotting).

**Splits, Merges, and Moves are all one unified state machine** (transferring hash span $S$ from Group A to Group B):

1. **`Begin`:** Directory records intent; Group B begins copying $S$ from Group A in batches, stamping each copied row with Group A's log position $P_i$ (Vitess VReplication model).
2. **`Catch-up`:** Group B replays Group A's log forward from $P_1$, applying only changes newer than each row's stamp — no tombstones required, live traffic continues uninterrupted!
3. **`Cutover` (The Brief Holding Fence):** Group A commits a **`Mutation::Holding`** fence entry into its own Raft log. From that exact log position onward, Group A refuses both reads and writes for span $S$ (p99 cutover pause target $\le 250\text{ ms}$ on a 10 GB partition).
4. **`Flip` (The Single Atomic Commit Point):** Once Group B finishes replaying up to the fence position, the Directory executes `Flip`. Before `Flip`, any crash can `Abort` cleanly with zero state moved; after `Flip`, recovery only drives forward to `End` and sweeps garbage rows.

**Why a stale router can NEVER cause split-brain:** Every Raft group keeps its own authoritative `Holding` record *inside its own Raft log*. A group never trusts a client's or router's cached directory — if a stale router sends a write or read to Group A after `Cutover`, Group A rejects it outright!

### 7.2 Regional Placement (`crates/amphora/src/regions/`)

* **`Rule::Home(region)`:** Pins a tenant/row's home Raft group inside its home region for single-region commit latency and strict data sovereignty (CockroachDB `REGIONAL BY ROW` semantics).
* **`Rule::Global`:** Replicates hot read-mostly tables across all regions with quorum voters placed across regions so the cluster survives an entire **region outage** automatically; locality-optimized routing always tries the caller's local region first.

### 7.3 Cross-Group Transactions: Adjudicator Parallel Commits & Detock

When a single SQL or Records transaction spans multiple Raft groups:

#### Interactive Transactions: Adjudicator Parallel Commits (`xgroup/adjudicator_2pc.rs`)
Classic Two-Phase Commit (2PC) requires **2 full consensus round trips** before acknowledging the client (`Prepare` across participants → `Commit` at coordinator). Amphora implements CockroachDB's **Parallel Commits** with three critical hardening upgrades:

1. **1-RTT Client Acknowledgement (`AnchorRecord::Staging`):** On commit, the coordinator writes the `Staging` record to the transaction's **anchor group** (listing all participants and `in_flight` writes) *in parallel* with the final participant write intents. Once every participant confirms its intent and the anchor confirms `Staging`, the transaction is **atomically committed** — the client gets `OK` after **1 round trip** while the explicit `Committed` cleanup runs asynchronously off the critical path!
2. **Wound-Wait Deadlock Freedom (Rosenkrantz et al., TODS 1978):** Older transactions wound (abort) younger ones holding conflicting intents; younger ones wait for older ones. A retried transaction **keeps its original priority**, so it ages into the oldest transaction and can **never starve** or deadlock!
3. **O(1) Anchor Recovery (Scales to 1,000,000 Groups):** Every write intent carries a self-describing `IntentHeader { txn_id, anchor_group, coordinator_epoch, commit_hlc_min }`. If a coordinator crashes mid-commit, any reader or recovering coordinator who encounters a dangling intent queries **only that intent's single `anchor_group`** — never scanning the cluster! Recovery cost is strictly $O(\text{in-flight txns})$, completely independent of cluster size. Resolved records are safely reclaimed via **Presumed Abort** (Mohan et al., TODS 1986).

#### Deterministic Multi-Region Transactions: Detock (`xgroup/detock_scc.rs`)
For predictable multi-region workloads (stored procedures, agent workflows, batch transfers) where interactive 2PC cross-ocean round trips hurt, Amphora supports **Detock-style deterministic ordering**:
* Regional sequencers stamp batches with **Opportunistic HLC** (eliminating cross-region lock negotiation).
* Cross-region dependency cycles are resolved deterministically across every replica using a **flat, non-recursive iterative Tarjan Strongly Connected Components (SCC)** algorithm (strictly obeying Amphora's zero-runtime-recursion rule — zero stack overflow risk on huge dependency graphs!).
* If a remote region goes dark, a learned straggler deadline fences the unreachable region and returns a clean `DetockError::Unavailable { regions }` instead of hanging unaffected regions.

### 7.4 Pluggable `VirtualLog` Loglets (Delos Architecture)

Because Amphora decouples its database state machine from the underlying consensus log via the Delos-style `VirtualLog` trait (`VirtualLogChain` supports live, linearizable `seal_for_reconfig` hot-swaps between loglets!), operators can run specialized loglets per workload class without changing a single line of SQL or storage code:

1. **`HyperRaftLoglet` (Default):** Strictly ordered Raft with Lifeguard + NFD-E, Fate-Aware Fast Ack, and Quorum Patience. Best all-around engine for general OLTP, SQLite, PostgreSQL, and Records.
2. **`LazyOrderLoglet` (`replication/lazy_log.rs` — LazyLog, SOSP 2024):** Decouples **durability** from **global ordering** for write-heavy telemetry, audit ingestion, and append streams. Writes land durably on independent shard quorums without touching a global ordering lock; strict linearizable total order is materialized lazily on first read past `ordered_frontier`, on cross-shard key conflict, or via a **drain-rate-bounded auto-seal** (`min(memory_budget, measured_seal_bps × target_seal_ns)`) that prevents reader tail-latency cliffs!
3. **`FastPathLoglet` (`replication/fast_path_log.rs` — Autobahn, SOSP 2024 + Accord CEP-15 + Nezha, VLDB 2023):** Separates parallel asynchronous data dissemination lanes from consensus ordering so transient 100–150 ms packet-drop blips to a minority replica cause **zero leader elections and zero commit stalls**, while unconflicted geo-distributed writes from *any* healthy region commit in **1 RTT** via `BoundedClock` (`ClockBound`/HLC uncertainty bounds), seamlessly falling back to 2-RTT `Accept` conflict resolution only when concurrent conflicting keys collide.

---

## 8. Five Worked Distributed Protocol Traces (Concrete Numbers & Timelines)

Abstract protocol descriptions hide the real edge cases. Walk through these five concrete, step-by-step traces with real numbers to see *exactly* how Amphora's distributed invariants hold under fire.

---

### Trace A: The Raft Figure-8 Commit Trap — And How Current-Term No-Op Rescues It

5 voters `{S1, S2, S3, S4, S5}` (quorum = 3):

```text
Step 1 (Term 2): S1 leads, appends X at (idx=2, term=2), replicates only to S2, crashes.
  S1: [1:t1] [2:t2 X]
  S2: [1:t1] [2:t2 X]
  S3: [1:t1]
  S4: [1:t1]
  S5: [1:t1]

Step 2 (Term 3): S5 wins election from {S3, S4, S5}, appends Y at (idx=2, term=3) locally, crashes.
  S5: [1:t1] [2:t3 Y]

Step 3 (Term 4): S1 recovers, wins election from {S1, S2, S3, S4} (all have term <= 2),
                 replicates old entry (idx=2, term=2 X) to S3!
  S1: [1:t1] [2:t2 X]   <-- X is now on 3 of 5 servers {S1, S2, S3}!
  S2: [1:t1] [2:t2 X]       BUG IF S1 COMMITS X HERE: S5 (last_term=3 > 2) can STILL win
  S3: [1:t1] [2:t2 X]       Term 5 from {S2, S3, S4, S5} and OVERWRITE X with Y!
  S4: [1:t1]
  S5: [1:t1] [2:t3 Y]

Step 4 (Amphora hyper-raft Safety Rule):
  S1 NEVER commits idx=2 by counting copies of term 2!
  Instead, S1 appends a Term 4 no-op at (idx=3, term=4) and replicates it to {S1, S2, S3}:
  S1: [1:t1] [2:t2 X] [3:t4 NOOP]
  S2: [1:t1] [2:t2 X] [3:t4 NOOP]
  S3: [1:t1] [2:t2 X] [3:t4 NOOP]
  Now S1 commits idx=3 (term 4) -> Log Matching IRREVERSIBLY commits idx=2 (X) too!
  If S5 wakes up and runs in Term 5, {S1, S2, S3} all have last_term=4 > S5's 3 -> S5 CANNOT WIN!
```

---

### Trace B: Lifeguard `OwnProof` + Flush Proofs (Shared-SAN Brownout vs. Single Wedged NVMe)

3-node cluster `{A, B, C}` on LAN (`η = 50 ms`, NFD-E margin `α = 85 ms`, freshness horizon `τ = 135 ms`):

| Scenario | Timeline | What Happens Inside `hyper-liveness` | Outcome |
|---|---|---|---|
| **Case 1: Node B's local NVMe wedges at `t = 1000 ms` (process + TCP still alive!)** | `t = 1050 ms`: B's next heartbeat is due, but B's `durable_count` has not moved since `t = 1000 ms`. B requests `Output::flush` and **holds its heartbeat**.<br>`t = 1135 ms`: A's freshness point `τ_B` passes! A checks `OwnProof`: A's *own* disk flushed at `t = 1120 ms` (healthy!). | A emits **`Change::Suspected(B)`** at `t = 1135 ms` and calls `RawNode::suspect_held(B)`. C does the same. | Wedged Node B is stripped from held fast-ack quorums in **135 ms** (exact same bound as a hard crash!). Healthy `{A, C}` keep committing! |
| **Case 2: Shared cloud SAN freezes ALL 3 disks for `400 ms` (`t = 1000..1400 ms`)** | `t = 1050 ms`: A, B, and C all hold their flush-proven heartbeats.<br>`t = 1135 ms`: A's freshness points `τ_B` and `τ_C` pass! A checks `OwnProof`: **A's own flush proof has been waiting since `t = 1050 ms`!** | **Storage-level Lifeguard (`Local::held`) returns `Held::Waiting`** — A refuses to suspect B or C while its own disk is stalled! B and C do the same.<br>`t = 1400 ms`: SAN clears, all 3 disks flush, heartbeats resume! | **0 false suspicions, 0 unnecessary leader elections, 0 `QuorumGuard` churn!** |

---

### Trace C: Late Homework Protocol (`RoundBudget::derive` + Hyperscale AD-26)

Compare a **near LAN group** (`heartbeat = 100 ms`, measured path `tail = 10 ms`, election ceiling `= 1,100 ms`) against a **cross-ocean WAN group** (`heartbeat = 100 ms`, measured `tail = 1,300 ms`, ceiling `= 5,000 ms`), with `lookahead = 3/4` and `stall_periods = 2`:

1. **Near LAN Group (`RoundBudget::derive`):**
   * `deadline_ns = max(100, 10) = 100 ms` · `extension_ns = 100 ms` · `max_extensions = (1100 - 100)/100 = 10` · `stall_window = 200 ms` · `max_deadline = 1,100 ms`.
   * *Round begins at `t = 0`:* Reply #1 arrives at `t = 60 ms` (`ProgressWitness` advances `0 → 1`). At `lookahead = 75 ms`, `75 - 60 = 15 ms < 200 ms` (`is_progressing == true`) → **`Verdict::Extend { deadline: 200 ms }`**. Reply #2 arrives at `t = 110 ms` → quorum met!
2. **Cross-Ocean WAN Group (`RoundBudget::derive`):**
   * `deadline_ns = max(100, 1300) = 1,300 ms` · `stall_window = 1,300 ms` · `max_extensions = 37` · `max_deadline = 5,000 ms`.
   * *Round begins at `t = 0`:* At `t = 975 ms` (3/4 of 1,300 ms), **nothing has arrived yet** (`has_advanced == false`). Because nothing arrived yet, `DeadlineExtender::judgement_ns` waits the **full `1,300 ms` tail deadline** (never killing an in-flight WAN packet at 75%!). Replies arrive at `t = 1,150 ms` → quorum met cleanly!
   * *Dead-peer variant:* Suppose Reply #1 arrived at `t = 200 ms`, then Peers 2 & 3 stay completely silent. At `t = 1,500 ms` (`1500 - 200 = 1300 ms >= stall_window`), `is_progressing == false` → **`Verdict::Expire` immediately**, saving **3,500 ms** instead of waiting for the 5,000 ms ceiling!
3. **Hyperscale AD-26 Geometric Grant Convergence (Long-Running Workflows, `base = 30 s`, `min = 1 s`, `max = 5`):**
   * Ext #1 (`progress 0.0 → 0.3`): `+30.0 s` (cum `30.0 s`)
   * Ext #2 (`0.3 → 0.6`): `+15.0 s` (cum `45.0 s`)
   * Ext #3 (`0.6 → 0.8`): `+7.5 s` (cum `52.5 s`)
   * Ext #4 (`0.8 → 0.8` — **NO PROGRESS!**): **DENIED immediately (`NO_ADVANCEMENT`)!**

---

### Trace D: Adjudicator Parallel Commits (`Staging`) + Coordinator Crash + $O(1)$ Anchor Recovery

Transaction `T = 0xAA01` (priority `begun = 500`) writes `k1` in **Group 7** (Anchor Group) and `k2` in **Group 942,108** (out of 1,000,000 groups!):

1. **1-RTT Parallel Commit:** Coordinator sends two RPCs **in parallel** at `t = 0`:
   * To **Group 942,108**: `WriteIntent(key=k2, seq=1, IntentHeader { txn_id: 0xAA01, anchor_group: 7, ... })`.
   * To **Group 7 (Anchor)**: `Stage(AnchorRecord::Staging { participants: [7, 942108], in_flight: [(942108, k2, seq=1)] })`.
2. Both groups commit their Raft entries in **1 RTT** (`t = 1.8 ms`). Coordinator immediately replies **`OK`** to the client!
3. **Coordinator Crashes Before Async Cleanup!** The coordinator dies before sending `CommitIntent` to Group 942,108 or flipping Group 7's record from `Staging` to `Committed`.
4. **O(1) Self-Healing on Next Read (Zero 1M-Group Scan!):**
   * 10 ms later, Reader `R` reads `k2` in Group 942,108 and hits `T`'s dangling write intent.
   * `R` reads `intent.header.anchor_group` (`= 7`) and queries **ONLY Group 7** (1 RPC!).
   * Group 7 sees `AnchorRecord::Staging`, checks whether in-flight write `(942108, k2, seq=1)` landed (it did!), flips Group 7 to `AnchorRecord::Committed(ts)`, resolves `k2`'s intent to committed, and returns the exact committed value to `R`!
   * *Alternate crash:* If the coordinator died *before* `k2` landed in Group 942,108, Group 7's `QueryIntent` finds `k2` missing, flips Group 7 to `AnchorRecord::Aborted`, and prevents `k2` from ever landing (`PreventAt`) — **100% atomic with $O(1)$ recovery cost regardless of having 1,000,000 groups!**

---

### Trace E: Detock Cross-Region Cycle Resolution via Flat Iterative Tarjan SCC (0 Aborts!)

Two one-shot transactions span **US (`Region 0`)** and **EU (`Region 1`)**, with learned one-way delay `OWD = 45 ms`:
* `T1` (`txn_id = 101`, originates in **US** at `t = 1000 ms`, stamped opportunistic HLC `ts = 1045 ms`): writes `us_acct` and `eu_acct`.
* `T2` (`txn_id = 102`, originates in **EU** at `t = 1002 ms`, stamped opportunistic HLC `ts = 1047 ms`): writes `eu_acct` and `us_acct`.

Due to a 20 ms transatlantic jitter spike:
* **US regional log** orders `us_acct` as **`T1 → T2`** (adding dependency edge `T1 → T2`).
* **EU regional log** orders `eu_acct` as **`T2 → T1`** (adding dependency edge `T2 → T1`).

In 2PC, `T1` and `T2` deadlock across the Atlantic and at least one aborts (paying 2+ extra WAN RTTs!). In Amphora's **`xgroup/detock_scc.rs`**:
1. Every region receives both US and EU log pieces and builds the **exact same deterministic dependency graph**: cycle `{T1 ↔ T2}`.
2. Every region runs **flat, non-recursive iterative Tarjan SCC** (`DetockError::OutOfStep` scratch invariant verified at every pop), collapsing `{T1, T2}` into one Strongly Connected Component.
3. Every region deterministically sorts nodes inside the SCC by canonical tuple **`(ts, origin_region, txn_id)`**:
   * `T1 = (1045, 0, 101) < T2 = (1047, 1, 102)` → **Both US and EU execute `T1` then `T2`!**
4. **Result:** Exact serializability across continents with **0 aborts, 0 deadlocks, and 0 extra WAN round trips!**

---

## 9. Failure Mode Encyclopedia & Operator Runbooks

### 9.1 Complete Failure Mode Matrix

| Failure Scenario | What Amphora Does Automatically | Safety Invariant Preserved | Client Experience | Operator Action Required |
|---|---|---|---|---|
| **Single follower crash / reboot** | Remaining majority continues committing uninterrupted; `hyper-liveness` detects silence within $E(D)+\alpha+\eta$ and strips follower from held quorums; on restart, follower's incremented `run` fires `Change::Restarted` and catches up via incremental log or snapshot | 0 acknowledged writes lost; Raft Log Matching repairs any uncommitted tail | Zero downtime; possible brief p99 bump only if `Replicated` falls back to disk flush on 3-node cluster | None for transient reboot; replace node via `AddLearner` → `Promote` → `Remove` if hardware is permanently dead |
| **Leader crash (clean or hard power-off)** | `hyper-liveness` detects silence (or `Change::Stopped` immediately on graceful shutdown); followers spread election over optimal span $W$; highest-priority up-to-date voter wins and commits term no-op | Leader Completeness guarantees every committed entry (disk or multi-fate held) exists on the new leader | In-flight writes on dead leader receive `UnknownOutcome` or `NotLeader`; new writes succeed on new leader after detection + $T_E(W)$ | None (automatic); monitor `FlappingStatus` if repeated crashes indicate bad hardware |
| **Minority network partition (1 of 3 or 2 of 5 isolated)** | Majority side keeps committing; isolated leader steps down via `Check-Quorum` + Quorum Patience; isolated followers fail **Pre-Vote** and never inflate cluster terms; when healed, minority rejoins silently with **zero election disruption** | Zero split-brain; zero stale reads on isolated leader once `Check-Quorum` expires | Clients talking to minority get `NotLeader`/`Unavailable` and reroute to majority | Fix network link; `QuorumGuard` prevents automated eviction if systemic suspects spike |
| **Asymmetric partition (A→B drops, B→A works)** | `hyper-liveness` detects broken directional proof & marks link suspected; `hyper-raft` routes around or transfers leadership to fully connected voter via `quorum_priority` | Zero split-brain; broken link excluded from held quorums | Brief failover if asymmetric drop isolates leader | Inspect switch/firewall/NIC drops; verify mTLS peer logs |
| **Grey failure: wedged SSD / hung filesystem** | Sender cannot advance durable flush count → `hyper-liveness` **holds heartbeats** → peers suspect node within NFD-E bound & drop it from held quorums; in `set_disk_apart` mode, `DiskSlow` triggers clean leadership handoff | Wedged disk can never trap fast quorums or poison healthy replicas | Automatic failover off wedged node | Replace failing NVMe/SSD; check `dmesg` / SMART / filesystem health |
| **Shared-storage / SAN brownout** | Every node sees its *own* flush proof stalled (`OwnProof`) → **storage-level Lifeguard suspends peer suspicion** until local disk clears → no mutual false-election storm! | No spurious leader thrashing or automated eviction cascade | Latency rises during storage stall, then recovers cleanly with same leader | Fix underlying storage/SAN latency |
| **Host CPU / GC / hypervisor freeze** | Kernel NIC timestamps (`PlaneSocket`) protect remote peers from false blame; local `ElectionTimer` counts periods & `G` widens bounds; `Late Homework` extends progressing rounds | Zero false-positive suspicion storms from a single overloaded host | Degraded latency on frozen host; unaffected peers stay stable | Investigate noisy neighbors, cgroups CPU throttling, or swap pressure |
| **Correlated single-fate outage (entire rack / PDU / AZ dies)** | In `Persisted` or `Replicated(spanning >= 2)` across 3+ fates, surviving 2+ fates form a quorum and hold 100% of acknowledged writes | **0 acknowledged writes lost** (every held commit spanned $\ge 2$ distinct fates!) | Brief leader failover if leader lived in failed rack/AZ; full read/write continuity on survivors | Restore failed rack/AZ; `QuorumGuard` blocks even-quorum shrinks while waiting |
| **Coordinator crash mid-cross-group commit** | Next reader hitting a dangling intent reads `IntentHeader.anchor_group`, queries that single anchor in $O(1)$, and completes (`Committed`) or rolls back (`Aborted`) via Presumed Abort | Atomic all-or-nothing across all participating groups; zero leaked locks | Client on crashed coordinator receives `UnknownOutcome`; other clients resolve intents transparently | None (automatic $O(1)$ self-healing) |
| **Reshard driver crash mid-split/merge/move** | Before `Flip`: operation safely aborts and Group B garbage-sweeps partial copy. After `Flip`: next driver completes `End` monotonically; Group A's durable `Holding` fence blocks stale routers throughout | Every hash key belongs to **exactly 1 group** at every single instant (0 lost writes over 1,000+ simulated ops) | Brief `Holding` fence retry during cutover ($\le 250\text{ ms}$ target) | None (idempotent state machine recovery) |
| **Sudden power cut / torn 512-byte sector write** | `hyper-log` W3D-3b ordered barriers (`F_BARRIERFSYNC` + `F_FULLFSYNC` / FUA) ensure `confirm S` can never outrun `frame S`; torn tail is truncated cleanly on recovery; post-ack bit-flip surfaces `Record::Uncertain` (AGL+18 §3.3.3) | Verified across 10,000-seed power-cut nemesis (`AMPHORA_POWER_SEEDS`) + barrier-ordered crash model | Node recovers cleanly from durable prefix on restart | Inspect hardware if `Record::Uncertain` signals silent media corruption (bit-rot) |
| **Simultaneous power loss across ALL fates at once** | `Persisted`: 0 loss. `Replicated`: every replica recovers to its last durable Raft log prefix; unpersisted RAM-only held tail is safely truncated consistently across the group | Consistent database state (no corruption, no partial transactions) | Unpersisted RAM tail under `Replicated` class is rolled back cleanly | Use `Durability::Persisted` whenever simultaneous global power loss is in your threat model |

---

### 9.2 Operator Design Rules & Production Runbooks

#### Rule 1: Designing Your Cluster & Fate Topology
* **Minimum HA cluster:** **3 voters across 3 independent fates** (3 distinct physical hosts, racks, or Availability Zones).
* **Zero-downtime maintenance + 1 simultaneous unplanned failure:** **5 voters across 5 (or at least 3) independent fates**.
* **Multi-region survival (surviving a full region outage):** **5 or 7 voters across 3+ regions** (e.g., `2 + 2 + 1` across 3 regions for 5 voters, or `2 + 2 + 2 + 1` across 4 regions).
* **Never lie about Fates:** If you put 3 VMs on the same physical hypervisor and assign them fates `1, 2, 3`, a single host PSU crash destroys all 3 simultaneously — violating `Durability::Replicated`'s contract. If nodes share hardware/power, **assign them the same `fate` ID** (or keep the default `Durability::Persisted`). Amphora will automatically fail closed if your voters span fewer than `spanning` distinct fates.
* **Never enable automated eviction without `QuorumPolicy::strict()`:** Always keep `forbid_even_quorum_shrink = true` and `eviction_guard = true` so a network partition can never trick automation into shrinking a `3`-node cluster into a `2`-node cliff.

#### Rule 2: Planned Maintenance & Rolling Upgrades (Zero Downtime)
1. **Drain & Transfer Leadership First:** Before rebooting or patching a leader node, trigger a clean leadership handoff (`ReplicaHandle::transfer` / `amphora member`). The leader stops admitting new client writes, ensures the target follower's log is 100% caught up, and sends `TimeoutNow` — completing failover in **1 RTT (~1 ms on LAN)** instead of waiting for a failure-detection timeout!
2. **Stop Gracefully (`SIGTERM`):** A graceful shutdown broadcasts `Change::Stopped` over `hyper-liveness` and drains in-flight requests cleanly via `Lifecycle` (switching `/readyz` to `503 Service Unavailable` immediately so load balancers shift traffic away before the socket closes).
3. **Rolling Upgrade Order:** Upgrade all followers one by one → transfer leadership to an upgraded follower → upgrade the former leader → **only after all members report the new binary capability**, execute the atomic replicated **Application Floor** bump (`replication/floor.rs`). Never bump the floor prematurely: floors are strictly monotonic and cannot be downgraded.

#### Rule 3: Replacing a Permanently Dead Node Safely
Never remove a dead node from a 3-node cluster first (`3 → 2` even cliff!). Always **add before removing**:
1. Provision the replacement node with a **new, never-reused `node_id`** (and declare its `fate` in the group's compatible class update if using `Durability::Replicated`).
2. `MemberChange::AddLearner(new_id)` — wait for `catch_up` (snapshot + log tail) to complete while production stays completely unaffected.
3. `MemberChange::Promote(new_id)` (cluster is now 4 voters; dead node is still 1 of 4, 3 healthy voters remain!).
4. `MemberChange::Remove(dead_id)` (cluster returns cleanly to 3 healthy voters across 3 fates!).

#### Rule 4: Handling `UnknownOutcome` in Client Applications
Consensus theory (Ongaro §6.3) proves that if a network connection drops *after* a client sends a commit and *before* the reply arrives, the database genuinely committed or didn't commit — and **no protocol can prevent that ambiguity without client cooperation**.
* Amphora **never** silently replays an evaluated transaction behind your back (which could double-charge an account!). Instead, it returns the explicit, typed error **`UnknownOutcome`** (SQLSTATE `08007`, `FfiErrorKind::UnknownOutcome`).
* **Operator & Developer Rule:** Every non-idempotent write MUST carry an application-generated **idempotency key** (e.g., `INSERT INTO idempotency_keys(key) VALUES ($1)` inside the same transaction, or a `Cond::Absent` check in `Records`). On `UnknownOutcome`, query for the idempotency key first before retrying!

#### Rule 5: Continuous Fire Drills & Deterministic Verification
Never trust an untested failover path. Amphora ships with built-in verification and production fire-drill tooling:
* **Simulated Deterministic Nemesis:** Run `hyper-sim` and Amphora's seeded suites (`AMPHORA_POWER_SEEDS=0:10000`, `AMPHORA_RESHARD_SEEDS`, `xgroup_lan elle --seeds 10000`) to test power cuts, torn sectors, partitions, coordinator crashes, and Elle linearizability/serializability anomalies deterministically.
* **Live Staging Fire Drills (`amphora drill`):** Exercise real leader kills, artificial `LogDisk::Hung` / `LogDisk::Cut` disk stalls, and partition recovery while measuring exact loss counts (must be **0** for committed writes within fault tolerance) and failover tail latency (`p99.9`).

---

## Further Reading & Primary Sources

* **Raft:** Ongaro & Ousterhout, *"In Search of an Understandable Consensus Algorithm"*, USENIX ATC 2014; Ongaro, *"Consensus: Bridging Theory and Practice"*, Stanford PhD Dissertation, 2014.
* **Lifeguard:** Dadgar, Phillips & Currey, *"Lifeguard: Local Health Awareness for More Accurate Failure Detection"*, IEEE/IFIP DSN 2018.
* **NFD-E:** Chen, Toueg & Aguilera, *"On the Quality of Service of Failure Detectors"*, IEEE Transactions on Computers 51(5), 2002.
* **SAUCR & Fast Durability:** Alagappan et al., *"Fault-Tolerance, Fast and Slow: Exploiting Failure Asynchrony in Distributed Systems"*, USENIX OSDI 2018; Castiglia, Goldberg & Patterson, *"Fast Raft"*, ICDCS 2020.
* **Parallel Commits, Closed Timestamps & Store Liveness:** Taft et al., *"CockroachDB: The Resilient Geo-Distributed SQL Database"*, ACM SIGMOD 2020.
* **Write Slots & Wound-Wait:** Kung & Robinson, *"On Optimistic Methods for Concurrency Control"*, ACM TODS 1981; Rosenkrantz, Stearns & Lewis, *"System Level Concurrency Control for Distributed Database Systems"*, ACM TODS 1978.
* **LazyLog, Autobahn, Accord & Detock:** Cao et al., *"LazyLog"*, SOSP 2024; Giridharan et al., *"Autobahn"*, SOSP 2024; Apache Cassandra CEP-15 (*Accord*); Nguyen et al., *"Detock: High Throughput Robustness for Geo-Distributed Transactions"*, SIGMOD 2023.
* **Amphora Internal Specs & Research:** [`docs/design/replication.md`](design/replication.md) · [`docs/design/reshard.md`](design/reshard.md) · [`docs/design/xgroup.md`](design/xgroup.md) · [`docs/design/regions.md`](design/regions.md) · [`vendor/hyper-raft/crates/hyper-liveness/src/lib.rs`](../vendor/hyper-raft/crates/hyper-liveness/src/lib.rs) · [`vendor/hyper-raft/crates/hyper-timing/src/round.rs`](../vendor/hyper-raft/crates/hyper-timing/src/round.rs).
