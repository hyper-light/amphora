//! Deterministic `hyper-sim` VOPR fault-injection suite for `hyper-durable` / `hyper-raft` /
//! `hyper-log` hardening (W3):
//!
//! - 2 data voters + 1 `Witness` voter under simulated network delays, packet drops, and
//!   data-voter crashes elects a data-voter leader, survives 1 data-voter crash, commits &
//!   replicates through `Witness`, NEVER elects `Witness`, NEVER transfers leadership to
//!   `Witness`, and NEVER calls `StateMachine::apply` on `Witness`.
//! - `QuorumGuard` / `EvictionLimiter` freezes mass eviction during a simulated partition
//!   (`EvictionDecision::FrozenSystemic`), permits isolated single dead-voter replacement
//!   (`EvictionDecision::Allow`) subject to its GCRA rate budget (`EvictionDecision::FrozenBudget`),
//!   and `Config::forbid_even_quorum_shrink` + `QuorumGuard::check_plan` reject `3 -> 2` while
//!   allowing `3 -> 4 -> 3`.
//! - `FlappingDetector` detects rapid leader/term churn over a `FlappingConfig::from_election_span`
//!   window without ever delaying or blocking elections, and clears once the cluster stabilizes.
//! - D1 shared-WAL uncached tail double-read rescues transient tail read glitches without erasing
//!   valid data (while genuine torn tails are erased), and `Log::open_quarantining` strictly fails
//!   closed on mid-file outer frame-CRC corruption while quarantining a single group whose inner
//!   `entry_crc` failed inside a verified frame.
//!
//! Every scenario runs its first seed through `hyper_sim::twice` (`docs/sim.md` §3.9).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::cast_possible_truncation,
    clippy::cognitive_complexity,
    clippy::panic_in_result_fn,
    clippy::unwrap_in_result,
    missing_docs
)]

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Waker;
use std::time::Duration;

use hyper_block::block::BlockFile;
use hyper_block::buf::{AlignedBuf, Alignment};
use hyper_block::sim::SimFile;
use hyper_check::oracle::{ElectionSafety, StateMachineSafety, Terms};
use hyper_durable::{
    Disk, EvictionBudget, EvictionDecision, LogStore, Output, QuorumGuard, Replica, ReplicaError,
    Settings, ShrinkDecision, StateMachine, Unbounded,
};
use hyper_log::{
    Config as LogConfig, Entries as LogEntries, Entry as LogEntry, HardState as LogHardState, Log,
    LogError, QuarantinedGroup, Update as LogUpdate, Waits,
};
use hyper_raft::proto::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState, Message, Plan,
};
use hyper_raft::{Config, Elections, FlappingConfig, FlappingDetector, Limits, Stated, Timing};
use hyper_sim::net::{Net, NetLimits, Path, Ticket};
use hyper_sim::{
    Clock, Discipline, Fifo, Limits as SimLimits, NodeId, Record, SimError, Source, Step, StreamId,
    World, twice,
};
use support::{Kv, SimStore};

/// Nanoseconds in one millisecond (SI definition).
const MS: u64 = 1_000_000;
/// Step budget per simulated Raft run.
const MAX_STEPS: u64 = 50_000;
/// Block size matching standard 4 KiB NVMe / disk sectors (hyper-log format).
const BLOCK: usize = 4_096;
/// Persist-record area preceding segment 0 (`16 * BLOCK`, hyper-log layout).
const AREA: u64 = (16 * BLOCK) as u64;
/// Deterministic log identifier for D1 recovery tests.
const LOG_ID: u128 = 0x5733_4431_5349_4d5f_4c4f_4731;

type SimReplica = Replica<SimStore, Kv, Unbounded>;

fn waker() -> &'static Waker {
    Waker::noop()
}

fn raft_limits(members: usize) -> Limits {
    Limits::derive(Stated {
        message: 64 << 10,
        members,
        memory: 16 << 20,
        depth: 1,
    })
    .unwrap()
}

fn voters_conf(ids: &[u64]) -> ConfState {
    ConfState {
        voters: ids.to_vec(),
        ..ConfState::default()
    }
}

fn conf_change(kind: ConfChangeType, node_id: u64) -> ConfChangeV2 {
    ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: kind,
            node_id,
        }],
        context: Vec::new(),
    }
}

fn timing() -> Timing {
    Timing {
        span: Duration::from_millis(50),
        round: Duration::from_millis(20),
        election: Duration::from_millis(70),
    }
}

fn make_settings(id: u64, seed: u64, witness: bool, forbid_even_shrink: bool) -> Settings {
    Settings {
        core: Config {
            max_size_per_msg: 4_096,
            max_inflight_msgs: 16,
            max_committed_size_per_ready: 8_192,
            check_quorum: true,
            pre_vote: true,
            witness,
            forbid_even_quorum_shrink: forbid_even_shrink,
            seed: seed.wrapping_mul(31).wrapping_add(id),
            ..Config::new(id, raft_limits(5))
        },
        quiet: Duration::from_millis(50),
        elections: Elections::Suspicion,
        disk: Disk::Flushed,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ev {
    Arrive(Ticket),
    FlushDone(u64),
}

struct MemberNode {
    id: u64,
    is_witness: bool,
    up: bool,
    replica: Option<SimReplica>,
    saved_disk: Option<support::Disk>,
    saved_kv: Option<Kv>,
}

/// Deterministic `hyper-sim` Raft cluster over `World<Ev>` + `Net<Message>`.
struct RaftSim {
    world: World<Ev>,
    net: Net<Message>,
    fault_stream: StreamId,
    nodes: BTreeMap<u64, MemberNode>,
    /// Directed links `(from, to)` currently partitioned / dropped.
    drop_links: BTreeSet<(u64, u64)>,
    /// Random drop probability in percent (`0..=100`).
    drop_pct: u64,
    forbid_even_shrink: bool,
    seed: u64,
    election_oracle: ElectionSafety,
    machine_oracle: StateMachineSafety<Vec<u8>>,
    checked_applied: BTreeMap<u64, u64>,
    out: Output<(u64, Vec<u8>)>,
}

impl RaftSim {
    fn new(
        source: Source,
        ids: &[u64],
        witnesses: &[u64],
        forbid_even_shrink: bool,
        seed: u64,
    ) -> Self {
        let count = ids.len();
        let limits = SimLimits {
            events: 2_048,
            nodes: count + 2,
            streams: 32,
            steps: MAX_STEPS,
            trace_words: (MAX_STEPS * 4) as usize,
        };
        let mut world = World::new(source, Discipline::Ordered, limits).unwrap();
        for idx in 0..count {
            assert_eq!(world.node(Clock::default()).unwrap(), NodeId(idx as u32));
        }
        let fault_stream = world.stream("faults", &[seed]).unwrap();
        let mut net = Net::new(NetLimits {
            flows: (count + 2) * (count + 2),
            links: 0,
            nats: 0,
            link_messages: 0,
            messages: 2_048,
            bytes: 2_048 * 4_096,
        });
        net.set_path(Path::in_order(2 * MS, MS));

        let initial_conf = voters_conf(ids);
        let mut nodes = BTreeMap::new();
        for &id in ids {
            let is_witness = witnesses.contains(&id);
            let s = make_settings(id, seed, is_witness, forbid_even_shrink);
            let mut replica = Replica::open(
                &s,
                SimStore::new(4),
                Kv::new(initial_conf.clone(), false),
                Unbounded,
            )
            .unwrap();
            replica.set_timing(timing()).unwrap();
            for &w in witnesses {
                if w != id {
                    replica.set_peer_witness(w, true).unwrap();
                }
            }
            nodes.insert(
                id,
                MemberNode {
                    id,
                    is_witness,
                    up: true,
                    replica: Some(replica),
                    saved_disk: None,
                    saved_kv: None,
                },
            );
        }

        Self {
            world,
            net,
            fault_stream,
            nodes,
            drop_links: BTreeSet::new(),
            drop_pct: 0,
            forbid_even_shrink,
            seed,
            election_oracle: ElectionSafety::new(1_024),
            machine_oracle: StateMachineSafety::new(Terms::Compared, 1_024),
            checked_applied: BTreeMap::new(),
            out: Output::default(),
        }
    }

    fn add_learner_node(&mut self, id: u64, initial_voters: &[u64]) {
        self.world.node(Clock::default()).unwrap();
        let s = make_settings(id, self.seed, false, self.forbid_even_shrink);
        let mut replica = Replica::open(
            &s,
            SimStore::new(4),
            Kv::new(voters_conf(initial_voters), false),
            Unbounded,
        )
        .unwrap();
        replica.set_timing(timing()).unwrap();
        self.nodes.insert(
            id,
            MemberNode {
                id,
                is_witness: false,
                up: true,
                replica: Some(replica),
                saved_disk: None,
                saved_kv: None,
            },
        );
    }

    fn node_idx(&self, id: u64) -> NodeId {
        let pos = self
            .nodes
            .keys()
            .position(|&k| k == id)
            .expect("known member id");
        NodeId(u32::try_from(pos).unwrap())
    }

    fn now(&self) -> u64 {
        self.world.monotonic(NodeId(0)).unwrap()
    }

    fn drive_member(&mut self, id: u64) {
        let now = self.now();
        let node_id = self.node_idx(id);
        let mut messages = Vec::new();
        let has_writes;
        let mut wake_at;
        let mut check_leader = None;
        let mut newly_applied = Vec::new();
        let is_witness;

        {
            let member = self.nodes.get_mut(&id).unwrap();
            is_witness = member.is_witness;
            if !member.up {
                return;
            }
            let Some(replica) = member.replica.as_mut() else {
                return;
            };
            loop {
                self.out.clear();
                let driven = replica.drive(now, waker(), &mut self.out).unwrap();
                messages.append(&mut self.out.messages);
                wake_at = driven.wake;
                if !driven.more {
                    break;
                }
            }
            has_writes = replica.log().pending() > 0;
            if replica.is_leader() {
                check_leader = Some((replica.term(), id));
            }
            if is_witness {
                assert!(
                    replica.machine().now.entries.is_empty(),
                    "witness {id} must NEVER invoke StateMachine::apply"
                );
            } else {
                let last_checked = self.checked_applied.get(&id).copied().unwrap_or(0);
                for (idx, term, bytes) in &replica.machine().now.entries {
                    if *idx > last_checked {
                        newly_applied.push((*idx, *term, bytes.clone()));
                    }
                }
            }
        }

        if let Some((term, leader)) = check_leader {
            assert!(
                !is_witness,
                "witness {leader} must NEVER become Raft leader in term {term}"
            );
            self.election_oracle.leader(leader, term).unwrap();
        }
        for (idx, term, bytes) in newly_applied {
            self.machine_oracle
                .committed(id, idx, term, &bytes)
                .unwrap();
            self.checked_applied.insert(id, idx);
        }

        if has_writes {
            let flush_delay = MS + self.world.below(self.fault_stream, MS).unwrap();
            self.world
                .schedule(now + flush_delay, node_id, Ev::FlushDone(id))
                .unwrap();
        }
        let _ = self.world.wake(node_id, wake_at);

        for msg in messages {
            if !self.nodes.contains_key(&msg.to) {
                continue;
            }
            if self.drop_links.contains(&(id, msg.to)) {
                continue;
            }
            if self.drop_pct > 0
                && self.world.below(self.fault_stream, 100).unwrap() < self.drop_pct
            {
                continue;
            }
            let to_node = self.node_idx(msg.to);
            let _ = self
                .net
                .send(&mut self.world, (node_id, to_node), msg, 256, Ev::Arrive);
        }
    }

    fn drive_all_up(&mut self) {
        let ids: Vec<u64> = self.nodes.values().filter(|n| n.up).map(|n| n.id).collect();
        for id in ids {
            self.drive_member(id);
        }
    }

    fn crash(&mut self, id: u64) {
        let node_id = self.node_idx(id);
        let member = self.nodes.get_mut(&id).unwrap();
        if let Some(mut r) = member.replica.take() {
            r.machine_mut().persist().unwrap();
            let disk = r.log().disk.clone();
            let kv = r.into_machine();
            member.saved_disk = Some(disk);
            member.saved_kv = Some(kv);
        }
        member.up = false;
        let _ = self.world.wake(node_id, None);
    }

    fn restart(&mut self, id: u64) {
        let (is_witness, disk, kv) = {
            let member = self.nodes.get_mut(&id).unwrap();
            (
                member.is_witness,
                member.saved_disk.take().unwrap(),
                member.saved_kv.take().unwrap(),
            )
        };
        let witnesses: Vec<u64> = self
            .nodes
            .values()
            .filter(|n| n.is_witness)
            .map(|n| n.id)
            .collect();
        let s = make_settings(id, self.seed + 99, is_witness, self.forbid_even_shrink);
        let mut replica = Replica::open(&s, SimStore::from_disk(disk, 4), kv, Unbounded).unwrap();
        replica.set_timing(timing()).unwrap();
        for w in witnesses {
            if w != id && replica.core().raft.configuration().voters().contains(&w) {
                replica.set_peer_witness(w, true).unwrap();
            }
        }
        let member = self.nodes.get_mut(&id).unwrap();
        member.replica = Some(replica);
        member.up = true;

        // Inform live peers of the restart incarnation.
        let peers: Vec<u64> = self
            .nodes
            .values()
            .filter(|n| n.up && n.id != id)
            .map(|n| n.id)
            .collect();
        for peer in peers {
            if let Some(r) = self.nodes.get_mut(&peer).and_then(|n| n.replica.as_mut()) {
                let _ = r.restarted(id);
            }
        }
        self.drive_member(id);
    }

    fn leader(&self) -> Option<u64> {
        self.nodes
            .values()
            .filter(|n| n.up)
            .find_map(|n| n.replica.as_ref().filter(|r| r.is_leader()).map(|_| n.id))
    }

    fn step_one(&mut self) -> Result<bool, SimError> {
        let mut fifo = Fifo;
        match self.world.next(&mut fifo)? {
            Step::Idle | Step::Spent => Ok(false),
            Step::Wake { node } => {
                let id = *self.nodes.keys().nth(node.0 as usize).unwrap();
                self.drive_member(id);
                Ok(true)
            }
            Step::Event {
                event: Ev::FlushDone(id),
                ..
            } => {
                if let Some(r) = self
                    .nodes
                    .get_mut(&id)
                    .and_then(|n| if n.up { n.replica.as_mut() } else { None })
                {
                    while r.log_mut().make_durable() {}
                }
                self.drive_member(id);
                Ok(true)
            }
            Step::Event {
                event: Ev::Arrive(ticket),
                ..
            } => {
                if let Some(delivery) = self.net.deliver(&mut self.world, ticket, Ev::Arrive)? {
                    let msg = delivery.payload;
                    let to = msg.to;
                    if let Some(r) = self
                        .nodes
                        .get_mut(&to)
                        .and_then(|n| if n.up { n.replica.as_mut() } else { None })
                    {
                        let _ = r.step(msg);
                    }
                    self.drive_member(to);
                }
                Ok(true)
            }
        }
    }

    fn debug_summary(&self) -> String {
        let mut parts = Vec::new();
        for (&id, n) in &self.nodes {
            if let Some(r) = &n.replica {
                parts.push(format!(
                    "id={id}(leader={},term={},applied={},last={},voters={:?},joint={})",
                    r.is_leader(),
                    r.term(),
                    r.applied().index,
                    r.log().disk.last(),
                    r.core().raft.configuration().voters(),
                    r.core().raft.configuration().is_joint(),
                ));
            } else {
                parts.push(format!("id={id}(down)"));
            }
        }
        parts.join(" ")
    }

    fn run_until(&mut self, label: &str, stop: impl Fn(&Self) -> bool) -> Result<(), SimError> {
        while !stop(self) {
            if !self.step_one()? {
                // If idle before condition reached, kick live members once to flush pending work.
                self.drive_all_up();
                assert!(
                    self.step_one()?,
                    "Raft world went idle before reaching: {label} | {}",
                    self.debug_summary()
                );
            }
        }
        Ok(())
    }
}

/// 2 data voters (1, 2) + 1 Witness (3) under simulated packet drops and data-voter crash:
/// elects data-voter leader, survives 1 data-voter crash, commits & replicates through Witness,
/// never elects Witness, never transfers leadership to Witness, never calls StateMachine::apply
/// on Witness.
fn run_witness_fault_sim(source: Source) -> Result<Record, SimError> {
    let mut sim = RaftSim::new(source, &[1, 2, 3], &[3], false, 11);

    // Witness cannot campaign directly.
    assert!(matches!(
        sim.nodes
            .get_mut(&3)
            .unwrap()
            .replica
            .as_mut()
            .unwrap()
            .campaign(),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    ));

    // Inject mild transient packet drops (10%) during initial election & replication.
    sim.drop_pct = 10;
    sim.nodes
        .get_mut(&1)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .campaign()
        .unwrap();
    sim.drive_all_up();

    // Wait for data-voter leader election (drive periodically if drop lost initial vote).
    let mut kicks = 0u64;
    while sim.leader().is_none() {
        if !sim.step_one()? {
            kicks += 1;
            assert!(kicks < 20, "cluster failed to elect data-voter leader");
            sim.drop_pct = 0;
            sim.nodes
                .get_mut(&1)
                .unwrap()
                .replica
                .as_mut()
                .unwrap()
                .campaign()
                .unwrap();
            sim.drive_all_up();
        }
    }
    sim.drop_pct = 0;

    let leader1 = sim.leader().unwrap();
    assert!(leader1 == 1 || leader1 == 2, "witness must never lead");

    // Propose 4 entries with all 3 up; confirm replication to witness WAL without apply().
    for i in 0..4u64 {
        sim.nodes
            .get_mut(&leader1)
            .unwrap()
            .replica
            .as_mut()
            .unwrap()
            .propose(Vec::new(), format!("entry-{i}").into_bytes())
            .unwrap();
        sim.drive_all_up();
        let target_idx = sim.nodes[&leader1]
            .replica
            .as_ref()
            .unwrap()
            .log()
            .disk
            .last();
        sim.run_until("all 3 advance through entry", |s| {
            [1u64, 2, 3]
                .iter()
                .all(|id| s.nodes[id].replica.as_ref().unwrap().applied().index >= target_idx)
        })?;
    }
    let committed_before_crash = sim.nodes[&leader1]
        .replica
        .as_ref()
        .unwrap()
        .applied()
        .index;
    assert!(
        sim.nodes[&3]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .now
            .entries
            .is_empty(),
        "witness must never call StateMachine::apply"
    );

    // Attempt leadership transfer to witness 3: must be ignored.
    sim.nodes
        .get_mut(&leader1)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .transfer(3)
        .unwrap();
    sim.drive_all_up();
    for _ in 0..30 {
        if !sim.step_one()? {
            break;
        }
    }
    assert_eq!(sim.leader(), Some(leader1));
    assert!(!sim.nodes[&3].replica.as_ref().unwrap().is_leader());

    // Crash the data-voter leader (`leader1`)! Surviving data voter (`survivor`) + Witness (3)
    // must elect `survivor` (NEVER Witness 3) and commit new entries!
    let survivor = if leader1 == 1 { 2 } else { 1 };
    sim.crash(leader1);
    sim.nodes
        .get_mut(&survivor)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .suspect(leader1)
        .unwrap();
    sim.nodes
        .get_mut(&3)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .suspect(leader1)
        .unwrap();
    sim.nodes
        .get_mut(&survivor)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .campaign()
        .unwrap();
    sim.drive_all_up();
    sim.run_until("surviving data voter elected with witness quorum", |s| {
        s.leader() == Some(survivor)
    })?;
    assert!(!sim.nodes[&3].replica.as_ref().unwrap().is_leader());

    // Commit entries on [survivor, witness 3] while `leader1` is crashed.
    for i in 0..3u64 {
        sim.nodes
            .get_mut(&survivor)
            .unwrap()
            .replica
            .as_mut()
            .unwrap()
            .propose(Vec::new(), format!("after-crash-{i}").into_bytes())
            .unwrap();
        sim.drive_all_up();
        let target = sim.nodes[&survivor]
            .replica
            .as_ref()
            .unwrap()
            .log()
            .disk
            .last();
        sim.run_until("survivor + witness commit during crash", |s| {
            s.nodes[&survivor].replica.as_ref().unwrap().applied().index >= target
                && s.nodes[&3].replica.as_ref().unwrap().applied().index >= target
        })?;
    }
    let committed_during_crash = sim.nodes[&survivor]
        .replica
        .as_ref()
        .unwrap()
        .applied()
        .index;
    assert!(committed_during_crash > committed_before_crash);
    assert!(
        sim.nodes[&3]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .now
            .entries
            .is_empty(),
        "witness must never call StateMachine::apply even after crash failover"
    );

    // Restart crashed data voter and verify it catches up to `committed_during_crash` cleanly.
    sim.restart(leader1);
    sim.drive_all_up();
    sim.run_until("restarted data voter catches up", |s| {
        s.nodes[&leader1].replica.as_ref().unwrap().applied().index >= committed_during_crash
    })?;
    assert_eq!(
        sim.nodes[&leader1]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .now
            .entries,
        sim.nodes[&survivor]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .now
            .entries,
        "both data voters must converge to identical state machines"
    );
    assert!(
        sim.nodes[&3]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .now
            .entries
            .is_empty()
    );

    // Witness WAL compaction: drains compactable_bytes() to 0, advances WAL start, invokes zero
    // machine.image() or machine.apply(), and survives crash/reopen cleanly with its ConfState.
    let witness_now = sim.now();
    let witness_start_before = sim.nodes[&3]
        .replica
        .as_ref()
        .unwrap()
        .log()
        .view()
        .unwrap()
        .start
        .index;
    assert!(sim.nodes[&3].replica.as_ref().unwrap().compactable_bytes() > 0);
    assert!(
        sim.nodes
            .get_mut(&3)
            .unwrap()
            .replica
            .as_mut()
            .unwrap()
            .compact(0, witness_now, waker())
            .unwrap()
    );
    sim.drive_all_up();
    sim.run_until("witness WAL compaction drains compactable bytes", |s| {
        s.nodes[&3].replica.as_ref().unwrap().compactable_bytes() == 0
    })?;
    assert!(
        sim.nodes[&3]
            .replica
            .as_ref()
            .unwrap()
            .log()
            .view()
            .unwrap()
            .start
            .index
            > witness_start_before
    );
    assert_eq!(
        sim.nodes[&3].replica.as_ref().unwrap().machine().images,
        0,
        "witness compaction must never call StateMachine::image"
    );
    sim.crash(3);
    sim.restart(3);
    sim.drive_all_up();
    assert_eq!(
        sim.nodes[&3]
            .replica
            .as_ref()
            .unwrap()
            .configuration()
            .voters,
        vec![1, 2, 3]
    );
    assert!(
        sim.nodes[&3]
            .replica
            .as_ref()
            .unwrap()
            .machine()
            .now
            .entries
            .is_empty()
    );

    Ok(sim.world.finish())
}

#[test]
fn two_data_voters_and_witness_survive_crash_never_elect_or_apply_witness() {
    twice(0, run_witness_fault_sim).unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_witness_fault_sim(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// `QuorumGuard` / `EvictionLimiter` freezes mass eviction during simulated partition
/// (`FrozenSystemic`), allows single dead-voter replacement (`Allow`) subject to rate budget
/// (`FrozenBudget`), and `forbid_even_quorum_shrink` rejects `3 -> 2` while allowing `3 -> 4 -> 3`.
fn run_quorum_guard_and_even_cliff_sim(source: Source) -> Result<Record, SimError> {
    let mut sim = RaftSim::new(source, &[1, 2, 3], &[], true, 23);
    sim.nodes
        .get_mut(&1)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .campaign()
        .unwrap();
    sim.drive_all_up();
    sim.run_until("leader 1 elected", |s| s.leader() == Some(1))?;

    let budget = EvictionBudget::from_span(Duration::from_millis(50), 4, 1, Some(3)).unwrap();
    let mut guard = QuorumGuard::new(budget, true);

    // 1) Simulated partition: voters 2 and 3 both go unreachable simultaneously -> FrozenSystemic.
    let now = sim.now();
    assert_eq!(
        guard.try_evict(now, 3, 2, 2),
        EvictionDecision::FrozenSystemic,
        "2 concurrent suspects in a 3-voter group must freeze eviction"
    );
    assert_eq!(
        guard.try_evict(now, 5, 2, 2),
        EvictionDecision::FrozenSystemic,
        "floor((5-1)/2) = 2 concurrent suspects in a 5-voter group must freeze eviction"
    );
    assert_eq!(
        guard.try_evict(now, 5, 1, 3),
        EvictionDecision::FrozenSystemic,
        "fleet-wide systemic_peers threshold must freeze eviction"
    );

    // 2) Single dead voter (voter 3): Allow first eviction, then FrozenBudget inside window.
    assert_eq!(
        guard.try_evict(now, 3, 1, 1),
        EvictionDecision::Allow,
        "single dead voter in 3-voter group must be allowed"
    );
    assert_eq!(
        guard.try_evict(now + 10 * MS, 3, 1, 1),
        EvictionDecision::FrozenBudget,
        "second eviction inside GCRA window must freeze on budget"
    );
    let next_ok = guard.limiter().next_budget_ns().unwrap();
    assert!(next_ok > now);
    assert_eq!(
        guard.check_eviction(next_ok, 3, 1, 1),
        EvictionDecision::Allow
    );

    // 3) `forbid_even_quorum_shrink`: direct 3 -> 2 shrink rejected by BOTH QuorumGuard and Raft.
    let remove3 = conf_change(ConfChangeType::RemoveNode, 3);
    let remove3_plan = Plan::of(&remove3).unwrap();
    let current_conf = sim.nodes[&1]
        .replica
        .as_ref()
        .unwrap()
        .core()
        .raft
        .configuration()
        .clone();
    assert_eq!(
        guard.check_plan(&current_conf, &remove3_plan).unwrap(),
        ShrinkDecision::EvenQuorumCliff {
            before: 3,
            after: 2,
        }
    );
    assert!(
        matches!(
            sim.nodes
                .get_mut(&1)
                .unwrap()
                .replica
                .as_mut()
                .unwrap()
                .change(Vec::new(), &remove3),
            Err(ReplicaError::Refused(hyper_raft::Error::Settings(_)))
        ),
        "Raft core must reject direct 3 -> 2 shrink when forbid_even_quorum_shrink is enabled"
    );

    // 4) Safe replacement path `3 -> 4 -> 3`: add voter 4 first (3 -> 4), then remove dead voter 3
    // (4 -> 3). Both QuorumGuard and Raft allow it cleanly.
    sim.add_learner_node(4, &[1, 2, 3]);
    let add4 = conf_change(ConfChangeType::AddNode, 4);
    let add4_plan = Plan::of(&add4).unwrap();
    assert_eq!(
        guard.check_plan(&current_conf, &add4_plan).unwrap(),
        ShrinkDecision::Allow
    );
    sim.nodes
        .get_mut(&1)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .change(Vec::new(), &add4)
        .unwrap();
    sim.drive_all_up();
    sim.run_until("3 -> 4 voter change committed and applied", |s| {
        let leader = s.nodes[&1].replica.as_ref().unwrap();
        let conf = leader.core().raft.configuration();
        let last = leader.log().disk.last();
        !conf.is_joint()
            && !leader.core().raft.has_pending_conf()
            && conf.voters() == [1, 2, 3, 4]
            && leader.applied().index >= last
            && [2u64, 3, 4]
                .iter()
                .all(|id| s.nodes[id].replica.as_ref().unwrap().applied().index >= last)
    })?;

    // Now remove voter 3 (4 -> 3): allowed by both QuorumGuard and Raft!
    let conf4 = sim.nodes[&1]
        .replica
        .as_ref()
        .unwrap()
        .core()
        .raft
        .configuration()
        .clone();
    assert_eq!(
        guard.check_plan(&conf4, &remove3_plan).unwrap(),
        ShrinkDecision::Allow
    );
    sim.nodes
        .get_mut(&1)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .change(Vec::new(), &remove3)
        .unwrap();
    sim.drive_all_up();
    sim.run_until("4 -> 3 voter replacement committed", |s| {
        s.nodes[&1]
            .replica
            .as_ref()
            .unwrap()
            .core()
            .raft
            .configuration()
            .voters()
            == [1, 2, 4]
    })?;

    // Post-replacement commit works on [1, 2, 4] even with voter 3 crashed.
    sim.crash(3);
    sim.nodes
        .get_mut(&1)
        .unwrap()
        .replica
        .as_mut()
        .unwrap()
        .propose(Vec::new(), b"after-safe-replace".to_vec())
        .unwrap();
    sim.drive_all_up();
    let target = sim.nodes[&1].replica.as_ref().unwrap().log().disk.last();
    sim.run_until("replaced 3-voter quorum commits", |s| {
        [1u64, 2, 4]
            .iter()
            .all(|id| s.nodes[id].replica.as_ref().unwrap().applied().index >= target)
    })?;

    Ok(sim.world.finish())
}

#[test]
fn quorum_guard_freezes_partition_and_blocks_even_quorum_cliff() {
    twice(0, run_quorum_guard_and_even_cliff_sim)
        .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_quorum_guard_and_even_cliff_sim(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// `FlappingDetector` detects rapid leader/term churn across simulated elections without ever
/// delaying or blocking elections, then clears automatically once leadership stabilizes.
fn run_flapping_detector_sim(source: Source) -> Result<Record, SimError> {
    let mut sim = RaftSim::new(source, &[1, 2, 3], &[], false, 37);
    let cfg = FlappingConfig::from_election_span(timing().election, 6, 3).unwrap();
    let mut detector = FlappingDetector::new(cfg).unwrap();

    // Drive 4 rapid leadership transitions across voters 1 -> 2 -> 3 -> 1 inside the window.
    let order = [1u64, 2, 3, 1];
    let mut saw_flapping = false;
    for &next_leader in &order {
        if let Some(prev) = sim.leader() {
            sim.nodes
                .get_mut(&prev)
                .unwrap()
                .replica
                .as_mut()
                .unwrap()
                .transfer(next_leader)
                .unwrap();
        } else {
            sim.nodes
                .get_mut(&next_leader)
                .unwrap()
                .replica
                .as_mut()
                .unwrap()
                .campaign()
                .unwrap();
        }
        sim.drive_all_up();
        sim.run_until("candidate wins election cleanly", |s| {
            if s.leader() != Some(next_leader) {
                return false;
            }
            let target = s.nodes[&next_leader]
                .replica
                .as_ref()
                .unwrap()
                .log()
                .disk
                .last();
            [1u64, 2, 3]
                .iter()
                .all(|id| s.nodes[id].replica.as_ref().unwrap().applied().index >= target)
        })?;
        let term = sim.nodes[&next_leader].replica.as_ref().unwrap().term();
        let report = detector.observe(sim.now(), term, next_leader);
        if report.flapping {
            saw_flapping = true;
        }
    }

    assert!(
        saw_flapping,
        "FlappingDetector must flag rapid leader churn within configured window"
    );
    assert!(
        detector.report(sim.now()).total_transitions >= 3,
        "all rapid elections completed unblocked"
    );

    // Once the cluster stabilizes past the configured window, flapping clears automatically.
    let window_ns = u64::try_from(detector.window().as_nanos()).unwrap();
    let calm_report = detector.report(sim.now().saturating_add(window_ns).saturating_add(MS));
    assert!(
        !calm_report.flapping,
        "flapping must clear automatically after window elapses"
    );
    assert_eq!(calm_report.transitions_in_window, 0);

    Ok(sim.world.finish())
}

#[test]
fn flapping_detector_flags_churn_without_blocking_elections() {
    twice(0, run_flapping_detector_sim).unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_flapping_detector_sim(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// Wraps a `SimFile` to inject a one-shot transient read bit-flip at `glitch_offset`, leaving the
/// subsequent uncached direct re-read clean.
struct OneShotGlitchFile {
    file: SimFile,
    glitch_offset: u64,
    glitch_mask: u8,
    armed: AtomicBool,
}

impl OneShotGlitchFile {
    fn new(file: SimFile, glitch_offset: u64, glitch_mask: u8) -> Self {
        Self {
            file,
            glitch_offset,
            glitch_mask,
            armed: AtomicBool::new(true),
        }
    }
}

impl BlockFile for OneShotGlitchFile {
    fn alignment(&self) -> Alignment {
        self.file.alignment()
    }
    fn len(&self) -> Result<u64, hyper_block::DiskError> {
        self.file.len()
    }
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<(), hyper_block::DiskError> {
        self.file.read_exact_at(buf, offset)?;
        let end = offset.saturating_add(buf.len() as u64);
        if self.glitch_offset >= offset
            && self.glitch_offset < end
            && self.armed.swap(false, Ordering::SeqCst)
        {
            let rel = usize::try_from(self.glitch_offset - offset).unwrap();
            buf[rel] ^= self.glitch_mask;
        }
        Ok(())
    }
    fn write_all_at(&self, buf: &[u8], offset: u64) -> Result<(), hyper_block::DiskError> {
        self.file.write_all_at(buf, offset)
    }
    fn sync_data(&self) -> Result<(), hyper_block::DiskError> {
        self.file.sync_data()
    }
}

fn sim_file(seed: u64) -> SimFile {
    SimFile::new(
        Alignment::new(BLOCK).unwrap(),
        Alignment::new(512).unwrap(),
        seed,
    )
    .unwrap()
}

fn clone_sim_file(src: &SimFile, seed: u64) -> SimFile {
    let image = src.durable_image().unwrap();
    let dst = sim_file(seed);
    let align = dst.alignment();
    let padded = align.up(image.len()).unwrap();
    let mut buf = AlignedBuf::zeroed(padded, align).unwrap();
    buf.extend_from_slice(&image).unwrap();
    let bytes = buf.padded().unwrap();
    dst.write_all_at(bytes, 0).unwrap();
    dst.sync_data().unwrap();
    dst
}

fn log_config(waits: Waits) -> LogConfig {
    LogConfig {
        segment_bytes: 16 * (BLOCK as u64),
        max_segments: 8,
        max_groups: 8,
        group_entries: 64,
        group_bytes: 64 * 1_024,
        group_cache: 16 * 1_024,
        queue_submissions: 16,
        waits,
    }
}

fn scan_segment0_frames(file: &SimFile) -> Vec<(u64, hyper_log::format::FrameHeader)> {
    let align = file.alignment();
    let len = file.len().unwrap();
    let mut offset = AREA + (BLOCK as u64);
    let mut out = Vec::new();
    while offset + (BLOCK as u64) <= len {
        let mut block = AlignedBuf::zeroed(BLOCK, align).unwrap();
        block.set_len(BLOCK).unwrap();
        file.read_exact_at(block.as_mut_slice(), offset).unwrap();
        let Some(header) = hyper_log::format::FrameHeader::decode(block.as_slice()) else {
            break;
        };
        let padded = align.up_u64(header.frame_len().unwrap() as u64).unwrap();
        out.push((offset, header));
        offset += padded;
    }
    out
}

/// Deterministic logical outcomes collected by `run_d1_wal_recovery_sim` so repeated runs of the
/// same seed verify both identical `hyper-sim` fault-parameter draws (`twice()`) and identical
/// recovered views / quarantine reports across runs.
#[derive(Debug, PartialEq, Eq)]
struct D1RecoveryOutcome {
    transient_reads: u64,
    transient_g1_last: u64,
    torn_transient_reads: u64,
    torn_g1_last: u64,
    quarantined: Vec<QuarantinedGroup>,
    damaged: Vec<u128>,
    sibling_g1_last: u64,
    sibling_g3_hard: Option<LogHardState>,
}

/// D1 shared-WAL hardening driven by deterministic `hyper-sim` fault draws:
/// - `hyper-sim::World` supplies deterministic fault parameters (`glitch_mask`, `corrupt_mask`,
///   `file_seed`) verified via `twice()` (while `hyper_log::Log` generates OS segment nonces
///   internally, every recovered logical view and quarantine report is identical across runs),
/// - uncached double-read rescues transient tail read glitch (`transient_reads >= 1`),
/// - persistent torn tail fails both reads and is erased cleanly,
/// - mid-file outer frame-CRC corruption strictly fails closed (`LogError::Damaged`),
/// - verified outer frame with single-group inner `entry_crc` corruption quarantines ONLY that
///   group while sibling groups preserve `HardState` and entries.
fn run_d1_wal_recovery_sim_with_outcome(
    source: Source,
) -> Result<(Record, D1RecoveryOutcome), SimError> {
    let limits = SimLimits {
        events: 16,
        nodes: 1,
        streams: 4,
        steps: 64,
        trace_words: 128,
    };
    let mut world = World::<u8>::new(source, Discipline::Ordered, limits).unwrap();
    world.node(Clock::default()).unwrap();
    let faults = world.stream("wal_faults", &[1]).unwrap();
    let glitch_mask = u8::try_from(1 + world.below(faults, 255).unwrap()).unwrap();
    let corrupt_mask = u8::try_from(1 + world.below(faults, 255).unwrap()).unwrap();
    let file_seed = world.below(faults, 10_000).unwrap();

    let cfg = log_config(Waits::Told);
    let log = Log::create(sim_file(file_seed), cfg, LOG_ID).unwrap();
    let p1 = log
        .submit(
            1,
            LogUpdate {
                entries: Some(LogEntries {
                    first: 1,
                    entries: vec![LogEntry {
                        term: 5,
                        bytes: b"group1-e1".to_vec(),
                    }],
                }),
                hard_state: Some(LogHardState {
                    term: 5,
                    vote: 2,
                    commit: 1,
                    held: None,
                }),
                ..LogUpdate::default()
            },
        )
        .unwrap();
    let p2 = log
        .submit(
            2,
            LogUpdate {
                entries: Some(LogEntries {
                    first: 1,
                    entries: vec![
                        LogEntry {
                            term: 3,
                            bytes: b"group2-e1".to_vec(),
                        },
                        LogEntry {
                            term: 3,
                            bytes: b"group2-e2".to_vec(),
                        },
                    ],
                }),
                ..LogUpdate::default()
            },
        )
        .unwrap();
    let p3 = log
        .submit(
            3,
            LogUpdate {
                entries: Some(LogEntries {
                    first: 1,
                    entries: vec![LogEntry {
                        term: 7,
                        bytes: b"group3-e1".to_vec(),
                    }],
                }),
                hard_state: Some(LogHardState {
                    term: 7,
                    vote: 1,
                    commit: 1,
                    held: None,
                }),
                ..LogUpdate::default()
            },
        )
        .unwrap();
    log.cut().unwrap();
    p1.wait().unwrap();
    p2.wait().unwrap();
    p3.wait().unwrap();

    // Write a second frame so the multi-group frame is strictly mid-file and frame 2 is the tail.
    log.write(
        1,
        LogUpdate {
            entries: Some(LogEntries {
                first: 2,
                entries: vec![LogEntry {
                    term: 5,
                    bytes: b"group1-tail".to_vec(),
                }],
            }),
            hard_state: Some(LogHardState {
                term: 5,
                vote: 2,
                commit: 2,
                held: None,
            }),
            ..LogUpdate::default()
        },
    )
    .unwrap();

    let clean = log.close().unwrap();
    let frames = scan_segment0_frames(&clean);
    assert!(frames.len() >= 3);
    let (mid_offset, mid_hdr) = frames[1];
    let (tail_offset, _) = *frames.last().unwrap();
    let open_cfg = log_config(Waits::Never);

    // 1) Transient read glitch on the tail frame: uncached double-read rescues it cleanly.
    let glitch = OneShotGlitchFile::new(
        clone_sim_file(&clean, file_seed + 1),
        tail_offset + hyper_log::format::FRAME_HEADER_BYTES,
        glitch_mask,
    );
    let (reopened, qr_transient) = Log::open_quarantining(glitch, open_cfg, LOG_ID).unwrap();
    assert!(qr_transient.transient_reads >= 1);
    assert!(qr_transient.quarantined.is_empty());
    let transient_g1_last = reopened.view(1).unwrap().unwrap().last;
    assert_eq!(transient_g1_last, 2);
    let _ = reopened.close().unwrap();

    // 1b) Genuine persistent torn tail (unconfirmed tail corrupt on disk): both reads fail,
    // `transient_reads == 0`, torn tail block is erased to zeros while prior frames survive.
    let align = clean.alignment();
    let torn = clone_sim_file(&clean, file_seed + 10);
    let mut tail_block = AlignedBuf::zeroed(BLOCK, align).unwrap();
    tail_block.set_len(BLOCK).unwrap();
    torn.read_exact_at(tail_block.as_mut_slice(), tail_offset)
        .unwrap();
    tail_block.as_mut_slice()[hyper_log::format::FRAME_HEADER_LEN] ^= corrupt_mask;
    torn.write_all_at(tail_block.as_slice(), tail_offset)
        .unwrap();
    let mut zero_persist = AlignedBuf::zeroed(BLOCK * 2, align).unwrap();
    zero_persist.set_len(BLOCK * 2).unwrap();
    torn.write_all_at(zero_persist.as_slice(), 0).unwrap();
    torn.sync_data().unwrap();
    let (reopened, qr_torn) = Log::open_quarantining(torn, open_cfg, LOG_ID).unwrap();
    assert_eq!(qr_torn.transient_reads, 0);
    assert!(qr_torn.quarantined.is_empty());
    let torn_g1_last = reopened.view(1).unwrap().unwrap().last;
    assert_eq!(torn_g1_last, 1);
    let erased_file = reopened.close().unwrap();
    let mut verify_zero = AlignedBuf::zeroed(BLOCK, align).unwrap();
    verify_zero.set_len(BLOCK).unwrap();
    erased_file
        .read_exact_at(verify_zero.as_mut_slice(), tail_offset)
        .unwrap();
    assert!(
        verify_zero.as_slice().iter().all(|&b| b == 0),
        "persistent torn tail block must be erased to zeros"
    );

    // 2) Persistent mid-file outer frame-CRC corruption: strictly fails closed!
    let mid_padded = align.up(mid_hdr.frame_len().unwrap()).unwrap();
    let mid_bad = clone_sim_file(&clean, file_seed + 2);
    let mut frame_buf = AlignedBuf::zeroed(mid_padded, align).unwrap();
    frame_buf.set_len(mid_padded).unwrap();
    mid_bad
        .read_exact_at(frame_buf.as_mut_slice(), mid_offset)
        .unwrap();
    frame_buf.as_mut_slice()[hyper_log::format::FRAME_HEADER_LEN] ^= corrupt_mask;
    mid_bad
        .write_all_at(frame_buf.as_slice(), mid_offset)
        .unwrap();
    mid_bad.sync_data().unwrap();
    assert!(matches!(
        Log::open_quarantining(mid_bad, open_cfg, LOG_ID),
        Err(LogError::Damaged(_))
    ));

    // 3) Verified outer frame with group 2's inner `entry_crc` corrupted: default `Log::open`
    // fails closed, while `Log::open_quarantining` quarantines ONLY group 2 and preserves sibling
    // groups 1 and 3 (including their Raft HardState votes).
    let inner_bad = clone_sim_file(&clean, file_seed + 3);
    let mut frame_buf = AlignedBuf::zeroed(mid_padded, align).unwrap();
    frame_buf.set_len(mid_padded).unwrap();
    inner_bad
        .read_exact_at(frame_buf.as_mut_slice(), mid_offset)
        .unwrap();
    let payload_end = hyper_log::format::FRAME_HEADER_LEN + (mid_hdr.payload_len as usize);
    let payload = &frame_buf.as_slice()[hyper_log::format::FRAME_HEADER_LEN..payload_end];
    let decoded = hyper_log::format::records(payload, mid_hdr.records).unwrap();
    let g2_byte = decoded
        .iter()
        .find_map(|rec| match rec {
            hyper_log::format::Owned::Entries {
                group: 2, entries, ..
            } => Some(entries[1].at + hyper_log::format::ENTRY_HEADER_LEN),
            _ => None,
        })
        .unwrap();
    frame_buf.as_mut_slice()[hyper_log::format::FRAME_HEADER_LEN + g2_byte] ^= corrupt_mask;
    let updated_hdr = hyper_log::format::Frame {
        log: mid_hdr.log,
        incarnation: mid_hdr.incarnation,
        nonce: mid_hdr.nonce,
        sequence: mid_hdr.sequence,
        tail: mid_hdr.tail,
        records: mid_hdr.records,
        sealed: mid_hdr.sealed,
    }
    .header(&frame_buf.as_slice()[hyper_log::format::FRAME_HEADER_LEN..payload_end])
    .unwrap();
    frame_buf.as_mut_slice()[..hyper_log::format::FRAME_HEADER_LEN].copy_from_slice(&updated_hdr);
    inner_bad
        .write_all_at(frame_buf.as_slice(), mid_offset)
        .unwrap();
    inner_bad.sync_data().unwrap();

    assert!(matches!(
        Log::open(clone_sim_file(&inner_bad, file_seed + 4), open_cfg, LOG_ID),
        Err(LogError::Damaged(_))
    ));
    let (opened, qr) = Log::open_quarantining(inner_bad, open_cfg, LOG_ID).unwrap();
    assert_eq!(
        qr.quarantined,
        vec![QuarantinedGroup {
            group: 2,
            frame_sequence: mid_hdr.sequence,
            index: 2,
        }]
    );
    assert_eq!(qr.recovery.damaged, vec![2]);
    assert!(matches!(opened.view(2), Err(LogError::Damaged(_))));
    let sibling_g1_last = opened.view(1).unwrap().unwrap().last;
    assert_eq!(sibling_g1_last, 2);
    let sibling_g3_hard = opened.view(3).unwrap().unwrap().hard_state;
    assert_eq!(
        sibling_g3_hard,
        Some(LogHardState {
            term: 7,
            vote: 1,
            commit: 1,
            held: None,
        })
    );
    let _ = opened.close().unwrap();

    let outcome = D1RecoveryOutcome {
        transient_reads: qr_transient.transient_reads,
        transient_g1_last,
        torn_transient_reads: qr_torn.transient_reads,
        torn_g1_last,
        quarantined: qr.quarantined,
        damaged: qr.recovery.damaged,
        sibling_g1_last,
        sibling_g3_hard,
    };
    Ok((world.finish(), outcome))
}

fn run_d1_wal_recovery_sim(source: Source) -> Result<Record, SimError> {
    run_d1_wal_recovery_sim_with_outcome(source).map(|(record, _)| record)
}

#[test]
fn d1_double_read_and_verified_frame_quarantine_fail_closed_on_outer_crc() {
    twice(0, run_d1_wal_recovery_sim).unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    let (_, run_a) = run_d1_wal_recovery_sim_with_outcome(Source::Seed(0)).unwrap();
    let (_, run_b) = run_d1_wal_recovery_sim_with_outcome(Source::Seed(0)).unwrap();
    assert_eq!(
        run_a, run_b,
        "recovered logical views and quarantine reports must be identical across runs"
    );
    for seed in 1..4 {
        run_d1_wal_recovery_sim(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}
