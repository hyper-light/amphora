//! Fate-disjoint copysets and the load-aware shard manager (docs/design/DISTRIBUTED.md, item 14.3;
//! S14.3.1 to S14.3.3 and its acceptance criteria): placement refuses to share a fate, a rack's
//! loss leaves every quorum, a hotspot moves leaders before a byte is copied, and copysets lose
//! data at least 50 times less often than random scatter with every node's peers within the cap.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use amphora::placement::copyset::{
    CopysetSpec, Copysets, DomainKind, FailureDomain, PlacementViolation, verify_fate_disjoint,
};
use amphora::placement::shard_manager::{
    Capacity, CapacityRefusal, Ceilings, Dimension, GroupState, Held, NodeState, Policy,
    RebalanceAction, Usage, rebalance,
};
use amphora::reshard::plan::Cut;
use amphora::reshard::{GroupId, NodeId};
use amphora_engine::storage::{DurabilityKind, MachineProfile};

/// The liveness peer cap the acceptance criteria state (`<= 64` peers a node).
const MAX_PEERS: usize = 64;

/// A test's own generator (xorshift64*, Vigna 2016), apart from the one placement uses.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        u64::try_from((u128::from(self.next()) * u128::from(n)) >> 64).unwrap()
    }

    /// Three distinct values of `0..n`, ascending.
    fn three(&mut self, n: u64) -> [u64; 3] {
        let a = self.below(n);
        let mut b = self.below(n - 1);
        if b >= a {
            b += 1;
        }
        let (lo, hi) = (a.min(b), a.max(b));
        let mut c = self.below(n - 2);
        if c >= lo {
            c += 1;
        }
        if c >= hi {
            c += 1;
        }
        let mut t = [a, b, c];
        t.sort_unstable();
        t
    }
}

/// `racks` racks of `hosts` hosts each, one switch a rack; node ids from 0, rack by rack.
fn cell(racks: u32, hosts: u32) -> Vec<(NodeId, FailureDomain)> {
    let mut nodes = Vec::new();
    for rack in 0..racks {
        for host in 0..hosts {
            let id = u64::from(rack) * u64::from(hosts) + u64::from(host);
            nodes.push((
                NodeId(id),
                FailureDomain {
                    region: 0,
                    az: 0,
                    rack,
                    host: id,
                    switch_fate_id: rack,
                },
            ));
        }
    }
    nodes
}

fn spec(width: usize, seed: u64) -> CopysetSpec {
    CopysetSpec {
        width,
        level: DomainKind::Rack,
        max_peers: MAX_PEERS,
        seed,
    }
}

fn rack_of(nodes: &[(NodeId, FailureDomain)], node: NodeId) -> u32 {
    nodes.iter().find(|(n, _)| *n == node).unwrap().1.rack
}

/// S14.3.1 (AC: shared fate fails closed): six nodes on two racks asked for three rack-disjoint
/// replicas. Expect a typed `SharedFate` refusal naming two nodes of one rack, never a placement;
/// a hand-picked triple with two nodes on rack 0 is refused naming exactly those two; and the same
/// six nodes on three racks are placed, every copyset on three racks.
#[test]
fn s14_3_1_two_racks_refuse_three_rack_disjoint_replicas() {
    let two = cell(2, 3);
    let refused = Copysets::generate(&two, spec(3, 7));
    let Err(PlacementViolation::SharedFate {
        domain_kind,
        node_a,
        node_b,
    }) = refused
    else {
        panic!("expected SharedFate, got {refused:?}");
    };
    assert_eq!(domain_kind, DomainKind::Rack);
    assert_ne!(node_a, node_b);
    assert_eq!(rack_of(&two, node_a), rack_of(&two, node_b));

    let triple = [two[0], two[3], two[1]];
    assert_eq!(
        verify_fate_disjoint(&triple, DomainKind::Rack),
        Err(PlacementViolation::SharedFate {
            domain_kind: DomainKind::Rack,
            node_a: NodeId(0),
            node_b: NodeId(1),
        })
    );
    // Host-disjoint only: the same triple is three hosts, so it passes.
    assert_eq!(verify_fate_disjoint(&triple, DomainKind::Host), Ok(()));

    let three = cell(3, 2);
    let sets = Copysets::generate(&three, spec(3, 7)).unwrap();
    assert!(!sets.is_empty());
    for set in sets.iter() {
        let racks: BTreeSet<u32> = set.iter().map(|n| rack_of(&three, *n)).collect();
        assert_eq!(racks.len(), 3, "{set:?}");
    }
}

/// AC (shared fate fails closed): two racks behind one switch (a PDU or CXL switch spanning
/// them) are one fate at the switch level and above. Expect two nodes on those racks refused as
/// `Switch`, and copysets of a cell where two of four racks share a switch never take both.
#[test]
fn a_switch_spanning_racks_is_one_fate() {
    let mut nodes = cell(4, 3);
    for (_, d) in nodes.iter_mut().filter(|(_, d)| d.rack == 1) {
        d.switch_fate_id = 0;
    }
    let pair = [nodes[0], nodes[3]];
    assert_eq!(
        verify_fate_disjoint(&pair, DomainKind::Rack),
        Err(PlacementViolation::SharedFate {
            domain_kind: DomainKind::Switch,
            node_a: NodeId(0),
            node_b: NodeId(3),
        })
    );
    let sets = Copysets::generate(&nodes, spec(3, 11)).unwrap();
    for set in sets.iter() {
        let switches: BTreeSet<u32> = set
            .iter()
            .map(|n| nodes.iter().find(|(m, _)| m == n).unwrap().1.switch_fate_id)
            .collect();
        assert_eq!(switches.len(), 3, "{set:?}");
    }
}

/// S14.3.3 (AC: a correlated rack outage keeps every quorum): 200 nodes, ten racks of 20 hosts,
/// 10,000 groups placed on rack-disjoint copysets of 3 (and of 5). Kill all 20 hosts of rack 3.
/// Expect no group to lose two of three (or three of five) replicas, while the outage does reach
/// groups (some lose exactly one), and every node's peers within the cap.
#[test]
fn s14_3_3_a_whole_rack_lost_keeps_every_quorum() {
    let nodes = cell(10, 20);
    let dead: HashSet<NodeId> = nodes
        .iter()
        .filter(|(_, d)| d.rack == 3)
        .map(|(n, _)| *n)
        .collect();
    assert_eq!(dead.len(), 20);
    for (width, quorum) in [(3usize, 2usize), (5, 3)] {
        let sets = Copysets::generate(&nodes, spec(width, 3)).unwrap();
        let (mut lost_quorum, mut touched) = (0u32, 0u32);
        for group in 0..10_000u64 {
            let replicas = sets.place(group).unwrap();
            assert_eq!(replicas.len(), width);
            let down = replicas.iter().filter(|n| dead.contains(n)).count();
            if width - down < quorum {
                lost_quorum += 1;
            }
            if down == 1 {
                touched += 1;
            }
        }
        assert_eq!(lost_quorum, 0, "R = {width}");
        assert!(touched > 0, "R = {width}: the outage reached no group");
        let most = sets.peers().values().map(BTreeSet::len).max().unwrap();
        assert!(most <= MAX_PEERS, "R = {width}: {most} peers");
        println!(
            "S14.3.3 R={width}: 10000 groups, 20 hosts down, {touched} lost one replica, 0 lost quorum, max peers {most}"
        );
    }
}

/// Erasure stripes (AC: copysets of any width): LRC(12,2,2)'s 16 chunks and Clay(14,10)'s 14 on
/// twenty racks of ten. Expect every stripe rack-disjoint (one chunk lost per rack outage), every
/// node in a stripe, and every node's peers within the cap.
#[test]
fn stripe_copysets_are_rack_disjoint_and_peer_bounded() {
    let nodes = cell(20, 10);
    for width in [16usize, 14] {
        let sets = Copysets::generate(&nodes, spec(width, 5)).unwrap();
        let mut covered = BTreeSet::new();
        for set in sets.iter() {
            let members: Vec<(NodeId, FailureDomain)> = set
                .iter()
                .map(|n| *nodes.iter().find(|(m, _)| m == n).unwrap())
                .collect();
            assert_eq!(verify_fate_disjoint(&members, DomainKind::Rack), Ok(()));
            covered.extend(set.iter().copied());
        }
        assert_eq!(covered.len(), nodes.len());
        let most = sets.peers().values().map(BTreeSet::len).max().unwrap();
        assert!(most <= MAX_PEERS, "width {width}: {most} peers");
    }
}

/// Determinism (AC: no nondeterministic placement order): the same nodes and seed give the same
/// copysets, in the same order, and the same key the same copyset; another seed gives others.
#[test]
fn the_same_seed_gives_the_same_copysets() {
    let nodes = cell(10, 20);
    let a = Copysets::generate(&nodes, spec(3, 42)).unwrap();
    let b = Copysets::generate(&nodes, spec(3, 42)).unwrap();
    let c = Copysets::generate(&nodes, spec(3, 43)).unwrap();
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_eq!(a.place(12_345).unwrap(), b.place(12_345).unwrap());
}

/// Bad specs are refused, typed: a width of zero, two nodes (each on its own rack) asked for three
/// replicas, a node listed twice, and a peer cap below one copyset's peers.
#[test]
fn impossible_specs_are_refused() {
    let nodes = cell(4, 2);
    assert_eq!(
        Copysets::generate(&nodes, spec(0, 1)),
        Err(PlacementViolation::EmptyWidth)
    );
    assert_eq!(
        Copysets::generate(&cell(2, 1), spec(3, 1)),
        Err(PlacementViolation::TooFewNodes { width: 3, nodes: 2 })
    );
    let mut twice = nodes.clone();
    twice.push(nodes[0]);
    assert_eq!(
        Copysets::generate(&twice, spec(3, 1)),
        Err(PlacementViolation::DuplicateNode { node: NodeId(0) })
    );
    assert_eq!(
        Copysets::generate(
            &nodes,
            CopysetSpec {
                max_peers: 1,
                ..spec(3, 1)
            }
        ),
        Err(PlacementViolation::PeerCapBelowWidth {
            max_peers: 1,
            needed: 2
        })
    );
}

/// The acceptance criterion's Monte Carlo: 1,000 nodes (50 racks of 20), R = 3, each node holding
/// 10,000 replicas (3,333,333 groups). 10,000 seeded trials each fail three distinct nodes chosen
/// uniformly. A trial is a data-loss event when some group had all three replicas on them.
/// Expect copysets to have at least 50 times fewer events than uniform random scatter of the same
/// groups (the copyset count floored at one, so zero events can't pass by dividing by zero), and
/// every node's liveness peers within 64.
#[test]
fn monte_carlo_copysets_lose_data_fifty_times_less_than_random_scatter() {
    const N: u64 = 1_000;
    const TRIALS: usize = 10_000;
    const REPLICAS_A_NODE: u64 = 10_000;
    let groups = N * REPLICAS_A_NODE / 3;
    let nodes = cell(50, 20);
    let sets = Copysets::generate(&nodes, spec(3, 2013)).unwrap();
    let peers = sets.peers();
    let most_peers = peers.values().map(BTreeSet::len).max().unwrap();
    assert_eq!(peers.len(), nodes.len(), "every node is in a copyset");
    assert!(most_peers <= MAX_PEERS, "{most_peers} peers");

    let key = |t: [u64; 3]| (t[0] * N + t[1]) * N + t[2];
    let mut faults = Rng(0x5EED_0000_0000_0001);
    let trials: Vec<u64> = (0..TRIALS).map(|_| key(faults.three(N))).collect();
    let failed: HashSet<u64> = trials.iter().copied().collect();
    let events = |hit: &HashSet<u64>| trials.iter().filter(|t| hit.contains(t)).count();

    let mut scatter = Rng(0x5CA7_7E40_0000_0001);
    let pair = |a: u64, b: u64| usize::try_from(a * N + b).unwrap();
    let mut seen_pairs = vec![false; pair(N, 0)];
    let mut hit_random = HashSet::new();
    for _ in 0..groups {
        let t = scatter.three(N);
        for (a, b) in [(t[0], t[1]), (t[0], t[2]), (t[1], t[2])] {
            seen_pairs[pair(a, b)] = true;
            seen_pairs[pair(b, a)] = true;
        }
        if failed.contains(&key(t)) {
            hit_random.insert(key(t));
        }
    }
    let random_peers = (0..N)
        .map(|a| (0..N).filter(|b| seen_pairs[pair(a, *b)]).count())
        .max()
        .unwrap();

    let mut hit_copysets = HashSet::new();
    for group in 0..groups {
        let set = sets.place(group).unwrap();
        let mut t = [set[0].0, set[1].0, set[2].0];
        t.sort_unstable();
        if failed.contains(&key(t)) {
            hit_copysets.insert(key(t));
        }
    }

    let random_events = events(&hit_random);
    let copyset_events = events(&hit_copysets);
    let ratio = random_events / copyset_events.max(1);
    println!(
        "monte carlo: {N} nodes, {groups} groups, {TRIALS} trials, {} copysets: random scatter {random_events} data-loss events (max peers {random_peers}), copysets {copyset_events} (max peers {most_peers}); ratio >= {ratio}x",
        sets.len()
    );
    assert!(
        random_events > 0,
        "random scatter lost nothing: the trials are vacuous"
    );
    assert!(
        random_events >= 50 * copyset_events.max(1),
        "random {random_events} vs copysets {copyset_events}"
    );
}

fn profile(cores: usize, memory: u64) -> MachineProfile {
    MachineProfile {
        cores,
        os_page_bytes: 4096,
        memory_limit_bytes: memory,
        l1d_bytes: None,
        l2_bytes: None,
        large_page_bytes: None,
        durability_kind: DurabilityKind::PosixFdatasync,
    }
}

const GIB: u64 = 1 << 30;

/// An 8-core, 64 GiB host with a 10 GbE NIC and an NVMe of 500,000 IOPS and 2 GB/s.
fn capacity() -> Capacity {
    Capacity::from_profile(
        &profile(8, 64 * GIB),
        Ceilings {
            nvme_iops: 500_000,
            nvme_bytes_per_s: 2_000_000_000,
            net_bytes_per_s: 1_250_000_000,
        },
    )
    .unwrap()
}

fn node(id: u64, live: bool) -> NodeState {
    NodeState {
        node: NodeId(id),
        capacity: capacity(),
        domain: FailureDomain {
            region: 0,
            az: 0,
            rack: u32::try_from(id).unwrap(),
            host: id,
            switch_fate_id: u32::try_from(id).unwrap(),
        },
        live,
    }
}

/// A follower's use; a leader's is `times` that on everything but memory (same data held).
fn follower() -> Usage {
    Usage {
        cpu_ns_per_s: 100_000_000,
        nvme_iops: 5_000,
        nvme_bytes_per_s: 20_000_000,
        net_bytes_per_s: 12_500_000,
        mem_bytes: GIB,
    }
}

fn leader(times: u64) -> Usage {
    let f = follower();
    Usage {
        cpu_ns_per_s: f.cpu_ns_per_s * times,
        nvme_iops: f.nvme_iops * times,
        nvme_bytes_per_s: f.nvme_bytes_per_s * times,
        net_bytes_per_s: f.net_bytes_per_s * times,
        mem_bytes: f.mem_bytes,
    }
}

fn group(id: u64, leader_on: u64, voters: &[u64], times: u64, bytes: u64) -> GroupState {
    GroupState {
        group: GroupId(id),
        leader: NodeId(leader_on),
        voters: voters.iter().map(|v| NodeId(*v)).collect(),
        as_leader: leader(times),
        as_follower: follower(),
        bytes,
        by_load: Some(Cut {
            at: 1 << 62,
            left: 1,
            right: 1,
        }),
    }
}

fn policy() -> Policy {
    Policy {
        level: DomainKind::Rack,
        window: Duration::from_secs(10),
    }
}

/// Apply `actions` to `groups` as the cell would carry them out.
fn carry_out(groups: &mut [GroupState], actions: &[RebalanceAction]) {
    for a in actions {
        match *a {
            RebalanceAction::TransferLeader { group, to, .. } => {
                groups.iter_mut().find(|g| g.group == group).unwrap().leader = to;
            }
            RebalanceAction::MoveReplica {
                group, from, to, ..
            } => {
                let g = groups.iter_mut().find(|g| g.group == group).unwrap();
                for v in g.voters.iter_mut().filter(|v| **v == from) {
                    *v = to;
                }
            }
            RebalanceAction::SplitRange { .. } => {}
        }
    }
}

/// Shares are read against the host's MachineProfile (AC: zero hardcoded capacities): two cores'
/// work on an eight-core host is 250,000 ppm; 16 GiB of 64 GiB is 250,000 ppm; a host that
/// measured no NIC is refused, typed.
#[test]
fn shares_are_read_against_the_hosts_own_capacity() {
    let share = capacity().share(Usage {
        cpu_ns_per_s: 2_000_000_000,
        mem_bytes: 16 * GIB,
        ..Usage::default()
    });
    assert_eq!(share.cpu_frac, 250_000);
    assert_eq!(share.mem_frac, 250_000);
    assert_eq!(share.dominant(), 250_000);
    assert_eq!(
        Capacity::from_profile(
            &profile(8, 64 * GIB),
            Ceilings {
                nvme_iops: 1,
                nvme_bytes_per_s: 1,
                net_bytes_per_s: 0,
            },
        ),
        Err(CapacityRefusal::Unmeasured(Dimension::NetBandwidth))
    );
}

/// S14.3.2 (AC: leader transfers first): three groups led by node 1 with a 10x read/write
/// hotspot, their followers on idle nodes 2 to 6. Expect exactly two leaders transferred off
/// node 1, each to one of that group's own followers, no replica moved and no range split, no
/// byte copied; and, the transfers carried out, a second plan that takes nothing back.
#[test]
fn s14_3_2_a_hotspot_moves_leaders_before_any_byte() {
    let nodes: Vec<NodeState> = (1..=6).map(|i| node(i, true)).collect();
    let mut groups = vec![
        group(10, 1, &[1, 2, 3], 10, GIB),
        group(11, 1, &[1, 4, 5], 10, GIB),
        group(12, 1, &[1, 6, 2], 10, GIB),
    ];
    let plan = rebalance(&nodes, &groups, policy()).unwrap();
    let transfers: Vec<_> = plan
        .actions
        .iter()
        .filter_map(|a| match a {
            RebalanceAction::TransferLeader { group, from, to } => Some((*group, *from, *to)),
            _ => None,
        })
        .collect();
    assert_eq!(transfers.len(), 2, "{plan:?}");
    for (g, from, to) in &transfers {
        assert_eq!(*from, NodeId(1));
        let voters = &groups.iter().find(|x| x.group == *g).unwrap().voters;
        assert!(voters.contains(to) && *to != NodeId(1), "{g:?} to {to:?}");
    }
    assert_eq!(plan.actions.len(), 2, "{plan:?}");
    assert_eq!(
        plan.actions
            .iter()
            .map(RebalanceAction::bytes_copied)
            .sum::<u64>(),
        0
    );

    carry_out(&mut groups, &plan.actions);
    let again = rebalance(&nodes, &groups, policy()).unwrap();
    assert!(again.actions.is_empty(), "{again:?}");
}

/// AC (moves gated by quorum and cost): node 1 holds five hot follower replicas of small groups
/// (their leaders elsewhere) and nodes 5 and 6 are idle. Expect a replica moved off node 1 onto
/// an idle node outside the group, copying the group's bytes; with one of that group's other
/// voters down, expect no move of it and a typed `Degraded` hold naming the down voter; and with
/// the groups' bytes too large to copy within what the move relieves, no move at all.
#[test]
fn replica_moves_are_gated_by_quorum_and_by_cost() {
    let mut nodes: Vec<NodeState> = (1..=6).map(|i| node(i, true)).collect();
    let hot_follower = |id: u64, bytes: u64| GroupState {
        as_follower: leader(10),
        as_leader: leader(10),
        ..group(id, 2, &[1, 2, 3], 1, bytes)
    };
    let groups: Vec<GroupState> = (20..25).map(|id| hot_follower(id, 64 << 20)).collect();
    let plan = rebalance(&nodes, &groups, policy()).unwrap();
    let moved: Vec<_> = plan
        .actions
        .iter()
        .filter_map(|a| match a {
            RebalanceAction::MoveReplica {
                group,
                from,
                to,
                bytes,
            } => Some((*group, *from, *to, *bytes)),
            _ => None,
        })
        .collect();
    assert!(!moved.is_empty(), "{plan:?}");
    for (_, from, to, bytes) in &moved {
        assert!(*from == NodeId(1) || *from == NodeId(2) || *from == NodeId(3));
        assert!(![NodeId(1), NodeId(2), NodeId(3)].contains(to), "{to:?}");
        assert_eq!(*bytes, 64 << 20);
    }

    nodes[2].live = false;
    let plan = rebalance(&nodes, &groups, policy()).unwrap();
    assert!(
        !plan
            .actions
            .iter()
            .any(|a| matches!(a, RebalanceAction::MoveReplica { .. })),
        "{plan:?}"
    );
    assert!(plan.held.contains(&Held::Degraded {
        group: GroupId(20),
        down: NodeId(3)
    }));

    nodes[2].live = true;
    let heavy: Vec<GroupState> = (20..25).map(|id| hot_follower(id, 1 << 40)).collect();
    let plan = rebalance(&nodes, &heavy, policy()).unwrap();
    assert!(
        !plan
            .actions
            .iter()
            .any(|a| matches!(a, RebalanceAction::MoveReplica { .. })),
        "{plan:?}"
    );
}

/// AC (moves keep fates disjoint): nodes 4 and 5 share rack 3 with voter 3. Expect a replica moved
/// off hot node 1 to land on node 6, never on a node of a staying voter's rack.
#[test]
fn a_move_never_lands_on_a_staying_voters_fate() {
    let mut nodes: Vec<NodeState> = (1..=6).map(|i| node(i, true)).collect();
    for n in nodes.iter_mut().filter(|n| n.node.0 == 4 || n.node.0 == 5) {
        n.domain.rack = 3;
        n.domain.switch_fate_id = 3;
    }
    let groups: Vec<GroupState> = (30..35)
        .map(|id| GroupState {
            as_follower: leader(10),
            as_leader: leader(10),
            ..group(id, 2, &[1, 2, 3], 1, 64 << 20)
        })
        .collect();
    let plan = rebalance(&nodes, &groups, policy()).unwrap();
    let targets: BTreeSet<NodeId> = plan
        .actions
        .iter()
        .filter_map(|a| match a {
            RebalanceAction::MoveReplica { to, .. } => Some(*to),
            _ => None,
        })
        .collect();
    assert!(!targets.is_empty(), "{plan:?}");
    assert_eq!(targets, BTreeSet::from([NodeId(6)]));
}

/// AC (split last): one group whose leader alone uses 1.5 times its host's cores, followers on two
/// other nodes. No transfer can help without overshooting and a leader's replica isn't moved, so
/// expect a split at its measured load's middle, and nothing else.
#[test]
fn a_group_past_its_hosts_capacity_splits_last() {
    let nodes: Vec<NodeState> = (1..=3).map(|i| node(i, true)).collect();
    let mut g = group(40, 1, &[1, 2, 3], 1, GIB);
    g.as_leader.cpu_ns_per_s = 12_000_000_000;
    g.by_load = Some(Cut {
        at: 777,
        left: 5,
        right: 5,
    });
    let plan = rebalance(&nodes, &[g], policy()).unwrap();
    assert_eq!(
        plan.actions,
        vec![RebalanceAction::SplitRange {
            group: GroupId(40),
            at: 777
        }]
    );
}

/// Input naming a voter the cell doesn't have is refused, typed, rather than planned on.
#[test]
fn a_group_on_an_unknown_node_is_refused() {
    let nodes: Vec<NodeState> = (1..=3).map(|i| node(i, true)).collect();
    let g = group(50, 1, &[1, 2, 9], 2, GIB);
    assert!(matches!(
        rebalance(&nodes, &[g], policy()),
        Err(
            amphora::placement::shard_manager::ShardRefusal::UnknownNode {
                node: NodeId(9),
                ..
            }
        )
    ));
}
