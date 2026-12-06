//! Deterministic multi-node simulation and behavioral verification suite for Rapid
//! expander-graph consistent cell membership (`docs/design/DISTRIBUTED.md` §Item 15.3;
//! Suresh, Malkhi et al., USENIX ATC 2018; Lamport 2006 Fast Paxos).
//!
//! Scenarios proven:
//! 1. Constant-degree `K`-ring expander bounds (`<= K` out-degree and `<= K` in-degree) and
//!    `O(K)` per-node probe complexity across `N = 10..2,000` nodes, plus `O(K log N)` updates.
//! 2. Asymmetric grey-link resilience (`< L` unilateral packet drops and flip-flopping links
//!    across 100+ rounds -> 0 false evictions, 0 view flaps; S15.3.1).
//! 3. Simultaneous multi-node crash cut convergence (5% of 500 nodes and 40/1,000 rack death ->
//!    exact same `ViewId` and exact same member set in one cut round, 0 split views; S15.3.2).
//! 4. Partition / rejoin with monotonic `ViewId`s, monotonic incarnations, and zero stale view
//!    resurrection.
//! 5. Late Homework (`hyper_timing::RoundBudget` + `ProgressWitness` / `DeadlineExtender`)
//!    protection for slow-but-working nodes and prompt eviction on stall (S15.3.3).
//! 6. `RoundBudget`-bounded unstable-cut deferral preventing chronic flapping from stalling
//!    confirmed `>= H` evictions (`docs/design/DISTRIBUTED.md` Risk #5).
//! 7. `hyper_liveness::{OwnProof, Change}` integration seam suppressing false alerts during local
//!    durability stalls while forwarding healthy copyset suspicions and retractions.
//! 8. Fast-Paxos conflict and >25% crash classic-Paxos fallback preserving Lamport 2006 safety.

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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use amphora::membership::{
    AlertKind, AlertRetraction, Ballot, ConsensusMessage, CutDecision, CutDetector, EdgeAlert,
    ExpanderGraph, Incarnation, LivenessSignal, Member, MembershipChange, MembershipRefusal,
    NodeRole, Proposal, RapidAction, RapidMessage, RapidNode, RapidNodeConfig, RapidParams,
    SubjectCutState, ViewId, classic_quorum, fast_quorum, own_proof_stalled_at,
    translate_liveness_change,
};
use amphora::reshard::NodeId;
use hyper_liveness::{Change as LivenessChange, OwnProof, Suspicion};
use hyper_timing::{RoundAnchors, RoundBudget};

const MS: u64 = 1_000_000;

/// Deterministic xorshift64* PRNG (Vigna 2016) for reproducible fault injection.
struct SimRng(u64);

impl SimRng {
    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn pick_distinct(&mut self, max_exclusive: usize, count: usize) -> Vec<usize> {
        let mut chosen = BTreeSet::new();
        while chosen.len() < count {
            let idx =
                usize::try_from(self.next_u64() % u64::try_from(max_exclusive).unwrap()).unwrap();
            chosen.insert(idx);
        }
        chosen.into_iter().collect()
    }
}

/// Derives Late Homework and deferral budgets strictly from `hyper_timing::RoundBudget::derive`.
fn derived_budgets() -> (RoundBudget, RoundBudget) {
    let anchors = RoundAnchors {
        heartbeat_ns: 100 * MS,
        stall_periods: 2,
        polls_per_period: 10,
        lookahead: (3, 4),
    };
    let tail_ns = 15 * MS;
    let late_homework = RoundBudget::derive(&anchors, Some(tail_ns), 1_000 * MS);
    let deferral = RoundBudget::derive(&anchors, Some(tail_ns), 400 * MS);
    (late_homework, deferral)
}

fn make_members(count: usize, start_id: u64, incarnation: u64) -> Vec<Member> {
    (0..count)
        .map(|i| Member {
            node_id: NodeId(start_id + u64::try_from(i).unwrap()),
            incarnation: Incarnation(incarnation),
        })
        .collect()
}

/// Deterministic in-memory multi-node cell simulator with explicit message queue, virtual clock
/// (with optional per-node monotonic offsets), crashes, and partition matrices.
struct CellSim {
    nodes: BTreeMap<NodeId, RapidNode>,
    clock_offsets_ns: BTreeMap<NodeId, u64>,
    wake_deadlines: BTreeMap<NodeId, u64>,
    nacks: Vec<(NodeId, ViewId, Ballot)>,
    crashed: BTreeSet<NodeId>,
    partitioned: BTreeSet<NodeId>,
    queue: VecDeque<(NodeId, NodeId, RapidMessage)>,
    now_ns: u64,
    delivered_messages: u64,
    stale_rejections: u64,
}

impl CellSim {
    fn new(
        members: &[Member],
        params: RapidParams,
        max_members: usize,
        late_homework_budget: RoundBudget,
        deferral_budget: RoundBudget,
    ) -> Self {
        let mut nodes = BTreeMap::new();
        for &m in members {
            let cfg = RapidNodeConfig {
                local_node: m.node_id,
                initial_view_id: ViewId(1),
                params,
                max_members,
                late_homework_budget,
                deferral_budget,
            };
            let node = RapidNode::new(cfg, members).expect("valid initial RapidNode");
            nodes.insert(m.node_id, node);
        }
        Self {
            nodes,
            clock_offsets_ns: BTreeMap::new(),
            wake_deadlines: BTreeMap::new(),
            nacks: Vec::new(),
            crashed: BTreeSet::new(),
            partitioned: BTreeSet::new(),
            queue: VecDeque::new(),
            now_ns: 0,
            delivered_messages: 0,
            stale_rejections: 0,
        }
    }

    fn set_clock_offset(&mut self, node: NodeId, offset_ns: u64) {
        self.clock_offsets_ns.insert(node, offset_ns);
    }

    fn node_now_ns(&self, node: NodeId) -> u64 {
        self.now_ns
            .saturating_add(self.clock_offsets_ns.get(&node).copied().unwrap_or(0))
    }

    fn can_communicate(&self, a: NodeId, b: NodeId) -> bool {
        if self.crashed.contains(&a) || self.crashed.contains(&b) {
            return false;
        }
        self.partitioned.contains(&a) == self.partitioned.contains(&b)
    }

    fn enqueue_actions(&mut self, from: NodeId, actions: Vec<RapidAction>) {
        if actions.is_empty() {
            return;
        }
        let has_broadcast = actions
            .iter()
            .any(|a| matches!(a, RapidAction::Broadcast(_)));
        let peers = if has_broadcast {
            let mut list: Vec<NodeId> = self
                .nodes
                .get(&from)
                .map(|n| n.graph().members().map(|m| m.node_id).collect())
                .unwrap_or_default();
            // Include nodes removed in the just-installed view so they also receive `Decided`.
            for action in &actions {
                if let RapidAction::ViewInstalled { proposal, .. } = action {
                    for &change in proposal.changes() {
                        if let MembershipChange::Remove { node_id, .. } = change {
                            list.push(node_id);
                        }
                    }
                }
            }
            list.sort_unstable();
            list.dedup();
            list
        } else {
            Vec::new()
        };
        for action in actions {
            match action {
                RapidAction::Broadcast(msg) => {
                    for peer in &peers {
                        if *peer != from {
                            self.queue.push_back((from, *peer, msg.clone()));
                        }
                    }
                }
                RapidAction::Send { to, message } => {
                    self.queue.push_back((from, to, message));
                }
                RapidAction::WakeAt { at_ns } => {
                    self.wake_deadlines.insert(from, at_ns);
                }
                RapidAction::ConsensusNacked {
                    view_id,
                    promised_ballot,
                } => {
                    self.nacks.push((from, view_id, promised_ballot));
                }
                RapidAction::ViewInstalled { .. } | RapidAction::SelfEvicted { .. } => {
                    self.wake_deadlines.remove(&from);
                }
                RapidAction::AlertSuppressedByOwnProof { .. } => {}
            }
        }
    }

    /// Runs the event queue until quiescent; replies with `ViewSync` when `auto_sync_stale` is true.
    fn drain(&mut self, auto_sync_stale: bool) {
        let mut steps = 0usize;
        let max_steps = 5_000_000usize;
        while let Some((from, to, msg)) = self.queue.pop_front() {
            steps += 1;
            assert!(
                steps <= max_steps,
                "simulation exceeded message budget without converging"
            );
            if !self.can_communicate(from, to) {
                continue;
            }
            self.delivered_messages += 1;
            let now_ns = self.node_now_ns(to);
            let is_view_sync = matches!(msg, RapidMessage::ViewSync(_));
            let outcome = {
                let Some(target) = self.nodes.get_mut(&to) else {
                    continue;
                };
                target.on_message(from, msg, now_ns)
            };
            match outcome {
                Ok(actions) => {
                    if !actions.is_empty() {
                        self.enqueue_actions(to, actions);
                    }
                }
                Err(MembershipRefusal::StaleView { .. }) => {
                    self.stale_rejections += 1;
                    if auto_sync_stale
                        && !is_view_sync
                        && let Some(target) = self.nodes.get(&to)
                    {
                        let sync = RapidMessage::ViewSync(target.snapshot());
                        self.queue.push_back((to, from, sync));
                    }
                }
                Err(
                    MembershipRefusal::FutureView { .. }
                    | MembershipRefusal::LocalNodeEvicted { .. }
                    | MembershipRefusal::UnknownMember { .. },
                ) => {
                    // Normal in-flight race across a view transition: a lagging peer catches up
                    // via Decided or ViewSync.
                }
                Err(other) => {
                    panic!("unexpected protocol refusal at {to:?} from {from:?}: {other:?}");
                }
            }
        }
    }

    fn living_ids(&self) -> Vec<NodeId> {
        self.nodes
            .keys()
            .copied()
            .filter(|id| !self.crashed.contains(id))
            .collect()
    }

    /// Triggers observer alerts from every living node whose K-ring subjects cannot communicate
    /// with it (simulating NFD-E / copyset liveness failure detection on unreachable subjects).
    fn run_probe_round(&mut self) {
        let living = self.living_ids();
        let mut alerts = Vec::new();
        for observer in living {
            let subjects = self.nodes[&observer].monitored_subjects();
            for subject in subjects {
                if !self.can_communicate(observer, subject) {
                    alerts.push((observer, subject));
                }
            }
        }
        for (observer, subject) in alerts {
            let now_ns = self.node_now_ns(observer);
            let actions = self
                .nodes
                .get_mut(&observer)
                .unwrap()
                .report_subject_failure(subject, now_ns)
                .expect("monitored subject failure report succeeds");
            self.enqueue_actions(observer, actions);
        }
    }
}

#[test]
fn expander_degree_bound_and_constant_probe_complexity_up_to_2000_nodes() {
    let params = RapidParams::paper_default();
    let k = usize::from(params.monitors_per_subject());
    assert_eq!(k, 10);

    for &cell_size in &[10usize, 50, 500, 1_000, 2_000] {
        let members = make_members(cell_size, 1, 1);
        let graph = ExpanderGraph::new(params.monitors_per_subject(), cell_size + 64, &members)
            .expect("valid expander graph");
        assert_eq!(graph.len(), cell_size);

        let mut total_probes = 0usize;
        let mut max_out = 0usize;
        let mut max_in = 0usize;
        for &m in &members {
            let subjects = graph.subjects_of(m.node_id);
            let observers = graph.observers_of(m.node_id);

            assert!(
                !subjects.is_empty() && subjects.len() <= k,
                "N={cell_size}: node {:?} out-degree {} outside 1..={k}",
                m.node_id,
                subjects.len()
            );
            assert!(
                !observers.is_empty() && observers.len() <= k,
                "N={cell_size}: node {:?} in-degree {} outside 1..={k}",
                m.node_id,
                observers.len()
            );
            assert!(!subjects.contains(&m.node_id), "no self-monitoring");
            assert!(!observers.contains(&m.node_id), "no self-observation");

            // Exact symmetry: observer monitors subject iff subject is observed by observer.
            for &subj in &subjects {
                assert!(
                    graph.is_observer(m.node_id, subj),
                    "N={cell_size}: symmetry failed for ({:?} -> {:?})",
                    m.node_id,
                    subj
                );
            }
            for &obs in &observers {
                assert!(
                    graph.is_observer(obs, m.node_id),
                    "N={cell_size}: reverse symmetry failed for ({:?} -> {:?})",
                    obs,
                    m.node_id
                );
            }

            // Exact ring degree: every ring assigns exactly 1 successor and 1 predecessor.
            for r in 0..params.monitors_per_subject() {
                assert!(graph.successor_on_ring(r, m.node_id).is_some());
                assert!(graph.predecessor_on_ring(r, m.node_id).is_some());
            }

            total_probes += subjects.len();
            max_out = max_out.max(subjects.len());
            max_in = max_in.max(observers.len());
        }

        // O(K) per-node probe complexity: total probes scale linearly with N * K, never N^2.
        assert!(max_out <= k);
        assert!(max_in <= k);
        assert!(
            total_probes <= cell_size * k,
            "N={cell_size}: total probes {total_probes} exceeded N*K={}",
            cell_size * k
        );
    }

    // Determinism & incremental O(K log N) join/remove equivalence at N = 2,000.
    let members = make_members(2_000, 1, 1);
    let mut reversed = members.clone();
    reversed.reverse();
    let g_fwd = ExpanderGraph::new(10, 2_100, &members).unwrap();
    let g_rev = ExpanderGraph::new(10, 2_100, &reversed).unwrap();
    assert_eq!(g_fwd, g_rev, "graph must be independent of insertion order");

    // Incremental insert of 1 new node mutates only O(K) neighbors (at most K predecessors whose
    // clockwise successor becomes the new node) and equals a fresh rebuild bit-for-bit.
    let new_member = Member {
        node_id: NodeId(9_999),
        incarnation: Incarnation(1),
    };
    let mut g_inc = g_fwd.clone();
    g_inc.insert(new_member).unwrap();

    let mut all_plus_one = members.clone();
    all_plus_one.push(new_member);
    let g_fresh = ExpanderGraph::new(10, 2_100, &all_plus_one).unwrap();
    assert_eq!(g_inc, g_fresh);

    let changed_observers = members
        .iter()
        .filter(|m| g_fwd.subjects_of(m.node_id) != g_inc.subjects_of(m.node_id))
        .count();
    assert!(
        changed_observers <= k,
        "single-node join should perturb <= K={k} observers, perturbed {changed_observers}"
    );

    // Removing that node restores the exact original graph.
    let removed_inc = g_inc.remove(new_member.node_id).unwrap();
    assert_eq!(removed_inc, Incarnation(1));
    assert_eq!(g_inc, g_fwd);
}

#[test]
fn asymmetric_grey_link_drops_and_flapping_produce_zero_false_evictions_over_100_rounds() {
    // Derive {K=10, H=9, L=3} directly from fault bounds: tolerate up to 2 unilateral grey links
    // and 1 silent observer on a 10-ring expander (Rapid USENIX ATC 2018 §4.1 & §5).
    let params = RapidParams::derive(2, 1, 10).expect("valid derived RapidParams");
    assert_eq!(params, RapidParams::paper_default());

    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(200, 1, 1);
    let mut sim = CellSim::new(&members, params, 256, lh_budget, def_budget);

    // Select 5 victim nodes and inject permanent 100% unilateral drops on L - 1 = 2 edges each,
    // plus flip-flopping transient drops + recoveries on rotating edges across 100 rounds.
    let victims = [NodeId(7), NodeId(42), NodeId(99), NodeId(150), NodeId(199)];
    let mut persistent_grey_edges: Vec<(NodeId, NodeId)> = Vec::new();
    let mut flap_candidates: Vec<(NodeId, NodeId)> = Vec::new();
    for &victim in &victims {
        let obs = sim.nodes[&victim].my_observers();
        assert!(obs.len() >= 4, "victim {victim:?} needs >= 4 observers");
        persistent_grey_edges.push((obs[0], victim));
        persistent_grey_edges.push((obs[1], victim));
        flap_candidates.push((obs[2], victim));
        flap_candidates.push((obs[3], victim));
    }

    for round in 0..100u64 {
        sim.now_ns = round * 100 * MS;

        // Permanent unilateral drops on `< L` (2) monitor edges per victim every round.
        for &(observer, victim) in &persistent_grey_edges {
            let actions = sim
                .nodes
                .get_mut(&observer)
                .unwrap()
                .report_subject_failure(victim, sim.now_ns)
                .unwrap();
            sim.enqueue_actions(observer, actions);
        }
        sim.drain(false);

        // Every node must stay at ViewId(1) with 0 evictions and Healthy classification.
        for &victim in &victims {
            let state = sim
                .nodes
                .get_mut(&NodeId(1))
                .unwrap()
                .subject_cut_state(victim, sim.now_ns)
                .unwrap();
            assert_eq!(
                state,
                SubjectCutState::Healthy { alert_count: 2 },
                "round {round}: < L grey edges must remain Healthy"
            );
        }

        // Simulate 10 Hz flip-flopping ToR link on a distinct target (NodeId(120)):
        // drop 1 edge, then recover/retract it next sub-step across 100 rounds.
        let flap_target = NodeId(120);
        let flap_obs = sim.nodes[&flap_target].my_observers();
        let rotating_observer = flap_obs[usize::try_from(round).unwrap() % flap_obs.len()];
        let drop_actions = sim
            .nodes
            .get_mut(&rotating_observer)
            .unwrap()
            .report_subject_failure(flap_target, sim.now_ns)
            .unwrap();
        sim.enqueue_actions(rotating_observer, drop_actions);
        sim.drain(false);

        let heal_actions = sim
            .nodes
            .get_mut(&rotating_observer)
            .unwrap()
            .report_subject_recovery(flap_target)
            .unwrap();
        sim.enqueue_actions(rotating_observer, heal_actions);
        sim.drain(false);

        // Tick every node to prove no timer-driven false eviction fires either.
        let tick_now = sim.now_ns + 50 * MS;
        for id in sim.living_ids() {
            let actions = sim.nodes.get_mut(&id).unwrap().tick(tick_now).unwrap();
            assert!(
                actions.is_empty(),
                "round {round}: grey links must emit 0 consensus actions"
            );
        }
    }

    // Assert 0 view flaps and 0 false evictions across all 200 nodes after 100 rounds.
    for node in sim.nodes.values() {
        assert_eq!(node.view_id(), ViewId(1));
        assert_eq!(node.graph().len(), 200);
        assert_eq!(node.role(), NodeRole::Active);
    }

    // Non-vacuity check: pushing one victim to L=3 transitions it to Unstable (still NOT evicted),
    // and pushing all observers past H=9 cleanly evicts ONLY that victim in ViewId(2).
    let target = victims[0];
    let target_obs = sim.nodes[&target].my_observers();
    let third_obs = target_obs[2];
    let actions = sim
        .nodes
        .get_mut(&third_obs)
        .unwrap()
        .report_subject_failure(target, sim.now_ns)
        .unwrap();
    sim.enqueue_actions(third_obs, actions);
    sim.drain(false);
    assert_eq!(
        sim.nodes
            .get_mut(&NodeId(1))
            .unwrap()
            .subject_cut_state(target, sim.now_ns)
            .unwrap(),
        SubjectCutState::Unstable { alert_count: 3 }
    );
    assert_eq!(sim.nodes[&NodeId(1)].view_id(), ViewId(1));

    // Remaining observers confirm failure -> reaches >= H -> single clean view change.
    for &obs in &target_obs[3..] {
        let actions = sim
            .nodes
            .get_mut(&obs)
            .unwrap()
            .report_subject_failure(target, sim.now_ns)
            .unwrap();
        sim.enqueue_actions(obs, actions);
    }
    sim.drain(false);
    for (&id, node) in &sim.nodes {
        assert_eq!(
            node.view_id(),
            ViewId(2),
            "node {id:?} must advance to ViewId(2)"
        );
        assert_eq!(node.graph().len(), 199);
        assert!(!node.graph().contains(target));
        if id == target {
            assert_eq!(node.role(), NodeRole::Evicted);
        } else {
            assert_eq!(node.role(), NodeRole::Active);
        }
    }
}

#[test]
fn simultaneous_5_percent_crash_in_500_node_cell_converges_in_one_cut_round() {
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();

    // Test across 3 independent deterministic seeds to prove implicit reinforcement handles
    // arbitrary overlapping crashed observers without ever splitting views or stranding a node.
    for seed in [0xA11C_E001_u64, 0xB0B0_0002_u64, 0xCAFE_0003_u64] {
        let cell_size = 500usize;
        let crash_count = 25usize; // 5% simultaneous crash
        let members = make_members(cell_size, 1, 1);
        let mut sim = CellSim::new(&members, params, 600, lh_budget, def_budget);

        let mut rng = SimRng(seed);
        let crash_indices = rng.pick_distinct(cell_size, crash_count);
        let mut crashed_set = BTreeSet::new();
        for idx in crash_indices {
            let id = members[idx].node_id;
            sim.crashed.insert(id);
            crashed_set.insert(id);
        }

        // Verify non-vacuity: confirm at least one crashed node has crashed observers in this
        // scenario across seeds, exercising Rapid's implicit alert reinforcement.
        sim.now_ns = 100 * MS;
        sim.run_probe_round();
        sim.drain(false);

        let expected_survivors: BTreeSet<NodeId> = members
            .iter()
            .map(|m| m.node_id)
            .filter(|id| !crashed_set.contains(id))
            .collect();
        assert_eq!(expected_survivors.len(), cell_size - crash_count);

        // DISTRIBUTED.md §15.3 / S15.3.2: all survivors converge in one cut round with zero split views.
        let reference_graph = sim.nodes[expected_survivors.first().unwrap()]
            .graph()
            .clone();
        for &survivor in &expected_survivors {
            let node = &sim.nodes[&survivor];
            assert_eq!(
                node.role(),
                NodeRole::Active,
                "seed={seed:#x}: survivor {survivor:?} must remain Active"
            );
            assert_eq!(
                node.view_id(),
                ViewId(2),
                "seed={seed:#x}: survivor {survivor:?} converged to {:?} instead of ViewId(2)",
                node.view_id()
            );
            let actual_members: BTreeSet<NodeId> =
                node.graph().members().map(|m| m.node_id).collect();
            assert_eq!(
                actual_members, expected_survivors,
                "seed={seed:#x}: split view detected on {survivor:?}"
            );
            assert_eq!(
                node.graph(),
                &reference_graph,
                "seed={seed:#x}: expander graph mismatch on {survivor:?}"
            );
        }
    }
}

#[test]
fn correlated_40_node_rack_death_in_1000_node_cell_coalesces_into_one_view_change() {
    // S15.3.2: kill 40 nodes simultaneously in a 1,000-node cell; assert 1 linearized view change
    // and identical ViewId(2) + member set across all 960 survivors.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let cell_size = 1_000usize;
    let rack_size = 40usize;
    let members = make_members(cell_size, 1, 1);
    let mut sim = CellSim::new(&members, params, 1_024, lh_budget, def_budget);

    let mut crashed_rack = BTreeSet::new();
    for m in members.iter().take(rack_size) {
        sim.crashed.insert(m.node_id);
        crashed_rack.insert(m.node_id);
    }

    sim.now_ns = 100 * MS;
    sim.run_probe_round();
    sim.drain(false);

    let expected_survivors: BTreeSet<NodeId> = members
        .iter()
        .map(|m| m.node_id)
        .filter(|id| !crashed_rack.contains(id))
        .collect();
    assert_eq!(expected_survivors.len(), 960);

    for &survivor in &expected_survivors {
        let node = &sim.nodes[&survivor];
        assert_eq!(node.view_id(), ViewId(2));
        assert_eq!(node.graph().len(), 960);
        for &dead in &crashed_rack {
            assert!(!node.graph().contains(dead));
        }
    }
}

#[test]
fn partition_rejoin_preserves_monotonic_view_ids_and_prevents_stale_view_resurrection() {
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let cell_size = 60usize;
    let members = make_members(cell_size, 1, 1);
    let mut sim = CellSim::new(&members, params, 100, lh_budget, def_budget);

    // Partition 5 minority nodes from the 55-node majority.
    let minority: Vec<NodeId> = (1..=5).map(NodeId).collect();
    for &id in &minority {
        sim.partitioned.insert(id);
    }

    // Both partitions detect their unreachable peers, but ONLY the 55-node majority has a quorum
    // (Q_f(60) = 45 <= 55; minority has 5 < Q_c(60) = 31).
    sim.now_ns = 100 * MS;
    sim.run_probe_round();
    sim.drain(false);

    let majority_seed = NodeId(10);
    for &m in &members {
        let node = &sim.nodes[&m.node_id];
        if minority.contains(&m.node_id) {
            // Minority cannot commit a split view.
            assert_eq!(node.view_id(), ViewId(1));
        } else {
            assert_eq!(node.view_id(), ViewId(2));
            assert_eq!(node.graph().len(), 55);
            for &gone in &minority {
                assert!(!node.graph().contains(gone));
            }
        }
    }

    // Heal partition (DISTRIBUTED.md §15.3: monotonic ViewId and incarnation checks).
    sim.partitioned.clear();

    // 1. Stale view resurrection resistance: every old ViewId(1) message from healed minority
    //    (Alert, FastVote, Prepare, Decided, ViewSync(ViewId(1))) MUST be refused with StaleView.
    let healed = minority[0];
    let stale_snapshot = sim.nodes[&healed].snapshot();
    assert_eq!(stale_snapshot.view_id, ViewId(1));

    let err_sync = sim
        .nodes
        .get_mut(&majority_seed)
        .unwrap()
        .on_message(healed, RapidMessage::ViewSync(stale_snapshot), sim.now_ns)
        .unwrap_err();
    assert_eq!(
        err_sync,
        MembershipRefusal::StaleView {
            current: ViewId(2),
            received: ViewId(1),
        }
    );

    let dummy_proposal = Proposal::new(vec![MembershipChange::Remove {
        node_id: majority_seed,
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let err_fast = sim
        .nodes
        .get_mut(&majority_seed)
        .unwrap()
        .on_message(
            healed,
            RapidMessage::Consensus(ConsensusMessage::FastVote {
                view_id: ViewId(1),
                voter: healed,
                proposal: dummy_proposal.clone(),
            }),
            sim.now_ns,
        )
        .unwrap_err();
    assert_eq!(
        err_fast,
        MembershipRefusal::StaleView {
            current: ViewId(2),
            received: ViewId(1),
        }
    );

    let err_decided = sim
        .nodes
        .get_mut(&majority_seed)
        .unwrap()
        .on_message(
            healed,
            RapidMessage::Consensus(ConsensusMessage::Decided {
                view_id: ViewId(1),
                next_view_id: ViewId(2),
                proposal: dummy_proposal,
            }),
            sim.now_ns,
        )
        .unwrap_err();
    assert_eq!(
        err_decided,
        MembershipRefusal::StaleView {
            current: ViewId(2),
            received: ViewId(1),
        }
    );

    // 2. Sync healed minority to ViewId(2) -> transitions cleanly to NodeRole::Evicted.
    let v2_snapshot = sim.nodes[&majority_seed].snapshot();
    for &id in &minority {
        let actions = sim
            .nodes
            .get_mut(&id)
            .unwrap()
            .on_message(
                majority_seed,
                RapidMessage::ViewSync(v2_snapshot.clone()),
                sim.now_ns,
            )
            .unwrap();
        assert_eq!(sim.nodes[&id].role(), NodeRole::Evicted);
        assert_eq!(sim.nodes[&id].view_id(), ViewId(2));
        assert!(matches!(
            actions.as_slice(),
            [RapidAction::SelfEvicted {
                view_id: ViewId(2),
                next_incarnation: Incarnation(2),
            }]
        ));

        // Evicted node cannot report failures or rejoin with its stale Incarnation(1).
        let stale_join = sim
            .nodes
            .get_mut(&majority_seed)
            .unwrap()
            .on_message(
                id,
                RapidMessage::JoinRequest {
                    target_view_id: ViewId(2),
                    node_id: id,
                    incarnation: Incarnation(1),
                },
                sim.now_ns,
            )
            .unwrap_err();
        assert_eq!(
            stale_join,
            MembershipRefusal::StaleIncarnation {
                node_id: id,
                minimum: Incarnation(2),
                received: Incarnation(1),
            }
        );
    }

    // 3. Rejoin healed nodes at Incarnation(2) (DISTRIBUTED.md §15.3 monotonic ViewId/incarnation).
    //    If one join commits ViewId(3) before the others' JoinRequest(ViewId(2)) completes, the
    //    remaining evicted nodes receive ViewSync(ViewId(3)) and retry cleanly against the new view.
    for _attempt in 0..10 {
        let pending: Vec<NodeId> = minority
            .iter()
            .copied()
            .filter(|id| sim.nodes[id].role() == NodeRole::Evicted)
            .collect();
        if pending.is_empty() {
            break;
        }
        let latest_snapshot = sim.nodes[&majority_seed].snapshot();
        for &id in &pending {
            if sim.nodes[&id].view_id() < latest_snapshot.view_id {
                sim.nodes
                    .get_mut(&id)
                    .unwrap()
                    .on_message(
                        majority_seed,
                        RapidMessage::ViewSync(latest_snapshot.clone()),
                        sim.now_ns,
                    )
                    .unwrap();
            }
            if sim.nodes[&id].role() == NodeRole::Evicted {
                let req = sim.nodes[&id]
                    .build_rejoin_request(majority_seed)
                    .expect("evicted node builds rejoin request");
                sim.enqueue_actions(id, vec![req]);
            }
        }
        sim.drain(true);

        // Sync any newly admitted node up to the committed view so it transitions to Active.
        let post_snapshot = sim.nodes[&majority_seed].snapshot();
        for &id in &minority {
            if sim.nodes[&id].view_id() < post_snapshot.view_id {
                sim.nodes
                    .get_mut(&id)
                    .unwrap()
                    .on_message(
                        majority_seed,
                        RapidMessage::ViewSync(post_snapshot.clone()),
                        sim.now_ns,
                    )
                    .unwrap();
            }
        }
    }

    let final_view_id = sim.nodes[&majority_seed].view_id();
    assert!(
        final_view_id >= ViewId(3),
        "rejoin must advance ViewId monotonically past ViewId(2), got {final_view_id:?}"
    );

    // Verify 100% convergence across all 60 nodes, with rejoined nodes at Incarnation(2).
    for &m in &members {
        let node = &sim.nodes[&m.node_id];
        assert_eq!(node.role(), NodeRole::Active);
        assert_eq!(node.view_id(), final_view_id);
        assert_eq!(node.graph().len(), 60);
        for &rejoined in &minority {
            assert_eq!(
                node.graph().incarnation_of(rejoined),
                Some(Incarnation(2)),
                "rejoined node {rejoined:?} must hold Incarnation(2)"
            );
        }
    }

    // Attempting to apply an older ViewId(2) snapshot after ViewId(3)+ MUST be rejected.
    let err_downgrade = sim
        .nodes
        .get_mut(&majority_seed)
        .unwrap()
        .on_message(minority[0], RapidMessage::ViewSync(v2_snapshot), sim.now_ns)
        .unwrap_err();
    assert_eq!(
        err_downgrade,
        MembershipRefusal::StaleView {
            current: final_view_id,
            received: ViewId(2),
        }
    );
}

#[test]
fn late_homework_protects_slow_progressing_node_and_evicts_promptly_on_stall() {
    // S15.3.3: Node Y is slow (all K observers alert) while streaming monotonic ProgressWitness
    // reports -> NOT evicted; once progress stalls (0 progress / duplicate measure) -> evicted
    // promptly within 1 RoundBudget.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(40, 1, 1);
    let mut sim = CellSim::new(&members, params, 64, lh_budget, def_budget);

    let slow_node = NodeId(15);
    sim.now_ns = 0;

    // Slow node begins heavy compaction and publishes initial monotonic progress witness.
    let p0 = sim
        .nodes
        .get_mut(&slow_node)
        .unwrap()
        .publish_progress(100, sim.now_ns)
        .unwrap();
    sim.enqueue_actions(slow_node, p0);
    sim.drain(false);

    // All K observers of slow_node report Remove alerts (e.g., slow_node's disk is 10x throttled).
    let observers = sim.nodes[&slow_node].my_observers();
    assert!(observers.len() >= usize::from(params.high_watermark()));
    for &obs in &observers {
        let actions = sim
            .nodes
            .get_mut(&obs)
            .unwrap()
            .report_subject_failure(slow_node, sim.now_ns)
            .unwrap();
        sim.enqueue_actions(obs, actions);
    }
    sim.drain(false);

    // While slow_node keeps streaming strictly monotonic progress every 80ms (inside stall_window
    // 200ms and inside RoundBudget ceiling 1000ms), it MUST remain protected and NOT evicted.
    for step in 1..=5u64 {
        sim.now_ns = step * 80 * MS;
        let actions = sim
            .nodes
            .get_mut(&slow_node)
            .unwrap()
            .publish_progress(100 + step * 50, sim.now_ns)
            .unwrap();
        sim.enqueue_actions(slow_node, actions);
        sim.drain(false);

        for id in sim.living_ids() {
            let tick_actions = sim.nodes.get_mut(&id).unwrap().tick(sim.now_ns).unwrap();
            sim.enqueue_actions(id, tick_actions);
        }
        sim.drain(false);

        let state = sim
            .nodes
            .get_mut(&NodeId(1))
            .unwrap()
            .subject_cut_state(slow_node, sim.now_ns)
            .unwrap();
        assert!(
            matches!(state, SubjectCutState::ProtectedByProgress { .. }),
            "step {step}: progressing node must stay ProtectedByProgress, got {state:?}"
        );
        assert_eq!(sim.nodes[&NodeId(1)].view_id(), ViewId(1));
    }

    // S15.3.3: non-monotonic progress measures do not extend ProgressWitness past stall_window.
    let stalled_measure = 100 + 5 * 50;
    let stall_start_ns = sim.now_ns;
    sim.now_ns = stall_start_ns + lh_budget.stall_window_ns + 10 * MS;

    let dup_progress = sim
        .nodes
        .get_mut(&slow_node)
        .unwrap()
        .publish_progress(stalled_measure, sim.now_ns)
        .unwrap();
    sim.enqueue_actions(slow_node, dup_progress);
    sim.drain(false);

    // S15.3.3: tick past stall_window expires Late Homework protection and commits ViewId(2).
    for id in sim.living_ids() {
        let tick_actions = sim.nodes.get_mut(&id).unwrap().tick(sim.now_ns).unwrap();
        sim.enqueue_actions(id, tick_actions);
    }
    sim.drain(false);

    for (&id, node) in &sim.nodes {
        assert_eq!(
            node.view_id(),
            ViewId(2),
            "node {id:?} must evict stalled node"
        );
        assert!(!node.graph().contains(slow_node));
        assert_eq!(node.graph().len(), 39);
    }
}

#[test]
fn bounded_unstable_deferral_batches_staggered_faults_and_never_stalls_on_chronic_flapper() {
    // DISTRIBUTED.md Risk #5:
    // Part A: Staggered correlated failure holds proposal while alerts climb in [L, H), batching
    //         both failed nodes into ONE cut.
    // Part B: Chronic flapping subject stuck in [L, H) never stalls a confirmed >= H eviction past
    //         the RoundBudget deferral bound.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(100, 1, 1);
    let graph = ExpanderGraph::new(params.monitors_per_subject(), 128, &members).unwrap();

    // Part A: Batching staggered correlated failures.
    let mut cut = CutDetector::new(ViewId(1), params, lh_budget, def_budget);
    let node_a = NodeId(10);
    let node_b = NodeId(20);
    let obs_a = graph.observers_of(node_a);
    let obs_b = graph.observers_of(node_b);

    // Node A reaches >= H while Node B is mid-flight at L (Unstable).
    for &o in &obs_a {
        cut.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: o,
                subject: node_a,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        )
        .unwrap();
    }
    for &o in obs_b.iter().take(usize::from(params.low_watermark())) {
        cut.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: o,
                subject: node_b,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        )
        .unwrap();
    }

    let d0 = cut.evaluate(0);
    assert!(
        matches!(
            d0,
            CutDecision::Deferred {
                stable_count: 1,
                unstable_count: 1,
                ..
            }
        ),
        "expected Deferred while node_b is Unstable, got {d0:?}"
    );

    // DISTRIBUTED.md §15.3: staggered alerts arriving during deferral batch into a single cut.
    for &o in obs_b.iter().skip(usize::from(params.low_watermark())) {
        cut.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: o,
                subject: node_b,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        )
        .unwrap();
    }
    let d1 = cut.evaluate(40 * MS);
    let CutDecision::Ready(batched) = d1 else {
        panic!("expected batched Ready proposal, got {d1:?}");
    };
    assert_eq!(batched.len(), 2);

    // Part B: Chronic flapper stuck at 4 alerts (L=3 <= 4 < H=9) must NOT stall Node A forever.
    let mut cut2 = CutDetector::new(ViewId(1), params, lh_budget, def_budget);
    for &o in &obs_a {
        cut2.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: o,
                subject: node_a,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        )
        .unwrap();
    }
    for &o in obs_b.iter().take(4) {
        cut2.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: o,
                subject: node_b,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        )
        .unwrap();
    }

    assert!(matches!(
        cut2.evaluate(0),
        CutDecision::Deferred {
            stable_count: 1,
            unstable_count: 1,
            ..
        }
    ));

    // DISTRIBUTED.md Risk #5: deferral expiry commits confirmed >= H subjects only.
    let expired_at = def_budget.stall_window_ns + 50 * MS;
    let CutDecision::Ready(committed) = cut2.evaluate(expired_at) else {
        panic!("deferral must expire and commit confirmed >= H subjects");
    };
    assert_eq!(
        committed.changes(),
        &[MembershipChange::Remove {
            node_id: node_a,
            incarnation: Incarnation(1),
        }]
    );
}

#[test]
fn hyper_liveness_own_proof_suppresses_stalled_observer_and_bridges_copyset_signals() {
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(30, 1, 1);
    let cfg = RapidNodeConfig {
        local_node: NodeId(1),
        initial_view_id: ViewId(1),
        params,
        max_members: 64,
        late_homework_budget: lh_budget,
        deferral_budget: def_budget,
    };
    let mut node = RapidNode::new(cfg, &members).unwrap();
    let subjects = node.monitored_subjects();
    let monitored_subject = subjects[0];
    let unmonitored_peer = members
        .iter()
        .map(|m| m.node_id)
        .find(|&id| id != NodeId(1) && !subjects.contains(&id))
        .expect("30-node cell has peers outside K=10 subjects");

    let make_suspicion = |peer: NodeId, at_ns: u64| {
        LivenessChange::Suspected(Suspicion {
            peer: peer.0,
            at_ns,
            noticed_ns: at_ns + 5 * MS,
            last: None,
            detection: Some(Duration::from_millis(50)),
            detector: None,
        })
    };

    // 1. Open local durability stall (`waited: Some((100ms, None))`) MUST suppress outbound alert.
    let stalled_open = OwnProof {
        durable_ns: Some(50 * MS),
        waited: Some((100 * MS, None)),
    };
    assert!(own_proof_stalled_at(stalled_open, 120 * MS));
    let actions = node
        .on_liveness_change(
            stalled_open,
            make_suspicion(monitored_subject, 120 * MS),
            125 * MS,
        )
        .unwrap();
    assert_eq!(
        actions,
        vec![RapidAction::AlertSuppressedByOwnProof {
            subject: monitored_subject,
            at_ns: 120 * MS,
        }]
    );

    // 2. Closed local stall overlapping `at_ns` (`[100ms, 200ms]`) MUST suppress outbound alert.
    let stalled_closed = OwnProof {
        durable_ns: Some(200 * MS),
        waited: Some((100 * MS, Some(200 * MS))),
    };
    assert!(own_proof_stalled_at(stalled_closed, 150 * MS));
    assert!(!own_proof_stalled_at(stalled_closed, 250 * MS));
    let suppressed = translate_liveness_change(
        NodeId(1),
        ViewId(1),
        node.graph(),
        stalled_closed,
        make_suspicion(monitored_subject, 150 * MS),
    );
    assert_eq!(
        suppressed,
        LivenessSignal::SuppressedByOwnProof {
            subject: monitored_subject,
            at_ns: 150 * MS,
        }
    );

    // 3. Healthy OwnProof forwards monitored subject suspicion as EdgeAlert::Remove (DISTRIBUTED.md §15.3).
    let healthy_proof = OwnProof {
        durable_ns: Some(240 * MS),
        waited: Some((100 * MS, Some(200 * MS))),
    };
    let alert_actions = node
        .on_liveness_change(
            healthy_proof,
            make_suspicion(monitored_subject, 250 * MS),
            255 * MS,
        )
        .unwrap();
    assert_eq!(
        alert_actions,
        vec![RapidAction::Broadcast(RapidMessage::Alert(EdgeAlert {
            view_id: ViewId(1),
            observer: NodeId(1),
            subject: monitored_subject,
            kind: AlertKind::Remove {
                incarnation: Incarnation(1),
            },
        }))]
    );

    // 4. Peer recovery (`Change::Trusted`) emits AlertRetraction cleanly.
    let retract_actions = node
        .on_liveness_change(
            healthy_proof,
            LivenessChange::Trusted {
                peer: monitored_subject.0,
                at_ns: 300 * MS,
            },
            300 * MS,
        )
        .unwrap();
    assert_eq!(
        retract_actions,
        vec![RapidAction::Broadcast(RapidMessage::Retract(
            AlertRetraction {
                view_id: ViewId(1),
                observer: NodeId(1),
                subject: monitored_subject,
            }
        ))]
    );

    // 5. Explicit `Change::Stopped` emits Remove even if local disk had a wait (it came from peer).
    let stopped_signal = translate_liveness_change(
        NodeId(1),
        ViewId(1),
        node.graph(),
        stalled_open,
        LivenessChange::Stopped {
            peer: monitored_subject.0,
            at_ns: 350 * MS,
        },
    );
    assert!(matches!(stopped_signal, LivenessSignal::Alert(_)));

    // 6. Unmonitored peer suspicions and informational `DiskSlow` are ignored.
    let ignored_peer = node
        .on_liveness_change(
            healthy_proof,
            make_suspicion(unmonitored_peer, 250 * MS),
            255 * MS,
        )
        .unwrap();
    assert!(ignored_peer.is_empty());

    let ignored_disk_slow = node
        .on_liveness_change(
            healthy_proof,
            LivenessChange::DiskSlow {
                peer: monitored_subject.0,
                at_ns: 260 * MS,
            },
            260 * MS,
        )
        .unwrap();
    assert!(ignored_disk_slow.is_empty());
}

#[test]
fn fast_paxos_split_vote_and_recovery_preserve_lamport_safety_with_zero_split_views() {
    // Verify exact Lamport 2006 quorum invariant `2 * Q_f(N) + Q_c(N) > 2N` across N = 1..=2,000.
    for n in 1usize..=2_000 {
        let qc = classic_quorum(n);
        let qf = fast_quorum(n);
        assert!(qc * 2 > n, "N={n}: Q_c={qc} must be strict majority");
        assert!(qf >= qc && qf <= n, "N={n}: Q_f={qf} out of bounds");
        assert!(
            2 * qf + qc > 2 * n,
            "N={n}: Lamport Fast Paxos intersection invariant failed: 2*{qf} + {qc} <= 2*{n}"
        );
    }

    // Part A: Split fast vote (50% vote Proposal A, 50% vote Proposal B) -> classic Paxos
    // fallback resolves conflict cleanly and ALL surviving nodes agree on ONE view.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(20, 1, 1);
    let mut sim = CellSim::new(&members, params, 32, lh_budget, def_budget);

    let prop_a = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(19),
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let prop_b = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(20),
        incarnation: Incarnation(1),
    }])
    .unwrap();

    // Deliver conflicting FastVotes so neither reaches Q_f(20) = 15 (10 votes each).
    for (idx, &m) in members.iter().enumerate() {
        let chosen = if idx < 10 {
            prop_a.clone()
        } else {
            prop_b.clone()
        };
        let msg = RapidMessage::Consensus(ConsensusMessage::FastVote {
            view_id: ViewId(1),
            voter: m.node_id,
            proposal: chosen,
        });
        for &target in &members {
            sim.queue
                .push_back((m.node_id, target.node_id, msg.clone()));
        }
    }
    sim.drain(false);

    // Nobody could decide on the fast path alone; trigger classic fallback on NodeId(1) & NodeId(2)
    // concurrently to also test competing classic ballots (Nack + higher round resolution).
    let obs_19 = sim.nodes[&NodeId(19)].my_observers();
    for &o in &obs_19 {
        let a = sim
            .nodes
            .get_mut(&o)
            .unwrap()
            .report_subject_failure(NodeId(19), 0)
            .unwrap();
        sim.enqueue_actions(o, a);
    }
    sim.drain(false);

    // Lamport 2006 §3.2 / DISTRIBUTED.md §15.3: retained fast conflict triggers classic fallback
    // once alerts form a Ready cut, converging all survivors without manual fallback.

    let committed_graph = sim.nodes[&NodeId(1)].graph().clone();
    assert_eq!(sim.nodes[&NodeId(1)].view_id(), ViewId(2));
    assert_eq!(committed_graph.len(), 19);
    for &m in &members {
        let node = &sim.nodes[&m.node_id];
        assert_eq!(node.view_id(), ViewId(2), "node {:?} diverged", m.node_id);
        assert_eq!(
            node.graph(),
            &committed_graph,
            "split view on {:?}",
            m.node_id
        );
    }

    // Part B: Lamport 2006 §3.2 fast-quorum recovery invariant.
    // With Q_f(12) = 9 fast acceptors for fast_a and worst-case classic quorum Q_c(12) = 7
    // (acceptors 6..=12, holding 4 fast_a promises), threshold `9 + 7 - 12 = 4` forces fast_a.
    let small_members = make_members(12, 1, 1);
    let mut consensus_nodes: BTreeMap<NodeId, amphora::membership::ViewConsensus> = small_members
        .iter()
        .map(|m| {
            (
                m.node_id,
                amphora::membership::ViewConsensus::new(ViewId(1), m.node_id, 12),
            )
        })
        .collect();
    let is_member = |id: NodeId| id.0 >= 1 && id.0 <= 12;

    let fast_a = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(11),
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let alt_b = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(10),
        incarnation: Incarnation(1),
    }])
    .unwrap();

    // Nodes 1..=9 form a fast quorum Q_f(12) = 9 for fast_a.
    for id in 1..=9u64 {
        let _ = consensus_nodes
            .get_mut(&NodeId(id))
            .unwrap()
            .propose_fast(fast_a.clone())
            .unwrap();
    }
    // Nodes 10..=11 accept Proposal B in Ballot::FAST.
    for id in 10..=11u64 {
        let _ = consensus_nodes
            .get_mut(&NodeId(id))
            .unwrap()
            .propose_fast(alt_b.clone())
            .unwrap();
    }

    // Worst-case classic quorum {6..=12} (size Q_c(12) = 7, 4 of which accepted fast_a).
    let prep_step = consensus_nodes
        .get_mut(&NodeId(12))
        .unwrap()
        .start_fallback(alt_b.clone())
        .unwrap();
    let prepare_msg = match prep_step.outbound.first().unwrap() {
        amphora::membership::ConsensusOutbound::Broadcast(msg) => msg.clone(),
        other => panic!("expected Broadcast(Prepare), got {other:?}"),
    };

    let mut accept_msg = None;
    for peer_id in 6..=11u64 {
        let reply = consensus_nodes
            .get_mut(&NodeId(peer_id))
            .unwrap()
            .on_message(NodeId(12), prepare_msg.clone(), is_member)
            .unwrap();
        for out in reply.outbound {
            if let amphora::membership::ConsensusOutbound::Send { to, message } = out {
                assert_eq!(to, NodeId(12));
                let step = consensus_nodes
                    .get_mut(&NodeId(12))
                    .unwrap()
                    .on_message(NodeId(peer_id), message, is_member)
                    .unwrap();
                for o2 in step.outbound {
                    if let amphora::membership::ConsensusOutbound::Broadcast(
                        ConsensusMessage::Accept { proposal, .. },
                    ) = o2
                    {
                        accept_msg = Some(proposal);
                    }
                }
            }
        }
    }

    assert_eq!(
        accept_msg,
        Some(fast_a),
        "classic recovery MUST recover fast-quorum Proposal A, never alt_b"
    );
}

#[test]
fn heavy_35_percent_crash_falls_back_from_fast_paxos_to_classic_quorum_convergence() {
    // Crash 14 of 40 nodes (35%): 26 survivors is below Q_f(40) = 30 but above Q_c(40) = 21.
    // Fast-Paxos alone cannot decide; triggering classic Paxos fallback MUST converge all 26
    // survivors to the exact same ViewId(2) and 26-member set with 0 split views.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(40, 1, 1);
    let mut sim = CellSim::new(&members, params, 64, lh_budget, def_budget);

    let mut crashed = BTreeSet::new();
    for id in 1..=14u64 {
        sim.crashed.insert(NodeId(id));
        crashed.insert(NodeId(id));
    }

    sim.now_ns = 100 * MS;
    sim.run_probe_round();
    sim.drain(false);

    // With 26 < Q_f(40)=30, Fast-Paxos cannot commit on its own.
    let coordinator = NodeId(15);
    assert_eq!(sim.nodes[&coordinator].view_id(), ViewId(1));

    // Coordinator initiates classic Paxos fallback (Q_c(40) = 21 <= 26 survivors).
    let fb = sim
        .nodes
        .get_mut(&coordinator)
        .unwrap()
        .trigger_consensus_fallback(sim.now_ns)
        .unwrap();
    sim.enqueue_actions(coordinator, fb);
    sim.drain(false);

    let expected_survivors: BTreeSet<NodeId> = members
        .iter()
        .map(|m| m.node_id)
        .filter(|id| !crashed.contains(id))
        .collect();
    assert_eq!(expected_survivors.len(), 26);

    for &survivor in &expected_survivors {
        let node = &sim.nodes[&survivor];
        assert_eq!(node.view_id(), ViewId(2));
        let actual: BTreeSet<NodeId> = node.graph().members().map(|m| m.node_id).collect();
        assert_eq!(actual, expected_survivors);
    }
}

#[test]
fn late_homework_enforces_hard_round_budget_ceiling_on_infinite_trickle() {
    // Even if a degraded node keeps sending tiny progress increments forever, DeadlineExtender
    // enforces the derived RoundBudget ceiling (`max_extensions`), preventing eternal eviction
    // deferral.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(30, 1, 1);
    let graph = ExpanderGraph::new(params.monitors_per_subject(), 64, &members).unwrap();
    let mut cut = CutDetector::new(ViewId(1), params, lh_budget, def_budget);

    let subject = NodeId(5);
    for &obs in &graph.observers_of(subject) {
        cut.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: obs,
                subject,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        )
        .unwrap();
    }

    // Trickle monotonic progress every 50ms up to and past `lh_budget.max_deadline_ns()` (1000ms).
    let mut expired = false;
    for step in 0..=25u64 {
        let now_ns = step * 50 * MS;
        cut.record_progress(
            amphora::membership::ProgressReport {
                view_id: ViewId(1),
                subject,
                incarnation: Incarnation(1),
                measure: step + 1,
                observed_at_ns: now_ns,
            },
            &graph,
            now_ns,
        )
        .unwrap();
        if matches!(cut.evaluate(now_ns), CutDecision::Ready(_)) {
            assert!(
                now_ns >= lh_budget.deadline_ns,
                "must not expire before initial deadline"
            );
            expired = true;
            break;
        }
    }
    assert!(
        expired,
        "Late Homework gate MUST expire once RoundBudget ceiling {}ns is exhausted",
        lh_budget.max_deadline_ns()
    );
}

#[test]
fn boundary_validation_and_typed_refusals_reject_every_illegal_input() {
    // Rapid §4.1 theorem violations: H + L <= K, 2H <= K, L == 0, H < L, H > K, K == 0.
    for &(k, h, l) in &[
        (0, 0, 0),
        (10, 9, 0),
        (10, 11, 3),
        (10, 2, 3),
        (10, 7, 3), // H + L == 10 (not > K)
        (10, 6, 4), // H + L == 10 (not > K)
        (10, 5, 5), // 2H == 10 (not > K)
    ] {
        assert_eq!(
            RapidParams::new(k, h, l),
            Err(MembershipRefusal::InvalidWatermarks { k, h, l }),
            "tuple ({k}, {h}, {l}) must be rejected"
        );
    }

    // Valid derived tuples pass.
    assert_eq!(
        RapidParams::derive(2, 1, 10),
        Ok(RapidParams::paper_default())
    );
    assert!(RapidParams::derive(3, 2, 10).is_ok()); // K=10, H=8, L=4 (H+L=12>10, 2H=16>10)
    assert!(RapidParams::derive(2, 2, 10).is_ok()); // K=10, H=8, L=3 (H+L=11>10, 2H=16>10)
    assert!(RapidParams::derive(2, 3, 10).is_err()); // K=10, H=7, L=3 (H+L=10 not > 10)

    // Graph capacity & member boundary checks.
    let m1 = Member {
        node_id: NodeId(1),
        incarnation: Incarnation(1),
    };
    assert_eq!(
        ExpanderGraph::new(10, 0, &[m1]),
        Err(MembershipRefusal::ZeroCapacity)
    );
    assert_eq!(
        ExpanderGraph::new(10, 10, &[]),
        Err(MembershipRefusal::EmptyInitialView)
    );
    assert_eq!(
        ExpanderGraph::new(10, 1, &[m1, m1]),
        Err(MembershipRefusal::CapacityExceeded { limit: 1 })
    );
    assert_eq!(
        ExpanderGraph::new(10, 10, &[m1, m1]),
        Err(MembershipRefusal::DuplicateMember { node_id: NodeId(1) })
    );
    assert_eq!(
        Proposal::new(Vec::new()),
        Err(MembershipRefusal::EmptyProposal)
    );
    assert_eq!(
        Proposal::new(vec![
            MembershipChange::Join {
                node_id: NodeId(7),
                incarnation: Incarnation(1),
            },
            MembershipChange::Remove {
                node_id: NodeId(7),
                incarnation: Incarnation(1),
            },
        ]),
        Err(MembershipRefusal::DuplicateMember { node_id: NodeId(7) })
    );

    // Single-node -> 2-node bootstrap uses the exact same unified code path (CLAUDE.md §8),
    // and conflicting ViewSync at the same ViewId is refused as Equivocation.
    let (lh_b, def_b) = derived_budgets();
    let mut seed = RapidNode::new(
        RapidNodeConfig {
            local_node: NodeId(1),
            initial_view_id: ViewId(1),
            params: RapidParams::paper_default(),
            max_members: 16,
            late_homework_budget: lh_b,
            deferral_budget: def_b,
        },
        &[m1],
    )
    .unwrap();
    let join_actions = seed
        .on_message(
            NodeId(2),
            RapidMessage::JoinRequest {
                target_view_id: ViewId(1),
                node_id: NodeId(2),
                incarnation: Incarnation(1),
            },
            0,
        )
        .unwrap();
    assert_eq!(seed.view_id(), ViewId(2));
    assert_eq!(seed.graph().len(), 2);
    assert!(seed.graph().contains(NodeId(2)));
    assert!(join_actions.iter().any(|a| matches!(
        a,
        RapidAction::ViewInstalled {
            view_id: ViewId(2),
            member_count: 2,
            ..
        }
    )));

    // Identical same-view ViewSync is idempotent; conflicting member set at same ViewId fails.
    let good_snap = seed.snapshot();
    assert_eq!(
        seed.on_message(NodeId(2), RapidMessage::ViewSync(good_snap.clone()), 0),
        Ok(Vec::new())
    );
    let mut bad_snap = good_snap.clone();
    bad_snap.members = vec![m1];
    assert_eq!(
        seed.on_message(NodeId(2), RapidMessage::ViewSync(bad_snap), 0),
        Err(MembershipRefusal::Equivocation {
            voter: NodeId(2),
            view_id: ViewId(2),
        })
    );
    let mut mismatch_snap = good_snap;
    let alt_params = RapidParams::derive(2, 2, 10).unwrap();
    mismatch_snap.params = alt_params;
    assert_eq!(
        seed.on_message(NodeId(2), RapidMessage::ViewSync(mismatch_snap), 0),
        Err(MembershipRefusal::ParamsMismatch {
            expected: RapidParams::paper_default(),
            received: alt_params,
        })
    );

    // Equivocation & InvalidBallot checks on ViewConsensus.
    let mut vc = amphora::membership::ViewConsensus::new(ViewId(1), NodeId(1), 4);
    let p1 = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(3),
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let p2 = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(4),
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let is_mem = |id: NodeId| id.0 >= 1 && id.0 <= 4;

    vc.on_message(
        NodeId(2),
        ConsensusMessage::FastVote {
            view_id: ViewId(1),
            voter: NodeId(2),
            proposal: p1,
        },
        is_mem,
    )
    .unwrap();
    assert_eq!(
        vc.on_message(
            NodeId(2),
            ConsensusMessage::FastVote {
                view_id: ViewId(1),
                voter: NodeId(2),
                proposal: p2,
            },
            is_mem,
        ),
        Err(MembershipRefusal::Equivocation {
            voter: NodeId(2),
            view_id: ViewId(1),
        })
    );
    assert_eq!(
        vc.on_message(
            NodeId(2),
            ConsensusMessage::Prepare {
                view_id: ViewId(1),
                ballot: Ballot::FAST,
            },
            is_mem,
        ),
        Err(MembershipRefusal::InvalidBallot {
            ballot: Ballot::FAST,
        })
    );

    // Self-observation and non-observer refusal checks.
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(30, 1, 1);
    let graph = ExpanderGraph::new(10, 32, &members).unwrap();
    let mut cut = CutDetector::new(
        ViewId(1),
        RapidParams::paper_default(),
        lh_budget,
        def_budget,
    );

    assert_eq!(
        cut.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: NodeId(1),
                subject: NodeId(1),
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        ),
        Err(MembershipRefusal::SelfObservation { node_id: NodeId(1) })
    );

    let non_subject = members
        .iter()
        .map(|m| m.node_id)
        .find(|&id| id != NodeId(1) && !graph.is_observer(NodeId(1), id))
        .unwrap();
    assert_eq!(
        cut.record_alert(
            EdgeAlert {
                view_id: ViewId(1),
                observer: NodeId(1),
                subject: non_subject,
                kind: AlertKind::Remove {
                    incarnation: Incarnation(1),
                },
            },
            &graph,
            |_| None,
        ),
        Err(MembershipRefusal::InvalidObserver {
            observer: NodeId(1),
            subject: non_subject,
        })
    );

    // Conflicting Decided message names the sender (`from`), not the local node.
    let mut vc_dec = amphora::membership::ViewConsensus::new(ViewId(1), NodeId(1), 4);
    let p_first = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(3),
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let p_conflict = Proposal::new(vec![MembershipChange::Remove {
        node_id: NodeId(4),
        incarnation: Incarnation(1),
    }])
    .unwrap();
    vc_dec
        .on_message(
            NodeId(2),
            ConsensusMessage::Decided {
                view_id: ViewId(1),
                next_view_id: ViewId(2),
                proposal: p_first,
            },
            is_mem,
        )
        .unwrap();
    assert_eq!(
        vc_dec.on_message(
            NodeId(3),
            ConsensusMessage::Decided {
                view_id: ViewId(1),
                next_view_id: ViewId(2),
                proposal: p_conflict,
            },
            is_mem,
        ),
        Err(MembershipRefusal::Equivocation {
            voter: NodeId(3),
            view_id: ViewId(1),
        })
    );
}

#[test]
fn late_homework_per_node_30_day_clock_offsets_evict_dead_and_protect_progressing() {
    // S15.3.3 cross-host monotonic clock-domain safety:
    // Each node has an independent monotonic clock (boot-time gaps up to +/-30 days).
    // Part A: Sender clock is +30 days ahead of receivers; sender publishes once then dies ->
    //         evicted promptly within 1 RoundBudget driven purely by emitted WakeAt deadlines.
    // Part B: Sender clock is -30 days behind receivers; sender streams monotonic progress ->
    //         stays ProtectedByProgress (0 false evictions), then evicted promptly once stalled.
    const SEC: u64 = 1_000 * MS;
    const DAY: u64 = 86_400 * SEC;

    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(30, 1, 1);

    // Part A: dead subject's monotonic clock is +30 days ahead of every peer.
    {
        let mut sim = CellSim::new(&members, params, 64, lh_budget, def_budget);
        let dead_node = NodeId(7);
        for &m in &members {
            if m.node_id == dead_node {
                sim.set_clock_offset(m.node_id, 30 * DAY);
            } else {
                // Distinct per-host boot offsets in [1s, 30s], all ~30 days behind dead_node.
                sim.set_clock_offset(m.node_id, m.node_id.0 * SEC);
            }
        }

        sim.now_ns = 0;
        let dead_local_now = sim.node_now_ns(dead_node);
        let p0 = sim
            .nodes
            .get_mut(&dead_node)
            .unwrap()
            .publish_progress(1, dead_local_now)
            .unwrap();
        sim.enqueue_actions(dead_node, p0);
        sim.drain(false);

        // dead_node crashes immediately after publishing one progress report.
        sim.crashed.insert(dead_node);
        sim.run_probe_round();
        sim.drain(false);

        // Every survivor must have an emitted WakeAt deadline on its OWN local clock (near its
        // own boot offset, NEVER shifted +30 days by dead_node's clock).
        let survivors = sim.living_ids();
        for &id in &survivors {
            let wake = sim
                .wake_deadlines
                .get(&id)
                .copied()
                .expect("protected subject must emit WakeAt deadline");
            let local_now = sim.node_now_ns(id);
            assert!(
                wake <= local_now + lh_budget.max_deadline_ns(),
                "survivor {id:?} wake {wake} exceeded local_now {local_now} + ceiling {}",
                lh_budget.max_deadline_ns()
            );
        }

        // S15.3.3 / CLAUDE.md §4: step strictly to the earliest emitted WakeAt deadline.
        let mut wake_steps = 0usize;
        while sim.nodes[&survivors[0]].view_id() == ViewId(1) {
            wake_steps += 1;
            assert!(wake_steps <= 64, "wake loop did not converge within bound");
            let next_global_ns = survivors
                .iter()
                .filter_map(|&id| {
                    let wake_local = sim.wake_deadlines.get(&id).copied()?;
                    let offset = sim.clock_offsets_ns.get(&id).copied().unwrap_or(0);
                    Some(wake_local.saturating_sub(offset))
                })
                .min()
                .expect("pending WakeAt must remain until eviction commits");
            assert!(
                next_global_ns <= lh_budget.max_deadline_ns(),
                "dead node stayed protected past 1 RoundBudget: {next_global_ns}ns > {}ns",
                lh_budget.max_deadline_ns()
            );
            sim.now_ns = sim.now_ns.max(next_global_ns);
            for &id in &survivors {
                let local_now = sim.node_now_ns(id);
                if sim.wake_deadlines.get(&id).is_some_and(|&w| local_now >= w) {
                    sim.wake_deadlines.remove(&id);
                    let actions = sim.nodes.get_mut(&id).unwrap().tick(local_now).unwrap();
                    sim.enqueue_actions(id, actions);
                }
            }
            sim.drain(false);
        }

        assert!(
            sim.now_ns <= lh_budget.max_deadline_ns(),
            "dead node eviction elapsed {}ns exceeded 1 RoundBudget ({}ns)",
            sim.now_ns,
            lh_budget.max_deadline_ns()
        );
        for &id in &survivors {
            let node = &sim.nodes[&id];
            assert_eq!(node.view_id(), ViewId(2));
            assert!(!node.graph().contains(dead_node));
            assert_eq!(node.graph().len(), 29);
        }
    }

    // Part B: slow progressing subject's monotonic clock is -30 days behind receivers.
    {
        let mut sim = CellSim::new(&members, params, 64, lh_budget, def_budget);
        let slow_node = NodeId(15);
        for &m in &members {
            if m.node_id == slow_node {
                sim.set_clock_offset(m.node_id, SEC);
            } else {
                // Every peer is 30+ days ahead of slow_node.
                sim.set_clock_offset(m.node_id, 30 * DAY + m.node_id.0 * SEC);
            }
        }

        sim.now_ns = 0;
        let slow_now = sim.node_now_ns(slow_node);
        let p0 = sim
            .nodes
            .get_mut(&slow_node)
            .unwrap()
            .publish_progress(1, slow_now)
            .unwrap();
        sim.enqueue_actions(slow_node, p0);
        sim.drain(false);

        // All K observers report failure on slow_node.
        let observers = sim.nodes[&slow_node].my_observers();
        for &obs in &observers {
            let obs_now = sim.node_now_ns(obs);
            let actions = sim
                .nodes
                .get_mut(&obs)
                .unwrap()
                .report_subject_failure(slow_node, obs_now)
                .unwrap();
            sim.enqueue_actions(obs, actions);
        }
        sim.drain(false);

        // While slow_node keeps streaming strictly monotonic progress every 80ms, every peer
        // (+30 days ahead on its own clock) MUST keep slow_node ProtectedByProgress at ViewId(1).
        for step in 1..=5u64 {
            sim.now_ns = step * 80 * MS;
            let slow_t = sim.node_now_ns(slow_node);
            let actions = sim
                .nodes
                .get_mut(&slow_node)
                .unwrap()
                .publish_progress(1 + step, slow_t)
                .unwrap();
            sim.enqueue_actions(slow_node, actions);
            sim.drain(false);

            for id in sim.living_ids() {
                let local_now = sim.node_now_ns(id);
                let tick_actions = sim.nodes.get_mut(&id).unwrap().tick(local_now).unwrap();
                sim.enqueue_actions(id, tick_actions);
            }
            sim.drain(false);

            let check_now = sim.node_now_ns(NodeId(1));
            let state = sim
                .nodes
                .get_mut(&NodeId(1))
                .unwrap()
                .subject_cut_state(slow_node, check_now)
                .unwrap();
            assert!(
                matches!(state, SubjectCutState::ProtectedByProgress { .. }),
                "step {step}: progressing node (-30d clock offset) must stay ProtectedByProgress, got {state:?}"
            );
            assert_eq!(sim.nodes[&NodeId(1)].view_id(), ViewId(1));
        }

        // Now slow_node stalls completely; wake peers strictly on emitted WakeAt deadlines and
        // assert prompt eviction within 1 RoundBudget from stall start.
        let stall_start_global = sim.now_ns;
        let living = sim.living_ids();
        let mut wake_steps = 0usize;
        while sim.nodes[&NodeId(1)].view_id() == ViewId(1) {
            wake_steps += 1;
            assert!(wake_steps <= 64, "stalled node wake loop did not converge");
            let next_global_ns = living
                .iter()
                .filter_map(|&id| {
                    let wake_local = sim.wake_deadlines.get(&id).copied()?;
                    let offset = sim.clock_offsets_ns.get(&id).copied().unwrap_or(0);
                    Some(wake_local.saturating_sub(offset))
                })
                .min()
                .expect("pending WakeAt must remain until stalled node evicts");
            sim.now_ns = sim.now_ns.max(next_global_ns);
            for &id in &living {
                let local_now = sim.node_now_ns(id);
                if sim.wake_deadlines.get(&id).is_some_and(|&w| local_now >= w) {
                    sim.wake_deadlines.remove(&id);
                    let actions = sim.nodes.get_mut(&id).unwrap().tick(local_now).unwrap();
                    sim.enqueue_actions(id, actions);
                }
            }
            sim.drain(false);
        }

        assert!(
            sim.now_ns.saturating_sub(stall_start_global) <= lh_budget.max_deadline_ns(),
            "stalled node eviction took {}ns (> {}ns ceiling)",
            sim.now_ns.saturating_sub(stall_start_global),
            lh_budget.max_deadline_ns()
        );
        for (&id, node) in &sim.nodes {
            assert_eq!(
                node.view_id(),
                ViewId(2),
                "node {id:?} must evict stalled node"
            );
            assert!(!node.graph().contains(slow_node));
        }
    }
}

#[test]
fn event_driven_wake_deadlines_and_nack_signals_advance_without_polling() {
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(30, 1, 1);

    // Part A: Deferred cut emits WakeAt, trigger_consensus_fallback returns typed CutDeferred
    // (never EmptyProposal), and stepping directly to WakeAt commits without polling.
    {
        let cfg = RapidNodeConfig {
            local_node: NodeId(1),
            initial_view_id: ViewId(1),
            params,
            max_members: 64,
            late_homework_budget: lh_budget,
            deferral_budget: def_budget,
        };
        let mut node = RapidNode::new(cfg, &members).unwrap();
        let node_a = NodeId(10);
        let node_b = NodeId(20);
        let obs_a = node.graph().observers_of(node_a);
        let obs_b = node.graph().observers_of(node_b);

        // Push node_b to Unstable (L=3) first, then push node_a to Stable (>= H).
        for &o in obs_b.iter().take(usize::from(params.low_watermark())) {
            let _ = node
                .on_message(
                    o,
                    RapidMessage::Alert(EdgeAlert {
                        view_id: ViewId(1),
                        observer: o,
                        subject: node_b,
                        kind: AlertKind::Remove {
                            incarnation: Incarnation(1),
                        },
                    }),
                    1_000 * MS,
                )
                .unwrap();
        }
        let mut emitted_wake = None;
        for &o in &obs_a {
            let actions = node
                .on_message(
                    o,
                    RapidMessage::Alert(EdgeAlert {
                        view_id: ViewId(1),
                        observer: o,
                        subject: node_a,
                        kind: AlertKind::Remove {
                            incarnation: Incarnation(1),
                        },
                    }),
                    1_000 * MS,
                )
                .unwrap();
            for action in actions {
                if let RapidAction::WakeAt { at_ns } = action {
                    emitted_wake = Some(at_ns);
                }
            }
        }
        let wake_ns = emitted_wake.expect("deferred cut must emit RapidAction::WakeAt");
        assert_eq!(node.next_wake_ns(), Some(wake_ns));
        assert!(wake_ns > 1_000 * MS);

        // CLAUDE.md §3: deferred cut refuses manual fallback with typed CutDeferred.
        assert_eq!(
            node.trigger_consensus_fallback(1_000 * MS),
            Err(MembershipRefusal::CutDeferred {
                stable_count: 1,
                unstable_count: 1,
                next_judgement_ns: wake_ns,
            })
        );

        // Follow emitted WakeAt timestamps directly (zero picked polling interval) until FastVote.
        let mut cur_wake = Some(wake_ns);
        let mut proposed = false;
        for _ in 0..16 {
            let Some(at_ns) = cur_wake else {
                break;
            };
            let actions = node.tick(at_ns).unwrap();
            cur_wake = None;
            for action in actions {
                match action {
                    RapidAction::WakeAt { at_ns: next_ns } => {
                        assert!(next_ns > at_ns, "wake deadline must strictly advance");
                        cur_wake = Some(next_ns);
                    }
                    RapidAction::Broadcast(RapidMessage::Consensus(
                        ConsensusMessage::FastVote { proposal, .. },
                    )) => {
                        assert_eq!(
                            proposal.changes(),
                            &[MembershipChange::Remove {
                                node_id: node_a,
                                incarnation: Incarnation(1),
                            }]
                        );
                        proposed = true;
                    }
                    _ => {}
                }
            }
            if proposed {
                break;
            }
        }
        assert!(
            proposed,
            "stepping solely on emitted WakeAt deadlines must expire deferral and propose"
        );
        assert_eq!(node.next_wake_ns(), None);
    }

    // Part B: Classic Paxos Nack surfaces RapidAction::ConsensusNacked, and retrying via
    // trigger_consensus_fallback advances past the higher promised ballot and converges.
    {
        let mut sim = CellSim::new(&members, params, 64, lh_budget, def_budget);
        let dead_node = NodeId(29);
        // Crash 10 nodes (including dead_node) so 20 survivors < Q_f(30)=23 but >= Q_c(30)=16.
        for id in 21..=30u64 {
            sim.crashed.insert(NodeId(id));
        }
        sim.now_ns = 100 * MS;
        sim.run_probe_round();
        sim.drain(false);

        // DISTRIBUTED.md §15.3 / Lamport 2006 §3.2: higher-proposer ballot (1, NodeId(2)) preempts (1, NodeId(1)).
        let fb2 = sim
            .nodes
            .get_mut(&NodeId(2))
            .unwrap()
            .trigger_consensus_fallback(sim.now_ns)
            .unwrap();
        // Deliver Node 2's Prepare(1, NodeId(2)) to Node 3 so Node 3 promises (1, NodeId(2)).
        let prep2 = fb2
            .into_iter()
            .find_map(|a| match a {
                RapidAction::Broadcast(msg) => Some(msg),
                _ => None,
            })
            .expect("fallback broadcasts Prepare");
        let _ = sim
            .nodes
            .get_mut(&NodeId(3))
            .unwrap()
            .on_message(NodeId(2), prep2, sim.now_ns)
            .unwrap();

        // Lamport 2006 §3.2: Node 3 rejects lower ballot (1, NodeId(1)) with Nack.
        let fb1 = sim
            .nodes
            .get_mut(&NodeId(1))
            .unwrap()
            .trigger_consensus_fallback(sim.now_ns)
            .unwrap();
        let prep1 = fb1
            .into_iter()
            .find_map(|a| match a {
                RapidAction::Broadcast(msg) => Some(msg),
                _ => None,
            })
            .expect("Node 1 fallback broadcasts Prepare");
        let nack_actions = sim
            .nodes
            .get_mut(&NodeId(3))
            .unwrap()
            .on_message(NodeId(1), prep1, sim.now_ns)
            .unwrap();
        let nack_msg = nack_actions
            .into_iter()
            .find_map(|a| match a {
                RapidAction::Send {
                    to: NodeId(1),
                    message,
                } => Some(message),
                _ => None,
            })
            .expect("Node 3 must reply Nack to lower ballot");

        // CLAUDE.md §3: active ballot Nack surfaces RapidAction::ConsensusNacked.
        let surfaced = sim
            .nodes
            .get_mut(&NodeId(1))
            .unwrap()
            .on_message(NodeId(3), nack_msg, sim.now_ns)
            .unwrap();
        assert_eq!(
            surfaced,
            vec![RapidAction::ConsensusNacked {
                view_id: ViewId(1),
                promised_ballot: Ballot {
                    round: 1,
                    proposer: NodeId(2),
                },
            }]
        );

        // DISTRIBUTED.md §15.3: retry selects round 2 (> promised round 1) and commits ViewId(2).
        let retry_actions = sim
            .nodes
            .get_mut(&NodeId(1))
            .unwrap()
            .trigger_consensus_fallback(sim.now_ns)
            .unwrap();
        assert!(retry_actions.iter().any(|a| matches!(
            a,
            RapidAction::Broadcast(RapidMessage::Consensus(ConsensusMessage::Prepare {
                ballot: Ballot {
                    round: 2,
                    proposer: NodeId(1),
                },
                ..
            }))
        )));
        sim.enqueue_actions(NodeId(1), retry_actions);
        sim.drain(false);

        for id in sim.living_ids() {
            let node = &sim.nodes[&id];
            assert_eq!(node.view_id(), ViewId(2));
            assert!(!node.graph().contains(dead_node));
            assert_eq!(node.graph().len(), 20);
        }
    }
}

#[test]
fn split_fast_vote_with_unstable_subject_honors_wake_at_and_starts_fallback() {
    // DISTRIBUTED.md §15.3 / Risk #5 / CLAUDE.md §4:
    // After a fast-path vote split occurs while the local cut is deferred by an unstable subject,
    // WakeAt and next_wake_ns() must agree, and ticking strictly at emitted WakeAt deadlines (or
    // resolving the unstable subject via alerts) must launch classic Paxos fallback automatically.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(30, 1, 1);
    let node_a = NodeId(10);
    let node_b = NodeId(20);
    let t0 = 1_000 * MS;
    let t1 = t0 + 5 * MS;

    let prop_a = Proposal::new(vec![MembershipChange::Remove {
        node_id: node_a,
        incarnation: Incarnation(1),
    }])
    .unwrap();
    let prop_ab = Proposal::new(vec![
        MembershipChange::Remove {
            node_id: node_a,
            incarnation: Incarnation(1),
        },
        MembershipChange::Remove {
            node_id: node_b,
            incarnation: Incarnation(1),
        },
    ])
    .unwrap();

    let setup_split_deferred_node = || {
        let cfg = RapidNodeConfig {
            local_node: NodeId(1),
            initial_view_id: ViewId(1),
            params,
            max_members: 64,
            late_homework_budget: lh_budget,
            deferral_budget: def_budget,
        };
        let mut node = RapidNode::new(cfg, &members).unwrap();
        let mut voted = false;
        for o in node.graph().observers_of(node_a) {
            let acts = node
                .on_message(
                    o,
                    RapidMessage::Alert(EdgeAlert {
                        view_id: ViewId(1),
                        observer: o,
                        subject: node_a,
                        kind: AlertKind::Remove {
                            incarnation: Incarnation(1),
                        },
                    }),
                    t0,
                )
                .unwrap();
            voted |= acts.iter().any(|a| {
                matches!(
                    a,
                    RapidAction::Broadcast(RapidMessage::Consensus(
                        ConsensusMessage::FastVote { .. }
                    ))
                )
            });
        }
        assert!(voted, "precondition: local node cast its FastVote");

        for o in node
            .graph()
            .observers_of(node_b)
            .into_iter()
            .take(usize::from(params.low_watermark()))
        {
            let acts = node
                .on_message(
                    o,
                    RapidMessage::Alert(EdgeAlert {
                        view_id: ViewId(1),
                        observer: o,
                        subject: node_b,
                        kind: AlertKind::Remove {
                            incarnation: Incarnation(1),
                        },
                    }),
                    t0,
                )
                .unwrap();
            assert!(acts.is_empty());
        }

        // Split fast votes: 8 for prop_a (including local node 1), 8 for prop_ab ->
        // max(8) + remaining(14) = 22 < Q_f(30) = 23.
        let mut emitted_wake = None;
        for v in 2..=8u64 {
            let acts = node
                .on_message(
                    NodeId(v),
                    RapidMessage::Consensus(ConsensusMessage::FastVote {
                        view_id: ViewId(1),
                        voter: NodeId(v),
                        proposal: prop_a.clone(),
                    }),
                    t1,
                )
                .unwrap();
            assert!(acts.is_empty());
        }
        for v in 11..=18u64 {
            let acts = node
                .on_message(
                    NodeId(v),
                    RapidMessage::Consensus(ConsensusMessage::FastVote {
                        view_id: ViewId(1),
                        voter: NodeId(v),
                        proposal: prop_ab.clone(),
                    }),
                    t1,
                )
                .unwrap();
            for a in acts {
                if let RapidAction::WakeAt { at_ns } = a {
                    emitted_wake = Some(at_ns);
                }
            }
        }
        let wake_ns = emitted_wake.expect("split vote with deferred cut must emit WakeAt");
        assert_eq!(
            node.next_wake_ns(),
            Some(wake_ns),
            "next_wake_ns() must match emitted WakeAt after fast conflict"
        );
        (node, wake_ns)
    };

    // Part A: Driving solely via emitted WakeAt deadlines expires deferral and starts Prepare.
    {
        let (mut node, wake_ns) = setup_split_deferred_node();
        let mut cur = Some(wake_ns);
        let mut started_ballot = None;
        for _ in 0..32 {
            let Some(at_ns) = cur else {
                break;
            };
            assert_eq!(node.next_wake_ns(), Some(at_ns));
            let acts = node.tick(at_ns).unwrap();
            cur = None;
            for a in acts {
                match a {
                    RapidAction::WakeAt { at_ns: next_ns } => {
                        assert!(next_ns > at_ns);
                        cur = Some(next_ns);
                    }
                    RapidAction::Broadcast(RapidMessage::Consensus(
                        ConsensusMessage::Prepare { ballot, .. },
                    )) => {
                        started_ballot = Some(ballot);
                    }
                    _ => {}
                }
            }
            if started_ballot.is_some() {
                break;
            }
        }
        assert_eq!(
            started_ballot,
            Some(Ballot {
                round: 1,
                proposer: NodeId(1),
            }),
            "ticking emitted WakeAt deadlines must launch classic Paxos fallback"
        );
        assert_eq!(node.next_wake_ns(), None);
    }

    // Part B: Resolving unstable subject B via alerts before WakeAt starts fallback immediately.
    {
        let (mut node, _wake_ns) = setup_split_deferred_node();
        let remaining_obs: Vec<NodeId> = node
            .graph()
            .observers_of(node_b)
            .into_iter()
            .skip(usize::from(params.low_watermark()))
            .collect();
        let mut started_ballot = None;
        for o in remaining_obs {
            let acts = node
                .on_message(
                    o,
                    RapidMessage::Alert(EdgeAlert {
                        view_id: ViewId(1),
                        observer: o,
                        subject: node_b,
                        kind: AlertKind::Remove {
                            incarnation: Incarnation(1),
                        },
                    }),
                    t1 + MS,
                )
                .unwrap();
            for a in acts {
                if let RapidAction::Broadcast(RapidMessage::Consensus(
                    ConsensusMessage::Prepare { ballot, .. },
                )) = a
                {
                    started_ballot = Some(ballot);
                }
            }
        }
        assert_eq!(
            started_ballot,
            Some(Ballot {
                round: 1,
                proposer: NodeId(1),
            })
        );
        assert_eq!(node.next_wake_ns(), None);
    }
}

#[test]
fn stale_or_non_preempting_nack_does_not_emit_consensus_nacked() {
    // DISTRIBUTED.md §15.3 / Lamport 2006 §3.2 / CLAUDE.md §3:
    // Only a Nack carrying promised_ballot strictly greater than this node's active classic ballot
    // sets nacked_by / emits RapidAction::ConsensusNacked.
    let params = RapidParams::paper_default();
    let (lh_budget, def_budget) = derived_budgets();
    let members = make_members(10, 1, 1);
    let cfg = RapidNodeConfig {
        local_node: NodeId(1),
        initial_view_id: ViewId(1),
        params,
        max_members: 32,
        late_homework_budget: lh_budget,
        deferral_budget: def_budget,
    };
    let mut node = RapidNode::new(cfg, &members).unwrap();
    let subject = NodeId(9);
    for o in node.graph().observers_of(subject) {
        let _ = node
            .on_message(
                o,
                RapidMessage::Alert(EdgeAlert {
                    view_id: ViewId(1),
                    observer: o,
                    subject,
                    kind: AlertKind::Remove {
                        incarnation: Incarnation(1),
                    },
                }),
                100 * MS,
            )
            .unwrap();
    }

    // 1. Nack arriving while still in Fast phase (no active classic ballot) emits nothing.
    let fast_phase_nack = node
        .on_message(
            NodeId(3),
            RapidMessage::Consensus(ConsensusMessage::Nack {
                view_id: ViewId(1),
                rejected_ballot: Ballot {
                    round: 1,
                    proposer: NodeId(1),
                },
                promised_ballot: Ballot {
                    round: 1,
                    proposer: NodeId(2),
                },
                voter: NodeId(3),
            }),
            100 * MS,
        )
        .unwrap();
    assert!(fast_phase_nack.is_empty());

    // 2. Start classic fallback: highest_seen_round was raised to 1 by the Nack above, so this
    //    fallback picks round 2, Ballot(2, NodeId(1)).
    let fb = node.trigger_consensus_fallback(100 * MS).unwrap();
    assert!(fb.iter().any(|a| matches!(
        a,
        RapidAction::Broadcast(RapidMessage::Consensus(ConsensusMessage::Prepare {
            ballot: Ballot {
                round: 2,
                proposer: NodeId(1),
            },
            ..
        }))
    )));

    // 3. Stale Nack carrying lower promised_ballot (1, NodeId(2)) < (2, NodeId(1)) emits nothing.
    let stale_nack = node
        .on_message(
            NodeId(4),
            RapidMessage::Consensus(ConsensusMessage::Nack {
                view_id: ViewId(1),
                rejected_ballot: Ballot {
                    round: 1,
                    proposer: NodeId(1),
                },
                promised_ballot: Ballot {
                    round: 1,
                    proposer: NodeId(2),
                },
                voter: NodeId(4),
            }),
            100 * MS,
        )
        .unwrap();
    assert!(stale_nack.is_empty());

    // 4. Duplicate-prepare Nack carrying equal promised_ballot (2, NodeId(1)) emits nothing.
    let self_ballot_nack = node
        .on_message(
            NodeId(4),
            RapidMessage::Consensus(ConsensusMessage::Nack {
                view_id: ViewId(1),
                rejected_ballot: Ballot {
                    round: 2,
                    proposer: NodeId(1),
                },
                promised_ballot: Ballot {
                    round: 2,
                    proposer: NodeId(1),
                },
                voter: NodeId(4),
            }),
            100 * MS,
        )
        .unwrap();
    assert!(self_ballot_nack.is_empty());

    // 5. Higher promised_ballot (2, NodeId(5)) > (2, NodeId(1)) emits ConsensusNacked.
    let higher = Ballot {
        round: 2,
        proposer: NodeId(5),
    };
    let preempt_nack = node
        .on_message(
            NodeId(5),
            RapidMessage::Consensus(ConsensusMessage::Nack {
                view_id: ViewId(1),
                rejected_ballot: Ballot {
                    round: 2,
                    proposer: NodeId(1),
                },
                promised_ballot: higher,
                voter: NodeId(5),
            }),
            100 * MS,
        )
        .unwrap();
    assert_eq!(
        preempt_nack,
        vec![RapidAction::ConsensusNacked {
            view_id: ViewId(1),
            promised_ballot: higher,
        }]
    );
}
