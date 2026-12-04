//! Deterministic `hyper-sim` VOPR fault-injection suite for `hyper-liveness` hardening (W3):
//!
//! - Asymmetric packet drop (`B -> A`) with `Liveness::note_corroboration(...,
//!   CorroborationKind::IndirectReachable)` avoids spurious suspicion/election while the direct
//!   path heals, whereas a genuinely silent peer expires cleanly once corroboration stops (or hits
//!   the strict `point + α` ceiling even under continuous `BusyProgress` corroboration).
//! - Unilateral `Change::DiskSlow` detection under `Liveness::set_disk_apart(true)` STILL fires
//!   unimpeded while corroboration is active, and clears via `Change::DiskCaughtUp` once the
//!   peer's disk recovers.
//! - `GroupHealth` flags one wedged consensus group (`GroupState::Wedged`) on an otherwise healthy
//!   peer without suspecting the peer node or any sibling groups, and returns it to
//!   `GroupState::Healthy` on progress.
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

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use hyper_liveness::{
    Change, CorroborationKind, GroupChange, GroupHealth, GroupState, Liveness, MAX_BYTES, Output,
    PeerId, Settings, Suspicion, Write,
};
use hyper_sim::net::{Net, NetLimits, Path, Ticket};
use hyper_sim::{
    Clock, Discipline, Fifo, Lateness, Limits, NodeId, Record, SimError, Source, Step, StreamId,
    World, twice,
};
use hyper_timing::{Exposure, Trust};

/// Nanoseconds in one millisecond (SI definition).
const MS: u64 = 1_000_000;
/// Nanoseconds in one microsecond (SI definition).
const US: u64 = 1_000;
/// Simulated clock resolution: whole nanoseconds.
const RESOLUTION: Duration = Duration::from_nanos(1);
/// Step budget per run: generous cap so stalled runs fail fast.
const MAX_STEPS: u64 = 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ev {
    Arrive(Ticket),
    Durable {
        node: usize,
        write: Write,
        started: u64,
    },
    PeriodicLog {
        node: usize,
    },
}

#[derive(Default)]
struct Sink {
    beats: Vec<(PeerId, Vec<u8>)>,
    flush: bool,
    changes: Vec<Change>,
}

impl Output for Sink {
    fn heartbeat(&mut self, peer: PeerId, message: &[u8]) {
        self.beats.push((peer, message.to_vec()));
    }
    fn flush(&mut self) {
        self.flush = true;
    }
    fn change(&mut self, change: Change) {
        self.changes.push(change);
    }
}

struct Node {
    liveness: Liveness,
    alive: bool,
    disk_stalled: bool,
    disk_busy_until: u64,
    liveness_flush_in_flight: bool,
    log_out: VecDeque<u64>,
    stalled_writes: Vec<(Write, u64)>,
    timer_deadline: Option<u64>,
    suspicions: Vec<Suspicion>,
    disk_slows: Vec<(PeerId, u64)>,
    disk_caught_ups: Vec<(PeerId, u64)>,
    beats_from: BTreeMap<PeerId, u64>,
}

struct Sim {
    count: usize,
    world: World<Ev>,
    net: Net<Vec<u8>>,
    disk_streams: Vec<StreamId>,
    nodes: Vec<Node>,
    /// Directed links `(from_idx, to_idx)` whose heartbeats are dropped while `now <= until_ns`.
    drop_until: BTreeMap<(usize, usize), u64>,
}

impl Sim {
    fn new(source: Source, count: usize, groups_per_pair: u32, disk_apart: bool) -> Self {
        let limits = Limits {
            events: 512,
            nodes: count,
            streams: 64,
            steps: MAX_STEPS,
            trace_words: (MAX_STEPS * 4) as usize,
        };
        let mut world = World::new(source, Discipline::Ordered, limits).unwrap();
        let mut disk_streams = Vec::with_capacity(count);
        for id in 0..count {
            let clock = Clock {
                offset_ns: 0,
                rate_ppm: 0,
                wall_ns: 0,
                lateness: Lateness {
                    floor_ns: 20 * US,
                    spread_ns: 40 * US,
                },
            };
            assert_eq!(world.node(clock).unwrap(), NodeId(id as u32));
            disk_streams.push(world.stream("disk", &[id as u64]).unwrap());
        }

        let mut net = Net::new(NetLimits {
            flows: count * count,
            links: 0,
            nats: 0,
            link_messages: 0,
            messages: 512,
            bytes: 512 * MAX_BYTES,
        });
        net.set_path(Path::LAN);

        let history = Exposure::new();

        let mut nodes = Vec::with_capacity(count);
        for i in 0..count {
            let id = (i as u64) + 1;
            let mut liveness = Liveness::new(Settings {
                local: id,
                run: 1,
                max_peers: count,
                history,
                resolution: RESOLUTION,
            })
            .unwrap();
            liveness.set_disk_apart(disk_apart);
            for peer in 1..=(count as u64) {
                if peer != id {
                    for _ in 0..groups_per_pair {
                        liveness.attach(peer).unwrap();
                    }
                    liveness
                        .set_election(peer, Duration::from_millis(5))
                        .unwrap();
                }
            }
            nodes.push(Node {
                liveness,
                alive: true,
                disk_stalled: false,
                disk_busy_until: 0,
                liveness_flush_in_flight: false,
                log_out: VecDeque::new(),
                stalled_writes: Vec::new(),
                timer_deadline: None,
                suspicions: Vec::new(),
                disk_slows: Vec::new(),
                disk_caught_ups: Vec::new(),
                beats_from: BTreeMap::new(),
            });
        }

        let mut sim = Self {
            count,
            world,
            net,
            disk_streams,
            nodes,
            drop_until: BTreeMap::new(),
        };

        for i in 0..count {
            sim.submit_write(i, Write::Log);
            sim.world
                .schedule(MS, NodeId(i as u32), Ev::PeriodicLog { node: i })
                .unwrap();
            sim.poll_node(i);
        }
        sim
    }

    fn now(&self) -> u64 {
        self.world.monotonic(NodeId(0)).unwrap()
    }

    fn submit_write(&mut self, node: usize, write: Write) {
        if !self.nodes[node].alive {
            return;
        }
        if write == Write::Liveness {
            if self.nodes[node].liveness_flush_in_flight {
                return;
            }
            self.nodes[node].liveness_flush_in_flight = true;
        }
        let now = self.now();
        if write == Write::Log {
            let n = &mut self.nodes[node];
            n.log_out.push_back(now);
            n.liveness.on_pending(n.log_out.front().copied());
        }
        if self.nodes[node].disk_stalled {
            self.nodes[node].stalled_writes.push((write, now));
            return;
        }
        let jitter = self.world.below(self.disk_streams[node], 60 * US).unwrap();
        let flush_ns = 100 * US + jitter;
        let start = now.max(self.nodes[node].disk_busy_until);
        let done = start + flush_ns;
        self.nodes[node].disk_busy_until = done;
        self.world
            .schedule(
                done,
                NodeId(node as u32),
                Ev::Durable {
                    node,
                    write,
                    started: now,
                },
            )
            .unwrap();
    }

    fn stall_disk(&mut self, node: usize) {
        self.nodes[node].disk_stalled = true;
    }

    fn resume_disk(&mut self, node: usize) {
        self.nodes[node].disk_stalled = false;
        let held = std::mem::take(&mut self.nodes[node].stalled_writes);
        let now = self.now();
        for (write, started) in held {
            let jitter = self.world.below(self.disk_streams[node], 60 * US).unwrap();
            let done = now.max(self.nodes[node].disk_busy_until) + 100 * US + jitter;
            self.nodes[node].disk_busy_until = done;
            self.world
                .schedule(
                    done,
                    NodeId(node as u32),
                    Ev::Durable {
                        node,
                        write,
                        started,
                    },
                )
                .unwrap();
        }
    }

    fn kill(&mut self, node: usize) {
        self.nodes[node].alive = false;
        self.nodes[node].timer_deadline = None;
        self.world.wake(NodeId(node as u32), None).unwrap();
    }

    fn restart(&mut self, node: usize, new_run: u64, groups_per_pair: u32, disk_apart: bool) {
        let mut history = Exposure::new();
        history.on_exposure(Duration::from_secs(3_600));
        let local = (node as u64) + 1;
        let mut liveness = Liveness::new(Settings {
            local,
            run: new_run,
            max_peers: self.count + 2,
            history,
            resolution: Duration::from_nanos(1),
        })
        .unwrap();
        liveness.set_disk_apart(disk_apart);
        for other in 0..self.count {
            if other != node {
                let peer = (other as u64) + 1;
                for _ in 0..groups_per_pair {
                    liveness.attach(peer).unwrap();
                }
                liveness
                    .set_election(peer, Duration::from_millis(5))
                    .unwrap();
            }
        }
        let now = self.now();
        liveness.on_durable(Write::Log, now.saturating_sub(100 * US), now);
        self.nodes[node] = Node {
            liveness,
            alive: true,
            disk_stalled: false,
            disk_busy_until: now,
            liveness_flush_in_flight: false,
            log_out: VecDeque::new(),
            stalled_writes: Vec::new(),
            timer_deadline: None,
            suspicions: Vec::new(),
            disk_slows: Vec::new(),
            disk_caught_ups: Vec::new(),
            beats_from: BTreeMap::new(),
        };
        self.submit_write(node, Write::Log);
        self.world
            .schedule(now + MS, NodeId(node as u32), Ev::PeriodicLog { node })
            .unwrap();
        self.poll_node(node);
    }

    fn rearm(&mut self, node: usize) {
        if !self.nodes[node].alive {
            self.nodes[node].timer_deadline = None;
            self.world.wake(NodeId(node as u32), None).unwrap();
            return;
        }
        let wake = self.nodes[node].liveness.wake();
        self.nodes[node].timer_deadline = wake;
        self.world.wake(NodeId(node as u32), wake).unwrap();
    }

    fn record_changes(&mut self, node: usize, changes: Vec<Change>) {
        let n = &mut self.nodes[node];
        for change in changes {
            match change {
                Change::Suspected(s) => n.suspicions.push(s),
                Change::DiskSlow { peer, at_ns } => n.disk_slows.push((peer, at_ns)),
                Change::DiskCaughtUp { peer, at_ns } => n.disk_caught_ups.push((peer, at_ns)),
                _ => {}
            }
        }
    }

    fn drain_sink(&mut self, node: usize, sink: Sink) {
        self.record_changes(node, sink.changes);
        if sink.flush {
            self.submit_write(node, Write::Liveness);
        }
        let now = self.now();
        for (peer, bytes) in sink.beats {
            let to = usize::try_from(peer - 1).unwrap();
            if self
                .drop_until
                .get(&(node, to))
                .is_some_and(|&until| now <= until)
            {
                continue;
            }
            let size = bytes.len();
            let _ = self.net.send(
                &mut self.world,
                (NodeId(node as u32), NodeId(to as u32)),
                bytes,
                size,
                Ev::Arrive,
            );
        }
    }

    fn poll_node(&mut self, node: usize) {
        if !self.nodes[node].alive {
            return;
        }
        let now = self.now();
        let mut sink = Sink::default();
        self.nodes[node].liveness.poll(now, &mut sink);
        self.drain_sink(node, sink);
        self.rearm(node);
    }

    fn step_one(&mut self) -> Result<bool, SimError> {
        let mut fifo = Fifo;
        match self.world.next(&mut fifo)? {
            Step::Idle | Step::Spent => Ok(false),
            Step::Wake { node } => {
                let idx = node.0 as usize;
                if self.nodes[idx].alive {
                    let now = self.now();
                    if let Some(deadline) = self.nodes[idx].timer_deadline.take()
                        && now >= deadline
                    {
                        self.nodes[idx].liveness.on_wait(deadline, now);
                    }
                    self.poll_node(idx);
                }
                Ok(true)
            }
            Step::Event {
                node,
                event: Ev::Arrive(ticket),
            } => {
                if let Some(delivery) = self.net.deliver(&mut self.world, ticket, Ev::Arrive)? {
                    let to = node.0 as usize;
                    let from_peer = u64::from(delivery.from.0) + 1;
                    if self.nodes[to].alive {
                        let stamp = self.now();
                        let mut sink = Sink::default();
                        if self.nodes[to]
                            .liveness
                            .on_heartbeat(from_peer, &delivery.payload, stamp, &mut sink)
                            .is_ok()
                        {
                            *self.nodes[to].beats_from.entry(from_peer).or_insert(0) += 1;
                        }
                        self.drain_sink(to, sink);
                        self.poll_node(to);
                    }
                }
                Ok(true)
            }
            Step::Event {
                event:
                    Ev::Durable {
                        node,
                        write,
                        started,
                    },
                ..
            } => {
                if self.nodes[node].alive {
                    let now = self.now();
                    match write {
                        Write::Log => {
                            self.nodes[node].log_out.pop_front();
                            let head = self.nodes[node].log_out.front().copied();
                            self.nodes[node].liveness.on_pending(head);
                        }
                        Write::Liveness => {
                            self.nodes[node].liveness_flush_in_flight = false;
                        }
                    }
                    self.nodes[node].liveness.on_durable(write, started, now);
                    self.poll_node(node);
                }
                Ok(true)
            }
            Step::Event {
                event: Ev::PeriodicLog { node },
                ..
            } => {
                if self.nodes[node].alive {
                    if self.nodes[node].log_out.len() < 4 {
                        self.submit_write(node, Write::Log);
                    }
                    let next = self.now() + 2 * MS;
                    self.world
                        .schedule(next, NodeId(node as u32), Ev::PeriodicLog { node })
                        .unwrap();
                }
                Ok(true)
            }
        }
    }

    fn run_until(&mut self, label: &str, stop: impl Fn(&Self) -> bool) -> Result<(), SimError> {
        while !stop(self) {
            assert!(
                self.step_one()?,
                "world stopped (idle or budget spent) before reaching: {label}"
            );
        }
        Ok(())
    }

    fn all_pairs_configured(&self) -> bool {
        (0..self.count).all(|a| {
            (0..self.count).filter(|&b| b != a).all(|b| {
                let peer = (b as u64) + 1;
                self.nodes[a].liveness.configuration(peer).is_some()
                    && matches!(
                        self.nodes[a].liveness.trust(peer),
                        Some(Trust::Trusted { .. })
                    )
            })
        })
    }
}

/// Asymmetric drop (`B -> A`) with third-party `IndirectReachable` corroboration prevents spurious
/// suspicion while the direct path recovers, whereas a genuinely silent peer expires cleanly even
/// if corroboration stops or hits the strict `point + α` bound.
fn run_asymmetric_corroboration_and_bounded_expiry(source: Source) -> Result<Record, SimError> {
    let mut sim = Sim::new(source, 3, 1, false);
    sim.run_until("all pairs configured", Sim::all_pairs_configured)?;

    let cfg = sim.nodes[0].liveness.configuration(2).unwrap();
    let margin_ns = u64::try_from(cfg.current.margin.as_nanos()).unwrap();
    let Trust::Trusted { until_ns: point } = sim.nodes[0].liveness.trust(2).unwrap() else {
        panic!("expected node 0 to trust peer 2");
    };

    // Phase A: Inject asymmetric fault on link `1 -> 0`: drop heartbeats sent before
    // `point - margin_ns / 2` and slow the recovering `1 -> 0` path by `margin_ns / 2` so the
    // first direct heartbeat after the drop arrives strictly inside `(point, point + margin_ns)`
    // while `1 -> 2` stays clean. Node 2 relays `CorroborationKind::IndirectReachable` to node 0,
    // preventing spurious suspicion past `point`.
    let drop_end = point.saturating_sub(margin_ns / 2);
    sim.drop_until.insert((1, 0), drop_end);
    sim.net
        .set_pair_path(NodeId(1), NodeId(0), Path::in_order(margin_ns / 2, 20 * US))
        .unwrap();
    let mut last_relayed = sim.nodes[2].beats_from.get(&2).copied().unwrap_or(0);
    let mut relayed_count = 0u64;
    while sim.now() <= point {
        assert!(sim.step_one()?);
        let seen_by_c = sim.nodes[2].beats_from.get(&2).copied().unwrap_or(0);
        if seen_by_c > last_relayed {
            last_relayed = seen_by_c;
            let now = sim.now();
            sim.nodes[0]
                .liveness
                .note_corroboration(2, now, CorroborationKind::IndirectReachable)
                .unwrap();
            sim.rearm(0);
            relayed_count += 1;
        }
    }
    assert!(
        relayed_count > 0,
        "node 2 must relay at least one IndirectReachable corroboration"
    );
    // Poll node 0 strictly past the original freshness `point` to prove suspicion did not fire.
    sim.poll_node(0);

    assert!(
        sim.now() > point,
        "clock advanced strictly past original freshness point"
    );
    assert!(
        sim.nodes[0].liveness.corroboration(2).is_some(),
        "corroboration must be actively holding freshness past original point"
    );
    assert!(
        sim.nodes[0].suspicions.is_empty(),
        "asymmetric drop with indirect corroboration must not spuriously suspect peer 2: {:?}",
        sim.nodes[0].suspicions
    );
    assert!(matches!(
        sim.nodes[0].liveness.trust(2),
        Some(Trust::Trusted { .. })
    ));

    // Wait for the recovering direct heartbeat from node 1 to arrive before `point + margin_ns`
    // and clear corroboration with zero suspicions, then restore the LAN path.
    sim.drop_until.remove(&(1, 0));
    let before_heal = sim.nodes[0].beats_from.get(&2).copied().unwrap_or(0);
    sim.run_until("direct heartbeat arrives after asymmetric heal", |s| {
        s.nodes[0].beats_from.get(&2).copied().unwrap_or(0) > before_heal
    })?;
    sim.net
        .set_pair_path(NodeId(1), NodeId(0), Path::LAN)
        .unwrap();
    assert_eq!(
        sim.nodes[0].liveness.corroboration(2),
        None,
        "fresh direct heartbeat must clear active corroboration"
    );
    assert!(
        sim.nodes[0].suspicions.is_empty(),
        "unexpected suspicion during heal (point={point}, margin_ns={margin_ns}, now={}): {:?}",
        sim.now(),
        sim.nodes[0].suspicions
    );

    // Phase B: Kill node 1 permanently. Even if node 0 receives repeated `BusyProgress`
    // corroborations, suspicion MUST fire once `point + margin_ns` passes; node 2 (without
    // corroboration once node 1 stops) also suspects node 1 cleanly.
    let Trust::Trusted {
        until_ns: kill_point,
    } = sim.nodes[0].liveness.trust(2).unwrap()
    else {
        panic!("expected peer 2 trusted before kill");
    };
    let kill_margin = u64::try_from(
        sim.nodes[0]
            .liveness
            .configuration(2)
            .unwrap()
            .current
            .margin
            .as_nanos(),
    )
    .unwrap();
    let hard_ceiling = kill_point + kill_margin;

    sim.kill(1);
    let mut fed_corrob = 0u64;
    while !matches!(sim.nodes[0].liveness.trust(2), Some(Trust::Suspected))
        || !matches!(sim.nodes[2].liveness.trust(2), Some(Trust::Suspected))
    {
        assert!(sim.step_one()?);
        let now = sim.now();
        if now < hard_ceiling && fed_corrob < 8 {
            let _ =
                sim.nodes[0]
                    .liveness
                    .note_corroboration(2, now, CorroborationKind::BusyProgress);
            sim.rearm(0);
            fed_corrob += 1;
        }
    }

    let suspicion = sim.nodes[0]
        .suspicions
        .iter()
        .find(|s| s.peer == 2)
        .expect("node 0 must suspect truly silent peer 2");
    assert!(
        suspicion.at_ns <= hard_ceiling,
        "corroboration ceiling must hold: suspected at {}, ceiling {}",
        suspicion.at_ns,
        hard_ceiling
    );
    assert!(
        sim.nodes[2].suspicions.iter().any(|s| s.peer == 2),
        "node 2 must also suspect silent peer 2"
    );

    Ok(sim.world.finish())
}

#[test]
fn asymmetric_drop_corroboration_avoids_spurious_suspicion_while_silent_peer_expires() {
    twice(0, run_asymmetric_corroboration_and_bounded_expiry)
        .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_asymmetric_corroboration_and_bounded_expiry(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// Active `note_corroboration` NEVER suppresses unilateral `Change::DiskSlow` detection under
/// `set_disk_apart(true)`, and `Change::DiskCaughtUp` fires once the disk recovers.
fn run_corroboration_never_masks_disk_slow(source: Source) -> Result<Record, SimError> {
    let mut sim = Sim::new(source, 3, 1, true);
    sim.run_until("all pairs configured", Sim::all_pairs_configured)?;

    // Stall node 1's disk while keeping its process alive and feeding continuous corroboration to
    // node 0 about peer 2.
    sim.stall_disk(1);
    while sim.nodes[0].disk_slows.iter().all(|(peer, _)| *peer != 2) {
        assert!(sim.step_one()?);
        let now = sim.now();
        sim.nodes[0]
            .liveness
            .note_corroboration(2, now, CorroborationKind::IndirectReachable)
            .unwrap();
        sim.nodes[0]
            .liveness
            .note_corroboration(2, now, CorroborationKind::BusyProgress)
            .unwrap();
    }

    // Unilateral DiskSlow fired unimpeded while node 1's process stayed Trusted!
    assert!(
        sim.nodes[0].disk_slows.iter().any(|(peer, _)| *peer == 2),
        "DiskSlow must fire unimpeded under active corroboration"
    );
    assert!(
        sim.nodes[0].suspicions.is_empty(),
        "live process with slow disk under set_disk_apart(true) must not be suspected: {:?}",
        sim.nodes[0].suspicions
    );

    // Resume node 1's disk: DiskCaughtUp fires cleanly.
    sim.resume_disk(1);
    sim.run_until("DiskCaughtUp observed for peer 2", |s| {
        s.nodes[0]
            .disk_caught_ups
            .iter()
            .any(|(peer, _)| *peer == 2)
    })?;
    assert!(sim.nodes[0].suspicions.is_empty());

    Ok(sim.world.finish())
}

#[test]
fn corroboration_never_suppresses_unilateral_disk_slow() {
    twice(0, run_corroboration_never_masks_disk_slow)
        .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_corroboration_never_masks_disk_slow(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// `GroupHealth` flags one wedged group (`GroupState::Wedged`) on a live peer without suspecting
/// the peer node or sibling groups, and clears back to `GroupState::Healthy` once it progresses.
fn run_group_health_single_wedged_group(source: Source) -> Result<Record, SimError> {
    let groups = [10u64, 20, 30, 40];
    let mut sim = Sim::new(source, 2, groups.len() as u32, false);
    sim.run_until("pair configured", Sim::all_pairs_configured)?;

    let mut health = GroupHealth::new(16).unwrap();
    for &g in &groups {
        health.track(g, 2).unwrap();
    }

    // Record several healthy group completion cycles across all four groups so every group has a
    // measured progress tail.
    let mut changes: Vec<GroupChange> = Vec::with_capacity(8);
    for _ in 0..6 {
        let start = sim.now();
        for &g in &groups {
            health
                .note_pending(g, 2, start, &sim.nodes[0].liveness)
                .unwrap();
        }
        let target = start + 500 * US;
        sim.run_until("healthy group completion", |s| s.now() >= target)?;
        let done = sim.now();
        for &g in &groups {
            assert_eq!(health.note_progress(g, 2, done), None);
        }
        health.poll(done, &sim.nodes[0].liveness, &mut changes);
        assert!(changes.is_empty(), "healthy groups must never wedge");
    }

    // Wedge ONLY group 20 on live peer 2; sibling groups 10, 30, 40 keep making progress while the
    // single O(1) node-pair heartbeat stream remains healthy and Trusted.
    let wedge_at = sim.now();
    health
        .note_pending(20, 2, wedge_at, &sim.nodes[0].liveness)
        .unwrap();

    let mut observed_wedge: Option<GroupChange> = None;
    let mut last_sibling_cycle = wedge_at;
    while observed_wedge.is_none() {
        assert!(sim.step_one()?);
        let now = sim.now();
        if now.saturating_sub(last_sibling_cycle) >= MS {
            for &g in &[10u64, 30, 40] {
                health
                    .note_pending(g, 2, last_sibling_cycle, &sim.nodes[0].liveness)
                    .unwrap();
                let _ = health.note_progress(g, 2, now);
            }
            last_sibling_cycle = now;
        }
        health.poll(now, &sim.nodes[0].liveness, &mut changes);
        for &c in &changes {
            assert_eq!(c.group, 20, "only wedged group 20 may transition: {c:?}");
            assert_eq!(c.peer, 2);
            assert_eq!(c.state, GroupState::Wedged);
            observed_wedge = Some(c);
        }
    }

    assert_eq!(health.state(20, 2), Some(GroupState::Wedged));
    for &sibling in &[10u64, 30, 40] {
        assert_eq!(
            health.state(sibling, 2),
            Some(GroupState::Healthy),
            "sibling group {sibling} must stay Healthy"
        );
    }
    assert_eq!(health.wedged().collect::<Vec<_>>(), vec![(20, 2)]);
    assert!(
        sim.nodes[0].suspicions.is_empty(),
        "live node hosting one wedged group must NOT be suspected"
    );
    assert!(matches!(
        sim.nodes[0].liveness.trust(2),
        Some(Trust::Trusted { .. })
    ));

    // Group 20 un-wedges: note_progress returns Some(GroupState::Healthy) and clears wedged set.
    let recover_at = sim.now();
    assert_eq!(
        health.note_progress(20, 2, recover_at),
        Some(GroupState::Healthy)
    );
    assert_eq!(health.state(20, 2), Some(GroupState::Healthy));
    assert_eq!(health.wedged().count(), 0);

    Ok(sim.world.finish())
}

#[test]
fn group_health_flags_one_wedged_group_without_suspecting_node_or_siblings() {
    twice(0, run_group_health_single_wedged_group)
        .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_group_health_single_wedged_group(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// `GroupHealth` recovers cleanly across both peer detach/reattach (re-baselining `taken` so a
/// wedged group is still detected promptly) and peer crash/restart (clearing stale pre-restart
/// pending work to avoid false `Wedged` AND clearing a prior `Wedged` state back to `Healthy`).
fn run_group_health_detach_reattach_and_restart(source: Source) -> Result<Record, SimError> {
    let mut sim = Sim::new(source, 2, 2, false);
    sim.run_until("pair configured", Sim::all_pairs_configured)?;

    let mut health = GroupHealth::new(8).unwrap();
    let mut changes: Vec<GroupChange> = Vec::with_capacity(8);

    // Phase A (detach/reattach on same run): accumulate a high `taken`, record pending on
    // group 1, detach & reattach (resetting `taken` to 0), and verify group 1 still transitions
    // to `Wedged` well before `taken` climbs back past `old_taken`.
    let target_taken = sim.nodes[0].liveness.report(2).unwrap().taken + 150;
    sim.run_until("accumulate high taken before detach", |s| {
        s.nodes[0].liveness.report(2).unwrap().taken >= target_taken
    })?;
    let old_taken = sim.nodes[0].liveness.report(2).unwrap().taken;
    let now = sim.now();
    health
        .note_pending(1, 2, now, &sim.nodes[0].liveness)
        .unwrap();
    sim.nodes[0].liveness.detach(2).unwrap();
    sim.nodes[0].liveness.detach(2).unwrap();
    sim.nodes[1].liveness.detach(1).unwrap();
    sim.nodes[1].liveness.detach(1).unwrap();
    sim.nodes[0].liveness.attach(2).unwrap();
    sim.nodes[0].liveness.attach(2).unwrap();
    sim.nodes[1].liveness.attach(1).unwrap();
    sim.nodes[1].liveness.attach(1).unwrap();
    sim.nodes[0]
        .liveness
        .set_election(2, Duration::from_millis(5))
        .unwrap();
    sim.nodes[1]
        .liveness
        .set_election(1, Duration::from_millis(5))
        .unwrap();
    sim.rearm(0);
    sim.rearm(1);

    while health.state(1, 2) != Some(GroupState::Wedged) {
        assert!(sim.step_one()?);
        let now = sim.now();
        health.poll(now, &sim.nodes[0].liveness, &mut changes);
    }
    let taken_at_wedge = sim.nodes[0].liveness.report(2).unwrap().taken;
    assert!(
        taken_at_wedge < old_taken,
        "re-baselined wedge detection must fire before taken ({taken_at_wedge}) reaches pre-detach count ({old_taken})"
    );

    // Phase B (crash/restart): group 1 is currently Wedged, and group 2 has pending work from
    // run 1 that has not yet wedged. Kill peer 2 past freshness, then restart peer 2 on run = 2.
    let before_crash = sim.now();
    health
        .note_pending(2, 2, before_crash, &sim.nodes[0].liveness)
        .unwrap();
    assert_eq!(health.state(2, 2), Some(GroupState::Healthy));

    let freshness_ns = u64::try_from(
        sim.nodes[0]
            .liveness
            .report(2)
            .unwrap()
            .freshness
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    sim.kill(1);
    let resume_at = before_crash + freshness_ns + 5 * MS;
    sim.run_until("peer 2 suspected while down", |s| {
        s.now() >= resume_at && matches!(s.nodes[0].liveness.trust(2), Some(Trust::Suspected))
    })?;
    sim.restart(1, 2, 2, false);

    // Run until node 0 observes run = 2 and trusts peer 2 again: group 1 MUST emit Healthy
    // (clearing prior Wedged) and group 2 MUST NEVER falsely flip Wedged!
    let mut cleared_group1 = false;
    while !(cleared_group1
        && sim.nodes[0].liveness.observed_run(2) == Some(2)
        && matches!(sim.nodes[0].liveness.trust(2), Some(Trust::Trusted { .. })))
    {
        assert!(sim.step_one()?);
        let now = sim.now();
        health.poll(now, &sim.nodes[0].liveness, &mut changes);
        for &c in &changes {
            if c.group == 1 && c.peer == 2 && c.state == GroupState::Healthy {
                cleared_group1 = true;
            }
            assert_ne!(
                (c.group, c.state),
                (2, GroupState::Wedged),
                "stale pre-restart pending on group 2 must never falsely trigger Wedged"
            );
        }
    }
    assert!(cleared_group1);
    assert_eq!(health.state(1, 2), Some(GroupState::Healthy));
    assert_eq!(health.state(2, 2), Some(GroupState::Healthy));
    assert_eq!(health.wedged().count(), 0);

    Ok(sim.world.finish())
}

#[test]
fn group_health_handles_detach_reattach_and_peer_restart() {
    twice(0, run_group_health_detach_reattach_and_restart)
        .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_group_health_detach_reattach_and_restart(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}
