//! Deterministic `hyper-sim` VOPR fault-injection suite for `hyper-transport` / `hyper-timing`
//! hardening (W3):
//!
//! - `LoadShedder` on live `Endpoint` pairs over `hyper-sim::World` + `Net`: strict
//!   `Classes::rank(class) == 0` (`Control`) survival under a heavy `rank > 0` burst (shed
//!   requests return `Refusal::Busy` without starving `rank == 0` or exhausting exchange slots),
//!   and automatic expiry strictly on clock advance with zero intervening traffic.
//! - `RetryBudget`, `CircuitBreaker`, `decorrelated_jitter`, `jitter_retry_after`, and `spread`
//!   storm containment under a simulated 100% failure burst across synchronized clients.
//! - `FailSlowGrader` isolating an outlier-slow peer (`Healthy -> Suspect -> Drain`) while
//!   staying immune to uniform fleet-wide slowdowns and recovering once the peer rejoins the
//!   fleet median.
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

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use common::{Kind, Mantle, Pki, Role, credentials, name};
use hyper_sim::net::{Net, NetLimits, Path, Ticket};
use hyper_sim::{
    Anchor, Clock, Discipline, Fifo, Limits as SimLimits, NodeId, Record, SimError, Source, Step,
    World, twice,
};
use hyper_timing::{
    BreakerRefusal, BreakerState, CircuitBreaker, CircuitBreakerConfig, FailSlowConfig,
    FailSlowGrade, FailSlowGrader, RetryBudget, RetryBudgetConfig, RetryRefusal,
    decorrelated_jitter, jitter_retry_after,
};
use hyper_transport::tls::Tls;
use hyper_transport::{
    Acknowledgement, AdmissionLimits, AskQueue, Authenticated, Config, Directory, EcnCodepoint,
    Endpoint, Event, Fixed, Limits, LoadShedder, PeerId, Progress, Refusal, StreamCredit,
    congestion, spread,
};

/// Nanoseconds in one millisecond (SI definition).
const MS: u64 = 1_000_000;
/// Nanoseconds in one microsecond (SI definition).
const US: u64 = 1_000;
/// Nanoseconds in one second (SI definition).
const SEC: u64 = 1_000_000_000;
/// Step budget per simulated run.
const MAX_STEPS: u64 = 60_000;

struct CertBundle {
    root: Vec<u8>,
    cert1: Vec<u8>,
    key1: Vec<u8>,
    cert2: Vec<u8>,
    key2: Vec<u8>,
}

impl CertBundle {
    fn generate() -> Self {
        let pki = Pki::new();
        let (cert1, key1) = pki.issue(&name(1));
        let (cert2, key2) = pki.issue(&name(2));
        Self {
            root: pki.root,
            cert1,
            key1,
            cert2,
            key2,
        }
    }
}

struct SimDir {
    certs: Vec<(PeerId, Vec<u8>)>,
}

impl Directory for SimDir {
    type Role = Role;
    fn identify(&mut self, auth: &Authenticated<'_>) -> Option<(PeerId, Role)> {
        let cert = auth.certificate?;
        self.certs
            .iter()
            .find(|(_, der)| der.as_slice() == cert)
            .map(|(peer, _)| (*peer, Role::Node))
    }
    fn server_name(&self, peer: PeerId) -> Option<&str> {
        match peer {
            1 => Some("node-1"),
            2 => Some("node-2"),
            _ => None,
        }
    }
}

type Node = Endpoint<Mantle, Fixed, SimDir>;

fn transport_limits() -> Limits {
    Limits {
        admission: AdmissionLimits {
            pending: 4,
            identities: 4,
            connections: 4,
            per_identity: 2,
        },
        streams_per_connection: 24,
        stream_credit: StreamCredit::Fixed,
        ask_queue: AskQueue::Table,
        exchanges: 32,
        lanes_per_peer: 4,
        lane_window: 8,
        lossless_lane_window: 1,
        max_head: 4_096,
        window_ceiling: 1 << 20,
        serve_period: Duration::from_secs(2),
        idle_timeout: Duration::from_secs(30),
        keep_alive: None,
        max_responses: 32,
        receive_chunks: 16,
        retry_bytes: None,
        acknowledgement: Acknowledgement::Replies,
        fec_window: None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransportEv {
    Arrive(Ticket),
    FireAt,
}

struct PairSim {
    anchor: Anchor,
    t0: Instant,
    world: World<TransportEv>,
    net: Net<(Option<EcnCodepoint>, Vec<u8>)>,
    client: Node,
    server: Node,
    addr_client: SocketAddr,
    addr_server: SocketAddr,
    client_events: Vec<Event<Mantle>>,
    server_events: Vec<Event<Mantle>>,
    tx_buf: Vec<u8>,
}

impl PairSim {
    fn new(source: Source, certs: &CertBundle) -> Self {
        let anchor = Anchor::new();
        let limits = SimLimits {
            events: 4_096,
            nodes: 2,
            streams: 16,
            steps: MAX_STEPS,
            trace_words: (MAX_STEPS * 4) as usize,
        };
        let mut world = World::new(source, Discipline::Ordered, limits).unwrap();
        assert_eq!(world.node(Clock::default()).unwrap(), NodeId(0));
        assert_eq!(world.node(Clock::default()).unwrap(), NodeId(1));

        let mut net = Net::new(NetLimits {
            flows: 4,
            links: 0,
            nats: 0,
            link_messages: 0,
            messages: 4_096,
            bytes: 4_096 * 2_048,
        });
        net.set_path(Path::LAN);

        let now = anchor.instant(0).unwrap();
        let dir_certs = vec![(1, certs.cert1.clone()), (2, certs.cert2.clone())];
        let build = |cert: &[u8], key: &[u8], seed: u8| {
            let creds = credentials(&certs.root, cert, key);
            let tls = Tls::mutual(&creds, true).unwrap();
            let config = Config {
                tls,
                role: Role::Node,
                limits: transport_limits(),
                congestion: congestion::Congestion::default(),
            };
            let mut ep = Endpoint::new_seeded(
                config,
                Fixed::new(16 << 20, 64),
                SimDir {
                    certs: dir_certs.clone(),
                },
                now,
                [seed; 32],
            )
            .unwrap();
            #[cfg(feature = "oracle")]
            ep.set_oracle(true);
            ep
        };

        let client = build(&certs.cert1, &certs.key1, 1);
        let server = build(&certs.cert2, &certs.key2, 2);
        let addr_client = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 20001);
        let addr_server = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 20002);

        Self {
            anchor,
            t0: now,
            world,
            net,
            client,
            server,
            addr_client,
            addr_server,
            client_events: Vec::new(),
            server_events: Vec::new(),
            tx_buf: Vec::new(),
        }
    }

    fn now_ns(&self) -> u64 {
        self.world.monotonic(NodeId(0)).unwrap()
    }

    fn now(&self) -> Instant {
        self.anchor.instant(self.now_ns()).unwrap()
    }

    fn flush_transmits(&mut self) {
        let now = self.now();
        while let Some(tx) = self.client.poll_transmit(now, &mut self.tx_buf) {
            let bytes = self.tx_buf.clone();
            let len = bytes.len();
            self.net
                .send(
                    &mut self.world,
                    (NodeId(0), NodeId(1)),
                    (tx.ecn, bytes),
                    len,
                    TransportEv::Arrive,
                )
                .unwrap();
        }
        while let Some(tx) = self.server.poll_transmit(now, &mut self.tx_buf) {
            let bytes = self.tx_buf.clone();
            let len = bytes.len();
            self.net
                .send(
                    &mut self.world,
                    (NodeId(1), NodeId(0)),
                    (tx.ecn, bytes),
                    len,
                    TransportEv::Arrive,
                )
                .unwrap();
        }
        self.rearm_timers();
    }

    fn instant_ns(&self, t: Instant) -> u64 {
        u64::try_from(t.saturating_duration_since(self.t0).as_nanos()).unwrap()
    }

    fn rearm_timers(&mut self) {
        let client_wake = self.client.poll_timeout().map(|t| self.instant_ns(t));
        let server_wake = self.server.poll_timeout().map(|t| self.instant_ns(t));
        self.world.wake(NodeId(0), client_wake).unwrap();
        self.world.wake(NodeId(1), server_wake).unwrap();
    }

    fn drain_events(&mut self) {
        while let Some(ev) = self.client.poll_event() {
            self.client_events.push(ev);
        }
        while let Some(ev) = self.server.poll_event() {
            self.server_events.push(ev);
        }
    }

    fn pump_until_quiet(&mut self) -> Result<(), SimError> {
        self.flush_transmits();
        self.drain_events();
        let mut fifo = Fifo;
        while self.net.in_flight().0 > 0 {
            match self.world.next(&mut fifo)? {
                Step::Idle | Step::Spent => break,
                Step::Wake { node } => {
                    let now = self.now();
                    if node == NodeId(0) {
                        self.client.handle_timeout(now);
                    } else {
                        self.server.handle_timeout(now);
                    }
                    self.flush_transmits();
                    self.drain_events();
                }
                Step::Event {
                    node,
                    event: TransportEv::Arrive(ticket),
                } => {
                    if let Some(delivery) =
                        self.net
                            .deliver(&mut self.world, ticket, TransportEv::Arrive)?
                    {
                        let now = self.now();
                        let (ecn, payload) = delivery.payload;
                        if node == NodeId(0) {
                            self.client
                                .handle_datagram(now, self.addr_server, ecn, &payload);
                        } else {
                            self.server
                                .handle_datagram(now, self.addr_client, ecn, &payload);
                        }
                        self.flush_transmits();
                        self.drain_events();
                    }
                }
                Step::Event {
                    event: TransportEv::FireAt,
                    ..
                } => {}
            }
        }
        Ok(())
    }

    fn advance_silent_to(&mut self, target_ns: u64) -> Result<(), SimError> {
        self.world
            .schedule(target_ns, NodeId(1), TransportEv::FireAt)
            .unwrap();
        let mut fifo = Fifo;
        while self.now_ns() < target_ns {
            match self.world.next(&mut fifo)? {
                Step::Idle | Step::Spent => break,
                Step::Wake { node } => {
                    let now = self.now();
                    if node == NodeId(0) {
                        self.client.handle_timeout(now);
                    } else {
                        self.server.handle_timeout(now);
                    }
                    self.flush_transmits();
                    self.drain_events();
                }
                Step::Event {
                    node,
                    event: TransportEv::Arrive(ticket),
                } => {
                    if let Some(delivery) =
                        self.net
                            .deliver(&mut self.world, ticket, TransportEv::Arrive)?
                    {
                        let now = self.now();
                        let (ecn, payload) = delivery.payload;
                        if node == NodeId(0) {
                            self.client
                                .handle_datagram(now, self.addr_server, ecn, &payload);
                        } else {
                            self.server
                                .handle_datagram(now, self.addr_client, ecn, &payload);
                        }
                        self.flush_transmits();
                        self.drain_events();
                    }
                }
                Step::Event {
                    event: TransportEv::FireAt,
                    ..
                } => break,
            }
        }
        Ok(())
    }
}

/// `LoadShedder` on live `Endpoint`s:
/// - heavy burst of `rank > 0` requests (`> Limits::exchanges`) returns `Refusal::Busy` without
///   consuming server exchange slots or emitting `Event::Request`,
/// - interleaved `rank == 0` (`Control`) requests and lane frames pass and complete cleanly,
/// - advancing the clock past `shed_until` with zero traffic auto-expires shedding so subsequent
///   `rank > 0` requests succeed normally.
fn run_load_shedder_burst_and_expiry(
    source: Source,
    certs: &CertBundle,
) -> Result<Record, SimError> {
    let mut sim = PairSim::new(source, certs);
    let t0 = sim.now();
    sim.client.connect(t0, 2, sim.addr_server).unwrap();
    sim.pump_until_quiet()?;
    assert!(
        sim.client_events
            .iter()
            .any(|ev| matches!(ev, Event::Connected { peer: 2, .. })),
        "client must connect to server"
    );
    sim.client_events.clear();
    sim.server_events.clear();

    let progress = Progress::new(Duration::from_secs(2)).unwrap();
    let shed_start = sim.now();
    let shed_duration = Duration::from_secs(2);
    sim.server.set_load_shedder(LoadShedder::new());
    sim.server.shed_for(shed_start, shed_duration);
    assert!(sim.server.shed_active(shed_start));

    // Fire 48 rank == 1 (`Kind::Get`) requests (> Limits::exchanges = 32) in 6 bursts of 8,
    // interleaved with 6 rank == 0 (`Kind::Vote`) requests and both bulk (`Kind::Snapshot`) and
    // control (`Kind::Append`) lane frames.
    let mut busy_refusals = 0u64;
    let mut vote_replies = 0u64;
    let mut appends_received = 0u64;
    let dropped_before = sim.server.stats().frames_dropped;

    for batch in 0..6u64 {
        let now = sim.now();
        let mut batch_gets = Vec::new();
        for i in 0..8u64 {
            let id = sim
                .client
                .open(
                    now,
                    2,
                    Kind::Get,
                    format!("burst-{batch}-{i}").as_bytes(),
                    None,
                    progress,
                )
                .unwrap();
            batch_gets.push(id);
        }
        let vote_id = sim
            .client
            .open(
                now,
                2,
                Kind::Vote,
                format!("vote-{batch}").as_bytes(),
                None,
                progress,
            )
            .unwrap();
        sim.client
            .send_frame(2, 1, Kind::Snapshot, b"bulk-snapshot-frame")
            .unwrap();
        sim.client
            .send_frame(2, 0, Kind::Append, b"raft-control-append")
            .unwrap();
        sim.pump_until_quiet()?;

        // Server must see ONLY rank == 0 `Kind::Vote` requests and `Kind::Append` lane frames;
        // zero `Kind::Get` requests and zero `Kind::Snapshot` frames may leak through!
        let mut server_votes = Vec::new();
        for ev in sim.server_events.drain(..) {
            match ev {
                Event::Request {
                    exchange,
                    kind: Kind::Vote,
                    ..
                } => server_votes.push(exchange),
                Event::Request { kind, .. } => {
                    panic!("non-critical request {kind:?} leaked through active LoadShedder");
                }
                Event::Frame {
                    kind: Kind::Append,
                    frame,
                    ..
                } => {
                    appends_received += 1;
                    sim.server.release(frame);
                }
                Event::Frame { kind, .. } => {
                    panic!("non-critical lane frame {kind:?} leaked through active LoadShedder");
                }
                _ => {}
            }
        }
        assert_eq!(
            server_votes.len(),
            1,
            "batch {batch}: rank == 0 Vote must arrive unimpeded"
        );
        for srv_ex in server_votes {
            sim.server.reply(srv_ex, b"vote-granted", None).unwrap();
            sim.server.end(srv_ex);
        }
        sim.pump_until_quiet()?;

        for ev in sim.client_events.drain(..) {
            match ev {
                Event::Refused {
                    exchange,
                    refusal: Refusal::Busy,
                    by_peer: true,
                } if batch_gets.contains(&exchange) => {
                    busy_refusals += 1;
                }
                Event::Reply { exchange, .. } if exchange == vote_id => {
                    vote_replies += 1;
                }
                other => {
                    assert!(
                        !matches!(other, Event::Reply { exchange, .. } if batch_gets.contains(&exchange)),
                        "shed Get must never receive Reply: {other:?}"
                    );
                }
            }
        }
        sim.client.end(vote_id);
        sim.pump_until_quiet()?;
    }

    assert_eq!(
        busy_refusals, 48,
        "all 48 burst Get requests must be shed Busy"
    );
    assert_eq!(
        vote_replies, 6,
        "all 6 rank == 0 Vote requests must complete"
    );
    assert_eq!(
        appends_received, 6,
        "all 6 rank == 0 Append lane frames must arrive"
    );
    assert!(
        sim.server.stats().frames_dropped >= dropped_before + 6,
        "all 6 bulk Snapshot frames must be dropped"
    );
    assert_eq!(
        sim.server.stats().exchanges,
        0,
        "shed burst must never leak or exhaust server exchange slots"
    );
    assert_eq!(sim.server.load_shedder().stats().shed, 48 + 6);
    assert_eq!(sim.server.load_shedder().stats().exempted, 6 + 6);

    // Advance simulated clock past `shed_start + shed_duration` with ZERO new traffic!
    let target_ns = sim.instant_ns(shed_start) + 2_500 * MS;
    sim.advance_silent_to(target_ns)?;
    let t_after = sim.now();
    assert!(
        !sim.server.shed_active(t_after),
        "LoadShedder must auto-expire strictly on clock advance with zero traffic"
    );

    // Next rank == 1 `Kind::Get` succeeds end-to-end.
    let post_id = sim
        .client
        .open(t_after, 2, Kind::Get, b"after-auto-expiry", None, progress)
        .unwrap();
    sim.pump_until_quiet()?;
    let srv_ex = sim
        .server_events
        .drain(..)
        .find_map(|ev| match ev {
            Event::Request {
                exchange,
                kind: Kind::Get,
                ..
            } => Some(exchange),
            _ => None,
        })
        .expect("rank == 1 Get must be admitted after LoadShedder auto-expiry");
    sim.server.reply(srv_ex, b"post-expiry-ok", None).unwrap();
    sim.server.end(srv_ex);
    sim.pump_until_quiet()?;
    assert!(
        sim.client_events
            .drain(..)
            .any(|ev| matches!(ev, Event::Reply { exchange, .. } if exchange == post_id)),
        "post-expiry Get must receive Reply"
    );
    sim.client.end(post_id);

    #[cfg(feature = "oracle")]
    {
        assert_eq!(sim.client.oracle_mismatches(), 0);
        assert_eq!(sim.server.oracle_mismatches(), 0);
    }

    Ok(sim.world.finish())
}

#[test]
fn load_shedder_auto_expires_and_preserves_rank_zero_under_burst() {
    let certs = CertBundle::generate();
    twice(0, |source| {
        run_load_shedder_burst_and_expiry(source, &certs)
    })
    .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_load_shedder_burst_and_expiry(Source::Seed(seed), &certs)
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StormEv {
    ClientRetry { client: usize },
    PeerRecovers,
}

/// `RetryBudget`, `CircuitBreaker`, `decorrelated_jitter`, `jitter_retry_after`, and `spread`
/// contain a 100% failure burst across 12 synchronized clients and recover cleanly when the peer
/// heals.
fn run_storm_containment_sim(source: Source) -> Result<Record, SimError> {
    let anchor = Anchor::new();
    let limits = SimLimits {
        events: 4_096,
        nodes: 1,
        streams: 16,
        steps: MAX_STEPS,
        trace_words: (MAX_STEPS * 4) as usize,
    };
    let mut world = World::<StormEv>::new(source, Discipline::Ordered, limits).unwrap();
    world.node(Clock::default()).unwrap();
    let rng = world.stream("storm_rng", &[1]).unwrap();

    let t0 = anchor.instant(0).unwrap();
    let mut budget = RetryBudget::new(
        RetryBudgetConfig {
            ratio: (1, 5),
            reserve: 2,
            capacity: 4,
            window: Duration::from_secs(10),
        },
        t0,
    )
    .unwrap();
    let mut breaker = CircuitBreaker::new(CircuitBreakerConfig {
        failure_threshold: 3,
        half_open_probes: 2,
        recovery_threshold: 2,
        open_base: Duration::from_millis(100),
        open_cap: Duration::from_secs(2),
    })
    .unwrap();

    // 1) Synchronized 100% failure burst: 100 fresh attempts at t0..t0+100ms against a down peer.
    let mut breaker_refusals = 0u64;
    let mut budget_refusals = 0u64;
    let mut first_retry_instants = BTreeSet::new();
    let mut client_prev = [Duration::from_millis(20); 12];
    let base_backoff = Duration::from_millis(20);
    let cap_backoff = Duration::from_millis(500);
    let measured_rtt = Duration::from_millis(15);

    for i in 0..100u64 {
        let now_ns = i * MS;
        let now = anchor.instant(now_ns).unwrap();
        budget.record_request(now);
        match breaker.allow(now) {
            Ok(()) => {
                // Peer is down -> failure trips breaker after 3 consecutive failures.
                let draw = world.below(rng, u64::MAX).unwrap();
                breaker.on_failure_jittered(now, draw);
            }
            Err(BreakerRefusal::Open { .. }) => {
                breaker_refusals += 1;
            }
            Err(BreakerRefusal::ProbeLimitReached { .. }) => {
                breaker_refusals += 1;
            }
        }
        // Attempt retry via RetryBudget: excess retries strictly refused!
        match budget.try_retry(now) {
            Ok(()) => {
                let client = (i as usize) % client_prev.len();
                let draw = world.below(rng, u64::MAX).unwrap();
                let wait =
                    decorrelated_jitter(base_backoff, client_prev[client], cap_backoff, draw);
                assert!(wait >= base_backoff && wait <= cap_backoff);
                client_prev[client] = wait;
                let wake_ns = now_ns + u64::try_from(wait.as_nanos()).unwrap();
                first_retry_instants.insert(wake_ns);
                world
                    .schedule(wake_ns, NodeId(0), StormEv::ClientRetry { client })
                    .unwrap();
            }
            Err(RetryRefusal::BudgetExhausted) => {
                budget_refusals += 1;
            }
        }
    }

    // Verify storm containment bounds:
    // - RetryBudget admitted at most `reserve(2) + 100 / 5 = 22` retries out of 100 failures!
    assert_eq!(budget.requests(), 100);
    assert!(
        budget.admitted() <= 22,
        "retry amplification must stay bounded: admitted={}",
        budget.admitted()
    );
    assert!(
        budget_refusals >= 78,
        "at least 78% of storm retries must be refused: refused={budget_refusals}"
    );
    // - CircuitBreaker tripped open and blocked the bulk of the storm!
    assert!(breaker.trips() >= 1);
    assert!(
        breaker_refusals >= 90,
        "open breaker must deflect storm attempts: {breaker_refusals}"
    );
    // - Decorrelated jitter spread retries across distinct timestamps (no thundering herd).
    assert!(
        first_retry_instants.len() >= 10,
        "decorrelated_jitter must spread client wakeups: {:?}",
        first_retry_instants.len()
    );

    // Check `jitter_retry_after` and re-exported `hyper_transport::spread` bounds under draws.
    let retry_after = Duration::from_millis(200);
    for _ in 0..16 {
        let draw = world.below(rng, u64::MAX).unwrap();
        let j = jitter_retry_after(retry_after, measured_rtt, draw);
        assert!(j >= retry_after && j <= retry_after + measured_rtt);
        let s = spread(retry_after, draw);
        assert!(s >= retry_after / 2 && s <= retry_after);
    }

    // 2) Drive scheduled retry events through HalfOpen failure backoff, then peer recovery!
    let recover_at_ns = 900 * MS;
    world
        .schedule(recover_at_ns, NodeId(0), StormEv::PeerRecovers)
        .unwrap();
    let mut peer_healthy = false;
    let mut saw_probe_limit = false;
    let mut fifo = Fifo;

    while let Step::Event { event, .. } = world.next(&mut fifo)? {
        let now_ns = world.monotonic(NodeId(0)).unwrap();
        let now = anchor.instant(now_ns).unwrap();
        match event {
            StormEv::PeerRecovers => {
                peer_healthy = true;
                // Jump past any open cooldown and test HalfOpen probe limit + clean recovery.
                let probe_at = match breaker.state(now) {
                    BreakerState::Open { until } => until,
                    _ => now,
                };
                // Admit `half_open_probes` (2) concurrent probes, verify 3rd hits ProbeLimitReached.
                breaker.allow(probe_at).unwrap();
                breaker.allow(probe_at).unwrap();
                if matches!(
                    breaker.allow(probe_at),
                    Err(BreakerRefusal::ProbeLimitReached { in_flight: 2 })
                ) {
                    saw_probe_limit = true;
                }
                breaker.on_success();
                breaker.on_success();
                assert_eq!(breaker.state(probe_at), BreakerState::Closed);
            }
            StormEv::ClientRetry { .. } => {
                if !peer_healthy && breaker.allow(now).is_ok() {
                    let draw = world.below(rng, u64::MAX).unwrap();
                    breaker.on_failure_jittered(now, draw);
                }
            }
        }
    }

    assert!(peer_healthy);
    assert!(
        saw_probe_limit,
        "HalfOpen must enforce half_open_probes limit with ProbeLimitReached"
    );
    let final_now = anchor.instant(world.monotonic(NodeId(0)).unwrap()).unwrap();
    assert_eq!(breaker.state(final_now), BreakerState::Closed);

    Ok(world.finish())
}

#[test]
fn retry_budget_circuit_breaker_and_jitter_contain_failure_storm() {
    twice(0, run_storm_containment_sim).unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_storm_containment_sim(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// `FailSlowGrader` under deterministic `hyper-sim` peer latency distributions:
/// - isolates a single outlier-slow peer (`Healthy -> Suspect -> Drain`),
/// - does NOT falsely suspect or drain any peer during a uniform fleet-wide slowdown,
/// - recovers the previously drained peer once it returns to the fleet median.
fn run_fail_slow_grader_sim(source: Source) -> Result<Record, SimError> {
    let anchor = Anchor::new();
    let limits = SimLimits {
        events: 64,
        nodes: 1,
        streams: 16,
        steps: 1_024,
        trace_words: 4_096,
    };
    let mut world = World::<u8>::new(source, Discipline::Ordered, limits).unwrap();
    world.node(Clock::default()).unwrap();
    let lat_stream = world.stream("peer_latency", &[1]).unwrap();

    let t0 = anchor.instant(0).unwrap();
    let window = Duration::from_secs(5);
    let mut grader = FailSlowGrader::new(
        FailSlowConfig {
            window,
            slow_ratio: (3, 1),
            stay_ratio: (3, 2),
            consecutive_windows: 3,
            min_samples: 4,
            min_peers: 3,
            max_peers: 8,
        },
        t0,
    )
    .unwrap();

    let mut now_ns = 0u64;
    let peers = [1u64, 2, 3, 4, 5];

    // Helper: feed one 5-second window of per-peer samples using deterministic World draws.
    let mut run_window =
        |grader: &mut FailSlowGrader, bases_ms: &BTreeMap<u64, u64>, now_ns: &mut u64| {
            for sample in 0..5u64 {
                *now_ns += 500 * MS;
                let now = anchor.instant(*now_ns).unwrap();
                for &peer in &peers {
                    let jitter_us = world.below(lat_stream, 200).unwrap();
                    let lat_ns = bases_ms[&peer] * MS + jitter_us * US + sample * US;
                    grader
                        .record(peer, Duration::from_nanos(lat_ns), now)
                        .unwrap();
                }
            }
            *now_ns += 2_500 * MS;
            let eval_at = anchor.instant(*now_ns).unwrap();
            grader.evaluate(eval_at).expect("window must qualify")
        };

    // Phase A: Healthy baseline (all 5 peers ~2ms) across 2 windows.
    let healthy: BTreeMap<u64, u64> = peers.iter().map(|&p| (p, 2)).collect();
    for _ in 0..2 {
        let summary = run_window(&mut grader, &healthy, &mut now_ns);
        assert_eq!(summary.qualified_peers, 5);
        assert_eq!(summary.suspect, 0);
        assert_eq!(summary.drain, 0);
    }
    for &p in &peers {
        assert_eq!(grader.grade(p), Some(FailSlowGrade::Healthy));
    }

    // Phase B: Peer 5 becomes a 6x slow outlier (12ms vs 2ms fleet median).
    // Window 1 -> Suspect; Window 2 -> Suspect; Window 3 -> Drain!
    let mut outlier = healthy.clone();
    outlier.insert(5, 12);
    let s1 = run_window(&mut grader, &outlier, &mut now_ns);
    assert_eq!(grader.grade(5), Some(FailSlowGrade::Suspect));
    assert_eq!(s1.suspect, 1);
    assert_eq!(s1.drain, 0);

    let s2 = run_window(&mut grader, &outlier, &mut now_ns);
    assert_eq!(grader.grade(5), Some(FailSlowGrade::Suspect));
    assert_eq!(s2.suspect, 1);

    let s3 = run_window(&mut grader, &outlier, &mut now_ns);
    assert_eq!(grader.grade(5), Some(FailSlowGrade::Drain));
    assert_eq!(s3.drain, 1);
    for &p in &[1u64, 2, 3, 4] {
        assert_eq!(
            grader.grade(p),
            Some(FailSlowGrade::Healthy),
            "healthy peer {p} must never be suspected by peer 5's outlier latency"
        );
    }

    // Phase C: Uniform fleet-wide slowdown (ALL 5 peers slow down to ~10ms together).
    // Fleet median moves to 10ms: peers 1..=4 stay Healthy, and peer 5 recovers after 3 windows!
    let fleet_slow: BTreeMap<u64, u64> = peers.iter().map(|&p| (p, 10)).collect();
    for _ in 0..3 {
        let summary = run_window(&mut grader, &fleet_slow, &mut now_ns);
        assert!(summary.peer_median_ns >= 10 * MS);
        for &p in &[1u64, 2, 3, 4] {
            assert_eq!(
                grader.grade(p),
                Some(FailSlowGrade::Healthy),
                "uniform fleet slowdown must NEVER drain healthy peer {p}"
            );
        }
    }
    assert_eq!(
        grader.grade(5),
        Some(FailSlowGrade::Healthy),
        "peer 5 must recover once aligned with fleet median for consecutive_windows"
    );
    let _ = SEC;

    Ok(world.finish())
}

#[test]
fn fail_slow_grader_drains_outlier_and_ignores_uniform_fleet_slowdown() {
    twice(0, run_fail_slow_grader_sim).unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_fail_slow_grader_sim(Source::Seed(seed))
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}

/// `Endpoint::poll_timeout()` includes `shed_until`, and with ZERO intervening peer traffic:
/// - `handle_timeout(shed_until)` expires shedding so both `send_frame` and `release_lane`
///   immediately admit non-critical work;
/// - `send_frame_at(shed_until, ...)` immediately admits non-critical work even without an
///   intervening `handle_timeout`.
fn run_shed_poll_timeout_and_send_frame_at_sim(
    source: Source,
    certs: &CertBundle,
) -> Result<Record, SimError> {
    let mut sim = PairSim::new(source, certs);
    let now = sim.now();
    sim.client.connect(now, 2, sim.addr_server).unwrap();
    sim.pump_until_quiet()?;
    sim.client_events.clear();
    sim.server_events.clear();

    // 1) Hold inbound lane 1 on the server and queue a bulk Snapshot frame onto it before shedding.
    sim.server.hold_lane(1, 1).unwrap();
    sim.client
        .send_frame(2, 1, Kind::Snapshot, b"queued-before-shed")
        .unwrap();
    sim.pump_until_quiet()?;
    assert!(
        sim.server_events
            .iter()
            .all(|ev| !matches!(ev, Event::Frame { .. })),
        "held lane 1 must buffer Snapshot until release_lane"
    );

    // 2) Arm shedding on the server for 50ms (well before QUIC's 30s idle timeout): poll_timeout()
    // MUST report <= shed_until so an idle driver wakes right at expiry!
    let arm_at = sim.now();
    let shed_dur = Duration::from_millis(50);
    let shed_until = arm_at + shed_dur;
    sim.server.shed_for(arm_at, shed_dur);
    let srv_timeout = sim.server.poll_timeout().expect("server timeout scheduled");
    assert!(
        srv_timeout <= shed_until,
        "poll_timeout ({srv_timeout:?}) must be <= shed_until ({shed_until:?})"
    );
    assert!(sim.server.shed_active(arm_at));

    // Fire handle_timeout at shed_until with ZERO intervening peer datagrams, then call
    // release_lane(1, 1): the held bulk Snapshot frame MUST be admitted (not dropped as shed)!
    sim.server.handle_timeout(shed_until);
    assert!(!sim.server.shed_active(shed_until));
    assert_eq!(sim.server.load_shedder().expiry(), None);
    assert!(
        sim.server.poll_timeout().is_none_or(|t| t > shed_until),
        "expired shed deadline must not remain in server poll_timeout()"
    );
    sim.server.release_lane(1, 1).unwrap();
    sim.drain_events();
    let mut admitted_held = false;
    for ev in sim.server_events.drain(..) {
        if let Event::Frame {
            kind: Kind::Snapshot,
            frame,
            ..
        } = ev
        {
            admitted_held = true;
            sim.server.release(frame);
        }
    }
    assert!(
        admitted_held,
        "release_lane after handle_timeout(shed_until) with zero traffic must admit held frame"
    );

    // 3) Advance the simulation cleanly past any pending client delayed-ACK so client is quiet,
    // then arm shedding on the client for 50ms: `poll_timeout() == Some(client_until)`,
    // `send_frame`/`send_frame_at` refuse Busy before expiry, and `handle_timeout(client_until)`
    // clears expiry and `poll_timeout()` with zero intervening traffic!
    sim.advance_silent_to(sim.instant_ns(shed_until))?;
    sim.pump_until_quiet()?;
    let client_arm = sim.now();
    let client_shed_dur = Duration::from_millis(5);
    let client_until = client_arm + client_shed_dur;
    sim.client.shed_for(client_arm, client_shed_dur);
    let cli_timeout = sim.client.poll_timeout().expect("client timeout scheduled");
    assert_eq!(
        cli_timeout, client_until,
        "client poll_timeout ({cli_timeout:?}) must equal shed_until ({client_until:?})"
    );
    assert_eq!(
        sim.client.send_frame(2, 1, Kind::Snapshot, b"shed-1"),
        Err(Refusal::Busy)
    );
    assert_eq!(
        sim.client.send_frame_at(
            client_arm + Duration::from_millis(1),
            2,
            1,
            Kind::Snapshot,
            b"shed-2"
        ),
        Err(Refusal::Busy)
    );
    // Path A: handle_timeout(client_until) clears shedder with zero traffic -> poll_timeout no
    // longer points at client_until and send_frame succeeds immediately!
    sim.client.handle_timeout(client_until);
    assert!(!sim.client.shed_active(client_until));
    assert_eq!(sim.client.load_shedder().expiry(), None);
    assert!(
        sim.client.poll_timeout().is_none_or(|t| t > client_until),
        "expired shed deadline must not remain in client poll_timeout()"
    );
    sim.client
        .send_frame(2, 1, Kind::Snapshot, b"admitted-after-timeout")
        .unwrap();

    // Path B: re-arm shedding (rank == 0 Append passes during shed while Snapshot refuses Busy),
    // then call send_frame_at(client_until2, ...) directly WITHOUT calling handle_timeout ->
    // must immediately admit non-critical work and clear shedding!
    let client_until2 = client_until + client_shed_dur;
    sim.client.shed_for(client_until, client_shed_dur);
    assert!(sim.client.shed_active(client_until));
    sim.client
        .send_frame_at(
            client_until + Duration::from_millis(1),
            2,
            0,
            Kind::Append,
            b"critical-during-shed",
        )
        .unwrap();
    sim.client
        .send_frame_at(client_until2, 2, 1, Kind::Snapshot, b"admitted-by-send-at")
        .unwrap();
    assert!(!sim.client.shed_active(client_until2));
    assert_eq!(sim.client.load_shedder().expiry(), None);

    #[cfg(feature = "oracle")]
    {
        assert_eq!(sim.client.oracle_mismatches(), 0);
        assert_eq!(sim.server.oracle_mismatches(), 0);
    }

    Ok(sim.world.finish())
}

#[test]
fn load_shedder_poll_timeout_send_frame_at_and_release_lane_recover_without_traffic() {
    let certs = CertBundle::generate();
    twice(0, |source| {
        run_shed_poll_timeout_and_send_frame_at_sim(source, &certs)
    })
    .unwrap_or_else(|e| panic!("seed 0 twice failed: {e}"));
    for seed in 1..4 {
        run_shed_poll_timeout_and_send_frame_at_sim(Source::Seed(seed), &certs)
            .unwrap_or_else(|e| panic!("seed {seed} failed: {e}"));
    }
}
