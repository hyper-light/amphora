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
//! S14.5.1 to S14.5.4 (docs/design/DISTRIBUTED.md, item 14.5): Amphora's priority classes over
//! hyper-transport, two real endpoints on hyper-sim's network in virtual time, driven by
//! hyper-transport's own test network (its `tests/common`), and the TCP fallback over loopback.

/// Two endpoints joined by hyper-sim's network on its world, in virtual time: the shape of
/// hyper-transport's own test network (its `tests/common`, `Net`), for Amphora's endpoints. Node 0
/// is `a`, node 1 is `b`; a datagram moves in the order sent, and time moves only to the next timer
/// or arrival when nothing is due.
mod sim {
    use super::Node;
    use hyper_transport::tls::{CertificateDer, Credentials, PrivateKeyDer, PrivatePkcs8KeyDer};
    use hyper_transport::{AdmissionLimits, Limits, PeerId};
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};

    /// Format: the most a datagram carries on an Ethernet link: its MTU (1,500, IEEE 802.3) less
    /// IPv4's 20-byte header (RFC 791) and UDP's 8 (RFC 768). One past it is dropped on the wire.
    pub const LINK_PAYLOAD: usize = 1_472;

    /// The bytes of each body write and read, as hyper-transport's tests take them.
    pub const PIECE: usize = 64 << 10;

    /// The deployment's authority, issuing one Ed25519 certificate per node (one signature length,
    /// so a handshake's sizes are the same from run to run).
    pub struct Pki {
        issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
        pub root: Vec<u8>,
    }

    impl Pki {
        pub fn new() -> Self {
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
            let root = params.self_signed(&key).unwrap().der().to_vec();
            Self {
                issuer: rcgen::Issuer::new(params, key),
                root,
            }
        }

        /// A certificate for `name` and its PKCS #8 key, both DER.
        pub fn issue(&self, name: &str) -> (Vec<u8>, Vec<u8>) {
            let params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
            let certificate = params.signed_by(&key, &self.issuer).unwrap();
            (certificate.der().to_vec(), key.serialize_der())
        }
    }

    pub fn credentials(root: &[u8], certificate: &[u8], key: &[u8]) -> Credentials {
        Credentials {
            chain: vec![CertificateDer::from(certificate.to_vec())],
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.to_vec())),
            roots: vec![CertificateDer::from(root.to_vec())],
        }
    }

    /// The name a node's certificate carries.
    pub fn name(peer: PeerId) -> String {
        format!("node-{peer}")
    }

    /// hyper-transport's test bounds (its `tests/common`, `limits`): small enough to reach, large
    /// enough to work.
    pub fn limits() -> Limits {
        Limits {
            admission: AdmissionLimits {
                pending: 8,
                identities: 8,
                connections: 16,
                per_identity: 2,
            },
            streams_per_connection: 16,
            stream_credit: hyper_transport::StreamCredit::Fixed,
            ask_queue: hyper_transport::AskQueue::Table,
            exchanges: 64,
            lanes_per_peer: 4,
            lane_window: 128,
            lossless_lane_window: 1,
            max_head: 16 << 10,
            window_ceiling: 16 << 20,
            serve_period: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(10),
            keep_alive: Some(Duration::from_secs(2)),
            max_responses: 16,
            receive_chunks: (16 << 20) / hyper_transport::RECEIVE_CHUNK + 1,
            retry_bytes: None,
            acknowledgement: hyper_transport::Acknowledgement::Decimated,
            fec_window: None,
        }
    }

    /// What the network schedules on the world: a datagram's arrival.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Arrival {
        Datagram(hyper_sim::net::Ticket),
    }

    const A: hyper_sim::NodeId = hyper_sim::NodeId(0);
    const B: hyper_sim::NodeId = hyper_sim::NodeId(1);

    pub struct Net {
        pub now: Instant,
        pub a: Node,
        pub b: Node,
        a_address: SocketAddr,
        pub b_address: SocketAddr,
        /// Whether datagrams to `b` are lost: every one, from now on, and `b` stopped.
        pub b_dead: bool,
        /// Whether every datagram either way is lost, both nodes still running: UDP blackholed.
        pub udp_lost: bool,
        start: Instant,
        world: hyper_sim::World<Arrival>,
        wire: hyper_sim::net::Net<Vec<u8>>,
        spare: Vec<Vec<u8>>,
        out: Vec<u8>,
    }

    impl Net {
        /// The zero path both ways: a datagram arrives the instant it is sent.
        pub fn new(now: Instant, a: Node, b: Node) -> Self {
            Self::with_links(now, a, b, 0)
        }

        /// `a`'s datagrams to `b`, and `b`'s to `a`, each way through a bottleneck of its own that
        /// serializes `rate_bits_per_second` and holds `queue_bytes` (drop-tail), `one_way` beyond
        /// it: a link shaped both ways, so replies and acknowledgements queue as requests do.
        pub fn shaped(
            now: Instant,
            a: Node,
            b: Node,
            rate_bits_per_second: u64,
            queue_bytes: u64,
            one_way: Duration,
        ) -> Self {
            let mut net = Self::with_links(now, a, b, 2);
            let one_way = u64::try_from(one_way.as_nanos()).unwrap();
            for pair in [(A, B), (B, A)] {
                let link = net
                    .wire
                    .add_link(hyper_sim::net::Link::drop_tail(
                        rate_bits_per_second,
                        queue_bytes,
                    ))
                    .unwrap();
                net.wire
                    .set_pair_path(
                        pair.0,
                        pair.1,
                        hyper_sim::net::Path::in_order(one_way, 0).through(link),
                    )
                    .unwrap();
            }
            net
        }

        fn with_links(now: Instant, a: Node, b: Node, links: usize) -> Self {
            let limits = hyper_sim::Limits {
                events: 1 << 12,
                nodes: 2,
                streams: 8,
                steps: u64::MAX,
                trace_words: 0,
            };
            let mut world = hyper_sim::World::new(
                hyper_sim::Source::Seed(0),
                hyper_sim::Discipline::Ordered,
                limits,
            )
            .unwrap();
            world.node(hyper_sim::Clock::default()).unwrap();
            world.node(hyper_sim::Clock::default()).unwrap();
            let wire = hyper_sim::net::Net::new(hyper_sim::net::NetLimits {
                flows: 2,
                links,
                nats: 0,
                link_messages: if links == 0 { 0 } else { 1 << 12 },
                messages: 1 << 12,
                bytes: 1 << 26,
            });
            Self {
                now,
                a,
                b,
                a_address: "127.0.0.1:4433".parse().unwrap(),
                b_address: "127.0.0.1:4434".parse().unwrap(),
                b_dead: false,
                udp_lost: false,
                start: now,
                world,
                wire,
                spare: Vec::with_capacity(64),
                out: Vec::with_capacity(1500),
            }
        }

        /// Hands every datagram one side has to the network; whether there was any.
        fn send_all(&mut self, from_a: bool) -> bool {
            let mut any = false;
            loop {
                let transmit = if from_a {
                    self.a.poll_transmit(self.now, &mut self.out)
                } else {
                    self.b.poll_transmit(self.now, &mut self.out)
                };
                let Some(transmit) = transmit else {
                    return any;
                };
                any = true;
                if transmit.size > LINK_PAYLOAD {
                    continue;
                }
                let mut bytes = self.spare.pop().unwrap_or_default();
                bytes.clear();
                bytes.extend_from_slice(&self.out[..transmit.size]);
                let pair = if from_a { (A, B) } else { (B, A) };
                self.wire
                    .send(
                        &mut self.world,
                        pair,
                        bytes,
                        transmit.size,
                        Arrival::Datagram,
                    )
                    .unwrap();
            }
        }

        /// Delivers every datagram due now, in the order sent; whether there was any.
        fn deliver_due(&mut self) -> bool {
            let mut any = false;
            while self
                .world
                .earliest()
                .is_some_and(|due| due <= self.world.now())
            {
                let hyper_sim::Step::Event {
                    node,
                    event: Arrival::Datagram(ticket),
                } = self.world.next(&mut hyper_sim::Fifo).unwrap()
                else {
                    panic!("only datagrams are scheduled");
                };
                let delivery = self
                    .wire
                    .deliver(&mut self.world, ticket, Arrival::Datagram)
                    .unwrap()
                    .unwrap();
                if self.udp_lost {
                } else if node == B {
                    if !self.b_dead {
                        self.b
                            .handle_datagram(self.now, self.a_address, None, &delivery.payload);
                    }
                } else {
                    self.a
                        .handle_datagram(self.now, self.b_address, None, &delivery.payload);
                }
                self.spare.push(delivery.payload);
                any = true;
            }
            any
        }

        /// Moves every datagram until neither side has any; whether any moved.
        fn exchange(&mut self) -> bool {
            let mut moved = false;
            for _ in 0..1_000_000 {
                let sent_a = self.send_all(true);
                let sent_b = self.send_all(false);
                let delivered = self.deliver_due();
                if !(sent_a || sent_b || delivered) {
                    return moved;
                }
                moved = true;
            }
            panic!("the network never went quiet");
        }

        /// Fires the earliest timer of either side, or delivers the earliest datagram in flight,
        /// moving the clock to it.
        fn advance(&mut self) -> bool {
            let in_flight = self
                .world
                .earliest()
                .map(|at| self.start + Duration::from_nanos(at));
            let b = if self.b_dead {
                None
            } else {
                self.b.poll_timeout()
            };
            let Some(next) = [self.a.poll_timeout(), b, in_flight]
                .into_iter()
                .flatten()
                .min()
            else {
                return false;
            };
            let at = u64::try_from(next.saturating_duration_since(self.start).as_nanos()).unwrap();
            self.world.advance(at.max(self.world.now())).unwrap();
            self.now = self.now.max(next);
            self.a.handle_timeout(self.now);
            if !self.b_dead {
                self.b.handle_timeout(self.now);
            }
            true
        }

        /// Runs the network until `done` holds, asked after every exchange so it can poll events
        /// and act on them. Panics after `turns` turns of the clock: a protocol that never ends.
        pub fn until(&mut self, turns: usize, mut done: impl FnMut(&mut Self) -> bool) {
            for _ in 0..turns {
                self.exchange();
                if done(self) {
                    return;
                }
                if !self.exchange() && !self.advance() {
                    assert!(done(self), "nothing is left to happen");
                    return;
                }
            }
            panic!("the condition never held in {turns} turns");
        }
    }
}

use amphora::transport::network;
use amphora::transport::quic::{
    self, Amphora, AuthRefusal, Class, Kind, Member, Members, Path, Role, TcpRefusal,
};
use hyper_tls::HandshakeKind;
use hyper_transport::tls::Tls;
use hyper_transport::{
    Classes, Endpoint, Event, ExchangeId, Fixed, PeerId, Progress, Refusal, Reservation,
};
use sim::{LINK_PAYLOAD, Net, Pki, credentials, limits, name};
use std::io::{Read, Write};
use std::time::{Duration, Instant};

type Node = quic::Node<Fixed>;

/// A bound on the turns of a run: a protocol that never ends fails, not hangs.
const TURNS: usize = 50_000_000;

/// The size of each body write and read: the harness's piece.
const PIECE: usize = sim::PIECE;

struct Two {
    pki: Pki,
    one: (Vec<u8>, Vec<u8>),
    two: (Vec<u8>, Vec<u8>),
}

impl Two {
    fn new() -> Self {
        let pki = Pki::new();
        let one = pki.issue(&name(1));
        let two = pki.issue(&name(2));
        Self { pki, one, two }
    }

    /// The directory each node keeps: node 1 named `one_as`, node 2 a member.
    fn members(&self, one_as: Role) -> Members {
        Members::new([
            Member {
                certificate: self.one.0.clone(),
                peer: 1,
                role: one_as,
                name: name(1),
            },
            Member {
                certificate: self.two.0.clone(),
                peer: 2,
                role: Role::Member,
                name: name(2),
            },
        ])
        .unwrap()
    }

    fn tls(&self, which: PeerId) -> Tls {
        let (certificate, key) = if which == 1 { &self.one } else { &self.two };
        Tls::mutual(&credentials(&self.pki.root, certificate, key), true).unwrap()
    }

    /// Node `which`, configured as `claims`, whose directory names node 1 `one_as`.
    fn node(&self, which: PeerId, claims: Role, one_as: Role, now: Instant, seed: u64) -> Node {
        self.node_limited(which, (claims, one_as), now, seed, limits())
    }

    /// [`Two::node`] under `limits`.
    fn node_limited(
        &self,
        which: PeerId,
        (claims, one_as): (Role, Role),
        now: Instant,
        seed: u64,
        limits: hyper_transport::Limits,
    ) -> Node {
        let config = quic::config(self.tls(which), claims, limits);
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&which.to_le_bytes());
        bytes[8..16].copy_from_slice(&seed.to_le_bytes());
        let mut node = Endpoint::new_seeded(
            config,
            Fixed::new(1 << 30, 64),
            self.members(one_as),
            now,
            bytes,
        )
        .unwrap();
        node.set_default_path_ceiling(u16::try_from(LINK_PAYLOAD).unwrap());
        node
    }

    fn network(&self, which: PeerId) -> network::Credentials {
        let (certificate, key) = if which == 1 { &self.one } else { &self.two };
        network::Credentials {
            chain: vec![network::CertificateDer::from(certificate.clone())],
            key: network::PrivateKeyDer::Pkcs8(network::PrivatePkcs8KeyDer::from(key.clone())),
            roots: vec![network::CertificateDer::from(self.pki.root.clone())],
        }
    }
}

fn start() -> Instant {
    hyper_sim::Anchor::new().instant(0).unwrap()
}

/// What one exchange node 1 asked came to.
#[derive(Debug)]
struct Asked {
    exchange: ExchangeId,
    body: u64,
    written: u64,
    done: bool,
    refused: Option<(Refusal, bool)>,
}

/// Node 1's side: opens exchanges, writes their bodies a piece each in turn as credit allows, and
/// takes the replies.
#[derive(Default)]
struct Asker {
    asked: Vec<Asked>,
    connected: bool,
    piece: Vec<u8>,
    paths: Vec<(PeerId, Path)>,
    /// The exchange whose turn to write is next.
    turn: usize,
}

impl Asker {
    fn ask(
        &mut self,
        node: &mut Node,
        now: Instant,
        kind: Kind,
        body: Option<u64>,
        period: Duration,
    ) -> Result<usize, Refusal> {
        let exchange = node.open(now, 2, kind, &[7], body, Progress::new(period).unwrap())?;
        self.asked.push(Asked {
            exchange,
            body: body.unwrap_or(0),
            written: 0,
            done: false,
            refused: None,
        });
        let at = self.asked.len() - 1;
        self.write_piece(node, at);
        Ok(at)
    }

    /// Writes one piece of exchange `at`'s body, or what is left of it; whether the transport took
    /// any.
    fn write_piece(&mut self, node: &mut Node, at: usize) -> bool {
        if self.piece.is_empty() {
            self.piece = vec![0x5a; PIECE];
        }
        let asked = &mut self.asked[at];
        if asked.done || asked.written >= asked.body {
            return false;
        }
        let length = usize::try_from((asked.body - asked.written).min(PIECE as u64)).unwrap();
        match node.write_body(asked.exchange, &self.piece[..length]) {
            Ok(0) | Err(_) => false,
            Ok(took) => {
                asked.written += took as u64;
                true
            }
        }
    }

    /// Writes every body a piece at a time, one exchange after another in turn, until a whole
    /// round takes nothing, the next call going on from the turn this one stopped at: each exchange
    /// holding a stream stays in flight beside the others, as a node's concurrent snapshots do,
    /// rather than the first written until it is whole, or given each credit the peer returns.
    fn write_all(&mut self, node: &mut Node) {
        let count = self.asked.len();
        let mut refused = 0;
        while refused < count {
            let at = self.turn % count;
            self.turn = (at + 1) % count;
            if self.write_piece(node, at) {
                refused = 0;
            } else {
                refused += 1;
            }
        }
    }

    fn drive(&mut self, node: &mut Node) {
        while let Some(event) = node.poll_event() {
            if let Some(path) = quic::path_of(&event) {
                self.paths.push(path);
            }
            match event {
                Event::Connected { peer: 2, .. } => self.connected = true,
                Event::Reply { exchange, .. } => {
                    if let Some(asked) = self.asked.iter_mut().find(|a| a.exchange == exchange) {
                        asked.done = true;
                    }
                    node.end(exchange);
                }
                Event::Refused {
                    exchange,
                    refusal,
                    by_peer,
                } => {
                    if let Some(asked) = self.asked.iter_mut().find(|a| a.exchange == exchange) {
                        asked.done = true;
                        asked.refused = Some((refusal, by_peer));
                    }
                }
                _ => {}
            }
        }
        self.write_all(node);
    }

    fn written(&self) -> u64 {
        self.asked.iter().map(|a| a.written).sum()
    }
}

struct Serving {
    exchange: ExchangeId,
    class: Class,
    body: u64,
    read: u64,
    replied: bool,
}

/// Node 2's side: reads every request's body and replies `ok` once it is whole.
#[derive(Default)]
struct Server {
    serving: Vec<Serving>,
    asked: Vec<(PeerId, Kind, Class)>,
    answered: u64,
    connected: bool,
    /// Body bytes read, over every request
    read: u64,
    paths: Vec<(PeerId, Path)>,
}

impl Server {
    fn serve(&mut self, node: &mut Node) {
        while let Some(event) = node.poll_event() {
            if let Some(path) = quic::path_of(&event) {
                self.paths.push(path);
            }
            match event {
                Event::Connected { peer: 1, .. } => self.connected = true,
                Event::Request {
                    exchange,
                    peer,
                    kind,
                    class,
                    body,
                    ..
                } => {
                    self.asked.push((peer, kind, class));
                    self.serving.push(Serving {
                        exchange,
                        class,
                        body: body.unwrap_or(0),
                        read: 0,
                        replied: false,
                    });
                }
                _ => {}
            }
        }
        // Every body a piece at a time, one exchange after another in turn, round after round until
        // none has more arrived: each request's credit goes back as its peer sent it, none drained
        // whole before the others are read.
        loop {
            let mut got_any = false;
            for serving in &mut self.serving {
                if serving.replied || serving.read >= serving.body {
                    continue;
                }
                let Ok(mut into) = node.reserve(serving.class, PIECE as u64) else {
                    continue;
                };
                let got = node.read_body(serving.exchange, &mut into);
                node.release(into);
                match got {
                    Ok(0) => {}
                    Ok(got) => {
                        serving.read += got as u64;
                        self.read += got as u64;
                        got_any = true;
                    }
                    Err(_) => serving.replied = true,
                }
            }
            if !got_any {
                break;
            }
        }
        for serving in &mut self.serving {
            if serving.replied || serving.read < serving.body {
                continue;
            }
            if serving.body > 0 && !node.body_complete(serving.exchange) {
                let mut empty = Reservation::default();
                let _ = node.read_body(serving.exchange, &mut empty);
                if !node.body_complete(serving.exchange) {
                    continue;
                }
            }
            // A reply without a body is whole once given, and the exchange is the server's until
            // it ends it (hyper-transport `Endpoint::end`).
            if node.reply(serving.exchange, b"ok", None).is_ok() {
                self.answered += 1;
            }
            node.end(serving.exchange);
            serving.replied = true;
        }
        self.serving.retain(|s| !s.replied);
    }
}

fn connect(net: &mut Net, asker: &mut Asker, server: &mut Server) {
    let address = net.b_address;
    net.a.connect(net.now, 2, address).unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.connected && server.connected
    });
}

/// How one exchange node 1 opened ended: `Ok` for a reply, or the refusal and whether node 2 said
/// it.
type Ended = (Kind, Result<(), (Refusal, bool)>);

/// Opens every kind from node 1 to node 2 and runs until each has ended; returns what node 2 was
/// asked and how each exchange ended at node 1: `Ok` for a reply, the refusal and whether node 2
/// said it otherwise.
fn ask_each(net: &mut Net) -> (Vec<(PeerId, Kind, Class)>, Vec<Ended>) {
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(net, &mut asker, &mut server);
    let kinds = [
        Kind::Heartbeat,
        Kind::Vote,
        Kind::Append,
        Kind::Query,
        Kind::Snapshot,
        Kind::Repair,
    ];
    let mut opened = Vec::new();
    let mut ended = Vec::new();
    for kind in kinds {
        match asker.ask(&mut net.a, net.now, kind, None, Duration::from_secs(2)) {
            Ok(at) => opened.push((kind, at)),
            Err(refusal) => ended.push((kind, Err((refusal, false)))),
        }
    }
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        opened.iter().all(|(_, at)| asker.asked[*at].done)
    });
    for (kind, at) in opened {
        let asked = &asker.asked[at];
        ended.push((kind, asked.refused.map_or(Ok(()), Err)));
    }
    ended.sort_by_key(|(kind, _)| Amphora::kind_code(*kind));
    (server.asked, ended)
}

/// S14.5.4, do: a gateway, configured as one, opens every kind to a member. Expect: it may open
/// only a query, served at P1; every other kind is refused before a byte is sent, the role
/// refusal.
#[test]
fn s14_5_4_a_gateway_may_ask_queries_alone() {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Gateway, Role::Gateway, now, 0),
        two.node(2, Role::Member, Role::Gateway, now, 0),
    );
    let (asked, ended) = ask_each(&mut net);
    assert_eq!(asked, vec![(1, Kind::Query, Class::Query)]);
    let refused = (Refusal::Kind, false);
    assert_eq!(
        ended,
        vec![
            (Kind::Heartbeat, Err(refused)),
            (Kind::Vote, Err(refused)),
            (Kind::Append, Err(refused)),
            (Kind::Query, Ok(())),
            (Kind::Snapshot, Err(refused)),
            (Kind::Repair, Err(refused)),
        ]
    );
    assert_eq!(
        AuthRefusal::of(refused.0),
        Some(AuthRefusal::RoleNotAuthorized)
    );
}

/// S14.5.4, do: a gateway forges a member's role in its own configuration and sends appends,
/// votes, heartbeats and bulk. Expect: the member refuses each itself (`by_peer`), from the role
/// its own directory gives the gateway's certificate, with the role refusal; the query alone is
/// served, at P1.
#[test]
fn s14_5_4_a_forged_member_role_is_refused_by_the_peer() {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Gateway, now, 0),
        two.node(2, Role::Member, Role::Gateway, now, 0),
    );
    let (asked, ended) = ask_each(&mut net);
    assert_eq!(asked, vec![(1, Kind::Query, Class::Query)]);
    let refused = (Refusal::Kind, true);
    assert_eq!(
        ended,
        vec![
            (Kind::Heartbeat, Err(refused)),
            (Kind::Vote, Err(refused)),
            (Kind::Append, Err(refused)),
            (Kind::Query, Ok(())),
            (Kind::Snapshot, Err(refused)),
            (Kind::Repair, Err(refused)),
        ]
    );
    assert_eq!(
        AuthRefusal::of(refused.0),
        Some(AuthRefusal::RoleNotAuthorized)
    );
}

/// S14.5.4, do: a member sends every kind. Expect: each is served, in the class the table gives.
#[test]
fn s14_5_4_a_member_is_served_every_kind_in_its_class() {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 0),
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let (mut asked, ended) = ask_each(&mut net);
    asked.sort_by_key(|(_, kind, _)| Amphora::kind_code(*kind));
    assert_eq!(
        asked,
        vec![
            (1, Kind::Heartbeat, Class::Control),
            (1, Kind::Vote, Class::Control),
            (1, Kind::Append, Class::Replication),
            (1, Kind::Query, Class::Query),
            (1, Kind::Snapshot, Class::Bulk),
            (1, Kind::Repair, Class::Bulk),
        ]
    );
    assert!(ended.iter().all(|(_, r)| r.is_ok()), "{ended:?}");
}

/// DISTRIBUTED.md item 14.5, P0, do: node 2 sheds load (hyper-transport's `LoadShedder`) while
/// node 1 has a 32 MiB append in flight, then asks a vote, a heartbeat, a query and a second
/// append. Expect: the vote and the heartbeat, P0, are served and answered before the 32 MiB
/// append is whole; the query and the second append are refused busy by node 2, the shed classes.
#[test]
fn p0_votes_pass_load_shedding_and_overtake_a_32_mib_append() {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 0),
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(&mut net, &mut asker, &mut server);
    let append = asker
        .ask(
            &mut net.a,
            net.now,
            Kind::Append,
            Some(32 << 20),
            Duration::from_secs(600),
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        server.read > 0
    });
    net.b.shed_for(net.now, Duration::from_secs(3_600));
    let asked: Vec<(Kind, usize)> = [Kind::Vote, Kind::Heartbeat, Kind::Query, Kind::Append]
        .into_iter()
        .map(|kind| {
            let at = asker
                .ask(&mut net.a, net.now, kind, None, Duration::from_secs(60))
                .unwrap();
            (kind, at)
        })
        .collect();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asked.iter().all(|(_, at)| asker.asked[*at].done)
    });
    let ended: Vec<(Kind, Option<(Refusal, bool)>)> = asked
        .iter()
        .map(|(kind, at)| (*kind, asker.asked[*at].refused))
        .collect();
    let busy = Some((Refusal::Busy, true));
    assert_eq!(
        ended,
        vec![
            (Kind::Vote, None),
            (Kind::Heartbeat, None),
            (Kind::Query, busy),
            (Kind::Append, busy),
        ]
    );
    assert!(
        !asker.asked[append].done,
        "the P0 exchanges were answered before the 32 MiB append was whole"
    );
}

/// DISTRIBUTED.md item 14.5, P3 below P0 and P1, do: node 1 asks as many 8 MiB snapshots as its
/// connection to node 2 has streams, and writes them a piece each in turn, so every one holding a
/// stream stays in flight; with the flood under way, it asks a vote and a query. Expect: the vote,
/// P0, and the query, P1, each open a stream and are answered, unrefused, while every snapshot is
/// still in flight: the bulk class never holds every stream a more urgent exchange needs to open
/// (hyper-transport's stream reserve, vendor patch 0016).
#[test]
fn p0_and_p1_open_beside_bulk_streams_asked_for_every_stream() {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 0),
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(&mut net, &mut asker, &mut server);
    let bulk: Vec<usize> = (0..limits().streams_per_connection)
        .map(|_| {
            asker
                .ask(
                    &mut net.a,
                    net.now,
                    Kind::Snapshot,
                    Some(8 << 20),
                    Duration::from_secs(600),
                )
                .unwrap()
        })
        .collect();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        server.read > 0
    });
    let vote = asker
        .ask(
            &mut net.a,
            net.now,
            Kind::Vote,
            None,
            Duration::from_secs(60),
        )
        .unwrap();
    let query = asker
        .ask(
            &mut net.a,
            net.now,
            Kind::Query,
            None,
            Duration::from_secs(60),
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.asked[vote].done && asker.asked[query].done
    });
    assert_eq!(asker.asked[vote].refused, None);
    assert_eq!(asker.asked[query].refused, None);
    let ended = bulk.iter().filter(|at| asker.asked[**at].done).count();
    assert_eq!(
        ended, 0,
        "{ended} snapshots ended before the vote and the query were answered"
    );
}

/// How the exchanges [`urgent_beside_a_flood`] asked past its flood ended at node 1, each kind's
/// refusal or `None` for a reply, and how many of the flood had ended by then.
type BesideFlood = (Vec<(Kind, Option<(Refusal, bool)>)>, usize);

/// Node 1 asks `flood`, in order, each `(kind, count, bytes)` that many exchanges of that kind
/// whose bodies are `bytes` long, and writes them a piece each in turn, so every one holding a
/// stream stays in flight; with the flood under way it asks `urgent`, and runs until each of those
/// has ended.
fn urgent_beside_a_flood(flood: &[(Kind, u32, u64)], urgent: &[Kind]) -> BesideFlood {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 0),
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(&mut net, &mut asker, &mut server);
    let mut flooding = Vec::new();
    for &(kind, count, bytes) in flood {
        for _ in 0..count {
            let at = asker
                .ask(
                    &mut net.a,
                    net.now,
                    kind,
                    Some(bytes),
                    Duration::from_secs(600),
                )
                .unwrap();
            flooding.push(at);
        }
    }
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        server.read > 0
    });
    let asked: Vec<(Kind, usize)> = urgent
        .iter()
        .map(|&kind| {
            let at = asker
                .ask(&mut net.a, net.now, kind, None, Duration::from_secs(60))
                .unwrap();
            (kind, at)
        })
        .collect();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asked.iter().all(|(_, at)| asker.asked[*at].done)
    });
    let ended = flooding.iter().filter(|at| asker.asked[**at].done).count();
    let urgent = asked
        .iter()
        .map(|(kind, at)| (*kind, asker.asked[*at].refused))
        .collect();
    (urgent, ended)
}

/// DISTRIBUTED.md item 14.5, each class below P0 keeps a stream for every class above it, do:
/// node 1 asks 8 MiB snapshots, P3, for every stream its connection to node 2 is granted but
/// three, then three 32 MiB appends, P2, writing all of them a piece each in turn; with the flood
/// under way, it asks a vote and a heartbeat, P0. Expect: both are answered, unrefused, while
/// every snapshot and append is still in flight: the appends never take the streams the snapshots
/// left for the classes above them (hyper-transport's stream reserve, vendor patch 0016).
#[test]
fn p0_opens_beside_snapshots_and_appends_asked_for_every_stream() {
    let granted = limits().streams_per_connection;
    let (urgent, ended) = urgent_beside_a_flood(
        &[
            (Kind::Snapshot, granted - 3, 8 << 20),
            (Kind::Append, 3, 32 << 20),
        ],
        &[Kind::Vote, Kind::Heartbeat],
    );
    assert_eq!(urgent, vec![(Kind::Vote, None), (Kind::Heartbeat, None)]);
    assert_eq!(
        ended, 0,
        "{ended} of the flood ended before the vote and the heartbeat were answered"
    );
}

/// DISTRIBUTED.md item 14.5, P2 below P0 and P1, do: node 1 asks a 32 MiB append, P2, for every
/// stream its connection to node 2 is granted, writing them a piece each in turn; with the appends
/// under way, it asks a query, P1, and a vote, P0. Expect: both are answered, unrefused, while
/// every append is still in flight: the replication class leaves a stream for each class above it
/// (hyper-transport's stream reserve, vendor patch 0016).
#[test]
fn p0_and_p1_open_beside_appends_asked_for_every_stream() {
    let granted = limits().streams_per_connection;
    let (urgent, ended) = urgent_beside_a_flood(
        &[(Kind::Append, granted, 32 << 20)],
        &[Kind::Query, Kind::Vote],
    );
    assert_eq!(urgent, vec![(Kind::Query, None), (Kind::Vote, None)]);
    assert_eq!(
        ended, 0,
        "{ended} appends ended before the query and the vote were answered"
    );
}

/// Connects node 1 to node 2 and returns the handshake bytes node 1 received, past the warm-up
/// padding node 2 sent, and the connection's epoch.
fn handshake(net: &mut Net) -> (u64, u64) {
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(net, &mut asker, &mut server);
    let stats = net.a.connection_stats(2).unwrap();
    let warm = net.b.connection_stats(1).unwrap().path.sent_warm_up_bytes;
    let epoch = net.a.connection_generation();
    (stats.udp_rx.bytes - warm, epoch)
}

/// How the handshake of the connection between nodes 1 and 2 went, at node 1 then node 2.
fn kinds(net: &Net) -> [Option<HandshakeKind>; 2] {
    [net.a.handshake_kind(2), net.b.handshake_kind(1)]
}

/// S14.5.2, do: node 1 connects to node 2, disconnects, and connects again. Expect: both sides
/// hold early data off (`max_early_data_size` 0, no early data offered), so nothing a resumed
/// session sends is replayable; each connection runs AES-256-GCM under a hybrid ML-KEM group; the
/// first handshake is full at both ends; and the second resumes the first's session at both ends,
/// its server flight without the certificate chain, so node 1 receives fewer handshake bytes.
#[test]
fn s14_5_2_a_reconnect_resumes_in_one_round_trip_without_early_data() {
    let two = Two::new();
    let tls = two.tls(2);
    assert_eq!(tls.server.as_ref().map(|s| s.max_early_data_size), Some(0));
    assert!(!tls.client.enable_early_data);
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 0),
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let first = handshake(&mut net);
    assert_eq!(kinds(&net), [Some(HandshakeKind::Full); 2]);
    let (suite, group) = net.a.negotiated(2).unwrap();
    assert_eq!(
        suite,
        hyper_quic::rustls::CipherSuite::TLS13_AES_256_GCM_SHA384
    );
    let group = format!("{group:?}");
    assert!(group.contains("MLKEM"), "{group}");
    net.a.disconnect(net.now, 2);
    let (mut closed_a, mut closed_b) = (false, false);
    net.until(TURNS, |net| {
        while let Some(event) = net.a.poll_event() {
            closed_a |= matches!(event, Event::Closed { peer: 2, .. });
        }
        while let Some(event) = net.b.poll_event() {
            closed_b |= matches!(event, Event::Closed { peer: 1, .. });
        }
        closed_a && closed_b
    });
    let second = handshake(&mut net);
    assert!(second.1 > first.1, "a new connection: {first:?} {second:?}");
    assert_eq!(kinds(&net), [Some(HandshakeKind::Resumed); 2]);
    assert!(second.0 < first.0, "first {first:?} second {second:?}");
}

/// The TCP leg: node 1 dials node 2 over loopback in mutual TLS and asks `request`; node 2 answers
/// it back, and each side's connection ends. Returns the reply and how each side's handshake went,
/// node 1's then node 2's.
fn over_tcp(
    dialer: &network::Dialer,
    listener: &network::Listener,
    request: &[u8],
) -> (Vec<u8>, [Option<HandshakeKind>; 2]) {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    std::thread::scope(|scope| {
        let served = scope.spawn(|| {
            let (accepted, _) = socket.accept().unwrap();
            let mut stream = listener.accept(accepted, until).unwrap();
            assert_eq!(stream.config().unwrap().max_early_data_size, 0);
            let kind = stream.conn().unwrap().handshake_kind();
            let mut asked = vec![0u8; request.len()];
            stream.read_exact(&mut asked).unwrap();
            stream.write_all(&asked).unwrap();
            stream.flush().unwrap();
            kind
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let mut stream = dialer.connect(socket, &name(2), until).unwrap();
        assert!(!stream.config().unwrap().enable_early_data);
        stream.write_all(request).unwrap();
        stream.flush().unwrap();
        let mut reply = vec![0u8; request.len()];
        stream.read_exact(&mut reply).unwrap();
        let kind = stream.conn().unwrap().handshake_kind();
        (reply, [kind, served.join().unwrap()])
    })
}

fn io_refused(error: std::io::Error) -> TcpRefusal {
    TcpRefusal::Connection(amphora_api::Refusal::Unavailable(error.to_string()))
}

/// What node 2's side of one TCP fallback connection came to: the peer and role its directory
/// named, the kind and class of the message the peer opened, and how its handshake went; or the
/// refusal, before any of the message's body was read.
type Served = Result<((PeerId, Role), (Kind, Class), Option<HandshakeKind>), TcpRefusal>;

/// What the dialer's side of one TCP fallback connection came to: the answer it read and how its
/// handshake went, or its refusal.
type Answered = Result<(Vec<u8>, Option<HandshakeKind>), TcpRefusal>;

/// One TCP fallback connection through `dialer` (its directory `at_dialer`) to node 2's
/// `listener` (its directory `at_two`), dialed as `peer`, opening a message of `kind` whose body is
/// `request`, which node 2 answers back once it has received it. Returns what node 2 served, and
/// the answer the dialer read with how its handshake went, or its refusal.
fn tcp_message(
    (dialer, at_dialer): (&quic::TcpDialer, &Members),
    (listener, at_two): (&quic::TcpListener, &Members),
    peer: PeerId,
    kind: Kind,
    request: &[u8],
) -> (Served, Answered) {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    std::thread::scope(|scope| {
        let served = scope.spawn(|| -> Served {
            let (accepted, _) = socket.accept().unwrap();
            let mut peer = listener.accept(at_two, accepted, until)?;
            assert_eq!(peer.stream().config().unwrap().max_early_data_size, 0);
            let named = (peer.peer(), peer.role());
            let handshake = peer.stream().conn().unwrap().handshake_kind();
            let mut received = peer.receive(until)?;
            let opened = (received.kind, received.class);
            let mut asked = vec![0u8; request.len()];
            received.read_exact(&mut asked).map_err(io_refused)?;
            received.write_all(&asked).map_err(io_refused)?;
            received.flush().map_err(io_refused)?;
            Ok((named, opened, handshake))
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let dialed = (|| {
            let mut peer = dialer.connect(at_dialer, socket, peer, until)?;
            assert!(!peer.stream().config().unwrap().enable_early_data);
            let handshake = peer.stream().conn().unwrap().handshake_kind();
            let mut stream = peer.send(kind, request, until)?;
            let mut reply = vec![0u8; request.len()];
            stream.read_exact(&mut reply).map_err(io_refused)?;
            Ok((reply, handshake))
        })();
        (served.join().unwrap(), dialed)
    })
}

/// [`tcp_message`] between two members, node 1 to node 2, of a query: the answer, and how each
/// side's handshake went, node 1's then node 2's.
fn over_fallback(
    dialer: &quic::TcpDialer,
    listener: &quic::TcpListener,
    members: &Members,
    request: &[u8],
) -> (Vec<u8>, [Option<HandshakeKind>; 2]) {
    let (served, dialed) = tcp_message(
        (dialer, members),
        (listener, members),
        2,
        Kind::Query,
        request,
    );
    let ((named, opened, served), (reply, dialed)) = (served.unwrap(), dialed.unwrap());
    assert_eq!(
        (named, opened),
        ((1, Role::Member), (Kind::Query, Class::Query))
    );
    (reply, [dialed, served])
}

/// S14.5.2 over the TCP fallback, do: node 1 dials node 2 twice through one dialer and one
/// listener. Expect: early data off on both sides; the first handshake full, the second resumed
/// on both sides (one round trip, no certificate chain), and both requests answered.
#[test]
fn s14_5_2_the_tcp_fallback_resumes_its_session_without_early_data() {
    let two = Two::new();
    let dialer = two.network(1).dialer(b"amphora-test").unwrap();
    let listener = two.network(2).listener(b"amphora-test").unwrap();
    let full = Some(HandshakeKind::Full);
    let resumed = Some(HandshakeKind::Resumed);
    assert_eq!(
        over_tcp(&dialer, &listener, b"first"),
        (b"first".to_vec(), [full, full])
    );
    assert_eq!(
        over_tcp(&dialer, &listener, b"second"),
        (b"second".to_vec(), [resumed, resumed])
    );
}

/// S14.5.2 over the TCP fallback, do: node 1 dials node 2 once; then a dial in another protocol
/// is refused by the same listener, and node 1's dialer is refused by a listener in another
/// protocol; then node 1 dials node 2 again. Expect: the first handshake is full; neither refusal
/// costs a session, and the second dial resumes on both sides.
#[test]
fn s14_5_2_the_tcp_fallback_resumes_after_a_refused_handshake() {
    let two = Two::new();
    let members = two.members(Role::Member);
    let dialer = quic::tcp_dialer(&two.network(1)).unwrap();
    let listener = quic::tcp_listener(&two.network(2)).unwrap();
    let (full, resumed) = (Some(HandshakeKind::Full), Some(HandshakeKind::Resumed));
    assert_eq!(
        over_fallback(&dialer, &listener, &members, b"first"),
        (b"first".to_vec(), [full, full])
    );
    let other_dialer = two.network(1).dialer(b"amphora-other").unwrap();
    let other_listener = two.network(2).listener(b"amphora-other").unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    refused_both_ways(
        |accepted| listener.accept(&members, accepted, until).is_err(),
        |socket| other_dialer.connect(socket, &name(2), until).is_err(),
    );
    refused_both_ways(
        |accepted| other_listener.accept(accepted, until).is_err(),
        |socket| dialer.connect(&members, socket, 2, until).is_err(),
    );
    assert_eq!(
        over_fallback(&dialer, &listener, &members, b"second"),
        (b"second".to_vec(), [resumed, resumed])
    );
}

/// One loopback connection, `accept` given the accepted socket and `dial` the dialed one: that
/// each side was refused.
fn refused_both_ways(
    accept: impl FnOnce(std::net::TcpStream) -> bool + Send,
    dial: impl FnOnce(std::net::TcpStream) -> bool,
) {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    std::thread::scope(|scope| {
        let refused = scope.spawn(|| accept(socket.accept().unwrap().0));
        assert!(dial(std::net::TcpStream::connect(address).unwrap()));
        assert!(refused.join().unwrap());
    });
}

/// Two connections from node 1 to node 2 through `dialer` and `listener`, the second dialed and
/// accepted while the first is open, each echoing a byte before either side hands a
/// configuration back: node 1 in the order it dialed, node 2 the other way. Returns how each
/// connection's handshake went, node 1's then node 2's.
fn overlapping(
    dialer: &quic::TcpDialer,
    listener: &quic::TcpListener,
    members: &Members,
) -> [[Option<HandshakeKind>; 2]; 2] {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    std::thread::scope(|scope| {
        let served = scope.spawn(|| {
            let open: Vec<_> = (0..2)
                .map(|_| {
                    let (accepted, _) = socket.accept().unwrap();
                    let mut peer = listener.accept(members, accepted, until).unwrap();
                    let mut received = peer.receive(until).unwrap();
                    let mut byte = [0u8; 1];
                    received.read_exact(&mut byte).unwrap();
                    received.write_all(&byte).unwrap();
                    received.flush().unwrap();
                    drop(received);
                    peer
                })
                .collect();
            let mut kinds: Vec<_> = open
                .into_iter()
                .rev()
                .map(|peer| peer.stream().conn().unwrap().handshake_kind())
                .collect();
            kinds.reverse();
            kinds
        });
        let open: Vec<_> = (0..2u8)
            .map(|at| {
                let socket = std::net::TcpStream::connect(address).unwrap();
                let mut peer = dialer.connect(members, socket, 2, until).unwrap();
                let mut stream = peer.send(Kind::Query, &[at], until).unwrap();
                let mut byte = [0u8; 1];
                stream.read_exact(&mut byte).unwrap();
                assert_eq!(byte, [at]);
                drop(stream);
                peer
            })
            .collect();
        let dialed: Vec<_> = open
            .into_iter()
            .map(|peer| peer.stream().conn().unwrap().handshake_kind())
            .collect();
        let served = served.join().unwrap();
        [[dialed[0], served[0]], [dialed[1], served[1]]]
    })
}

/// S14.5.2 over the TCP fallback, do: node 1 dials node 2 twice, the second dial made while the
/// first is open, and the connections end in opposite orders at the two nodes; then node 1 dials
/// node 2 twice again the same way. Expect: the first two handshakes are full; each of the next
/// two resumes, at both ends, though the listener's configurations no longer pair with the
/// dialer's the way they did when the tickets were issued.
#[test]
fn s14_5_2_overlapping_tcp_fallback_dials_each_resume() {
    let two = Two::new();
    let members = two.members(Role::Member);
    let dialer = quic::tcp_dialer(&two.network(1)).unwrap();
    let listener = quic::tcp_listener(&two.network(2)).unwrap();
    let (full, resumed) = (Some(HandshakeKind::Full), Some(HandshakeKind::Resumed));
    assert_eq!(
        overlapping(&dialer, &listener, &members),
        [[full, full], [full, full]]
    );
    assert_eq!(
        overlapping(&dialer, &listener, &members),
        [[resumed, resumed], [resumed, resumed]]
    );
}

/// aws-lc-rs's default groups and suites, for a client built outside Amphora's configuration.
static PLAIN_PROVIDER: std::sync::LazyLock<hyper_tls::crypto::CryptoProvider> =
    std::sync::LazyLock::new(hyper_tls::crypto::aws_lc_rs::default_provider);

/// A client of node 1's certificate for the TCP fallback's protocol that asks for early data,
/// as Amphora's own dialer never does.
fn early_data_client(two: &Two) -> hyper_tls::ClientConfig {
    let mut roots = hyper_tls::RootCertStore::empty();
    roots
        .add(network::CertificateDer::from(two.pki.root.clone()))
        .unwrap();
    let mut config = hyper_tls::ClientConfig::builder_with_provider(&PLAIN_PROVIDER)
        .with_protocol_versions(&[&hyper_tls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![network::CertificateDer::from(two.one.0.clone())],
            network::PrivateKeyDer::Pkcs8(network::PrivatePkcs8KeyDer::from(two.one.1.clone())),
        )
        .unwrap();
    config.alpn_protocols = vec![hyper_transport::tls::ALPN.to_vec()];
    config.enable_early_data = true;
    config
}

/// A socket whose every byte written is kept: what a client sent, for a replay.
struct Recorded {
    socket: std::net::TcpStream,
    sent: Vec<u8>,
}

impl Read for Recorded {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.socket.read(buf)
    }
}

impl Write for Recorded {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.socket.write(buf)?;
        self.sent.extend_from_slice(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.socket.flush()
    }
}

/// One dial of `client` to `listener` (its directory `members`), a query of `request` echoed;
/// the client's early data writer asked for first. Returns whether early data could be written,
/// how the handshake went at the client and at the listener, and every byte the client sent.
fn early_dial(
    client: &mut hyper_tls::ClientConfig,
    (listener, members): (&quic::TcpListener, &Members),
    request: &[u8],
) -> (bool, [Option<HandshakeKind>; 2], Vec<u8>) {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    std::thread::scope(|scope| {
        let served = scope.spawn(|| {
            let (accepted, _) = socket.accept().unwrap();
            let mut peer = listener.accept(members, accepted, until).unwrap();
            let mut received = peer.receive(until).unwrap();
            let mut asked = vec![0u8; request.len()];
            received.read_exact(&mut asked).unwrap();
            received.write_all(&asked).unwrap();
            received.flush().unwrap();
            drop(received);
            peer.stream().conn().unwrap().handshake_kind()
        });
        let socket = Recorded {
            socket: std::net::TcpStream::connect(address).unwrap(),
            sent: Vec::new(),
        };
        let server = hyper_tls::pki_types::ServerName::try_from(name(2)).unwrap();
        let mut conn = hyper_tls::ClientConnection::new(client, server).unwrap();
        let early = conn.early_data().is_some();
        let mut stream = hyper_tls::StreamOwned::new(conn, &mut *client, socket);
        stream
            .write_all(&Amphora::kind_code(Kind::Query).to_be_bytes())
            .unwrap();
        stream
            .write_all(&u64::try_from(request.len()).unwrap().to_be_bytes())
            .unwrap();
        stream.write_all(request).unwrap();
        stream.flush().unwrap();
        let mut reply = vec![0u8; request.len()];
        stream.read_exact(&mut reply).unwrap();
        assert_eq!(reply, request);
        assert!(!stream.conn.is_early_data_accepted());
        let kind = stream.conn.handshake_kind();
        (early, [kind, served.join().unwrap()], stream.sock.sent)
    })
}

/// S14.5.2's replay over the TCP fallback, do: a client of node 1's certificate that asks for
/// early data dials node 2's listener, then dials again resuming that session and sends a
/// request; then every byte the resumed dial sent is replayed, verbatim, on a new connection to
/// the same listener. Expect: the listener's tickets grant no early data, so neither dial can
/// write any and each request is read only after its handshake, the second resumed at both ends;
/// and the replay is refused at its handshake, its request never read.
#[test]
fn s14_5_2_a_replayed_resumption_is_refused_and_its_request_never_read() {
    let two = Two::new();
    let listener = quic::tcp_listener(&two.network(2)).unwrap();
    let members = two.members(Role::Member);
    let mut client = early_data_client(&two);
    let (full, resumed) = (Some(HandshakeKind::Full), Some(HandshakeKind::Resumed));
    let (early, kinds, _) = early_dial(&mut client, (&listener, &members), b"first");
    assert_eq!((early, kinds), (false, [full, full]));
    let (early, kinds, sent) = early_dial(&mut client, (&listener, &members), b"second");
    assert_eq!((early, kinds), (false, [resumed, resumed]));
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    std::thread::scope(|scope| {
        let replayed = scope.spawn(|| {
            let (accepted, _) = socket.accept().unwrap();
            listener.accept(&members, accepted, until).map(|_| ())
        });
        let mut attacker = std::net::TcpStream::connect(address).unwrap();
        // The listener may close before every recorded byte is in: what it took is the replay.
        let _ = attacker.write_all(&sent);
        let _ = attacker.shutdown(std::net::Shutdown::Write);
        assert!(replayed.join().unwrap().is_err());
    });
}

/// Mutual-TLS credentials for a certificate and its key.
fn tcp_credentials((certificate, key): &(Vec<u8>, Vec<u8>), root: &[u8]) -> network::Credentials {
    network::Credentials {
        chain: vec![network::CertificateDer::from(certificate.clone())],
        key: network::PrivateKeyDer::Pkcs8(network::PrivatePkcs8KeyDer::from(key.clone())),
        roots: vec![network::CertificateDer::from(root.to_vec())],
    }
}

/// S14.5.3 and S14.5.4 on the TCP fallback, REV-P14-5-R2 #3, do: node 1, which node 2's directory
/// names a gateway, opens a vote to node 2, then a query; a node the authority certified but node
/// 2's directory does not name dials node 2 and opens a query; node 1 dials node 2 as node 3, whom
/// its directory does not name; node 1 dials node 2 under a directory whose certificate for node 2
/// has been rotated away from the one node 2 still presents; then node 1 opens a query again.
/// Expect: node 2's directory holds each dialer as QUIC's admission would, before a byte of any
/// message body is read: the gateway's vote is refused `AuthRefusal::RoleNotAuthorized` and never
/// answered, its query served at P1 and answered; the stranger is refused
/// `AuthRefusal::UnknownPeer` at node 2's accept and its query never answered; node 3 and the
/// rotated certificate are refused `AuthRefusal::UnknownPeer` at node 1's dial; and no refusal
/// costs a session: the last query resumes at both ends.
#[test]
fn s14_5_4_the_tcp_fallback_holds_each_peer_to_the_directory() {
    let two = Two::new();
    let stranger = tcp_credentials(&two.pki.issue(&name(3)), &two.pki.root);
    let (at_one, at_two) = (two.members(Role::Member), two.members(Role::Gateway));
    let dialer = quic::tcp_dialer(&two.network(1)).unwrap();
    let listener = quic::tcp_listener(&two.network(2)).unwrap();
    let message = |(dialer, at_dialer), peer, kind| {
        tcp_message((dialer, at_dialer), (&listener, &at_two), peer, kind, b"m")
    };
    let resumed = Some(HandshakeKind::Resumed);

    let (served, dialed) = message((&dialer, &at_one), 2, Kind::Vote);
    assert_eq!(
        served,
        Err(TcpRefusal::Auth(AuthRefusal::RoleNotAuthorized))
    );
    assert!(dialed.is_err(), "a refused vote was answered: {dialed:?}");

    let (served, dialed) = message((&dialer, &at_one), 2, Kind::Query);
    assert_eq!(
        served,
        Ok(((1, Role::Gateway), (Kind::Query, Class::Query), resumed))
    );
    assert_eq!(dialed, Ok((b"m".to_vec(), resumed)));

    let strange = quic::tcp_dialer(&stranger).unwrap();
    let (served, dialed) = message((&strange, &at_one), 2, Kind::Query);
    assert_eq!(served, Err(TcpRefusal::Auth(AuthRefusal::UnknownPeer)));
    assert!(
        dialed.is_err(),
        "a stranger's query was answered: {dialed:?}"
    );

    let (served, dialed) = message((&dialer, &at_one), 3, Kind::Query);
    assert!(
        matches!(served, Err(TcpRefusal::Connection(_))),
        "{served:?}"
    );
    assert_eq!(dialed, Err(TcpRefusal::Auth(AuthRefusal::UnknownPeer)));

    let rotated = Members::new([
        Member {
            certificate: two.one.0.clone(),
            peer: 1,
            role: Role::Member,
            name: name(1),
        },
        Member {
            certificate: two.pki.issue(&name(2)).0,
            peer: 2,
            role: Role::Member,
            name: name(2),
        },
    ])
    .unwrap();
    let (_, dialed) = message((&dialer, &rotated), 2, Kind::Query);
    assert_eq!(dialed, Err(TcpRefusal::Auth(AuthRefusal::UnknownPeer)));

    let (served, dialed) = message((&dialer, &at_one), 2, Kind::Query);
    assert_eq!(
        served,
        Ok(((1, Role::Gateway), (Kind::Query, Class::Query), resumed))
    );
    assert_eq!(dialed, Ok((b"m".to_vec(), resumed)));
}

/// One TCP fallback connection from node 1, named `one_as` in node 2's directory, to node 2: node
/// 1 runs `dial` on its side, node 2 runs `serve` on its, and node 1 holds its connection until
/// node 2 is done. Returns what `serve` came to.
fn tcp_connection<T: Send>(
    one_as: Role,
    serve: impl FnOnce(&mut quic::TcpPeer<network::Accepted>, Instant) -> T + Send,
    dial: impl FnOnce(&mut quic::TcpPeer<network::Dialed>, Instant),
) -> T {
    let two = Two::new();
    let (at_one, at_two) = (two.members(Role::Member), two.members(one_as));
    let dialer = quic::tcp_dialer(&two.network(1)).unwrap();
    let listener = quic::tcp_listener(&two.network(2)).unwrap();
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    std::thread::scope(|scope| {
        let served = scope.spawn(|| {
            let (accepted, _) = socket.accept().unwrap();
            let mut peer = listener.accept(&at_two, accepted, until).unwrap();
            serve(&mut peer, until)
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let mut peer = dialer.connect(&at_one, socket, 2, until).unwrap();
        dial(&mut peer, until);
        let served = served.join().unwrap();
        drop(peer);
        served
    })
}

/// S14.5.4 over the TCP fallback (REV-P14-5-R3 P3), do: node 1, a gateway in node 2's directory,
/// sends a vote whose body is a whole query message, then a query. Expect: node 2 refuses the
/// vote `AuthRefusal::RoleNotAuthorized` before a byte of its body is read, and everything after
/// it `TcpRefusal::Closed`: neither the smuggled query nor the next is read as a message. Before
/// it, the vote's body was read as the next message, a query.
#[test]
fn s14_5_4_a_tcp_fallback_connection_refuses_everything_after_a_refused_message() {
    let mut smuggled = Amphora::kind_code(Kind::Query).to_be_bytes().to_vec();
    smuggled.extend_from_slice(&1u64.to_be_bytes());
    smuggled.push(b'q');
    let served = tcp_connection(
        Role::Gateway,
        |peer, until| [(); 3].map(|()| peer.receive(until).map(|received| received.kind)),
        |peer, until| {
            peer.send(Kind::Vote, &smuggled, until).unwrap();
            peer.send(Kind::Query, b"q", until).unwrap();
        },
    );
    assert_eq!(
        served,
        [
            Err(TcpRefusal::Auth(AuthRefusal::RoleNotAuthorized)),
            Err(TcpRefusal::Closed),
            Err(TcpRefusal::Closed),
        ]
    );
}

/// S14.5.4 over the TCP fallback (REV-P14-5-R3 P3), do: node 1 sends an empty query, then a
/// query's code with a length one past the query class's frame bound, then a query. Expect: the
/// first served, its body empty; the second refused `TcpRefusal::TooLarge` with its length and
/// the bound, before a byte of its body is read; the third `TcpRefusal::Closed`. Before it, a
/// body was cut at the bound unannounced and the rest read as the next message.
#[test]
fn s14_5_4_a_tcp_fallback_message_past_its_frame_bound_is_refused_before_its_body() {
    let bound = Amphora::frame_bound(Class::Query);
    let served = tcp_connection(
        Role::Member,
        |peer, until| {
            let first = peer.receive(until).map(|mut received| {
                let mut body = Vec::new();
                received.read_to_end(&mut body).unwrap();
                (received.kind, body)
            });
            let rest = [(); 2].map(|()| peer.receive(until).map(|received| received.kind));
            (first, rest)
        },
        |peer, until| {
            let mut stream = peer.send(Kind::Query, b"", until).unwrap();
            stream
                .write_all(&Amphora::kind_code(Kind::Query).to_be_bytes())
                .unwrap();
            stream.write_all(&(bound + 1).to_be_bytes()).unwrap();
            stream.flush().unwrap();
            drop(stream);
            peer.send(Kind::Query, b"q", until).unwrap();
        },
    );
    assert_eq!(
        served,
        (
            Ok((Kind::Query, Vec::new())),
            [
                Err(TcpRefusal::TooLarge {
                    length: bound + 1,
                    bound
                }),
                Err(TcpRefusal::Closed),
            ]
        )
    );
}

/// S14.5.4 over the TCP fallback (REV-P14-5-R3 P3), do: node 1 sends a query of `abc` and one of
/// `def`; node 2 reads the first whole, then, on another connection, one byte of it before letting
/// it go. Expect: read whole, the second is served with its body; let go unread, the second is
/// refused `TcpRefusal::Closed`, the first's rest never read as a message.
#[test]
fn s14_5_4_a_tcp_fallback_message_let_go_unread_closes_its_connection() {
    for whole in [true, false] {
        let served = tcp_connection(
            Role::Member,
            |peer, until| {
                let mut received = peer.receive(until).unwrap();
                let mut body = vec![0u8; if whole { 3 } else { 1 }];
                received.read_exact(&mut body).unwrap();
                drop(received);
                peer.receive(until).map(|mut received| {
                    let mut body = Vec::new();
                    received.read_to_end(&mut body).unwrap();
                    (received.kind, body)
                })
            },
            |peer, until| {
                peer.send(Kind::Query, b"abc", until).unwrap();
                peer.send(Kind::Query, b"def", until).unwrap();
            },
        );
        if whole {
            assert_eq!(served, Ok((Kind::Query, b"def".to_vec())));
        } else {
            assert_eq!(served, Err(TcpRefusal::Closed));
        }
    }
}

/// S14.5.4 over the TCP fallback (REV-P14-5-R4 P2), do: node 1 sends a query of `ab`; node 2
/// reads it, answers one byte of a two-byte answer and ends its connection; node 1 reads the
/// answer, then sends and receives on the same connection. Expect: the answer's read fails
/// `ErrorKind::UnexpectedEof`, and the send and the receive after it are refused
/// `TcpRefusal::Closed`. Before it, a failed answer left the connection open to the next send.
#[test]
fn s14_5_4_a_tcp_fallback_answer_cut_short_closes_its_connection() {
    let mut after = None;
    tcp_connection(
        Role::Member,
        |peer, until| {
            let mut received = peer.receive(until).unwrap();
            let mut body = Vec::new();
            received.read_to_end(&mut body).unwrap();
            received.write_all(b"a").unwrap();
            received.flush().unwrap();
        },
        |peer, until| {
            let mut sent = peer.send(Kind::Query, b"ab", until).unwrap();
            let mut answer = [0u8; 2];
            let read = sent.read_exact(&mut answer).map_err(|e| e.kind());
            drop(sent);
            after = Some((
                read,
                peer.send(Kind::Query, b"q", until).map(|_| ()),
                peer.receive(until).map(|received| received.kind),
            ));
        },
    );
    assert_eq!(
        after,
        Some((
            Err(std::io::ErrorKind::UnexpectedEof),
            Err(TcpRefusal::Closed),
            Err(TcpRefusal::Closed),
        ))
    );
}

/// Parks this thread until `until` has passed (a park ends early for no reason sometimes: the
/// rest is parked again).
fn parked_until(until: Instant) {
    loop {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        std::thread::park_timeout(left);
    }
}

/// A deadline a one-message exchange on a loopback connection meets many times over however
/// loaded the machine, for a test that then waits it out.
const EXCHANGE_WINDOW: Duration = Duration::from_secs(5);

/// S14.5.4 over the TCP fallback (REV-P14-5-R4 P2), do: node 1 sends a query of `q` by a
/// deadline, node 2 answers it at once, and node 1, told the answer is flushed, reads it only
/// once the deadline has passed, then sends again. Expect: the read is refused
/// `ErrorKind::TimedOut` though the answer is there, and the send after it `TcpRefusal::Closed`.
/// Before it, the answer was read past the deadline and the connection stayed open.
#[test]
fn s14_5_4_a_tcp_fallback_answer_read_past_its_deadline_closes_its_connection() {
    let (flushed, answer_flushed) = std::sync::mpsc::channel();
    let mut after = None;
    tcp_connection(
        Role::Member,
        move |peer, until| {
            let mut received = peer.receive(until).unwrap();
            let mut body = Vec::new();
            received.read_to_end(&mut body).unwrap();
            received.write_all(&body).unwrap();
            received.flush().unwrap();
            flushed.send(()).unwrap();
        },
        |peer, later| {
            let until = Instant::now() + EXCHANGE_WINDOW;
            let mut sent = peer.send(Kind::Query, b"q", until).unwrap();
            answer_flushed.recv().unwrap();
            parked_until(until);
            let mut answer = [0u8; 1];
            let read = sent.read(&mut answer).map_err(|e| e.kind());
            drop(sent);
            after = Some((read, peer.send(Kind::Query, b"q", later).map(|_| ())));
        },
    );
    assert_eq!(
        after,
        Some((Err(std::io::ErrorKind::TimedOut), Err(TcpRefusal::Closed)))
    );
}

/// S14.5.4 over the TCP fallback (REV-P14-5-R5 P2), do: node 1 sends a query of `q`; node 2
/// reads it, writes nothing to its answer, then answers `q`. On another connection, node 1 sends
/// a query, writes nothing to it once its deadline has passed, then sends again. Expect: each
/// write of nothing is `Ok(0)`; the answer after it is written, flushed and read whole, and the
/// send after it is not refused. Before it, a write of nothing waited on a read of the peer to its
/// deadline, so the answer after it was refused `ErrorKind::TimedOut`; and past the deadline it
/// failed its exchange, so the send after it was refused `TcpRefusal::Closed`.
#[test]
fn s14_5_4_a_tcp_fallback_write_of_nothing_waits_on_nothing_and_fails_nothing() {
    let mut read = None;
    let answered = tcp_connection(
        Role::Member,
        |peer, _| {
            let mut received = peer.receive(Instant::now() + EXCHANGE_WINDOW).unwrap();
            let mut body = Vec::new();
            received.read_to_end(&mut body).unwrap();
            let nothing = received.write(&[]).map_err(|e| e.kind());
            let answer = received
                .write_all(&body)
                .and_then(|()| received.flush())
                .map_err(|e| e.kind());
            (nothing, answer)
        },
        |peer, until| {
            let mut sent = peer.send(Kind::Query, b"q", until).unwrap();
            let mut answer = [0u8; 1];
            read = Some(
                sent.read_exact(&mut answer)
                    .map(|()| answer)
                    .map_err(|e| e.kind()),
            );
        },
    );

    let (sent_again, all_sent) = std::sync::mpsc::channel();
    let mut after = None;
    let after_past = &mut after;
    tcp_connection(
        Role::Member,
        move |peer, until| {
            let mut received = peer.receive(until).unwrap();
            received.read_to_end(&mut Vec::new()).unwrap();
            drop(received);
            all_sent.recv().unwrap();
        },
        move |peer, later| {
            let until = Instant::now() + EXCHANGE_WINDOW;
            let mut sent = peer.send(Kind::Query, b"q", until).unwrap();
            parked_until(until);
            let nothing = sent.write(&[]).map_err(|e| e.kind());
            drop(sent);
            *after_past = Some((nothing, peer.send(Kind::Query, b"r", later).map(|_| ())));
            sent_again.send(()).unwrap();
        },
    );

    assert_eq!(
        (answered, read, after),
        ((Ok(0), Ok(())), Some(Ok(*b"q")), Some((Ok(0), Ok(())))),
    );
}

/// S14.5.4 over the TCP fallback (REV-P14-5-R4 P3), do: node 1 sends an empty query, then the
/// next message's head a byte at a time, a quarter of node 2's deadline apart, its last byte only
/// once that deadline has passed; node 2 receives the first, then the second by its deadline.
/// Expect: the first served; the second refused a timeout. Before it, each read of the head
/// waited the whole deadline afresh, so the trickle was received past it.
#[test]
fn s14_5_4_a_tcp_fallback_head_trickled_past_its_deadline_is_refused() {
    let wait = Duration::from_secs(1);
    let (told, deadline) = std::sync::mpsc::channel();
    let served = tcp_connection(
        Role::Member,
        |peer, until| {
            let first = peer.receive(until).map(|mut received| {
                let mut body = Vec::new();
                received.read_to_end(&mut body).unwrap();
                (received.kind, body)
            });
            let until = Instant::now() + wait;
            told.send(until).unwrap();
            (first, peer.receive(until).map(|received| received.kind))
        },
        |peer, until| {
            let mut sent = peer.send(Kind::Query, b"", until).unwrap();
            let by: Instant = deadline.recv().unwrap();
            let mut head = Amphora::kind_code(Kind::Query).to_be_bytes().to_vec();
            head.extend_from_slice(&1u64.to_be_bytes());
            let (last, rest) = head.split_last().unwrap();
            for byte in rest {
                if sent
                    .write_all(&[*byte])
                    .and_then(|()| sent.flush())
                    .is_err()
                {
                    return;
                }
                parked_until(Instant::now() + wait / 4);
            }
            parked_until(by);
            let _ = sent.write_all(&[*last]).and_then(|()| sent.flush());
        },
    );
    assert_eq!(
        served,
        (
            Ok((Kind::Query, Vec::new())),
            Err(TcpRefusal::Connection(amphora_api::Refusal::Timeout)),
        )
    );
}

/// S14.5.4, do: a node the authority certified but node 2's directory does not name connects to
/// node 2 over QUIC. Expect: node 2 refuses its certificate, and the stranger is told the identity
/// refusal, `AuthRefusal::UnknownPeer`, with nothing served.
#[test]
fn s14_5_4_a_certified_stranger_is_refused_as_an_unknown_peer() {
    let two = Two::new();
    let now = start();
    let (certificate, key) = two.pki.issue(&name(1));
    let tls = Tls::mutual(&credentials(&two.pki.root, &certificate, &key), true).unwrap();
    let mut stranger = Endpoint::new_seeded(
        quic::config(tls, Role::Member, limits()),
        Fixed::new(1 << 30, 64),
        two.members(Role::Member),
        now,
        [9; 32],
    )
    .unwrap();
    stranger.set_default_path_ceiling(u16::try_from(LINK_PAYLOAD).unwrap());
    let mut net = Net::new(
        now,
        stranger,
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let address = net.b_address;
    net.a.connect(net.now, 2, address).unwrap();
    let mut server = Server::default();
    let mut refused = None;
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        while let Some(event) = net.a.poll_event() {
            if let Event::Closed { refusal, .. } | Event::Unreachable { refusal, .. } = event {
                refused = Some(refusal);
            }
        }
        refused.is_some()
    });
    assert_eq!(
        refused.flatten().and_then(AuthRefusal::of),
        Some(AuthRefusal::UnknownPeer)
    );
    assert!(!server.connected);
    assert!(server.asked.is_empty());
}

/// S14.5.3, do: node 1 asks node 2 three votes, each acknowledged by its reply; then UDP is
/// blackholed both ways, both nodes running, and node 1 asks a fourth. Expect: each node's
/// transport tells the path degrading, which moves the other to TCP on both sides, the dialer's
/// and the acceptor's, within QUIC's idle timeout; the three acknowledged votes were each served
/// once; the fourth is carried over mutual TLS on TCP and answered. And a dial that is blackholed
/// from the start moves its peer to TCP no later than the idle timeout of three initial probe
/// timeouts.
#[test]
fn s14_5_3_a_udp_blackhole_fails_over_to_tcp_and_loses_no_acknowledged_rpc() {
    let two = Two::new();
    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 0),
        two.node(2, Role::Member, Role::Member, now, 0),
    );
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(&mut net, &mut asker, &mut server);
    for _ in 0..3 {
        let at = asker
            .ask(
                &mut net.a,
                net.now,
                Kind::Vote,
                None,
                Duration::from_secs(60),
            )
            .unwrap();
        net.until(TURNS, |net| {
            asker.drive(&mut net.a);
            server.serve(&mut net.b);
            asker.asked[at].done
        });
        assert_eq!(asker.asked[at].refused, None);
    }
    assert_eq!(server.answered, 3);
    net.udp_lost = true;
    asker.paths.clear();
    server.paths.clear();
    let blackholed = net.now;
    let fourth = asker
        .ask(
            &mut net.a,
            net.now,
            Kind::Vote,
            None,
            Duration::from_secs(60),
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.paths.contains(&(2, Path::Tcp)) && server.paths.contains(&(1, Path::Tcp))
    });
    assert!(
        net.now.duration_since(blackholed) <= quic::IDLE_TIMEOUT,
        "{:?} after the blackhole",
        net.now.duration_since(blackholed)
    );
    assert!(
        !asker.asked[fourth].done,
        "the fourth vote has no QUIC answer"
    );
    assert_eq!(server.answered, 3, "each acknowledged vote served once");

    let members = two.members(Role::Member);
    let dialer = quic::tcp_dialer(&two.network(1)).unwrap();
    let listener = quic::tcp_listener(&two.network(2)).unwrap();
    let (served, dialed) = tcp_message(
        (&dialer, &members),
        (&listener, &members),
        2,
        Kind::Vote,
        b"vote 4",
    );
    let (named, opened, _) = served.unwrap();
    assert_eq!(
        (named, opened),
        ((1, Role::Member), (Kind::Vote, Class::Control))
    );
    assert_eq!(dialed.unwrap().0, b"vote 4");

    let now = start();
    let mut net = Net::new(
        now,
        two.node(1, Role::Member, Role::Member, now, 1),
        two.node(2, Role::Member, Role::Member, now, 1),
    );
    net.b_dead = true;
    let address = net.b_address;
    net.a.connect(net.now, 2, address).unwrap();
    let mut paths = Vec::new();
    net.until(TURNS, |net| {
        while let Some(event) = net.a.poll_event() {
            if let Event::Unreachable { refusal, .. } = event {
                assert_eq!(refusal, None);
            }
            paths.extend(quic::path_of(&event));
        }
        paths.contains(&(2, Path::Tcp))
    });
    assert!(net.now.duration_since(now) <= quic::IDLE_TIMEOUT);
}

/// A WAN path's delay each way: half of a 150 ms round trip (S14.5.3).
const WAN_ONE_WAY: Duration = Duration::from_millis(75);

/// Two members joined by a 1 Gbps link of [`WAN_ONE_WAY`] each way, each configured with no
/// keep-alive of its own (`quic::config` gives it one), connected, after node 1 has asked node 2
/// `votes` votes, each answered.
fn wan_pair_after_votes(votes: usize) -> (Net, Asker, Server) {
    let two = Two::new();
    let now = start();
    let member = (Role::Member, Role::Member);
    let quiet = hyper_transport::Limits {
        keep_alive: None,
        ..limits()
    };
    let mut net = Net::shaped(
        now,
        two.node_limited(1, member, now, 0, quiet),
        two.node_limited(2, member, now, 0, quiet),
        FLOODED_LINK_BITS_PER_SECOND,
        1 << 20,
        WAN_ONE_WAY,
    );
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(&mut net, &mut asker, &mut server);
    for _ in 0..votes {
        let at = asker
            .ask(
                &mut net.a,
                net.now,
                Kind::Vote,
                None,
                Duration::from_secs(60),
            )
            .unwrap();
        net.until(TURNS, |net| {
            asker.drive(&mut net.a);
            server.serve(&mut net.b);
            asker.asked[at].done
        });
        assert_eq!(asker.asked[at].refused, None);
    }
    assert_eq!(server.answered, votes as u64);
    asker.paths.clear();
    server.paths.clear();
    (net, asker, server)
}

/// S14.5.3 over a WAN path, do: on a 150 ms round trip, node 1 asks node 2 three votes, each
/// answered; then UDP is blackholed both ways and node 1 asks a fourth. Expect: both nodes move
/// the other to TCP within QUIC's idle timeout, though at this round trip the idle timeout passes
/// before four probe timeouts do; the fourth vote has no QUIC answer, and each acknowledged vote
/// was served once.
#[test]
fn s14_5_3_a_wan_blackhole_moves_both_sides_to_tcp_within_the_idle_timeout() {
    let (mut net, mut asker, mut server) = wan_pair_after_votes(3);
    net.udp_lost = true;
    let blackholed = net.now;
    let fourth = asker
        .ask(
            &mut net.a,
            net.now,
            Kind::Vote,
            None,
            Duration::from_secs(60),
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.paths.contains(&(2, Path::Tcp)) && server.paths.contains(&(1, Path::Tcp))
    });
    assert!(
        net.now.duration_since(blackholed) <= quic::IDLE_TIMEOUT,
        "{:?} after the blackhole",
        net.now.duration_since(blackholed)
    );
    assert!(
        !asker.asked[fourth].done,
        "the fourth vote has no QUIC answer"
    );
    assert_eq!(server.answered, 3, "each acknowledged vote served once");
}

/// S14.5.3 with its owners busy, do: on a 150 ms round trip, node 1 asks node 2 a vote, answered;
/// then UDP is blackholed both ways, and neither node's owner polls its endpoint until each
/// connection has timed out and nothing is left to happen. Expect: each node's events, polled then,
/// move the other to TCP: a path that degraded, or a connection that timed out, before its owner
/// looked still says so once the connection is gone.
#[test]
fn s14_5_3_a_blackhole_polled_only_after_its_connection_timed_out_moves_both_sides_to_tcp() {
    let (mut net, mut asker, mut server) = wan_pair_after_votes(1);
    net.udp_lost = true;
    net.until(TURNS, |net| {
        net.a.poll_timeout().is_none() && net.b.poll_timeout().is_none()
    });
    asker.drive(&mut net.a);
    server.serve(&mut net.b);
    assert!(asker.paths.contains(&(2, Path::Tcp)), "{:?}", asker.paths);
    assert!(server.paths.contains(&(1, Path::Tcp)), "{:?}", server.paths);
}

fn p99(mut rtts: Vec<Duration>) -> Duration {
    rtts.sort();
    // The nearest-rank percentile: the value at rank ⌈0.99 n⌉.
    let at = (rtts.len() * 99).div_ceil(100) - 1;
    rtts[at]
}

/// The shaped link S14.5.1 floods: 1 Gbps
const FLOODED_LINK_BITS_PER_SECOND: u64 = 1_000_000_000;

/// S14.5.1's flood: 16 snapshot flows.
const FLOOD_FLOWS: u64 = 16;

/// The limits of S14.5.1's nodes: a connection granted a stream for each of the flood's snapshots,
/// so every one is in flight at once, and the one the bulk class leaves for each class above it
/// (hyper-transport's stream reserve), which the votes and the queries open.
fn flood_limits() -> hyper_transport::Limits {
    hyper_transport::Limits {
        streams_per_connection: u32::try_from(FLOOD_FLOWS).unwrap() + u32::from(Amphora::RANKS - 1),
        ..limits()
    }
}

/// Vote round trips, in virtual time, on a 1 Gbps link shaped both ways with a 1 MiB drop-tail
/// queue and 1 ms each way, while `flows` snapshot exchanges of `body` bytes each run from the same
/// node, written a piece each in turn, every one in flight at once; each vote is asked alone, or
/// beside an exchange of the kind `beside`, and every one is answered, unrefused. Returns the votes'
/// round trips and the bodies' goodput while the votes ran, in bits a second: the body bytes node
/// 2 read from the first vote asked to the last answered, over that time.
fn votes(
    seed: u64,
    (flows, body): (u64, u64),
    count: usize,
    beside: Option<Kind>,
) -> (Vec<Duration>, f64) {
    let two = Two::new();
    let now = start();
    let member = (Role::Member, Role::Member);
    let a = two.node_limited(1, member, now, seed, flood_limits());
    let b = two.node_limited(2, member, now, seed, flood_limits());
    let mut net = Net::shaped(
        now,
        a,
        b,
        FLOODED_LINK_BITS_PER_SECOND,
        1 << 20,
        Duration::from_millis(1),
    );
    let (mut asker, mut server) = (Asker::default(), Server::default());
    connect(&mut net, &mut asker, &mut server);
    let bulk: Vec<usize> = (0..flows)
        .map(|_| {
            asker
                .ask(
                    &mut net.a,
                    net.now,
                    Kind::Snapshot,
                    Some(body),
                    Duration::from_secs(600),
                )
                .unwrap()
        })
        .collect();
    let total = flows * body;
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.written() >= total / 4
    });
    let snapshots = |server: &Server| {
        server
            .asked
            .iter()
            .filter(|(_, kind, _)| *kind == Kind::Snapshot)
            .count()
    };
    assert_eq!(
        snapshots(&server),
        bulk.len(),
        "node 2 holds every snapshot's stream before the first vote"
    );
    let mut rtts = Vec::with_capacity(count);
    let (first_asked, read_before) = (net.now, server.read);
    for _ in 0..count {
        let started = net.now;
        let mut ask = |kind| {
            asker
                .ask(&mut net.a, net.now, kind, None, Duration::from_secs(60))
                .unwrap()
        };
        let vote = ask(Kind::Vote);
        let beside = beside.map(&mut ask);
        let mut voted = None;
        net.until(TURNS, |net| {
            asker.drive(&mut net.a);
            server.serve(&mut net.b);
            asker.drive(&mut net.a);
            if voted.is_none() && asker.asked[vote].done {
                voted = Some(net.now);
            }
            asker.asked[vote].done && beside.is_none_or(|at| asker.asked[at].done)
        });
        assert_eq!(asker.asked[vote].refused, None);
        if let Some(at) = beside {
            assert_eq!(asker.asked[at].refused, None);
        }
        rtts.push(voted.unwrap().duration_since(started));
    }
    if flows > 0 {
        assert!(
            asker.written() < total,
            "the flood still ran as the last vote was asked"
        );
        let ended: Vec<_> = bulk
            .iter()
            .filter(|at| asker.asked[**at].done)
            .map(|at| (asker.asked[*at].written, asker.asked[*at].refused))
            .collect();
        assert!(
            ended.is_empty(),
            "snapshots ended before the last vote, {:?} after the first: {ended:?}",
            net.now.duration_since(first_asked)
        );
    }
    let read = (server.read - read_before) as f64;
    (
        rtts,
        read * 8.0 / net.now.duration_since(first_asked).as_secs_f64(),
    )
}

/// S14.5.1, do: from five seeds, 16 snapshot flows of 8 MiB, all in flight at once and written a
/// piece each in turn, flood a 1 Gbps link shaped both ways while node 1 asks 100 votes, each
/// beside a P1 query. Expect: every vote and every query is answered, none refused (no election a
/// lost vote would start, no suspicion a late one would), and the votes' p99 round trip stays
/// within 1.20× of the idle link's, votes alone on it, on every seed; and the flood's goodput while
/// the votes ran is at least 80% of the link's rate, so the votes' tail isn't bought by starving
/// the bulk.
#[test]
fn s14_5_1_votes_keep_their_idle_tail_under_a_bulk_flood() {
    let runs: Vec<(u64, Duration, Duration, f64, f64)> = (0..5)
        .map(|seed| {
            let idle = p99(votes(seed, (0, 8 << 20), 100, None).0);
            let (flood, goodput) = votes(seed, (FLOOD_FLOWS, 8 << 20), 100, Some(Kind::Query));
            let flood = p99(flood);
            let ratio = flood.as_secs_f64() / idle.as_secs_f64();
            println!(
                "S14.5.1 seed {seed}: idle p99 {idle:?} flood p99 {flood:?} ratio {ratio:.3} \
                 goodput {:.1} Mbit/s",
                goodput / 1e6
            );
            (seed, idle, flood, ratio, goodput)
        })
        .collect();
    let floor = FLOODED_LINK_BITS_PER_SECOND as f64 * 0.8;
    for (seed, idle, flood, ratio, goodput) in runs {
        assert!(
            ratio <= 1.20,
            "seed {seed}: idle {idle:?} flood {flood:?} ratio {ratio:.3}"
        );
        assert!(
            goodput >= floor,
            "seed {seed}: goodput {goodput:.0} bit/s under {floor:.0}"
        );
    }
}
