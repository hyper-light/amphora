//! Two endpoints over an in-memory network on the caller's clock: every behaviour of the protocol,
//! deterministic and fast. The same behaviours between real processes over real sockets are in
//! `tests/e2e.rs`.

#![allow(
    clippy::unwrap_in_result,
    clippy::type_complexity,
    clippy::too_many_arguments,
    clippy::string_slice,
    clippy::cast_possible_truncation,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::cognitive_complexity,
    missing_docs
)]

mod common;

use std::time::{Duration, Instant};

use common::*;
use hyper_transport::{
    Budget, Config, Endpoint, Event, ExchangeId, Fixed, LEAST_PROGRESS, Lane, Limits, Progress,
    Refusal, Reservation, RestartKey, Unprompted, probes_within,
};

const PERIOD: Duration = Duration::from_secs(2);
const TURNS: usize = 10_000;
/// The simulated clock's timed waits end exactly when asked: its measured granularity is zero.
const GRANULARITY: Duration = Duration::ZERO;

/// Node 1 and node 2, both nodes, connected.
fn connected<A, B>(pair: &Pair, limits: Limits, budget: u64) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    connected_on(pair, limits, budget, hyper_sim::Source::Seed(0))
}

/// Node 1 and node 2 connected, node 2's stream pool sized to `pool` before node 1 dials it.
fn connected_sizing<A, B>(
    pair: &Pair,
    limits: Limits,
    budget: u64,
    pool: u32,
) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    connected_from(pair, limits, budget, hyper_sim::Source::Seed(0), |b| {
        b.set_stream_pool(pool).unwrap();
    })
}

/// Node 1 and node 2 connected on a network whose world draws from `source`.
fn connected_on<A, B>(
    pair: &Pair,
    limits: Limits,
    budget: u64,
    source: hyper_sim::Source,
) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    connected_from(pair, limits, budget, source, |_| {})
}

/// Node 1 and node 2 connected on the network `build` makes of them.
fn connected_through<A, B>(
    pair: &Pair,
    limits: Limits,
    budget: u64,
    build: impl FnOnce(Instant, Node<A>, Node<B>) -> Net<Node<A>, Node<B>>,
) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    connected_with(pair, limits, budget, |_| {}, build)
}

/// [`connected_on`], node 2 prepared by `prepare` before node 1 dials it.
fn connected_from<A, B>(
    pair: &Pair,
    limits: Limits,
    budget: u64,
    source: hyper_sim::Source,
    prepare: impl FnOnce(&mut Node<B>),
) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    connected_with(pair, limits, budget, prepare, |now, a, b| {
        Net::of(now, a, b, source)
    })
}

/// Node 1 and node 2 connected on the network `build` makes, node 2 prepared by `prepare` before
/// node 1 dials it.
fn connected_with<A, B>(
    pair: &Pair,
    limits: Limits,
    budget: u64,
    prepare: impl FnOnce(&mut Node<B>),
    build: impl FnOnce(Instant, Node<A>, Node<B>) -> Net<Node<A>, Node<B>>,
) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let a = pair.node::<A>(
        1,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits,
        budget,
        now,
    );
    let b = pair.node::<B>(
        2,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits,
        budget,
        now,
    );
    // Every running sum the scheduling core reads is checked against the fold it replaced
    // (src/tally.rs); `run` asserts none differed.
    let (mut a, mut b) = (a, b);
    a.set_oracle(true);
    b.set_oracle(true);
    prepare(&mut b);
    let mut net = build(now, a, b);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let (mut one, mut two) = (false, false);
    net.until(TURNS, |net| {
        for event in events(&mut net.a) {
            one |= matches!(
                event,
                Event::Connected {
                    peer: 2,
                    epoch: 1,
                    role: Role::Node
                }
            );
        }
        for event in events(&mut net.b) {
            two |= matches!(
                event,
                Event::Connected {
                    peer: 1,
                    epoch: 1,
                    role: Role::Node
                }
            );
        }
        one && two
    });
    net
}

fn run(net: &mut Net<Node<Mantle>, Node<Mantle>>, asker: &mut Asker, server: &mut Server) {
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        asker.finished()
    });
    sums_agree_with_their_folds(net);
}

/// The scheduling core's running sums (src/tally.rs) equal, at every read, the folds over the
/// connection's exchanges they replaced; the settle counter moving is the non-vacuity check.
fn sums_agree_with_their_folds(net: &Net<Node<Mantle>, Node<Mantle>>) {
    for (side, node) in [("asker", &net.a), ("server", &net.b)] {
        assert_eq!(
            node.oracle_mismatches(),
            0,
            "{side}: a running sum differed from its fold"
        );
        assert!(
            node.oracle_settles() > 0,
            "{side}: the sums were never read"
        );
    }
}

/// The run-twice check (docs/sim.md §3.9): two nodes connect on the zero path to one digest from
/// a seed twice and from its trace, whatever keys and nonces the endpoints draw for themselves.
#[test]
fn a_connection_runs_the_same_twice_and_from_its_trace() {
    let pair = Pair::new();
    let record = twice_on(1, |source| {
        connected_on::<Mantle, Mantle>(&pair, limits(), 256 << 20, source)
    });
    assert!(record.steps > 0);
}

#[test]
fn a_request_and_its_reply_cross_in_every_class_with_streaming_bodies() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    let now = net.now;
    asker
        .ask(
            &mut net.a,
            now,
            2,
            (Kind::Vote, Class::Control),
            1,
            None,
            PERIOD,
        )
        .unwrap();
    asker
        .ask(
            &mut net.a,
            now,
            2,
            (Kind::Get, Class::Request),
            2,
            Some(10_000),
            PERIOD,
        )
        .unwrap();
    asker
        .ask(
            &mut net.a,
            now,
            2,
            (Kind::Snapshot, Class::Bulk),
            3,
            Some(8 << 20),
            PERIOD,
        )
        .unwrap();
    asker
        .ask(
            &mut net.a,
            now,
            2,
            (Kind::Put, Class::Request),
            4,
            Some(0),
            PERIOD,
        )
        .unwrap();
    run(&mut net, &mut asker, &mut server);
    for asked in &asker.asked {
        assert_eq!(asked.refused, None, "{asked:?}");
        assert_eq!(asked.reply, Some(asked.body), "{asked:?}");
        assert_eq!(asked.read, asked.body);
    }
    assert_eq!(server.answered, 4);
    // Everything was given back: the budget holds only the two connections' windows.
    net.until(TURNS, |net| {
        net.a.stats().exchanges == 0 && net.b.stats().exchanges == 0
    });
    assert!(
        net.a.exchange_tail(2, GRANULARITY).is_some(),
        "answered exchanges were timed"
    );
    let path = net.a.path(2).unwrap();
    assert!(path.cwnd > 0 && path.max_datagram >= 1_200, "{path:?}");
    // The probe timeout covers the round trip, its variation's floor and the acknowledgement delay
    // the peer was asked for (RFC 9002 §6.2.1): what an answer sent at its peer's deadline takes
    // to be known delivered. Acknowledgements are decimated (`TransportConfig::decimate_acks`), so
    // the delay asked is a quarter of the round trip, at least the 1 ms granularity (kGranularity)
    // the peer advertised as its least, and the floor and the delay are 1 ms each at the least.
    assert!(
        path.probe_timeout >= path.rtt + Duration::from_millis(2),
        "{path:?}"
    );
    let mut one = [0u8; 32];
    let mut two = [0u8; 32];
    assert_eq!(
        net.a
            .export_keying_material(2, b"hyper-datagram", b"", &mut one),
        Ok(1)
    );
    assert_eq!(
        net.b
            .export_keying_material(1, b"hyper-datagram", b"", &mut two),
        Ok(1)
    );
    assert_eq!(one, two, "both ends export the same secret");
}

/// The class reserve (T16; slates' 68 ms bug): bulk exchanges whose bodies the peer does not read
/// fill the connection's credit, and a control exchange still crosses at once.
#[test]
fn a_class_reserve_keeps_control_moving_under_bulk_load() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.hold_bulk = true;
    let now = net.now;
    for seed in 0..4 {
        asker
            .ask(
                &mut net.a,
                now,
                2,
                (Kind::Snapshot, Class::Bulk),
                seed,
                Some(4 << 20),
                Duration::from_secs(60),
            )
            .unwrap();
    }
    // Bulk writes until the credit is spent.
    for _ in 0..50 {
        net.exchange();
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
    }
    let written: u64 = asker.asked.iter().map(|asked| asked.written).sum();
    assert!(
        written < 16 << 20,
        "the bulk bodies were held back by credit: {written}"
    );
    let vote = asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Vote, Class::Control),
            9,
            None,
            PERIOD,
        )
        .unwrap();
    let before = net.now;
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        asker.asked[vote].done
    });
    assert_eq!(asker.asked[vote].refused, None);
    assert_eq!(
        net.now, before,
        "the vote crossed without waiting for a timer"
    );
    // Released, the bulk completes.
    server.hold_bulk = false;
    run(&mut net, &mut asker, &mut server);
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == asked.body)
    );
}

/// The stream reserve: bulk exchanges asked for every stream the connection is granted, their
/// bodies held unread by the peer, leave a stream for each more urgent class, so a vote and a get
/// asked after them each open one and are answered while every bulk exchange is held; released,
/// the bulk completes. Without it the bulk took every stream and the vote and the get waited for
/// one to end (Amphora's lane P14-5-fix-r2).
#[test]
fn bulk_asked_for_every_stream_leaves_one_for_each_more_urgent_class() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.hold_bulk = true;
    let now = net.now;
    for seed in 0..u8::try_from(limits().streams_per_connection).unwrap() {
        asker
            .ask(
                &mut net.a,
                now,
                2,
                (Kind::Snapshot, Class::Bulk),
                seed,
                Some(1 << 20),
                Duration::from_secs(60),
            )
            .unwrap();
    }
    for _ in 0..50 {
        net.exchange();
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
    }
    let asked = [
        (Kind::Vote, Class::Control, 100),
        (Kind::Get, Class::Request, 101),
    ]
    .map(|(kind, class, seed)| {
        asker
            .ask(&mut net.a, net.now, 2, (kind, class), seed, None, PERIOD)
            .unwrap()
    });
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        asked.iter().all(|at| asker.asked[*at].done)
    });
    for at in asked {
        assert_eq!(asker.asked[at].refused, None);
    }
    assert!(
        asker
            .asked
            .iter()
            .filter(|asked| asked.class == Class::Bulk)
            .all(|asked| !asked.done),
        "every bulk exchange was still held"
    );
    server.hold_bulk = false;
    run(&mut net, &mut asker, &mut server);
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == asked.body)
    );
}

/// The frame bound is checked from the prefix, before any byte of the body: a receiver whose
/// bound is below the sender's refuses, and the sender hears which bound.
#[test]
fn a_message_past_its_class_bound_is_refused_from_its_prefix() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Strict>(&pair, limits(), 256 << 20);
    let mut asker = Asker::new();
    let body = STRICT_REQUEST_BOUND * 4;
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Put, Class::Request),
            1,
            Some(body),
            PERIOD,
        )
        .unwrap();
    let used_before = net.b.budget().used();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        let _ = events(&mut net.b);
        asker.finished()
    });
    assert_eq!(asker.asked[0].refused, Some((Refusal::FrameBound, true)));
    assert_eq!(
        net.b.budget().used(),
        used_before,
        "nothing was reserved for the body"
    );
    // The sender's own bound is checked before anything is sent.
    let head = vec![0u8; (limits().max_head + 1) as usize];
    let progress = hyper_transport::Progress::new(PERIOD).unwrap();
    assert_eq!(
        net.a.open(net.now, 2, Kind::Get, &head, None, progress),
        Err(Refusal::FrameBound)
    );
    assert_eq!(
        net.a.open(
            net.now,
            2,
            Kind::Vote,
            b"",
            Some(CONTROL_BOUND + 1),
            progress
        ),
        Err(Refusal::FrameBound)
    );
}

/// A period that hears nothing ends an exchange, so a period no longer than the peer's
/// acknowledgement delay could end one whose peer lives: it is refused before anything is sent,
/// and one a millisecond longer is taken. The peer here states RFC 9000 §18.2's default of 25 ms.
#[test]
fn a_period_no_longer_than_the_peers_acknowledgement_delay_is_refused() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let delay = Duration::from_millis(25);
    let short = hyper_transport::Progress::new(delay).unwrap();
    assert_eq!(
        net.a.open(net.now, 2, Kind::Get, b"", None, short),
        Err(Refusal::Configuration)
    );
    let long = hyper_transport::Progress::new(delay + Duration::from_millis(1)).unwrap();
    assert!(net.a.open(net.now, 2, Kind::Get, b"", None, long).is_ok());
}

/// The class comes from the message's kind and the sender's role (audit §13.3): a client may not
/// send a snapshot, whatever it believes.
#[test]
fn a_role_that_may_not_send_a_kind_is_refused_on_both_sides() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let book = || pair.book(Role::Client, Role::Node);
    let a = pair.node::<Lax>(1, Role::Client, book(), limits(), 64 << 20, now);
    let b = pair.node::<Mantle>(2, Role::Node, book(), limits(), 64 << 20, now);
    let mut net = Net::new(now, a, b);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }))
    });
    let mut asker = Asker::new();
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Snapshot, Class::Bulk),
            1,
            None,
            PERIOD,
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        let _ = events(&mut net.b);
        asker.finished()
    });
    assert_eq!(asker.asked[0].refused, Some((Refusal::Kind, true)));
    // An honest client is refused before it sends anything.
    let mut honest = pair.node::<Mantle>(1, Role::Client, book(), limits(), 64 << 20, now);
    let progress = hyper_transport::Progress::new(PERIOD).unwrap();
    assert_eq!(
        honest.open(now, 2, Kind::Snapshot, b"", None, progress),
        Err(Refusal::Kind)
    );
    assert_eq!(
        honest.open(now, 2, Kind::Get, b"", None, progress),
        Err(Refusal::NotConnected)
    );
}

/// The budget funds a body's head before it is read; a peer whose budget cannot is refused.
#[test]
fn a_budget_that_cannot_fund_a_head_refuses_it() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let a = pair.node::<Mantle>(
        1,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        64 << 20,
        now,
    );
    // Enough for the connection's window and its state, and little else.
    let b = pair.node::<Mantle>(
        2,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        16_000 + hyper_transport::state_charge::<Mantle>(&limits()),
        now,
    );
    let mut net = Net::new(now, a, b);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }))
    });
    let head = vec![7u8; 12_000];
    let progress = hyper_transport::Progress::new(PERIOD).unwrap();
    let exchange = net
        .a
        .open(net.now, 2, Kind::Get, &head, None, progress)
        .unwrap();
    let mut refused = None;
    net.until(TURNS, |net| {
        let _ = events(&mut net.b);
        for event in events(&mut net.a) {
            if let Event::Refused {
                exchange: which,
                refusal,
                by_peer,
            } = event
            {
                assert_eq!(which, exchange);
                refused = Some((refusal, by_peer));
            }
        }
        refused.is_some()
    });
    assert_eq!(refused, Some((Refusal::Budget, true)));
}

/// An owner that refuses an exchange it was asked tells the asker why, typed in the stream's reset:
/// focal holds a sender to its share of the ingress and refuses past it; read as `Closed`, the
/// refusal said the connection failed, and the asker's pool closed a connection its every other
/// exchange shared (the audit's F37). The owner that refused it hears nothing more of it.
#[test]
fn an_exchange_its_owner_refuses_tells_its_asker_why() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 64 << 20);
    let progress = hyper_transport::Progress::new(PERIOD).unwrap();
    let body = vec![3u8; 4_000];
    let exchange = net
        .a
        .open(
            net.now,
            2,
            Kind::Get,
            &[],
            Some(body.len() as u64),
            progress,
        )
        .unwrap();
    assert_eq!(net.a.write_body(exchange, &body).unwrap(), body.len());
    let mut asked = None;
    net.until(TURNS, |net| {
        let _ = events(&mut net.a);
        for event in events(&mut net.b) {
            if let Event::Request { exchange, .. } = event {
                asked = Some(exchange);
            }
        }
        asked.is_some()
    });
    net.b.refuse_exchange(asked.unwrap(), Refusal::Budget);
    let mut refused = None;
    let mut owner_heard = Vec::new();
    net.until(TURNS, |net| {
        for event in events(&mut net.b) {
            if let Event::Refused { exchange, .. } = event {
                owner_heard.push(exchange);
            }
        }
        for event in events(&mut net.a) {
            if let Event::Refused {
                exchange: which,
                refusal,
                by_peer,
            } = event
            {
                assert_eq!(which, exchange);
                refused = Some((refusal, by_peer));
            }
        }
        refused.is_some()
    });
    assert_eq!(refused, Some((Refusal::Budget, true)));
    assert!(owner_heard.is_empty(), "{owner_heard:?}");
}

/// The exchange table and the lanes are bounded; past the peer's stream limit an exchange waits
/// its turn instead of being refused (T37).
#[test]
fn exchanges_past_the_stream_limit_wait_their_turn_and_the_table_is_bounded() {
    let pair = Pair::new();
    let mut tight = limits();
    tight.streams_per_connection = 2;
    tight.exchanges = 6;
    let mut net = connected::<Mantle, Mantle>(&pair, tight, 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    for seed in 0..6 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(1_000),
                PERIOD,
            )
            .unwrap();
    }
    assert_eq!(
        asker.ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            9,
            None,
            PERIOD
        ),
        Err(Refusal::Exchanges)
    );
    run(&mut net, &mut asker, &mut server);
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == 1_000)
    );
    assert_eq!(server.answered, 6);
}

/// A connection whose packets replies answer asks its peer to acknowledge within RFC 9000's
/// default max_ack_delay (`Acknowledgement::Replies`, docs/transport.md §4ak): from the hundredth
/// packet on, a reply sent 5 ms after its request carries the request's acknowledgement, where a
/// peer asked to acknowledge within a quarter of the round trip sent one alone at its 1 ms
/// granularity, ahead of the reply. Twenty exchanges asked in turn take 40 datagrams of the
/// asker's and 21 of the server's; decimated, 61 and 41.
#[test]
fn a_reply_carries_its_requests_acknowledgement() {
    let pair = Pair::new();
    let exchanges = |acknowledgement: hyper_transport::Acknowledgement| -> (u64, u64) {
        let mut limits = limits();
        limits.acknowledgement = acknowledgement;
        let mut net = connected::<Mantle, Mantle>(&pair, limits, 256 << 20);
        let (mut asker, mut server) = (Asker::new(), Server::new());
        server.think = Duration::from_millis(5);
        let mut ask = |net: &mut Net<Node<Mantle>, Node<Mantle>>, seed: u8| {
            asker
                .ask(
                    &mut net.a,
                    net.now,
                    2,
                    (Kind::Get, Class::Request),
                    seed,
                    Some(100),
                    PERIOD,
                )
                .unwrap();
            for _ in 0..TURNS {
                net.exchange();
                asker.drive(&mut net.a);
                server.now = Some(net.now);
                server.serve(&mut net.b);
                if asker.finished() {
                    return;
                }
                net.exchange();
                net.advance_within(Duration::from_millis(1));
            }
            panic!("exchange {seed} never answered");
        };
        // Past the hundredth packet each way, where either asks its peer how to acknowledge.
        for seed in 0..60 {
            ask(&mut net, seed);
        }
        let before = net.datagrams;
        for seed in 60..80 {
            ask(&mut net, seed);
        }
        (net.datagrams[0] - before[0], net.datagrams[1] - before[1])
    };
    let (asks, sent) = exchanges(hyper_transport::Acknowledgement::Replies);
    assert!(
        asks <= 42 && sent <= 22,
        "the server sent {sent} datagrams for 20 replies and the asker {asks}"
    );
    let (asks, decimated) = exchanges(hyper_transport::Acknowledgement::Decimated);
    assert!(
        decimated >= 38,
        "decimated, the server sent {decimated} datagrams for 20 replies (and the asker {asks})"
    );
}

/// A pooled server holds its peer to the pool it sizes (docs/transport.md §4g): of ten exchanges
/// asked at once on a connection that may hold sixteen, no more than the pool's three and the
/// stream the connection keeps (§4aj) are open at the server at once; the others wait at the asker
/// and go as streams come back, and every one completes. The asker said it was blocked
/// (STREAMS_BLOCKED) and was granted streams for it.
#[test]
fn a_pooled_peer_holds_back_what_the_pool_cannot_take() {
    let pair = Pair::new();
    let mut pooled = limits();
    pooled.stream_credit = hyper_transport::StreamCredit::Pooled { initial: 1 };
    let mut net = connected_sizing::<Pooled, Pooled>(&pair, pooled, 256 << 20, 3);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.think = Duration::from_millis(5);
    for seed in 0..10 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(1_000),
                PERIOD,
            )
            .unwrap();
    }
    // The server answers a request whole after its think time: the clock moves in steps no
    // longer than a millisecond, so it is asked again within one of it.
    let mut most = 0;
    for _ in 0..TURNS {
        net.exchange();
        asker.drive(&mut net.a);
        server.now = Some(net.now);
        server.serve(&mut net.b);
        most = most.max(net.b.stats().exchanges);
        if asker.finished() {
            break;
        }
        net.exchange();
        net.advance_within(Duration::from_millis(1));
    }
    assert!(asker.finished());
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == 1_000)
    );
    assert_eq!(server.answered, 10);
    assert!(
        most <= 4,
        "{most} exchanges open at once past a pool of 3 and the stream kept"
    );
    let pool = net.b.stats().pool;
    assert!(pool.grants > 0, "{pool:?}");
    assert!(pool.granted <= 4, "{pool:?}");
}

/// A pooled server parks an exchange that waits on its owner's event (a long poll,
/// `Classes::waits`): parked as its head arrives, it holds a stream of its own and none of the
/// pool's, so a pool of one serves every request its peer asks while the wait is held, and the
/// wait's stream goes with its answer (docs/transport.md §4ab). The same waits asked of a server
/// whose classes park nothing hold the connection's streams (the pool's one and the one it keeps,
/// §4aj), and the requests behind them wait at their asker: focal's deliver run of 500 agents,
/// each connection's long poll holding the pool, committed 10 writes a second of the 350 offered.
#[test]
fn a_parked_wait_holds_none_of_the_pool() {
    let pair = Pair::new();
    let mut pooled = limits();
    pooled.stream_credit = hyper_transport::StreamCredit::Pooled { initial: 1 };
    /// One exchange of `kind` asked of node 2: a snapshot, the wait, or a get.
    fn ask<A, B>(net: &mut Net<Node<A>, Node<B>>, asker: &mut Asker, kind: Kind, seed: u8)
    where
        A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
        B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    {
        let class = if kind == Kind::Snapshot {
            Class::Bulk
        } else {
            Class::Request
        };
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (kind, class),
                seed,
                Some(100),
                PERIOD,
            )
            .unwrap();
    }
    // Parked: the wait is held, and the requests behind it are answered.
    let mut net = connected_sizing::<PooledWaits, PooledWaits>(&pair, pooled, 256 << 20, 1);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.hold_replies = true;
    ask(&mut net, &mut asker, Kind::Snapshot, 0);
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        net.b.stats().pool.parked == 1
    });
    for seed in 1..6 {
        ask(&mut net, &mut asker, Kind::Get, seed);
    }
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        server.answered == 5
    });
    let pool = net.b.stats().pool;
    assert_eq!((pool.parked, pool.parks), (1, 1), "{pool:?}");
    assert!(
        pool.granted <= 2,
        "the pool's one and the stream kept: {pool:?}"
    );
    server.hold_replies = false;
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.finished()
    });
    assert_eq!(server.answered, 6);
    assert!(asker.asked.iter().all(|asked| asked.refused.is_none()));
    assert_eq!(
        net.b.stats().pool.parked,
        0,
        "the wait's stream went with it"
    );
    // Not parked: two waits hold the connection's two streams, and nothing behind them is served.
    let mut net = connected_sizing::<Pooled, Pooled>(&pair, pooled, 256 << 20, 1);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.hold_replies = true;
    ask(&mut net, &mut asker, Kind::Snapshot, 0);
    ask(&mut net, &mut asker, Kind::Snapshot, 10);
    for seed in 1..6 {
        ask(&mut net, &mut asker, Kind::Get, seed);
    }
    for _ in 0..TURNS {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        if !net.exchange() {
            break;
        }
    }
    assert_eq!(
        server.answered, 0,
        "a request was served past the held waits"
    );
    assert_eq!(net.b.stats().pool.parked, 0);
}

/// A pooled server's stream goes back to its peer with the reply that ends its exchange, in the
/// reply's datagrams (hyper-quic `VENDORED.md` §29): through a pool of one, twenty exchanges asked
/// in turn take two datagrams of each side's an exchange (40 and 40). When the stream went back
/// once the reply was acknowledged, alone, they took 59 and 59.
#[test]
fn a_pooled_servers_stream_goes_back_with_the_reply() {
    let pair = Pair::new();
    let mut pooled = limits();
    pooled.stream_credit = hyper_transport::StreamCredit::Pooled { initial: 1 };
    let mut net = connected_sizing::<Pooled, Pooled>(&pair, pooled, 256 << 20, 1);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    net.exchange();
    let before = net.datagrams;
    let asked = 20u8;
    for seed in 0..asked {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(100),
                PERIOD,
            )
            .unwrap();
    }
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        asker.finished()
    });
    assert_eq!(server.answered, 20);
    let bound = 2 * u64::from(asked) + 2;
    let sent = net.datagrams[1] - before[1];
    let asks = net.datagrams[0] - before[0];
    assert!(
        sent <= bound,
        "the server sent {sent} datagrams for {asked} exchanges"
    );
    assert!(
        asks <= bound,
        "the asker sent {asks} datagrams for {asked} exchanges"
    );
}

/// Peers past their server's pool each keep the stream their reply gives back (docs/transport.md
/// §4aj, the least credit Breakwater leaves a client): two connections, each asking a request at a
/// time of a server whose pool holds one stream, never say they are blocked (STREAMS_BLOCKED) nor
/// wait for a grant (MAX_STREAMS). Twenty exchanges take 40 datagrams of the peers' (a request and
/// its reply's acknowledgement each) and 21 of the server's (its reply, the stream given back in
/// it). When a connection gave back its last stream as an exchange ended with the pool overspent,
/// its next request said it was blocked and waited for its grant: 49 and 29.
#[test]
fn peers_past_the_pool_each_keep_the_stream_their_reply_gives_back() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let mut pooled = limits();
    pooled.stream_credit = hyper_transport::StreamCredit::Pooled { initial: 1 };
    let book = || pair.book(Role::Node, Role::Node);
    let peer = |port: u16| {
        let address: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let node = pair.node::<Pooled>(1, Role::Node, book(), pooled, 256 << 20, now);
        (address, node)
    };
    let peers = Several::new(vec![peer(4433), peer(4435)]);
    let mut server = pair.node::<Pooled>(2, Role::Node, book(), pooled, 256 << 20, now);
    server.set_stream_pool(1).unwrap();
    let mut net = Net::new(now, peers, server);
    let address = net.b_address;
    for (_, node) in &mut net.a.nodes {
        node.connect(now, 2, address).unwrap();
    }
    let mut askers = [Asker::new(), Asker::new()];
    let mut server = Server::new();
    let drive = |askers: &mut [Asker; 2], net: &mut Net<Several<Node<Pooled>>, Node<Pooled>>| {
        for (asker, (_, node)) in askers.iter_mut().zip(&mut net.a.nodes) {
            asker.drive(node);
        }
    };
    net.until(TURNS, |net| {
        drive(&mut askers, net);
        server.serve(&mut net.b);
        askers.iter().all(|asker| asker.connected.contains(&2))
    });
    assert_eq!(net.b.stats().pool.connections, 2);
    net.exchange();
    let before = net.datagrams;
    // What the pool granted as the peers joined (the first was welcomed to the pool's one past
    // the stream it keeps): no grant is asked for after it.
    let granted = net.b.stats().pool.grants;
    let rounds = 10u8;
    for round in 0..rounds {
        // Each asks its next once its last is answered.
        for (asker, (_, node)) in askers.iter_mut().zip(&mut net.a.nodes) {
            asker
                .ask(
                    node,
                    net.now,
                    2,
                    (Kind::Get, Class::Request),
                    round,
                    Some(100),
                    PERIOD,
                )
                .unwrap();
        }
        net.until(TURNS, |net| {
            drive(&mut askers, net);
            server.serve(&mut net.b);
            drive(&mut askers, net);
            askers.iter().all(Asker::finished)
        });
    }
    assert_eq!(server.answered, 2 * u64::from(rounds));
    assert!(
        askers
            .iter()
            .flat_map(|asker| &asker.asked)
            .all(|asked| asked.refused.is_none() && asked.reply.is_some())
    );
    let exchanges = 2 * u64::from(rounds);
    let asks = net.datagrams[0] - before[0];
    let sent = net.datagrams[1] - before[1];
    assert!(
        asks <= 2 * exchanges + 2 && sent <= exchanges + 2,
        "{exchanges} exchanges took {asks} datagrams of the peers' and {sent} of the server's"
    );
    let pool = net.b.stats().pool;
    assert_eq!((pool.grants, pool.wanting), (granted, 0), "{pool:?}");
}

/// An asker that bounds its queue by its credit (`AskQueue::Credit`) refuses an exchange `Unsent`
/// at once, nothing sent, when its connection already waits for as many streams as its peer grants
/// it: asked ten at once of a pooled peer that granted it three (the pool's two and the stream it
/// keeps), it holds three, queues three, and refuses the other four at `open`, and the six it took
/// are all answered.
#[test]
fn an_asker_bounded_by_its_credit_refuses_past_a_round_of_it() {
    let pair = Pair::new();
    let mut pooled = limits();
    pooled.stream_credit = hyper_transport::StreamCredit::Pooled { initial: 1 };
    pooled.ask_queue = hyper_transport::AskQueue::Credit;
    let mut net = connected_sizing::<Pooled, Pooled>(&pair, pooled, 256 << 20, 2);
    // The pool's welcome, a grant of both its streams past the one kept, reaches the asker.
    for _ in 0..64 {
        net.exchange();
        net.advance_within(Duration::from_millis(1));
    }
    let (mut asker, mut server) = (Asker::new(), Server::new());
    let mut refused = 0;
    for seed in 0..10 {
        match asker.ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            seed,
            Some(1_000),
            PERIOD,
        ) {
            Ok(_) => {}
            Err(Refusal::Unsent) => refused += 1,
            Err(other) => panic!("{other:?}"),
        }
    }
    assert_eq!(
        refused, 4,
        "three held and three queued of a credit of three"
    );
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        asker.finished()
    });
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == 1_000)
    );
    assert_eq!(server.answered, 6);
}

/// A pool sized to nothing grants no stream past the handshake's: what the asker sends past it
/// waits, and goes once the owner sizes the pool again.
#[test]
fn a_pool_sized_to_nothing_holds_its_peer_until_sized_again() {
    let pair = Pair::new();
    let mut pooled = limits();
    pooled.stream_credit = hyper_transport::StreamCredit::Pooled { initial: 1 };
    let mut net = connected_sizing::<Pooled, Pooled>(&pair, pooled, 256 << 20, 0);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    for seed in 0..4 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(1_000),
                PERIOD,
            )
            .unwrap();
    }
    // The handshake's one stream carries one exchange; it ends, and its stream is the pool's.
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        server.answered == 1
    });
    // Half a progress period: time for any stream to have gone out, and short of the period
    // after which the asker judges its queue stalled.
    let quiet = net.now + PERIOD / 2;
    while net.now < quiet {
        net.exchange();
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        net.advance_within(PERIOD / 16);
    }
    assert_eq!(server.answered, 1, "nothing past the handshake's stream");
    net.b.set_stream_pool(4).unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.drive(&mut net.a);
        asker.finished()
    });
    assert_eq!(server.answered, 4);
}

/// A peer that stops answering ends its exchanges within their progress deadline (T39), and the
/// estimate of what it takes doubles (T40).
#[test]
fn a_peer_that_stops_answering_is_given_up_within_its_period() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            1,
            None,
            PERIOD,
        )
        .unwrap();
    run(&mut net, &mut asker, &mut server);
    let tail = net.a.exchange_tail(2, GRANULARITY).unwrap();
    net.b_dead = true;
    let began = net.now;
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            2,
            Some(100_000),
            PERIOD,
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        asker.finished()
    });
    assert_eq!(asker.asked[1].refused, Some((Refusal::Stalled, false)));
    let took = net.now - began;
    // The first judgement finds a period in which the peer said nothing: what was sent into its
    // silence (the flight in the air and the probe timeout's probes) is no progress.
    assert!(took <= PERIOD, "given up after {took:?}");
    assert_eq!(net.a.exchange_tail(2, GRANULARITY), Some(tail * 2));
}

/// What head-only asks of `seeds` came to, of a server that thinks `think` on each and says it is at
/// work on those of `vouch` (`Endpoint::working`) until `until` after the asks: the asker's records,
/// how long after the asks the last ended, and the asker's and the server's counts.
fn asked_of_a_thinking_server(
    seeds: &[u8],
    think: Duration,
    vouch: &[u8],
    until: Option<Duration>,
) -> (
    Vec<Asked>,
    Duration,
    hyper_transport::Stats,
    hyper_transport::Stats,
) {
    asked_of_a_working_server(seeds, None, (think, None), vouch, until)
}

/// As [`asked_of_a_thinking_server`], each ask with a body of `body` bytes, which the server
/// answers with one as long, and pausing it as `pause` says (`Server::pause_body`).
fn asked_of_a_working_server(
    seeds: &[u8],
    body: Option<u64>,
    (think, pause): (Duration, Option<(u64, Duration)>),
    vouch: &[u8],
    until: Option<Duration>,
) -> (
    Vec<Asked>,
    Duration,
    hyper_transport::Stats,
    hyper_transport::Stats,
) {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.think = think;
    server.pause_body = pause;
    server.vouch_seeds = vouch.iter().map(|&seed| u64::from(seed)).collect();
    let began = net.now;
    server.vouch_until = until.map(|until| began + until);
    for &seed in seeds {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                body,
                PERIOD,
            )
            .unwrap();
    }
    for _ in 0..TURNS {
        net.exchange();
        asker.drive(&mut net.a);
        server.now = Some(net.now);
        server.serve(&mut net.b);
        if asker.finished() {
            break;
        }
        net.exchange();
        net.advance_within(Duration::from_millis(10));
    }
    assert!(asker.finished(), "{:?}", asker.asked);
    (
        asker.asked.clone(),
        net.now - began,
        net.a.stats(),
        net.b.stats(),
    )
}

/// A server at work past its asker's period says so, and is waited for until it answers; one that
/// says nothing is given up as before (mantle research/77 D1). Do: ask head-only of a server that
/// thinks five periods, saying at each turn that it is at work, and again of one that does not.
/// Expect: answered after the five periods, its notes at most one a beat; and refused `Stalled`
/// within two periods.
#[test]
fn a_server_that_says_it_is_at_work_is_waited_for_past_the_period() {
    let think = PERIOD * 5;
    let (asked, took, a, b) = asked_of_a_thinking_server(&[1], think, &[1], None);
    assert_eq!(asked[0].refused, None, "{:?}", asked[0]);
    assert!(took >= think, "{took:?}");
    let beat = limits().serve_period / 3;
    let most = u64::try_from(took.as_nanos() / beat.as_nanos()).unwrap() + 1;
    assert!(
        b.notes_made >= 1 && b.notes_made <= most,
        "{} notes in {took:?}",
        b.notes_made
    );
    assert!(a.notes_heard >= 1);
    let (asked, took, a, b) = asked_of_a_thinking_server(&[1], think, &[], None);
    assert_eq!(asked[0].refused, Some((Refusal::Stalled, false)));
    assert!(took <= PERIOD * 2, "{took:?}");
    assert_eq!((b.notes_made, a.notes_heard), (0, 0));
}

/// A server whose notes stop is given up within a period of the last: silence past the bound is
/// suspicion, and a note keeps an exchange through the window it starts alone (mantle research/77
/// D1). Do: the server thinks ten periods and says it is at work through the first three. Expect:
/// refused `Stalled` after the three periods, and before five: the last note comes within a beat
/// of the third, a third of a period, and the window it starts is the exchange's last. Kept a
/// window more past the note, as one the peer was just given, it was refused at six.
#[test]
fn a_server_whose_notes_stop_is_given_up_within_a_period_of_the_last() {
    let (asked, took, ..) = asked_of_a_thinking_server(&[1], PERIOD * 10, &[1], Some(PERIOD * 3));
    assert_eq!(asked[0].refused, Some((Refusal::Stalled, false)));
    assert!(took >= PERIOD * 3 && took < PERIOD * 5, "{took:?}");
}

/// A note keeps only the exchanges it names: one beside an exchange vouched for, on the same
/// connection, is given up as it would be alone, so a late note for an attempt its asker gave up,
/// on a stream of its own, keeps no other attempt (mantle research/77 D1). Do: ask two of a server
/// that thinks five periods on both and says it is at work on the first. Expect: the first
/// answered, the second refused `Stalled`.
#[test]
fn a_note_keeps_only_the_exchanges_it_names() {
    let (asked, ..) = asked_of_a_thinking_server(&[1, 2], PERIOD * 5, &[1], None);
    assert_eq!(asked[0].refused, None, "{:?}", asked[0]);
    assert_eq!(asked[1].refused, Some((Refusal::Stalled, false)));
}

/// A body paused between blocks while its server's own work runs is waited for while the server
/// says so: the case traced most, a get whose next block waits on a chunk from another node
/// (mantle measurements/2026-10-29). Do: the server answers a 1 MiB ask at once with as much, writes
/// 256 KiB of it and pauses four periods before the rest, once saying it is at work at each turn
/// and once not. Expect: read whole after the pause; and refused `Stalled` within it.
#[test]
fn a_body_paused_while_its_server_says_it_is_at_work_is_waited_for() {
    let pause = Some((256 << 10, PERIOD * 4));
    let (asked, took, ..) =
        asked_of_a_working_server(&[1], Some(1 << 20), (Duration::ZERO, pause), &[1], None);
    assert_eq!(asked[0].refused, None, "{:?}", asked[0]);
    assert_eq!(asked[0].read, 1 << 20);
    assert!(took >= PERIOD * 4, "{took:?}");
    let (asked, took, ..) =
        asked_of_a_working_server(&[1], Some(1 << 20), (Duration::ZERO, pause), &[], None);
    assert_eq!(asked[0].refused, Some((Refusal::Stalled, false)));
    assert!(took < PERIOD * 4, "{took:?}");
}

/// The notes' lane is the endpoint's own: its owner's frame on it, or a hold of it, is refused.
#[test]
fn the_notes_lane_is_refused_to_its_owner() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let notes = hyper_transport::NOTES_LANE;
    assert_eq!(
        net.a.send_frame(2, notes, Kind::Append, b"x"),
        Err(Refusal::Lanes)
    );
    assert_eq!(net.a.hold_lane(2, notes), Err(Refusal::Lanes));
}

/// The peer's time to answer begins when it has the request (focal's audit F38), not when this side
/// sent it: a request that waits in a bottleneck's queue for longer than a period after it was sent
/// is answered by a peer that takes four fifths of a period once it has it. Counted from the send,
/// the period began while the last of the request was still in the queue, and ended before the peer
/// had it.
#[test]
fn a_peers_time_to_answer_begins_when_it_has_the_request() {
    const PIECE_OF_TIME: Duration = Duration::from_millis(10);
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let a = pair.node::<Mantle>(
        1,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        256 << 20,
        now,
    );
    let b = pair.node::<Mantle>(
        2,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        256 << 20,
        now,
    );
    // 64 kbit/s each way, each queue holding 32 datagrams (focal's relay): a carries the 32 KiB
    // request in four seconds, a window of it waits in the queue after it left a, and under that
    // load the round trip is longer than the period.
    let mut net = Net::shaped(now, a, b, 64_000, 32 * 1_200, PIECE_OF_TIME);
    net.shape_back(64_000, 32 * 1_200, PIECE_OF_TIME);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        let a = events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }));
        let _ = events(&mut net.b);
        a
    });
    let period = Duration::from_millis(500);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.think = period * 4 / 5;
    let began = net.now;
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            1,
            Some(32 * 1024),
            period,
        )
        .unwrap();
    for _ in 0..TURNS {
        net.exchange();
        asker.drive(&mut net.a);
        server.now = Some(net.now);
        server.serve(&mut net.b);
        if asker.finished() {
            break;
        }
        net.exchange();
        net.advance_within(PIECE_OF_TIME);
    }
    assert!(asker.finished());
    assert_eq!(asker.asked[0].refused, None, "{:?}", asker.asked[0]);
    let took = net.now - began;
    assert!(took >= Duration::from_secs(4), "{took:?}");
}

/// A request smaller than a datagram is given a whole period once the peer has it, as a larger one
/// is: the peer that answers it within its period of having it is never refused, though the answer
/// arrives more than a period after the send. Do: over a path of 60 ms each way, ask a head-only
/// request of a server that answers nine tenths of a period after it has it. Expect: answered, a
/// period and more after the send. Charged a datagram at the end of the period it was sent in, it
/// was refused `Stalled` there, 20 ms before its answer came (focal's seal of 93 bytes, its peer's
/// "not yet" sent as the peer's period ended and 24 ms late on a loaded host).
#[test]
fn a_request_smaller_than_a_datagram_is_given_its_period_once_the_peer_has_it() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let a = pair.node::<Mantle>(
        1,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        256 << 20,
        now,
    );
    let b = pair.node::<Mantle>(
        2,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        256 << 20,
        now,
    );
    let one_way = Duration::from_millis(60);
    let mut net = Net::shaped(now, a, b, 100_000_000, 64 * 1_200, one_way);
    net.shape_back(100_000_000, 64 * 1_200, one_way);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        let a = events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }));
        let _ = events(&mut net.b);
        a
    });
    // Settled, as a connection that has served before is: what the handshake left to send and the
    // search for the path's MTU are done, so the request is all the period carries.
    for _ in 0..TURNS {
        net.exchange();
        let _ = events(&mut net.a);
        let _ = events(&mut net.b);
        net.advance_within(Duration::from_millis(10));
    }
    let period = Duration::from_secs(1);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.think = period * 9 / 10;
    let began = net.now;
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            1,
            None,
            period,
        )
        .unwrap();
    for _ in 0..TURNS {
        net.exchange();
        asker.drive(&mut net.a);
        server.now = Some(net.now);
        server.serve(&mut net.b);
        if asker.finished() {
            break;
        }
        net.exchange();
        net.advance_within(Duration::from_millis(10));
    }
    assert!(asker.finished());
    assert_eq!(asker.asked[0].refused, None, "{:?}", asker.asked[0]);
    let took = net.now - began;
    assert!(took > period, "{took:?}");
}

/// A stream its peer never reads ends by its own bytes (focal's audit F38), and the exchanges of its
/// class beside it on the connection go on. Do: ask 2 MiB the server never reads, then small requests
/// of the same class one after another, which it answers. Expect: the large one refused `Stalled`
/// within a few windows, and every small one answered, while it waits and after it ends.
#[test]
fn a_stream_its_peer_never_reads_ends_by_its_own_bytes_and_the_others_go_on() {
    const SMALL: usize = 12;
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.unread_above = 1 << 20;
    let began = net.now;
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            0,
            Some(2 << 20),
            PERIOD,
        )
        .unwrap();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        let small = asker.asked.len() - 1;
        if small < SMALL
            && asker
                .asked
                .last()
                .is_some_and(|asked| asked.done || small == 0)
        {
            asker
                .ask(
                    &mut net.a,
                    net.now,
                    2,
                    (Kind::Get, Class::Request),
                    u8::try_from(small).unwrap() + 1,
                    Some(4_000),
                    PERIOD,
                )
                .unwrap();
        }
        asker.asked.len() == SMALL + 1 && asker.asked.iter().all(|asked| asked.done)
    });
    assert_eq!(asker.asked[0].refused, Some((Refusal::Stalled, false)));
    for asked in &asker.asked[1..] {
        assert_eq!(asked.refused, None, "{asked:?}");
    }
    assert!(net.now - began <= PERIOD * 8, "{:?}", net.now - began);
}

/// A stream its peer reads at its own pace is never refused for it (focal's audit F38 judges a stream
/// unread when its peer gives no credit back): held to the peer's pace, it is out of credit at nearly
/// every judgement, everything it sent acknowledged, while its bytes are taken as they go. Do: ask
/// 8 MiB of a server that reads 512 KiB at the start of every 400 ms, over a link of a millisecond
/// each way, so the request moves in the server's steps for more than two windows and waits, out of
/// credit and acknowledged, between them. Expect: answered whole, never refused. Judged on the state
/// alone, two judgements a window apart that each found it so refused it, whatever it moved between.
#[test]
fn a_stream_its_peer_reads_at_its_own_pace_is_never_refused() {
    const BODY: u64 = 8 << 20;
    const STEP: u64 = 512 << 10;
    const EVERY: Duration = Duration::from_millis(400);
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let book = || pair.book(Role::Node, Role::Node);
    let a = pair.node::<Mantle>(1, Role::Node, book(), limits(), 256 << 20, now);
    let b = pair.node::<Mantle>(2, Role::Node, book(), limits(), 256 << 20, now);
    let mut net = Net::shaped(now, a, b, 1_000_000_000, 1 << 20, Duration::from_millis(1));
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.pace = Some((STEP, EVERY));
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        !asker.connected.is_empty() && !server.connected.is_empty()
    });
    let began = net.now;
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Snapshot, Class::Bulk),
            3,
            Some(BODY),
            PERIOD,
        )
        .unwrap();
    net.until(TURNS * 100, |net| {
        server.now = Some(net.now);
        asker.drive(&mut net.a);
        server.serve(&mut net.b);
        asker.asked.iter().all(|asked| asked.done)
    });
    let asked = &asker.asked[0];
    assert_eq!(asked.refused, None, "{asked:?}");
    assert_eq!((asked.reply, asked.read), (Some(BODY), BODY), "{asked:?}");
    // Two judgements a window apart, each finding the stream out of credit and acknowledged.
    assert!(
        net.now - began > PERIOD * 2,
        "held to the server's pace past two windows: {:?}",
        net.now - began
    );
}

/// Replication frames on lanes arrive in order, each lane on its own stream; a lane is as wide as
/// the core's window, and the lanes to a peer are bounded.
#[test]
fn frames_on_a_lane_arrive_in_order() {
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.lane_window = 64;
    narrow.lanes_per_peer = 2;
    let mut net = connected::<Mantle, Mantle>(&pair, narrow, 256 << 20);
    let mut server = Server::new();
    let mut sent = 0u32;
    let mut full = 0;
    for round in 0..20u32 {
        for index in 0..32u32 {
            let lane = index % 2;
            let frame = [round.to_be_bytes(), index.to_be_bytes(), [0u8; 4]].concat();
            match net.a.send_frame(2, lane, Kind::Append, &frame) {
                Ok(()) => sent += 1,
                Err(Refusal::LaneFull) => full += 1,
                Err(other) => panic!("{other:?}"),
            }
        }
        net.exchange();
        server.serve(&mut net.b);
    }
    assert_eq!(
        net.a.send_frame(2, 7, Kind::Append, b"x"),
        Err(Refusal::Lanes)
    );
    assert_eq!(
        net.a.send_frame(2, 0, Kind::Get, b"x"),
        Ok(()),
        "a request kind may ride a lane"
    );
    sent += 1;
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        server.frames.len() as u32 == sent
    });
    assert_eq!(
        full, 0,
        "a core within its window never finds its lane full"
    );
    for lane in 0..2u32 {
        let order: Vec<(u32, u32)> = server
            .frames
            .iter()
            .filter(|(peer, which, frame)| *peer == 1 && *which == lane && frame.len() == 12)
            .map(|(_, _, frame)| {
                (
                    u32::from_be_bytes(frame[..4].try_into().unwrap()),
                    u32::from_be_bytes(frame[4..8].try_into().unwrap()),
                )
            })
            .collect();
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert_eq!(order, sorted, "lane {lane} kept its order");
        assert_eq!(order.len(), 320);
    }
}

/// Frames on a lane cross a path that loses 3% of its datagrams each way with its connections
/// coded (`Limits::fec_window`): each arrives once, whole and in its order; what the coding holds
/// is charged as it is held, and none of it is charged once the connection is gone.
#[test]
fn frames_on_a_lane_cross_a_lossy_path_coded_and_the_coding_is_charged() {
    let pair = Pair::new();
    let mut coded = limits();
    coded.lane_window = 64;
    coded.lanes_per_peer = 1;
    coded.fec_window = Some(128);
    // 2,000 frames of a kilobyte, a datagram each with the acknowledgements and the repairs, each
    // way, twice over for retransmissions and the handshake
    let mut net = connected_through::<Mantle, Mantle>(&pair, coded, 256 << 20, |now, a, b| {
        Net::lossy(now, a, b, 30_000, Duration::from_millis(20), 7, 16_000)
    });
    let mut server = Server::new();
    let (mut sent, mut charged) = (0u32, 0u64);
    for round in 0..250u32 {
        for index in 0..8u32 {
            let mut frame = [round.to_be_bytes(), index.to_be_bytes()].concat();
            frame.resize(1_000, u8::try_from(index).unwrap());
            // A full lane takes the frame once it says it has room again
            let mut tries = 0;
            loop {
                match net.a.send_frame(2, 0, Kind::Append, &frame) {
                    Ok(()) => break,
                    Err(Refusal::LaneFull) if tries < TURNS => {
                        net.until(TURNS, |net| {
                            server.serve(&mut net.b);
                            events(&mut net.a)
                                .iter()
                                .any(|event| matches!(event, Event::LaneRoom { .. }))
                        });
                        tries += 1;
                    }
                    Err(other) => panic!("frame {round}.{index}: {other:?}"),
                }
            }
            sent += 1;
        }
        net.exchange();
        server.serve(&mut net.b);
        charged = charged.max(net.a.stats().fec_charged);
    }
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        server.frames.len() as u32 == sent
    });
    let order: Vec<(u32, u32)> = server
        .frames
        .iter()
        .map(|(peer, lane, frame)| {
            assert_eq!((*peer, *lane, frame.len()), (1, 0, 1_000));
            let index = u32::from_be_bytes(frame[4..8].try_into().unwrap());
            assert!(frame[8..].iter().all(|byte| u32::from(*byte) == index));
            (u32::from_be_bytes(frame[..4].try_into().unwrap()), index)
        })
        .collect();
    let mut sorted = order.clone();
    sorted.sort_unstable();
    assert_eq!(order, sorted, "the lane kept its order");
    assert_eq!(order.len(), 2_000, "{sent} sent");
    assert_eq!(net.a.stats().fec_refused, 0);
    assert!(charged > 0, "the sender never coded on a path losing 3%");
    net.a.disconnect(net.now, 2);
    net.until(TURNS, |net| net.a.stats().connections == 0);
    assert_eq!(net.a.stats().fec_charged, 0);
}

/// A lane frame of a kind that carries its own CRC-32C is checked by it as it arrives
/// (`Classes::embedded_checksum`): the prefix's checksum covers only the bytes before the frame's
/// covered span, so each byte is summed once, and a frame whose covered bytes changed after they
/// were summed never reaches its owner: its lane stops there, and the stop is counted.
#[test]
fn a_frame_of_its_own_checksum_is_checked_by_it() {
    let pair = Pair::new();
    let mut net = connected::<Embedding, Embedding>(&pair, limits(), 256 << 20);
    let mut server = Server::new();
    let summed = |fill: u8| {
        let mut frame = vec![0u8; 8];
        frame.extend_from_slice(&[fill; 64]);
        let sum = crc32c::crc32c(&frame[8..]);
        frame[..4].copy_from_slice(&sum.to_le_bytes());
        frame
    };
    let good = summed(1);
    net.a.send_frame(2, 0, Kind::Append, &good).unwrap();
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        server.frames.len() == 1
    });
    let mut lying = summed(2);
    lying[40] ^= 1;
    net.a.send_frame(2, 0, Kind::Append, &lying).unwrap();
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        net.b.stats().lanes_refused == 1
    });
    assert_eq!(
        server.frames.len(),
        1,
        "the changed frame reached its owner"
    );
    assert_eq!(server.frames[0].2, good);
}

/// A lane's queue holds the core's window and no more.
#[test]
fn a_lane_refuses_a_frame_past_the_core_s_window() {
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.lane_window = 4;
    let mut net = connected::<Mantle, Mantle>(&pair, narrow, 256 << 20);
    let frame = vec![1u8; 200_000];
    let mut queued = 0;
    let refused = loop {
        match net.a.send_frame(2, 0, Kind::Append, &frame) {
            Ok(()) => queued += 1,
            Err(refusal) => break refusal,
        }
        assert!(queued < 100, "the lane never filled");
    };
    assert_eq!(refused, Refusal::LaneFull);
}

/// A lane that refused a frame for being full says when it has room again, once: an owner whose
/// lane carries many groups' frames waits for it instead of losing what found the lane full.
#[test]
fn a_full_lane_says_when_it_has_room_again() {
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.lane_window = 4;
    let mut net = connected::<Mantle, Mantle>(&pair, narrow, 256 << 20);
    let mut server = Server::new();
    let frame = vec![1u8; 200_000];
    let mut queued = 0;
    loop {
        match net.a.send_frame(2, 0, Kind::Append, &frame) {
            Ok(()) => queued += 1,
            Err(Refusal::LaneFull) => break,
            Err(other) => panic!("{other:?}"),
        }
        assert!(queued < 100, "the lane never filled");
    }
    // A second refusal before the lane has room says nothing more.
    assert_eq!(
        net.a.send_frame(2, 0, Kind::Append, &frame),
        Err(Refusal::LaneFull)
    );
    let mut rooms = Vec::new();
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        while let Some(event) = net.a.poll_event() {
            if let Event::LaneRoom { peer, lane, .. } = event {
                rooms.push((peer, lane));
            }
        }
        !rooms.is_empty()
    });
    assert_eq!(rooms, [(2, 0)]);
    assert_eq!(net.a.send_frame(2, 0, Kind::Append, &frame), Ok(()));
    // Every frame queued arrives.
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        server.frames.len() == queued + 1
    });
}

/// Admission (T9–T11) over real handshakes: a certificate that names no peer is charged to no
/// identity, and an identity past its bound replaces its own connection used longest ago.
#[test]
fn a_certificate_the_directory_does_not_know_is_refused_and_charged_to_no_one() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let a = pair.node::<Mantle>(
        1,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits(),
        64 << 20,
        now,
    );
    // Node 2 knows nobody.
    let b = pair.node::<Mantle>(2, Role::Node, Book::default(), limits(), 64 << 20, now);
    let mut net = Net::new(now, a, b);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let mut asker = Asker::new();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        let _ = events(&mut net.b);
        !asker.unreachable.is_empty() || !asker.closed.is_empty()
    });
    let stats = net.b.stats().admission;
    assert_eq!(
        (stats.identities, stats.admitted, stats.refused_identity),
        (0, 0, 1)
    );
}

#[test]
fn an_identity_past_its_bound_replaces_its_connection_used_least() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let mut one = limits();
    one.admission.per_identity = 1;
    let book = || pair.book(Role::Node, Role::Node);
    let first = pair.node::<Mantle>(1, Role::Node, book(), one, 64 << 20, now);
    let second = pair.node::<Mantle>(1, Role::Node, book(), one, 64 << 20, now);
    let server = pair.node::<Mantle>(2, Role::Node, book(), one, 64 << 20, now);
    let mut net = Net::new(now, first, server);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        let _ = events(&mut net.b);
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }))
    });
    // The first moves nothing for the server's quiet period (its serve period): it is idle.
    let quiet = net.now + one.serve_period;
    while net.now < quiet {
        net.exchange();
        let _ = events(&mut net.a);
        let _ = events(&mut net.b);
        net.advance_within(Duration::from_millis(250));
    }
    // The same identity again, from another endpoint at another address: it replaces the first.
    let Net {
        now,
        a: first,
        b: server,
        ..
    } = net;
    let mut net = Net::new(now, second, server);
    net.a_address = "127.0.0.1:5555".parse().unwrap();
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }))
    });
    let stats = net.b.stats().admission;
    assert_eq!(
        (stats.connections, stats.replaced, stats.admitted),
        (1, 1, 2)
    );
    drop(first);
}

/// focal 2026-10-09: an identity at its bound replaced whichever of its connections it used least,
/// closing connections whose exchanges were under way (64 callers of one principal replaced 27,765
/// connections in 30 s, a third of their writes ending unknown). A connection carrying an exchange
/// is never replaced: the newcomer is refused as busy and told so, and the exchange completes.
#[test]
fn a_connection_carrying_an_exchange_is_not_replaced_and_the_newcomer_is_told_it_is_busy() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let mut one = limits();
    one.admission.per_identity = 1;
    let book = || pair.book(Role::Node, Role::Node);
    let first = pair.node::<Mantle>(1, Role::Node, book(), one, 64 << 20, now);
    let second = pair.node::<Mantle>(1, Role::Node, book(), one, 64 << 20, now);
    let server = pair.node::<Mantle>(2, Role::Node, book(), one, 64 << 20, now);
    let mut net = Net::new(now, first, server);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        let _ = events(&mut net.b);
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. }))
    });
    // The first asks; the server holds the request unanswered past the quiet period.
    let progress = Progress::new(one.serve_period * 4).unwrap();
    let asked = net
        .a
        .open(net.now, 2, Kind::Get, &[1, 2, 3], None, progress)
        .unwrap();
    let mut held = None;
    net.until(TURNS, |net| {
        for event in events(&mut net.b) {
            if let Event::Request { exchange, .. } = event {
                held = Some(exchange);
            }
        }
        held.is_some()
    });
    let quiet = net.now + one.serve_period;
    while net.now < quiet {
        net.exchange();
        let _ = events(&mut net.a);
        let _ = events(&mut net.b);
        net.advance_within(Duration::from_millis(250));
    }
    // The same identity again, from another address: the first carries an exchange, so it stays,
    // and the newcomer is refused as busy.
    let Net {
        now,
        a: first,
        b: server,
        ..
    } = net;
    let mut net = Net::new(now, second, server);
    net.a_address = "127.0.0.1:5555".parse().unwrap();
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let mut asker = Asker::new();
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        let _ = events(&mut net.b);
        !asker.unreachable.is_empty() || !asker.closed.is_empty()
    });
    let told: Vec<_> = asker.unreachable.iter().chain(&asker.closed).collect();
    assert_eq!(told, vec![&(2, Some(Refusal::Busy))]);
    let stats = net.b.stats().admission;
    assert_eq!(
        (
            stats.connections,
            stats.replaced,
            stats.refused_busy,
            stats.serving
        ),
        (1, 0, 1, 1)
    );
    // The first's exchange is answered on the connection it was never taken from.
    let Net {
        now,
        a: second,
        b: server,
        ..
    } = net;
    let mut net = Net::new(now, first, server);
    let held = held.unwrap();
    net.b.reply(held, b"ok", None).unwrap();
    let mut replied = false;
    net.until(TURNS, |net| {
        let _ = events(&mut net.b);
        for event in events(&mut net.a) {
            if let Event::Reply { exchange, .. } = event
                && exchange == asked
            {
                replied = true;
                net.a.end(exchange);
            }
        }
        replied
    });
    drop(second);
}

/// One exchange the slow owner below asked: what of its body it wrote, what of its reply it read.
struct Slow {
    exchange: hyper_transport::ExchangeId,
    seed: u8,
    body: u64,
    written: u64,
    replied: bool,
    read: u64,
    done: bool,
    refused: Option<(Refusal, bool)>,
}

impl Slow {
    fn open(net: &mut Net<Node<Mantle>, Node<Mantle>>, kind: Kind, seed: u8, body: u64) -> Self {
        Self::open_waiting(net, (kind, seed, body), PERIOD)
    }
    /// An exchange whose asker gives its peer `period` to move it.
    fn open_waiting(
        net: &mut Net<Node<Mantle>, Node<Mantle>>,
        (kind, seed, body): (Kind, u8, u64),
        period: Duration,
    ) -> Self {
        let progress = hyper_transport::Progress::new(period).unwrap();
        let exchange = net
            .a
            .open(net.now, 2, kind, &[seed, 1, 2, 3], Some(body), progress)
            .unwrap();
        Self {
            exchange,
            seed,
            body,
            written: 0,
            replied: false,
            read: 0,
            done: false,
            refused: None,
        }
    }
    /// Writes as much of the body as the endpoint takes now.
    fn write(&mut self, node: &mut Node<Mantle>, piece: &mut [u8]) {
        while !self.done && self.written < self.body {
            let length = (self.body - self.written).min(piece.len() as u64) as usize;
            fill(u64::from(self.seed), self.written, &mut piece[..length]);
            match node.write_body(self.exchange, &piece[..length]) {
                Ok(0) | Err(_) => return,
                Ok(took) => self.written += took as u64,
            }
        }
    }
    /// Reads what of the reply has arrived; ends the exchange once it is whole.
    fn read(&mut self, node: &mut Node<Mantle>) {
        if self.done || !self.replied {
            return;
        }
        while self.read < self.body {
            let mut into = node.reserve(Class::Request, PIECE as u64).unwrap();
            let got = node.read_body(self.exchange, &mut into);
            node.release(into);
            match got {
                Ok(0) | Err(_) => break,
                Ok(got) => self.read += got as u64,
            }
        }
        if self.read == self.body && node.body_complete(self.exchange) && self.written == self.body
        {
            node.end(self.exchange);
            self.done = true;
        }
    }
}

/// Strict priority where credit is taken (T15), with an owner that is slow to write: requests
/// opened behind a bulk body in flight, on a connection whose window cannot grow past what they
/// need, take the credit before the bulk body takes any, although the owner writes the bulk body
/// first at every turn and reaches the requests only every eighth turn or once 100 ms have passed;
/// and none of the exchanges is refused as stalled while the peer lives. Seen first in hyper-tokio's
/// first harness, where seven requests sat at no byte written for a period while an 8 MiB bulk
/// body completed. The earlier rule counted a request as waiting for credit only once its owner had
/// been refused a write, so the bulk body took the window's credit first.
#[test]
fn requests_behind_a_bulk_body_take_credit_first_from_a_slow_owner() {
    const REQUESTS: u8 = 7;
    /// How late the owner may be in reaching the requests, well inside the 2 s period.
    const LATE: Duration = Duration::from_millis(100);
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.window_ceiling = 32 << 10;
    let mut net = connected::<Mantle, Mantle>(&pair, narrow, 1 << 30);
    let mut server = Server::new();
    let mut piece = vec![0u8; PIECE];
    let mut bulk = Slow::open(&mut net, Kind::Snapshot, 100, 8 << 20);
    // The bulk body is in flight before the requests are asked.
    while bulk.written < 256 << 10 {
        bulk.write(&mut net.a, &mut piece);
        net.exchange();
        server.serve(&mut net.b);
        if !net.exchange() {
            net.advance();
        }
    }
    let mut requests: Vec<Slow> = (0..REQUESTS)
        .map(|seed| Slow::open(&mut net, Kind::Put, seed, 64 << 10))
        .collect();
    let opened_at = bulk.written;
    // What the bulk body took before any request's body took a byte.
    let mut bulk_first = None;
    let mut visited = net.now;
    for turn in 0..1_000_000u64 {
        // The owner writes bulk first at every turn.
        bulk.write(&mut net.a, &mut piece);
        if turn % 8 == 0 || net.now - visited >= LATE {
            visited = net.now;
            for request in &mut requests {
                request.write(&mut net.a, &mut piece);
            }
        }
        if bulk_first.is_none() && requests.iter().any(|request| request.written > 0) {
            bulk_first = Some(bulk.written - opened_at);
        }
        net.exchange();
        server.serve(&mut net.b);
        if !net.exchange() {
            net.advance_within(LATE);
        }
        while let Some(event) = net.a.poll_event() {
            match event {
                Event::Reply { exchange, .. } => {
                    for slow in requests.iter_mut().chain([&mut bulk]) {
                        slow.replied |= slow.exchange == exchange;
                    }
                }
                Event::Refused {
                    exchange,
                    refusal,
                    by_peer,
                } => {
                    for slow in requests.iter_mut().chain([&mut bulk]) {
                        if slow.exchange == exchange {
                            slow.refused = Some((refusal, by_peer));
                            slow.done = true;
                        }
                    }
                }
                _ => {}
            }
        }
        for request in &mut requests {
            request.read(&mut net.a);
        }
        bulk.read(&mut net.a);
        if bulk.done && requests.iter().all(|request| request.done) {
            break;
        }
    }
    for request in requests.iter().chain([&bulk]) {
        assert_eq!(
            request.refused, None,
            "refused; the server saw {:?}",
            server.refused
        );
        assert_eq!(request.read, request.body);
    }
    assert!(server.refused.is_empty(), "{:?}", server.refused);
    assert_eq!(
        bulk_first,
        Some(0),
        "the bulk body took credit before the requests"
    );
}

/// A period in which an exchange's own owner offered nothing, while the peer would take it, is
/// this side's doing and no evidence against the peer: the exchange is not refused as stalled by
/// its own side. Here the owner writes a bulk body only three periods after opening it, and the
/// peer, holding bulk bodies unread meanwhile, does not judge it either.
#[test]
fn an_owner_late_to_write_is_not_refused_by_its_own_side() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let mut server = Server::new();
    server.hold_bulk = true;
    let mut piece = vec![0u8; PIECE];
    let mut bulk = Slow::open(&mut net, Kind::Snapshot, 9, 256 << 10);
    let opened = net.now;
    let mut refused = None;
    let mut turns = 0u64;
    while !bulk.done {
        turns += 1;
        assert!(turns < 1_000_000, "the exchange never ended");
        if net.now - opened >= PERIOD * 3 {
            server.hold_bulk = false;
            bulk.write(&mut net.a, &mut piece);
        }
        net.exchange();
        server.serve(&mut net.b);
        if !net.exchange() {
            net.advance_within(Duration::from_millis(100));
        }
        while let Some(event) = net.a.poll_event() {
            match event {
                Event::Reply { .. } => bulk.replied = true,
                Event::Refused {
                    refusal, by_peer, ..
                } => {
                    refused = Some((refusal, by_peer));
                    bulk.done = true;
                }
                _ => {}
            }
        }
        bulk.read(&mut net.a);
    }
    assert_eq!(refused, None, "the server saw {:?}", server.refused);
    assert_eq!(bulk.read, bulk.body);
}

/// An owner that reads a body as it arrives, each read wanting more than had come, and then holds
/// the rest unread for three periods while its peer fills the window, as mantle's node holds a
/// PutObject's body while the chunks it carries go durable: the window the owner holds is this
/// side's doing, so its side does not refuse the exchange as stalled (docs/transport.md §4al). The
/// asker gives it eight periods, as a client waiting for its object does; one whose own period is
/// shorter than the hold ends the exchange itself, as unread (focal's audit F38).
#[test]
fn an_owner_that_reads_then_holds_a_body_is_not_refused_by_its_own_side() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let mut server = Server::new();
    let mut piece = vec![0u8; PIECE];
    let mut bulk = Slow::open_waiting(&mut net, (Kind::Snapshot, 9, 8 << 20), PERIOD * 8);
    let mut held_at = None;
    let mut refused = None;
    let mut turns = 0u64;
    while !bulk.done {
        turns += 1;
        assert!(turns < 1_000_000, "the exchange never ended");
        bulk.write(&mut net.a, &mut piece);
        if held_at.is_none() && bulk.written >= 1 << 20 {
            server.hold_bulk = true;
            held_at = Some(net.now);
        }
        if held_at.is_some_and(|at| net.now - at >= PERIOD * 3) {
            server.hold_bulk = false;
        }
        net.exchange();
        server.serve(&mut net.b);
        if !net.exchange() {
            net.advance_within(Duration::from_millis(100));
        }
        while let Some(event) = net.a.poll_event() {
            match event {
                Event::Reply { .. } => bulk.replied = true,
                Event::Refused {
                    refusal, by_peer, ..
                } => {
                    refused = Some((refusal, by_peer));
                    bulk.done = true;
                }
                _ => {}
            }
        }
        bulk.read(&mut net.a);
    }
    assert!(held_at.is_some(), "the server never held the body");
    assert_eq!(refused, None, "the server saw {:?}", server.refused);
    assert!(server.refused.is_empty(), "{:?}", server.refused);
    assert_eq!(bulk.read, bulk.body);
}

/// A peer that leaves single small datagrams unread across many receive chunks: each of sixteen
/// bulk requests, whose bodies the receiver holds unread, is followed by enough answered requests
/// of 1,300-byte bodies to fill the rest of a chunk, so each chunk is pinned by one small datagram. The receiver holds
/// no more chunks than its bound, each charged to its budget, and copies the datagrams past it into
/// buffers of their own instead of growing; everything completes once the bodies are read.
#[test]
fn unread_datagrams_pin_no_more_receive_chunks_than_the_bound() {
    const CHUNKS: usize = 3;
    let pair = Pair::new();
    let mut tight = limits();
    tight.receive_chunks = CHUNKS;
    tight.streams_per_connection = 32;
    let mut net = connected::<Mantle, Mantle>(&pair, tight, 1 << 30);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    server.hold_bulk = true;
    for held in 0..16u8 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Snapshot, Class::Bulk),
                held,
                Some(600),
                Duration::from_secs(60),
            )
            .unwrap();
        for filler in 0..48u8 {
            let at = asker
                .ask(
                    &mut net.a,
                    net.now,
                    2,
                    (Kind::Put, Class::Request),
                    100 + filler,
                    Some(1_300),
                    PERIOD,
                )
                .unwrap();
            net.until(TURNS, |net| {
                asker.drive(&mut net.a);
                server.serve(&mut net.b);
                asker.drive(&mut net.a);
                asker.asked[at].done
            });
            assert!(
                net.b.stats().receive_chunks <= CHUNKS,
                "the pool grew past its bound"
            );
        }
    }
    let stats = net.b.stats();
    assert_eq!(stats.receive_chunks, CHUNKS);
    assert!(
        stats.receive_copied > 0,
        "past the bound, datagrams were copied: {stats:?}"
    );
    // Released, the held bodies are read and everything completes.
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Vote, Class::Control),
            RELEASE,
            None,
            PERIOD,
        )
        .unwrap();
    run(&mut net, &mut asker, &mut server);
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == asked.body)
    );
    assert!(net.b.stats().receive_chunks <= CHUNKS);
}

/// A body blocked by its stream's own window, not by the connection's credit, hears no
/// `Writable` until QUIC says the stream can take more. Before, the endpoint judged writability by
/// the connection's credit alone, so every write the stream refused queued a `Writable` at once: an
/// owner that answers events before reading its socket (hyper-tokio's driver hands out a queued
/// event without a system call) spun on them, never read the peer's window update, and an 8 MiB
/// bulk body stalled for good (seen once in a gate run of hyper-tokio's end-to-end exchanges).
#[test]
fn a_body_blocked_by_its_stream_window_hears_no_writable_until_quic_says_so() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let mut server = Server::new();
    let mut piece = vec![0u8; PIECE];
    // The peer reads as the body arrives until the connection's window has grown past one
    // stream's (`stream_window_ceiling`, about 2.3 MB), then stops reading: the body is held back
    // by its stream's window while the connection still has credit.
    let mut bulk = Slow::open(&mut net, Kind::Snapshot, 7, 512 << 20);
    let mut blocked = false;
    for _ in 0..100_000 {
        server.hold_bulk = bulk.written > 32 << 20;
        let before = bulk.written;
        bulk.write(&mut net.a, &mut piece);
        let credit = net
            .a
            .credit(2, Class::Bulk)
            .is_some_and(|credit| credit > 0);
        if server.hold_bulk && bulk.written == before && credit {
            blocked = true;
            break;
        }
        net.exchange();
        server.serve(&mut net.b);
        while net.a.poll_event().is_some() {}
        if !net.exchange() {
            net.advance();
        }
    }
    assert!(blocked, "the stream's window never held the body back");
    // Nothing has moved on the network since the refused write: no Writable may be queued for it.
    while let Some(event) = net.a.poll_event() {
        assert!(
            !matches!(event, Event::Writable { exchange } if exchange == bulk.exchange),
            "a Writable for a body its stream still refuses"
        );
    }
}

/// A reply of `reply` bytes that node 1 asked for and does not read: node 2 writes the body until
/// no credit is left or all of it is written. Says the net, both sides' exchange, and the bytes
/// node 2's owner wrote.
fn reply_unread(
    reply: u64,
) -> (
    Net<Node<Mantle>, Node<Mantle>>,
    hyper_transport::ExchangeId,
    hyper_transport::ExchangeId,
    u64,
) {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let progress = hyper_transport::Progress::new(PERIOD).unwrap();
    let asked = net
        .a
        .open(net.now, 2, Kind::Get, &[7, 1, 2, 3], None, progress)
        .unwrap();
    let mut served = None;
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Request { exchange, .. } = event {
                served = Some(exchange);
            }
        }
        served.is_some()
    });
    let served = served.expect("the request arrived");
    net.b.reply(served, b"ok", Some(reply)).unwrap();
    let mut piece = vec![0u8; PIECE];
    let mut written = 0u64;
    for _ in 0..TURNS {
        let before = written;
        while written < reply {
            let length = (reply - written).min(PIECE as u64) as usize;
            fill(7, written, &mut piece[..length]);
            match net.b.write_body(served, &piece[..length]).unwrap() {
                0 => break,
                took => written += took as u64,
            }
        }
        let moved = net.exchange();
        while net.a.poll_event().is_some() {}
        while net.b.poll_event().is_some() {}
        if written == reply || (written == before && !moved) {
            break;
        }
    }
    (net, asked, served, written)
}

/// The owner wrote its reply's last byte with the last of the credit, so the trailer the endpoint
/// adds could not go, and ended the exchange: the peer still reads the whole reply, checksum and
/// all. An end that reset the stream refused the peer a message written whole (windows-11-arm,
/// e2e `every exchange done`: `refused: Some((Closed, true))` at 46,154 of 65,536 bytes read).
#[test]
fn a_reply_ended_before_its_trailer_left_still_reaches_the_peer_whole() {
    // How much an unread reply takes before the credit runs out.
    let (_, _, _, room) = reply_unread(REQUEST_BOUND / 2);
    let (mut net, asked, served, written) = reply_unread(room);
    assert_eq!(written, room, "the whole body was written");
    assert_eq!(
        net.b.credit(1, Class::Request),
        Some(0),
        "no credit is left for the trailer"
    );
    net.b.end(served);
    let mut read = 0u64;
    let mut whole = false;
    net.until(TURNS, |net| {
        while let Some(event) = net.a.poll_event() {
            assert!(
                !matches!(event, Event::Refused { exchange, .. } if exchange == asked),
                "the reply was refused: {event:?}"
            );
        }
        loop {
            let mut into = net.a.reserve(Class::Request, PIECE as u64).unwrap();
            let got = net.a.read_body(asked, &mut into).unwrap();
            for (at, byte) in into.bytes().iter().enumerate() {
                assert_eq!(*byte, pattern(7, read + at as u64), "a reply byte");
            }
            net.a.release(into);
            read += got as u64;
            if got == 0 {
                break;
            }
        }
        if read == room && !whole {
            let mut empty = hyper_transport::Reservation::default();
            let _ = net.a.read_body(asked, &mut empty);
            whole = net.a.body_complete(asked);
        }
        whole
    });
    assert_eq!((read, whole), (room, true), "the reply arrived whole");
    net.a.end(asked);
    net.exchange();
    assert!(
        net.b.credit(1, Class::Request).is_some(),
        "node 2 is still connected"
    );
}

/// A server owner whose replies' bodies come from a source that gives it a piece every `step`:
/// it writes what it has as credit takes it, to the exchanges in the order their requests came,
/// so its bodies arrive at the source's rate, not the path's. A reply whose seed is in `withheld`
/// declares its body and is never sent a byte of it.
struct Paced {
    step: Duration,
    next: Instant,
    /// What the source has given and what of it was written.
    given: u64,
    written: u64,
    /// The exchange, its seed, its reply body's length and what of it was written.
    served: Vec<(hyper_transport::ExchangeId, u8, u64, u64)>,
    withheld: Vec<u8>,
    piece: Vec<u8>,
}

impl Paced {
    fn new(step: Duration, now: Instant) -> Self {
        Self {
            step,
            next: now,
            given: 0,
            written: 0,
            served: Vec::new(),
            withheld: Vec::new(),
            piece: vec![0; PIECE],
        }
    }
    /// Answers every request with a body of `reply(seed)` bytes, takes a piece from the source if
    /// its step has come, and writes what it has.
    fn serve(&mut self, node: &mut Node<Mantle>, now: Instant, reply: impl Fn(u8) -> u64) {
        while let Some(event) = node.poll_event() {
            if let Event::Request { exchange, .. } = event {
                let head = node.head(exchange).unwrap().to_vec();
                let mut answer = b"ok:".to_vec();
                answer.extend_from_slice(&head);
                let body = reply(head[0]);
                node.reply(exchange, &answer, Some(body)).unwrap();
                self.served.push((exchange, head[0], body, 0));
            }
        }
        while now >= self.next {
            self.given += PIECE as u64;
            self.next += self.step;
        }
        for (exchange, seed, body, written) in &mut self.served {
            if self.withheld.contains(seed) || *written == *body {
                continue;
            }
            while *written < *body && self.written < self.given {
                let length = (*body - *written).min(self.given - self.written) as usize;
                let length = length.min(PIECE);
                fill(u64::from(*seed), *written, &mut self.piece[..length]);
                let took = node.write_body(*exchange, &self.piece[..length]).unwrap();
                *written += took as u64;
                self.written += took as u64;
                if took < length {
                    return;
                }
            }
            if *written == *body {
                node.end(*exchange);
            } else {
                return;
            }
        }
    }
}

/// Runs node 1's asker against node 2's paced server until every exchange is done.
fn run_paced(
    net: &mut Net<Node<Mantle>, Node<Mantle>>,
    asker: &mut Asker,
    paced: &mut Paced,
    reply: impl Fn(u8) -> u64,
) {
    for _ in 0..1_000_000 {
        asker.drive(&mut net.a);
        paced.serve(&mut net.b, net.now, &reply);
        net.exchange();
        asker.drive(&mut net.a);
        if asker.finished() {
            return;
        }
        if !net.exchange() {
            net.advance_within(paced.step);
        }
    }
    panic!("the exchanges never ended");
}

/// A reply body its owner writes slower than the path would carry it is not refused while it
/// arrives: here 2 MiB at 64 KiB every 250 ms, four periods, each bringing half a megabyte. The
/// answering wait gave a body only its residency at two datagrams a round trip of the path, and at
/// least a period: on a path whose round trip is microseconds that is one period, so a body that
/// took longer was refused at the first judgement that found it unfinished, however much arrived
/// (ubuntu-24.04 at ac10f6f, windows-11-arm at 35d35d8: an 8 MiB bulk reply refused as stalled at
/// 5.6 and 5.5 MB read, its sender CPU-bound on a loaded runner).
#[test]
fn a_reply_written_slower_than_the_path_carries_is_not_refused_while_it_arrives() {
    const BODY: u64 = 2 << 20;
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let mut asker = Asker::new();
    let mut paced = Paced::new(Duration::from_millis(250), net.now);
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Snapshot, Class::Bulk),
            3,
            None,
            PERIOD,
        )
        .unwrap();
    let began = net.now;
    run_paced(&mut net, &mut asker, &mut paced, |_| BODY);
    let asked = &asker.asked[0];
    assert_eq!(asked.refused, None, "{asked:?}");
    assert_eq!(asked.read, BODY);
    assert!(net.now - began > PERIOD * 3, "the body took four periods");
}

/// A reply queued behind the peer's other replies is not refused while the connection carries
/// them: sixteen 128 KiB replies, their heads at once and their bodies one after another at 64 KiB
/// every 250 ms, so the last body begins 7.5 s after its head. Reproduced on macOS with three
/// loaded runs at once under background QoS: a reply refused with none of its 65,536 bytes read
/// while the connection received 464 KB in its period.
#[test]
fn a_reply_queued_behind_the_peers_others_is_not_refused_while_they_arrive() {
    const REQUESTS: u8 = 16;
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let mut asker = Asker::new();
    let mut paced = Paced::new(Duration::from_millis(250), net.now);
    for seed in 0..REQUESTS {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                None,
                PERIOD,
            )
            .unwrap();
    }
    run_paced(&mut net, &mut asker, &mut paced, |_| 2 * PIECE as u64);
    for asked in &asker.asked {
        assert_eq!(asked.refused, None, "{asked:?}");
        assert_eq!(asked.read, 2 * PIECE as u64);
    }
}

/// A peer that answers with a head, declares a body and never sends it, while it keeps the
/// connection busy with the replies to the requests that follow, is still given up: once the
/// connection has delivered everything the peer owed, the withheld body has a period more, and no
/// longer, though every period brings a quarter of a megabyte.
#[test]
fn a_body_the_peer_withholds_while_it_sends_others_is_given_up() {
    const OTHERS: usize = 12;
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 1 << 30);
    let mut asker = Asker::new();
    let mut paced = Paced::new(Duration::from_millis(250), net.now);
    paced.withheld.push(0);
    let reply = |seed: u8| {
        if seed == 0 {
            PIECE as u64
        } else {
            4 * PIECE as u64
        }
    };
    let ask = |asker: &mut Asker, net: &mut Net<Node<Mantle>, Node<Mantle>>, seed: u8| {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                None,
                PERIOD,
            )
            .unwrap();
    };
    ask(&mut asker, &mut net, 0);
    ask(&mut asker, &mut net, 1);
    let began = net.now;
    let mut given_up = None;
    for _ in 0..1_000_000 {
        asker.drive(&mut net.a);
        paced.serve(&mut net.b, net.now, reply);
        net.exchange();
        asker.drive(&mut net.a);
        if given_up.is_none() && asker.asked[0].done {
            given_up = Some(net.now - began);
        }
        // A request follows each reply, so the connection is never idle.
        let outstanding = asker.asked[1..].iter().filter(|asked| !asked.done).count();
        if outstanding == 0 && asker.asked.len() <= OTHERS {
            let seed = asker.asked.len() as u8;
            ask(&mut asker, &mut net, seed);
        }
        if asker.finished() {
            break;
        }
        if !net.exchange() {
            net.advance_within(paced.step);
        }
    }
    assert_eq!(asker.asked[0].refused, Some((Refusal::Stalled, false)));
    assert_eq!(asker.asked[0].read, 0);
    for asked in &asker.asked[1..] {
        assert_eq!(asked.refused, None, "{asked:?}");
        assert_eq!(asked.read, 4 * PIECE as u64);
    }
    // Owed at first: the withheld 64 KiB and the first reply's 256 KiB, which with the second
    // reply's are delivered within the first period; the second period, which began with them
    // delivered, ends the exchange, while replies arrive until 12 s.
    let given_up = given_up.unwrap();
    assert!(
        given_up > PERIOD * 2 && given_up < PERIOD * 3,
        "given up after {given_up:?}"
    );
    assert!(
        net.now - began > PERIOD * 5,
        "the others kept the connection busy"
    );
}

/// The frames on the queue of `node`.
fn frames_waiting(net: &Net<Node<Mantle>, Node<Mantle>>) -> usize {
    net.b.stats().events
}

/// An owner that polls nothing is held a lane's window of its frames and no more: the rest wait
/// in QUIC, whose flow control holds the sender, and each frame polled lets one more be read.
#[test]
fn a_lane_holds_an_owner_that_polls_nothing_to_its_window() {
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.lane_window = 8;
    let mut net = connected::<Mantle, Mantle>(&pair, narrow, 256 << 20);
    let mut sent = 0u32;
    while sent < 100 {
        match net.a.send_frame(2, 0, Kind::Append, &sent.to_be_bytes()) {
            Ok(()) => sent += 1,
            Err(Refusal::LaneFull) => {
                net.exchange();
            }
            Err(other) => panic!("{other:?}"),
        }
        assert!(frames_waiting(&net) <= narrow.lane_window);
    }
    net.exchange();
    assert_eq!(
        frames_waiting(&net),
        narrow.lane_window,
        "the lane's window and no more"
    );
    let mut order = Vec::new();
    while let Some(event) = net.b.poll_event() {
        let Event::Frame { frame, .. } = event else {
            panic!("{event:?}")
        };
        order.push(u32::from_be_bytes(frame.bytes().try_into().unwrap()));
        net.b.release(frame);
        let left = 100 - order.len();
        assert_eq!(
            frames_waiting(&net),
            narrow.lane_window.min(left),
            "the poll gave its seat to the next frame"
        );
        net.exchange();
    }
    assert_eq!(order, (0..100).collect::<Vec<_>>(), "in order");
}

/// A peer's frames wait against the peer whatever connection they came on: back on a new one, it
/// has its lanes read only as the owner polls what the old one left.
#[test]
fn a_peer_is_held_to_its_lanes_windows_across_its_connections() {
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.lane_window = 4;
    narrow.lanes_per_peer = 2;
    let mut net = connected::<Mantle, Mantle>(&pair, narrow, 256 << 20);
    let address = net.b_address;
    for index in 0..8u32 {
        net.a
            .send_frame(2, index % 2, Kind::Append, &index.to_be_bytes())
            .unwrap();
    }
    net.exchange();
    let seats = 2 * narrow.lane_window;
    assert_eq!(frames_waiting(&net), seats, "both lanes at their windows");
    net.a.disconnect(net.now, 2);
    net.exchange();
    net.a.connect(net.now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { epoch: 2, .. }))
    });
    for index in 8..12u32 {
        net.a
            .send_frame(2, 0, Kind::Append, &index.to_be_bytes())
            .unwrap();
    }
    net.exchange();
    // The old connection's frames and the peer's one lifecycle event, its new connection.
    assert_eq!(frames_waiting(&net), seats + 1, "the new lane is not read");
    let Event::Frame { epoch, lane: 0, frame, .. } = net.b.poll_event().unwrap() else {
        panic!("the first to wait is the old connection's first frame")
    };
    assert_eq!(epoch, 1, "queued frames retain their origin after reconnect");
    net.b.release(frame);
    assert_eq!(frames_waiting(&net), seats + 1, "one seat, one frame read");
    let mut order = Vec::new();
    while let Some(event) = net.b.poll_event() {
        match event {
            Event::Frame { epoch, frame, .. } => {
                let index = u32::from_be_bytes(frame.bytes().try_into().unwrap());
                assert_eq!(epoch, if index < 8 { 1 } else { 2 });
                order.push(index);
                net.b.release(frame);
            }
            Event::Connected { peer: 1, epoch, .. } => assert_eq!(epoch, 2),
            other => panic!("{other:?}"),
        }
        assert!(frames_waiting(&net) <= seats + 1);
        net.exchange();
    }
    let new: Vec<u32> = order.iter().copied().filter(|index| *index >= 8).collect();
    assert_eq!(
        new,
        vec![8, 9, 10, 11],
        "the new connection's frames, in order"
    );
    assert_eq!(order.len(), 11);
}

/// A request names the connection it came on (`Event::Request`'s `epoch`): one identity may hold
/// more than one connection to this side at once, up to its admission bound, and what an owner keeps
/// for each connection — focal's greeting, the profile it negotiated — is found by it. Asked on the
/// first connection, then on the one after a reconnect: each request carries its own epoch.
#[test]
fn a_request_names_the_connection_it_came_on() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let address = net.b_address;
    let progress = hyper_transport::Progress::new(PERIOD).unwrap();
    let mut epochs = Vec::new();
    for round in 1..=2u64 {
        if round == 2 {
            net.a.disconnect(net.now, 2);
            net.exchange();
            net.a.connect(net.now, 2, address).unwrap();
            net.until(TURNS, |net| {
                events(&mut net.a)
                    .iter()
                    .any(|event| matches!(event, Event::Connected { epoch: 2, .. }))
            });
        }
        net.a
            .open(net.now, 2, Kind::Get, b"asked", None, progress)
            .unwrap();
        net.until(TURNS, |net| {
            for event in events(&mut net.b) {
                if let Event::Request { epoch, .. } = event {
                    epochs.push(epoch);
                }
            }
            epochs.len() as u64 == round
        });
    }
    assert_eq!(epochs, vec![1, 2]);
    // Only the current connection's end is an event; whether an older one is still up is asked.
    assert!(!net.b.connection_live(1, 1), "the first connection went");
    assert!(net.b.connection_live(1, 2), "the second is up");
    assert!(!net.b.connection_live(1, 3), "no third");
    let mut material = [0; 32];
    assert!(net.b.export_keying_material_at(1, 1, b"origin", b"", &mut material).is_err());
    assert!(net.b.export_keying_material_at(1, 3, b"origin", b"", &mut material).is_err());
    net.b.export_keying_material_at(1, 2, b"origin", b"", &mut material).unwrap();
    let mut current = [0; 32];
    assert_eq!(net.b.export_keying_material(1, b"origin", b"", &mut current).unwrap(), 2);
    assert!(material == current, "exact origin and current select the same live TLS session");
}

/// An owner that polls nothing holds each exchange's slot with its events: the peer's exchanges
/// past the table are refused, typed, and no more events wait than its slots hold.
#[test]
fn exchanges_wait_in_their_table_for_an_owner_that_polls_nothing() {
    let pair = Pair::new();
    let mut tight = limits();
    tight.exchanges = 4;
    let mut net = connected::<Mantle, Mantle>(&pair, tight, 256 << 20);
    let mut asker = Asker::new();
    for round in 0..10u8 {
        while asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                round,
                None,
                PERIOD,
            )
            .is_ok()
        {}
        net.until(TURNS, |net| {
            asker.drive(&mut net.a);
            assert!(net.b.stats().events <= tight.event_bound());
            asker.asked.iter().all(|asked| asked.done)
        });
    }
    // Each slot holds the request it served and the refusal it ended in.
    assert_eq!(net.b.stats().events, 2 * tight.exchanges);
    assert_eq!(net.b.stats().exchanges, 0, "none is open");
    assert!(
        asker
            .asked
            .iter()
            .any(|asked| asked.refused == Some((Refusal::Exchanges, true))),
        "past the table the peer refused"
    );
    // The requests and refusals the owner now polls are of exchanges long gone.
    assert_eq!(events(&mut net.b).len(), 2 * tight.exchanges);
    let mut server = Server::new();
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            99,
            None,
            PERIOD,
        )
        .unwrap();
    run(&mut net, &mut asker, &mut server);
    assert_eq!(
        asker.asked.last().unwrap().refused,
        None,
        "served once polled"
    );
}

/// An owner that reads a body without polling holds one `BodyReady` of it, however often more
/// arrives: a later one says nothing the waiting one does not.
#[test]
fn an_owner_reading_without_polling_holds_one_body_ready() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let body = 4 << 20;
    let mut asker = Asker::new();
    asker
        .ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Put, Class::Request),
            1,
            Some(body),
            PERIOD,
        )
        .unwrap();
    let mut served = None;
    net.until(TURNS, |net| {
        asker.drive(&mut net.a);
        served = events(&mut net.b)
            .into_iter()
            .find_map(|event| match event {
                Event::Request { exchange, .. } => Some(exchange),
                _ => None,
            });
        served.is_some()
    });
    let exchange = served.unwrap();
    let mut read = 0u64;
    for _ in 0..TURNS {
        // Everything that has arrived, read without polling.
        loop {
            let mut into = net.b.reserve(Class::Request, PIECE as u64).unwrap();
            let got = net.b.read_body(exchange, &mut into).unwrap() as u64;
            net.b.release(into);
            read += got;
            if got == 0 {
                break;
            }
        }
        assert!(net.b.stats().events <= 1, "one BodyReady waits");
        if net.b.body_complete(exchange) {
            break;
        }
        asker.drive(&mut net.a);
        if !net.exchange() {
            net.advance();
        }
    }
    assert_eq!(read, body);
    assert!(matches!(
        events(&mut net.b)[..],
        [Event::BodyReady { exchange: waiting }] if waiting == exchange
    ));
}

/// A peer that goes and comes back while the owner polls nothing waits as one event: its latest
/// state, with its epoch.
#[test]
fn a_peers_lifecycle_waits_as_its_latest_state() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let address = net.b_address;
    for epoch in 2..=6u64 {
        net.a.disconnect(net.now, 2);
        net.exchange();
        net.a.connect(net.now, 2, address).unwrap();
        net.until(TURNS, |net| {
            events(&mut net.a)
                .iter()
                .any(|event| matches!(event, Event::Connected { epoch: e, .. } if *e == epoch))
        });
    }
    let waiting = events(&mut net.b);
    assert!(
        matches!(
            waiting[..],
            [Event::Connected {
                peer: 1,
                epoch: 6,
                ..
            }]
        ),
        "{waiting:?}"
    );
    net.a.disconnect(net.now, 2);
    net.exchange();
    assert!(
        matches!(
            events(&mut net.b)[..],
            [Event::Closed {
                peer: 1,
                epoch: 6,
                refusal: None
            }]
        ),
        "a change after the poll waits again"
    );
}

/// A peer table whose every entry is held by events the owner has not polled takes no new peer:
/// its connection is refused before it is charged, and taken once the owner polls.
#[test]
fn a_peer_table_held_by_unpolled_events_refuses_a_new_peer() {
    let pair = Pair::new();
    let third = pair.pki.issue(&name(3));
    let mut small = limits();
    small.admission.identities = 1;
    small.admission.connections = 1;
    let book = || {
        let mut book = pair.book(Role::Node, Role::Node);
        book.add(&third.0, 3, Role::Node);
        book
    };
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let a = pair.node::<Mantle>(1, Role::Node, book(), small, 256 << 20, now);
    let b = pair.node::<Mantle>(2, Role::Node, book(), small, 256 << 20, now);
    let mut net = Net::new(now, a, b);
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.a)
            .iter()
            .any(|event| matches!(event, Event::Connected { peer: 2, .. }))
    });
    net.a.disconnect(net.now, 2);
    net.exchange();
    // Peer 3 dials in from where peer 1 was, while peer 1's lifecycle waits for b's owner.
    let config = hyper_transport::Config {
        tls: hyper_transport::tls::Tls::mutual(
            &credentials(&pair.pki.root, &third.0, &third.1),
            true,
        )
        .unwrap(),
        role: Role::Node,
        limits: small,
        congestion: Default::default(),
    };
    net.a = Node::<Mantle>::new(
        config,
        hyper_transport::Fixed::new(256 << 20, 64),
        book(),
        net.now,
    )
    .unwrap();
    let admitted = net.b.stats().admission.admitted;
    net.a.connect(net.now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.a).iter().any(|event| {
            matches!(
                event,
                Event::Closed { peer: 2, .. } | Event::Unreachable { peer: 2, .. }
            )
        })
    });
    assert_eq!(
        net.b.stats().admission.admitted,
        admitted,
        "refused, not charged"
    );
    assert_eq!(net.b.connection_stats(3).map(|_| ()), None);
    assert!(
        matches!(
            events(&mut net.b)[..],
            [Event::Closed {
                peer: 1,
                epoch: 1,
                refusal: None
            }]
        ),
        "only peer 1's state waited"
    );
    net.a.connect(net.now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.b)
            .iter()
            .any(|event| matches!(event, Event::Connected { peer: 3, .. }))
    });
}

/// Runs the network until node 1 holds `held` connections (`Stats::connections`: a dial or a
/// connection that ended is let go once its lifecycle event is queued), polling node 1's events as
/// they come; returns them.
fn told_until_a_holds(
    net: &mut Net<Node<Mantle>, Node<Mantle>>,
    held: usize,
) -> Vec<Event<Mantle>> {
    let mut told = Vec::new();
    net.until(TURNS, |net| {
        told.extend(events(&mut net.a));
        net.a.stats().connections == held
    });
    told
}

/// Node 1 and node 2, both nodes, on the zero path, neither dialed.
fn apart(pair: &Pair) -> Net<Node<Mantle>, Node<Mantle>> {
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let node = |which| {
        pair.node::<Mantle>(
            which,
            Role::Node,
            pair.book(Role::Node, Role::Node),
            limits(),
            256 << 20,
            now,
        )
    };
    Net::new(now, node(1), node(2))
}

/// An address node 1's dial hears nothing from: the network carries node 1's datagrams to node 2
/// wherever they are addressed, node 2 answers from its own address, and a client discards
/// what comes from an address it did not dial (RFC 9000 §9).
fn elsewhere() -> std::net::SocketAddr {
    "127.0.0.1:4435".parse().unwrap()
}

/// Every dial the owner starts ends in a lifecycle event it is told, though the dial ends in the
/// state the owner polled last (found by mantle on Windows CI, 2026-10-20). Cut off from its peer
/// for longer than two dials, a node was told its connection closed, its first redial unreachable,
/// and nothing of its second, which ended in the state the owner had polled from the first; mantle's
/// node dials again on what it is told, so it never dialed again and the peer stayed unreachable
/// after the path healed (docs/transport.md §4y). One `Unreachable` waiting unpolled stands for
/// every dial that ends as it says.
#[test]
fn a_dial_failing_as_the_last_one_did_is_told_all_the_same() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let address = net.b_address;
    // The path is cut: node 2 hears nothing more, node 1's keep-alive goes unacknowledged and its
    // path is degrading (§4ai), and the connection idles out.
    net.b_dead = true;
    let told = told_until_a_holds(&mut net, 0);
    assert!(
        matches!(
            told[..],
            [
                Event::Degrading { peer: 2, epoch: 1 },
                Event::Closed {
                    peer: 2,
                    epoch: 1,
                    refusal: None
                }
            ]
        ),
        "{told:?}"
    );
    for dial in 1..=3 {
        net.a.connect(net.now, 2, address).unwrap();
        let told = told_until_a_holds(&mut net, 0);
        assert!(
            matches!(
                told[..],
                [Event::Unreachable {
                    peer: 2,
                    refusal: None
                }]
            ),
            "dial {dial}: {told:?}"
        );
    }
    // Two dials end with nothing polled between them: the event waiting tells both.
    for _ in 0..2 {
        net.a.connect(net.now, 2, address).unwrap();
        net.until(TURNS, |net| net.a.stats().connections == 0);
    }
    let told = events(&mut net.a);
    assert!(
        matches!(
            told[..],
            [Event::Unreachable {
                peer: 2,
                refusal: None
            }]
        ),
        "{told:?}"
    );
    // The path heals: the next dial connects.
    net.b_dead = false;
    net.a.connect(net.now, 2, address).unwrap();
    let mut told = Vec::new();
    net.until(TURNS, |net| {
        told.extend(events(&mut net.a));
        !told.is_empty()
    });
    assert!(
        matches!(
            told[..],
            [Event::Connected {
                peer: 2,
                epoch: 2,
                ..
            }]
        ),
        "{told:?}"
    );
}

/// A dialer is told its peer's path is degrading once nothing it sent has been acknowledged for four
/// probe timeouts (hyper-quic's `PathDegrading`, quiche's rule; docs/transport.md §4ai), long before
/// its idle timeout ends the connection, and progressing once the peer answers again; a path event
/// the owner has not polled stays through the connection's idle timeout, which says no more of the
/// path than it did, and the close follows it (Amphora lane P14-5-fix-r4). Before it, an
/// owner heard nothing of a peer that went until the idle timeout: focal's bus client kept sending
/// to a leader killed with kill -9 for two minutes, while the group had elected another in a second
/// (found by focal).
#[test]
fn a_dialer_is_told_its_peers_path_degrading_long_before_its_idle_timeout() {
    let pair = Pair::new();
    let limits = limits();
    let mut net = connected::<Mantle, Mantle>(&pair, limits, 256 << 20);
    let mut server = Server::new();
    events(&mut net.a);
    // Node 2 goes, saying nothing, as a killed process does; node 1 sends it a frame.
    net.b_dead = true;
    let gone = net.now;
    net.a.send_frame(2, 0, Kind::Append, b"one").unwrap();
    let mut told = Vec::new();
    net.until(TURNS, |net| {
        told.extend(events(&mut net.a));
        !told.is_empty()
    });
    assert!(
        matches!(told[..], [Event::Degrading { peer: 2, epoch: 1 }]),
        "{told:?}"
    );
    let took = net.now - gone;
    assert!(
        took < limits.keep_alive.unwrap(),
        "told {took:?} after the peer went"
    );
    assert_eq!(net.a.stats().connections, 1, "the connection stays open");
    // Node 2 answers again: node 1 is told its path makes progress, and the frame arrives.
    net.b_dead = false;
    let mut told = Vec::new();
    net.until(TURNS, |net| {
        server.serve(&mut net.b);
        told.extend(events(&mut net.a));
        !told.is_empty() && server.frames.len() == 1
    });
    assert!(
        matches!(told[..], [Event::Progressing { peer: 2, epoch: 1 }]),
        "{told:?}"
    );
    // Node 2 goes again, and node 1 polls nothing until the connection idles out: the path event
    // that waited stays, and the close follows it.
    net.b_dead = true;
    net.a.send_frame(2, 0, Kind::Append, b"two").unwrap();
    net.until(TURNS, |net| net.a.stats().connections == 0);
    let told = events(&mut net.a);
    assert!(
        matches!(
            told[..],
            [
                Event::Degrading { peer: 2, epoch: 1 },
                Event::Closed {
                    peer: 2,
                    epoch: 1,
                    refusal: None
                }
            ]
        ),
        "{told:?}"
    );
}

/// An endpoint restarted at its address with the key it keeps across restarts resets each connection
/// its last run held as a packet on it arrives (RFC 9000 §10.3), as a restarted host's TCP answers
/// with an RST: node 1, connected to node 2 and sending it only keep-alives, is told the connection
/// closed within a keep-alive of node 2's restart, and its next dial connects. Restarted with a key
/// of its own, as an endpoint without one is at every start, node 2 drops what comes on the old
/// connection, its ID one the new key does not know, and node 1 is told only as the connection idles
/// out (docs/transport.md §4ah).
#[test]
fn a_restarted_endpoint_resets_what_its_last_run_held() {
    let pair = Pair::new();
    let kept = RestartKey::from_secret(&[1; 32]).unwrap();
    let fresh = RestartKey::from_secret(&[2; 32]).unwrap();
    let limits = limits();
    let keep_alive = limits.keep_alive.unwrap();
    for (restarted_with, reset) in [(&kept, true), (&fresh, false)] {
        let now = hyper_sim::Anchor::new().instant(0).unwrap();
        let node_2 = |restart: &RestartKey, now| {
            pair.restartable::<Mantle>(
                2,
                Role::Node,
                pair.book(Role::Node, Role::Node),
                limits,
                256 << 20,
                now,
                restart,
            )
        };
        let node_1 = pair.node::<Mantle>(
            1,
            Role::Node,
            pair.book(Role::Node, Role::Node),
            limits,
            256 << 20,
            now,
        );
        let mut net = Net::new(now, node_1, node_2(&kept, now));
        let address = net.b_address;
        net.a.connect(now, 2, address).unwrap();
        net.until(TURNS, |net| {
            events(&mut net.b);
            events(&mut net.a).iter().any(|event| {
                matches!(
                    event,
                    Event::Connected {
                        peer: 2,
                        epoch: 1,
                        ..
                    }
                )
            })
        });
        // Node 2's run ends with nothing said, as a process's does when it stops, and the next
        // starts at its address.
        net.b = node_2(restarted_with, net.now);
        let restarted = net.now;
        let mut told = Vec::new();
        let mut degraded = None;
        net.until(TURNS, |net| {
            for event in events(&mut net.a) {
                if matches!(event, Event::Degrading { .. }) {
                    degraded = Some(net.now);
                }
                told.push(event);
            }
            told.iter()
                .any(|event| matches!(event, Event::Closed { .. }))
        });
        let took = net.now - restarted;
        if reset {
            // Reset with neither side closing it, the connection's path is told lost first.
            assert!(
                matches!(
                    told[..],
                    [
                        Event::Degrading { peer: 2, epoch: 1 },
                        Event::Closed {
                            peer: 2,
                            epoch: 1,
                            ..
                        }
                    ]
                ),
                "{told:?}"
            );
            assert!(took <= keep_alive, "reset {took:?} after the restart");
        } else {
            // Its keep-alive unacknowledged, node 1 is told its path is degrading (§4ai) within a
            // keep-alive and the zero path's four probe timeouts, long before the close.
            assert!(
                matches!(
                    told[..],
                    [
                        Event::Degrading { peer: 2, epoch: 1 },
                        Event::Closed {
                            peer: 2,
                            epoch: 1,
                            ..
                        }
                    ]
                ),
                "{told:?}"
            );
            let degraded = degraded.unwrap() - restarted;
            assert!(
                degraded <= keep_alive * 2,
                "degrading told {degraded:?} after the restart"
            );
            assert!(
                took >= limits.idle_timeout - keep_alive,
                "closed {took:?} after a restart that could not reset it"
            );
        }
        net.a.connect(net.now, 2, address).unwrap();
        net.until(TURNS, |net| {
            events(&mut net.b);
            events(&mut net.a).iter().any(|event| {
                matches!(
                    event,
                    Event::Connected {
                        peer: 2,
                        epoch: 2,
                        ..
                    }
                )
            })
        });
    }
}

/// A connection reset with its owner polling nothing, its path lost told and unread, leaves nothing
/// of that path to its peer's next connection: the owner, polling once it is up, is told it
/// connected, and is told the new connection's path degrading when it goes unacknowledged (Amphora
/// lane P14-5-fix-r6, REV-P14-5-R3 #1). Before it, the first connection's `Degrading` waited
/// through the second's handshake, and polled, stood for what the owner was told of the second's
/// path: its degrading was never told, and the owner heard nothing until the idle timeout.
#[test]
fn a_reconnected_peers_path_is_told_afresh_though_its_last_one_waited_unpolled() {
    let pair = Pair::new();
    let kept = RestartKey::from_secret(&[1; 32]).unwrap();
    let limits = limits();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let node_2 = |now| {
        pair.restartable::<Mantle>(
            2,
            Role::Node,
            pair.book(Role::Node, Role::Node),
            limits,
            256 << 20,
            now,
            &kept,
        )
    };
    let node_1 = pair.node::<Mantle>(
        1,
        Role::Node,
        pair.book(Role::Node, Role::Node),
        limits,
        256 << 20,
        now,
    );
    let mut net = Net::new(now, node_1, node_2(now));
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.b);
        events(&mut net.a).iter().any(|event| {
            matches!(
                event,
                Event::Connected {
                    peer: 2,
                    epoch: 1,
                    ..
                }
            )
        })
    });
    // Node 2 restarts with the key it keeps: node 1's connection is reset, its path told lost,
    // and node 1 polls nothing.
    net.b = node_2(net.now);
    net.until(TURNS, |net| net.a.stats().connections == 0);
    // Node 1 dials again, still polling nothing, until node 2 holds the new connection.
    net.a.connect(net.now, 2, address).unwrap();
    net.until(TURNS, |net| {
        events(&mut net.b)
            .iter()
            .any(|event| matches!(event, Event::Connected { peer: 1, .. }))
    });
    let told = events(&mut net.a);
    assert!(
        matches!(
            told[..],
            [Event::Connected {
                peer: 2,
                epoch: 2,
                ..
            }]
        ),
        "{told:?}"
    );
    // Node 2 goes, saying nothing; node 1 sends it a frame and is told the path degrading, with
    // the connection still open.
    net.b_dead = true;
    let gone = net.now;
    net.a.send_frame(2, 0, Kind::Append, b"one").unwrap();
    let mut told = Vec::new();
    net.until(TURNS, |net| {
        told.extend(events(&mut net.a));
        !told.is_empty()
    });
    assert!(
        matches!(told[..], [Event::Degrading { peer: 2, epoch: 2 }]),
        "{told:?}"
    );
    let took = net.now - gone;
    assert!(
        took < limits.keep_alive.unwrap(),
        "told {took:?} after the peer went"
    );
    assert_eq!(net.a.stats().connections, 1, "the connection stays open");
}

/// A dial that ends after its peer connected in, and went, while the owner polled nothing is told:
/// the peer's state that came and went is not, and the dial's end is, though it is the state the
/// owner was told last.
#[test]
fn a_dial_ending_after_its_peer_came_and_went_unpolled_is_told() {
    let pair = Pair::new();
    let mut net = apart(&pair);
    net.a.connect(net.now, 2, elsewhere()).unwrap();
    let told = told_until_a_holds(&mut net, 0);
    assert!(
        matches!(
            told[..],
            [Event::Unreachable {
                peer: 2,
                refusal: None
            }]
        ),
        "{told:?}"
    );
    net.a.connect(net.now, 2, elsewhere()).unwrap();
    // While node 1's dial goes on, node 2 dials it and then closes what it dialed.
    let address = net.a_address;
    net.b.connect(net.now, 1, address).unwrap();
    net.until(TURNS, |net| net.a.connection_live(2, 1));
    net.b.disconnect(net.now, 1);
    net.until(TURNS, |net| !net.a.connection_live(2, 1));
    net.until(TURNS, |net| net.a.stats().connections == 0);
    let told = events(&mut net.a);
    assert!(
        matches!(
            told[..],
            [Event::Unreachable {
                peer: 2,
                refusal: None
            }]
        ),
        "{told:?}"
    );
}

/// A dial that ends while a connection its peer opened is up tells its owner nothing new: the peer
/// is connected, as the owner was told, and that is not told again.
#[test]
fn a_dial_ending_while_its_peer_is_connected_tells_nothing_new() {
    let pair = Pair::new();
    let mut net = apart(&pair);
    net.a.connect(net.now, 2, elsewhere()).unwrap();
    let address = net.a_address;
    net.b.connect(net.now, 1, address).unwrap();
    let mut told = Vec::new();
    net.until(TURNS, |net| {
        told.extend(events(&mut net.a));
        !told.is_empty()
    });
    assert!(
        matches!(
            told[..],
            [Event::Connected {
                peer: 2,
                epoch: 1,
                ..
            }]
        ),
        "{told:?}"
    );
    assert_eq!(net.a.stats().connections, 2, "node 1's own dial goes on");
    let told = told_until_a_holds(&mut net, 1);
    assert!(told.is_empty(), "{told:?}");
    assert!(net.a.connection_live(2, 1));
}

/// Exchanges queued behind the peer's stream credit (rule 2's bound, policy C): a queued exchange is judged on whether
/// the connection's credit queue moves, not on its own age. Do: one stream a connection, eight exchanges asked at once,
/// and a server that answers one every half period, so the last waits about four periods for its stream. Expect: all
/// eight answered whole, none refused, though the last waited several of its own progress periods.
#[test]
fn exchanges_queued_behind_steady_credit_all_complete_past_several_periods() {
    let pair = Pair::new();
    let mut one = limits();
    one.streams_per_connection = 1;
    one.exchanges = 8;
    let mut net = connected::<Mantle, Mantle>(&pair, one, 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    for seed in 0..8 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(1_000),
                PERIOD,
            )
            .unwrap();
    }
    let started = net.now;
    let pace = PERIOD / 2;
    let mut next_serve = net.now;
    // The clock moves no faster than a tenth of the pace, so the server answers on time rather than when a transport
    // timer next fires.
    let step = pace / 10;
    for _ in 0..TURNS {
        asker.drive(&mut net.a);
        // Every request is taken as it arrives; the answers are paced, one every half period.
        while let Some(event) = net.b.poll_event() {
            server.on_event(&mut net.b, event);
        }
        if net.now >= next_serve {
            let before = server.answered;
            server.advance_all(&mut net.b);
            if server.answered > before {
                next_serve = net.now + pace;
            }
        }
        asker.drive(&mut net.a);
        if asker.finished() {
            break;
        }
        if !net.exchange() {
            net.advance_within(step);
        }
    }
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == 1_000),
        "every queued exchange completed: {:?}",
        asker
            .asked
            .iter()
            .map(|asked| (asked.refused, asked.read))
            .collect::<Vec<_>>()
    );
    assert!(
        net.now.duration_since(started) > PERIOD * 3,
        "the last exchange waited past several of its own periods ({:?})",
        net.now.duration_since(started)
    );
}

/// Policy C's other half: a peer that stops granting credit stops the queue, and every exchange queued behind it is
/// refused, typed, within one progress period of the queue's last advance. Do: one stream a connection, four exchanges;
/// the server answers the first and trickles its reply (twice the least progress every half period, so the first is
/// never itself stalled and never frees its stream). Expect: the three queued refused `Unsent` within two periods of
/// the first being given its stream (one period, and the judgement that finds it), while the first is still alive.
#[test]
fn exchanges_queued_behind_withheld_credit_are_refused_within_a_period_of_the_last_advance() {
    let pair = Pair::new();
    let mut one = limits();
    one.streams_per_connection = 1;
    one.exchanges = 4;
    let mut net = connected::<Mantle, Mantle>(&pair, one, 256 << 20);
    let mut asker = Asker::new();
    for seed in 0..4 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(1_000),
                PERIOD,
            )
            .unwrap();
    }
    // The first exchange is given the connection's only stream as it opens: the queue's last advance.
    let last_advance = net.now;
    let pace = PERIOD / 2;
    // Shape: twice the least a period must move, every half period.
    let trickle = usize::try_from(LEAST_PROGRESS * 2).unwrap();
    // Shape: far more than the test runs long enough to trickle, so the first exchange never completes.
    let total = LEAST_PROGRESS * 2 * 1_000;
    let step = pace / 10;
    let mut first: Option<(ExchangeId, u64, u64, bool, u64)> = None;
    let mut next_trickle = net.now;
    let mut refused_at: Vec<Option<Instant>> = vec![None; 4];
    let mut piece = vec![0u8; trickle];
    for _ in 0..TURNS {
        asker.drive(&mut net.a);
        while let Some(event) = net.b.poll_event() {
            if let Event::Request { exchange, .. } = event {
                let seed = u64::from(
                    net.b
                        .head(exchange)
                        .and_then(|head| head.first().copied())
                        .unwrap(),
                );
                first = Some((exchange, seed, 0, false, 0));
            }
        }
        if let Some((exchange, seed, read, replied, written)) = &mut first {
            while *read < 1_000 {
                let mut into = net.b.reserve(Class::Request, 1_000).unwrap();
                let got = net.b.read_body(*exchange, &mut into).unwrap();
                net.b.release(into);
                if got == 0 {
                    break;
                }
                *read += got as u64;
            }
            if *read == 1_000 && !*replied {
                let mut head = b"ok:".to_vec();
                head.extend_from_slice(net.b.head(*exchange).unwrap());
                net.b.reply(*exchange, &head, Some(total)).unwrap();
                *replied = true;
            }
            if *replied && net.now >= next_trickle {
                fill(*seed, *written, &mut piece);
                *written += net.b.write_body(*exchange, &piece).unwrap() as u64;
                next_trickle = net.now + pace;
            }
        }
        asker.drive(&mut net.a);
        for (at, asked) in asker.asked.iter().enumerate() {
            if asked.refused.is_some() && refused_at[at].is_none() {
                refused_at[at] = Some(net.now);
            }
        }
        if refused_at.iter().skip(1).all(Option::is_some) {
            break;
        }
        if !net.exchange() {
            net.advance_within(step);
        }
    }
    assert_eq!(
        asker.asked[0].refused, None,
        "the stream holder is still alive"
    );
    assert!(asker.asked[0].read > 0, "and its reply is moving");
    for (at, asked) in asker.asked.iter().enumerate().skip(1) {
        assert_eq!(
            asked.refused.map(|(refusal, _)| refusal),
            Some(Refusal::Unsent),
            "exchange {at}: refused unsent, as it never had a stream"
        );
        let after = refused_at[at].unwrap().duration_since(last_advance);
        assert!(
            after <= PERIOD * 2,
            "exchange {at} refused {after:?} after the last advance"
        );
    }
}

/// The table's bound, exactly: at the limit every exchange is taken, and one more is refused at `open`, typed, never
/// lost. Do: an exchange limit of six, six asked, then a seventh. Expect: six taken and answered, the seventh refused
/// `Exchanges` when asked.
#[test]
fn exchanges_at_the_limit_are_taken_and_one_past_it_is_refused_at_open() {
    let pair = Pair::new();
    let mut tight = limits();
    tight.exchanges = 6;
    let mut net = connected::<Mantle, Mantle>(&pair, tight, 256 << 20);
    let (mut asker, mut server) = (Asker::new(), Server::new());
    for seed in 0..6 {
        asker
            .ask(
                &mut net.a,
                net.now,
                2,
                (Kind::Get, Class::Request),
                seed,
                Some(1_000),
                PERIOD,
            )
            .unwrap();
    }
    assert_eq!(
        asker.ask(
            &mut net.a,
            net.now,
            2,
            (Kind::Get, Class::Request),
            6,
            Some(1_000),
            PERIOD
        ),
        Err(Refusal::Exchanges)
    );
    run(&mut net, &mut asker, &mut server);
    assert!(
        asker
            .asked
            .iter()
            .all(|asked| asked.refused.is_none() && asked.read == 1_000)
    );
    assert_eq!(server.answered, 6);
}

/// An owner refused part of a write is told when it can write more, and needs no other cue: the
/// progress pass's `wake` is the only source of `Writable`, and the harness's asker retries every
/// drive, so nothing else tests it. Do: a 16 MiB body (past the connection's first receive window,
/// so writes are refused), written only at the start and after each `Writable`. Expect: every
/// byte read by the server, each refused write answered by one `Writable`, and at least one
/// refused (else the test is vacuous).
#[test]
fn an_owner_refused_a_write_finishes_writing_on_writable_alone() {
    let pair = Pair::new();
    let mut net = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    // Shape: far past the first receive window, so the owner is refused writes many times.
    let total: u64 = 16 << 20;
    let progress = Progress::new(PERIOD).unwrap();
    let id = net
        .a
        .open(net.now, 2, Kind::Put, &[0, 1, 2, 3], Some(total), progress)
        .unwrap();
    let piece = vec![0u8; PIECE];
    let (mut written, mut refused_writes, mut writable, mut may_write) = (0u64, 0u64, 0u64, true);
    let mut served: Option<(ExchangeId, u64)> = None;
    for _ in 0..TURNS {
        if may_write {
            while written < total {
                let take = usize::try_from(total - written).unwrap().min(PIECE);
                let took = net.a.write_body(id, &piece[..take]).unwrap();
                written += took as u64;
                if took < take {
                    may_write = false;
                    refused_writes += 1;
                    break;
                }
            }
        }
        net.exchange();
        while let Some(event) = net.a.poll_event() {
            match event {
                Event::Writable { exchange } if exchange == id => {
                    writable += 1;
                    may_write = true;
                }
                Event::Refused { exchange, .. } if exchange == id => panic!("refused: {event:?}"),
                _ => {}
            }
        }
        while let Some(event) = net.b.poll_event() {
            if let Event::Request { exchange, .. } = event {
                served = Some((exchange, 0));
            }
        }
        if let Some((exchange, read)) = &mut served {
            loop {
                let mut into = net.b.reserve(Class::Request, PIECE as u64).unwrap();
                let got = net.b.read_body(*exchange, &mut into).unwrap();
                net.b.release(into);
                if got == 0 {
                    break;
                }
                *read += got as u64;
            }
            if *read == total {
                break;
            }
        }
        if !net.exchange() {
            net.advance();
        }
    }
    assert_eq!(
        served.map(|(_, read)| read),
        Some(total),
        "the whole body arrived"
    );
    assert!(
        refused_writes > 0,
        "no write was refused: the test proves nothing"
    );
    assert_eq!(
        writable, refused_writes,
        "each refused write was answered by one Writable"
    );
}

/// A connection's first window and the reserve on top of it: what a node grants at a handshake.
fn first_window() -> u64 {
    use hyper_transport::Classes;
    hyper_transport::initial_window(hyper_transport::MIN_DATAGRAM)
        + hyper_transport::class_reserve(<Mantle as Classes>::RANKS - 1)
}

/// A node whose socket's receive queue cannot hold a connection's first window refuses the
/// connection, typed, and grants nothing: what peers may send it unread never passes what the
/// queue takes (credit's socket room).
#[test]
fn a_socket_that_holds_no_first_window_refuses_the_connection() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let book = || pair.book(Role::Node, Role::Node);
    let a = pair.node::<Mantle>(1, Role::Node, book(), limits(), 256 << 20, now);
    let mut b = pair.node::<Mantle>(2, Role::Node, book(), limits(), 256 << 20, now);
    assert_eq!(b.stats().receive_capacity, u64::MAX, "unbounded until told");
    b.set_receive_capacity(first_window() - 1, 0);
    let mut net = Net::of(now, a, b, hyper_sim::Source::Seed(0));
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    net.until(TURNS, |net| net.b.stats().receive_refused > 0);
    net.exchange();
    let stats = net.b.stats();
    assert!(stats.receive_refused >= 1);
    assert_eq!(stats.receive_granted, 0, "nothing granted");
    assert_eq!(stats.connections, 0);
    assert!(
        events(&mut net.a)
            .iter()
            .all(|event| !matches!(event, Event::Connected { .. })),
        "the dialer never connected"
    );
}

/// The windows a node grants, summed, never pass what its socket's receive queue holds: a peer
/// whose frames are polled as fast as they come grows its window, and only into the room left once
/// the first windows of the handshakes admission may let wait are kept; when the connection goes,
/// what it held comes back.
#[test]
fn the_windows_granted_never_pass_what_the_socket_holds() {
    let pair = Pair::new();
    let first = first_window();
    // The test limits let 8 handshakes wait: their first windows are kept, and four windows'
    // worth beside the connection's own is what it may grow into.
    let kept = 8 * first;
    let capacity = first + kept + 4 * first;
    let mut net = connected_from::<Mantle, Mantle>(
        &pair,
        limits(),
        256 << 20,
        hyper_sim::Source::Seed(0),
        |b| b.set_receive_capacity(capacity, 0),
    );
    let mut most = 0;
    let frame = [7u8; 1_000];
    for _ in 0..400 {
        for _ in 0..64 {
            match net.a.send_frame(2, 0, Kind::Append, &frame) {
                Ok(()) => {}
                Err(Refusal::LaneFull) => break,
                Err(other) => panic!("{other:?}"),
            }
        }
        net.exchange();
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                net.b.release(frame);
            }
        }
        let granted = net.b.stats().receive_granted;
        assert!(granted <= capacity, "{granted} granted past {capacity}");
        most = most.max(granted);
    }
    assert!(most > first, "the window grew within the room: {most}");
    assert!(
        most + kept <= capacity,
        "the handshakes' first windows were kept: {most} of {capacity}"
    );
    let now = net.now;
    net.a.disconnect(now, 2);
    net.until(TURNS, |net| net.b.stats().connections == 0);
    assert_eq!(net.b.stats().receive_granted, 0, "what it held came back");
}

/// What a socket's peers may send it unprompted, read through a handshake. Only the admission
/// places a handshake holds count: a handshake waiting in one may send its probes and one MTU probe
/// (a client is established before its server), and is not counted again as a connection. A dial's
/// server, established only after it, sends nothing larger than its probes. An established peer
/// sends two datagrams of up to the path's MTU beside its probes: the rest of the packet its first
/// probe timeout repeats, and an MTU probe. Do: node 1 dials node 2 over a 10 ms round trip (the
/// test limits: 8 places, a 10-second idle timeout); read both nodes' shared sockets before, as
/// node 1 dials, while node 2's handshake waits in its place, and once both are connected, and
/// node 2's reading for node 1 alone. Expect: those counts at each step, and nothing for a place
/// no handshake holds.
#[test]
fn a_handshake_is_reserved_in_its_place_and_an_established_peer_as_a_connection() {
    let pair = Pair::new();
    let limits = limits();
    let probes = probes_within(limits.idle_timeout);
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let book = || pair.book(Role::Node, Role::Node);
    let a = pair.node::<Mantle>(1, Role::Node, book(), limits, 256 << 20, now);
    let b = pair.node::<Mantle>(2, Role::Node, book(), limits, 256 << 20, now);
    // A round trip of 10 ms, so the handshake is seen waiting between deliveries.
    let mut net = Net::shaped(now, a, b, 1_000_000_000, 1 << 20, Duration::from_millis(5));
    assert_eq!(
        net.b.unprompted_shared(),
        Unprompted::default(),
        "no place taken, nothing to send"
    );
    assert_eq!(
        net.b.unprompted_handshake(),
        Unprompted {
            acknowledgements: 0,
            probes,
            large: 1,
        }
    );
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let dialing = net.a.unprompted_shared();
    assert_eq!(
        (dialing.probes, dialing.large),
        (probes, 0),
        "a dial's server sends nothing larger than its probes"
    );
    // Node 2's handshake waits in its place, its flight sent: node 1's Finished is a round trip
    // away.
    net.until(TURNS, |net| {
        net.b.stats().admission.pending == 1 && net.b.unprompted_shared().acknowledgements > 0
    });
    let waiting = net.b.unprompted_shared();
    assert_eq!(
        (waiting.probes, waiting.large),
        (probes, 1),
        "the handshake in its place, and nothing again as a connection"
    );
    let (mut one, mut two) = (false, false);
    net.until(TURNS, |net| {
        for event in events(&mut net.a) {
            one |= matches!(event, Event::Connected { peer: 2, .. });
        }
        for event in events(&mut net.b) {
            two |= matches!(event, Event::Connected { peer: 1, .. });
        }
        one && two
    });
    for (side, node) in [("node 1", &net.a), ("node 2", &net.b)] {
        let shared = node.unprompted_shared();
        assert_eq!(
            (shared.probes, shared.large),
            (probes, 2),
            "{side}: an established peer's probes and two larger datagrams"
        );
    }
    let alone = net.b.unprompted(1).unwrap();
    assert_eq!((alone.probes, alone.large), (probes, 2));
}

/// A connection is taken only with room for its first window and for what its peer may send
/// unprompted, as its driver last said that takes. Do: node 1 dials node 2, whose socket's room is
/// a first window and 6,000 bytes less one, then one exactly; each said with 6,000 the room a
/// handshake's peer takes. Expect: refused, typed, with nothing granted; then connected.
#[test]
fn a_connection_is_taken_only_with_room_for_its_peers_unprompted_messages() {
    let pair = Pair::new();
    let handshake = 6_000;
    for (room, connects) in [
        (first_window() + handshake - 1, false),
        (first_window() + handshake, true),
    ] {
        let now = hyper_sim::Anchor::new().instant(0).unwrap();
        let book = || pair.book(Role::Node, Role::Node);
        let a = pair.node::<Mantle>(1, Role::Node, book(), limits(), 256 << 20, now);
        let mut b = pair.node::<Mantle>(2, Role::Node, book(), limits(), 256 << 20, now);
        b.set_receive_capacity(room, handshake);
        let mut net = Net::of(now, a, b, hyper_sim::Source::Seed(0));
        let address = net.b_address;
        net.a.connect(now, 2, address).unwrap();
        if connects {
            let mut connected = false;
            net.until(TURNS, |net| {
                connected |= events(&mut net.b)
                    .iter()
                    .any(|event| matches!(event, Event::Connected { peer: 1, .. }));
                connected
            });
            assert_eq!(net.b.stats().receive_refused, 0);
            assert_eq!(net.b.stats().receive_granted, first_window());
        } else {
            net.until(TURNS, |net| net.b.stats().receive_refused > 0);
            net.exchange();
            assert_eq!(net.b.stats().receive_granted, 0, "nothing granted");
            assert_eq!(net.b.stats().connections, 0);
        }
    }
}

/// Node 1 and node 2 connected, node 1 with `sender` bytes of budget and node 2 with `receiver`.
fn connected_budgets<A, B>(
    pair: &Pair,
    limits: Limits,
    sender: u64,
    receiver: u64,
) -> Net<Node<A>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let book = || pair.book(Role::Node, Role::Node);
    let a = pair.node::<A>(1, Role::Node, book(), limits, sender, now);
    let b = pair.node::<B>(2, Role::Node, book(), limits, receiver, now);
    let mut net = Net::of(now, a, b, hyper_sim::Source::Seed(0));
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let (mut one, mut two) = (false, false);
    net.until(TURNS, |net| {
        for event in events(&mut net.a) {
            one |= matches!(event, Event::Connected { peer: 2, .. });
        }
        for event in events(&mut net.b) {
            two |= matches!(event, Event::Connected { peer: 1, .. });
        }
        one && two
    });
    net
}

/// [`Mantle`] whose lane frames are lossless (`Classes::lossless`): a bus's messages, the only
/// copy their sender holds.
struct Kept;

impl hyper_transport::Classes for Kept {
    type Class = Class;
    type Kind = Kind;
    type Role = Role;
    const RANKS: u8 = <Mantle as hyper_transport::Classes>::RANKS;
    fn rank(class: Class) -> u8 {
        <Mantle as hyper_transport::Classes>::rank(class)
    }
    fn class_of(kind: Kind, role: Role) -> Option<Class> {
        <Mantle as hyper_transport::Classes>::class_of(kind, role)
    }
    fn frame_bound(class: Class) -> u64 {
        <Mantle as hyper_transport::Classes>::frame_bound(class)
    }
    fn kind_code(kind: Kind) -> u16 {
        <Mantle as hyper_transport::Classes>::kind_code(kind)
    }
    fn kind_of(code: u16) -> Option<Kind> {
        <Mantle as hyper_transport::Classes>::kind_of(code)
    }
    fn lossless(_class: Class) -> bool {
        true
    }
}

/// A frame of a lossless class the receiver's budget cannot hold waits for it, its lane unread, and
/// is never skipped: the receiver that polls nothing holds what its budget takes, the next frame
/// waits, QUIC's flow control holds the sender behind it, and the sender's own lane, one frame past
/// what QUIC took, says `LaneFull` until it moves. Once the receiver polls and gives the frames
/// back, every frame arrives, in order, none dropped. The same budget skips frames of a lossy class
/// (a consensus message the protocol above sends again).
#[test]
fn a_lossless_frame_waits_for_the_budget_and_is_never_skipped() {
    const FRAMES: u32 = 60;
    const FRAME: usize = 1_000;
    // Room for the connection's first window and its streams' heads, and a dozen frames.
    // Two first windows and twelve frames, the frames' room as before a connection's state was
    // charged; and the state, and the receive chunk a budget past one chunk funds at the handshake.
    let budget = first_window() * 2
        + 12 * FRAME as u64
        + hyper_transport::state_charge::<Mantle>(&limits())
        + hyper_transport::RECEIVE_CHUNK as u64;
    let pair = Pair::new();
    let mut net = connected_budgets::<Kept, Kept>(&pair, limits(), 256 << 20, budget);
    let body = [9u8; FRAME];
    let mut sent = 0u32;
    // The receiver polls nothing: the sender is held once the receiver's budget is full.
    let mut held = 0;
    while held < 8 {
        match net.a.send_frame(2, 0, Kind::Append, &body) {
            Ok(()) => {
                sent += 1;
                held = 0;
            }
            Err(Refusal::LaneFull) => {
                held += 1;
                net.exchange();
            }
            Err(other) => panic!("{other:?}"),
        }
        assert!(sent < FRAMES, "the sender was never held");
    }
    let stats = net.b.stats();
    assert_eq!(stats.frames_dropped, 0, "nothing skipped");
    assert_eq!(
        stats.frames_reserving, 1,
        "the next frame waits for the budget"
    );
    // The receiver gives its frames back: the sender sends the rest as room comes.
    let mut order = Vec::new();
    for _ in 0..10_000 {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                order.push(frame.bytes().len());
                net.b.release(frame);
            }
        }
        while sent < FRAMES && net.a.send_frame(2, 0, Kind::Append, &body).is_ok() {
            sent += 1;
        }
        if order.len() == FRAMES as usize {
            break;
        }
        net.exchange();
    }
    assert_eq!(order.len(), FRAMES as usize, "every frame arrived");
    assert!(order.iter().all(|bytes| *bytes == FRAME));
    let stats = net.b.stats();
    assert_eq!(stats.frames_dropped, 0, "none dropped");
    assert_eq!(stats.frames_reserving, 0);
}

/// A held lane's frame waits for its owner, not for the budget: holding the lane takes its waiting
/// frame out of `frames_reserving`, so an owner that gives memory to the frames waiting for it (a
/// bus node gives its window's) is not asked to for a frame no memory moves, and a retry does not
/// read it. Let go, the frame waits for the budget again, is read once the budget holds it, and
/// every frame arrives, in order.
#[test]
fn a_held_lanes_frame_waits_for_its_owner_not_the_budget() {
    const FRAMES: u32 = 60;
    const FRAME: usize = 1_000;
    // Room for the connection's first window and its streams' heads, and a dozen frames.
    // Two first windows and twelve frames, the frames' room as before a connection's state was
    // charged; and the state, and the receive chunk a budget past one chunk funds at the handshake.
    let budget = first_window() * 2
        + 12 * FRAME as u64
        + hyper_transport::state_charge::<Mantle>(&limits())
        + hyper_transport::RECEIVE_CHUNK as u64;
    let pair = Pair::new();
    let mut net = connected_budgets::<Kept, Kept>(&pair, limits(), 256 << 20, budget);
    let frame = |sequence: u32| {
        let mut body = [9u8; FRAME];
        body[..4].copy_from_slice(&sequence.to_be_bytes());
        body
    };
    let mut sent = 0u32;
    // The receiver polls nothing until its budget is full and the next frame waits for it.
    let mut held = 0;
    while held < 8 {
        match net.a.send_frame(2, 0, Kind::Append, &frame(sent)) {
            Ok(()) => {
                sent += 1;
                held = 0;
            }
            Err(Refusal::LaneFull) => {
                held += 1;
                net.exchange();
            }
            Err(other) => panic!("{other:?}"),
        }
        assert!(sent < FRAMES, "the sender was never held");
    }
    assert_eq!(
        net.b.frames_reserving(),
        1,
        "the next frame waits for the budget"
    );
    // Held, it waits for its owner: the budget given back moves nothing of it.
    net.b.hold_lane(1, 0).unwrap();
    assert_eq!(
        net.b.frames_reserving(),
        0,
        "a held lane waits for its owner"
    );
    assert_eq!(net.b.stats().frames_reserving, 0);
    let mut order = Vec::new();
    let take = |net: &mut Net<Node<Kept>, Node<Kept>>, order: &mut Vec<u32>| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                order.push(u32::from_be_bytes(frame.bytes()[..4].try_into().unwrap()));
                net.b.release(frame);
            }
        }
    };
    take(&mut net, &mut order);
    let before = order.len();
    assert!(before > 0, "the frames the budget held were read");
    net.b.retry_reserving();
    net.exchange();
    take(&mut net, &mut order);
    assert_eq!(order.len(), before, "nothing more read of a held lane");
    assert_eq!(net.b.frames_reserving(), 0);
    // Let go: its frame is reserved now that the budget holds it, and the sender sends the rest.
    net.b.release_lane(1, 0).unwrap();
    for _ in 0..10_000 {
        take(&mut net, &mut order);
        while sent < FRAMES && net.a.send_frame(2, 0, Kind::Append, &frame(sent)).is_ok() {
            sent += 1;
        }
        if order.len() == FRAMES as usize {
            break;
        }
        net.exchange();
    }
    assert_eq!(
        order,
        (0..FRAMES).collect::<Vec<_>>(),
        "every frame, in order"
    );
    let stats = net.b.stats();
    assert_eq!(stats.frames_dropped, 0, "none dropped");
    assert_eq!(stats.frames_reserving, 0);
}

/// A frame sent on an idle lane goes straight from its sender's bytes into the lane's stream: the
/// first opens the lane through its queue, and every later one, sent once the lane is drained, is
/// written whole without a buffer of its own; every frame arrives, in order.
#[test]
fn a_frame_on_an_idle_lane_is_written_straight_into_its_stream() {
    const FRAMES: u32 = 40;
    let pair = Pair::new();
    let mut net = connected::<Kept, Kept>(&pair, limits(), 256 << 20);
    let mut order = Vec::new();
    for sequence in 0..FRAMES {
        net.a
            .send_frame(2, 0, Kind::Append, &sequence.to_be_bytes())
            .unwrap();
        for _ in 0..1_000 {
            while let Some(event) = net.b.poll_event() {
                if let Event::Frame { frame, .. } = event {
                    order.push(u32::from_be_bytes(frame.bytes().try_into().unwrap()));
                    net.b.release(frame);
                }
            }
            if order.len() == sequence as usize + 1 {
                break;
            }
            net.exchange();
        }
    }
    assert_eq!(
        order,
        (0..FRAMES).collect::<Vec<_>>(),
        "every frame, in order"
    );
    let stats = net.a.stats();
    assert_eq!(stats.frames_direct, u64::from(FRAMES - 1), "{stats:?}");
}

/// The same receiver, its frames' class lossy, skips what its budget cannot hold, and counts it.
#[test]
fn a_lossy_frame_the_budget_cannot_hold_is_skipped_and_counted() {
    const FRAMES: u32 = 60;
    const FRAME: usize = 1_000;
    // Two first windows and twelve frames, the frames' room as before a connection's state was
    // charged; and the state, and the receive chunk a budget past one chunk funds at the handshake.
    let budget = first_window() * 2
        + 12 * FRAME as u64
        + hyper_transport::state_charge::<Mantle>(&limits())
        + hyper_transport::RECEIVE_CHUNK as u64;
    let pair = Pair::new();
    let mut net = connected_budgets::<Mantle, Mantle>(&pair, limits(), 256 << 20, budget);
    let body = [9u8; FRAME];
    let mut sent = 0u32;
    while sent < FRAMES {
        match net.a.send_frame(2, 0, Kind::Append, &body) {
            Ok(()) => sent += 1,
            Err(Refusal::LaneFull) => {
                net.exchange();
            }
            Err(other) => panic!("{other:?}"),
        }
    }
    net.exchange();
    assert!(
        net.b.stats().frames_dropped > 0,
        "the budget's overflow skipped"
    );
    assert_eq!(net.b.stats().frames_reserving, 0);
}

/// Frames queued on a lane before it says it is full, the network held still.
fn queued_until_full<A>(net: &mut Net<Node<A>, Node<A>>, frame: &[u8]) -> u32
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    let mut queued = 0;
    for _ in 0..10_000 {
        match net.a.send_frame(2, 0, Kind::Append, frame) {
            Ok(()) => queued += 1,
            Err(Refusal::LaneFull) => return queued,
            Err(other) => panic!("{other:?}"),
        }
    }
    panic!("the lane never filled");
}

/// A lossless class's lane holds one frame beyond what QUIC took, its sender then held, where a
/// lossy class's holds a window of frames (the core's, T37): QUIC's stream holds what the peer's
/// credit allows, as a socket's send buffer does, and a sender past what its path carries waits at
/// the sender, not in megabytes behind QUIC. Every frame still arrives.
#[test]
fn a_lossless_lane_holds_one_frame_past_what_quic_took_and_its_sender_waits() {
    let frame = [5u8; 4_096];
    let pair = Pair::new();
    let mut lossy = connected::<Mantle, Mantle>(&pair, limits(), 256 << 20);
    let mut kept = connected::<Kept, Kept>(&pair, limits(), 256 << 20);
    let lossy_queued = queued_until_full(&mut lossy, &frame);
    let kept_queued = queued_until_full(&mut kept, &frame);

    assert!(
        lossy_queued >= limits().lane_window as u32,
        "a lossy lane holds its window of frames: {lossy_queued}"
    );
    // What QUIC took, the peer's first window, in whole frames and the one it took part of, and
    // the one frame the lane holds past it
    let grant = hyper_transport::frame_grant(frame.len() as u64);
    let most = first_window() / grant + 2;
    assert!(
        u64::from(kept_queued) <= most,
        "a lossless lane holds one frame past what QUIC took ({most} frames at most), not {kept_queued}"
    );
    assert!(kept_queued < lossy_queued);
    // Held, not dropped: every frame queued arrives once the network moves.
    let mut arrived = 0;
    for _ in 0..10_000 {
        kept.exchange();
        while let Some(event) = kept.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                arrived += 1;
                kept.b.release(frame);
            }
        }
        if arrived == kept_queued {
            break;
        }
    }
    assert_eq!(arrived, kept_queued);
}

/// An owner that holds a peer's lane reads nothing more of it until it lets it go: what the peer
/// sends waits in QUIC, flow control holds the peer (its own lane fills and it is told `LaneFull`),
/// and once let go every frame arrives, in order. A lane held before its peer opens it is held from
/// its opening; one held mid-stream stops where it is.
#[test]
fn an_owner_that_holds_a_peers_lane_holds_the_peer_and_loses_nothing() {
    let pair = Pair::new();
    let mut net = connected::<Kept, Kept>(&pair, limits(), 256 << 20);
    net.b.hold_lane(1, 0).unwrap();
    let mut sent = 0u32;
    let mut full = false;
    for _ in 0..10_000 {
        match net.a.send_frame(2, 0, Kind::Append, &sent.to_be_bytes()) {
            Ok(()) => sent += 1,
            Err(Refusal::LaneFull) => {
                net.exchange();
                if net.a.send_frame(2, 0, Kind::Append, &sent.to_be_bytes())
                    == Err(Refusal::LaneFull)
                {
                    full = true;
                    break;
                }
                sent += 1;
            }
            Err(other) => panic!("{other:?}"),
        }
    }
    net.exchange();
    assert!(full, "the sender was held");
    let mut order: Vec<u32> = Vec::new();
    while let Some(event) = net.b.poll_event() {
        if let Event::Frame { frame, .. } = event {
            order.push(u32::from_be_bytes(frame.bytes().try_into().unwrap()));
            net.b.release(frame);
        }
    }
    assert!(
        order.is_empty(),
        "nothing read of a held lane: {}",
        order.len()
    );
    // Let go: every frame, in order.
    net.b.release_lane(1, 0).unwrap();
    for _ in 0..10_000 {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                order.push(u32::from_be_bytes(frame.bytes().try_into().unwrap()));
                net.b.release(frame);
            }
        }
        if order.len() == sent as usize {
            break;
        }
        net.exchange();
        while sent < 2_000 {
            match net.a.send_frame(2, 0, Kind::Append, &sent.to_be_bytes()) {
                Ok(()) => sent += 1,
                Err(Refusal::LaneFull) => break,
                Err(other) => panic!("{other:?}"),
            }
        }
    }
    assert_eq!(
        order,
        (0..sent).collect::<Vec<_>>(),
        "every frame, in order"
    );
    // Held mid-stream: it stops where it is, and goes on when let go.
    net.b.hold_lane(1, 0).unwrap();
    let before = order.len();
    for at in 0..50u32 {
        let next = sent + at;
        while net.a.send_frame(2, 0, Kind::Append, &next.to_be_bytes()) == Err(Refusal::LaneFull) {
            net.exchange();
        }
    }
    sent += 50;
    net.exchange();
    while let Some(event) = net.b.poll_event() {
        if let Event::Frame { frame, .. } = event {
            order.push(u32::from_be_bytes(frame.bytes().try_into().unwrap()));
            net.b.release(frame);
        }
    }
    assert_eq!(order.len(), before, "a lane held mid-stream stops");
    net.b.release_lane(1, 0).unwrap();
    for _ in 0..10_000 {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                order.push(u32::from_be_bytes(frame.bytes().try_into().unwrap()));
                net.b.release(frame);
            }
        }
        if order.len() == sent as usize {
            break;
        }
        net.exchange();
    }
    assert_eq!(
        order,
        (0..sent).collect::<Vec<_>>(),
        "and goes on, in order"
    );
}

struct SpyBudget {
    inner: Fixed,
    class_reserves: u64,
    releases: u64,
    reserve_grants: u64,
    release_grants: u64,
    materializations: Vec<usize>,
    fail_materializations_left: usize,
    failed_materializations: u64,
}

impl SpyBudget {
    fn new(capacity: u64, max_spare: usize) -> Self {
        Self {
            inner: Fixed::new(capacity, max_spare),
            class_reserves: 0,
            releases: 0,
            reserve_grants: 0,
            release_grants: 0,
            materializations: Vec::new(),
            fail_materializations_left: 0,
            failed_materializations: 0,
        }
    }

    fn failing_materializations(capacity: u64, max_spare: usize, failures: usize) -> Self {
        Self {
            fail_materializations_left: failures,
            ..Self::new(capacity, max_spare)
        }
    }
}

impl<K> Budget<K> for SpyBudget {
    fn reserve(&mut self, bytes: u64, lane: Lane<K>) -> Result<Reservation, Refusal> {
        if matches!(lane, Lane::Class(_)) {
            self.class_reserves += 1;
        }
        self.inner.reserve(bytes, lane)
    }

    fn release(&mut self, reservation: Reservation) {
        self.releases += 1;
        <Fixed as Budget<K>>::release(&mut self.inner, reservation);
    }

    fn reserve_grant(&mut self, bytes: u64, lane: Lane<K>) -> Result<Reservation, Refusal> {
        self.reserve_grants += 1;
        self.inner.reserve_grant(bytes, lane)
    }

    fn release_grant(&mut self, reservation: Reservation) {
        self.release_grants += 1;
        <Fixed as Budget<K>>::release_grant(&mut self.inner, reservation);
    }

    fn materialize_buffer(
        &mut self,
        reservation: Reservation,
        needed_len: usize,
    ) -> Result<Reservation, Refusal> {
        if self.fail_materializations_left > 0 {
            self.fail_materializations_left -= 1;
            self.failed_materializations += 1;
            <Fixed as Budget<K>>::release_grant(&mut self.inner, reservation);
            return Err(Refusal::Budget);
        }
        self.materializations.push(needed_len);
        <Fixed as Budget<K>>::materialize_buffer(&mut self.inner, reservation, needed_len)
    }
}

fn connected_spy<A, B>(
    pair: &Pair,
    limits_a: Limits,
    limits_b: Limits,
    budget_a: SpyBudget,
    budget_b: u64,
) -> Net<Endpoint<A, SpyBudget, Book>, Node<B>>
where
    A: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
    B: hyper_transport::Classes<Kind = Kind, Class = Class, Role = Role>,
{
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let book = || pair.book(Role::Node, Role::Node);
    let tls = |(cert, key): &(Vec<u8>, Vec<u8>)| {
        hyper_transport::tls::Tls::mutual(&credentials(&pair.pki.root, cert, key), true).unwrap()
    };
    let mut a = Endpoint::new_seeded(
        Config {
            tls: tls(&pair.one),
            role: Role::Node,
            limits: limits_a,
            congestion: Default::default(),
        },
        budget_a,
        book(),
        now,
        seed_of(1),
    )
    .unwrap();
    a.set_default_path_ceiling(u16::try_from(LINK_PAYLOAD).unwrap());
    a.set_oracle(true);
    let mut b = pair.node::<B>(2, Role::Node, book(), limits_b, budget_b, now);
    b.set_oracle(true);
    let mut net = Net::of(now, a, b, hyper_sim::Source::Seed(0));
    let address = net.b_address;
    net.a.connect(now, 2, address).unwrap();
    let (mut one, mut two) = (false, false);
    net.until(TURNS, |net| {
        for event in events(&mut net.a) {
            one |= matches!(event, Event::Connected { peer: 2, .. });
        }
        for event in events(&mut net.b) {
            two |= matches!(event, Event::Connected { peer: 1, .. });
        }
        one && two
    });
    net
}

/// (a) Direct-send fast path acquires accounting-only grants and releases them with zero buffer
/// materializations and zero buffer-pool churn for both coalesced (`<= 1 KiB`) and larger frames.
#[test]
fn direct_send_fast_path_avoids_buffer_materialization_and_pool_churn() {
    let pair = Pair::new();
    let mut net = connected_spy::<Kept, Kept>(
        &pair,
        limits(),
        limits(),
        SpyBudget::new(256 << 20, 8),
        256 << 20,
    );
    // Seed a sentinel 256-byte buffer in Fixed::spare and remember its pointer.
    let seeded = net.a.reserve(Class::Control, 256).unwrap();
    let spare_ptr = seeded.bytes().as_ptr();
    net.a.release(seeded);

    // Warm up lane 0 so the unidirectional stream is open before measuring direct sends.
    net.a.send_frame(2, 0, Kind::Append, b"warmup").unwrap();
    let mut warmup = Vec::new();
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                warmup.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        warmup.len() == 1
    });
    assert_eq!(warmup, vec![b"warmup".to_vec()]);
    net.exchange();

    let base_reserves = net.a.budget().class_reserves;
    let base_grants = net.a.budget().reserve_grants;
    let base_release_grants = net.a.budget().release_grants;
    let base_mats = net.a.budget().materializations.len();
    let base_direct = net.a.stats().frames_direct;

    let mut received = Vec::new();
    for seq in 0..40u32 {
        // First 32 frames fit inside the 1 KiB stack coalescing path; last 8 exercise > 1 KiB.
        let len = if seq < 32 { 256 } else { 1_536 };
        let mut payload = vec![u8::try_from(seq).unwrap(); len];
        payload[..4].copy_from_slice(&seq.to_be_bytes());
        net.a.send_frame(2, 0, Kind::Append, &payload).unwrap();
        net.until(TURNS, |net| {
            while let Some(event) = net.b.poll_event() {
                if let Event::Frame { frame, .. } = event {
                    received.push(frame.bytes().to_vec());
                    net.b.release(frame);
                }
            }
            received.len() == seq as usize + 1
        });
        assert_eq!(received[seq as usize], payload);
    }

    assert_eq!(net.a.stats().frames_direct - base_direct, 40);
    assert_eq!(net.a.budget().class_reserves, base_reserves);
    assert_eq!(net.a.budget().reserve_grants - base_grants, 40);
    assert_eq!(net.a.budget().release_grants - base_release_grants, 40);
    assert_eq!(net.a.budget().materializations.len(), base_mats);

    // Confirm the sentinel spare buffer was never popped or displaced during all 40 direct sends.
    let reused = net.a.reserve(Class::Control, 256).unwrap();
    assert_eq!(reused.bytes().as_ptr(), spare_ptr);
    net.a.release(reused);
}

/// (b) Budget refusal happens BEFORE touching QUIC's `SendStream`, leaving framing untouched so
/// subsequent frames after budget is freed verify and arrive in order.
#[test]
fn budget_refusal_on_send_frame_leaves_quic_stream_untouched_and_framing_intact() {
    let pair = Pair::new();
    let mut net = connected_spy::<Kept, Kept>(
        &pair,
        limits(),
        limits(),
        SpyBudget::new(8 << 20, 8),
        256 << 20,
    );
    net.a.send_frame(2, 0, Kind::Append, b"warmup").unwrap();
    let mut got = Vec::new();
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                got.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        got.len() == 1
    });
    assert_eq!(got, vec![b"warmup".to_vec()]);
    net.exchange();

    // Drain all free budget down to < 64 bytes so subsequent send_frame calls fail Refusal::Budget
    // right on the idle-lane fast path.
    let mut held = Vec::new();
    while let Ok(res) = net.a.reserve(Class::Control, 64) {
        held.push(res);
    }

    let direct_before = net.a.stats().frames_direct;
    let mat_before = net.a.budget().materializations.len();
    assert_eq!(
        net.a.send_frame(2, 0, Kind::Append, &[0xAA; 200]),
        Err(Refusal::Budget)
    );
    assert_eq!(
        net.a.send_frame(2, 0, Kind::Append, &[0xBB; 1_500]),
        Err(Refusal::Budget)
    );
    assert_eq!(net.a.stats().frames_direct, direct_before);
    assert_eq!(net.a.budget().materializations.len(), mat_before);

    net.exchange();
    if let Some(event) = net.b.poll_event() {
        panic!("unexpected event after budget refusal: {event:?}");
    }
    assert_eq!(net.b.stats().lanes_refused, 0);

    // Free budget and send subsequent frames across both size regimes on the same lane 0.
    for res in held.drain(..) {
        net.a.release(res);
    }
    let follow_ups = [vec![0xCCu8; 128], vec![0xDDu8; 1_600], vec![0xEEu8; 64]];
    for frame in &follow_ups {
        net.a.send_frame(2, 0, Kind::Append, frame).unwrap();
    }
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                got.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        got.len() == 1 + follow_ups.len()
    });
    assert_eq!(net.b.stats().lanes_refused, 0);
    assert_eq!(&got[1..], &follow_ups);
}

/// (c) When `write_idle` pushes only a proper prefix (`0 < taken < total`) — whether inside the
/// 20-byte prefix, inside a small coalesced payload (`<= 1 KiB`), or in a large split payload
/// (`> 1 KiB`) — `send_frame` falls back cleanly to `materialize_buffer(total - taken)` with
/// intact wire framing.
#[test]
fn partial_push_in_write_idle_materializes_tail_buffer_with_intact_framing() {
    // Frame sizes crafted against remaining `first_window()` after a 40-byte warmup (`14_208` B):
    // - 927 B payload (947 B wire) leaves `14_208 % 947 == 3` B (partial inside the 20 B prefix)
    // - 500 B payload (520 B wire) leaves `14_208 % 520 == 168` B (partial inside coalesced body)
    // - 2_000 B payload (2_020 B wire) leaves `14_208 % 2_020 == 68` B (partial inside > 1 KiB)
    for payload_len in [927usize, 500, 2_000] {
        let pair = Pair::new();
        let mut wide = limits();
        wide.lane_window = 32;
        wide.lossless_lane_window = 32;
        let mut net =
            connected_spy::<Kept, Kept>(&pair, wide, wide, SpyBudget::new(256 << 20, 8), 256 << 20);

        let warmup = vec![0x42u8; 40];
        net.a.send_frame(2, 0, Kind::Append, &warmup).unwrap();
        let mut received = Vec::new();
        net.until(TURNS, |net| {
            while let Some(event) = net.b.poll_event() {
                if let Event::Frame { frame, .. } = event {
                    received.push(frame.bytes().to_vec());
                    net.b.release(frame);
                }
            }
            received.len() == 1
        });
        assert_eq!(received[0], warmup);
        net.exchange();

        let mat_before = net.a.budget().materializations.len();
        let total_wire = 20 + payload_len;
        let mut sent = Vec::new();
        for seq in 0..100u32 {
            let mut body = vec![u8::try_from((seq % 250) + 1).unwrap(); payload_len];
            body[..4].copy_from_slice(&seq.to_be_bytes());
            net.a.send_frame(2, 0, Kind::Append, &body).unwrap();
            sent.push(body);
            if net.a.budget().materializations.len() > mat_before {
                break;
            }
        }
        assert_eq!(net.a.budget().materializations.len(), mat_before + 1);
        let tail_needed = *net.a.budget().materializations.last().unwrap();
        assert!(
            tail_needed > 0 && tail_needed < total_wire,
            "payload {payload_len}: expected partial push tail in 1..{total_wire}, got {tail_needed}"
        );

        // Also queue one subsequent full frame behind the materialized tail (`taken == 0`).
        let mut trailing = vec![0x99u8; payload_len];
        trailing[..4].copy_from_slice(&0xFFFF_FFFFu32.to_be_bytes());
        net.a.send_frame(2, 0, Kind::Append, &trailing).unwrap();
        sent.push(trailing);
        assert_eq!(*net.a.budget().materializations.last().unwrap(), total_wire);

        net.until(TURNS, |net| {
            while let Some(event) = net.b.poll_event() {
                if let Event::Frame { frame, .. } = event {
                    received.push(frame.bytes().to_vec());
                    net.b.release(frame);
                }
            }
            received.len() == 1 + sent.len()
        });
        assert_eq!(net.b.stats().lanes_refused, 0);
        assert_eq!(&received[1..], &sent);
    }
}

/// Validates `Limits::lossless_lane_window` bounds (`1..=lane_window`).
#[test]
fn lossless_lane_window_validation_enforces_bounds() {
    let pair = Pair::new();
    let now = hyper_sim::Anchor::new().instant(0).unwrap();
    let make = |lossless_lane_window: usize| {
        let mut cfg_limits = limits();
        cfg_limits.lane_window = 8;
        cfg_limits.lossless_lane_window = lossless_lane_window;
        Endpoint::<Kept, Fixed, Book>::new(
            Config {
                tls: hyper_transport::tls::Tls::mutual(
                    &credentials(&pair.pki.root, &pair.one.0, &pair.one.1),
                    true,
                )
                .unwrap(),
                role: Role::Node,
                limits: cfg_limits,
                congestion: Default::default(),
            },
            Fixed::new(64 << 20, 8),
            pair.book(Role::Node, Role::Node),
            now,
        )
    };

    assert_eq!(make(0).err(), Some(Refusal::Configuration));
    assert_eq!(make(9).err(), Some(Refusal::Configuration));
    assert!(make(1).is_ok());
    assert!(make(8).is_ok());
}

/// (d.1) With `lossless_lane_window > 1`, the lane admits `lossless_lane_window` queued frames
/// past what QUIC took, refuses frame `N + 1` with `Refusal::LaneFull`, and emits `Event::LaneRoom`
/// once the queue drops below `lossless_lane_window`.
#[test]
fn lossless_lane_window_greater_than_one_admits_window_and_emits_lane_room_at_threshold() {
    const WINDOW: usize = 4;
    let pair = Pair::new();
    let mut sender_limits = limits();
    sender_limits.lane_window = 16;
    sender_limits.lossless_lane_window = WINDOW;
    let mut net = connected_spy::<Kept, Kept>(
        &pair,
        sender_limits,
        limits(),
        SpyBudget::new(256 << 20, 16),
        256 << 20,
    );

    // Open lane 0 cleanly first.
    let warmup = vec![1u8; 32];
    net.a.send_frame(2, 0, Kind::Append, &warmup).unwrap();
    let mut arrived = Vec::new();
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                arrived.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        arrived.len() == 1
    });
    net.exchange();

    let mat_before = net.a.budget().materializations.len();
    let mut queued = Vec::new();
    let mut seq = 0u32;
    // Saturate QUIC's credit; the first materialized frame sits at queue[0], then WINDOW - 1 more
    // queued frames are admitted, and the (WINDOW + 1)-th queued frame is refused LaneFull.
    let refused = loop {
        let mut body = vec![u8::try_from((seq % 250) + 1).unwrap(); 4_096];
        body[..4].copy_from_slice(&seq.to_be_bytes());
        match net.a.send_frame(2, 0, Kind::Append, &body) {
            Ok(()) => {
                queued.push(body);
                seq += 1;
            }
            Err(err) => break err,
        }
        assert!(seq < 1_000, "the lossless lane never filled");
    };
    assert_eq!(refused, Refusal::LaneFull);
    assert_eq!(
        net.a.budget().materializations.len() - mat_before,
        WINDOW,
        "exact lossless_lane_window frames queued before refusal"
    );
    assert!(
        !events(&mut net.a)
            .iter()
            .any(|ev| matches!(ev, Event::LaneRoom { .. }))
    );

    // Let QUIC drain; once queue drops below WINDOW, Event::LaneRoom arrives and admits 1 frame.
    let mut saw_room = false;
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                arrived.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        for ev in events(&mut net.a) {
            if matches!(
                ev,
                Event::LaneRoom {
                    peer: 2,
                    lane: 0,
                    ..
                }
            ) {
                saw_room = true;
            }
        }
        saw_room
    });

    let mut extra = vec![0x77u8; 4_096];
    extra[..4].copy_from_slice(&seq.to_be_bytes());
    net.a.send_frame(2, 0, Kind::Append, &extra).unwrap();
    queued.push(extra);

    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                arrived.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        arrived.len() == 1 + queued.len()
    });
    assert_eq!(&arrived[1..], &queued);
}

/// [`Mantle`] with `Kind::Append` lossless and `Kind::Get`/`Kind::Snapshot` lossy, to verify
/// `Event::LaneRoom` parity on a mixed-class lane.
struct Mixed;

impl hyper_transport::Classes for Mixed {
    type Class = Class;
    type Kind = Kind;
    type Role = Role;
    const RANKS: u8 = <Mantle as hyper_transport::Classes>::RANKS;
    fn rank(class: Class) -> u8 {
        <Mantle as hyper_transport::Classes>::rank(class)
    }
    fn class_of(kind: Kind, role: Role) -> Option<Class> {
        <Mantle as hyper_transport::Classes>::class_of(kind, role)
    }
    fn frame_bound(class: Class) -> u64 {
        <Mantle as hyper_transport::Classes>::frame_bound(class)
    }
    fn kind_code(kind: Kind) -> u16 {
        <Mantle as hyper_transport::Classes>::kind_code(kind)
    }
    fn kind_of(code: u16) -> Option<Kind> {
        <Mantle as hyper_transport::Classes>::kind_of(code)
    }
    fn lossless(class: Class) -> bool {
        class == Class::Control
    }
}

/// (d.2) On a lane that refused a lossless frame (`lossless_lane_window = 2`) and also queued
/// lossy frames (`lane_window = 8`), `Event::LaneRoom` is suppressed while `queue.len() >= 2`
/// and emitted ONLY once `queue.len() < 2`.
#[test]
fn lossless_lane_room_never_fires_prematurely_on_mixed_lane() {
    let pair = Pair::new();
    let mut sender_limits = limits();
    sender_limits.lane_window = 8;
    sender_limits.lossless_lane_window = 2;
    let mut receiver_limits = limits();
    receiver_limits.lane_window = 1;
    receiver_limits.lossless_lane_window = 1;
    receiver_limits.window_ceiling = hyper_transport::initial_window(hyper_transport::MIN_DATAGRAM);

    let mut net = connected_spy::<Mixed, Mixed>(
        &pair,
        sender_limits,
        receiver_limits,
        SpyBudget::new(256 << 20, 16),
        256 << 20,
    );

    // Warm up lane 0 so the unidirectional stream is open.
    net.a.send_frame(2, 0, Kind::Append, &[0x11; 32]).unwrap();
    let mut arrived = Vec::new();
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                arrived.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        arrived.len() == 1
    });
    net.exchange();

    // 10_000-byte frames (10_020 B wire) against a 12_000 B stream window:
    // frame #1 fits whole into QUIC; frame #2 writes 1_980 B and queues tail (queue len = 1);
    // frame #3 queues whole (queue len = 2 == lossless_lane_window).
    let frame = |tag: u8| vec![tag; 10_000];
    net.a.send_frame(2, 0, Kind::Append, &frame(1)).unwrap();
    net.a.send_frame(2, 0, Kind::Append, &frame(2)).unwrap();
    net.a.send_frame(2, 0, Kind::Append, &frame(3)).unwrap();
    // Next lossless frame must be refused with Refusal::LaneFull (`refused_limit = Some(2)`).
    assert_eq!(
        net.a.send_frame(2, 0, Kind::Append, &frame(9)),
        Err(Refusal::LaneFull)
    );
    // Lossy frames (Class::Request, limit 8) still fit into the lane queue past lossless_lane_window.
    net.a.send_frame(2, 0, Kind::Get, &frame(4)).unwrap();
    net.a.send_frame(2, 0, Kind::Get, &frame(5)).unwrap();

    // Exchange so receiver reads frame #1 (10_020 B) and pauses (`lane_window = 1`), sending one
    // 10_020 B stream credit update that lets sender finish #2 (queue len: 4 -> 3 >= 2).
    net.exchange();
    assert!(
        !events(&mut net.a)
            .iter()
            .any(|ev| matches!(ev, Event::LaneRoom { .. })),
        "queue len 3 >= 2 must not emit Event::LaneRoom"
    );

    // Poll #1 on receiver -> receiver reads #2 -> sends +10_020 B credit -> sender finishes #3
    // (queue len: 3 -> 2 == lossless_lane_window). Still MUST NOT emit Event::LaneRoom!
    let take_one = |net: &mut Net<Endpoint<Mixed, SpyBudget, Book>, Node<Mixed>>,
                    arrived: &mut Vec<Vec<u8>>| {
        for _ in 0..TURNS {
            if let Some(Event::Frame { frame, .. }) = net.b.poll_event() {
                arrived.push(frame.bytes().to_vec());
                net.b.release(frame);
                net.exchange();
                return;
            }
            net.exchange();
        }
        panic!("expected a frame on receiver");
    };
    take_one(&mut net, &mut arrived);
    assert_eq!(arrived.len(), 2);
    assert!(
        !events(&mut net.a)
            .iter()
            .any(|ev| matches!(ev, Event::LaneRoom { .. })),
        "queue len 2 == lossless_lane_window must NOT emit Event::LaneRoom"
    );
    assert_eq!(
        net.a.send_frame(2, 0, Kind::Append, &frame(9)),
        Err(Refusal::LaneFull)
    );

    // Poll #2 on receiver -> receiver reads #3 -> sends +10_020 B credit -> sender finishes #4
    // (queue len: 2 -> 1 < 2). NOW Event::LaneRoom MUST arrive and a lossless frame MUST succeed!
    take_one(&mut net, &mut arrived);
    assert_eq!(arrived.len(), 3);
    assert!(
        events(&mut net.a).iter().any(|ev| matches!(
            ev,
            Event::LaneRoom {
                peer: 2,
                lane: 0,
                ..
            }
        )),
        "queue len 1 < 2 must emit Event::LaneRoom"
    );
    net.a.send_frame(2, 0, Kind::Append, &frame(6)).unwrap();

    // Drain remaining queued frames and verify exact order and intact payloads.
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { frame, .. } = event {
                arrived.push(frame.bytes().to_vec());
                net.b.release(frame);
            }
        }
        arrived.len() == 7
    });
    assert_eq!(
        arrived,
        vec![
            vec![0x11; 32],
            frame(1),
            frame(2),
            frame(3),
            frame(4),
            frame(5),
            frame(6),
        ]
    );
}

/// Transient `materialize_buffer` failures on fresh `LaneId`s leak zero `LaneOut` slots against
/// `Limits::lanes_per_peer` and zero budget bytes, and subsequent sends on new `LaneId`s succeed
/// cleanly once `materialize_buffer` recovers.
#[test]
fn materialize_buffer_failure_on_new_lane_leaks_no_lane_out_slots() {
    let pair = Pair::new();
    let mut narrow = limits();
    narrow.lanes_per_peer = 2;
    let mut net = connected_spy::<Kept, Kept>(
        &pair,
        narrow,
        narrow,
        SpyBudget::failing_materializations(256 << 20, 8, 4),
        256 << 20,
    );
    let baseline_used = net.a.budget().inner.used();

    // Fail `materialize_buffer` on 4 distinct fresh LaneIds (> lanes_per_peer = 2).
    for lane in 0..4u32 {
        assert_eq!(
            net.a.send_frame(2, lane, Kind::Append, b"fail-mat"),
            Err(Refusal::Budget)
        );
        assert_eq!(net.a.budget().inner.used(), baseline_used);
    }
    assert_eq!(net.a.budget().failed_materializations, 4);

    // Once `materialize_buffer` recovers, all `lanes_per_peer = 2` slots remain available.
    net.a.send_frame(2, 10, Kind::Append, b"lane-10").unwrap();
    net.a.send_frame(2, 11, Kind::Append, b"lane-11").unwrap();
    assert_eq!(
        net.a.send_frame(2, 12, Kind::Append, b"lane-12"),
        Err(Refusal::Lanes)
    );

    let mut received = Vec::new();
    net.until(TURNS, |net| {
        while let Some(event) = net.b.poll_event() {
            if let Event::Frame { lane, frame, .. } = event {
                received.push((lane, frame.bytes().to_vec()));
                net.b.release(frame);
            }
        }
        received.len() == 2
    });
    assert!(received.contains(&(10, b"lane-10".to_vec())));
    assert!(received.contains(&(11, b"lane-11".to_vec())));
    assert_eq!(net.b.stats().lanes_refused, 0);
    assert_eq!(net.a.budget().inner.used(), baseline_used);
}
