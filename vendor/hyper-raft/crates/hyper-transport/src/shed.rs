//! Opt-in, timestamped overload shedding for [`crate::Endpoint`].
//!
//! A [`LoadShedder`] is inactive by default (`shed_until: None`). When armed via
//! [`LoadShedder::shed_for`] or [`LoadShedder::shed_until`], non-critical traffic (`rank > 0`) is
//! refused with [`crate::Refusal::Busy`] strictly while `now < shed_until`. Once the caller's
//! `now` reaches `shed_until`, shedding auto-clears even if zero traffic arrives in the interim,
//! so an endpoint can never wedge permanently in shed mode.
//!
//! Highest-urgency traffic (`Classes::rank(class) == 0`, such as Raft heartbeats or SWIM
//! refutations) is unconditionally exempt and is never shed.

use std::time::{Duration, Instant};

use crate::Classes;

/// Highest-urgency traffic class rank (`Classes::rank == 0`), unconditionally exempt from load
/// shedding so consensus heartbeats and membership refutations can never wedge behind shed work.
const CRITICAL_RANK: u8 = 0;
/// Lowest traffic rank eligible for load shedding (`CRITICAL_RANK + 1`).
const MIN_SHED_RANK: u8 = 1;

/// Decision made by [`LoadShedder`] for an operation of a given traffic class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShedDecision {
    /// Admit the operation normally.
    Admit,
    /// Shed the operation with [`crate::Refusal::Busy`].
    Shed,
}

/// Counters recorded by a [`LoadShedder`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShedStats {
    /// Operations shed while overload shedding was active.
    pub shed: u64,
    /// Critical (`rank == 0`) operations admitted while overload shedding was active.
    pub exempted: u64,
    /// Times overload shedding was armed or extended.
    pub activations: u64,
}

/// Adds `delay` to `now`, saturating toward the maximum representable [`Instant`] when
/// `now + delay` overflows the platform clock so extreme durations fail closed instead of open.
fn saturating_add_instant(now: Instant, delay: Duration) -> Instant {
    if let Some(target) = now.checked_add(delay) {
        return target;
    }
    let mut best = now;
    let mut step = delay;
    while let Some(half) = step.checked_div(2) {
        if half.is_zero() {
            break;
        }
        step = half;
        if let Some(next) = best.checked_add(step) {
            best = next;
        }
    }
    best
}

/// Opt-in, sans-io overload shedder driven strictly by caller-passed `now: Instant`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoadShedder {
    /// Deadline until which eligible ranks are shed; `None` when inactive.
    shed_until: Option<Instant>,
    /// Lowest rank eligible for shedding; clamped to at least [`MIN_SHED_RANK`] (`1`).
    min_shed_rank: u8,
    stats: ShedStats,
}

impl Default for LoadShedder {
    fn default() -> Self {
        Self::new()
    }
}

impl LoadShedder {
    /// Creates an inactive [`LoadShedder`] that sheds all non-critical traffic (`rank >= 1`) once
    /// armed.
    pub const fn new() -> Self {
        Self {
            shed_until: None,
            min_shed_rank: MIN_SHED_RANK,
            stats: ShedStats {
                shed: 0,
                exempted: 0,
                activations: 0,
            },
        }
    }

    /// Creates an inactive [`LoadShedder`] that sheds traffic with `rank >= min_rank.max(1)` once
    /// armed. Rank `0` is always exempt even if `min_rank == 0` is passed.
    pub const fn from_rank(min_rank: u8) -> Self {
        let clamped = if min_rank < MIN_SHED_RANK {
            MIN_SHED_RANK
        } else {
            min_rank
        };
        Self {
            shed_until: None,
            min_shed_rank: clamped,
            stats: ShedStats {
                shed: 0,
                exempted: 0,
                activations: 0,
            },
        }
    }

    /// Arms or extends overload shedding for `duration` starting at `now`.
    ///
    /// A zero duration does not arm shedding (and clears any already-expired deadline). When
    /// shedding is already active past `now + duration`, the later deadline is kept.
    pub fn shed_for(&mut self, now: Instant, duration: Duration) {
        if duration.is_zero() {
            self.expire(now);
            return;
        }
        let target = saturating_add_instant(now, duration);
        if target <= now {
            return;
        }
        self.shed_until(target);
    }

    /// Arms or extends overload shedding until `until`.
    pub fn shed_until(&mut self, until: Instant) {
        self.shed_until = Some(match self.shed_until {
            Some(prev) if prev > until => prev,
            _ => until,
        });
        self.stats.activations = self.stats.activations.saturating_add(1);
    }

    /// Immediately clears any active shed window.
    pub fn clear(&mut self) {
        self.shed_until = None;
    }

    /// Clears the stored shed deadline if `now` has reached or passed it.
    pub fn expire(&mut self, now: Instant) {
        if self.shed_until.is_some_and(|until| now >= until) {
            self.shed_until = None;
        }
    }

    /// Whether load shedding is active at `now`.
    ///
    /// Strictly checks `now < shed_until`, so expired shed state clears automatically even when
    /// zero traffic arrived after arming.
    pub fn active(&self, now: Instant) -> bool {
        self.shed_until.is_some_and(|until| now < until)
    }

    /// The stored shed deadline, if any.
    pub const fn expiry(&self) -> Option<Instant> {
        self.shed_until
    }

    /// The lowest traffic rank eligible for shedding (always `>= 1`).
    pub const fn min_shed_rank(&self) -> u8 {
        self.min_shed_rank
    }

    /// Counters accumulated by this shedder.
    pub const fn stats(&self) -> ShedStats {
        self.stats
    }

    /// Decides whether traffic of `class` is admitted or shed at `now`.
    ///
    /// Highest-urgency traffic (`C::rank(class) == 0`) always returns [`ShedDecision::Admit`].
    pub fn decide<C: Classes>(&mut self, class: C::Class, now: Instant) -> ShedDecision {
        self.decide_rank(C::rank(class), now)
    }

    /// Decides whether traffic of `rank` is admitted or shed at `now`.
    ///
    /// Auto-clears `shed_until` once `now >= shed_until`. Rank `0` always returns
    /// [`ShedDecision::Admit`].
    pub fn decide_rank(&mut self, rank: u8, now: Instant) -> ShedDecision {
        let Some(until) = self.shed_until else {
            return ShedDecision::Admit;
        };
        if now >= until {
            self.shed_until = None;
            return ShedDecision::Admit;
        }
        if rank == CRITICAL_RANK {
            self.stats.exempted = self.stats.exempted.saturating_add(1);
            return ShedDecision::Admit;
        }
        if rank < self.min_shed_rank {
            return ShedDecision::Admit;
        }
        self.stats.shed = self.stats.shed.saturating_add(1);
        ShedDecision::Shed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use crate::tls::{CertificateDer, Credentials, PrivateKeyDer, PrivatePkcs8KeyDer, Tls};
    use crate::{
        Acknowledgement, AdmissionLimits, AskQueue, Authenticated, Config, Directory, Endpoint,
        Event, Fixed, Limits, PeerId, Progress, Refusal, StreamCredit, congestion,
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum Class {
        Control,
        Request,
        Bulk,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Kind {
        Vote,
        Append,
        Get,
        Snapshot,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Role {
        Node,
    }

    struct TestClasses;

    impl Classes for TestClasses {
        type Class = Class;
        type Kind = Kind;
        type Role = Role;
        const RANKS: u8 = 3;
        fn rank(class: Class) -> u8 {
            match class {
                Class::Control => 0,
                Class::Request => 1,
                Class::Bulk => 2,
            }
        }
        fn class_of(kind: Kind, _role: Role) -> Option<Class> {
            Some(match kind {
                Kind::Vote | Kind::Append => Class::Control,
                Kind::Get => Class::Request,
                Kind::Snapshot => Class::Bulk,
            })
        }
        fn frame_bound(_class: Class) -> u64 {
            1 << 20
        }
        fn kind_code(kind: Kind) -> u16 {
            match kind {
                Kind::Vote => 1,
                Kind::Append => 2,
                Kind::Get => 3,
                Kind::Snapshot => 4,
            }
        }
        fn kind_of(code: u16) -> Option<Kind> {
            match code {
                1 => Some(Kind::Vote),
                2 => Some(Kind::Append),
                3 => Some(Kind::Get),
                4 => Some(Kind::Snapshot),
                _ => None,
            }
        }
    }

    struct TestDir {
        certs: Vec<(PeerId, Vec<u8>)>,
    }

    impl Directory for TestDir {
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

    type Node = Endpoint<TestClasses, Fixed, TestDir>;

    fn anchor() -> Instant {
        hyper_sim::Anchor::new().instant(0).unwrap()
    }

    fn test_limits() -> Limits {
        Limits {
            admission: AdmissionLimits {
                pending: 4,
                identities: 4,
                connections: 4,
                per_identity: 2,
            },
            streams_per_connection: 16,
            stream_credit: StreamCredit::Fixed,
            ask_queue: AskQueue::Table,
            exchanges: 32,
            lanes_per_peer: 4,
            lane_window: 8,
            lossless_lane_window: 1,
            max_head: 4096,
            window_ceiling: 1 << 20,
            serve_period: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(30),
            keep_alive: None,
            max_responses: 16,
            receive_chunks: 16,
            retry_bytes: None,
            acknowledgement: Acknowledgement::Replies,
            fec_window: None,
        }
    }

    fn make_pair(now: Instant) -> (Node, SocketAddr, Node, SocketAddr) {
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let root = ca_params.self_signed(&ca_key).unwrap().der().to_vec();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);

        let issue = |name: &str| {
            let params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
            let cert = params.signed_by(&key, &issuer).unwrap();
            (cert.der().to_vec(), key.serialize_der())
        };
        let (cert1, key1) = issue("node-1");
        let (cert2, key2) = issue("node-2");
        let certs = vec![(1, cert1.clone()), (2, cert2.clone())];

        let build = |cert: Vec<u8>, key: Vec<u8>, seed: u8| {
            let creds = Credentials {
                chain: vec![CertificateDer::from(cert)],
                key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key)),
                roots: vec![CertificateDer::from(root.clone())],
            };
            let tls = Tls::mutual(&creds, true).unwrap();
            let config = Config {
                tls,
                role: Role::Node,
                limits: test_limits(),
                congestion: congestion::Congestion::default(),
            };
            let mut ep = Endpoint::new_seeded(
                config,
                Fixed::new(16 << 20, 64),
                TestDir {
                    certs: certs.clone(),
                },
                now,
                [seed; 32],
            )
            .unwrap();
            #[cfg(feature = "oracle")]
            ep.set_oracle(true);
            ep
        };

        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 10001);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 10002);
        let mut a = build(cert1, key1, 1);
        let mut b = build(cert2, key2, 2);
        a.connect(now, 2, addr2).unwrap();
        let _ = pump_pair(&mut a, addr1, &mut b, addr2, now);
        (a, addr1, b, addr2)
    }

    fn pump_pair(
        a: &mut Node,
        addr_a: SocketAddr,
        b: &mut Node,
        addr_b: SocketAddr,
        now: Instant,
    ) -> (Vec<Event<TestClasses>>, Vec<Event<TestClasses>>) {
        let mut buf = Vec::new();
        let mut ev_a = Vec::new();
        let mut ev_b = Vec::new();
        for _ in 0..64 {
            let mut moved = false;
            while let Some(tx) = a.poll_transmit(now, &mut buf) {
                b.handle_datagram(now, addr_a, tx.ecn, &buf);
                moved = true;
            }
            while let Some(tx) = b.poll_transmit(now, &mut buf) {
                a.handle_datagram(now, addr_b, tx.ecn, &buf);
                moved = true;
            }
            while let Some(ev) = a.poll_event() {
                ev_a.push(ev);
                moved = true;
            }
            while let Some(ev) = b.poll_event() {
                ev_b.push(ev);
                moved = true;
            }
            if !moved {
                break;
            }
        }
        (ev_a, ev_b)
    }

    #[test]
    fn load_shedder_defaults_inactive_exempts_rank_zero_and_auto_expires_without_traffic() {
        let t0 = anchor();
        let mut shedder = LoadShedder::default();
        assert!(!shedder.active(t0));
        assert_eq!(shedder.expiry(), None);
        assert_eq!(shedder.min_shed_rank(), 1);
        assert_eq!(
            shedder.decide::<TestClasses>(Class::Request, t0),
            ShedDecision::Admit
        );

        // Even from_rank(0) clamps to min_shed_rank = 1 so rank 0 is never shed.
        let mut clamped = LoadShedder::from_rank(0);
        assert_eq!(clamped.min_shed_rank(), 1);
        clamped.shed_for(t0, Duration::from_secs(5));
        assert!(clamped.active(t0));
        assert_eq!(
            clamped.decide::<TestClasses>(Class::Control, t0),
            ShedDecision::Admit
        );
        assert_eq!(
            clamped.decide::<TestClasses>(Class::Request, t0),
            ShedDecision::Shed
        );
        assert_eq!(
            clamped.decide::<TestClasses>(Class::Bulk, t0),
            ShedDecision::Shed
        );
        assert_eq!(clamped.stats().exempted, 1);
        assert_eq!(clamped.stats().shed, 2);
        assert_eq!(clamped.stats().activations, 1);

        // Auto-expires strictly on clock advance with ZERO intervening traffic!
        let mut silent = LoadShedder::new();
        silent.shed_for(t0, Duration::from_secs(5));
        assert!(silent.active(t0 + Duration::from_secs(4)));
        assert!(!silent.active(t0 + Duration::from_secs(5)));
        assert_eq!(
            silent.decide::<TestClasses>(Class::Request, t0 + Duration::from_secs(5)),
            ShedDecision::Admit
        );
        assert_eq!(silent.expiry(), None);

        // Selective rank shedding (from_rank(2)): rank 0 and 1 pass, rank 2 sheds.
        let mut bulk_only = LoadShedder::from_rank(2);
        bulk_only.shed_for(t0, Duration::from_secs(5));
        assert_eq!(
            bulk_only.decide::<TestClasses>(Class::Control, t0),
            ShedDecision::Admit
        );
        assert_eq!(
            bulk_only.decide::<TestClasses>(Class::Request, t0),
            ShedDecision::Admit
        );
        assert_eq!(
            bulk_only.decide::<TestClasses>(Class::Bulk, t0),
            ShedDecision::Shed
        );
        bulk_only.clear();
        assert!(!bulk_only.active(t0));
    }

    #[test]
    fn endpoint_sheds_non_critical_with_busy_exempts_rank_zero_and_auto_expires() {
        let t0 = anchor();
        let (mut a, addr_a, mut b, addr_b) = make_pair(t0);
        let progress = Progress::new(Duration::from_secs(2)).unwrap();

        assert!(!b.shed_active(t0));

        // Arm shedding on B for 5s.
        b.shed_for(t0, Duration::from_secs(5));
        assert!(b.shed_active(t0));
        assert!(b.shed_active(t0 + Duration::from_secs(4)));

        // Outbound local calls on shedding endpoint B: rank > 0 -> Busy, rank == 0 -> Ok.
        assert_eq!(
            b.open(t0, 1, Kind::Get, b"get", None, progress),
            Err(Refusal::Busy)
        );
        assert_eq!(
            b.send_frame(1, 1, Kind::Snapshot, b"snap"),
            Err(Refusal::Busy)
        );
        let local_vote = b.open(t0, 1, Kind::Vote, b"vote", None, progress).unwrap();
        b.end(local_vote);
        let _ = pump_pair(&mut a, addr_a, &mut b, addr_b, t0);

        // Inbound rank == 1 (Request) from A to B is shed over the wire with Refusal::Busy,
        // while B emits no Request event.
        let req_id = a
            .open(t0, 2, Kind::Get, b"get-key", None, progress)
            .unwrap();
        let (ev_a, ev_b) = pump_pair(&mut a, addr_a, &mut b, addr_b, t0);
        assert!(
            ev_a.iter().any(|ev| matches!(
                ev,
                Event::Refused {
                    exchange,
                    refusal: Refusal::Busy,
                    by_peer: true,
                } if *exchange == req_id
            )),
            "expected Refusal::Busy from peer, got {ev_a:?}"
        );
        assert!(
            !ev_b.iter().any(|ev| matches!(ev, Event::Request { .. })),
            "shed request must not reach server owner: {ev_b:?}"
        );

        // Inbound rank == 0 (Control) from A to B MUST still pass and complete cleanly!
        let vote_id = a
            .open(t0, 2, Kind::Vote, b"vote-req", None, progress)
            .unwrap();
        let (_, ev_b) = pump_pair(&mut a, addr_a, &mut b, addr_b, t0);
        let server_vote = ev_b.iter().find_map(|ev| match ev {
            Event::Request {
                exchange,
                kind: Kind::Vote,
                ..
            } => Some(*exchange),
            _ => None,
        });
        let server_vote = server_vote.expect("rank == 0 Vote must never be shed");
        b.reply(server_vote, b"vote-ok", None).unwrap();
        b.end(server_vote);
        let (ev_a, _) = pump_pair(&mut a, addr_a, &mut b, addr_b, t0);
        assert!(
            ev_a.iter()
                .any(|ev| matches!(ev, Event::Reply { exchange, .. } if *exchange == vote_id)),
            "expected Reply for rank == 0 Vote, got {ev_a:?}"
        );
        a.end(vote_id);

        // Inbound lanes: rank == 2 (Snapshot) is dropped while rank == 0 (Append) passes.
        let dropped_before = b.stats().frames_dropped;
        a.send_frame(2, 1, Kind::Snapshot, b"bulk-snap").unwrap();
        a.send_frame(2, 0, Kind::Append, b"raft-append").unwrap();
        let (_, ev_b) = pump_pair(&mut a, addr_a, &mut b, addr_b, t0);
        assert!(
            b.stats().frames_dropped > dropped_before,
            "bulk lane frame should be shed"
        );
        let mut saw_append = false;
        for ev in ev_b {
            if let Event::Frame { kind, frame, .. } = ev {
                assert_eq!(
                    kind,
                    Kind::Append,
                    "bulk Snapshot frame should not be delivered"
                );
                saw_append = true;
                b.release(frame);
            }
        }
        assert!(saw_append, "rank == 0 Append frame must be delivered");

        // Advance clock past shed_until (t0 + 5s) with ZERO traffic: auto-clears!
        let t_expired = t0 + Duration::from_secs(5);
        assert!(!b.shed_active(t_expired));
        let req2 = a
            .open(t_expired, 2, Kind::Get, b"after-expiry", None, progress)
            .unwrap();
        let (_, ev_b) = pump_pair(&mut a, addr_a, &mut b, addr_b, t_expired);
        let server_req2 = ev_b.iter().find_map(|ev| match ev {
            Event::Request {
                exchange,
                kind: Kind::Get,
                ..
            } => Some(*exchange),
            _ => None,
        });
        let server_req2 = server_req2.expect("rank > 0 Request must pass after auto-expiry");
        b.reply(server_req2, b"ok", None).unwrap();
        b.end(server_req2);
        let (ev_a, _) = pump_pair(&mut a, addr_a, &mut b, addr_b, t_expired);
        assert!(
            ev_a.iter()
                .any(|ev| matches!(ev, Event::Reply { exchange, .. } if *exchange == req2))
        );
        a.end(req2);

        // Custom set_load_shedder(from_rank(2)): rank 1 passes while rank 2 sheds.
        b.set_load_shedder(LoadShedder::from_rank(2));
        b.shed_for(t_expired, Duration::from_secs(5));
        let req3 = a
            .open(t_expired, 2, Kind::Get, b"req-ok", None, progress)
            .unwrap();
        let bulk = a
            .open(t_expired, 2, Kind::Snapshot, b"bulk-shed", None, progress)
            .unwrap();
        let (ev_a, ev_b) = pump_pair(&mut a, addr_a, &mut b, addr_b, t_expired);
        assert!(ev_b.iter().any(|ev| matches!(
            ev,
            Event::Request {
                kind: Kind::Get,
                ..
            }
        )));
        assert!(ev_a.iter().any(|ev| matches!(
            ev,
            Event::Refused {
                exchange,
                refusal: Refusal::Busy,
                by_peer: true,
            } if *exchange == bulk
        )));
        a.end(req3);

        #[cfg(feature = "oracle")]
        {
            assert_eq!(a.oracle_mismatches(), 0);
            assert_eq!(b.oracle_mismatches(), 0);
        }
    }

    #[test]
    fn burst_of_shed_requests_never_congests_exchange_table_or_blocks_rank_zero() {
        let t0 = anchor();
        let (mut a, addr_a, mut b, addr_b) = make_pair(t0);
        let progress = Progress::new(Duration::from_secs(2)).unwrap();

        b.shed_for(t0, Duration::from_secs(5));
        let mut buf = Vec::new();
        let mut shed_ids = Vec::new();

        // Send 40 rank == 1 requests (> Limits::exchanges = 32) in bursts WITHOUT polling B's events.
        for batch in 0..4 {
            for _ in 0..10 {
                let id = a.open(t0, 2, Kind::Get, b"burst", None, progress).unwrap();
                shed_ids.push(id);
            }
            for _ in 0..32 {
                let mut moved = false;
                while let Some(tx) = a.poll_transmit(t0, &mut buf) {
                    b.handle_datagram(t0, addr_a, tx.ecn, &buf);
                    moved = true;
                }
                while let Some(tx) = b.poll_transmit(t0, &mut buf) {
                    a.handle_datagram(t0, addr_b, tx.ecn, &buf);
                    moved = true;
                }
                while let Some(ev) = a.poll_event() {
                    if let Event::Refused {
                        refusal, by_peer, ..
                    } = ev
                    {
                        assert_eq!(refusal, Refusal::Busy, "batch {batch}");
                        assert!(by_peer);
                    }
                    moved = true;
                }
                if !moved {
                    break;
                }
            }
        }
        assert_eq!(b.stats().exchanges, 0);
        assert_eq!(b.stats().events, 0);
        assert_eq!(b.load_shedder().stats().shed, 40);

        // Now send a rank == 0 Vote: arrives as the very first event on B with zero shed backlog!
        let vote = a.open(t0, 2, Kind::Vote, b"hb", None, progress).unwrap();
        let (_, ev_b) = pump_pair(&mut a, addr_a, &mut b, addr_b, t0);
        assert_eq!(
            ev_b.len(),
            1,
            "only rank == 0 Request should wait on B: {ev_b:?}"
        );
        assert!(matches!(
            ev_b[0],
            Event::Request {
                kind: Kind::Vote,
                ..
            }
        ));
        a.end(vote);

        #[cfg(feature = "oracle")]
        {
            assert_eq!(a.oracle_mismatches(), 0);
            assert_eq!(b.oracle_mismatches(), 0);
        }
    }

    #[test]
    fn load_shedder_duration_max_saturates_and_fails_closed() {
        let t0 = anchor();
        let mut shedder = LoadShedder::new();
        shedder.shed_for(t0, Duration::MAX);
        assert!(
            shedder.active(t0),
            "Duration::MAX shed must fail closed, not stay inactive"
        );
        assert!(shedder.expiry().is_some_and(|until| until > t0));
        assert_eq!(shedder.decide_rank(1, t0), ShedDecision::Shed);
        assert_eq!(shedder.decide_rank(0, t0), ShedDecision::Admit);
    }

    #[test]
    fn endpoint_send_frame_at_auto_clears_expired_shed_and_stays_monotonic() {
        let t0 = anchor();
        let (mut a, _addr_a, _b, _addr_b) = make_pair(t0);
        let shed_until = t0 + Duration::from_secs(5);

        // Arm shedding for 5s; rank > 0 is refused while rank == 0 passes before expiry.
        a.shed_for(t0, Duration::from_secs(5));
        assert_eq!(
            a.send_frame_at(t0 + Duration::from_secs(1), 2, 1, Kind::Snapshot, b"shed"),
            Err(Refusal::Busy)
        );
        a.send_frame_at(t0 + Duration::from_secs(1), 2, 0, Kind::Append, b"crit")
            .unwrap();

        // At `shed_until` with ZERO prior `handle_timeout` or `handle_datagram`, `send_frame_at`
        // auto-clears the expired shed window and admits non-critical work immediately.
        a.send_frame_at(shed_until, 2, 1, Kind::Snapshot, b"after-expiry")
            .unwrap();
        assert_eq!(a.load_shedder().expiry(), None);
        assert!(!a.shed_active(shed_until));

        // Advance `core.now` to `t0 + 6s`, install a shedder expiring at `t0 + 5s`, and pass a
        // stale earlier timestamp `t0 + 1s`: monotonic `core.now.max(now)` (`t0 + 6s`) must still
        // admit and clear the expired shedder instead of regressing to `t0 + 1s`.
        let t6 = t0 + Duration::from_secs(6);
        a.send_frame_at(t6, 2, 1, Kind::Snapshot, b"advance-clock")
            .unwrap();
        let mut stale_shedder = LoadShedder::new();
        stale_shedder.shed_until(shed_until);
        a.set_load_shedder(stale_shedder);
        a.send_frame_at(
            t0 + Duration::from_secs(1),
            2,
            1,
            Kind::Snapshot,
            b"stale-timestamp",
        )
        .unwrap();
        assert_eq!(a.load_shedder().expiry(), None);

        #[cfg(feature = "oracle")]
        assert_eq!(a.oracle_mismatches(), 0);
    }
}
