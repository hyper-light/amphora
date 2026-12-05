//! Short-lived SPIFFE identities from the embedded CA, verified by rustls-webpki at a stated clock,
//! swapped live, and held to the role matrix (docs/design/DISTRIBUTED.md, item 14.7; S14.7.1 to
//! S14.7.3 and its acceptance criteria): rotation under concurrent verification loses nothing, a
//! gateway's real certificate is refused Raft and chunk writes, an SVID that expired while its node
//! was partitioned is refused until the CA issues it a fresh one, and every malformed or forged
//! identity is refused at the boundary with a typed error.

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

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use amphora::identity::embedded_ca::{CaConfig, EmbeddedCa, KeySeed};
use amphora::identity::rbac::{AuthRefusal, ClusterOp, authorize};
use amphora::identity::rotator::Rotator;
use amphora::identity::spiffe::{
    NodeRole, SpiffeId, SpiffeIdError, TrustBundle, TrustDomain, VerifiedSpiffePeer,
};
use amphora::identity::workload::{SpiffeWorkloadSource, WorkloadUpdate};
use amphora::identity::{IdentityError, IdentitySource, Svid, SvidRequest};
use hyper_tls::pki_types::CertificateDer;

/// 2026-05-28T20:26:40Z: the simulated clock every scenario starts from.
const T0: u64 = 1_780_000_000;
/// The aggressive SVID lifetime the acceptance criteria test rotation at (60 s).
const SVID_TTL_S: u64 = 60;
/// S14.7.1 rotates every 30 s: half the SVID lifetime, so a peer's previous SVID is still valid.
const ROTATE_EVERY_S: u64 = 30;
const DOMAIN: &str = "amphora.test";

fn domain() -> TrustDomain {
    TrustDomain::parse(DOMAIN).unwrap()
}

fn seed(byte: u8) -> KeySeed {
    KeySeed::new([byte; 32])
}

/// A CA whose root and first intermediate cover a day from `T0`.
fn ca(seed_base: u8) -> EmbeddedCa {
    EmbeddedCa::bootstrap(CaConfig {
        trust_domain: domain(),
        root_seed: seed(seed_base),
        intermediate_seed: seed(seed_base.wrapping_add(1)),
        leaf_key_secret: seed(seed_base.wrapping_add(2)),
        not_before_secs: T0,
        root_not_after_secs: T0 + 30 * 86_400,
        intermediate_not_after_secs: T0 + 86_400,
        svid_ttl_secs: SVID_TTL_S,
    })
    .unwrap()
}

fn id(role: &str, cell: u32, node: u64) -> SpiffeId {
    SpiffeId::parse(&format!(
        "spiffe://{DOMAIN}/cell/{cell}/role/{role}/node/{node}"
    ))
    .unwrap()
}

fn issue(ca: &mut EmbeddedCa, id: &SpiffeId, now_secs: u64) -> Svid {
    ca.svid(&SvidRequest {
        id: id.clone(),
        now_secs,
    })
    .unwrap()
}

/// What a node publishes at one rotation: the bundle it verifies peers with, and the chain a peer
/// presents at `now_secs` along with the chain that peer presented one rotation earlier (a
/// connection opened then is still live).
struct Credentials {
    bundle: TrustBundle,
    now_secs: u64,
    presented: Vec<CertificateDer<'static>>,
    previous: Vec<CertificateDer<'static>>,
}

fn percentile(sorted: &[Duration], per_mille: usize) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    sorted[(sorted.len() - 1) * per_mille / 1000]
}

/// S14.7.1: 120 rotations (leaf every 30 s of simulated time, intermediate every fourth) while 8
/// threads verify the current and the previous generation's chains: 0 verification failures, 0
/// dropped connections, every reader sees every rotation, and `reloads_total` counts exactly the
/// rotations made.
#[test]
fn s14_7_1_live_rotation_soak_loses_no_verification_and_counts_every_reload() {
    const ROTATIONS: u64 = 120;
    const READERS: usize = 8;
    let mut ca = ca(10);
    let node = id("log", 7, 42);
    let mut previous = issue(&mut ca, &node, T0).chain;
    let rotator = Arc::new(Rotator::new(Credentials {
        bundle: ca.trust_bundle().unwrap(),
        now_secs: T0,
        presented: previous.clone(),
        previous: previous.clone(),
    }));
    let stop = Arc::new(AtomicBool::new(false));
    let seen: Arc<Vec<AtomicU64>> = Arc::new((0..READERS).map(|_| AtomicU64::new(0)).collect());

    let readers: Vec<_> = (0..READERS)
        .map(|index| {
            let mut reader = Rotator::reader(&rotator).unwrap();
            let stop = Arc::clone(&stop);
            let seen = Arc::clone(&seen);
            std::thread::spawn(move || {
                let mut failures = 0_u64;
                let mut dropped = 0_u64;
                let mut verified = 0_u64;
                let mut generations = BTreeSet::new();
                let mut latencies = Vec::new();
                loop {
                    let finished = stop.load(Ordering::Acquire);
                    let generation = {
                        let credentials = reader.current().unwrap();
                        let started = Instant::now();
                        let fresh = credentials
                            .bundle
                            .verify(&credentials.presented, credentials.now_secs);
                        latencies.push(started.elapsed());
                        match fresh {
                            Ok(peer) if peer.role() == NodeRole::Log && peer.node_id() == 42 => {}
                            _ => failures += 1,
                        }
                        if credentials
                            .bundle
                            .verify(&credentials.previous, credentials.now_secs)
                            .is_err()
                        {
                            dropped += 1;
                        }
                        verified += 2;
                        reader.generation()
                    };
                    generations.insert(generation);
                    // Generations verified so far: the main thread publishes the next one only
                    // after every reader verified this one.
                    seen[index].store(generation + 1, Ordering::Release);
                    if finished {
                        break;
                    }
                }
                latencies.sort();
                (failures, dropped, verified, generations, latencies)
            })
        })
        .collect();

    let mut rotation_latencies = Vec::new();
    // Waits until every reader verified `generations` generations; a reader that ended early
    // (it panicked: readers end only after `stop`) fails the test instead of hanging it.
    let all_verified = |generations: u64, readers: &[std::thread::JoinHandle<_>]| {
        while seen.iter().any(|g| g.load(Ordering::Acquire) < generations) {
            assert!(
                !readers.iter().any(|r| r.is_finished()),
                "a reader ended early"
            );
            std::thread::yield_now();
        }
    };
    // Program order makes a rotation visible to a reader on the rotating thread at once.
    let mut probe = Rotator::reader(&rotator).unwrap();
    for rotation in 1..=ROTATIONS {
        all_verified(rotation, &readers);
        let now = T0 + rotation * ROTATE_EVERY_S;
        if rotation % 4 == 0 {
            ca.rotate_intermediate(
                seed(100_u8.wrapping_add(u8::try_from(rotation).unwrap())),
                now,
                now + 3_600,
            )
            .unwrap();
        }
        let svid = issue(&mut ca, &node, now);
        let started = Instant::now();
        let generation = rotator
            .rotate(Credentials {
                bundle: ca.trust_bundle().unwrap(),
                now_secs: now,
                presented: svid.chain.clone(),
                previous: std::mem::replace(&mut previous, svid.chain),
            })
            .unwrap();
        rotation_latencies.push(started.elapsed());
        assert_eq!(generation, rotation);
        assert_eq!(probe.current().unwrap().now_secs, now);
        assert_eq!(probe.generation(), rotation);
    }
    all_verified(ROTATIONS + 1, &readers);
    stop.store(true, Ordering::Release);

    let mut total_verified = 0;
    let mut all_latencies = Vec::new();
    for reader in readers {
        let (failures, dropped, verified, generations, latencies) = reader.join().unwrap();
        assert_eq!(failures, 0, "verification failures");
        assert_eq!(dropped, 0, "dropped connections");
        assert_eq!(
            generations.len() as u64,
            ROTATIONS + 1,
            "a reader missed a rotation"
        );
        total_verified += verified;
        all_latencies.extend(latencies);
    }
    assert_eq!(rotator.reloads_total(), ROTATIONS);
    all_latencies.sort();
    rotation_latencies.sort();
    println!(
        "S14.7.1: {ROTATIONS} rotations, {READERS} readers, {total_verified} verifications; \
         verify p50 {:?} p99 {:?}; rotate p50 {:?} p99 {:?}",
        percentile(&all_latencies, 500),
        percentile(&all_latencies, 990),
        percentile(&rotation_latencies, 500),
        percentile(&rotation_latencies, 990),
    );
}

/// Concurrent rotators: 8 threads rotating 50 times each take every generation 1..=400 exactly
/// once, `reloads_total` ends at 400, and the snapshot a reader then sees is the one whose rotation
/// took generation 400: no lost, doubled or mismatched reload.
#[test]
fn concurrent_rotations_each_take_one_generation_with_its_snapshot() {
    const WRITERS: u64 = 8;
    const EACH: u64 = 50;
    let rotator = Arc::new(Rotator::new(u64::MAX));
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let rotator = Arc::clone(&rotator);
            std::thread::spawn(move || {
                (0..EACH)
                    .map(|i| {
                        let value = writer * EACH + i;
                        (rotator.rotate(value).unwrap(), value)
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut taken: Vec<(u64, u64)> = writers
        .into_iter()
        .flat_map(|writer| writer.join().unwrap())
        .collect();
    taken.sort_unstable();
    let generations: Vec<u64> = taken.iter().map(|(generation, _)| *generation).collect();
    assert_eq!(generations, (1..=WRITERS * EACH).collect::<Vec<_>>());
    assert_eq!(rotator.reloads_total(), WRITERS * EACH);
    let mut reader = Rotator::reader(&rotator).unwrap();
    assert_eq!(reader.generation(), WRITERS * EACH);
    assert_eq!(**reader.current().unwrap(), taken.last().unwrap().1);
}

/// S14.7.2: a real certificate the CA minted for `role/gateway`, verified by rustls-webpki, is
/// refused Raft AppendEntries, Raft votes and chunk writes with `RoleNotAuthorized`; a log node's
/// certificate is allowed the same Raft operations.
#[test]
fn s14_7_2_gateway_svid_is_refused_raft_and_chunk_writes() {
    let mut ca = ca(20);
    let bundle = ca.trust_bundle().unwrap();
    let gateway = issue(&mut ca, &id("gateway", 3, 9), T0);
    let peer = bundle.verify(&gateway.chain, T0).unwrap();
    assert_eq!(peer.role(), NodeRole::Gateway);
    assert_eq!((peer.cell_id(), peer.node_id()), (3, 9));
    assert_eq!(peer.trust_domain().as_str(), DOMAIN);

    for op in [
        ClusterOp::RaftAppendEntries,
        ClusterOp::RaftVote,
        ClusterOp::ChunkWrite,
    ] {
        match authorize(&peer, op) {
            Err(AuthRefusal::RoleNotAuthorized {
                peer: refused,
                op: refused_op,
            }) => {
                assert_eq!(refused, peer);
                assert_eq!(refused_op, op);
            }
            other => panic!("{op:?} by a gateway: {other:?}"),
        }
    }
    assert_eq!(authorize(&peer, ClusterOp::MetaRead), Ok(()));

    let log = issue(&mut ca, &id("log", 3, 10), T0);
    let log_peer = bundle.verify(&log.chain, T0).unwrap();
    assert_eq!(authorize(&log_peer, ClusterOp::RaftAppendEntries), Ok(()));
    assert_eq!(authorize(&log_peer, ClusterOp::RaftVote), Ok(()));
}

/// The role matrix, written out here by hand from DISTRIBUTED.md 14.7 and 15.1 as the oracle:
/// every (role, operation) pair is allowed exactly where this table says.
#[test]
fn role_matrix_allows_exactly_the_least_privilege_table() {
    use ClusterOp::*;
    // Rows: All, Gateway, Resolver, Log, Cache, Chunk.
    let table: [(ClusterOp, [bool; 6]); 9] = [
        (RaftAppendEntries, [true, false, false, true, false, false]),
        (RaftVote, [true, false, false, true, false, false]),
        (MetaRead, [true, true, true, true, true, true]),
        (MetaWrite, [true, true, false, true, false, false]),
        (ResolveConflicts, [true, true, false, false, false, false]),
        (LogRead, [true, false, true, true, false, false]),
        (ChunkRead, [true, false, false, true, true, true]),
        (ChunkWrite, [true, false, false, true, false, true]),
        (CacheRead, [true, true, false, false, true, false]),
    ];
    let roles = ["all", "gateway", "resolver", "log", "cache", "chunk"];
    let mut ca = ca(30);
    let bundle = ca.trust_bundle().unwrap();
    let peers: Vec<VerifiedSpiffePeer> = roles
        .iter()
        .enumerate()
        .map(|(n, role)| {
            let svid = issue(&mut ca, &id(role, 1, n as u64), T0);
            bundle.verify(&svid.chain, T0).unwrap()
        })
        .collect();
    let mut refusals = 0;
    for (op, allowed) in table {
        for (peer, allow) in peers.iter().zip(allowed) {
            let got = authorize(peer, op);
            if allow {
                assert_eq!(got, Ok(()), "{:?} {op:?}", peer.role());
            } else {
                assert_eq!(
                    got,
                    Err(AuthRefusal::RoleNotAuthorized {
                        peer: peer.clone(),
                        op
                    }),
                    "{:?} {op:?}",
                    peer.role()
                );
                refusals += 1;
            }
        }
    }
    assert_eq!(refusals, 26);
}

/// S14.7.3: a node partitioned past its SVID's not-after is refused by rustls-webpki's expiry
/// check when it heals, and accepted again once the CA issues it a fresh SVID. The validity window
/// is inclusive at both ends (RFC 5280 4.1.2.5).
#[test]
fn s14_7_3_expired_svid_after_partition_heal_is_refused_until_refreshed() {
    let mut ca = ca(40);
    let bundle = ca.trust_bundle().unwrap();
    let node = id("chunk", 2, 77);
    let stale = issue(&mut ca, &node, T0);
    assert_eq!(stale.not_after_secs, T0 + SVID_TTL_S);

    assert!(bundle.verify(&stale.chain, T0 + SVID_TTL_S).is_ok());
    let healed_at = T0 + SVID_TTL_S + 1;
    assert_eq!(
        bundle.verify(&stale.chain, healed_at),
        Err(IdentityError::Expired)
    );
    assert_eq!(
        bundle.verify(&stale.chain, T0 - 1),
        Err(IdentityError::NotYetValid)
    );

    let fresh = issue(&mut ca, &node, healed_at);
    let peer = bundle.verify(&fresh.chain, healed_at).unwrap();
    assert_eq!((peer.role(), peer.node_id()), (NodeRole::Chunk, 77));
    assert_eq!(
        bundle.verify(&stale.chain, healed_at),
        Err(IdentityError::Expired)
    );
}

#[test]
fn spiffe_id_parser_round_trips_every_role() {
    for (text, role) in [
        ("all", NodeRole::All),
        ("gateway", NodeRole::Gateway),
        ("resolver", NodeRole::Resolver),
        ("log", NodeRole::Log),
        ("cache", NodeRole::Cache),
        ("chunk", NodeRole::Chunk),
    ] {
        let uri =
            format!("spiffe://{DOMAIN}/cell/4294967295/role/{text}/node/18446744073709551615");
        let parsed = SpiffeId::parse(&uri).unwrap();
        assert_eq!(parsed.role(), role);
        assert_eq!(parsed.cell_id(), u32::MAX);
        assert_eq!(parsed.node_id(), u64::MAX);
        assert_eq!(parsed.to_uri(), uri);
    }
}

#[test]
fn spiffe_id_parser_refuses_malformed_uris_with_typed_errors() {
    let long_domain = "a".repeat(256);
    let long_uri = format!(
        "spiffe://{DOMAIN}/cell/1/role/log/node/{}",
        "1".repeat(2048)
    );
    let cases: Vec<(String, SpiffeIdError)> = vec![
        (long_uri, SpiffeIdError::TooLong),
        (
            "https://amphora.test/cell/1/role/log/node/1".into(),
            SpiffeIdError::Scheme,
        ),
        (
            "SPIFFE://amphora.test/cell/1/role/log/node/1".into(),
            SpiffeIdError::Scheme,
        ),
        (
            "spiffe:///cell/1/role/log/node/1".into(),
            SpiffeIdError::TrustDomainEmpty,
        ),
        (
            format!("spiffe://{long_domain}/cell/1/role/log/node/1"),
            SpiffeIdError::TrustDomainTooLong,
        ),
        (
            "spiffe://Amphora.test/cell/1/role/log/node/1".into(),
            SpiffeIdError::TrustDomainChar,
        ),
        (
            "spiffe://amphora.test:443/cell/1/role/log/node/1".into(),
            SpiffeIdError::TrustDomainChar,
        ),
        (
            "spiffe://user@amphora.test/cell/1/role/log/node/1".into(),
            SpiffeIdError::TrustDomainChar,
        ),
        (
            "spiffe://amphora.test/cell/1/role/../node/1".into(),
            SpiffeIdError::DotSegment,
        ),
        (
            "spiffe://amphora.test/cell/1/role/./node/1".into(),
            SpiffeIdError::DotSegment,
        ),
        (
            "spiffe://amphora.test/cell//role/log/node/1".into(),
            SpiffeIdError::EmptySegment,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node/1/".into(),
            SpiffeIdError::EmptySegment,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node/1?x=1".into(),
            SpiffeIdError::SegmentChar,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node/1#f".into(),
            SpiffeIdError::SegmentChar,
        ),
        (
            "spiffe://amphora.test/cell/1/role/l%6Fg/node/1".into(),
            SpiffeIdError::SegmentChar,
        ),
        (
            "spiffe://amphora.test/cell/1/role/lo\u{0}g/node/1".into(),
            SpiffeIdError::SegmentChar,
        ),
        (
            "spiffe://amphora.test/cell/1/role/lo\ng/node/1".into(),
            SpiffeIdError::SegmentChar,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node".into(),
            SpiffeIdError::Shape,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node/1/extra/2".into(),
            SpiffeIdError::Shape,
        ),
        ("spiffe://amphora.test".into(), SpiffeIdError::Shape),
        (
            "spiffe://amphora.test/cells/1/role/log/node/1".into(),
            SpiffeIdError::Label,
        ),
        (
            "spiffe://amphora.test/cell/1/roles/log/node/1".into(),
            SpiffeIdError::Label,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/nodes/1".into(),
            SpiffeIdError::Label,
        ),
        (
            "spiffe://amphora.test/cell/1/role/admin/node/1".into(),
            SpiffeIdError::UnknownRole,
        ),
        (
            "spiffe://amphora.test/cell/1/role/Log/node/1".into(),
            SpiffeIdError::UnknownRole,
        ),
        (
            "spiffe://amphora.test/cell/01/role/log/node/1".into(),
            SpiffeIdError::Number,
        ),
        (
            "spiffe://amphora.test/cell/4294967296/role/log/node/1".into(),
            SpiffeIdError::Number,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node/-1".into(),
            SpiffeIdError::Number,
        ),
        (
            "spiffe://amphora.test/cell/1/role/log/node/18446744073709551616".into(),
            SpiffeIdError::Number,
        ),
        (
            "spiffe://amphora.test/cell/x/role/log/node/1".into(),
            SpiffeIdError::Number,
        ),
    ];
    for (uri, expected) in cases {
        assert_eq!(SpiffeId::parse(&uri), Err(expected), "{uri:?}");
    }
}

/// An independent authority (rcgen's encoder and key, not the embedded CA's) to forge
/// certificates with arbitrary SANs; trusting it lets the SAN boundary itself be attacked.
struct Forger {
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    root: CertificateDer<'static>,
}

impl Forger {
    fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let root = params.self_signed(&key).unwrap().der().clone();
        Self {
            issuer: rcgen::Issuer::new(params, key),
            root,
        }
    }

    fn leaf(&self, sans: Vec<rcgen::SanType>) -> Vec<CertificateDer<'static>> {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.subject_alt_names = sans;
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        vec![params.signed_by(&key, &self.issuer).unwrap().der().clone()]
    }

    fn bundle(&self) -> TrustBundle {
        TrustBundle::new(domain(), std::slice::from_ref(&self.root)).unwrap()
    }
}

fn uri(text: &str) -> rcgen::SanType {
    rcgen::SanType::URI(text.try_into().unwrap())
}

#[test]
fn independently_encoded_svid_parses_to_the_same_identity() {
    let forger = Forger::new();
    let chain = forger.leaf(vec![
        rcgen::SanType::DnsName("node.amphora.test".try_into().unwrap()),
        uri("spiffe://amphora.test/cell/5/role/resolver/node/11"),
    ]);
    let peer = forger.bundle().verify(&chain, T0).unwrap();
    assert_eq!(
        (peer.role(), peer.cell_id(), peer.node_id()),
        (NodeRole::Resolver, 5, 11)
    );
}

#[test]
fn forged_second_uri_san_is_refused() {
    let forger = Forger::new();
    let chain = forger.leaf(vec![
        uri("spiffe://amphora.test/cell/1/role/gateway/node/1"),
        uri("spiffe://amphora.test/cell/1/role/log/node/1"),
    ]);
    assert_eq!(
        forger.bundle().verify(&chain, T0),
        Err(IdentityError::UriSanCount { found: 2 })
    );
    let none = forger.leaf(vec![rcgen::SanType::DnsName(
        "node.amphora.test".try_into().unwrap(),
    )]);
    assert_eq!(
        forger.bundle().verify(&none, T0),
        Err(IdentityError::UriSanCount { found: 0 })
    );
}

#[test]
fn san_boundary_refuses_traversal_and_foreign_trust_domains() {
    let forger = Forger::new();
    let traversal = forger.leaf(vec![uri("spiffe://amphora.test/cell/1/role/../node/1")]);
    assert_eq!(
        forger.bundle().verify(&traversal, T0),
        Err(IdentityError::SpiffeId(SpiffeIdError::DotSegment))
    );
    let foreign = forger.leaf(vec![uri("spiffe://evil.test/cell/1/role/log/node/1")]);
    assert_eq!(
        forger.bundle().verify(&foreign, T0),
        Err(IdentityError::UntrustedDomain)
    );
}

#[test]
fn svid_from_an_untrusted_root_is_refused() {
    let mut ours = ca(50);
    let mut theirs = ca(60);
    let bundle = ours.trust_bundle().unwrap();
    let node = id("log", 1, 1);
    assert!(
        bundle
            .verify(&issue(&mut ours, &node, T0).chain, T0)
            .is_ok()
    );
    assert_eq!(
        bundle.verify(&issue(&mut theirs, &node, T0).chain, T0),
        Err(IdentityError::UnknownIssuer)
    );
    let forger = Forger::new();
    let forged = forger.leaf(vec![uri("spiffe://amphora.test/cell/1/role/log/node/1")]);
    assert_eq!(
        bundle.verify(&forged, T0),
        Err(IdentityError::UnknownIssuer)
    );
    assert_eq!(bundle.verify(&[], T0), Err(IdentityError::EmptyChain));
    let garbage = [CertificateDer::from(vec![0x30, 0x03, 0x02, 0x01, 0x01])];
    assert!(matches!(
        bundle.verify(&garbage, T0),
        Err(IdentityError::CertificateRejected(_))
    ));
}

/// The CA is a deterministic state machine (what a Raft group replicates): two replicas from the
/// same configuration issue byte-identical SVIDs for the same requests.
#[test]
fn embedded_ca_replicas_issue_identical_svids() {
    let mut a = ca(70);
    let mut b = ca(70);
    let node = id("cache", 9, 3);
    for step in 0..3 {
        let x = issue(&mut a, &node, T0 + step * ROTATE_EVERY_S);
        let y = issue(&mut b, &node, T0 + step * ROTATE_EVERY_S);
        assert_eq!(x.chain, y.chain);
        assert_eq!(x.key.secret_pkcs8_der(), y.key.secret_pkcs8_der());
        assert_eq!(x.bundle, y.bundle);
    }
    let other = issue(&mut a, &id("cache", 9, 4), T0);
    let again = issue(&mut b, &node, T0);
    assert_ne!(other.key.secret_pkcs8_der(), again.key.secret_pkcs8_der());
}

#[test]
fn embedded_ca_refuses_an_svid_outside_its_intermediate() {
    let mut ca = ca(80);
    let late = T0 + 86_400 - SVID_TTL_S + 1;
    assert_eq!(
        ca.svid(&SvidRequest {
            id: id("log", 1, 1),
            now_secs: late
        })
        .map(|svid| svid.not_after_secs),
        Err(IdentityError::OutsideIssuerValidity)
    );
    assert_eq!(
        ca.svid(&SvidRequest {
            id: id("log", 1, 1),
            now_secs: T0 - 1
        })
        .map(|svid| svid.not_after_secs),
        Err(IdentityError::OutsideIssuerValidity)
    );
    let foreign = SpiffeId::parse("spiffe://evil.test/cell/1/role/log/node/1").unwrap();
    assert_eq!(
        ca.svid(&SvidRequest {
            id: foreign,
            now_secs: T0
        })
        .map(|svid| svid.not_after_secs),
        Err(IdentityError::UntrustedDomain)
    );
}

fn concat(chain: &[CertificateDer<'_>]) -> Vec<u8> {
    chain.iter().flat_map(|c| c.as_ref().to_vec()).collect()
}

/// The SPIFFE Workload API's X509SVIDResponse fields (DER chain, PKCS#8 key, DER bundle) cross
/// the boundary once: a consistent update is served, a mismatched or malformed one is refused.
#[test]
fn workload_source_serves_a_verified_update_and_refuses_inconsistent_ones() {
    let mut ca = ca(90);
    let node = id("gateway", 6, 12);
    let svid = issue(&mut ca, &node, T0);
    let chain = concat(&svid.chain);
    let bundle = concat(&svid.bundle);
    let mut source = SpiffeWorkloadSource::new(domain());
    let request = SvidRequest {
        id: node.clone(),
        now_secs: T0,
    };
    assert_eq!(
        source.svid(&request).map(|s| s.not_after_secs),
        Err(IdentityError::NoCurrentSvid)
    );

    let wrong_id = format!("spiffe://{DOMAIN}/cell/6/role/log/node/12");
    assert_eq!(
        source.accept(
            &WorkloadUpdate {
                spiffe_id: &wrong_id,
                x509_svid: &chain,
                x509_svid_key: svid.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            T0
        ),
        Err(IdentityError::WorkloadIdMismatch)
    );
    assert_eq!(
        source.accept(
            &WorkloadUpdate {
                spiffe_id: &node.to_uri(),
                x509_svid: &chain[..chain.len() - 1],
                x509_svid_key: svid.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            T0
        ),
        Err(IdentityError::Der)
    );
    assert_eq!(
        source.accept(
            &WorkloadUpdate {
                spiffe_id: &node.to_uri(),
                x509_svid: &chain,
                x509_svid_key: &[0x30, 0x00],
                bundle: &bundle,
            },
            T0
        ),
        Err(IdentityError::KeyRejected)
    );

    source
        .accept(
            &WorkloadUpdate {
                spiffe_id: &node.to_uri(),
                x509_svid: &chain,
                x509_svid_key: svid.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            T0,
        )
        .unwrap();
    let served = source.svid(&request).unwrap();
    assert_eq!(served.chain, svid.chain);
    assert_eq!(served.not_after_secs, T0 + SVID_TTL_S);
    assert_eq!(
        source
            .svid(&SvidRequest {
                id: node.clone(),
                now_secs: T0 + SVID_TTL_S + 1
            })
            .map(|s| s.not_after_secs),
        Err(IdentityError::NoCurrentSvid)
    );
    assert_eq!(
        source
            .svid(&SvidRequest {
                id: id("gateway", 6, 13),
                now_secs: T0
            })
            .map(|s| s.not_after_secs),
        Err(IdentityError::WorkloadIdMismatch)
    );
}
