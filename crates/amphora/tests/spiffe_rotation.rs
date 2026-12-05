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
use amphora::identity::rbac::{AuthRefusal, ClusterOp, authorize, authorize_in_cell};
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
    let table: [(ClusterOp, [bool; 6]); 10] = [
        (RaftAppendEntries, [true, false, false, true, false, false]),
        (RaftVote, [true, false, false, true, false, false]),
        (MetaRead, [true, true, true, true, true, true]),
        (MetaDdlWrite, [true, true, false, true, false, false]),
        (MetaControlWrite, [true, false, false, true, false, false]),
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
    assert_eq!(refusals, 30);
}

/// Cell scope, written out by hand as the oracle: a peer whose role permits every operation is
/// served Raft, log reads, chunk writes and cache reads only by its own cell, and Meta, conflict
/// validation and chunk reads by any cell; a role refusal comes before the cell check.
#[test]
fn cell_scoped_operations_are_refused_to_other_cells() {
    use ClusterOp::*;
    let mut ca = ca(35);
    let bundle = ca.trust_bundle().unwrap();
    let all = bundle
        .verify(&issue(&mut ca, &id("all", 1, 1), T0).chain, T0)
        .unwrap();
    for (op, scoped) in [
        (RaftAppendEntries, true),
        (RaftVote, true),
        (MetaRead, false),
        (MetaDdlWrite, false),
        (MetaControlWrite, false),
        (ResolveConflicts, false),
        (LogRead, true),
        (ChunkRead, false),
        (ChunkWrite, true),
        (CacheRead, true),
    ] {
        assert_eq!(authorize_in_cell(&all, 1, op), Ok(()), "{op:?}");
        let expected = if scoped {
            Err(AuthRefusal::CrossCellNotAuthorized {
                peer: all.clone(),
                local_cell_id: 2,
                op,
            })
        } else {
            Ok(())
        };
        assert_eq!(authorize_in_cell(&all, 2, op), expected, "{op:?}");
    }
    let gateway = bundle
        .verify(&issue(&mut ca, &id("gateway", 1, 2), T0).chain, T0)
        .unwrap();
    assert_eq!(
        authorize_in_cell(&gateway, 2, RaftVote),
        Err(AuthRefusal::RoleNotAuthorized {
            peer: gateway.clone(),
            op: RaftVote
        })
    );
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

    /// A leaf whose only subjectAltName extension carries `value` verbatim, so the SAN parser
    /// itself can be fed hostile DER.
    fn leaf_with_san_value(&self, value: Vec<u8>) -> Vec<CertificateDer<'static>> {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .custom_extensions
            .push(rcgen::CustomExtension::from_oid_content(
                &[2, 5, 29, 17],
                value,
            ));
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        vec![params.signed_by(&key, &self.issuer).unwrap().der().clone()]
    }

    /// Leaf (valid to `leaf_not_after`) then an intermediate (valid to `intermediate_not_after`),
    /// both from 2026-05-28, with the leaf's PKCS#8 key.
    fn chain_through_intermediate(
        &self,
        san: &str,
        intermediate_not_after: (i32, u8, u8),
        leaf_not_after: (i32, u8, u8),
    ) -> (Vec<CertificateDer<'static>>, Vec<u8>) {
        let (y, m, d) = intermediate_not_after;
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Constrained(0));
        ca_params.not_before = rcgen::date_time_ymd(2026, 5, 28);
        ca_params.not_after = rcgen::date_time_ymd(y, m, d);
        let ca_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let intermediate = ca_params.signed_by(&ca_key, &self.issuer).unwrap();
        let intermediate_issuer = rcgen::Issuer::new(ca_params, ca_key);
        let (y, m, d) = leaf_not_after;
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.subject_alt_names = vec![uri(san)];
        params.not_before = rcgen::date_time_ymd(2026, 5, 28);
        params.not_after = rcgen::date_time_ymd(y, m, d);
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let leaf = params.signed_by(&key, &intermediate_issuer).unwrap();
        (
            vec![leaf.der().clone(), intermediate.der().clone()],
            key.serialize_der(),
        )
    }
}

/// One DER TLV with a definite length, written here independently of the crate's encoder.
fn der_tlv(tag: u8, contents: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    let [high, low] = u16::try_from(contents.len()).unwrap().to_be_bytes();
    match contents.len() {
        0..0x80 => out.push(low),
        0x80..0x100 => out.extend([0x81, low]),
        _ => out.extend([0x82, high, low]),
    }
    out.extend_from_slice(contents);
    out
}

const LOG_URI: &str = "spiffe://amphora.test/cell/1/role/log/node/1";
const GATEWAY_URI: &str = "spiffe://amphora.test/cell/1/role/gateway/node/1";

/// The `role/gateway` SAN with a `role/log` URI hidden where a reader that mistakes X.690's
/// high-tag-number form (§8.1.2.4) for a one-octet tag would find it. A strict X.690 reader sees
/// `[31] (78 octets)` then the gateway URI; a reader taking `0x9F` as the tag and `0x1F` as the
/// length sees 31 octets, the log URI, then an OCTET STRING that swallows the gateway URI.
fn high_tag_polyglot() -> Vec<u8> {
    let log = der_tlv(0x86, LOG_URI.as_bytes());
    let gateway = der_tlv(0x86, GATEWAY_URI.as_bytes());
    let mut hidden = vec![0xAA; 30];
    hidden.extend(&log);
    hidden.extend([0x04, u8::try_from(gateway.len()).unwrap()]);
    assert_eq!(hidden.len(), 78);
    let mut names = vec![0x9F, 0x1F, 78];
    names.extend(&hidden);
    names.extend(&gateway);
    assert_eq!(names.len(), 131);
    der_tlv(0x30, &names)
}

/// RFC 5280 §4.2.1.6 and X.690 §8.1.2.4: a SAN whose GeneralNames is followed by a second
/// GeneralNames, uses the high-tag-number form, or carries a tag no GeneralName has is refused as
/// malformed DER, never read as whichever URI a lenient reader lands on. The well-formed control
/// through the same custom-extension path verifies, so the refusals are the SAN's.
#[test]
fn smuggled_san_general_names_are_refused_as_malformed_der() {
    let forger = Forger::new();
    let control = forger.leaf_with_san_value(der_tlv(0x30, &der_tlv(0x86, GATEWAY_URI.as_bytes())));
    assert_eq!(
        forger.bundle().verify(&control, T0).map(|peer| peer.role()),
        Ok(NodeRole::Gateway)
    );

    let mut foreign_tag = der_tlv(0x04, &[]);
    foreign_tag.extend(der_tlv(0x86, GATEWAY_URI.as_bytes()));
    let refused: Vec<_> = [
        ("high-tag-number polyglot", high_tag_polyglot()),
        (
            "OCTET STRING inside GeneralNames",
            der_tlv(0x30, &foreign_tag),
        ),
    ]
    .into_iter()
    .map(|(case, value)| {
        let chain = forger.leaf_with_san_value(value);
        (
            case,
            forger.bundle().verify(&chain, T0).map(|peer| peer.role()),
        )
    })
    .collect();
    assert_eq!(
        refused,
        [
            ("high-tag-number polyglot", Err(IdentityError::Der)),
            ("OCTET STRING inside GeneralNames", Err(IdentityError::Der)),
        ]
    );

    // A second GeneralNames after the first is refused before the SAN parser sees it: rustls-webpki
    // takes the extension's value as exactly one SEQUENCE (the parser's own refusal of it is
    // `der::tests::san_smuggling_shapes_are_malformed_der`).
    let mut trailing = der_tlv(0x30, &der_tlv(0x86, LOG_URI.as_bytes()));
    trailing.extend(der_tlv(0x30, &der_tlv(0x86, GATEWAY_URI.as_bytes())));
    assert_eq!(
        forger
            .bundle()
            .verify(&forger.leaf_with_san_value(trailing), T0)
            .map(|peer| peer.role()),
        Err(IdentityError::CertificateRejected(
            hyper_tls::Error::InvalidCertificate(hyper_tls::CertificateError::BadEncoding)
        ))
    );
}

/// Every rendering a derived `Debug` or a hex dump would give `secret`.
fn assert_secret_not_rendered(debug: &str, secret: &[u8]) {
    let list = format!("{secret:?}");
    let inner = list
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap();
    let hex: String = secret.iter().map(|b| format!("{b:02x}")).collect();
    assert!(!debug.contains(inner), "secret bytes in {debug}");
    assert!(
        !debug.to_lowercase().contains(&hex),
        "secret hex in {debug}"
    );
}

/// `Debug` of every type holding private key material prints none of it: the Workload API update,
/// the seeds, the CA's configuration and state, an SVID and the workload source holding one.
#[test]
fn debug_output_never_carries_private_key_bytes() {
    let root_seed = [0xA5; 32];
    let intermediate_seed = [0xA6; 32];
    let leaf_key_secret = [0xA7; 32];
    let config = CaConfig {
        trust_domain: domain(),
        root_seed: KeySeed::new(root_seed),
        intermediate_seed: KeySeed::new(intermediate_seed),
        leaf_key_secret: KeySeed::new(leaf_key_secret),
        not_before_secs: T0,
        root_not_after_secs: T0 + 86_400,
        intermediate_not_after_secs: T0 + 3_600,
        svid_ttl_secs: SVID_TTL_S,
    };
    let config_debug = format!("{config:?}");
    let mut ca = EmbeddedCa::bootstrap(config).unwrap();
    let ca_debug = format!("{ca:?}");
    for seed in [root_seed, intermediate_seed, leaf_key_secret] {
        assert_secret_not_rendered(&config_debug, &seed);
        assert_secret_not_rendered(&ca_debug, &seed);
        assert_secret_not_rendered(&format!("{:?}", KeySeed::new(seed)), &seed);
    }

    let node = id("log", 2, 3);
    let svid = issue(&mut ca, &node, T0);
    let key = svid.key.secret_pkcs8_der().to_vec();
    let leaf_seed = &key[key.len() - 32..];
    assert_secret_not_rendered(&format!("{svid:?}"), leaf_seed);

    let chain = concat(&svid.chain);
    let bundle = concat(&svid.bundle);
    let uri = node.to_uri();
    let update = WorkloadUpdate {
        spiffe_id: &uri,
        x509_svid: &chain,
        x509_svid_key: &key,
        bundle: &bundle,
    };
    let update_debug = format!("{update:?}");
    assert_secret_not_rendered(&update_debug, leaf_seed);
    assert!(update_debug.contains(&uri), "{update_debug}");

    let mut source = SpiffeWorkloadSource::new(domain());
    source.accept(&update, T0).unwrap();
    assert_secret_not_rendered(&format!("{source:?}"), leaf_seed);
}

/// X509-SVID §4.3 binds the key to the leaf: generation 2's certificate offered with generation
/// 1's key is refused with `KeyRejected`, the SVID already served stays served, and generation 2's
/// own pair is then taken.
#[test]
fn workload_source_refuses_a_key_that_is_not_its_leafs_and_keeps_the_prior_svid() {
    let mut ca = ca(95);
    let node = id("log", 6, 14);
    let first = issue(&mut ca, &node, T0);
    let second = issue(&mut ca, &node, T0 + ROTATE_EVERY_S);
    let bundle = concat(&first.bundle);
    let uri = node.to_uri();
    let (first_chain, second_chain) = (concat(&first.chain), concat(&second.chain));
    let mut source = SpiffeWorkloadSource::new(domain());
    source
        .accept(
            &WorkloadUpdate {
                spiffe_id: &uri,
                x509_svid: &first_chain,
                x509_svid_key: first.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            T0,
        )
        .unwrap();
    let later = T0 + ROTATE_EVERY_S;
    assert_eq!(
        source.accept(
            &WorkloadUpdate {
                spiffe_id: &uri,
                x509_svid: &second_chain,
                x509_svid_key: first.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            later
        ),
        Err(IdentityError::KeyRejected)
    );
    let request = SvidRequest {
        id: node.clone(),
        now_secs: later,
    };
    let served = source.svid(&request).unwrap();
    assert_eq!(served.chain, first.chain);
    assert_eq!(served.key.secret_pkcs8_der(), first.key.secret_pkcs8_der());

    source
        .accept(
            &WorkloadUpdate {
                spiffe_id: &uri,
                x509_svid: &second_chain,
                x509_svid_key: second.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            later,
        )
        .unwrap();
    assert_eq!(source.svid(&request).unwrap().chain, second.chain);
}

/// A served SVID is usable only inside every certificate's window: never before the latest
/// not-before, never after the earliest not-after (here an intermediate that expires a day before
/// its leaf), so a node never presents a chain its peers refuse.
#[test]
fn workload_source_serves_only_inside_every_certificates_window() {
    let mut ca = ca(96);
    let node = id("cache", 4, 8);
    let svid = issue(&mut ca, &node, T0);
    let (chain, bundle) = (concat(&svid.chain), concat(&svid.bundle));
    let uri = node.to_uri();
    let mut source = SpiffeWorkloadSource::new(domain());
    source
        .accept(
            &WorkloadUpdate {
                spiffe_id: &uri,
                x509_svid: &chain,
                x509_svid_key: svid.key.secret_pkcs8_der(),
                bundle: &bundle,
            },
            T0,
        )
        .unwrap();
    let mut at = |now_secs| {
        source_svid_not_after(
            &mut source,
            &SvidRequest {
                id: node.clone(),
                now_secs,
            },
        )
    };
    assert_eq!(at(T0), Ok(T0 + SVID_TTL_S));
    assert_eq!(at(T0 - 1), Err(IdentityError::NoCurrentSvid));

    let forger = Forger::new();
    let san = "spiffe://amphora.test/cell/4/role/cache/node/9";
    let (chain, key) = forger.chain_through_intermediate(san, (2026, 5, 29), (2026, 5, 30));
    let roots = forger.root.as_ref().to_vec();
    let mut source = SpiffeWorkloadSource::new(domain());
    source
        .accept(
            &WorkloadUpdate {
                spiffe_id: san,
                x509_svid: &concat(&chain),
                x509_svid_key: &key,
                bundle: &roots,
            },
            T0,
        )
        .unwrap();
    // 2026-05-29T00:00:00Z: the intermediate's last second.
    let intermediate_end = 1_780_012_800;
    let node = SpiffeId::parse(san).unwrap();
    let mut at = |now_secs| {
        source_svid_not_after(
            &mut source,
            &SvidRequest {
                id: node.clone(),
                now_secs,
            },
        )
    };
    assert_eq!(at(intermediate_end), Ok(intermediate_end));
    assert_eq!(at(intermediate_end + 1), Err(IdentityError::NoCurrentSvid));
}

fn source_svid_not_after(
    source: &mut SpiffeWorkloadSource,
    request: &SvidRequest,
) -> Result<u64, IdentityError> {
    source.svid(request).map(|svid| svid.not_after_secs)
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
