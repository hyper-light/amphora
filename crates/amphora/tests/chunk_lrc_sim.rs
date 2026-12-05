//! The erasure-coded chunk mesh in deterministic simulation (docs/design/DISTRIBUTED.md, item 14.4;
//! S14.4.1 to S14.4.4): every 3-of-16 shard loss of an LRC(12,2,2) stripe reads back bit-identical
//! and repairs to shards matching their digests; a silent bit flip in a data shard is healed from
//! its six local peers with no error to the reader; of two compactors racing one manifest exactly
//! one publishes and no orphan chunk survives collection; a six-host cell stripes LRC(4,2,1),
//! fewer domains are refused, and the chunk RPCs refuse the roles and cells item 14.7 excludes.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::cast_possible_truncation
    )
)]

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use amphora::chunk::client::{self, SegmentWrite};
use amphora::chunk::manifest::{CodecKind, ManifestStore, Placement, SegmentManifest, Tier};
use amphora::chunk::server::{ChunkServer, Fault, MemoryMesh};
use amphora::chunk::{ChunkError, ChunkKey, ChunkReply, ChunkRequest, ChunkTransport, SegmentId};
use amphora::identity::embedded_ca::{CaConfig, EmbeddedCa, KeySeed};
use amphora::identity::rbac::{AuthRefusal, ClusterOp};
use amphora::identity::spiffe::{SpiffeId, TrustDomain, VerifiedSpiffePeer};
use amphora::identity::{IdentitySource, SvidRequest};
use amphora::placement::copyset::{CopysetSpec, Copysets, DomainKind, FailureDomain};
use amphora::reshard::NodeId;
use amphora_api::sim::{SimLimits, SimRecords};
use amphora_api::{Changes, Consistency, Page, Records, Refusal, Rev, Row, Scan, Tx};
use amphora_erasure::{ShardMask, crc32c};
use hyper_seal::keys::WrappingKey;

/// 2026-05-28T20:26:40Z: the simulated clock the identities are issued at.
const T0: u64 = 1_780_000_000;
const DOMAIN: &str = "amphora.test";
const CELL: u32 = 7;
/// Room for every stripe a scenario writes on one node.
const NODE_CAPACITY: u64 = 1 << 24;
/// Keys this test process holds at once: each of its seven tests, run in parallel, holds its cell
/// key and one segment key.
const KEYS_HELD: usize = 7 * 2;

fn until() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn ca() -> EmbeddedCa {
    EmbeddedCa::bootstrap(CaConfig {
        trust_domain: TrustDomain::parse(DOMAIN).unwrap(),
        root_seed: KeySeed::new([11; 32]),
        intermediate_seed: KeySeed::new([12; 32]),
        leaf_key_secret: KeySeed::new([13; 32]),
        not_before_secs: T0,
        root_not_after_secs: T0 + 30 * 86_400,
        intermediate_not_after_secs: T0 + 86_400,
        svid_ttl_secs: 3_600,
    })
    .unwrap()
}

/// A peer as the transport sees it: an SVID the CA issued, verified against its trust bundle.
fn peer(ca: &mut EmbeddedCa, role: &str, cell: u32, node: u64) -> VerifiedSpiffePeer {
    let id = SpiffeId::parse(&format!(
        "spiffe://{DOMAIN}/cell/{cell}/role/{role}/node/{node}"
    ))
    .unwrap();
    let svid = ca.svid(&SvidRequest { id, now_secs: T0 }).unwrap();
    ca.trust_bundle().unwrap().verify(&svid.chain, T0).unwrap()
}

struct Cell {
    mesh: MemoryMesh,
    records: SimRecords,
    cell_key: WrappingKey,
    nodes: Vec<NodeId>,
}

fn cell(hosts: u64) -> Cell {
    hyper_seal::lock_keys(KEYS_HELD).unwrap();
    let mut mesh = MemoryMesh::new();
    let nodes: Vec<NodeId> = (1..=hosts).map(NodeId).collect();
    for node in &nodes {
        mesh.add(ChunkServer::new(*node, CELL, NODE_CAPACITY));
    }
    Cell {
        mesh,
        records: SimRecords::new(SimLimits {
            rows: 4_096,
            versions: 16_384,
        }),
        cell_key: WrappingKey::generate(1).unwrap(),
        nodes,
    }
}

/// Deterministic bytes from `seed` (SplitMix64), `len` long.
fn payload(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) as u8
        })
        .collect()
}

fn segment(n: u64) -> SegmentId {
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&n.to_be_bytes());
    SegmentId(id)
}

fn key(manifest: &SegmentManifest, shard: usize) -> (NodeId, ChunkKey) {
    (
        manifest.placement.node(shard).unwrap(),
        ChunkKey {
            stripe: manifest.stripe,
            shard: shard as u8,
        },
    )
}

/// Every shard of the stripe as its node returns it.
fn shards_of<T: ChunkTransport>(transport: &mut T, manifest: &SegmentManifest) -> Vec<Vec<u8>> {
    (0..manifest.codec.total_shards())
        .map(|shard| {
            let (node, key) = key(manifest, shard);
            match transport.call(node, ChunkRequest::Get { key }).unwrap() {
                ChunkReply::Shard(bytes) => bytes,
                other => panic!("get answered {other:?}"),
            }
        })
        .collect()
}

/// Every chunk of `segment` across the cell.
fn chunks<T: ChunkTransport>(
    transport: &mut T,
    nodes: &[NodeId],
    segment: SegmentId,
) -> Vec<ChunkKey> {
    let mut all = Vec::new();
    for node in nodes {
        match transport
            .call(*node, ChunkRequest::List { segment })
            .unwrap()
        {
            ChunkReply::Listed(keys) => all.extend(keys),
            other => panic!("list answered {other:?}"),
        }
    }
    all
}

fn write(
    cell: &mut Cell,
    writer: &VerifiedSpiffePeer,
    write: SegmentWrite<'_>,
    read: Option<u64>,
) -> Result<client::Published, ChunkError> {
    let meta = ManifestStore::new(&cell.records);
    let mut transport = cell.mesh.session(writer.clone());
    let staged = client::stage(&mut transport, &cell.cell_key, write)?;
    client::publish(&mut transport, &meta, staged, read, until())
}

/// S14.4.1: lose each of the 560 three-shard subsets of an LRC(12,2,2) stripe; expect the segment
/// read back bit-identical under its MAC, and the stripe repaired to its original shards, each
/// matching its persisted CRC-32C.
#[test]
fn s14_4_1_every_three_of_sixteen_loss_reads_bit_identical_and_repairs_clean() {
    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let mut cell = cell(16);
    let codec = CodecKind::for_domains(cell.nodes.len(), Tier::Hot).unwrap();
    assert_eq!(codec, CodecKind::Lrc12_2_2);
    let placement = Placement::spread(codec, &cell.nodes).unwrap();
    let distinct: BTreeSet<NodeId> = placement.nodes().iter().copied().collect();
    assert_eq!(distinct.len(), 16, "every shard on a host of its own");

    let mut combinations = 0u32;
    let mut recovered = 0u32;
    for a in 0..16usize {
        for b in a + 1..16 {
            for c in b + 1..16 {
                combinations += 1;
                let id = segment(u64::from(combinations));
                // 12 shards of 61 bytes and 7 more: the last data shard is padded.
                let bytes = payload(u64::from(combinations), 12 * 61 + 7);
                let published = write(
                    &mut cell,
                    &writer,
                    SegmentWrite {
                        segment: id,
                        generation: 0,
                        payload: &bytes,
                        codec,
                        placement: placement.clone(),
                    },
                    None,
                )
                .unwrap();
                let manifest = published.manifest;
                let original = shards_of(&mut cell.mesh.session(writer.clone()), &manifest);

                let lost = [a, b, c];
                for &shard in &lost {
                    let (node, key) = key(&manifest, shard);
                    cell.mesh.inject(Fault::Lose { node, key }).unwrap();
                }

                let meta = ManifestStore::new(&cell.records);
                let mut transport = cell.mesh.session(writer.clone());
                let read =
                    client::read(&mut transport, &meta, &cell.cell_key, id, until()).unwrap();
                assert_eq!(read.payload, bytes, "lost {lost:?}: bit-identical");
                let lost_mask = ShardMask::from_indices(lost).unwrap();
                for shard in lost.iter().copied().filter(|s| *s < 12) {
                    assert!(
                        read.rebuilt.contains(shard),
                        "lost {lost:?}: the read rebuilds lost data shard {shard}"
                    );
                }
                assert_eq!(
                    read.rebuilt.union(lost_mask),
                    lost_mask,
                    "lost {lost:?}: the read rebuilds only shards that were lost"
                );
                assert!(
                    read.unhealed.is_empty(),
                    "lost {lost:?}: {:?}",
                    read.unhealed
                );

                let repaired = client::repair(&mut transport, &meta, id, until()).unwrap();
                assert!(repaired.unhealed.is_empty());
                assert_eq!(
                    read.rebuilt.union(repaired.rebuilt),
                    ShardMask::from_indices(lost).unwrap(),
                    "lost {lost:?}: read and repair together rebuild exactly what was lost"
                );
                let healed = shards_of(&mut transport, &manifest);
                assert_eq!(healed, original, "lost {lost:?}: every shard as written");
                for (shard, bytes) in healed.iter().enumerate() {
                    assert_eq!(crc32c(bytes), manifest.digests[shard]);
                }
                recovered += 1;
            }
        }
    }
    assert_eq!(combinations, 560);
    assert_eq!(recovered, 560);
}

/// S14.4.2: flip one bit of a stored data shard, its digest untouched; expect the read to return
/// the segment bit-identical with no error, the shard rebuilt from exactly its six local-group
/// peers, and the node holding the original bytes again.
#[test]
fn s14_4_2_silent_bit_flip_heals_from_six_local_peers_with_no_client_error() {
    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let mut cell = cell(16);
    let codec = CodecKind::for_domains(16, Tier::Hot).unwrap();
    let placement = Placement::spread(codec, &cell.nodes).unwrap();
    let bytes = payload(42, 4_096);
    let id = segment(42);
    let published = write(
        &mut cell,
        &writer,
        SegmentWrite {
            segment: id,
            generation: 0,
            payload: &bytes,
            codec,
            placement,
        },
        None,
    )
    .unwrap();
    let manifest = published.manifest;
    let original = shards_of(&mut cell.mesh.session(writer.clone()), &manifest);

    let tampered = 3;
    let (node, chunk) = key(&manifest, tampered);
    cell.mesh
        .inject(Fault::FlipBit {
            node,
            key: chunk,
            bit: 5,
        })
        .unwrap();
    let damaged = match cell
        .mesh
        .session(writer.clone())
        .call(node, ChunkRequest::Scrub)
        .unwrap()
    {
        ChunkReply::Scrubbed { damaged } => damaged,
        other => panic!("scrub answered {other:?}"),
    };
    assert_eq!(
        damaged,
        vec![chunk],
        "the flip landed and the node's scrub sees it"
    );

    let meta = ManifestStore::new(&cell.records);
    let mut transport = cell.mesh.session(writer.clone());
    let read = client::read(&mut transport, &meta, &cell.cell_key, id, until()).unwrap();
    assert_eq!(read.payload, bytes);
    assert_eq!(read.rebuilt, ShardMask::from_indices([tampered]).unwrap());
    // LRC(12,2,2) layout: data shards 0..=5 are local group 0, whose local parity is shard 12.
    assert_eq!(
        read.repair_inputs,
        ShardMask::from_indices([0, 1, 2, 4, 5, 12]).unwrap()
    );
    assert_eq!(read.repair_inputs.count(), 6);
    assert!(read.unhealed.is_empty());

    assert_eq!(shards_of(&mut transport, &manifest), original);
    match transport.call(node, ChunkRequest::Scrub).unwrap() {
        ChunkReply::Scrubbed { damaged } => assert!(damaged.is_empty()),
        other => panic!("scrub answered {other:?}"),
    }
    let again = client::read(&mut transport, &meta, &cell.cell_key, id, until()).unwrap();
    assert_eq!(again.payload, bytes);
    assert!(again.rebuilt.is_empty(), "the healed shard persisted clean");
}

/// S14.4.3: two compactors read one manifest revision and both stage generation 1; expect exactly
/// one to publish, the other refused with the winner's revision and its shards taken back (one
/// left on a node that was down, then collected), a newer staged stripe untouched by collection,
/// and no orphan chunk once collection runs.
#[test]
fn s14_4_3_competing_compactors_one_winner_and_no_orphans_after_collection() {
    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let compactor_a = peer(&mut ca, "log", CELL, 101);
    let compactor_b = peer(&mut ca, "chunk", CELL, 102);
    let mut cell = cell(16);
    let codec = CodecKind::for_domains(16, Tier::Hot).unwrap();
    let placement = Placement::spread(codec, &cell.nodes).unwrap();
    let id = segment(7);
    let first = payload(1, 3_000);
    let base = write(
        &mut cell,
        &writer,
        SegmentWrite {
            segment: id,
            generation: 0,
            payload: &first,
            codec,
            placement: placement.clone(),
        },
        None,
    )
    .unwrap();

    let meta = ManifestStore::new(&cell.records);
    let (read_manifest, read_rev) = meta.load(id, until()).unwrap().unwrap();
    assert_eq!(read_rev, base.rev);
    let next = read_manifest.stripe.generation + 1;
    let compacted_a = payload(2, 2_500);
    let compacted_b = payload(3, 2_400);
    let staged_a = client::stage(
        &mut cell.mesh.session(compactor_a.clone()),
        &cell.cell_key,
        SegmentWrite {
            segment: id,
            generation: next,
            payload: &compacted_a,
            codec,
            placement: placement.clone(),
        },
    )
    .unwrap();
    let staged_b = client::stage(
        &mut cell.mesh.session(compactor_b.clone()),
        &cell.cell_key,
        SegmentWrite {
            segment: id,
            generation: next,
            payload: &compacted_b,
            codec,
            placement: placement.clone(),
        },
    )
    .unwrap();
    assert_ne!(staged_a.manifest.stripe, staged_b.manifest.stripe);
    let mut reader = cell.mesh.session(writer.clone());
    assert_eq!(chunks(&mut reader, &cell.nodes, id).len(), 48);

    let winner = client::publish(
        &mut cell.mesh.session(compactor_a.clone()),
        &meta,
        staged_a,
        Some(read_rev),
        until(),
    )
    .unwrap();
    // B's shard 0 sits on a node that is down when B takes its shards back.
    let (down, left_behind) = key(&staged_b.manifest, 0);
    cell.mesh.inject(Fault::Down { node: down }).unwrap();
    let loser = client::publish(
        &mut cell.mesh.session(compactor_b.clone()),
        &meta,
        staged_b,
        Some(read_rev),
        until(),
    );
    assert_eq!(
        loser,
        Err(ChunkError::ManifestRaced {
            segment: id,
            at: Some(winner.rev)
        })
    );
    cell.mesh.inject(Fault::Up { node: down }).unwrap();
    assert_eq!(
        meta.load(id, until()).unwrap().unwrap(),
        (winner.manifest.clone(), winner.rev),
        "the loser never touched the winner's manifest"
    );
    let mut reader = cell.mesh.session(writer.clone());
    let remaining = chunks(&mut reader, &cell.nodes, id);
    assert_eq!(
        remaining.len(),
        33,
        "base 16, winner 16, and B's one unreachable shard"
    );
    assert!(remaining.contains(&left_behind));

    // A third compactor has read the winner and staged generation 2, unpublished.
    let in_flight = payload(4, 2_000);
    let staged_c = client::stage(
        &mut cell.mesh.session(compactor_a.clone()),
        &cell.cell_key,
        SegmentWrite {
            segment: id,
            generation: winner.manifest.stripe.generation + 1,
            payload: &in_flight,
            codec,
            placement: placement.clone(),
        },
    )
    .unwrap();

    let mut collector = cell.mesh.session(compactor_b.clone());
    let collected = client::collect(&mut collector, &meta, id, &cell.nodes, until()).unwrap();
    assert_eq!(collected.deleted, 17, "the base stripe and B's leftover");
    assert!(collected.unreachable.is_empty());
    let after: Vec<ChunkKey> = chunks(&mut collector, &cell.nodes, id);
    let orphans = after
        .iter()
        .filter(|key| {
            key.stripe != winner.manifest.stripe
                && key.stripe.generation <= winner.manifest.stripe.generation
        })
        .count();
    assert_eq!(orphans, 0);
    assert_eq!(after.len(), 32, "the winner's stripe and the in-flight one");

    let read = client::read(&mut collector, &meta, &cell.cell_key, id, until()).unwrap();
    assert_eq!(read.payload, compacted_a);

    let c = client::publish(&mut collector, &meta, staged_c, Some(winner.rev), until()).unwrap();
    let collected = client::collect(&mut collector, &meta, id, &cell.nodes, until()).unwrap();
    assert_eq!(collected.deleted, 16);
    let after = chunks(&mut collector, &cell.nodes, id);
    assert_eq!(after.len(), 16);
    assert!(after.iter().all(|key| key.stripe == c.manifest.stripe));
    let read = client::read(&mut collector, &meta, &cell.cell_key, id, until()).unwrap();
    assert_eq!(read.payload, in_flight);
}

/// S14.4.4: a six-host cell stripes LRC(4,2,1) over a fate-disjoint copyset and survives a host's
/// loss; fewer than six domains are refused with a typed error; and every chunk RPC refuses a role
/// or a cell item 14.7 excludes, before anything is stored.
#[test]
fn s14_4_4_six_hosts_select_lrc_4_2_1_fewer_refused_and_rbac_denies() {
    for domains in 0..6 {
        assert_eq!(
            CodecKind::for_domains(domains, Tier::Hot),
            Err(ChunkError::InsufficientDomains { domains, needed: 6 })
        );
    }
    for domains in 6..16 {
        assert_eq!(
            CodecKind::for_domains(domains, Tier::Hot),
            Ok(CodecKind::Lrc4_2_1)
        );
    }
    for domains in [16, 17, 64] {
        assert_eq!(
            CodecKind::for_domains(domains, Tier::Hot),
            Ok(CodecKind::Lrc12_2_2)
        );
    }
    assert_eq!(
        CodecKind::for_domains(14, Tier::Archival),
        Ok(CodecKind::Clay14_10)
    );
    assert_eq!(
        CodecKind::for_domains(13, Tier::Archival),
        Ok(CodecKind::Lrc4_2_1)
    );

    let hosts: Vec<(NodeId, FailureDomain)> = (1..=6u64)
        .map(|host| {
            (
                NodeId(host),
                FailureDomain {
                    region: 0,
                    az: 0,
                    rack: host as u32,
                    host,
                    switch_fate_id: host as u32,
                },
            )
        })
        .collect();
    let copysets = Copysets::generate(
        &hosts,
        CopysetSpec {
            width: 6,
            level: DomainKind::Host,
            max_peers: 5,
            seed: 9,
        },
    )
    .unwrap();
    let members = copysets.place(42).unwrap();
    let codec = CodecKind::for_domains(members.len(), Tier::Hot).unwrap();
    assert_eq!(codec, CodecKind::Lrc4_2_1);
    let placement = Placement::spread(codec, members).unwrap();
    let used: BTreeSet<NodeId> = placement.nodes().iter().copied().collect();
    assert_eq!(used.len(), 6, "every host holds a shard");
    // LRC(4,2,1) layout: shard 6 is the global parity, the only shard sharing a host.
    assert_eq!(placement.node(6), placement.node(0));
    assert_eq!(
        Placement::spread(codec, &members[..5]),
        Err(ChunkError::InsufficientDomains {
            domains: 5,
            needed: 6
        })
    );
    let twice = [
        members[0], members[1], members[2], members[3], members[4], members[0],
    ];
    assert_eq!(
        Placement::spread(codec, &twice),
        Err(ChunkError::SharedDomain { node: members[0] })
    );

    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let mut cell = cell(6);
    let bytes = payload(6, 1_000);
    let id = segment(6);
    let published = write(
        &mut cell,
        &writer,
        SegmentWrite {
            segment: id,
            generation: 0,
            payload: &bytes,
            codec,
            placement: placement.clone(),
        },
        None,
    )
    .unwrap();
    cell.mesh
        .inject(Fault::Down {
            node: placement.node(0).unwrap(),
        })
        .unwrap();
    let meta = ManifestStore::new(&cell.records);
    let read = client::read(
        &mut cell.mesh.session(writer.clone()),
        &meta,
        &cell.cell_key,
        id,
        until(),
    )
    .unwrap();
    assert_eq!(read.payload, bytes, "a whole host down");
    assert_eq!(read.rebuilt, ShardMask::from_indices([0]).unwrap());
    assert_eq!(
        read.unhealed.len(),
        1,
        "the down host's shard is reported, not dropped"
    );
    cell.mesh
        .inject(Fault::Up {
            node: placement.node(0).unwrap(),
        })
        .unwrap();

    let gateway = peer(&mut ca, "gateway", CELL, 200);
    let resolver = peer(&mut ca, "resolver", CELL, 201);
    let foreign_chunk = peer(&mut ca, "chunk", CELL + 1, 202);
    let local_chunk = peer(&mut ca, "chunk", CELL, 203);
    let refused = client::stage(
        &mut cell.mesh.session(gateway.clone()),
        &cell.cell_key,
        SegmentWrite {
            segment: segment(60),
            generation: 0,
            payload: &bytes,
            codec,
            placement: placement.clone(),
        },
    );
    assert!(matches!(
        refused,
        Err(ChunkError::Denied(AuthRefusal::RoleNotAuthorized {
            op: ClusterOp::ChunkWrite,
            ..
        }))
    ));
    let refused = client::stage(
        &mut cell.mesh.session(foreign_chunk.clone()),
        &cell.cell_key,
        SegmentWrite {
            segment: segment(61),
            generation: 0,
            payload: &bytes,
            codec,
            placement: placement.clone(),
        },
    );
    assert!(matches!(
        refused,
        Err(ChunkError::Denied(AuthRefusal::CrossCellNotAuthorized {
            local_cell_id: CELL,
            op: ClusterOp::ChunkWrite,
            ..
        }))
    ));
    let mut audit = cell.mesh.session(local_chunk.clone());
    for refused_segment in [segment(60), segment(61)] {
        assert!(chunks(&mut audit, &cell.nodes, refused_segment).is_empty());
    }

    let (node, chunk) = key(&published.manifest, 1);
    let shard = shards_of(&mut audit, &published.manifest).swap_remove(1);
    let digest = published.manifest.digests[1];
    let write_ops = [
        ChunkRequest::Put {
            key: chunk,
            bytes: shard.clone(),
            digest,
        },
        ChunkRequest::Delete { key: chunk },
        ChunkRequest::Heal {
            key: chunk,
            bytes: shard.clone(),
            digest,
        },
    ];
    for request in &write_ops {
        for denied in [&gateway, &resolver] {
            assert!(matches!(
                cell.mesh
                    .session(denied.clone())
                    .call(node, request.clone()),
                Err(ChunkError::Denied(AuthRefusal::RoleNotAuthorized {
                    op: ClusterOp::ChunkWrite,
                    ..
                }))
            ));
        }
        assert!(matches!(
            cell.mesh
                .session(foreign_chunk.clone())
                .call(node, request.clone()),
            Err(ChunkError::Denied(
                AuthRefusal::CrossCellNotAuthorized { .. }
            ))
        ));
    }
    for request in [ChunkRequest::Get { key: chunk }, ChunkRequest::Scrub] {
        for denied in [&gateway, &resolver] {
            assert!(matches!(
                cell.mesh
                    .session(denied.clone())
                    .call(node, request.clone()),
                Err(ChunkError::Denied(AuthRefusal::RoleNotAuthorized {
                    op: ClusterOp::ChunkRead,
                    ..
                }))
            ));
        }
    }
    assert_eq!(
        cell.mesh
            .session(local_chunk.clone())
            .call(node, ChunkRequest::Get { key: chunk }),
        Ok(ChunkReply::Shard(shard))
    );
    assert_eq!(
        cell.mesh
            .session(foreign_chunk)
            .call(node, ChunkRequest::Scrub),
        Ok(ChunkReply::Scrubbed { damaged: vec![] }),
        "chunk reads span cells"
    );
}

/// S14.4.3's boundary (CLAUDE.md §6, hostile input to every parser): hand Meta's manifest parser
/// truncated, garbage and self-contradicting bytes; expect each refused with a typed error and a
/// well-formed manifest round-tripped unchanged.
#[test]
fn manifest_parser_refuses_hostile_bytes() {
    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let mut cell = cell(16);
    let codec = CodecKind::for_domains(16, Tier::Hot).unwrap();
    let placement = Placement::spread(codec, &cell.nodes).unwrap();
    let bytes = payload(9, 777);
    let published = write(
        &mut cell,
        &writer,
        SegmentWrite {
            segment: segment(9),
            generation: 0,
            payload: &bytes,
            codec,
            placement,
        },
        None,
    )
    .unwrap();
    let good = published.manifest.encode().unwrap();
    assert_eq!(
        SegmentManifest::decode(&good),
        Ok(published.manifest.clone())
    );

    let malformed = |result: Result<SegmentManifest, ChunkError>| {
        matches!(result, Err(ChunkError::MalformedManifest { .. }))
    };
    for cut in 0..good.len() {
        assert!(
            malformed(SegmentManifest::decode(&good[..cut])),
            "cut at {cut}"
        );
    }
    assert!(malformed(SegmentManifest::decode(&payload(10, 200))));

    let mut longer = published.manifest.clone();
    longer.shard_len += 1;
    assert!(malformed(SegmentManifest::decode(
        &longer.encode().unwrap()
    )));
    let mut fewer = published.manifest.clone();
    fewer.digests.pop();
    assert!(malformed(SegmentManifest::decode(&fewer.encode().unwrap())));
    let mut shrunk = published.manifest.clone();
    shrunk.placement = Placement::spread(CodecKind::Lrc4_2_1, &cell.nodes[..7]).unwrap();
    assert!(malformed(SegmentManifest::decode(
        &shrunk.encode().unwrap()
    )));
    let mut clipped = published.manifest;
    clipped.key.record.truncate(10);
    assert!(malformed(SegmentManifest::decode(
        &clipped.encode().unwrap()
    )));
}

/// The archival tier (item 14.4: Clay(14,10) when 14 domains and the archival tier are asked for):
/// stripe a segment with Clay over 14 hosts, lose two data shards and a parity and flip a bit in a
/// third data shard, four in all, Clay's whole tolerance; expect the segment read back
/// bit-identical with no client error and the stripe repaired to its original shards.
#[test]
fn archival_clay_14_10_reads_through_four_losses_and_repairs_clean() {
    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let mut cell = cell(14);
    let codec = CodecKind::for_domains(cell.nodes.len(), Tier::Archival).unwrap();
    assert_eq!(codec, CodecKind::Clay14_10);
    let placement = Placement::spread(codec, &cell.nodes).unwrap();
    let bytes = payload(14, 5_000);
    let id = segment(14);
    let published = write(
        &mut cell,
        &writer,
        SegmentWrite {
            segment: id,
            generation: 0,
            payload: &bytes,
            codec,
            placement,
        },
        None,
    )
    .unwrap();
    let manifest = published.manifest;
    let original = shards_of(&mut cell.mesh.session(writer.clone()), &manifest);

    for shard in [0, 9, 13] {
        let (node, key) = key(&manifest, shard);
        cell.mesh.inject(Fault::Lose { node, key }).unwrap();
    }
    let (node, chunk) = key(&manifest, 4);
    cell.mesh
        .inject(Fault::FlipBit {
            node,
            key: chunk,
            bit: 77,
        })
        .unwrap();

    let meta = ManifestStore::new(&cell.records);
    let mut transport = cell.mesh.session(writer.clone());
    let read = client::read(&mut transport, &meta, &cell.cell_key, id, until()).unwrap();
    assert_eq!(read.payload, bytes);
    assert!(read.unhealed.is_empty(), "{:?}", read.unhealed);
    let repaired = client::repair(&mut transport, &meta, id, until()).unwrap();
    assert!(repaired.unhealed.is_empty(), "{:?}", repaired.unhealed);
    assert_eq!(
        read.rebuilt.union(repaired.rebuilt),
        ShardMask::from_indices([0, 4, 9, 13]).unwrap()
    );
    assert_eq!(shards_of(&mut transport, &manifest), original);
}

/// Meta that commits a transaction and then answers `Timeout`, as a deadline that lapses after the
/// commit landed does ("a submitted transaction may still commit").
struct CommitsThenTimesOut(SimRecords);

impl Records for CommitsThenTimesOut {
    fn get(
        &self,
        family: &str,
        key: &[u8],
        at: Consistency,
        until: Instant,
    ) -> Result<Option<Row>, Refusal> {
        self.0.get(family, key, at, until)
    }
    fn scan(&self, family: &str, scan: Scan, until: Instant) -> Result<Page, Refusal> {
        self.0.scan(family, scan, until)
    }
    fn commit(&self, tx: Tx, until: Instant) -> Result<Rev, Refusal> {
        self.0.commit(tx, until)?;
        Err(Refusal::Timeout)
    }
    fn changes(
        &self,
        family: &str,
        after: Rev,
        limit: usize,
        until: Instant,
    ) -> Result<Changes, Refusal> {
        self.0.changes(family, after, limit, until)
    }
    fn wait(&self, family: &str, after: Rev, until: Instant) -> Result<Rev, Refusal> {
        self.0.wait(family, after, until)
    }
    fn changed(&self, family: &str, after: Rev, until: Instant) -> Result<Option<Rev>, Refusal> {
        self.0.changed(family, after, until)
    }
    fn head(&self, until: Instant) -> Result<Rev, Refusal> {
        self.0.head(until)
    }
    fn compact(&self, before: Rev, until: Instant) -> Result<(), Refusal> {
        self.0.compact(before, until)
    }
}

/// S14.4.3's ambiguous end: publish a stripe whose manifest commit lands but whose answer is a
/// timeout; expect the timeout returned, every shard kept, and the segment reading back
/// bit-identical from the manifest that landed.
#[test]
fn publish_with_unknown_outcome_keeps_its_shards() {
    let mut ca = ca();
    let writer = peer(&mut ca, "log", CELL, 100);
    let mut cell = cell(16);
    let records = CommitsThenTimesOut(SimRecords::new(SimLimits {
        rows: 64,
        versions: 256,
    }));
    let meta = ManifestStore::new(&records);
    let codec = CodecKind::for_domains(16, Tier::Hot).unwrap();
    let placement = Placement::spread(codec, &cell.nodes).unwrap();
    let bytes = payload(21, 2_000);
    let id = segment(21);
    let mut transport = cell.mesh.session(writer.clone());
    let staged = client::stage(
        &mut transport,
        &cell.cell_key,
        SegmentWrite {
            segment: id,
            generation: 0,
            payload: &bytes,
            codec,
            placement,
        },
    )
    .unwrap();
    let outcome = client::publish(&mut transport, &meta, staged, None, until());
    assert_eq!(outcome, Err(ChunkError::Meta(Refusal::Timeout)));
    assert_eq!(
        chunks(&mut transport, &cell.nodes, id).len(),
        16,
        "an unknown outcome takes nothing back"
    );
    let read = client::read(&mut transport, &meta, &cell.cell_key, id, until()).unwrap();
    assert_eq!(read.payload, bytes);
}
