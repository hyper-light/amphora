//! A segment's life through the mesh: staged (sealed, striped, each shard put on its node),
//! published (its manifest swapped into Meta), read (each data shard checked against its SHA-256,
//! damaged and missing ones rebuilt from the fewest peers the codec needs, the key's commitment
//! and the segment's MAC checked, and only then the rebuilt shards written back), repaired whole,
//! and its superseded chunks collected.
//!
//! Segment keys live in hyper-seal's locked key region: its host locks it (`hyper_seal::lock_keys`)
//! with a slot for the cell key and one for each [`stage`] or [`read`] sealing or opening; no slot
//! is held across a chunk RPC.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use amphora_api::{Records, Refusal, Rev};
use amphora_erasure::{ErasureError, ShardDigests, ShardMask};
use hyper_seal::SealError;
use hyper_seal::keys::{KeyId, WrappingKey};
use hyper_seal::stream::VersionKey;

use super::manifest::{
    Codec, CodecKind, ManifestStore, Placement, SealedKey, SegmentManifest, sealed_len, shard_hash,
};
use super::{ChunkError, ChunkKey, ChunkReply, ChunkRequest, ChunkTransport, SegmentId, StripeId};
use crate::identity::rbac::ClusterOp;
use crate::reshard::NodeId;

/// The segment's key seals one message, its data shards, as segment 0 of version `generation`:
/// the key is new for every attempt, so no nonce repeats under it.
const SEALED_INDEX: u32 = 0;

/// What a writer asks to store.
pub struct SegmentWrite<'a> {
    pub segment: SegmentId,
    pub generation: u64,
    pub payload: &'a [u8],
    pub codec: CodecKind,
    pub placement: Placement,
}

/// A stripe whose shards are on their nodes and whose manifest is not yet published.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Staged {
    pub manifest: SegmentManifest,
}

/// A published stripe and the Meta revision its manifest is at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    pub manifest: SegmentManifest,
    pub rev: Rev,
}

/// A shard rebuilt but not written back, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unhealed {
    pub shard: usize,
    pub error: ChunkError,
}

/// A segment read: its bytes, what was rebuilt on the way and from which shards, and any rebuilt
/// shard its node did not take back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOutcome {
    pub payload: Vec<u8>,
    pub rebuilt: ShardMask,
    pub repair_inputs: ShardMask,
    pub unhealed: Vec<Unhealed>,
}

/// A stripe repaired whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairOutcome {
    pub rebuilt: ShardMask,
    pub unhealed: Vec<Unhealed>,
}

/// What a collection removed, and the nodes it could not reach.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Collected {
    pub deleted: usize,
    pub unreachable: Vec<NodeId>,
}

/// Seals `write.payload` under a new key wrapped by `cell_key`, stripes it, commits the key to the
/// stripe's identity, lengths and shards, and puts each shard on its node. A put that fails takes
/// back the shards already put and returns its error; a take-back that fails leaves chunks
/// [`collect`] removes.
///
/// # Errors
/// [`ChunkError::Seal`], [`ChunkError::Erasure`], a node's refusal,
/// [`ChunkError::PlacementMismatch`] for a placement of another codec's width,
/// [`ChunkError::MalformedManifest`] for one whose shards share a domain the codec does not allow,
/// or [`ChunkError::Overflow`] for sealed bytes past one GCM message.
pub fn stage<T: ChunkTransport>(
    transport: &mut T,
    cell_key: &WrappingKey,
    write: SegmentWrite<'_>,
) -> Result<Staged, ChunkError> {
    let codec = write.codec.codec()?;
    let total = write.codec.total_shards();
    let data = write.codec.data_shards();
    if write.placement.nodes().len() != total {
        return Err(ChunkError::PlacementMismatch {
            placed: write.placement.nodes().len(),
            shards: total,
        });
    }
    if !write.placement.is_spread_of(write.codec) {
        return Err(ChunkError::MalformedManifest {
            why: "placement shares a domain its codec does not allow",
        });
    }
    let shard_len = codec.shard_len(write.payload.len(), data)?;
    let data_len = sealed_len(write.codec, shard_len).ok_or(ChunkError::Overflow {
        what: "sealed length",
    })?;
    let mut stripe = zeroed(total, shard_len)?;
    let (sealed, _) = stripe
        .split_at_mut_checked(data_len)
        .ok_or(ChunkError::Overflow { what: "stripe" })?;
    sealed
        .get_mut(..write.payload.len())
        .ok_or(ChunkError::Overflow {
            what: "payload length",
        })?
        .copy_from_slice(write.payload);

    let stripe_id = StripeId {
        segment: write.segment,
        generation: write.generation,
        attempt: KeyId::random()?.0,
    };
    let payload_len = u64::try_from(write.payload.len()).map_err(|_| ChunkError::Overflow {
        what: "payload length",
    })?;
    let shard_len_u64 = u64::try_from(shard_len).map_err(|_| ChunkError::Overflow {
        what: "shard length",
    })?;
    let (tag, shard_hashes, commitment, wrapped) = {
        let (secret, wrapped) = cell_key.make_child()?;
        let tag = VersionKey::new(&secret, write.segment.0)?.seal(
            write.generation,
            SEALED_INDEX,
            true,
            sealed,
        )?;
        let mut shards: Vec<&mut [u8]> = stripe.chunks_exact_mut(shard_len).collect();
        codec.encode(&mut shards)?;
        let shard_hashes: Vec<_> = stripe.chunks_exact(shard_len).map(shard_hash).collect();
        let commitment = SealedKey::commit(
            &secret,
            &stripe_id,
            write.codec,
            payload_len,
            shard_len_u64,
            &shard_hashes,
        )?;
        (tag, shard_hashes, commitment, wrapped)
    };

    let shards: Vec<&[u8]> = stripe.chunks_exact(shard_len).collect();
    let digests = ShardDigests::of(&shards);

    let manifest = SegmentManifest {
        stripe: stripe_id,
        codec: write.codec,
        payload_len,
        shard_len: shard_len_u64,
        digests: digests.as_slice().to_vec(),
        shard_hashes,
        placement: write.placement,
        key: SealedKey {
            record: wrapped.encode().to_vec(),
            tag,
            commitment,
        },
    };

    let mut put = Vec::new();
    for (index, shard) in shards.iter().enumerate() {
        let (node, key) = locate(&manifest, index)?;
        let digest = *manifest
            .digests
            .get(index)
            .ok_or(ChunkError::MalformedManifest {
                why: "digest count",
            })?;
        let request = ChunkRequest::Put {
            key,
            bytes: shard.to_vec(),
            digest,
        };
        match transport.call(node, request) {
            Ok(ChunkReply::Stored) => put.push(index),
            Ok(_) => {
                take_back(transport, &manifest, &put);
                return Err(ChunkError::UnexpectedReply {
                    asked: ClusterOp::ChunkWrite,
                });
            }
            Err(error) => {
                take_back(transport, &manifest, &put);
                return Err(error);
            }
        }
    }
    Ok(Staged { manifest })
}

/// Publishes a staged stripe if its segment's manifest is still the one read at `read`'s revision
/// (absent for `None`), and of an earlier generation. A writer whose manifest certainly did not
/// land (a stale generation, a lost race, or Meta refused the commit outright) takes its own shards
/// back before returning; one whose outcome is unknown (a timeout, an unavailable or
/// unknown-outcome Meta) keeps them, since the manifest may have landed, and a stripe that did not
/// is collected once a later generation publishes.
///
/// # Errors
/// [`ChunkError::StaleGeneration`], [`ChunkError::ManifestRaced`] when another writer published
/// first, or Meta's refusal.
pub fn publish<T: ChunkTransport, R: Records + ?Sized>(
    transport: &mut T,
    meta: &ManifestStore<'_, R>,
    staged: Staged,
    read: Option<(&SegmentManifest, Rev)>,
    until: Instant,
) -> Result<Published, ChunkError> {
    match meta.publish(&staged.manifest, read, until) {
        Ok(rev) => Ok(Published {
            manifest: staged.manifest,
            rev,
        }),
        Err(error) if certainly_unpublished(&error) => {
            let all: Vec<usize> = (0..staged.manifest.codec.total_shards()).collect();
            take_back(transport, &staged.manifest, &all);
            Err(error)
        }
        Err(error) => Err(error),
    }
}

/// Whether a failed publish left Meta without its manifest for certain: the generation was stale,
/// the manifest never encoded, the condition failed, or Meta refused the transaction itself. Any
/// other refusal may follow a commit that landed.
fn certainly_unpublished(error: &ChunkError) -> bool {
    matches!(
        error,
        ChunkError::StaleGeneration { .. }
            | ChunkError::ManifestRaced { .. }
            | ChunkError::MalformedManifest { .. }
            | ChunkError::Meta(
                Refusal::TooLarge { .. } | Refusal::Invalid { .. } | Refusal::Full { .. }
            )
    )
}

/// Reads segment `segment`: its data shards, each checked against the manifest's SHA-256 of it;
/// any damaged or missing one rebuilt from the fewest peers its codec needs (an LRC's local group)
/// and checked again; the key's commitment to the manifest checked and the sealed bytes opened
/// under their tag; and only then, the key let go, the rebuilt shards written back to their nodes,
/// so bytes that fail the MAC never reach a node.
///
/// # Errors
/// [`ChunkError::NoManifest`], [`ChunkError::Tampered`] when the commitment or the MAC fails, the
/// codec's refusal when too many shards are gone, or a node's refusal other than a lost or damaged
/// shard.
pub fn read<T: ChunkTransport, R: Records + ?Sized>(
    transport: &mut T,
    meta: &ManifestStore<'_, R>,
    cell_key: &WrappingKey,
    segment: SegmentId,
    until: Instant,
) -> Result<ReadOutcome, ChunkError> {
    let (manifest, _) = meta
        .load(segment, until)?
        .ok_or(ChunkError::NoManifest { segment })?;
    let want = ShardMask::from_indices(0..manifest.codec.data_shards())?;
    let mut stripe = Gathered::new(&manifest)?;
    let repair_inputs = stripe.gather(transport, want)?;
    let rebuilt = stripe.rebuilt_shards()?;

    let data_len = sized(manifest.codec.data_shards(), stripe.shard_len)?;
    let payload_len = usize::try_from(manifest.payload_len).map_err(|_| ChunkError::Overflow {
        what: "payload length",
    })?;
    if payload_len > data_len {
        return Err(ChunkError::MalformedManifest {
            why: "payload past its shards",
        });
    }
    let mut payload = std::mem::take(&mut stripe.bytes);
    let sealed = payload
        .get_mut(..data_len)
        .ok_or(ChunkError::Overflow { what: "stripe" })?;
    {
        let secret = cell_key.unwrap(&manifest.key.wrapped()?)?;
        manifest.check_commitment(&secret)?;
        match VersionKey::new(&secret, segment.0)?.open(
            manifest.stripe.generation,
            SEALED_INDEX,
            true,
            sealed,
            &manifest.key.tag,
        ) {
            Ok(()) => {}
            Err(SealError::Open) => return Err(ChunkError::Tampered { segment }),
            Err(other) => return Err(ChunkError::Seal(other)),
        }
    }
    payload.truncate(payload_len);
    let unhealed = stripe.write_back(transport, rebuilt);
    Ok(ReadOutcome {
        payload,
        rebuilt: stripe.rebuilt,
        repair_inputs,
        unhealed,
    })
}

/// Repairs segment `segment`'s whole stripe, parities included, without its key: every shard is
/// checked against the manifest's SHA-256 of it, and those damaged or missing are rebuilt from
/// the ones that match, checked again, and written back.
///
/// # Errors
/// [`ChunkError::NoManifest`], the codec's refusal when too many shards are gone, or a node's
/// refusal other than a lost or damaged shard.
pub fn repair<T: ChunkTransport, R: Records + ?Sized>(
    transport: &mut T,
    meta: &ManifestStore<'_, R>,
    segment: SegmentId,
    until: Instant,
) -> Result<RepairOutcome, ChunkError> {
    let (manifest, _) = meta
        .load(segment, until)?
        .ok_or(ChunkError::NoManifest { segment })?;
    let want = ShardMask::from_indices(0..manifest.codec.total_shards())?;
    let mut stripe = Gathered::new(&manifest)?;
    stripe.gather(transport, want)?;
    let rebuilt = stripe.rebuilt_shards()?;
    let unhealed = stripe.write_back(transport, rebuilt);
    Ok(RepairOutcome {
        rebuilt: stripe.rebuilt,
        unhealed,
    })
}

/// Removes, from each of `nodes`, every chunk of `segment` its published manifest has superseded:
/// another stripe's, of its generation or an older one. A stripe of a newer generation is a
/// writer's that has not published yet, and is left alone, as is any key a node lists for another
/// segment.
///
/// # Errors
/// [`ChunkError::NoManifest`], or a node's refusal other than being unreachable.
pub fn collect<T: ChunkTransport, R: Records + ?Sized>(
    transport: &mut T,
    meta: &ManifestStore<'_, R>,
    segment: SegmentId,
    nodes: &[NodeId],
    until: Instant,
) -> Result<Collected, ChunkError> {
    let (manifest, _) = meta
        .load(segment, until)?
        .ok_or(ChunkError::NoManifest { segment })?;
    let mut collected = Collected::default();
    for node in nodes.iter().copied().collect::<BTreeSet<_>>() {
        let keys = match transport.call(node, ChunkRequest::List { segment }) {
            Ok(ChunkReply::Listed(keys)) => keys,
            Ok(_) => {
                return Err(ChunkError::UnexpectedReply {
                    asked: ClusterOp::ChunkWrite,
                });
            }
            Err(ChunkError::Unreachable { .. }) => {
                collected.unreachable.push(node);
                continue;
            }
            Err(error) => return Err(error),
        };
        for key in keys.into_iter().filter(|key| key.stripe.segment == segment) {
            let superseded = key.stripe != manifest.stripe
                && key.stripe.generation <= manifest.stripe.generation;
            if !superseded {
                continue;
            }
            match transport.call(node, ChunkRequest::Delete { key }) {
                Ok(ChunkReply::Deleted { existed: true }) => {
                    collected.deleted = collected.deleted.saturating_add(1);
                }
                Ok(ChunkReply::Deleted { existed: false }) => {}
                Ok(_) => {
                    return Err(ChunkError::UnexpectedReply {
                        asked: ClusterOp::ChunkWrite,
                    });
                }
                Err(ChunkError::Unreachable { .. }) => {
                    collected.unreachable.push(node);
                    break;
                }
                Err(error) => return Err(error),
            }
        }
    }
    Ok(collected)
}

/// How a shard was found unusable, which says how to write its rebuilt bytes back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Loss {
    /// Its node does not have it: put it again.
    Missing,
    /// Its node has other bytes than its hash's: heal them.
    Damaged,
    /// Its node did not answer: nothing to write back to.
    Unreachable,
}

/// A stripe being read: its buffer, which shards it holds, which are lost and how.
struct Gathered<'m> {
    manifest: &'m SegmentManifest,
    codec: Codec,
    shard_len: usize,
    bytes: Vec<u8>,
    held: ShardMask,
    lost: BTreeMap<usize, Loss>,
    rebuilt: ShardMask,
}

impl<'m> Gathered<'m> {
    fn new(manifest: &'m SegmentManifest) -> Result<Self, ChunkError> {
        let shard_len = usize::try_from(manifest.shard_len).map_err(|_| ChunkError::Overflow {
            what: "shard length",
        })?;
        Ok(Self {
            manifest,
            codec: manifest.codec.codec()?,
            shard_len,
            bytes: zeroed(manifest.codec.total_shards(), shard_len)?,
            held: ShardMask::EMPTY,
            lost: BTreeMap::new(),
            rebuilt: ShardMask::EMPTY,
        })
    }

    fn lost_mask(&self) -> Result<ShardMask, ChunkError> {
        Ok(ShardMask::from_indices(self.lost.keys().copied())?)
    }

    /// Holds every shard of `want`, fetching them and, for those lost, the peers the codec's plan
    /// reads; returns the shards rebuilds read. Each pass fetches at least one shard or rebuilds,
    /// so it ends within a pass per shard.
    fn gather<T: ChunkTransport>(
        &mut self,
        transport: &mut T,
        want: ShardMask,
    ) -> Result<ShardMask, ChunkError> {
        let segment = self.manifest.stripe.segment;
        for shard in want.iter() {
            self.fetch(transport, shard)?;
        }
        let mut inputs = ShardMask::EMPTY;
        for _ in 0..=self.manifest.codec.total_shards() {
            let lost = self.lost_mask()?;
            if want.iter().all(|shard| self.held.contains(shard)) {
                return Ok(inputs);
            }
            let reads = match &self.codec {
                Codec::Lrc(lrc) => lrc.plan(lost)?.reads(),
                Codec::Clay(clay) if lost.count() > clay.parity_shards() => {
                    return Err(ErasureError::InsufficientShards {
                        lost: lost.count(),
                        tolerable: clay.parity_shards(),
                    }
                    .into());
                }
                Codec::Clay(clay) => ShardMask::from_indices(
                    (0..clay.total_shards()).filter(|shard| !lost.contains(*shard)),
                )?,
            };
            let missing: Vec<usize> = reads
                .iter()
                .filter(|shard| !self.held.contains(*shard))
                .collect();
            if missing.is_empty() {
                self.rebuild(lost)?;
                inputs = inputs.union(reads);
                continue;
            }
            for shard in missing {
                self.fetch(transport, shard)?;
            }
        }
        Err(ChunkError::RepairStalled { segment })
    }

    /// Fetches shard `shard` into the buffer if its node returns bytes of its SHA-256; a missing,
    /// damaged or unreachable shard is recorded lost, any other refusal returned.
    fn fetch<T: ChunkTransport>(
        &mut self,
        transport: &mut T,
        shard: usize,
    ) -> Result<(), ChunkError> {
        let (node, key) = locate(self.manifest, shard)?;
        let loss = match transport.call(node, ChunkRequest::Get { key }) {
            Ok(ChunkReply::Shard(bytes)) => {
                if bytes.len() == self.shard_len && self.manifest.is_shard(shard, &bytes) {
                    self.slot(shard)?.copy_from_slice(&bytes);
                    self.held = self.held.with(shard)?;
                    return Ok(());
                }
                Loss::Damaged
            }
            Ok(_) => {
                return Err(ChunkError::UnexpectedReply {
                    asked: ClusterOp::ChunkRead,
                });
            }
            Err(ChunkError::Missing { .. }) => Loss::Missing,
            Err(ChunkError::Corrupt { .. }) => Loss::Damaged,
            Err(ChunkError::Unreachable { .. }) => Loss::Unreachable,
            Err(error) => return Err(error),
        };
        self.lost.insert(shard, loss);
        Ok(())
    }

    /// Rebuilds every lost shard from the held ones and checks each against its SHA-256; a
    /// rebuilt shard that fails it is refused, never held.
    fn rebuild(&mut self, lost: ShardMask) -> Result<(), ChunkError> {
        let mut shards: Vec<&mut [u8]> = self.bytes.chunks_exact_mut(self.shard_len).collect();
        match &self.codec {
            Codec::Lrc(lrc) => {
                lrc.reconstruct(&mut shards, lost)?;
            }
            Codec::Clay(clay) => clay.reconstruct(&mut shards, lost)?,
        }
        for shard in lost.iter() {
            let bytes = shards
                .get(shard)
                .ok_or(ChunkError::MalformedManifest { why: "shard index" })?;
            if !self.manifest.is_shard(shard, bytes) {
                return Err(ErasureError::CorruptedShard { shard }.into());
            }
        }
        self.held = self.held.union(lost);
        self.rebuilt = self.rebuilt.union(lost);
        Ok(())
    }

    /// Each rebuilt shard's bytes, copied before an open decrypts the data shards in place.
    fn rebuilt_shards(&self) -> Result<Vec<(usize, Vec<u8>)>, ChunkError> {
        self.rebuilt
            .iter()
            .map(|shard| {
                let range = self.range(shard)?;
                self.bytes
                    .get(range)
                    .map(|bytes| (shard, bytes.to_vec()))
                    .ok_or(ChunkError::MalformedManifest { why: "shard index" })
            })
            .collect()
    }

    /// Writes each rebuilt shard back to its node: a missing one put again, a damaged one healed.
    /// What a node refuses is returned, never dropped.
    fn write_back<T: ChunkTransport>(
        &self,
        transport: &mut T,
        rebuilt: Vec<(usize, Vec<u8>)>,
    ) -> Vec<Unhealed> {
        let mut unhealed = Vec::new();
        for (shard, bytes) in rebuilt {
            if let Err(error) = self.write_one(transport, shard, bytes) {
                unhealed.push(Unhealed { shard, error });
            }
        }
        unhealed
    }

    fn write_one<T: ChunkTransport>(
        &self,
        transport: &mut T,
        shard: usize,
        bytes: Vec<u8>,
    ) -> Result<(), ChunkError> {
        let (node, key) = locate(self.manifest, shard)?;
        let digest = *self
            .manifest
            .digests
            .get(shard)
            .ok_or(ChunkError::MalformedManifest {
                why: "digest count",
            })?;
        let request = match self.lost.get(&shard) {
            Some(Loss::Missing) => ChunkRequest::Put { key, bytes, digest },
            Some(Loss::Damaged) => ChunkRequest::Heal { key, bytes, digest },
            Some(Loss::Unreachable) | None => return Err(ChunkError::Unreachable { node }),
        };
        match transport.call(node, request)? {
            ChunkReply::Stored | ChunkReply::Healed => Ok(()),
            _ => Err(ChunkError::UnexpectedReply {
                asked: ClusterOp::ChunkWrite,
            }),
        }
    }

    fn range(&self, shard: usize) -> Result<std::ops::Range<usize>, ChunkError> {
        let start = sized(shard, self.shard_len)?;
        let end = start
            .checked_add(self.shard_len)
            .ok_or(ChunkError::Overflow { what: "stripe" })?;
        Ok(start..end)
    }

    fn slot(&mut self, shard: usize) -> Result<&mut [u8], ChunkError> {
        let range = self.range(shard)?;
        self.bytes
            .get_mut(range)
            .ok_or(ChunkError::MalformedManifest { why: "shard index" })
    }
}

/// The node of shard `shard` and the key it is stored under.
fn locate(manifest: &SegmentManifest, shard: usize) -> Result<(NodeId, ChunkKey), ChunkError> {
    let node = manifest
        .placement
        .node(shard)
        .ok_or(ChunkError::MalformedManifest {
            why: "placement count",
        })?;
    let index = u8::try_from(shard).map_err(|_| ChunkError::Overflow {
        what: "shard index",
    })?;
    Ok((
        node,
        ChunkKey {
            stripe: manifest.stripe,
            shard: index,
        },
    ))
}

/// Deletes the shards `shards` of a stripe that will not be published. A chunk a node refuses to
/// delete is reported as an event and stays for [`collect`].
fn take_back<T: ChunkTransport>(transport: &mut T, manifest: &SegmentManifest, shards: &[usize]) {
    for &shard in shards {
        let refused = locate(manifest, shard)
            .and_then(|(node, key)| transport.call(node, ChunkRequest::Delete { key }));
        if let Err(error) = refused {
            tracing::warn!(
                target: "amphora.chunk.take_back",
                event = "take_back_refused",
                shard,
                %error,
            );
        }
    }
}

fn sized(count: usize, shard_len: usize) -> Result<usize, ChunkError> {
    count
        .checked_mul(shard_len)
        .ok_or(ChunkError::Overflow { what: "stripe" })
}

/// A zeroed stripe buffer; memory the allocator refuses is a typed refusal, never an abort.
fn zeroed(count: usize, shard_len: usize) -> Result<Vec<u8>, ChunkError> {
    let bytes = sized(count, shard_len)?;
    let mut stripe = Vec::new();
    stripe
        .try_reserve_exact(bytes)
        .map_err(|_| ChunkError::OutOfMemory { bytes })?;
    stripe.resize(bytes, 0);
    Ok(stripe)
}
