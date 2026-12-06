//! A stripe's manifest: which codec wrote it, where each shard lives, each shard's CRC-32C and
//! SHA-256, and the segment's key wrapped under the cell's key. A manifest is a Meta row keyed by
//! its segment, and moves only by compare-and-swap: the first publish needs the row absent, each
//! later one the row at the revision its writer read, so of two compactors that read the same
//! revision exactly one publishes.

use std::time::Instant;

use amphora_api::{Cond, Consistency, Records, Refusal, Rev, Tx, Write};
use amphora_erasure::{Clay, ErasureError, Lrc, LrcProfile};
use hmac::digest::typenum::Unsigned;
use hmac::digest::{CtOutput, OutputSizeUser};
use hmac::{Hmac, Mac};
use hyper_seal::keys::{COMMITMENT, RECORD, Wrapped};
use hyper_seal::{SealError, Secret32, TAG};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ChunkError, SegmentId, StripeId};
use crate::reshard::NodeId;

/// The Meta family manifests are rows of, keyed by segment.
pub const MANIFEST_FAMILY: &str = "amphora.chunk.manifest";

/// How long the data a segment holds is expected to stay hot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// Read and repaired often: local groups keep a repair to a few reads.
    Hot,
    /// Kept long and repaired rarely: Clay(14,10) is minimum-storage regenerating, so a repair
    /// can be served by sub-chunks of each helper rather than whole shards. This mesh's transport
    /// moves whole shards (a `Get` returns one), so a repair here reads every surviving shard;
    /// the sub-chunk reads wait on a transport that serves byte ranges.
    Archival,
}

/// The codec a stripe is written with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodecKind {
    Lrc12_2_2,
    Lrc4_2_1,
    Clay14_10,
}

/// Clay(14,10)'s data shards (DISTRIBUTED.md item 14.4).
const CLAY_DATA: usize = 10;
/// Clay(14,10)'s parity shards.
const CLAY_PARITY: usize = 4;

/// The narrowest stripe, the one a cluster too small for any fully disjoint stripe falls back to.
const FLOOR: LrcProfile = LrcProfile::Lrc4_2_1;

impl CodecKind {
    /// The codec for a stripe over `domains` fate-disjoint domains.
    ///
    /// An archival stripe is Clay(14,10) when every one of its shards gets a domain of its own.
    /// Otherwise the most storage-efficient LRC whose shards each get a domain of their own
    /// ([`LrcProfile::for_host_count`]); and below that, the narrowest LRC on one domain per data
    /// shard, one for its global parity and one its two local parities share
    /// ([`Self::disjoint_shards`]).
    ///
    /// # Errors
    /// [`ChunkError::InsufficientDomains`] below the narrowest stripe's domains.
    pub fn for_domains(domains: usize, tier: Tier) -> Result<Self, ChunkError> {
        if tier == Tier::Archival && domains >= Self::Clay14_10.total_shards() {
            return Ok(Self::Clay14_10);
        }
        match LrcProfile::for_host_count(domains) {
            Ok(profile) => Ok(Self::from(profile)),
            Err(ErasureError::InsufficientHosts { .. }) if domains >= Self::floor_domains()? => {
                Ok(Self::from(FLOOR))
            }
            Err(ErasureError::InsufficientHosts { .. }) => Err(ChunkError::InsufficientDomains {
                domains,
                needed: Self::floor_domains()?,
            }),
            Err(other) => Err(ChunkError::Erasure(other)),
        }
    }

    /// The domains the narrowest stripe's local groups need: its data shards and local parities.
    fn floor_domains() -> Result<usize, ChunkError> {
        FLOOR
            .data_shards()
            .checked_add(FLOOR.local_groups())
            .ok_or(ChunkError::Overflow {
                what: "domain count",
            })
    }

    #[must_use]
    pub const fn total_shards(self) -> usize {
        match self {
            Self::Lrc12_2_2 => LrcProfile::Lrc12_2_2.total_shards(),
            Self::Lrc4_2_1 => LrcProfile::Lrc4_2_1.total_shards(),
            Self::Clay14_10 => CLAY_DATA.saturating_add(CLAY_PARITY),
        }
    }

    #[must_use]
    pub const fn data_shards(self) -> usize {
        match self {
            Self::Lrc12_2_2 => LrcProfile::Lrc12_2_2.data_shards(),
            Self::Lrc4_2_1 => LrcProfile::Lrc4_2_1.data_shards(),
            Self::Clay14_10 => CLAY_DATA,
        }
    }

    /// The fate-disjoint domains a stripe needs: one per shard, except that LRC(4,2,1)'s two local
    /// parities may share one. Losing that domain and any other then costs the stripe at most one
    /// data shard beside the two local parities, which the global parity rebuilds; every other
    /// sharing loses a pair LRC(4,2,1) cannot rebuild (a data shard with the global parity, then
    /// its group's other data shard).
    #[must_use]
    pub const fn disjoint_shards(self) -> usize {
        match self {
            Self::Lrc4_2_1 => LrcProfile::Lrc4_2_1
                .data_shards()
                .saturating_add(LrcProfile::Lrc4_2_1.local_groups()),
            Self::Lrc12_2_2 | Self::Clay14_10 => self.total_shards(),
        }
    }

    /// The slot, of `members` fate-disjoint ones, shard `shard` sits on: its own with a member per
    /// shard; on LRC(4,2,1)'s six, data shards on the first four, the global parity on the fifth,
    /// and the two local parities together on the sixth ([`Self::disjoint_shards`]). `None` for a
    /// shard past the stripe or too few members.
    const fn slot(self, shard: usize, members: usize) -> Option<usize> {
        let total = self.total_shards();
        if shard >= total {
            return None;
        }
        if members >= total {
            return Some(shard);
        }
        let Self::Lrc4_2_1 = self else {
            return None;
        };
        let data = LrcProfile::Lrc4_2_1.data_shards();
        let locals = LrcProfile::Lrc4_2_1.local_groups();
        if members != self.disjoint_shards() {
            return None;
        }
        if shard < data {
            Some(shard)
        } else if shard < data.saturating_add(locals) {
            members.checked_sub(1)
        } else {
            shard.checked_sub(locals)
        }
    }

    /// The byte that names the codec in a manifest's commitment: its variant's place, as postcard
    /// writes it, so codecs are only ever appended.
    const fn tag(self) -> u8 {
        match self {
            Self::Lrc12_2_2 => 0,
            Self::Lrc4_2_1 => 1,
            Self::Clay14_10 => 2,
        }
    }

    /// The codec itself.
    ///
    /// # Errors
    /// [`ChunkError::Erasure`] when Clay's geometry is refused.
    pub fn codec(self) -> Result<Codec, ChunkError> {
        Ok(match self {
            Self::Lrc12_2_2 => Codec::Lrc(Lrc::new(LrcProfile::Lrc12_2_2)),
            Self::Lrc4_2_1 => Codec::Lrc(Lrc::new(LrcProfile::Lrc4_2_1)),
            Self::Clay14_10 => Codec::Clay(Box::new(Clay::new(CLAY_DATA, CLAY_PARITY)?)),
        })
    }
}

impl From<LrcProfile> for CodecKind {
    fn from(profile: LrcProfile) -> Self {
        match profile {
            LrcProfile::Lrc12_2_2 => Self::Lrc12_2_2,
            LrcProfile::Lrc4_2_1 => Self::Lrc4_2_1,
        }
    }
}

/// A built codec.
pub enum Codec {
    Lrc(Lrc),
    Clay(Box<Clay>),
}

impl Codec {
    /// The shard length a whole number of codec units needs to hold `bytes` across `data` shards:
    /// Clay splits a shard into its sub-packetization's sub-chunks, an LRC shard is bytes.
    ///
    /// # Errors
    /// [`ChunkError::Overflow`] past `usize`.
    pub fn shard_len(&self, bytes: usize, data: usize) -> Result<usize, ChunkError> {
        let overflow = ChunkError::Overflow {
            what: "shard length",
        };
        let unit = match self {
            Self::Lrc(_) => 1,
            Self::Clay(clay) => clay.sub_packetization(),
        };
        let per_shard = bytes.max(1).div_ceil(data.max(1));
        per_shard
            .div_ceil(unit.max(1))
            .checked_mul(unit.max(1))
            .ok_or(overflow)
    }

    /// Fills the parity shards from the data shards.
    ///
    /// # Errors
    /// [`ChunkError::Erasure`] for a stripe of the wrong shape.
    pub fn encode(&self, shards: &mut [&mut [u8]]) -> Result<(), ChunkError> {
        match self {
            Self::Lrc(lrc) => lrc.encode(shards)?,
            Self::Clay(clay) => clay.encode(shards)?,
        }
        Ok(())
    }
}

/// Which node holds each shard of a stripe, shard order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placement(Vec<NodeId>);

impl Placement {
    /// Spreads `codec`'s shards over `members`, one node per fate-disjoint domain (a copyset of
    /// [`crate::placement::copyset::Copysets`]): with a member per shard every shard is alone, and
    /// LRC(4,2,1) on six puts its two local parities on one ([`CodecKind::disjoint_shards`]).
    ///
    /// # Errors
    /// [`ChunkError::InsufficientDomains`] for fewer members than the codec's local groups need,
    /// [`ChunkError::SharedDomain`] for a node named twice.
    pub fn spread(codec: CodecKind, members: &[NodeId]) -> Result<Self, ChunkError> {
        let needed = codec.disjoint_shards();
        if members.len() < needed {
            return Err(ChunkError::InsufficientDomains {
                domains: members.len(),
                needed,
            });
        }
        let mut seen = std::collections::BTreeSet::new();
        for node in members {
            if !seen.insert(*node) {
                return Err(ChunkError::SharedDomain { node: *node });
            }
        }
        let width = members.len().min(codec.total_shards());
        let nodes = (0..codec.total_shards())
            .map(|shard| {
                codec
                    .slot(shard, width)
                    .and_then(|slot| members.get(slot).copied())
                    .ok_or(ChunkError::InsufficientDomains {
                        domains: members.len(),
                        needed,
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self(nodes))
    }

    /// Whether this is the placement [`Self::spread`] makes for `codec` over its own nodes: each
    /// node in one domain, and shards sharing a node only where `codec` lets them.
    pub(super) fn is_spread_of(&self, codec: CodecKind) -> bool {
        let width = self
            .0
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        let mut members = vec![None; width];
        for (shard, node) in self.0.iter().enumerate() {
            let Some(member) = codec
                .slot(shard, width)
                .and_then(|slot| members.get_mut(slot))
            else {
                return false;
            };
            member.get_or_insert(*node);
        }
        members
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .is_some_and(|members| Self::spread(codec, &members).as_ref() == Ok(self))
    }

    /// The node of shard `shard`.
    #[must_use]
    pub fn node(&self, shard: usize) -> Option<NodeId> {
        self.0.get(shard).copied()
    }

    #[must_use]
    pub fn nodes(&self) -> &[NodeId] {
        &self.0
    }
}

/// The segment's data key, wrapped under the cell's key, the GCM tag of the sealed segment, and
/// the key's commitment to the manifest fields the tag does not cover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedKey {
    /// [`Wrapped::encode`]'s record: the parent key's ID and generation (the key epoch), and the
    /// data key under AES-256-KW.
    pub record: Vec<u8>,
    pub tag: [u8; TAG],
    /// [`SealedKey::commit`]'s HMAC-SHA-256 under the data key.
    pub commitment: [u8; COMMITMENT],
}

/// What starts every manifest commitment, so a MAC made under the same key for anything else
/// never verifies as one.
const COMMIT_LABEL: &[u8] = b"amphora.chunk.manifest.v1";

impl SealedKey {
    /// The data key `secret`'s commitment to a stripe's identity, codec, lengths and shards:
    /// HMAC-SHA-256 (RFC 2104) over the label, segment, generation, attempt, codec, payload and
    /// shard lengths, and each shard's SHA-256 in shard order. GCM authenticates the sealed bytes
    /// and the segment; this binds the key to the rest, so a manifest rewritten in Meta (a payload
    /// cut short, another codec, another generation, other shards) and a key that is not the one
    /// sealed are caught before anything opens.
    ///
    /// # Errors
    /// [`ChunkError::Seal`] when the MAC refuses the key.
    pub fn commit(
        secret: &Secret32,
        stripe: &StripeId,
        codec: CodecKind,
        payload_len: u64,
        shard_len: u64,
        shard_hashes: &[[u8; SHARD_HASH]],
    ) -> Result<[u8; COMMITMENT], ChunkError> {
        Ok(
            Self::mac(secret, stripe, codec, payload_len, shard_len, shard_hashes)?
                .finalize()
                .into_bytes()
                .into(),
        )
    }

    fn mac(
        secret: &Secret32,
        stripe: &StripeId,
        codec: CodecKind,
        payload_len: u64,
        shard_len: u64,
        shard_hashes: &[[u8; SHARD_HASH]],
    ) -> Result<Hmac<Sha256>, ChunkError> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(secret.bytes())
            .map_err(|_| ChunkError::Seal(SealError::Seal))?;
        mac.update(COMMIT_LABEL);
        mac.update(&stripe.segment.0);
        mac.update(&stripe.generation.to_le_bytes());
        mac.update(&stripe.attempt);
        mac.update(&[codec.tag()]);
        mac.update(&payload_len.to_le_bytes());
        mac.update(&shard_len.to_le_bytes());
        for hash in shard_hashes {
            mac.update(hash);
        }
        Ok(mac)
    }

    /// The wrapped key the record holds.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] for a record that does not parse.
    pub fn wrapped(&self) -> Result<Wrapped, ChunkError> {
        Wrapped::decode(&self.record)
            .map_err(|_| ChunkError::MalformedManifest { why: "key record" })
    }
}

/// A published stripe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentManifest {
    pub stripe: StripeId,
    pub codec: CodecKind,
    /// The segment's bytes; the stripe's data shards hold them sealed and padded.
    pub payload_len: u64,
    pub shard_len: u64,
    /// Each shard's CRC-32C, shard order: what its node checks it against.
    pub digests: Vec<u32>,
    /// Each shard's SHA-256, shard order, which the key commits to: what a reader or a repair
    /// checks it against, since a node can forge bytes that keep their CRC-32C.
    pub shard_hashes: Vec<[u8; SHARD_HASH]>,
    pub placement: Placement,
    pub key: SealedKey,
}

/// A shard's SHA-256 (FIPS 180-4) digest's bytes.
pub const SHARD_HASH: usize = <<Sha256 as OutputSizeUser>::OutputSize as Unsigned>::USIZE;

/// Shard `shard`'s SHA-256.
pub(super) fn shard_hash(shard: &[u8]) -> [u8; SHARD_HASH] {
    Sha256::digest(shard).into()
}

/// The sealed bytes of a `codec` stripe of shards `shard_len` long, its data shards, while one
/// AES-GCM invocation seals them; `None` past that.
pub(super) fn sealed_len(codec: CodecKind, shard_len: usize) -> Option<usize> {
    codec
        .data_shards()
        .checked_mul(shard_len)
        .filter(|sealed| u64::try_from(*sealed).is_ok_and(|sealed| sealed <= GCM_MAX_PLAINTEXT))
}

impl SegmentManifest {
    /// The generation of the cell key that wraps this segment's key.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] for a key record that does not parse.
    pub fn key_epoch(&self) -> Result<u32, ChunkError> {
        Ok(self.key.wrapped()?.generation)
    }

    /// The generation a stripe replacing this one is staged at.
    ///
    /// # Errors
    /// [`ChunkError::Overflow`] past `u64`.
    pub fn next_generation(&self) -> Result<u64, ChunkError> {
        self.stripe
            .generation
            .checked_add(1)
            .ok_or(ChunkError::Overflow { what: "generation" })
    }

    /// Whether `secret`, unwrapped from this manifest's key record, committed to its stripe, codec,
    /// lengths and shard hashes, compared in constant time.
    ///
    /// # Errors
    /// [`ChunkError::Tampered`] when it did not, [`ChunkError::Seal`] when the MAC refuses the key.
    pub fn check_commitment(&self, secret: &Secret32) -> Result<(), ChunkError> {
        SealedKey::mac(
            secret,
            &self.stripe,
            self.codec,
            self.payload_len,
            self.shard_len,
            &self.shard_hashes,
        )?
        .verify_slice(&self.key.commitment)
        .map_err(|_| ChunkError::Tampered {
            segment: self.stripe.segment,
        })
    }

    /// Whether `bytes` are shard `shard`'s by its SHA-256, compared in constant time.
    pub(super) fn is_shard(&self, shard: usize, bytes: &[u8]) -> bool {
        self.shard_hashes.get(shard).is_some_and(|hash| {
            CtOutput::<Sha256>::new(Sha256::digest(bytes)) == CtOutput::new((*hash).into())
        })
    }

    /// The manifest's Meta bytes.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] when it does not serialize.
    pub fn encode(&self) -> Result<Vec<u8>, ChunkError> {
        postcard::to_allocvec(self).map_err(|_| ChunkError::MalformedManifest { why: "encode" })
    }

    /// Parses a manifest from Meta, refusing one longer than any manifest, with bytes past its
    /// end, or whose parts disagree with its codec: its digests, shard hashes and placement, the
    /// shard length its payload needs, a stripe past memory, or sealed bytes past one GCM message.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] naming what does not hold.
    pub fn decode(bytes: &[u8]) -> Result<Self, ChunkError> {
        if bytes.len() > MAX_ENCODED_MANIFEST_BYTES {
            return Err(ChunkError::MalformedManifest {
                why: "longer than any manifest",
            });
        }
        let (manifest, rest): (Self, &[u8]) = postcard::take_from_bytes(bytes)
            .map_err(|_| ChunkError::MalformedManifest { why: "postcard" })?;
        if !rest.is_empty() {
            return Err(ChunkError::MalformedManifest {
                why: "bytes past the manifest",
            });
        }
        let total = manifest.codec.total_shards();
        if manifest.digests.len() != total {
            return Err(ChunkError::MalformedManifest {
                why: "digest count",
            });
        }
        if manifest.shard_hashes.len() != total {
            return Err(ChunkError::MalformedManifest {
                why: "shard hash count",
            });
        }
        if manifest.placement.nodes().len() != total {
            return Err(ChunkError::MalformedManifest {
                why: "placement count",
            });
        }
        if !manifest.placement.is_spread_of(manifest.codec) {
            return Err(ChunkError::MalformedManifest {
                why: "placement shares a domain its codec does not allow",
            });
        }
        if manifest.key.record.len() != RECORD {
            return Err(ChunkError::MalformedManifest {
                why: "key record length",
            });
        }
        let payload_len =
            usize::try_from(manifest.payload_len).map_err(|_| ChunkError::MalformedManifest {
                why: "payload length",
            })?;
        let expected = manifest
            .codec
            .codec()
            .and_then(|codec| codec.shard_len(payload_len, manifest.codec.data_shards()))
            .map_err(|_| ChunkError::MalformedManifest {
                why: "payload length",
            })?;
        if u64::try_from(expected).ok() != Some(manifest.shard_len) {
            return Err(ChunkError::MalformedManifest {
                why: "shard length not the codec's for the payload",
            });
        }
        if total.checked_mul(expected).is_none() {
            return Err(ChunkError::MalformedManifest {
                why: "stripe past memory",
            });
        }
        if sealed_len(manifest.codec, expected).is_none() {
            return Err(ChunkError::MalformedManifest {
                why: "sealed bytes past one GCM message",
            });
        }
        manifest.key.wrapped()?;
        Ok(manifest)
    }
}

/// The most bytes one AES-GCM invocation seals: 2^39 - 256 bits, 2^36 - 32 bytes (NIST SP
/// 800-38D §5.2.1.1).
const GCM_MAX_PLAINTEXT: u64 = 0xF_FFFF_FFE0;

/// Postcard's widest `u64` varint (its wire format: 7 bits a byte).
const VARINT_U64: usize = 10;
/// Postcard's widest `u32` varint.
const VARINT_U32: usize = 5;
/// A sequence's length, postcard's varint, for any length under 128.
const SEQ_LEN: usize = 1;
/// The widest stripe's shards.
const MAX_SHARDS: usize = CodecKind::Lrc12_2_2.total_shards();

/// The longest manifest [`SegmentManifest::encode`] writes: postcard writes fixed arrays and
/// newtypes as their bytes, and a codec as its variant's varint, one byte; every count is the
/// widest stripe's. A test encodes a manifest of every field's widest value and finds this length.
pub const MAX_ENCODED_MANIFEST_BYTES: usize = 16
    + VARINT_U64
    + 16
    + SEQ_LEN
    + VARINT_U64
    + VARINT_U64
    + SEQ_LEN
    + MAX_SHARDS * VARINT_U32
    + SEQ_LEN
    + MAX_SHARDS * SHARD_HASH
    + SEQ_LEN
    + MAX_SHARDS * VARINT_U64
    + SEQ_LEN
    + RECORD
    + TAG
    + COMMITMENT;

/// Manifests in Meta, through Amphora's records API.
pub struct ManifestStore<'a, R: Records + ?Sized> {
    records: &'a R,
}

impl<'a, R: Records + ?Sized> ManifestStore<'a, R> {
    #[must_use]
    pub fn new(records: &'a R) -> Self {
        Self { records }
    }

    /// The segment's manifest and the revision it is at, linearizably.
    ///
    /// # Errors
    /// Meta's refusal, or [`ChunkError::MalformedManifest`].
    pub fn load(
        &self,
        segment: SegmentId,
        until: Instant,
    ) -> Result<Option<(SegmentManifest, Rev)>, ChunkError> {
        let row = self.records.get(
            MANIFEST_FAMILY,
            &segment.0,
            Consistency::Linearizable,
            until,
        )?;
        let Some(row) = row else {
            return Ok(None);
        };
        let manifest = SegmentManifest::decode(&row.value)?;
        if manifest.stripe.segment != segment {
            return Err(ChunkError::MalformedManifest {
                why: "another segment's manifest",
            });
        }
        Ok(Some((manifest, row.rev)))
    }

    /// Publishes `manifest` if its segment's row is still where its writer read it: absent for
    /// `read: None`, and for `Some` the segment's manifest read at that revision, which `manifest`
    /// must supersede with a later generation, so a segment's generations only rise.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] for a manifest read of another segment,
    /// [`ChunkError::StaleGeneration`] for a generation not past the one read,
    /// [`ChunkError::ManifestRaced`] when another writer published first, or Meta's refusal.
    pub fn publish(
        &self,
        manifest: &SegmentManifest,
        read: Option<(&SegmentManifest, Rev)>,
        until: Instant,
    ) -> Result<Rev, ChunkError> {
        let segment = manifest.stripe.segment;
        let family = MANIFEST_FAMILY.to_owned();
        let key = segment.0.to_vec();
        let cond = match read {
            None => Cond::Absent {
                family: family.clone(),
                key: key.clone(),
            },
            Some((prior, _)) if prior.stripe.segment != segment => {
                return Err(ChunkError::MalformedManifest {
                    why: "prior manifest is another segment's",
                });
            }
            Some((prior, _)) if manifest.stripe.generation <= prior.stripe.generation => {
                return Err(ChunkError::StaleGeneration {
                    segment,
                    generation: manifest.stripe.generation,
                    published: prior.stripe.generation,
                });
            }
            Some((_, rev)) => Cond::At {
                family: family.clone(),
                key: key.clone(),
                rev,
            },
        };
        let tx = Tx {
            conds: vec![cond],
            writes: vec![Write::Put {
                family,
                key,
                value: manifest.encode()?,
            }],
        };
        match self.records.commit(tx, until) {
            Ok(rev) => Ok(rev),
            Err(Refusal::Conflict { at, .. }) => Err(ChunkError::ManifestRaced { segment, at }),
            Err(other) => Err(ChunkError::Meta(other)),
        }
    }
}
