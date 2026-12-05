//! A stripe's manifest: which codec wrote it, where each shard lives, each shard's CRC-32C, and the
//! segment's key wrapped under the cell's key. A manifest is a Meta row keyed by its segment, and
//! moves only by compare-and-swap: the first publish needs the row absent, each later one the row
//! at the revision its writer read, so of two compactors that read the same revision exactly one
//! publishes.

use std::time::Instant;

use amphora_api::{Cond, Consistency, Records, Refusal, Rev, Tx, Write};
use amphora_erasure::{Clay, ErasureError, Lrc, LrcProfile, ShardDigests};
use hyper_seal::keys::{RECORD, Wrapped};
use serde::{Deserialize, Serialize};

use super::{ChunkError, SegmentId, StripeId};
use crate::reshard::NodeId;

/// The Meta family manifests are rows of, keyed by segment.
pub const MANIFEST_FAMILY: &str = "amphora.chunk.manifest";

/// How long the data a segment holds is expected to stay hot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// Read and repaired often: local groups keep a repair to a few reads.
    Hot,
    /// Kept long and repaired rarely: Clay's repair moves the fewest bytes across the network.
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
    /// ([`LrcProfile::for_host_count`]); and below that, the narrowest LRC as long as its local
    /// groups do, its global parity sharing a domain with one member: losing that domain costs the
    /// stripe two shards, within what LRC(4,2,1) always rebuilds, and its group one, rebuilt
    /// locally.
    ///
    /// # Errors
    /// [`ChunkError::InsufficientDomains`] below the narrowest stripe's local groups.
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

    /// The shards that must each sit on a domain of their own: an LRC's local-group members (its
    /// globals may share), every shard of Clay, which has no local groups.
    #[must_use]
    pub const fn disjoint_shards(self) -> usize {
        match self {
            Self::Lrc12_2_2 => LrcProfile::Lrc12_2_2
                .data_shards()
                .saturating_add(LrcProfile::Lrc12_2_2.local_groups()),
            Self::Lrc4_2_1 => LrcProfile::Lrc4_2_1
                .data_shards()
                .saturating_add(LrcProfile::Lrc4_2_1.local_groups()),
            Self::Clay14_10 => self.total_shards(),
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
    /// [`crate::placement::copyset::Copysets`]): shard `i` on member `i mod width`, so with a
    /// member per shard every shard is alone, and with fewer the globals, last in shard order,
    /// share the first members' domains.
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
                shard
                    .checked_rem(width)
                    .and_then(|slot| members.get(slot).copied())
                    .ok_or(ChunkError::InsufficientDomains {
                        domains: members.len(),
                        needed,
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self(nodes))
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

/// The segment's data key, wrapped under the cell's key, and the GCM tag of the sealed segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedKey {
    /// [`Wrapped::encode`]'s record: the parent key's ID and generation (the key epoch), and the
    /// data key under AES-256-KW.
    pub record: Vec<u8>,
    pub tag: [u8; hyper_seal::TAG],
}

impl SealedKey {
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
    /// Each shard's CRC-32C, shard order.
    pub digests: Vec<u32>,
    pub placement: Placement,
    pub key: SealedKey,
}

impl SegmentManifest {
    /// The generation of the cell key that wraps this segment's key.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] for a key record that does not parse.
    pub fn key_epoch(&self) -> Result<u32, ChunkError> {
        Ok(self.key.wrapped()?.generation)
    }

    /// The digests as the codec checks them.
    #[must_use]
    pub fn shard_digests(&self) -> ShardDigests {
        ShardDigests::from_digests(self.digests.clone())
    }

    /// The manifest's Meta bytes.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] when it does not serialize.
    pub fn encode(&self) -> Result<Vec<u8>, ChunkError> {
        postcard::to_allocvec(self).map_err(|_| ChunkError::MalformedManifest { why: "encode" })
    }

    /// Parses a manifest from Meta, refusing one whose parts disagree with its codec.
    ///
    /// # Errors
    /// [`ChunkError::MalformedManifest`] naming what does not hold.
    pub fn decode(bytes: &[u8]) -> Result<Self, ChunkError> {
        let manifest: Self = postcard::from_bytes(bytes)
            .map_err(|_| ChunkError::MalformedManifest { why: "postcard" })?;
        let total = manifest.codec.total_shards();
        if manifest.digests.len() != total {
            return Err(ChunkError::MalformedManifest {
                why: "digest count",
            });
        }
        if manifest.placement.nodes().len() != total {
            return Err(ChunkError::MalformedManifest {
                why: "placement count",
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
            .codec()?
            .shard_len(payload_len, manifest.codec.data_shards())?;
        if u64::try_from(expected).ok() != Some(manifest.shard_len) {
            return Err(ChunkError::MalformedManifest {
                why: "shard length not the codec's for the payload",
            });
        }
        manifest.key.wrapped()?;
        Ok(manifest)
    }
}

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
        row.map(|row| Ok((SegmentManifest::decode(&row.value)?, row.rev)))
            .transpose()
    }

    /// Publishes `manifest` if its segment's row is still where its writer read it: absent for
    /// `read: None`, at that revision for `Some`.
    ///
    /// # Errors
    /// [`ChunkError::ManifestRaced`] when another writer published first, or Meta's refusal.
    pub fn publish(
        &self,
        manifest: &SegmentManifest,
        read: Option<Rev>,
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
            Some(rev) => Cond::At {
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
