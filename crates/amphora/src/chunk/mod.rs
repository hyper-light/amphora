//! The erasure-coded chunk mesh (DISTRIBUTED.md item 14.4, `--role chunk`): a segment is sealed
//! whole by hyper-seal (AES-256-GCM under a key of its own, wrapped by the cell's key), the sealed
//! bytes are striped by `amphora-erasure` (LRC(12,2,2), LRC(4,2,1) or Clay(14,10)) one shard per
//! fate-disjoint node, and the stripe's manifest is published into Meta with a compare-and-swap.
//!
//! Chunk nodes hold only sealed shards and their CRC-32C digests, never a key: a shard is
//! encrypted at rest and in transit, and a node can check and repair what it holds without being
//! able to read it. A reader or a repair checks every shard against the manifest's SHA-256 of it,
//! which the segment's key commits to, since a node can forge bytes that keep their CRC-32C;
//! rebuilds damaged or missing ones from their local group; and a reader then opens the segment,
//! whose GCM tag fails on any change the hashes let through.
//!
//! - [`manifest`]: the stripe's record, the codec choice and the CAS that publishes it.
//! - [`server`]: a chunk node's store and the RPCs it serves behind the cell-scoped role check
//!   (item 14.7), and [`server::MemoryMesh`], the deterministic in-memory transport.
//! - [`client`]: staging, publishing, reading, repairing and collecting a segment's chunks.

pub mod client;
pub mod manifest;
pub mod server;

use amphora_api::{Refusal, Rev};
use amphora_erasure::ErasureError;
use hyper_seal::SealError;
use serde::{Deserialize, Serialize};

use crate::identity::rbac::{AuthRefusal, ClusterOp};
use crate::reshard::NodeId;

/// A segment's identity, and the additional data every seal of its bytes authenticates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SegmentId(pub [u8; 16]);

/// One encoding of a segment: its generation, and the attempt that wrote it, so two compactors
/// encoding the same generation never write the same chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StripeId {
    pub segment: SegmentId,
    pub generation: u64,
    pub attempt: [u8; 16],
}

/// One shard of one stripe: what a chunk node stores bytes under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ChunkKey {
    pub stripe: StripeId,
    pub shard: u8,
}

/// A request one node makes of a chunk node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkRequest {
    /// Store a new shard; storing the same bytes again is a no-op.
    Put {
        key: ChunkKey,
        bytes: Vec<u8>,
        digest: u32,
    },
    /// Read a shard, checked against its stored digest.
    Get { key: ChunkKey },
    /// Remove a shard.
    Delete { key: ChunkKey },
    /// Check every stored shard against its digest.
    Scrub,
    /// Replace a damaged shard's bytes with ones that match its stored digest.
    Heal {
        key: ChunkKey,
        bytes: Vec<u8>,
        digest: u32,
    },
    /// Every chunk stored for a segment, for collection.
    List { segment: SegmentId },
}

impl ChunkRequest {
    /// The operation the role check judges this request as: a shard read by key spans cells and
    /// roles that read chunks; a scrub or a listing walks every chunk the node holds, and like a
    /// write is the node's own cell's writers' alone.
    #[must_use]
    pub const fn op(&self) -> ClusterOp {
        match self {
            Self::Get { .. } => ClusterOp::ChunkRead,
            Self::Put { .. }
            | Self::Delete { .. }
            | Self::Heal { .. }
            | Self::Scrub
            | Self::List { .. } => ClusterOp::ChunkWrite,
        }
    }
}

/// A chunk node's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkReply {
    Stored,
    Shard(Vec<u8>),
    Deleted { existed: bool },
    Scrubbed { damaged: Vec<ChunkKey> },
    Healed,
    Listed(Vec<ChunkKey>),
}

/// How a node reaches chunk nodes: the mutual-TLS transport in a cluster, [`server::MemoryMesh`]
/// in simulation. The transport carries the caller's verified identity; the chunk node judges
/// it before reading the request.
pub trait ChunkTransport {
    /// Sends `request` to `node` and returns its reply.
    ///
    /// # Errors
    /// The node's typed refusal, or [`ChunkError::Unreachable`].
    fn call(&mut self, node: NodeId, request: ChunkRequest) -> Result<ChunkReply, ChunkError>;
}

/// Why the chunk mesh refused an operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChunkError {
    #[error("refused by the role check: {0}")]
    Denied(#[from] AuthRefusal),
    #[error("{domains} failure domains hold no stripe: the smallest needs {needed}")]
    InsufficientDomains { domains: usize, needed: usize },
    #[error("a placement names node {node:?} for two local-group members")]
    SharedDomain { node: NodeId },
    #[error("the codec refused: {0}")]
    Erasure(ErasureError),
    #[error("a seal failed: {0}")]
    Seal(SealError),
    #[error("node {node:?} holds no chunk {key:?}")]
    Missing { node: NodeId, key: ChunkKey },
    #[error("chunk {key:?} does not match its digest")]
    Corrupt { key: ChunkKey },
    #[error("chunk {key:?} is stored with other bytes")]
    Conflict { key: ChunkKey },
    #[error("chunk {key:?} has no bytes")]
    EmptyShard { key: ChunkKey },
    #[error("node {node:?} is unreachable")]
    Unreachable { node: NodeId },
    #[error("node {node:?} holds {used} of {capacity} bytes and refuses {asked} more")]
    Full {
        node: NodeId,
        used: u64,
        capacity: u64,
        asked: u64,
    },
    #[error("segment {segment:?}'s manifest moved to {at:?} first")]
    ManifestRaced { segment: SegmentId, at: Option<Rev> },
    #[error("segment {segment:?} generation {generation} is not past published {published}")]
    StaleGeneration {
        segment: SegmentId,
        generation: u64,
        published: u64,
    },
    #[error("segment {segment:?} has no manifest")]
    NoManifest { segment: SegmentId },
    #[error("Meta refused: {0}")]
    Meta(Refusal),
    #[error("a manifest that does not parse: {why}")]
    MalformedManifest { why: &'static str },
    #[error("a {what} past what its counters represent")]
    Overflow { what: &'static str },
    #[error("segment {segment:?} fails its MAC: tampered")]
    Tampered { segment: SegmentId },
    #[error("the reply does not answer a {asked:?} request")]
    UnexpectedReply { asked: ClusterOp },
    #[error("repairing segment {segment:?} read every shard and still lacks some")]
    RepairStalled { segment: SegmentId },
    #[error("a placement of {placed} nodes for a stripe of {shards} shards")]
    PlacementMismatch { placed: usize, shards: usize },
    #[error("{bytes} bytes for a stripe buffer were refused by the allocator")]
    OutOfMemory { bytes: usize },
}

impl From<ErasureError> for ChunkError {
    fn from(error: ErasureError) -> Self {
        Self::Erasure(error)
    }
}

impl From<SealError> for ChunkError {
    fn from(error: SealError) -> Self {
        Self::Seal(error)
    }
}

impl From<Refusal> for ChunkError {
    fn from(refusal: Refusal) -> Self {
        Self::Meta(refusal)
    }
}
