//! Consistent-hashed shared distributed NVMe cache over immutable chunk-mesh segments
//! (`docs/design/DISTRIBUTED.md`, Phase 15 Item 15.2: `S15.2.1`–`S15.2.3`; memory accounting
//! contract `AC-MB.1.2` in `docs/requirements.toml`).
//!
//! Three cooperating layers eliminate the disaggregated cold-start cliff without trading
//! cryptographic integrity or memory bounds:
//!
//! - [`maglev`]: O(1) deterministic Maglev consistent hashing (Eisenbud et al., USENIX NSDI 2016)
//!   paired with Mirrokni et al. `1.25x` bounded-load hot-key spill (SODA 2018) and atomic view
//!   swaps across cache-host membership updates.
//! - [`sieve`]: Sharded two-tier `SIEVE` cache (Zhang et al., NSDI 2024) bounded by
//!   [`crate::memory::Budget`] (`Use::Caches`) with optional immutable local NVMe circular-file
//!   backing (zero durability barrier tax) and constant-time FIPS 180-4 SHA-256 verification on
//!   every block read back.
//! - [`single_flight`]: Sharded event-driven request coalescing (`Condvar`, zero polling/sleeps)
//!   collapsing `N` concurrent cold-block misses onto one upstream chunk-mesh read while cleanly
//!   propagating typed errors, cancellations, and leader abandonments.
//! - [`cluster`]: Gateway-side [`CacheCluster`] and [`CacheNode`] integrating bounded-load Maglev
//!   routing, mid-read host failover to secondary cache nodes and the upstream [`ChunkFetcher`],
//!   and tamper-evident local recovery.

pub mod cluster;
pub mod maglev;
pub mod sieve;
pub mod single_flight;

use std::ops::Deref;
use std::sync::Arc;

use amphora_api::Refusal;
use hmac::digest::CtOutput;
use sha2::{Digest, Sha256};

use crate::chunk::SegmentId;
use crate::chunk::manifest::{SHARD_HASH, SegmentManifest};
use crate::reshard::NodeId;

pub use cluster::{
    CacheCluster, CacheClusterConfig, CacheNode, CacheNodeConfig, CacheNodeMetrics,
    CacheNodeMetricsSnapshot, ChunkFetcher, ClusterHandle, ClusterReadResult, FetchResult,
    FetchSource,
};
pub use maglev::{
    BOUNDED_LOAD_DENOMINATOR, BOUNDED_LOAD_NUMERATOR, BoundedLease, BoundedLoadFactor,
    MAGLEV_COMPACT_TABLE_SIZE, MAGLEV_TABLE_SIZE, MaglevHandle, MaglevRing, MaglevView, RouteRole,
};
pub use sieve::{
    CacheTier, DiskBlockSpan, DiskTierConfig, LocalHit, MemoryCap, SieveCache, SieveCacheConfig,
    SieveStats, SieveStatsSnapshot,
};
pub use single_flight::{
    CancelToken, FlightOutcome, SingleFlight, SingleFlightConfig, SingleFlightStats,
    SingleFlightStatsSnapshot,
};

/// Stafford Mix13 / SplitMix64 mixing constants (Steele, Lea & Flood, OOPSLA 2014).
const SPLITMIX_GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;
const SPLITMIX_MUL_1: u64 = 0xbf58_476d_1ce4_e5b9;
const SPLITMIX_MUL_2: u64 = 0x94d0_49bb_1331_11eb;

/// Validated address of one immutable block inside an Item 14.4 chunk-mesh segment.
///
/// Constructed once at the boundary so `block_len > 0` and `block_offset + block_len <= u32::MAX`
/// always hold inside the cache layers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CacheBlockKey {
    segment_id: SegmentId,
    block_offset: u32,
    block_len: u32,
}

impl CacheBlockKey {
    /// Validates and constructs a block key.
    ///
    /// # Errors
    /// [`CacheError::InvalidBlockRange`] when `block_len == 0` or `block_offset + block_len`
    /// overflows `u32`.
    pub fn new(
        segment_id: SegmentId,
        block_offset: u32,
        block_len: u32,
    ) -> Result<Self, CacheError> {
        if block_len == 0 || block_offset.checked_add(block_len).is_none() {
            return Err(CacheError::InvalidBlockRange {
                offset: u64::from(block_offset),
                len: u64::from(block_len),
            });
        }
        Ok(Self {
            segment_id,
            block_offset,
            block_len,
        })
    }

    /// Validates and constructs a block key from a 128-bit segment identifier.
    ///
    /// # Errors
    /// [`CacheError::InvalidBlockRange`] when `block_len == 0` or `block_offset + block_len`
    /// overflows `u32`.
    pub fn from_u128(
        segment_id: u128,
        block_offset: u32,
        block_len: u32,
    ) -> Result<Self, CacheError> {
        Self::new(SegmentId(segment_id.to_be_bytes()), block_offset, block_len)
    }

    /// Derives the cache key and expected SHA-256 digest for `shard` of a published
    /// [`SegmentManifest`].
    ///
    /// # Errors
    /// [`CacheError::InvalidManifestShard`] when `shard` is out of range, or
    /// [`CacheError::InvalidBlockRange`] when the shard byte range does not fit in `u32`.
    pub fn for_manifest_shard(
        manifest: &SegmentManifest,
        shard: usize,
    ) -> Result<(Self, BlockDigest), CacheError> {
        let digest = BlockDigest::for_manifest_shard(manifest, shard)?;
        let shard_u64 = u64::try_from(shard).map_err(|_| CacheError::InvalidManifestShard {
            shard,
            total: manifest.shard_hashes.len(),
        })?;
        let shard_len =
            u32::try_from(manifest.shard_len).map_err(|_| CacheError::InvalidBlockRange {
                offset: shard_u64.saturating_mul(manifest.shard_len),
                len: manifest.shard_len,
            })?;
        let raw_offset = shard_u64
            .checked_mul(manifest.shard_len)
            .ok_or(CacheError::Overflow {
                what: "manifest shard offset",
            })?;
        let block_offset =
            u32::try_from(raw_offset).map_err(|_| CacheError::InvalidBlockRange {
                offset: raw_offset,
                len: manifest.shard_len,
            })?;
        let key = Self::new(manifest.stripe.segment, block_offset, shard_len)?;
        Ok((key, digest))
    }

    #[must_use]
    pub const fn segment_id(self) -> SegmentId {
        self.segment_id
    }

    #[must_use]
    pub const fn block_offset(self) -> u32 {
        self.block_offset
    }

    #[must_use]
    pub const fn block_len(self) -> u32 {
        self.block_len
    }

    /// Deterministic platform-independent 64-bit avalanche hash for O(1) Maglev slot and shard
    /// selection.
    #[must_use]
    pub(crate) fn mix_hash(self) -> u64 {
        let bytes = self.segment_id.0;
        let lo = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let hi = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        let range = (u64::from(self.block_offset) << 32) | u64::from(self.block_len);
        let mut h = splitmix64(lo);
        h = splitmix64(h ^ hi.wrapping_add(SPLITMIX_GAMMA));
        splitmix64(h ^ range.wrapping_add(SPLITMIX_GAMMA.wrapping_mul(2)))
    }
}

#[inline]
const fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(SPLITMIX_GAMMA);
    z = (z ^ (z >> 30)).wrapping_mul(SPLITMIX_MUL_1);
    z = (z ^ (z >> 27)).wrapping_mul(SPLITMIX_MUL_2);
    z ^ (z >> 31)
}

/// Cryptographic SHA-256 (FIPS 180-4) digest expected for an immutable cached block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockDigest(pub [u8; SHARD_HASH]);

impl BlockDigest {
    /// Computes the pure-Rust SHA-256 digest of `bytes`.
    #[must_use]
    pub fn compute(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }

    /// Extracts the committed SHA-256 digest of `shard` from `manifest`.
    ///
    /// # Errors
    /// [`CacheError::InvalidManifestShard`] when `shard` is out of bounds.
    pub fn for_manifest_shard(
        manifest: &SegmentManifest,
        shard: usize,
    ) -> Result<Self, CacheError> {
        let hash =
            manifest
                .shard_hashes
                .get(shard)
                .copied()
                .ok_or(CacheError::InvalidManifestShard {
                    shard,
                    total: manifest.shard_hashes.len(),
                })?;
        Ok(Self(hash))
    }

    /// Verifies `bytes` against this digest in constant time, returning `Ok(())` on match or
    /// [`CacheError::DigestMismatch`] with the actual digest on mismatch.
    ///
    /// # Errors
    /// [`CacheError::DigestMismatch`] when the computed digest differs from `self`.
    pub fn verify_block(self, key: CacheBlockKey, bytes: &[u8]) -> Result<(), CacheError> {
        let actual = Self::compute(bytes);
        if CtOutput::<Sha256>::new(actual.0.into()) == CtOutput::<Sha256>::new(self.0.into()) {
            Ok(())
        } else {
            Err(CacheError::DigestMismatch {
                key,
                expected: self,
                actual,
            })
        }
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; SHARD_HASH] {
        &self.0
    }
}

/// Immutable, cryptographically verified block bytes shared across concurrent readers and
/// single-flight waiters without duplicating payload buffers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedBlock(Arc<[u8]>);

impl CachedBlock {
    #[must_use]
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        Self(Arc::from(bytes))
    }

    #[must_use]
    pub fn from_slice(bytes: &[u8]) -> Self {
        Self(Arc::from(bytes))
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Deref for CachedBlock {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<[u8]> for CachedBlock {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// Typed errors returned by the shared NVMe chunk cache subsystem.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CacheError {
    #[error("invalid cache block range offset={offset} len={len}")]
    InvalidBlockRange { offset: u64, len: u64 },
    #[error("manifest shard {shard} out of bounds for {total} shards")]
    InvalidManifestShard { shard: usize, total: usize },
    #[error("invalid Maglev table size {size}: must be prime and >= {min_nodes}")]
    InvalidTableSize { size: usize, min_nodes: usize },
    #[error("Maglev ring requires at least one cache node")]
    EmptyNodeSet,
    #[error("duplicate cache node {node:?} in membership view")]
    DuplicateNode { node: NodeId },
    #[error("too many cache nodes: {count} exceeds maximum {max}")]
    TooManyNodes { count: usize, max: usize },
    #[error(
        "invalid bounded-load factor {numerator}/{denominator}: must satisfy numerator >= denominator > 0"
    )]
    InvalidBoundedLoadFactor { numerator: u64, denominator: u64 },
    #[error("no healthy cache nodes available in current membership view")]
    NoHealthyCacheNodes,
    #[error("cache node {node:?} is unavailable")]
    NodeUnavailable { node: NodeId },
    #[error("SHA-256 digest mismatch for block {key:?}")]
    DigestMismatch {
        key: CacheBlockKey,
        expected: BlockDigest,
        actual: BlockDigest,
    },
    #[error("block {key:?} length mismatch: expected {expected} bytes, got {actual}")]
    BlockLengthMismatch {
        key: CacheBlockKey,
        expected: u32,
        actual: usize,
    },
    #[error("cache memory budget exceeded: asked {asked} bytes, limit {limit} bytes")]
    MemoryBudgetExceeded { asked: u64, limit: u64 },
    #[error("process memory budget refused cache allocation: {0}")]
    BudgetRefused(#[from] Refusal),
    #[error("in-flight single-flight table reached capacity {limit}")]
    InFlightLimitExceeded { limit: usize },
    #[error("cache fetch cancelled by caller")]
    Cancelled,
    #[error("cache fetch timed out before upstream completion")]
    TimedOut,
    #[error("upstream chunk fetch failed: {detail}")]
    Upstream { detail: String },
    #[error("cache disk I/O error during {op} ({kind:?}): {detail}")]
    Io {
        op: &'static str,
        kind: std::io::ErrorKind,
        detail: String,
    },
    #[error("internal cache lock poisoned: {what}")]
    LockPoisoned { what: &'static str },
    #[error("arithmetic overflow computing {what}")]
    Overflow { what: &'static str },
}

impl CacheError {
    pub(crate) fn io(op: &'static str, err: &std::io::Error) -> Self {
        Self::Io {
            op,
            kind: err.kind(),
            detail: err.to_string(),
        }
    }
}
