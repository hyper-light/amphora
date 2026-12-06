//! Gateway-side shared cache cluster integrating bounded-load [`MaglevRing`] routing, atomic
//! membership view swaps, [`SieveCache`] two-tier local storage, [`SingleFlight`] thundering-herd
//! coalescing, and deterministic failover across cache hosts and the upstream [`ChunkFetcher`]
//! (`docs/design/DISTRIBUTED.md`, Phase 15 Item 15.2: `S15.2.1`–`S15.2.3`).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use super::maglev::{BoundedLoadFactor, MAGLEV_TABLE_SIZE, MaglevRing, RouteRole};
use super::sieve::{CacheTier, DiskBlockSpan, LocalHit, SieveCache, SieveCacheConfig};
use super::single_flight::{CancelToken, SingleFlight, SingleFlightConfig};
use super::{BlockDigest, CacheBlockKey, CacheError, CachedBlock};
use crate::reshard::NodeId;

/// Upstream Item 14.4 chunk-mesh block fetcher seam (`CLAUDE.md §9`).
pub trait ChunkFetcher: Send + Sync {
    /// Fetches raw bytes for `key` from the underlying chunk-mesh storage tier.
    ///
    /// # Errors
    /// Implementations should return [`CacheError::Upstream`] (or [`CacheError::TimedOut`],
    /// [`CacheError::Cancelled`], [`CacheError::DigestMismatch`], or
    /// [`CacheError::BlockLengthMismatch`]) when the upstream chunk mesh fails or is unreachable.
    /// [`CacheError::Io`] is reserved for cache-host local disk-tier faults; any non-upstream
    /// error variant returned here is normalized to [`CacheError::Upstream`] at the fetch boundary
    /// so an upstream failure never triggers cache-host failover amplification or marks healthy
    /// cache hosts dead.
    fn fetch(&self, key: CacheBlockKey) -> Result<Vec<u8>, CacheError>;
}

fn normalize_upstream_error(err: CacheError) -> CacheError {
    match err {
        err @ (CacheError::Upstream { .. }
        | CacheError::Cancelled
        | CacheError::TimedOut
        | CacheError::DigestMismatch { .. }
        | CacheError::BlockLengthMismatch { .. }) => err,
        CacheError::Io { op, kind, detail } => CacheError::Upstream {
            detail: format!("{op} ({kind:?}): {detail}"),
        },
        other => CacheError::Upstream {
            detail: other.to_string(),
        },
    }
}

fn fetch_verified_upstream(
    key: CacheBlockKey,
    expected: BlockDigest,
    fetcher: &dyn ChunkFetcher,
) -> Result<Vec<u8>, CacheError> {
    let raw = fetcher.fetch(key).map_err(normalize_upstream_error)?;
    let expected_len = usize::try_from(key.block_len()).map_err(|_| CacheError::Overflow {
        what: "upstream block len",
    })?;
    if raw.len() != expected_len {
        return Err(CacheError::BlockLengthMismatch {
            key,
            expected: key.block_len(),
            actual: raw.len(),
        });
    }
    expected.verify_block(key, &raw)?;
    Ok(raw)
}

/// Which path satisfied a [`CacheNode::get_or_fetch`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchSource {
    /// Local RAM `SIEVE` hit.
    MemoryHit,
    /// Local immutable NVMe disk hit (verified and promoted).
    DiskHit,
    /// Single-flight leader fetched verified bytes from upstream.
    UpstreamLeader,
    /// Coalesced waiter received verified bytes from the single-flight leader.
    UpstreamCoalesced,
    /// Corrupt cached bytes were refused and evicted, then healed via verified upstream fetch.
    UpstreamAfterCorruption { coalesced: bool },
}

/// Outcome of a [`CacheNode::get_or_fetch`] read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResult {
    pub bytes: CachedBlock,
    pub source: FetchSource,
}

/// Point-in-time snapshot of [`CacheNode`] metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheNodeMetricsSnapshot {
    pub served_requests: u64,
    pub memory_hits: u64,
    pub disk_hits: u64,
    pub upstream_fetches: u64,
    pub coalesced_waiters: u64,
    pub tamper_evictions: u64,
    pub disk_read_faults: u64,
    pub unavailable_refusals: u64,
}

/// Atomic per-node telemetry counters (cache-line aligned).
#[repr(align(128))]
#[derive(Default)]
pub struct CacheNodeMetrics {
    served_requests: AtomicU64,
    memory_hits: AtomicU64,
    disk_hits: AtomicU64,
    upstream_fetches: AtomicU64,
    coalesced_waiters: AtomicU64,
    tamper_evictions: AtomicU64,
    disk_read_faults: AtomicU64,
    unavailable_refusals: AtomicU64,
}

impl CacheNodeMetrics {
    #[must_use]
    pub fn snapshot(&self) -> CacheNodeMetricsSnapshot {
        CacheNodeMetricsSnapshot {
            served_requests: self.served_requests.load(Ordering::Relaxed),
            memory_hits: self.memory_hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            upstream_fetches: self.upstream_fetches.load(Ordering::Relaxed),
            coalesced_waiters: self.coalesced_waiters.load(Ordering::Relaxed),
            tamper_evictions: self.tamper_evictions.load(Ordering::Relaxed),
            disk_read_faults: self.disk_read_faults.load(Ordering::Relaxed),
            unavailable_refusals: self.unavailable_refusals.load(Ordering::Relaxed),
        }
    }
}

/// Configuration for one `--role cache` host's local engine.
pub struct CacheNodeConfig {
    pub node_id: NodeId,
    pub cache: SieveCacheConfig,
    pub single_flight: SingleFlightConfig,
}

/// One `--role cache` host combining a two-tier [`SieveCache`] with event-driven [`SingleFlight`]
/// request coalescing and liveness state.
pub struct CacheNode {
    node_id: NodeId,
    alive: AtomicBool,
    cache: SieveCache,
    single_flight: SingleFlight,
    metrics: CacheNodeMetrics,
}

impl CacheNode {
    /// Creates a live [`CacheNode`].
    ///
    /// # Errors
    /// Propagates [`SieveCache::new`] errors.
    pub fn new(config: CacheNodeConfig) -> Result<Self, CacheError> {
        let cache = SieveCache::new(config.cache)?;
        let single_flight = SingleFlight::new(config.single_flight);
        Ok(Self {
            node_id: config.node_id,
            alive: AtomicBool::new(true),
            cache,
            single_flight,
            metrics: CacheNodeMetrics::default(),
        })
    }

    #[must_use]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[must_use]
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub fn set_alive(&self, alive: bool) {
        self.alive.store(alive, Ordering::Release);
    }

    #[must_use]
    pub fn cache(&self) -> &SieveCache {
        &self.cache
    }

    #[must_use]
    pub fn single_flight(&self) -> &SingleFlight {
        &self.single_flight
    }

    #[must_use]
    pub fn metrics(&self) -> CacheNodeMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Physical span of `key` in this node's disk backing file, if enabled and resident.
    ///
    /// # Errors
    /// Propagates [`SieveCache::disk_block_span`].
    pub fn disk_block_span(&self, key: CacheBlockKey) -> Result<Option<DiskBlockSpan>, CacheError> {
        self.cache.disk_block_span(key)
    }

    /// Reads `key` directly from local cache tiers without touching upstream.
    ///
    /// Returns [`CacheError::DigestMismatch`] and evicts the corrupt entry when stored bytes fail
    /// SHA-256 verification.
    ///
    /// # Errors
    /// [`CacheError::NodeUnavailable`], [`CacheError::DigestMismatch`],
    /// [`CacheError::BlockLengthMismatch`], [`CacheError::Io`], or [`CacheError::LockPoisoned`].
    pub fn read_local(
        &self,
        key: CacheBlockKey,
        expected: BlockDigest,
    ) -> Result<Option<LocalHit>, CacheError> {
        if !self.is_alive() {
            self.metrics
                .unavailable_refusals
                .fetch_add(1, Ordering::Relaxed);
            return Err(CacheError::NodeUnavailable { node: self.node_id });
        }
        match self.cache.get(key, expected) {
            Ok(Some(hit)) => {
                self.metrics.served_requests.fetch_add(1, Ordering::Relaxed);
                match hit.tier {
                    CacheTier::Memory => {
                        self.metrics.memory_hits.fetch_add(1, Ordering::Relaxed);
                    }
                    CacheTier::Disk => {
                        self.metrics.disk_hits.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Ok(Some(hit))
            }
            Ok(None) => Ok(None),
            Err(err @ CacheError::DigestMismatch { .. }) => {
                self.metrics
                    .tamper_evictions
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
            Err(err @ CacheError::Io { .. }) => {
                self.metrics
                    .disk_read_faults
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
            Err(other) => Err(other),
        }
    }

    /// Proactively warms an immutable verified block into this cache host (`--role log`
    /// write-through warming).
    ///
    /// # Errors
    /// [`CacheError::NodeUnavailable`], [`CacheError::DigestMismatch`],
    /// [`CacheError::BlockLengthMismatch`], [`CacheError::MemoryBudgetExceeded`], or
    /// [`CacheError::LockPoisoned`].
    pub fn warm(
        &self,
        key: CacheBlockKey,
        bytes: Vec<u8>,
        expected: BlockDigest,
    ) -> Result<(), CacheError> {
        if !self.is_alive() {
            return Err(CacheError::NodeUnavailable { node: self.node_id });
        }
        self.cache
            .insert(key, CachedBlock::from_vec(bytes), expected)
    }

    /// Serves `key` from local cache or coalesces concurrent cold misses onto one upstream fetch.
    ///
    /// If local backing bytes fail SHA-256 verification, the corrupt entry is evicted immediately,
    /// `tamper_evictions` is incremented, and a verified replacement block is fetched from
    /// `fetcher` (tagged [`FetchSource::UpstreamAfterCorruption`]). If `fetcher` itself returns
    /// corrupt bytes, [`CacheError::DigestMismatch`] is returned and nothing is cached.
    ///
    /// # Errors
    /// [`CacheError::NodeUnavailable`], [`CacheError::DigestMismatch`], [`CacheError::Upstream`],
    /// [`CacheError::Cancelled`], [`CacheError::TimedOut`], or [`CacheError::LockPoisoned`].
    pub fn get_or_fetch(
        &self,
        key: CacheBlockKey,
        expected: BlockDigest,
        fetcher: &dyn ChunkFetcher,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<FetchResult, CacheError> {
        if !self.is_alive() {
            self.metrics
                .unavailable_refusals
                .fetch_add(1, Ordering::Relaxed);
            return Err(CacheError::NodeUnavailable { node: self.node_id });
        }

        let after_corruption = match self.cache.get(key, expected) {
            Ok(Some(hit)) => {
                self.metrics.served_requests.fetch_add(1, Ordering::Relaxed);
                let source = match hit.tier {
                    CacheTier::Memory => {
                        self.metrics.memory_hits.fetch_add(1, Ordering::Relaxed);
                        FetchSource::MemoryHit
                    }
                    CacheTier::Disk => {
                        self.metrics.disk_hits.fetch_add(1, Ordering::Relaxed);
                        FetchSource::DiskHit
                    }
                };
                return Ok(FetchResult {
                    bytes: hit.bytes,
                    source,
                });
            }
            Ok(None) => false,
            Err(CacheError::DigestMismatch { .. }) => {
                self.metrics
                    .tamper_evictions
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "amphora.chunk_cache.verify",
                    event = "corrupt_block_evicted",
                    node_id = self.node_id.0,
                );
                true
            }
            Err(err @ CacheError::Io { .. }) => {
                self.metrics
                    .disk_read_faults
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "amphora.chunk_cache.disk",
                    event = "disk_read_fault_healing",
                    node_id = self.node_id.0,
                    %err,
                );
                false
            }
            Err(other) => return Err(other),
        };

        let outcome = self
            .single_flight
            .execute(key, expected, cancel, deadline, || {
                if !self.is_alive() {
                    return Err(CacheError::NodeUnavailable { node: self.node_id });
                }
                // Re-check local cache under leader election to avoid redundant upstream fetches
                // when another leader completed between `cache.get` and `single_flight.acquire`.
                match self.cache.get(key, expected) {
                    Ok(Some(hit)) => return Ok(hit.bytes),
                    Ok(None) => {}
                    Err(CacheError::DigestMismatch { .. }) => {
                        self.metrics
                            .tamper_evictions
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            target: "amphora.chunk_cache.verify",
                            event = "corrupt_block_evicted",
                            node_id = self.node_id.0,
                        );
                    }
                    Err(err @ CacheError::Io { .. }) => {
                        self.metrics
                            .disk_read_faults
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            target: "amphora.chunk_cache.disk",
                            event = "disk_read_fault_healing",
                            node_id = self.node_id.0,
                            %err,
                        );
                    }
                    Err(other) => return Err(other),
                }
                let raw = fetch_verified_upstream(key, expected, fetcher)?;
                self.metrics
                    .upstream_fetches
                    .fetch_add(1, Ordering::Relaxed);
                let block = CachedBlock::from_vec(raw);
                // Best-effort cache admission: if memory budget cannot admit this block right now,
                // still return the verified upstream payload to every waiting caller.
                if let Err(err) = self.cache.insert(key, block.clone(), expected) {
                    tracing::warn!(
                        target: "amphora.chunk_cache.admit",
                        event = "cache_admit_skipped",
                        node_id = self.node_id.0,
                        %err,
                    );
                }
                Ok(block)
            })?;

        self.metrics.served_requests.fetch_add(1, Ordering::Relaxed);
        if outcome.coalesced {
            self.metrics
                .coalesced_waiters
                .fetch_add(1, Ordering::Relaxed);
        }
        let source = if after_corruption {
            FetchSource::UpstreamAfterCorruption {
                coalesced: outcome.coalesced,
            }
        } else if outcome.coalesced {
            FetchSource::UpstreamCoalesced
        } else {
            FetchSource::UpstreamLeader
        };
        Ok(FetchResult {
            bytes: outcome.bytes,
            source,
        })
    }
}

/// Configuration for [`CacheCluster`].
#[derive(Debug, Clone, Copy)]
pub struct CacheClusterConfig {
    pub table_size: usize,
    pub bounded_load: BoundedLoadFactor,
}

impl Default for CacheClusterConfig {
    fn default() -> Self {
        Self {
            table_size: MAGLEV_TABLE_SIZE,
            bounded_load: BoundedLoadFactor::default(),
        }
    }
}

/// Result of a gateway [`CacheCluster::read_block`] operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterReadResult {
    pub bytes: CachedBlock,
    /// Cache host that served the request, or `None` if all cache hosts were unavailable and the
    /// read fell back directly to the upstream [`ChunkFetcher`].
    pub served_by: Option<NodeId>,
    pub role: RouteRole,
    pub source: FetchSource,
    /// Number of dead/unavailable cache hosts skipped before succeeding.
    pub failovers: usize,
}

/// Immutable snapshot pairing a [`MaglevRing`] with its sorted [`CacheNode`] slice in identical
/// index order so routing reaches the target host in O(1) without a secondary hash lookup.
struct ClusterSnapshot {
    ring: MaglevRing,
    hosts: Box<[Arc<CacheNode>]>,
}

impl ClusterSnapshot {
    fn build(
        mut hosts: Vec<Arc<CacheNode>>,
        table_size: usize,
        factor: BoundedLoadFactor,
    ) -> Result<Self, CacheError> {
        hosts.sort_unstable_by_key(|host| host.node_id());
        let node_ids: Vec<NodeId> = hosts.iter().map(|host| host.node_id()).collect();
        let ring = MaglevRing::with_table_size_and_factor(&node_ids, table_size, factor)?;
        for host in &hosts {
            if !host.is_alive() {
                ring.mark_dead(host.node_id());
            }
        }
        Ok(Self {
            ring,
            hosts: hosts.into_boxed_slice(),
        })
    }

    fn read_block(
        &self,
        key: CacheBlockKey,
        expected: BlockDigest,
        fetcher: &dyn ChunkFetcher,
        fallback_sf: &SingleFlight,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<ClusterReadResult, CacheError> {
        let mut excluded: Vec<NodeId> = Vec::new();
        let max_attempts = self.hosts.len();
        let mut failovers: usize = 0;

        for _ in 0..max_attempts {
            let lease = match self.ring.acquire_bounded_excluding(key, &excluded) {
                Ok(lease) => lease,
                Err(CacheError::NoHealthyCacheNodes) => break,
                Err(other) => return Err(other),
            };
            let host = self
                .hosts
                .get(lease.node_idx())
                .ok_or(CacheError::Overflow {
                    what: "cluster host index",
                })?;
            let node_id = lease.node_id();
            let role = lease.role();

            match host.get_or_fetch(key, expected, fetcher, cancel, deadline) {
                Ok(res) => {
                    return Ok(ClusterReadResult {
                        bytes: res.bytes,
                        served_by: Some(node_id),
                        role,
                        source: res.source,
                        failovers,
                    });
                }
                Err(CacheError::NodeUnavailable { .. }) => {
                    self.ring.mark_dead(node_id);
                    excluded.push(node_id);
                    failovers = failovers.saturating_add(1);
                }
                Err(
                    err @ (CacheError::InFlightLimitExceeded { .. }
                    | CacheError::LockPoisoned { .. }),
                ) => {
                    tracing::warn!(
                        target: "amphora.chunk_cache.failover",
                        event = "host_local_error_failover",
                        node_id = node_id.0,
                        %err,
                    );
                    excluded.push(node_id);
                    failovers = failovers.saturating_add(1);
                }
                Err(other) => return Err(other),
            }
        }

        // All cache hosts dead or failed locally (`S15.2.2`): fall back to the upstream chunk
        // fetcher through cluster-level single-flight coalescing (`S15.2.1`) so concurrent outage
        // readers trigger one upstream fetch and observe zero cache-tier errors.
        let outcome = fallback_sf.execute(key, expected, cancel, deadline, || {
            let raw = fetch_verified_upstream(key, expected, fetcher)?;
            Ok(CachedBlock::from_vec(raw))
        })?;
        let source = if outcome.coalesced {
            FetchSource::UpstreamCoalesced
        } else {
            FetchSource::UpstreamLeader
        };
        Ok(ClusterReadResult {
            bytes: outcome.bytes,
            served_by: None,
            role: RouteRole::UpstreamFallback,
            source,
            failovers,
        })
    }
}

/// Distributed shared NVMe cache cluster with atomic membership swaps, bounded-load Maglev
/// routing, and automatic mid-read host failover.
pub struct CacheCluster {
    epoch: AtomicU64,
    config: CacheClusterConfig,
    current: RwLock<Arc<ClusterSnapshot>>,
    fallback_single_flight: SingleFlight,
}

impl CacheCluster {
    /// Creates a new [`CacheCluster`] from an initial set of [`CacheNode`]s.
    ///
    /// The cluster's total-outage fallback [`SingleFlight`] receives an explicit `max_in_flight`
    /// bulkhead (`CLAUDE.md §2`): the aggregate sum of per-host `SingleFlight` caps when all
    /// hosts configure one, or `config.table_size` otherwise, refusing excess concurrent distinct
    /// outage keys with [`CacheError::InFlightLimitExceeded`].
    ///
    /// # Errors
    /// Propagates [`MaglevRing`] construction errors (empty, duplicate, invalid table size).
    pub fn new(hosts: Vec<Arc<CacheNode>>, config: CacheClusterConfig) -> Result<Self, CacheError> {
        let snapshot = ClusterSnapshot::build(hosts, config.table_size, config.bounded_load)?;
        let fallback_config =
            Self::derive_fallback_single_flight_config(&snapshot.hosts, config.table_size);
        Ok(Self {
            epoch: AtomicU64::new(1),
            config,
            current: RwLock::new(Arc::new(snapshot)),
            fallback_single_flight: SingleFlight::new(fallback_config),
        })
    }

    fn derive_fallback_single_flight_config(
        hosts: &[Arc<CacheNode>],
        table_size: usize,
    ) -> SingleFlightConfig {
        let mut aggregate: usize = 0;
        let mut all_capped = !hosts.is_empty();
        for host in hosts {
            if let Some(limit) = host.single_flight().max_in_flight() {
                aggregate = aggregate.saturating_add(limit);
            } else {
                all_capped = false;
                break;
            }
        }
        let max_in_flight = if all_capped {
            NonZeroUsize::new(aggregate.max(1))
        } else {
            NonZeroUsize::new(table_size.max(1))
        };
        SingleFlightConfig {
            shards: None,
            max_in_flight,
        }
    }

    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn fallback_single_flight(&self) -> &SingleFlight {
        &self.fallback_single_flight
    }

    fn snapshot(&self) -> Result<Arc<ClusterSnapshot>, CacheError> {
        let guard = self.current.read().map_err(|_| CacheError::LockPoisoned {
            what: "cache cluster snapshot",
        })?;
        Ok(Arc::clone(&guard))
    }

    /// Rebuilds the Maglev table off-lock for `next_hosts` and swaps the cluster view atomically,
    /// returning the new monotonic view epoch.
    ///
    /// # Errors
    /// Propagates ring construction validation errors or [`CacheError::LockPoisoned`].
    pub fn update_membership(&self, next_hosts: Vec<Arc<CacheNode>>) -> Result<u64, CacheError> {
        let next_snapshot = Arc::new(ClusterSnapshot::build(
            next_hosts,
            self.config.table_size,
            self.config.bounded_load,
        )?);
        let mut guard = self.current.write().map_err(|_| CacheError::LockPoisoned {
            what: "cache cluster membership update",
        })?;
        *guard = next_snapshot;
        let prev = self.epoch.fetch_add(1, Ordering::AcqRel);
        let next_epoch = prev.checked_add(1).ok_or(CacheError::Overflow {
            what: "cluster view epoch",
        })?;
        drop(guard);
        Ok(next_epoch)
    }

    /// Marks `node` dead immediately on both the host and the active Maglev ring.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the cluster lock is poisoned.
    pub fn kill_node(&self, node: NodeId) -> Result<bool, CacheError> {
        let snap = self.snapshot()?;
        if let Some(idx) = snap.ring.index_of(node)
            && let Some(host) = snap.hosts.get(idx)
        {
            host.set_alive(false);
        }
        Ok(snap.ring.mark_dead(node))
    }

    /// Marks `node` alive on both the host and the active Maglev ring.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the cluster lock is poisoned.
    pub fn revive_node(&self, node: NodeId) -> Result<bool, CacheError> {
        let snap = self.snapshot()?;
        if let Some(idx) = snap.ring.index_of(node)
            && let Some(host) = snap.hosts.get(idx)
        {
            host.set_alive(true);
        }
        Ok(snap.ring.mark_alive(node))
    }

    /// Returns `(primary, secondary)` from the active Maglev ring without cloning the ring `Arc`.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the cluster lock is poisoned.
    pub fn route_pair(&self, key: CacheBlockKey) -> Result<Option<(NodeId, NodeId)>, CacheError> {
        let guard = self.current.read().map_err(|_| CacheError::LockPoisoned {
            what: "cache cluster route_pair",
        })?;
        Ok(guard.ring.route_pair(key))
    }

    /// Returns `(primary_alive, secondary_alive)` skipping dead nodes.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the cluster lock is poisoned.
    pub fn route_live_pair(
        &self,
        key: CacheBlockKey,
    ) -> Result<Option<(NodeId, NodeId)>, CacheError> {
        let guard = self.current.read().map_err(|_| CacheError::LockPoisoned {
            what: "cache cluster route_live_pair",
        })?;
        Ok(guard.ring.route_live_pair(key))
    }

    /// Returns a cloned handle to the [`CacheNode`] with `node_id`, if present in the active view.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the cluster lock is poisoned.
    pub fn node(&self, node_id: NodeId) -> Result<Option<Arc<CacheNode>>, CacheError> {
        let guard = self.current.read().map_err(|_| CacheError::LockPoisoned {
            what: "cache cluster node lookup",
        })?;
        Ok(guard
            .ring
            .index_of(node_id)
            .and_then(|idx| guard.hosts.get(idx))
            .cloned())
    }

    /// Routes `key` via bounded-load Maglev, serves from the owning cache host (or coalesced
    /// upstream fetch), and transparently fails over to deterministic Maglev secondary hosts or
    /// the upstream `fetcher` if cache hosts die mid-read.
    ///
    /// # Errors
    /// Propagates upstream errors, [`CacheError::DigestMismatch`], [`CacheError::Cancelled`],
    /// [`CacheError::TimedOut`], or [`CacheError::LockPoisoned`].
    pub fn read_block(
        &self,
        key: CacheBlockKey,
        expected: BlockDigest,
        fetcher: &dyn ChunkFetcher,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<ClusterReadResult, CacheError> {
        let snap = self.snapshot()?;
        snap.read_block(
            key,
            expected,
            fetcher,
            &self.fallback_single_flight,
            cancel,
            deadline,
        )
    }

    /// Creates a per-gateway [`ClusterHandle`] that caches the active cluster snapshot and avoids
    /// taking the cluster read lock on steady-state reads unless membership changes.
    ///
    /// # Errors
    /// [`CacheError::LockPoisoned`] if the cluster lock is poisoned.
    pub fn handle(self: &Arc<Self>) -> Result<ClusterHandle, CacheError> {
        let epoch = self.epoch();
        let snap = self.snapshot()?;
        Ok(ClusterHandle {
            cluster: Arc::clone(self),
            cached_epoch: epoch,
            cached_snapshot: snap,
        })
    }
}

/// Per-gateway handle over a [`CacheCluster`] that serves steady-state reads with one `Acquire`
/// epoch load and zero view-lock traffic, refreshing atomically on membership updates.
pub struct ClusterHandle {
    cluster: Arc<CacheCluster>,
    cached_epoch: u64,
    cached_snapshot: Arc<ClusterSnapshot>,
}

impl ClusterHandle {
    fn refresh_if_needed(&mut self) -> Result<(), CacheError> {
        let latest = self.cluster.epoch();
        if latest != self.cached_epoch {
            self.cached_snapshot = self.cluster.snapshot()?;
            self.cached_epoch = latest;
        }
        Ok(())
    }

    /// Routes and reads `key` using the cached snapshot, refreshing only when membership changes.
    ///
    /// # Errors
    /// Same as [`CacheCluster::read_block`].
    pub fn read_block(
        &mut self,
        key: CacheBlockKey,
        expected: BlockDigest,
        fetcher: &dyn ChunkFetcher,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<ClusterReadResult, CacheError> {
        self.refresh_if_needed()?;
        self.cached_snapshot.read_block(
            key,
            expected,
            fetcher,
            &self.cluster.fallback_single_flight,
            cancel,
            deadline,
        )
    }

    #[must_use]
    pub const fn cached_epoch(&self) -> u64 {
        self.cached_epoch
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::chunk_cache::{MAGLEV_COMPACT_TABLE_SIZE, MemoryCap};
    use crate::memory::{Budget, Reading, Readings};

    struct FixedReadings;
    impl Readings for FixedReadings {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(64 << 20),
                resident: Some(0),
            }
        }
    }

    fn make_host(
        node_id: u64,
        budget: Arc<Budget>,
        max_in_flight: Option<NonZeroUsize>,
    ) -> Arc<CacheNode> {
        Arc::new(
            CacheNode::new(CacheNodeConfig {
                node_id: NodeId(node_id),
                cache: SieveCacheConfig {
                    budget,
                    memory_cap: MemoryCap::Fixed(NonZeroU64::new(1 << 20).unwrap()),
                    disk: None,
                    shards: NonZeroUsize::new(1),
                },
                single_flight: SingleFlightConfig {
                    shards: NonZeroUsize::new(1),
                    max_in_flight,
                },
            })
            .unwrap(),
        )
    }

    /// S15.2.1 & S15.2.2: 64 concurrent outage fallback readers across `CacheCluster` and
    /// `ClusterHandle` coalesce onto exact count = 1 upstream fetch with zero active flights left.
    #[test]
    fn total_outage_fallback_coalesces_64_callers_exact() {
        struct OutageCoalesceFetcher {
            fetches: AtomicUsize,
            cluster: Arc<CacheCluster>,
            expected_waiters: u64,
            deadline: Instant,
        }

        impl ChunkFetcher for OutageCoalesceFetcher {
            fn fetch(&self, key: CacheBlockKey) -> Result<Vec<u8>, CacheError> {
                self.fetches.fetch_add(1, Ordering::SeqCst);
                while self
                    .cluster
                    .fallback_single_flight()
                    .stats()
                    .waiters_coalesced
                    < self.expected_waiters
                    && Instant::now() < self.deadline
                {
                    thread::yield_now();
                }
                Ok(vec![0x5Au8; usize::try_from(key.block_len()).unwrap()])
            }
        }

        let callers: usize = 64;
        let budget = Budget::new(Box::new(FixedReadings));
        let hosts: Vec<Arc<CacheNode>> = (1..=3u64)
            .map(|id| make_host(id, Arc::clone(&budget), None))
            .collect();
        let cluster = Arc::new(
            CacheCluster::new(
                hosts,
                CacheClusterConfig {
                    table_size: MAGLEV_COMPACT_TABLE_SIZE,
                    bounded_load: BoundedLoadFactor::default(),
                },
            )
            .unwrap(),
        );
        assert_eq!(
            cluster.fallback_single_flight().max_in_flight(),
            Some(MAGLEV_COMPACT_TABLE_SIZE)
        );
        for id in 1..=3u64 {
            assert!(cluster.kill_node(NodeId(id)).unwrap());
        }

        let key = CacheBlockKey::from_u128(0x0007_A6E0, 0, 4096).unwrap();
        let expected_bytes = vec![0x5Au8; 4096];
        let expected_digest = BlockDigest::compute(&expected_bytes);
        let fetcher = Arc::new(OutageCoalesceFetcher {
            fetches: AtomicUsize::new(0),
            cluster: Arc::clone(&cluster),
            expected_waiters: u64::try_from(callers - 1).unwrap(),
            deadline: Instant::now() + Duration::from_secs(30),
        });

        let barrier = Arc::new(Barrier::new(callers));
        let leaders = Arc::new(AtomicUsize::new(0));
        let coalesced = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::with_capacity(callers);
        for idx in 0..callers {
            let cluster = Arc::clone(&cluster);
            let fetcher = Arc::clone(&fetcher);
            let barrier = Arc::clone(&barrier);
            let leaders = Arc::clone(&leaders);
            let coalesced = Arc::clone(&coalesced);
            let expected_bytes = expected_bytes.clone();
            handles.push(thread::spawn(move || {
                let mut handle = cluster.handle().unwrap();
                barrier.wait();
                let res = if idx % 2 == 0 {
                    cluster
                        .read_block(key, expected_digest, fetcher.as_ref(), None, None)
                        .unwrap()
                } else {
                    handle
                        .read_block(key, expected_digest, fetcher.as_ref(), None, None)
                        .unwrap()
                };
                assert_eq!(res.bytes.as_ref(), expected_bytes.as_slice());
                assert_eq!(res.served_by, None);
                assert_eq!(res.role, RouteRole::UpstreamFallback);
                match res.source {
                    FetchSource::UpstreamLeader => {
                        leaders.fetch_add(1, Ordering::SeqCst);
                    }
                    FetchSource::UpstreamCoalesced => {
                        coalesced.fetch_add(1, Ordering::SeqCst);
                    }
                    other => panic!("unexpected outage fallback source: {other:?}"),
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(fetcher.fetches.load(Ordering::SeqCst), 1);
        assert_eq!(leaders.load(Ordering::SeqCst), 1);
        assert_eq!(coalesced.load(Ordering::SeqCst), callers - 1);
        assert_eq!(cluster.fallback_single_flight().active_flights(), 0);
    }

    /// CLAUDE.md §2: `fallback_single_flight` inherits the aggregate host `max_in_flight` cap
    /// when all hosts set one, and defaults to `config.table_size` otherwise (never unbounded).
    #[test]
    fn fallback_single_flight_has_explicit_derived_bound() {
        let budget = Budget::new(Box::new(FixedReadings));
        let capped_hosts: Vec<Arc<CacheNode>> = (1..=3u64)
            .map(|id| make_host(id, Arc::clone(&budget), NonZeroUsize::new(4)))
            .collect();
        let capped = CacheCluster::new(
            capped_hosts,
            CacheClusterConfig {
                table_size: MAGLEV_COMPACT_TABLE_SIZE,
                bounded_load: BoundedLoadFactor::default(),
            },
        )
        .unwrap();
        assert_eq!(capped.fallback_single_flight().max_in_flight(), Some(12));

        let uncapped_hosts: Vec<Arc<CacheNode>> = (1..=2u64)
            .map(|id| make_host(id, Arc::clone(&budget), None))
            .collect();
        let uncapped = CacheCluster::new(
            uncapped_hosts,
            CacheClusterConfig {
                table_size: MAGLEV_COMPACT_TABLE_SIZE,
                bounded_load: BoundedLoadFactor::default(),
            },
        )
        .unwrap();
        assert_eq!(
            uncapped.fallback_single_flight().max_in_flight(),
            Some(MAGLEV_COMPACT_TABLE_SIZE)
        );
    }
}
