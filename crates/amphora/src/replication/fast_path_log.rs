//! Leaderless 1-RTT and blip-immune [`FastPathLoglet`] (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 8
//! Item 8.2; Accord CEP-15; Nezha, VLDB 2023; Autobahn, SOSP 2024).
//!
//! Implements [`VirtualLog`] directly alongside [`HyperRaftLoglet`](super::HyperRaftLoglet) for
//! clean live hot-swaps via [`VirtualLogChain`](amphora_engine::storage::versioned::virtual_log::VirtualLogChain):
//! - **Decoupled parallel data dissemination (Autobahn):** Each replica owns an independent
//!   asynchronous dissemination lane so transient 100-150 ms packet-drop blips to a minority
//!   replica never stall quorum commits or trigger leader elections (`leader_elections == 0`),
//!   and recovering replicas catch up missed lanes immediately when their blip clears.
//! - **Leaderless 1-RTT fast-path quorum ordering (Accord / Nezha):** Unconflicted writes from
//!   *any* healthy region commit in 1 logical quorum round-trip using [`BoundedClock::now_bounds`],
//!   falling back to 2-RTT `Accept` conflict resolution only when concurrent conflicting keys or
//!   overlapping/disrupted clock uncertainty intervals collide.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use amphora_engine::storage::versioned::resolver::EventBell;
use amphora_engine::storage::versioned::virtual_log::{LogPos, LogRecord, LogTicket, VirtualLog};
use amphora_engine::{BudgetFull, LimboError, Result};

use super::bounded_clock::{BoundedClock, TimeInterval};

/// Explicit link-fault state for one replica in the cluster (`no-implicit-states`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkFault {
    Healthy,
    /// Dropping all packets to/from this replica while simulated clock time `< until_ns`.
    PacketDrop {
        until_ns: u64,
    },
}

/// Which ordering path committed an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitPath {
    /// Unconflicted leaderless commit completed in 1 logical quorum round-trip (`PreAccept`).
    FastPathOneRtt,
    /// Conflicting key or disrupted/overlapping clock interval resolved in 2 logical quorum
    /// round-trips (`PreAccept` + `Accept`).
    SlowPathTwoRtt,
}

/// Identifier of an in-flight `PreAccept` proposal awaiting [`FastPathLoglet::commit_proposal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProposalId(pub u64);

/// Receipt returned for a committed region-originated write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FastPathReceipt {
    pub pos: LogPos,
    pub commit_ts_ns: u64,
    pub origin_replica: u64,
    pub round_trips: u8,
    pub path: CommitPath,
}

/// Observable protocol metrics for [`FastPathLoglet`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FastPathMetrics {
    pub fast_path_commits: u64,
    pub slow_path_commits: u64,
    pub leader_elections: u64,
    pub dropped_packets: u64,
    pub lane_catchups: u64,
    pub total_round_trips: u64,
}

/// Caller-provided cluster configuration and bounds for [`FastPathLoglet`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FastPathConfig {
    pub replica_count: u64,
    pub local_replica: u64,
    pub memory_budget_bytes: u64,
    /// Bound on concurrent in-flight `PreAccept` proposals before returning typed `Busy`.
    pub max_in_flight_proposals: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lifecycle {
    Open,
    Sealed { at: u64 },
}

/// Bounded key-conflict interval index (`CLAUDE.md §2`): evicts the oldest-timestamp key into a
/// conservative `evicted_watermark` whenever inserting a new key would exceed `max_bytes`, so
/// memory stays bounded without ever permitting a false fast-path commit.
#[derive(Clone, Default)]
struct BoundedKeyTable {
    entries: BTreeMap<Vec<u8>, TimeInterval>,
    bytes: u64,
    evicted_watermark: Option<TimeInterval>,
}

impl BoundedKeyTable {
    fn overlaps(&self, key: &[u8], candidate: TimeInterval) -> bool {
        if let Some(&prev) = self.entries.get(key)
            && !prev.strictly_before(candidate)
        {
            return true;
        }
        if let Some(wm) = self.evicted_watermark
            && !wm.strictly_before(candidate)
        {
            return true;
        }
        false
    }

    fn record(&mut self, key: Vec<u8>, interval: TimeInterval, max_bytes: u64) {
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = interval;
            return;
        }
        let key_bytes = u64::try_from(key.len()).unwrap_or(u64::MAX);
        if key_bytes > max_bytes {
            self.raise_watermark(interval);
            return;
        }
        while self.bytes.saturating_add(key_bytes) > max_bytes {
            let oldest_key = self
                .entries
                .iter()
                .min_by_key(|(_, iv)| (iv.latest_ns, iv.earliest_ns))
                .map(|(k, _)| k.clone());
            let Some(evict_key) = oldest_key else {
                break;
            };
            if let Some(evicted_iv) = self.entries.remove(&evict_key) {
                let freed = u64::try_from(evict_key.len()).unwrap_or(0);
                self.bytes = self.bytes.saturating_sub(freed);
                self.raise_watermark(evicted_iv);
            }
        }
        self.bytes = self.bytes.saturating_add(key_bytes);
        self.entries.insert(key, interval);
    }

    fn raise_watermark(&mut self, interval: TimeInterval) {
        self.evicted_watermark = Some(match self.evicted_watermark {
            None => interval,
            Some(prev) => TimeInterval {
                earliest_ns: prev.earliest_ns.min(interval.earliest_ns),
                latest_ns: prev.latest_ns.max(interval.latest_ns),
            },
        });
    }
}

struct ReplicaState {
    fault: LinkFault,
    lane_seq: u64,
    ordered_log: VecDeque<LogRecord>,
    synced_through: u64,
    key_table: BoundedKeyTable,
}

impl ReplicaState {
    fn new() -> Self {
        Self {
            fault: LinkFault::Healthy,
            lane_seq: 0,
            ordered_log: VecDeque::new(),
            synced_through: 0,
            key_table: BoundedKeyTable::default(),
        }
    }

    fn refresh_fault(&mut self, now_ns: u64) -> bool {
        match self.fault {
            LinkFault::Healthy => true,
            LinkFault::PacketDrop { until_ns } => {
                if now_ns >= until_ns {
                    self.fault = LinkFault::Healthy;
                    true
                } else {
                    false
                }
            }
        }
    }
}

struct InFlightProposal {
    origin_replica: u64,
    conflict_key: Option<Vec<u8>>,
    payload: Vec<u8>,
    payload_bytes: u64,
    interval: TimeInterval,
    conflicted: bool,
}

struct ClusterState {
    lifecycle: Lifecycle,
    replicas: Vec<ReplicaState>,
    canonical_log: VecDeque<LogRecord>,
    canonical_keys: BoundedKeyTable,
    durable: u64,
    last_hlc: u64,
    held_bytes: u64,
    next_proposal_id: u64,
    in_flight: BTreeMap<u64, InFlightProposal>,
    metrics: FastPathMetrics,
}

impl ClusterState {
    fn replica_index(id: u64, count: u64) -> Result<usize> {
        if id == 0 || id > count {
            return Err(LimboError::InvalidArgument(format!(
                "fast path log: replica {id} out of range 1..={count}"
            )));
        }
        let zero_based = id.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
        usize::try_from(zero_based).map_err(|_| LimboError::IntegerOverflow)
    }

    fn replica(&self, id: u64, count: u64) -> Result<&ReplicaState> {
        let idx = Self::replica_index(id, count)?;
        self.replicas.get(idx).ok_or_else(|| {
            LimboError::InvalidArgument(format!("fast path log: unknown replica {id}"))
        })
    }

    fn replica_mut(&mut self, id: u64, count: u64) -> Result<&mut ReplicaState> {
        let idx = Self::replica_index(id, count)?;
        self.replicas.get_mut(idx).ok_or_else(|| {
            LimboError::InvalidArgument(format!("fast path log: unknown replica {id}"))
        })
    }

    /// Refreshes expired packet-drop blips at `now_ns` and catches up any newly healthy replica
    /// whose ordered log or key conflict table lags behind the canonical state.
    fn refresh_and_catchup(&mut self, now_ns: u64) -> u64 {
        let mut caught_up_entries = 0u64;
        for replica in &mut self.replicas {
            if !replica.refresh_fault(now_ns) {
                continue;
            }
            if replica.synced_through < self.durable {
                let mut added = 0u64;
                for rec in &self.canonical_log {
                    if rec.pos.0 > replica.synced_through {
                        replica.ordered_log.push_back(rec.clone());
                        replica.synced_through = rec.pos.0;
                        added = added.saturating_add(1);
                    }
                }
                replica.key_table = self.canonical_keys.clone();
                if added > 0 {
                    self.metrics.lane_catchups = self.metrics.lane_catchups.saturating_add(1);
                    caught_up_entries = caught_up_entries.saturating_add(added);
                }
            }
        }
        caught_up_entries
    }
}

fn poisoned() -> LimboError {
    LimboError::InternalError("fast path log: cluster lock poisoned".into())
}

fn to_u64(v: usize) -> Result<u64> {
    u64::try_from(v).map_err(|_| LimboError::IntegerOverflow)
}

/// Leaderless 1-RTT fast-path [`VirtualLog`] with decoupled Autobahn dissemination lanes,
/// bounded-clock conflict detection, 2-RTT slow-path fallback, and 0-election blip immunity.
pub struct FastPathLoglet {
    replica_count: u64,
    local_replica: u64,
    quorum: u64,
    memory_budget_bytes: u64,
    max_in_flight_proposals: usize,
    clock: Arc<dyn BoundedClock>,
    state: Mutex<ClusterState>,
    durable: AtomicU64,
    materialized: AtomicU64,
    max_hlc: AtomicU64,
    sealed: AtomicBool,
    sealed_at: AtomicU64,
    durable_bell: EventBell,
}

impl FastPathLoglet {
    /// Creates a validated [`FastPathLoglet`] backed by `clock`.
    pub fn new(config: FastPathConfig, clock: Arc<dyn BoundedClock>) -> Result<Self> {
        if config.replica_count == 0 {
            return Err(LimboError::InvalidArgument(
                "fast path log: replica_count must be >= 1".into(),
            ));
        }
        if config.local_replica == 0 || config.local_replica > config.replica_count {
            return Err(LimboError::InvalidArgument(format!(
                "fast path log: local_replica {} out of range 1..={}",
                config.local_replica, config.replica_count
            )));
        }
        if config.memory_budget_bytes == 0 {
            return Err(LimboError::InvalidArgument(
                "fast path log: memory_budget_bytes must be > 0".into(),
            ));
        }
        if config.max_in_flight_proposals == 0 {
            return Err(LimboError::InvalidArgument(
                "fast path log: max_in_flight_proposals must be >= 1".into(),
            ));
        }
        let quorum = config
            .replica_count
            .checked_div(2)
            .and_then(|half| half.checked_add(1))
            .ok_or(LimboError::IntegerOverflow)?;
        let count_usize =
            usize::try_from(config.replica_count).map_err(|_| LimboError::IntegerOverflow)?;
        let mut replicas = Vec::with_capacity(count_usize);
        for _ in 0..count_usize {
            replicas.push(ReplicaState::new());
        }
        Ok(Self {
            replica_count: config.replica_count,
            local_replica: config.local_replica,
            quorum,
            memory_budget_bytes: config.memory_budget_bytes,
            max_in_flight_proposals: config.max_in_flight_proposals,
            clock,
            state: Mutex::new(ClusterState {
                lifecycle: Lifecycle::Open,
                replicas,
                canonical_log: VecDeque::new(),
                canonical_keys: BoundedKeyTable::default(),
                durable: 0,
                last_hlc: 0,
                held_bytes: 0,
                next_proposal_id: 1,
                in_flight: BTreeMap::new(),
                metrics: FastPathMetrics::default(),
            }),
            durable: AtomicU64::new(0),
            materialized: AtomicU64::new(0),
            max_hlc: AtomicU64::new(0),
            sealed: AtomicBool::new(false),
            sealed_at: AtomicU64::new(0),
            durable_bell: EventBell::new(),
        })
    }

    /// Number of threads currently parked waiting on this loglet's durability bell.
    #[inline]
    #[must_use]
    pub fn durable_waiter_count(&self) -> usize {
        self.durable_bell.waiter_count()
    }

    #[inline]
    #[must_use]
    pub const fn replica_count(&self) -> u64 {
        self.replica_count
    }

    #[inline]
    #[must_use]
    pub const fn quorum_size(&self) -> u64 {
        self.quorum
    }

    fn lock(&self) -> Result<MutexGuard<'_, ClusterState>> {
        self.state.lock().map_err(|_| poisoned())
    }

    /// Injects a transient packet-drop blip lasting `duration_ns` on `replica_id`, returning the
    /// simulated clock timestamp at which the blip ends.
    pub fn inject_replica_blip(&self, replica_id: u64, duration_ns: u64) -> Result<u64> {
        let now_ns = self.clock.now_bounds().latest_ns;
        let until_ns = now_ns
            .checked_add(duration_ns)
            .ok_or(LimboError::IntegerOverflow)?;
        let mut st = self.lock()?;
        let replica = st.replica_mut(replica_id, self.replica_count)?;
        replica.fault = LinkFault::PacketDrop { until_ns };
        Ok(until_ns)
    }

    /// Clears any active blip on `replica_id` and immediately runs Autobahn lane catch-up.
    pub fn clear_replica_blip(&self, replica_id: u64) -> Result<()> {
        let now_ns = self.clock.now_bounds().latest_ns;
        let mut st = self.lock()?;
        let replica = st.replica_mut(replica_id, self.replica_count)?;
        replica.fault = LinkFault::Healthy;
        let _ = st.refresh_and_catchup(now_ns);
        Ok(())
    }

    /// Current effective link-fault state of `replica_id` at the clock's current time.
    pub fn link_fault(&self, replica_id: u64) -> Result<LinkFault> {
        let now_ns = self.clock.now_bounds().latest_ns;
        let mut st = self.lock()?;
        let replica = st.replica_mut(replica_id, self.replica_count)?;
        let _ = replica.refresh_fault(now_ns);
        Ok(replica.fault)
    }

    /// Phase 1 (`PreAccept` + parallel Autobahn dissemination) originating from `origin_replica`.
    /// Detects concurrent in-flight key collisions and overlapping/disrupted bounded-clock
    /// intervals across the reachable quorum.
    pub fn propose_from_replica(
        &self,
        origin_replica: u64,
        conflict_key: Option<&[u8]>,
        payload: &[u8],
    ) -> Result<ProposalId> {
        let interval = self.clock.now_bounds();
        let payload_bytes = to_u64(payload.len())?;
        let mut st = self.lock()?;
        if st.lifecycle != Lifecycle::Open {
            return Err(LimboError::ReadOnly);
        }
        let _ = st.refresh_and_catchup(interval.latest_ns);

        if st.in_flight.len() >= self.max_in_flight_proposals {
            return Err(LimboError::Busy);
        }
        let after_bytes = st
            .held_bytes
            .checked_add(payload_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if after_bytes > self.memory_budget_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "fast path log",
                asked: payload_bytes,
                held: st.held_bytes,
                limit: self.memory_budget_bytes,
            })));
        }

        let origin_idx = ClusterState::replica_index(origin_replica, self.replica_count)?;
        let origin_healthy = st
            .replicas
            .get_mut(origin_idx)
            .ok_or(LimboError::IntegerOverflow)?
            .refresh_fault(interval.latest_ns);
        if !origin_healthy {
            let peers = self.replica_count.saturating_sub(1);
            st.metrics.dropped_packets = st.metrics.dropped_packets.saturating_add(peers);
            return Err(LimboError::Busy);
        }

        // Disseminate asynchronously on origin's Autobahn lane and multicast PreAccept to peers.
        if let Some(origin) = st.replicas.get_mut(origin_idx) {
            origin.lane_seq = origin
                .lane_seq
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
        }

        let mut acks = 0u64;
        let mut dropped = 0u64;
        let mut key_overlap = false;
        for replica in &mut st.replicas {
            if replica.refresh_fault(interval.latest_ns) {
                acks = acks.saturating_add(1);
                if let Some(key) = conflict_key
                    && replica.key_table.overlaps(key, interval)
                {
                    key_overlap = true;
                }
            } else {
                dropped = dropped.saturating_add(1);
            }
        }
        st.metrics.dropped_packets = st.metrics.dropped_packets.saturating_add(dropped);

        if acks < self.quorum {
            return Err(LimboError::Busy);
        }

        let mut in_flight_conflict = false;
        if let Some(key) = conflict_key {
            for pending in st.in_flight.values() {
                if pending.conflict_key.as_deref() == Some(key) {
                    in_flight_conflict = true;
                    break;
                }
            }
        }
        let conflicted = key_overlap || in_flight_conflict;

        let id = st.next_proposal_id;
        st.next_proposal_id = id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        st.held_bytes = after_bytes;
        st.in_flight.insert(
            id,
            InFlightProposal {
                origin_replica,
                conflict_key: conflict_key.map(<[u8]>::to_vec),
                payload: payload.to_vec(),
                payload_bytes,
                interval,
                conflicted,
            },
        );
        Ok(ProposalId(id))
    }

    /// Finalizes a proposed entry: commits in 1 logical quorum RTT when unconflicted, or runs
    /// Phase-2 `Accept` conflict resolution (2 logical RTTs) when keys or clock intervals collide.
    pub fn commit_proposal(&self, id: ProposalId) -> Result<FastPathReceipt> {
        let now_interval = self.clock.now_bounds();
        let mut st = self.lock()?;
        if st.lifecycle != Lifecycle::Open {
            return Err(LimboError::ReadOnly);
        }
        let proposal = st.in_flight.remove(&id.0).ok_or_else(|| {
            LimboError::InvalidArgument(format!("fast path log: unknown proposal {}", id.0))
        })?;
        let _ = st.refresh_and_catchup(now_interval.latest_ns);

        // Check if another conflicting proposal committed while this proposal was in flight.
        let mut needs_slow_path = proposal.conflicted;
        if !needs_slow_path && let Some(key) = proposal.conflict_key.as_deref() {
            for replica in &st.replicas {
                if matches!(replica.fault, LinkFault::Healthy)
                    && replica.key_table.overlaps(key, proposal.interval)
                {
                    needs_slow_path = true;
                    break;
                }
            }
        }

        let (round_trips, path) = if needs_slow_path {
            // Phase 2 Accept round-trip to quorum.
            let mut accept_acks = 0u64;
            let mut dropped = 0u64;
            for replica in &mut st.replicas {
                if replica.refresh_fault(now_interval.latest_ns) {
                    accept_acks = accept_acks.saturating_add(1);
                } else {
                    dropped = dropped.saturating_add(1);
                }
            }
            st.metrics.dropped_packets = st.metrics.dropped_packets.saturating_add(dropped);
            if accept_acks < self.quorum {
                st.held_bytes = st.held_bytes.saturating_sub(proposal.payload_bytes);
                return Err(LimboError::Busy);
            }
            (2u8, CommitPath::SlowPathTwoRtt)
        } else {
            (1u8, CommitPath::FastPathOneRtt)
        };

        let candidate_ts = proposal.interval.latest_ns.max(now_interval.latest_ns);
        let commit_ts_ns = if candidate_ts > st.last_hlc {
            candidate_ts
        } else {
            st.last_hlc
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?
        };
        let next_pos = st
            .durable
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let committed_interval = TimeInterval {
            earliest_ns: proposal.interval.earliest_ns.min(commit_ts_ns),
            latest_ns: commit_ts_ns,
        };
        let record = LogRecord {
            pos: LogPos(next_pos),
            hlc_ts: commit_ts_ns,
            payload: proposal.payload,
        };

        if let Some(key) = proposal.conflict_key.as_ref() {
            st.canonical_keys
                .record(key.clone(), committed_interval, self.memory_budget_bytes);
        }
        for replica in &mut st.replicas {
            if matches!(replica.fault, LinkFault::Healthy) {
                replica.ordered_log.push_back(record.clone());
                replica.synced_through = next_pos;
                if let Some(key) = proposal.conflict_key.as_ref() {
                    replica.key_table.record(
                        key.clone(),
                        committed_interval,
                        self.memory_budget_bytes,
                    );
                }
            }
        }
        st.canonical_log.push_back(record);
        st.durable = next_pos;
        st.last_hlc = commit_ts_ns;

        match path {
            CommitPath::FastPathOneRtt => {
                st.metrics.fast_path_commits = st.metrics.fast_path_commits.saturating_add(1);
            }
            CommitPath::SlowPathTwoRtt => {
                st.metrics.slow_path_commits = st.metrics.slow_path_commits.saturating_add(1);
            }
        }
        st.metrics.total_round_trips = st
            .metrics
            .total_round_trips
            .saturating_add(u64::from(round_trips));
        self.durable.store(next_pos, Ordering::Release);
        self.max_hlc.fetch_max(commit_ts_ns, Ordering::AcqRel);
        drop(st);
        let _ = self.durable_bell.ring_all();

        Ok(FastPathReceipt {
            pos: LogPos(next_pos),
            commit_ts_ns,
            origin_replica: proposal.origin_replica,
            round_trips,
            path,
        })
    }

    /// Convenience single-call leaderless append from `origin_replica`: commits in 1 logical RTT
    /// when unconflicted and falls back to 2 RTTs on conflict or disrupted/overlapping clocks.
    pub fn append_from_replica(
        &self,
        origin_replica: u64,
        conflict_key: Option<&[u8]>,
        payload: &[u8],
    ) -> Result<FastPathReceipt> {
        let proposal = self.propose_from_replica(origin_replica, conflict_key, payload)?;
        self.commit_proposal(proposal)
    }

    /// Catches up every replica whose blip has ended via Autobahn dissemination lanes, returning
    /// the total number of entries synced across recovering replicas.
    pub fn sync_all_healthy_replicas(&self) -> Result<u64> {
        let now_ns = self.clock.now_bounds().latest_ns;
        let mut st = self.lock()?;
        Ok(st.refresh_and_catchup(now_ns))
    }

    /// Reads durable ordered entries after `after` directly from `replica_id`, catching up its
    /// Autobahn lanes if healthy or returning typed [`LimboError::Busy`] while blipped.
    pub fn read_replica_durable(&self, replica_id: u64, after: LogPos) -> Result<Vec<LogRecord>> {
        let now_ns = self.clock.now_bounds().latest_ns;
        let mut st = self.lock()?;
        let _ = st.refresh_and_catchup(now_ns);
        let replica = st.replica(replica_id, self.replica_count)?;
        if !matches!(replica.fault, LinkFault::Healthy) {
            return Err(LimboError::Busy);
        }
        Ok(replica
            .ordered_log
            .iter()
            .filter(|r| r.pos > after)
            .cloned()
            .collect())
    }

    /// Autobahn dissemination lane sequence number published by `replica_id`.
    pub fn replica_lane_seq(&self, replica_id: u64) -> Result<u64> {
        let st = self.lock()?;
        Ok(st.replica(replica_id, self.replica_count)?.lane_seq)
    }

    /// Current protocol metrics snapshot.
    #[must_use]
    pub fn metrics(&self) -> FastPathMetrics {
        match self.state.lock() {
            Ok(st) => st.metrics,
            Err(_) => FastPathMetrics::default(),
        }
    }
}

impl VirtualLog for FastPathLoglet {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        if hlc_ts == 0 {
            return Err(LimboError::InvalidArgument(
                "fast path log: hlc_ts must be non-zero".into(),
            ));
        }
        let payload_bytes = to_u64(payload.len())?;
        let now_ns = self.clock.now_bounds().latest_ns;
        let mut st = self.lock()?;
        if st.lifecycle != Lifecycle::Open {
            return Err(LimboError::ReadOnly);
        }
        if hlc_ts <= st.last_hlc {
            return Err(LimboError::InvalidArgument(format!(
                "fast path log: hlc {hlc_ts} does not follow {}",
                st.last_hlc
            )));
        }
        let after_bytes = st
            .held_bytes
            .checked_add(payload_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if after_bytes > self.memory_budget_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "fast path log",
                asked: payload_bytes,
                held: st.held_bytes,
                limit: self.memory_budget_bytes,
            })));
        }

        let _ = st.refresh_and_catchup(now_ns);
        let local_idx = ClusterState::replica_index(self.local_replica, self.replica_count)?;
        let local_healthy = st
            .replicas
            .get_mut(local_idx)
            .ok_or(LimboError::IntegerOverflow)?
            .refresh_fault(now_ns);
        if !local_healthy {
            let peers = self.replica_count.saturating_sub(1);
            st.metrics.dropped_packets = st.metrics.dropped_packets.saturating_add(peers);
            return Err(LimboError::Busy);
        }
        if let Some(local) = st.replicas.get_mut(local_idx) {
            local.lane_seq = local
                .lane_seq
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
        }

        let mut acks = 0u64;
        let mut dropped = 0u64;
        for replica in &mut st.replicas {
            if replica.refresh_fault(now_ns) {
                acks = acks.saturating_add(1);
            } else {
                dropped = dropped.saturating_add(1);
            }
        }
        st.metrics.dropped_packets = st.metrics.dropped_packets.saturating_add(dropped);
        if acks < self.quorum {
            return Err(LimboError::Busy);
        }

        let next_pos = st
            .durable
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let record = LogRecord {
            pos: LogPos(next_pos),
            hlc_ts,
            payload: payload.to_vec(),
        };
        for replica in &mut st.replicas {
            if matches!(replica.fault, LinkFault::Healthy) {
                replica.ordered_log.push_back(record.clone());
                replica.synced_through = next_pos;
            }
        }
        st.canonical_log.push_back(record);
        st.durable = next_pos;
        st.last_hlc = hlc_ts;
        st.held_bytes = after_bytes;
        st.metrics.fast_path_commits = st.metrics.fast_path_commits.saturating_add(1);
        st.metrics.total_round_trips = st.metrics.total_round_trips.saturating_add(1);
        self.durable.store(next_pos, Ordering::Release);
        self.max_hlc.fetch_max(hlc_ts, Ordering::AcqRel);
        drop(st);
        let _ = self.durable_bell.ring_all();
        Ok(LogTicket::new(LogPos(next_pos)))
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        let want = ticket.pos().0;
        loop {
            let epoch = self.durable_bell.epoch();
            if self.durable.load(Ordering::Acquire) >= want {
                return Ok(LogPos(want));
            }
            if self.sealed.load(Ordering::Acquire) && want > self.sealed_at.load(Ordering::Acquire)
            {
                return Err(LimboError::ReadOnly);
            }
            if self.durable_bell.wait_until(epoch, deadline).is_none() {
                return Err(LimboError::Busy);
            }
        }
    }

    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()> {
        let p = materialized_durable_pos.0;
        let durable = self.durable.load(Ordering::Acquire);
        if p > durable {
            return Err(LimboError::InvalidArgument(format!(
                "fast path log: compaction through {p} passes durable {durable}"
            )));
        }
        let fence = self.materialized.load(Ordering::Acquire);
        if p > fence {
            return Err(LimboError::InvalidArgument(format!(
                "fast path log: compaction through {p} passes materialized {fence}"
            )));
        }
        let mut st = self.lock()?;
        while st.canonical_log.front().is_some_and(|r| r.pos.0 <= p) {
            if let Some(rec) = st.canonical_log.pop_front() {
                let freed = to_u64(rec.payload.len())?;
                st.held_bytes = st.held_bytes.saturating_sub(freed);
            }
        }
        for replica in &mut st.replicas {
            while replica.ordered_log.front().is_some_and(|r| r.pos.0 <= p) {
                let _ = replica.ordered_log.pop_front();
            }
        }
        Ok(())
    }

    fn durable_pos(&self) -> LogPos {
        LogPos(self.durable.load(Ordering::Acquire))
    }

    fn seal_for_reconfig(&self) -> Result<LogPos> {
        let now_ns = self.clock.now_bounds().latest_ns;
        let mut st = self.lock()?;
        if let Lifecycle::Sealed { at } = st.lifecycle {
            return Ok(LogPos(at));
        }
        let _ = st.refresh_and_catchup(now_ns);
        let at = st.durable;
        // Abort any uncommitted in-flight proposals and release their reserved bytes.
        let freed: u64 = st
            .in_flight
            .values()
            .fold(0u64, |acc, p| acc.saturating_add(p.payload_bytes));
        st.in_flight.clear();
        st.held_bytes = st.held_bytes.saturating_sub(freed);
        st.lifecycle = Lifecycle::Sealed { at };
        self.durable.store(at, Ordering::Release);
        self.sealed_at.store(at, Ordering::Release);
        self.sealed.store(true, Ordering::Release);
        drop(st);
        let _ = self.durable_bell.ring_all();
        Ok(LogPos(at))
    }

    fn note_materialized(&self, pos: LogPos) {
        let durable = self.durable.load(Ordering::Acquire);
        self.materialized
            .fetch_max(pos.0.min(durable), Ordering::AcqRel);
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        let st = self.lock()?;
        Ok(st
            .canonical_log
            .iter()
            .filter(|r| r.pos > after)
            .cloned()
            .collect())
    }

    fn last_hlc(&self) -> Result<u64> {
        Ok(self.max_hlc.load(Ordering::Acquire))
    }
}
