//! LazyLog pluggable lazy-order [`VirtualLog`] (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 8 Item 8.1
//! & §13.1 Risk #2; Cao et al., "LazyLog: A New Shared Log Abstraction for Low-Latency
//! Applications", SOSP 2024).
//!
//! - **Decoupled durability vs. ordering:** [`LazyOrderLoglet::append_unordered`] writes directly
//!   to a shard's independent replica quorum without acquiring the global `ordered` lock or other
//!   shards' locks, returning a durable [`UnorderedTicket`].
//! - **Strict linearizability on read/conflict:** Any read past `ordered_frontier`, any cross-shard
//!   conflict key collision, or [`VirtualLog::seal_for_reconfig`] runs a deterministic quorum
//!   lazy-seal barrier binding all durable shard entries into one canonical total order replicated
//!   identically across every surviving replica.
//! - **Drain-rate-bounded auto-sealing (§13.1 Risk #2):** Unordered backlog bytes are strictly
//!   bounded by `min(memory_budget_bytes, effective_seal_bps * target_seal_ns / 1e9)` using RFC
//!   6298 §2.3 EWMA seal bandwidth measurements (zero picked constants), triggering event-driven
//!   sealing before readers can hit a tail-latency cliff.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Instant;

use amphora_engine::storage::versioned::resolver::EventBell;
use amphora_engine::storage::versioned::virtual_log::{LogPos, LogRecord, LogTicket, VirtualLog};
use amphora_engine::{BudgetFull, LimboError, Result};

/// SI nanosecond-per-second unit conversion factor.
const NS_PER_SEC: u128 = 1_000_000_000;

/// RFC 6298 §2.3 EWMA smoothing shift (`alpha = 1/8 = 2^-3`).
const EWMA_SHIFT: u32 = 3;

/// Pluggable [`VirtualLog`] ordering mode selected per group/stream class (never weakens
/// linearizability).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOrderingMode {
    /// Standard eager ordering: every append binds its global total order immediately.
    Eager,
    /// LazyLog (SOSP 2024): durable shard-quorum ingest first; linearizable total order bound
    /// lazily on first read, cross-shard key conflict, or drain-rate-bounded auto-seal.
    LazyOnRead,
}

/// Durable receipt returned by [`LazyOrderLoglet::append_unordered`] prior to global ordering.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnorderedTicket {
    pub shard: u16,
    pub local_seq: u64,
}

/// Caller-provided bounds and mode for [`LazyOrderLoglet`] (zero picked internal constants).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LazyLogConfig {
    pub mode: LogOrderingMode,
    pub shard_count: u16,
    pub replicas_per_shard: usize,
    pub memory_budget_bytes: u64,
    /// Target lazy-seal latency budget in nanoseconds; multiplied by measured seal bandwidth
    /// (`bytes/sec`) and capped by `memory_budget_bytes` to derive `max_unordered_bytes`.
    pub target_seal_ns: u64,
    /// Optional initial I/O seal bandwidth estimate (`bytes/sec`) before the first seal runs.
    pub initial_seal_bytes_per_sec: Option<u64>,
}

/// Observable telemetry snapshot from a [`LazyOrderLoglet`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LazyLogStats {
    pub durable_entries: u64,
    pub ordered_frontier: u64,
    pub unordered_entries: u64,
    pub unordered_bytes: u64,
    pub peak_unordered_bytes: u64,
    pub max_unordered_bytes: u64,
    pub auto_seals: u64,
    pub total_seals: u64,
    pub last_seal_entries: u64,
    pub last_seal_bytes: u64,
    pub measured_seal_bytes_per_sec: u64,
}

fn poisoned() -> LimboError {
    LimboError::InternalError("lazy log: state lock poisoned".into())
}

fn to_u64(v: usize) -> Result<u64> {
    u64::try_from(v).map_err(|_| LimboError::IntegerOverflow)
}

fn ewma_update(slot: &AtomicU64, sample: u64) {
    let sample = sample.max(1);
    let mut prev = slot.load(Ordering::Acquire);
    loop {
        let next = if prev == 0 {
            sample
        } else {
            let decay = prev.wrapping_shr(EWMA_SHIFT);
            let add = sample.wrapping_shr(EWMA_SHIFT);
            prev.saturating_sub(decay).saturating_add(add).max(1)
        };
        match slot.compare_exchange_weak(prev, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(observed) => prev = observed,
        }
    }
}

fn bytes_per_sec_sample(sealed_bytes: u64, elapsed_ns: u64) -> Option<u64> {
    if sealed_bytes == 0 || elapsed_ns == 0 {
        return None;
    }
    let num = u128::from(sealed_bytes).checked_mul(NS_PER_SEC)?;
    let bps = num.checked_div(u128::from(elapsed_ns))?;
    Some(u64::try_from(bps).unwrap_or(u64::MAX).max(1))
}

#[derive(Clone, Debug)]
struct ShardEntry {
    durable_seq: u64,
    hlc_ts: u64,
    payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HlcPolicy {
    StrictRising,
    Unordered,
}

struct AppendRequest<'a> {
    shard: u16,
    conflict_key: Option<&'a [u8]>,
    payload: &'a [u8],
    hlc_ts: u64,
    payload_bytes: u64,
    key_bytes: u64,
    entry_bytes: u64,
    hlc_policy: HlcPolicy,
}

struct ShardReplica {
    alive: bool,
    entries: BTreeMap<u64, ShardEntry>,
}

struct ShardState {
    closed_for_reconfig: bool,
    next_local_seq: u64,
    sealed_through_seq: u64,
    replicas: Vec<ShardReplica>,
    unsealed_keys: BTreeSet<Vec<u8>>,
}

impl ShardState {
    fn new(replicas_per_shard: usize) -> Self {
        let replicas = (0..replicas_per_shard)
            .map(|_| ShardReplica {
                alive: true,
                entries: BTreeMap::new(),
            })
            .collect();
        Self {
            closed_for_reconfig: false,
            next_local_seq: 1,
            sealed_through_seq: 0,
            replicas,
            unsealed_keys: BTreeSet::new(),
        }
    }

    fn surviving_count(&self) -> usize {
        self.replicas.iter().filter(|r| r.alive).count()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lifecycle {
    Open,
    Sealed { at: u64 },
}

struct OrderedState {
    lifecycle: Lifecycle,
    ordered_frontier: u64,
    last_ordered_hlc: u64,
    /// Canonical ordered tail retained until compaction.
    records: VecDeque<LogRecord>,
    /// Independent per-cluster-replica materialized views of the canonical total order.
    replica_logs: Vec<VecDeque<LogRecord>>,
    retained_bytes: u64,
}

/// Pluggable lazy-order [`VirtualLog`] implementing decoupled shard-quorum durable ingestion and
/// deterministic lazy-seal barriers.
pub struct LazyOrderLoglet {
    mode: LogOrderingMode,
    shard_count: u16,
    replicas_per_shard: usize,
    quorum: usize,
    memory_budget_bytes: u64,
    target_seal_ns: u64,
    /// Lock hierarchy: `ordered < shards[0] < ... < shards[N-1] < strict_order`.
    /// Writers lock only their own `shards[s]` (plus the leaf `strict_order` lock for the atomic
    /// `(max_hlc, durable_total)` step) and release both before invoking any seal barrier.
    ordered: Mutex<OrderedState>,
    shards: Box<[Mutex<ShardState>]>,
    strict_order: Mutex<()>,
    rr_shard: AtomicUsize,
    durable_total: AtomicU64,
    ordered_frontier: AtomicU64,
    materialized: AtomicU64,
    retained_bytes: AtomicU64,
    max_hlc: AtomicU64,
    unordered_entries: AtomicU64,
    unordered_bytes: AtomicU64,
    peak_unordered_bytes: AtomicU64,
    auto_seals: AtomicU64,
    total_seals: AtomicU64,
    last_seal_entries: AtomicU64,
    last_seal_bytes: AtomicU64,
    live_seal_bps: AtomicU64,
    io_seal_bps: AtomicU64,
    sealed: AtomicBool,
    sealed_at: AtomicU64,
    durable_bell: EventBell,
}

impl LazyOrderLoglet {
    /// Constructs a validated [`LazyOrderLoglet`] from caller-supplied bounds.
    pub fn new(config: LazyLogConfig) -> Result<Self> {
        if config.shard_count == 0 {
            return Err(LimboError::InvalidArgument(
                "lazy log: shard_count must be >= 1".into(),
            ));
        }
        if config.replicas_per_shard == 0 {
            return Err(LimboError::InvalidArgument(
                "lazy log: replicas_per_shard must be >= 1".into(),
            ));
        }
        if config.memory_budget_bytes == 0 {
            return Err(LimboError::InvalidArgument(
                "lazy log: memory_budget_bytes must be > 0".into(),
            ));
        }
        if config.target_seal_ns == 0 {
            return Err(LimboError::InvalidArgument(
                "lazy log: target_seal_ns must be > 0".into(),
            ));
        }
        let quorum = config
            .replicas_per_shard
            .checked_div(2)
            .and_then(|half| half.checked_add(1))
            .ok_or(LimboError::IntegerOverflow)?;
        let shards: Box<[Mutex<ShardState>]> = (0..usize::from(config.shard_count))
            .map(|_| Mutex::new(ShardState::new(config.replicas_per_shard)))
            .collect();
        let replica_logs = (0..config.replicas_per_shard)
            .map(|_| VecDeque::new())
            .collect();
        let initial_io_bps = config.initial_seal_bytes_per_sec.unwrap_or(0);
        Ok(Self {
            mode: config.mode,
            shard_count: config.shard_count,
            replicas_per_shard: config.replicas_per_shard,
            quorum,
            memory_budget_bytes: config.memory_budget_bytes,
            target_seal_ns: config.target_seal_ns,
            ordered: Mutex::new(OrderedState {
                lifecycle: Lifecycle::Open,
                ordered_frontier: 0,
                last_ordered_hlc: 0,
                records: VecDeque::new(),
                replica_logs,
                retained_bytes: 0,
            }),
            shards,
            strict_order: Mutex::new(()),
            rr_shard: AtomicUsize::new(0),
            durable_total: AtomicU64::new(0),
            ordered_frontier: AtomicU64::new(0),
            materialized: AtomicU64::new(0),
            retained_bytes: AtomicU64::new(0),
            max_hlc: AtomicU64::new(0),
            unordered_entries: AtomicU64::new(0),
            unordered_bytes: AtomicU64::new(0),
            peak_unordered_bytes: AtomicU64::new(0),
            auto_seals: AtomicU64::new(0),
            total_seals: AtomicU64::new(0),
            last_seal_entries: AtomicU64::new(0),
            last_seal_bytes: AtomicU64::new(0),
            live_seal_bps: AtomicU64::new(0),
            io_seal_bps: AtomicU64::new(initial_io_bps),
            sealed: AtomicBool::new(false),
            sealed_at: AtomicU64::new(0),
            durable_bell: EventBell::new(),
        })
    }

    #[inline]
    #[must_use]
    pub const fn mode(&self) -> LogOrderingMode {
        self.mode
    }

    #[inline]
    #[must_use]
    pub(crate) const fn target_seal_ns(&self) -> u64 {
        self.target_seal_ns
    }

    /// Number of threads currently parked waiting on this loglet's durability bell.
    #[inline]
    #[must_use]
    pub fn durable_waiter_count(&self) -> usize {
        self.durable_bell.waiter_count()
    }

    fn lock_ordered(&self) -> Result<MutexGuard<'_, OrderedState>> {
        self.ordered.lock().map_err(|_| poisoned())
    }

    fn lock_shard(&self, shard: u16) -> Result<MutexGuard<'_, ShardState>> {
        let idx = usize::from(shard);
        self.shards
            .get(idx)
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "lazy log: shard {shard} out of range (shards = {})",
                    self.shard_count
                ))
            })?
            .lock()
            .map_err(|_| poisoned())
    }

    /// Effective seal bandwidth (`bytes/sec`): the slower of live local seal throughput and
    /// caller-reported storage/network I/O seal bandwidth.
    #[inline]
    fn effective_seal_bps(&self) -> u64 {
        let live = self.live_seal_bps.load(Ordering::Acquire);
        let io = self.io_seal_bps.load(Ordering::Acquire);
        match (live, io) {
            (0, 0) => 0,
            (l, 0) => l,
            (0, i) => i,
            (l, i) => l.min(i),
        }
    }

    /// Current drain-rate-derived unordered backlog bound (`bytes`), capped strictly by the
    /// caller's `memory_budget_bytes`.
    #[must_use]
    pub fn max_unordered_bytes(&self) -> u64 {
        let bps = self.effective_seal_bps();
        if bps == 0 {
            return self.memory_budget_bytes;
        }
        let drain = u128::from(bps)
            .saturating_mul(u128::from(self.target_seal_ns))
            .checked_div(NS_PER_SEC)
            .unwrap_or(u128::from(self.memory_budget_bytes));
        let bound = u64::try_from(drain).unwrap_or(self.memory_budget_bytes);
        bound.clamp(1, self.memory_budget_bytes)
    }

    /// Feeds a measured storage/network seal sample (`sealed_bytes` in `elapsed_ns`) into the
    /// RFC 6298 EWMA drain-rate model, dynamically adjusting [`Self::max_unordered_bytes`].
    pub fn observe_seal_bandwidth(&self, sealed_bytes: u64, elapsed_ns: u64) {
        if let Some(sample) = bytes_per_sec_sample(sealed_bytes, elapsed_ns) {
            ewma_update(&self.io_seal_bps, sample);
        }
    }

    /// Appends `payload` durably to `shard`'s replica quorum immediately without global ordering,
    /// returning its durable [`UnorderedTicket`]. Triggers automatic event-driven sealing once
    /// unordered backlog bytes reach [`Self::max_unordered_bytes`].
    pub fn append_unordered(
        &self,
        shard: u16,
        payload: &[u8],
        hlc_ts: u64,
    ) -> Result<UnorderedTicket> {
        self.append_unordered_keyed(shard, None, payload, hlc_ts)
    }

    /// Variant of [`Self::append_unordered`] carrying an optional conflict key: if another shard
    /// already holds an unsealed durable entry for the same `conflict_key`, triggers a lazy-seal
    /// barrier first to preserve cross-shard linearizability.
    pub fn append_unordered_keyed(
        &self,
        shard: u16,
        conflict_key: Option<&[u8]>,
        payload: &[u8],
        hlc_ts: u64,
    ) -> Result<UnorderedTicket> {
        let (ticket, _) = self.append_unordered_inner(
            shard,
            conflict_key,
            payload,
            hlc_ts,
            HlcPolicy::Unordered,
        )?;
        Ok(ticket)
    }

    fn append_unordered_inner(
        &self,
        shard: u16,
        conflict_key: Option<&[u8]>,
        payload: &[u8],
        hlc_ts: u64,
        hlc_policy: HlcPolicy,
    ) -> Result<(UnorderedTicket, u64)> {
        if hlc_ts == 0 {
            return Err(LimboError::InvalidArgument(
                "lazy log: hlc_ts must be non-zero".into(),
            ));
        }
        if hlc_policy == HlcPolicy::StrictRising {
            let prev = self.max_hlc.load(Ordering::Acquire);
            if hlc_ts <= prev {
                return Err(LimboError::InvalidArgument(format!(
                    "lazy log: hlc {hlc_ts} does not follow {prev}"
                )));
            }
        }
        let key_bytes = conflict_key.map_or(Ok(0u64), |k| to_u64(k.len()))?;
        let payload_bytes = to_u64(payload.len())?;
        let entry_bytes = payload_bytes
            .checked_add(key_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if entry_bytes > self.memory_budget_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "lazy log entry",
                asked: entry_bytes,
                held: self
                    .retained_bytes
                    .load(Ordering::Acquire)
                    .saturating_add(self.unordered_bytes.load(Ordering::Acquire)),
                limit: self.memory_budget_bytes,
            })));
        }

        let req = AppendRequest {
            shard,
            conflict_key,
            payload,
            hlc_ts,
            payload_bytes,
            key_bytes,
            entry_bytes,
            hlc_policy,
        };

        match self.mode {
            LogOrderingMode::Eager => self.append_eager_atomic(&req),
            LogOrderingMode::LazyOnRead => {
                if let Some(key) = conflict_key
                    && self.other_shard_holds_key(shard, key)?
                {
                    let _ = self.seal_barrier()?;
                }

                let (ticket, durable_seq) = self.ingest_into_shard(&req)?;
                let now_unordered = self.unordered_bytes.load(Ordering::Acquire);
                self.peak_unordered_bytes
                    .fetch_max(now_unordered, Ordering::AcqRel);

                if now_unordered >= self.max_unordered_bytes() {
                    // Entry is already durable on its shard quorum; do not report a false refusal
                    // if another shard temporarily lacks quorum during opportunistic auto-sealing.
                    match self.run_seal_barrier(true, false) {
                        Ok(_) | Err(LimboError::Busy) => {}
                        Err(err) => return Err(err),
                    }
                }
                Ok((ticket, durable_seq))
            }
        }
    }

    fn append_eager_atomic(&self, req: &AppendRequest<'_>) -> Result<(UnorderedTicket, u64)> {
        let started = Instant::now();
        let ord = self.lock_ordered()?;
        if ord.lifecycle != Lifecycle::Open {
            return Err(LimboError::ReadOnly);
        }

        let mut shard_guards: Vec<MutexGuard<'_, ShardState>> =
            Vec::with_capacity(self.shards.len());
        for shard_lock in &self.shards {
            shard_guards.push(shard_lock.lock().map_err(|_| poisoned())?);
        }

        let target_idx = usize::from(req.shard);
        if target_idx >= shard_guards.len() {
            return Err(LimboError::InvalidArgument(format!(
                "lazy log: shard {} out of range (shards = {})",
                req.shard, self.shard_count
            )));
        }

        for st in &shard_guards {
            if st.closed_for_reconfig {
                return Err(LimboError::ReadOnly);
            }
            if st.surviving_count() < self.quorum {
                return Err(LimboError::Busy);
            }
        }

        let held_total = ord
            .retained_bytes
            .saturating_add(self.unordered_bytes.load(Ordering::Acquire));
        let projected = held_total
            .checked_add(req.entry_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if projected > self.memory_budget_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "lazy log memory budget",
                asked: req.entry_bytes,
                held: held_total,
                limit: self.memory_budget_bytes,
            })));
        }

        if req.hlc_policy == HlcPolicy::StrictRising {
            let prev = self
                .max_hlc
                .load(Ordering::Acquire)
                .max(ord.last_ordered_hlc);
            if req.hlc_ts <= prev {
                return Err(LimboError::InvalidArgument(format!(
                    "lazy log: hlc {} does not follow {prev}",
                    req.hlc_ts
                )));
            }
        }

        let local_seq = shard_guards
            .get(target_idx)
            .ok_or(LimboError::IntegerOverflow)?
            .next_local_seq;
        let next_seq = local_seq
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let _ = self
            .durable_total
            .load(Ordering::Acquire)
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let _ = ord
            .ordered_frontier
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        if req.hlc_ts <= ord.last_ordered_hlc {
            let _ = ord
                .last_ordered_hlc
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
        }

        let prev_durable = self
            .durable_total
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                cur.checked_add(1)
            })
            .map_err(|_| LimboError::IntegerOverflow)?;
        let durable_seq = prev_durable
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let entry = ShardEntry {
            durable_seq,
            hlc_ts: req.hlc_ts,
            payload: req.payload.to_vec(),
        };

        let target = shard_guards
            .get_mut(target_idx)
            .ok_or(LimboError::IntegerOverflow)?;
        for replica in &mut target.replicas {
            if replica.alive {
                replica.entries.insert(local_seq, entry.clone());
            }
        }
        target.next_local_seq = next_seq;
        let mut added_key_bytes = 0u64;
        if let Some(key) = req.conflict_key
            && target.unsealed_keys.insert(key.to_vec())
        {
            added_key_bytes = req.key_bytes;
        }
        self.unordered_entries.fetch_add(1, Ordering::AcqRel);
        let added_bytes = req.payload_bytes.saturating_add(added_key_bytes);
        let now_unordered = self
            .unordered_bytes
            .fetch_add(added_bytes, Ordering::AcqRel)
            .saturating_add(added_bytes);
        self.peak_unordered_bytes
            .fetch_max(now_unordered, Ordering::AcqRel);
        self.max_hlc.fetch_max(req.hlc_ts, Ordering::AcqRel);

        let _ = self.seal_with_locks(started, ord, shard_guards, false, false)?;
        Ok((
            UnorderedTicket {
                shard: req.shard,
                local_seq,
            },
            durable_seq,
        ))
    }

    fn other_shard_holds_key(&self, target_shard: u16, key: &[u8]) -> Result<bool> {
        let target_idx = usize::from(target_shard);
        for (idx, shard_lock) in self.shards.iter().enumerate() {
            if idx == target_idx {
                continue;
            }
            let st = shard_lock.lock().map_err(|_| poisoned())?;
            if st.unsealed_keys.contains(key) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn ingest_into_shard(&self, req: &AppendRequest<'_>) -> Result<(UnorderedTicket, u64)> {
        let mut st = self.lock_shard(req.shard)?;
        if st.closed_for_reconfig {
            return Err(LimboError::ReadOnly);
        }
        if st.surviving_count() < self.quorum {
            return Err(LimboError::Busy);
        }

        let held_total = self
            .retained_bytes
            .load(Ordering::Acquire)
            .saturating_add(self.unordered_bytes.load(Ordering::Acquire));
        let projected = held_total
            .checked_add(req.entry_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if projected > self.memory_budget_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "lazy log memory budget",
                asked: req.entry_bytes,
                held: held_total,
                limit: self.memory_budget_bytes,
            })));
        }

        let local_seq = st.next_local_seq;
        let next_seq = local_seq
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;

        // Serialize the cross-shard `(max_hlc, durable_total)` step in one leaf critical section
        // for both `StrictRising` and `Unordered` appends while holding `shards[req.shard]`, so
        // `max_hlc` always equals the exact HLC the seal will assign to `durable_total` and
        // accepted `VirtualLog::append` calls keep their `hlc_ts` verbatim.
        let durable_seq = {
            let _strict = self.strict_order.lock().map_err(|_| poisoned())?;
            let cur_seq = self.durable_total.load(Ordering::Acquire);
            let next_durable_seq = cur_seq.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            let prev_hlc = self.max_hlc.load(Ordering::Acquire);
            let next_hlc = match req.hlc_policy {
                HlcPolicy::StrictRising => {
                    if req.hlc_ts <= prev_hlc {
                        return Err(LimboError::InvalidArgument(format!(
                            "lazy log: hlc {} does not follow {prev_hlc}",
                            req.hlc_ts
                        )));
                    }
                    req.hlc_ts
                }
                HlcPolicy::Unordered => {
                    if req.hlc_ts > prev_hlc {
                        req.hlc_ts
                    } else {
                        prev_hlc.checked_add(1).ok_or(LimboError::IntegerOverflow)?
                    }
                }
            };
            self.max_hlc.store(next_hlc, Ordering::Release);
            self.durable_total
                .store(next_durable_seq, Ordering::Release);
            next_durable_seq
        };
        let entry = ShardEntry {
            durable_seq,
            hlc_ts: req.hlc_ts,
            payload: req.payload.to_vec(),
        };

        for replica in &mut st.replicas {
            if replica.alive {
                replica.entries.insert(local_seq, entry.clone());
            }
        }
        st.next_local_seq = next_seq;
        let mut added_key_bytes = 0u64;
        if let Some(key) = req.conflict_key
            && st.unsealed_keys.insert(key.to_vec())
        {
            added_key_bytes = req.key_bytes;
        }
        self.unordered_entries.fetch_add(1, Ordering::AcqRel);
        self.unordered_bytes.fetch_add(
            req.payload_bytes.saturating_add(added_key_bytes),
            Ordering::AcqRel,
        );
        drop(st);

        let _ = self.durable_bell.ring_all();
        Ok((
            UnorderedTicket {
                shard: req.shard,
                local_seq,
            },
            durable_seq,
        ))
    }

    /// Runs the deterministic lazy-seal barrier, binding all durable unordered entries across all
    /// shards into one strictly linearizable total order replicated to every cluster replica.
    pub fn seal_barrier(&self) -> Result<LogPos> {
        self.run_seal_barrier(false, false)
    }

    fn run_seal_barrier(&self, is_auto_seal: bool, close_for_reconfig: bool) -> Result<LogPos> {
        let started = Instant::now();
        let ord = self.lock_ordered()?;
        if let Lifecycle::Sealed { at } = ord.lifecycle {
            return Ok(LogPos(at));
        }

        // Acquire all shard locks in strictly ascending index order (`0..shard_count`) under
        // `ordered` for an atomic, race-free cut across every shard (deadlock-free by total lock
        // order: `ordered < shards[0] < ... < shards[N-1]`).
        let mut shard_guards: Vec<MutexGuard<'_, ShardState>> =
            Vec::with_capacity(self.shards.len());
        for shard_lock in &self.shards {
            shard_guards.push(shard_lock.lock().map_err(|_| poisoned())?);
        }

        self.seal_with_locks(started, ord, shard_guards, is_auto_seal, close_for_reconfig)
    }

    fn seal_with_locks(
        &self,
        started: Instant,
        mut ord: MutexGuard<'_, OrderedState>,
        mut shard_guards: Vec<MutexGuard<'_, ShardState>>,
        is_auto_seal: bool,
        close_for_reconfig: bool,
    ) -> Result<LogPos> {
        // Validate quorum on every shard before mutating any state (safe-to-rerun).
        for st in &shard_guards {
            if st.surviving_count() < self.quorum {
                return Err(LimboError::Busy);
            }
        }

        let mut gathered: Vec<ShardEntry> = Vec::new();
        let mut per_shard_max_seq: Vec<u64> = Vec::with_capacity(shard_guards.len());
        let mut sealed_payload_bytes = 0u64;
        let mut cleared_key_bytes = 0u64;

        for st in &shard_guards {
            let mut union: BTreeMap<u64, ShardEntry> = BTreeMap::new();
            for replica in &st.replicas {
                if !replica.alive {
                    continue;
                }
                for (&seq, entry) in replica.entries.range((
                    std::ops::Bound::Excluded(st.sealed_through_seq),
                    std::ops::Bound::Unbounded,
                )) {
                    union.entry(seq).or_insert_with(|| entry.clone());
                }
            }
            let mut max_seq = st.sealed_through_seq;
            for (seq, entry) in union {
                max_seq = max_seq.max(seq);
                sealed_payload_bytes = sealed_payload_bytes
                    .checked_add(to_u64(entry.payload.len())?)
                    .ok_or(LimboError::IntegerOverflow)?;
                gathered.push(entry);
            }
            if max_seq > st.sealed_through_seq {
                for key in &st.unsealed_keys {
                    cleared_key_bytes = cleared_key_bytes.saturating_add(to_u64(key.len())?);
                }
            }
            per_shard_max_seq.push(max_seq);
        }

        // Order strictly by contiguous ingest sequence so every returned `LogPos` ticket points
        // to its own record and real-time completion order is preserved.
        gathered.sort_by_key(|e| e.durable_seq);
        let count = to_u64(gathered.len())?;

        // Pre-validate position and HLC progression before mutating any shard or ordered state.
        let mut sim_pos = ord.ordered_frontier;
        let mut sim_hlc = ord.last_ordered_hlc;
        for entry in &gathered {
            sim_pos = sim_pos.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            sim_hlc = if entry.hlc_ts > sim_hlc {
                entry.hlc_ts
            } else {
                sim_hlc.checked_add(1).ok_or(LimboError::IntegerOverflow)?
            };
        }

        for (st, max_seq) in shard_guards.iter_mut().zip(per_shard_max_seq) {
            if close_for_reconfig {
                st.closed_for_reconfig = true;
            }
            if max_seq > st.sealed_through_seq {
                st.sealed_through_seq = max_seq;
                st.unsealed_keys.clear();
                for replica in &mut st.replicas {
                    if replica.alive {
                        replica.entries.retain(|&seq, _| seq > max_seq);
                    }
                }
            }
        }
        // Publish the sealed HLC ceiling before releasing shard locks so no post-seal
        // `StrictRising` writer can observe a pre-seal `max_hlc` after unordered bumps.
        self.max_hlc.fetch_max(sim_hlc, Ordering::AcqRel);
        drop(shard_guards);

        for entry in gathered {
            let next_pos = ord
                .ordered_frontier
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            let next_hlc = if entry.hlc_ts > ord.last_ordered_hlc {
                entry.hlc_ts
            } else {
                ord.last_ordered_hlc
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?
            };
            let record = LogRecord {
                pos: LogPos(next_pos),
                hlc_ts: next_hlc,
                payload: entry.payload,
            };
            let rec_bytes = to_u64(record.payload.len())?;
            ord.retained_bytes = ord.retained_bytes.saturating_add(rec_bytes);
            ord.ordered_frontier = next_pos;
            ord.last_ordered_hlc = next_hlc;
            for replica_log in &mut ord.replica_logs {
                replica_log.push_back(record.clone());
            }
            ord.records.push_back(record);
        }

        let frontier = ord.ordered_frontier;
        let total_retained = ord.retained_bytes;
        if close_for_reconfig {
            ord.lifecycle = Lifecycle::Sealed { at: frontier };
        }
        drop(ord);

        self.ordered_frontier.store(frontier, Ordering::Release);
        self.retained_bytes.store(total_retained, Ordering::Release);
        if count > 0 {
            let cleared_unordered = sealed_payload_bytes.saturating_add(cleared_key_bytes);
            let _ = self
                .unordered_entries
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(count))
                });
            let _ = self
                .unordered_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(cleared_unordered))
                });
            self.total_seals.fetch_add(1, Ordering::AcqRel);
            if is_auto_seal {
                self.auto_seals.fetch_add(1, Ordering::AcqRel);
            }
            self.last_seal_entries.store(count, Ordering::Release);
            self.last_seal_bytes
                .store(sealed_payload_bytes, Ordering::Release);
            let elapsed_ns = u64::try_from(started.elapsed().as_nanos())
                .unwrap_or(u64::MAX)
                .max(1);
            if let Some(sample) = bytes_per_sec_sample(sealed_payload_bytes, elapsed_ns) {
                ewma_update(&self.live_seal_bps, sample);
            }
        }
        if close_for_reconfig {
            self.sealed_at.store(frontier, Ordering::Release);
            self.sealed.store(true, Ordering::Release);
        }
        let _ = self.durable_bell.ring_all();
        Ok(LogPos(frontier))
    }

    /// Returns `true` when any durable record has not yet been bound into `ordered_frontier`,
    /// including the brief window after `durable_total` advances and before `unordered_entries`
    /// increments in `ingest_into_shard`.
    #[inline]
    fn needs_seal(&self) -> bool {
        let ordered = self.ordered_frontier.load(Ordering::Acquire);
        let durable = self.durable_total.load(Ordering::Acquire);
        durable > ordered || self.unordered_entries.load(Ordering::Acquire) > 0
    }

    /// Reads strictly linearizable durable records after `after` from cluster replica `replica_id`.
    /// Runs the lazy-seal barrier if any durable unordered entries exist past `ordered_frontier`.
    pub fn read_from_replica(&self, replica_id: usize, after: LogPos) -> Result<Vec<LogRecord>> {
        if replica_id >= self.replicas_per_shard {
            return Err(LimboError::InvalidArgument(format!(
                "lazy log: replica {replica_id} out of range (replicas = {})",
                self.replicas_per_shard
            )));
        }
        if self.needs_seal() {
            let _ = self.seal_barrier()?;
        }
        let ord = self.lock_ordered()?;
        let replica_log = ord.replica_logs.get(replica_id).ok_or_else(|| {
            LimboError::InvalidArgument(format!("lazy log: unknown replica {replica_id}"))
        })?;
        Ok(replica_log
            .iter()
            .filter(|r| r.pos > after)
            .cloned()
            .collect())
    }

    /// Marks replica `replica_id` of `shard` dead (idempotent fault injection for crash tests).
    pub fn kill_shard_replica(&self, shard: u16, replica_id: usize) -> Result<()> {
        let mut st = self.lock_shard(shard)?;
        let replica = st.replicas.get_mut(replica_id).ok_or_else(|| {
            LimboError::InvalidArgument(format!(
                "lazy log: replica {replica_id} out of range for shard {shard}"
            ))
        })?;
        replica.alive = false;
        Ok(())
    }

    /// Count of surviving replicas currently alive in `shard`.
    pub fn surviving_replicas_for_shard(&self, shard: u16) -> Result<usize> {
        Ok(self.lock_shard(shard)?.surviving_count())
    }

    /// Highest global position currently bound into the linearizable total order.
    #[inline]
    #[must_use]
    pub fn ordered_frontier(&self) -> LogPos {
        LogPos(self.ordered_frontier.load(Ordering::Acquire))
    }

    /// Current telemetry snapshot.
    #[must_use]
    pub fn stats(&self) -> LazyLogStats {
        LazyLogStats {
            durable_entries: self.durable_total.load(Ordering::Acquire),
            ordered_frontier: self.ordered_frontier.load(Ordering::Acquire),
            unordered_entries: self.unordered_entries.load(Ordering::Acquire),
            unordered_bytes: self.unordered_bytes.load(Ordering::Acquire),
            peak_unordered_bytes: self.peak_unordered_bytes.load(Ordering::Acquire),
            max_unordered_bytes: self.max_unordered_bytes(),
            auto_seals: self.auto_seals.load(Ordering::Acquire),
            total_seals: self.total_seals.load(Ordering::Acquire),
            last_seal_entries: self.last_seal_entries.load(Ordering::Acquire),
            last_seal_bytes: self.last_seal_bytes.load(Ordering::Acquire),
            measured_seal_bytes_per_sec: self.effective_seal_bps(),
        }
    }
}

impl VirtualLog for LazyOrderLoglet {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        let shard_idx = self
            .rr_shard
            .fetch_add(1, Ordering::Relaxed)
            .checked_rem(usize::from(self.shard_count))
            .unwrap_or(0);
        let shard = u16::try_from(shard_idx).map_err(|_| LimboError::IntegerOverflow)?;
        let (_ticket, pos) =
            self.append_unordered_inner(shard, None, payload, hlc_ts, HlcPolicy::StrictRising)?;
        Ok(LogTicket::new(LogPos(pos)))
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        let want = ticket.pos().0;
        loop {
            let epoch = self.durable_bell.epoch();
            if self.durable_total.load(Ordering::Acquire) >= want {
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
        let ordered = self.ordered_frontier.load(Ordering::Acquire);
        if p > ordered {
            return Err(LimboError::InvalidArgument(format!(
                "lazy log: compaction through {p} passes ordered frontier {ordered}"
            )));
        }
        let fence = self.materialized.load(Ordering::Acquire);
        if p > fence {
            return Err(LimboError::InvalidArgument(format!(
                "lazy log: compaction through {p} passes materialized {fence}"
            )));
        }
        let mut ord = self.lock_ordered()?;
        while ord.records.front().is_some_and(|r| r.pos.0 <= p) {
            if let Some(rec) = ord.records.pop_front() {
                let freed = to_u64(rec.payload.len())?;
                ord.retained_bytes = ord.retained_bytes.saturating_sub(freed);
            }
        }
        for replica_log in &mut ord.replica_logs {
            while replica_log.front().is_some_and(|r| r.pos.0 <= p) {
                let _ = replica_log.pop_front();
            }
        }
        self.retained_bytes
            .store(ord.retained_bytes, Ordering::Release);
        Ok(())
    }

    fn durable_pos(&self) -> LogPos {
        LogPos(self.durable_total.load(Ordering::Acquire))
    }

    fn seal_for_reconfig(&self) -> Result<LogPos> {
        self.run_seal_barrier(false, true)
    }

    fn note_materialized(&self, pos: LogPos) {
        let ordered = self.ordered_frontier.load(Ordering::Acquire);
        self.materialized
            .fetch_max(pos.0.min(ordered), Ordering::AcqRel);
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        if self.needs_seal() {
            let _ = self.seal_barrier()?;
        }
        let ord = self.lock_ordered()?;
        Ok(ord
            .records
            .iter()
            .filter(|r| r.pos > after)
            .cloned()
            .collect())
    }

    fn last_hlc(&self) -> Result<u64> {
        Ok(self.max_hlc.load(Ordering::Acquire))
    }
}
