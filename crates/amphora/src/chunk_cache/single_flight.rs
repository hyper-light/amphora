//! Sharded event-driven single-flight request coalescing for thundering-herd miss suppression
//! (`docs/design/DISTRIBUTED.md`, Phase 15 Item 15.2: `S15.2.1`, `S15.2.2`).
//!
//! When `N` concurrent callers miss on the same cold `(CacheBlockKey, BlockDigest)`, one leader
//! executes the upstream chunk-mesh fetch while `N - 1` waiters suspend on a [`Condvar`] (zero
//! busy-spin, zero sleeps, zero polling). Errors, caller cancellations, deadlines, and leader
//! abandonments wake waiters immediately without wedging.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

use super::{BlockDigest, CacheBlockKey, CacheError, CachedBlock};

/// Configuration for [`SingleFlight`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SingleFlightConfig {
    /// Shard count; defaults to `std::thread::available_parallelism()` when `None`.
    pub shards: Option<NonZeroUsize>,
    /// Optional bulkhead limit on distinct concurrent in-flight keys across all shards.
    pub max_in_flight: Option<NonZeroUsize>,
}

/// Result of a single-flight execution, indicating whether this caller ran the upstream fetch or
/// coalesced onto an existing in-flight leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlightOutcome {
    pub bytes: CachedBlock,
    pub coalesced: bool,
}

/// Point-in-time snapshot of [`SingleFlight`] counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SingleFlightStatsSnapshot {
    pub leaders_started: u64,
    pub waiters_coalesced: u64,
    pub leader_abandonments: u64,
    pub waiter_cancellations: u64,
    pub waiter_timeouts: u64,
}

/// Atomic telemetry counters for [`SingleFlight`].
#[derive(Default)]
pub struct SingleFlightStats {
    leaders_started: AtomicU64,
    waiters_coalesced: AtomicU64,
    leader_abandonments: AtomicU64,
    waiter_cancellations: AtomicU64,
    waiter_timeouts: AtomicU64,
}

impl SingleFlightStats {
    #[must_use]
    pub fn snapshot(&self) -> SingleFlightStatsSnapshot {
        SingleFlightStatsSnapshot {
            leaders_started: self.leaders_started.load(Ordering::Relaxed),
            waiters_coalesced: self.waiters_coalesced.load(Ordering::Relaxed),
            leader_abandonments: self.leader_abandonments.load(Ordering::Relaxed),
            waiter_cancellations: self.waiter_cancellations.load(Ordering::Relaxed),
            waiter_timeouts: self.waiter_timeouts.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FlightKey {
    block: CacheBlockKey,
    digest: BlockDigest,
}

enum FlightState {
    InFlight,
    Completed(Result<CachedBlock, CacheError>),
    Abandoned,
}

struct FlightCell {
    state: Mutex<FlightState>,
    ready: Condvar,
}

impl FlightCell {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(FlightState::InFlight),
            ready: Condvar::new(),
        })
    }

    fn wake_for_cancel(&self) {
        // Acquire and release `state` before notifying so no waiter can miss the cancel flag
        // between observing `is_cancelled() == false` and entering `Condvar::wait`.
        if let Ok(guard) = self.state.lock() {
            drop(guard);
        }
        self.ready.notify_all();
    }
}

/// Event-driven cancellation token that wakes waiting single-flight callers immediately without
/// cancelling the upstream leader or wedging sibling waiters.
#[derive(Clone, Default)]
pub struct CancelToken {
    inner: Arc<CancelInner>,
}

#[derive(Default)]
struct CancelInner {
    cancelled: AtomicBool,
    waiters: Mutex<Vec<Arc<FlightCell>>>,
}

impl CancelToken {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether cancellation has been signalled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// Signals cancellation and wakes every waiter currently registered on this token.
    pub fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::SeqCst);
        let to_wake = match self.inner.waiters.lock() {
            Ok(mut list) => std::mem::take(&mut *list),
            Err(_) => return,
        };
        for cell in to_wake {
            cell.wake_for_cancel();
        }
    }

    fn register(&self, cell: &Arc<FlightCell>) -> Result<CancelRegistration<'_>, CacheError> {
        let mut list = self
            .inner
            .waiters
            .lock()
            .map_err(|_| CacheError::LockPoisoned {
                what: "cancel token register",
            })?;
        if self.inner.cancelled.load(Ordering::SeqCst) {
            return Err(CacheError::Cancelled);
        }
        list.push(Arc::clone(cell));
        drop(list);
        Ok(CancelRegistration {
            token: self,
            cell: Arc::clone(cell),
        })
    }
}

struct CancelRegistration<'a> {
    token: &'a CancelToken,
    cell: Arc<FlightCell>,
}

impl Drop for CancelRegistration<'_> {
    fn drop(&mut self) {
        if let Ok(mut list) = self.token.inner.waiters.lock()
            && let Some(pos) = list.iter().position(|each| Arc::ptr_eq(each, &self.cell))
        {
            list.swap_remove(pos);
        }
    }
}

#[repr(align(128))]
struct FlightShard {
    in_flight: Mutex<HashMap<FlightKey, Arc<FlightCell>>>,
}

impl FlightShard {
    fn new() -> Self {
        Self {
            in_flight: Mutex::new(HashMap::new()),
        }
    }
}

enum Acquired<'a> {
    Leader(LeaderGuard<'a>),
    Waiter(Arc<FlightCell>),
}

struct LeaderGuard<'a> {
    sf: &'a SingleFlight,
    shard_idx: usize,
    key: FlightKey,
    cell: Arc<FlightCell>,
    completed: bool,
}

impl LeaderGuard<'_> {
    fn finish(mut self, outcome: Result<CachedBlock, CacheError>) -> Result<(), CacheError> {
        self.completed = true;
        self.remove_from_shard();
        let mut state = self
            .cell
            .state
            .lock()
            .map_err(|_| CacheError::LockPoisoned {
                what: "single-flight complete",
            })?;
        *state = FlightState::Completed(outcome);
        drop(state);
        self.cell.ready.notify_all();
        Ok(())
    }

    fn remove_from_shard(&self) {
        let Some(shard) = self.sf.shards.get(self.shard_idx) else {
            return;
        };
        if let Ok(mut map) = shard.in_flight.lock()
            && map
                .get(&self.key)
                .is_some_and(|existing| Arc::ptr_eq(existing, &self.cell))
        {
            map.remove(&self.key);
            self.sf.active_flights.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.remove_from_shard();
        if let Ok(mut state) = self.cell.state.lock() {
            *state = FlightState::Abandoned;
        }
        self.sf
            .stats
            .leader_abandonments
            .fetch_add(1, Ordering::Relaxed);
        self.cell.ready.notify_all();
    }
}

/// Sharded event-driven single-flight coalescer.
pub struct SingleFlight {
    shards: Box<[FlightShard]>,
    max_in_flight: Option<usize>,
    active_flights: AtomicUsize,
    stats: SingleFlightStats,
}

impl SingleFlight {
    #[must_use]
    pub fn new(config: SingleFlightConfig) -> Self {
        let shard_count = config.shards.map_or_else(
            || std::thread::available_parallelism().map_or(1, NonZeroUsize::get),
            NonZeroUsize::get,
        );
        let shards: Box<[FlightShard]> = (0..shard_count).map(|_| FlightShard::new()).collect();
        Self {
            shards,
            max_in_flight: config.max_in_flight.map(NonZeroUsize::get),
            active_flights: AtomicUsize::new(0),
            stats: SingleFlightStats::default(),
        }
    }

    #[must_use]
    pub fn active_flights(&self) -> usize {
        self.active_flights.load(Ordering::Acquire)
    }

    #[must_use]
    pub(crate) const fn max_in_flight(&self) -> Option<usize> {
        self.max_in_flight
    }

    #[must_use]
    pub fn stats(&self) -> SingleFlightStatsSnapshot {
        self.stats.snapshot()
    }

    fn shard_index(&self, key: CacheBlockKey) -> Result<usize, CacheError> {
        let len_u64 = u64::try_from(self.shards.len()).map_err(|_| CacheError::Overflow {
            what: "single-flight shard count",
        })?;
        let rem = key
            .mix_hash()
            .checked_rem(len_u64)
            .ok_or(CacheError::Overflow {
                what: "single-flight shard index",
            })?;
        usize::try_from(rem).map_err(|_| CacheError::Overflow {
            what: "single-flight shard usize",
        })
    }

    fn acquire(&self, key: FlightKey) -> Result<Acquired<'_>, CacheError> {
        let shard_idx = self.shard_index(key.block)?;
        let shard = self.shards.get(shard_idx).ok_or(CacheError::Overflow {
            what: "single-flight shard",
        })?;
        let mut map = shard
            .in_flight
            .lock()
            .map_err(|_| CacheError::LockPoisoned {
                what: "single-flight shard acquire",
            })?;
        if let Some(existing) = map.get(&key) {
            self.stats.waiters_coalesced.fetch_add(1, Ordering::Relaxed);
            return Ok(Acquired::Waiter(Arc::clone(existing)));
        }

        if let Some(limit) = self.max_in_flight {
            let reserved =
                self.active_flights
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        cur.checked_add(1).filter(|after| *after <= limit)
                    });
            if reserved.is_err() {
                return Err(CacheError::InFlightLimitExceeded { limit });
            }
        } else {
            self.active_flights.fetch_add(1, Ordering::AcqRel);
        }

        let cell = FlightCell::new();
        map.insert(key, Arc::clone(&cell));
        drop(map);
        self.stats.leaders_started.fetch_add(1, Ordering::Relaxed);
        Ok(Acquired::Leader(LeaderGuard {
            sf: self,
            shard_idx,
            key,
            cell,
            completed: false,
        }))
    }

    /// Executes `fetch_fn` at most once among all concurrent callers requesting `(block, digest)`.
    ///
    /// - If this caller is elected leader, it runs `fetch_fn()`, broadcasts the outcome (success
    ///   or typed error) to every waiting caller, and returns `coalesced = false`.
    /// - If another caller is already fetching `(block, digest)`, this caller suspends on a
    ///   [`Condvar`] until completion, `cancel`, or `deadline`, returning `coalesced = true` on
    ///   success.
    /// - If the leader drops/panics without completing, waiting callers wake immediately and one
    ///   surviving caller cleanly takes over as the new leader.
    ///
    /// # Errors
    /// Propagates `fetch_fn` errors, [`CacheError::Cancelled`], [`CacheError::TimedOut`],
    /// [`CacheError::InFlightLimitExceeded`], or [`CacheError::LockPoisoned`].
    pub fn execute<F>(
        &self,
        block: CacheBlockKey,
        digest: BlockDigest,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
        mut fetch_fn: F,
    ) -> Result<FlightOutcome, CacheError>
    where
        F: FnMut() -> Result<CachedBlock, CacheError>,
    {
        let key = FlightKey { block, digest };
        loop {
            if cancel.is_some_and(CancelToken::is_cancelled) {
                self.stats
                    .waiter_cancellations
                    .fetch_add(1, Ordering::Relaxed);
                return Err(CacheError::Cancelled);
            }
            if let Some(until) = deadline
                && Instant::now() >= until
            {
                self.stats.waiter_timeouts.fetch_add(1, Ordering::Relaxed);
                return Err(CacheError::TimedOut);
            }

            match self.acquire(key)? {
                Acquired::Leader(guard) => {
                    let outcome = fetch_fn();
                    guard.finish(outcome.clone())?;
                    return outcome.map(|bytes| FlightOutcome {
                        bytes,
                        coalesced: false,
                    });
                }
                Acquired::Waiter(cell) => {
                    match self.wait_for_cell(&cell, cancel, deadline)? {
                        WaitOutcome::Completed(result) => {
                            return result.map(|bytes| FlightOutcome {
                                bytes,
                                coalesced: true,
                            });
                        }
                        WaitOutcome::Abandoned => {
                            // The prior leader dropped or panicked before completing; loop to
                            // re-enter so one surviving caller cleanly becomes the next leader.
                        }
                    }
                }
            }
        }
    }

    fn wait_for_cell(
        &self,
        cell: &Arc<FlightCell>,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<WaitOutcome, CacheError> {
        let _registration = match cancel {
            Some(token) => match token.register(cell) {
                Ok(reg) => Some(reg),
                Err(CacheError::Cancelled) => {
                    self.stats
                        .waiter_cancellations
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(CacheError::Cancelled);
                }
                Err(other) => return Err(other),
            },
            None => None,
        };

        let mut guard = cell.state.lock().map_err(|_| CacheError::LockPoisoned {
            what: "single-flight waiter",
        })?;
        loop {
            match &*guard {
                FlightState::Completed(res) => return Ok(WaitOutcome::Completed(res.clone())),
                FlightState::Abandoned => return Ok(WaitOutcome::Abandoned),
                FlightState::InFlight => {}
            }
            if cancel.is_some_and(CancelToken::is_cancelled) {
                self.stats
                    .waiter_cancellations
                    .fetch_add(1, Ordering::Relaxed);
                return Err(CacheError::Cancelled);
            }
            match deadline {
                Some(until) => {
                    let remaining = until.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        self.stats.waiter_timeouts.fetch_add(1, Ordering::Relaxed);
                        return Err(CacheError::TimedOut);
                    }
                    let (next_guard, wait_res) = cell
                        .ready
                        .wait_timeout(guard, remaining)
                        .map_err(|_| CacheError::LockPoisoned {
                            what: "single-flight wait_timeout",
                        })?;
                    guard = next_guard;
                    if wait_res.timed_out() && matches!(*guard, FlightState::InFlight) {
                        if cancel.is_some_and(CancelToken::is_cancelled) {
                            self.stats
                                .waiter_cancellations
                                .fetch_add(1, Ordering::Relaxed);
                            return Err(CacheError::Cancelled);
                        }
                        if Instant::now() >= until {
                            self.stats.waiter_timeouts.fetch_add(1, Ordering::Relaxed);
                            return Err(CacheError::TimedOut);
                        }
                    }
                }
                None => {
                    guard = cell
                        .ready
                        .wait(guard)
                        .map_err(|_| CacheError::LockPoisoned {
                            what: "single-flight wait",
                        })?;
                }
            }
        }
    }
}

enum WaitOutcome {
    Completed(Result<CachedBlock, CacheError>),
    Abandoned,
}
