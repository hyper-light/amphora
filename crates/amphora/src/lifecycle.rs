//! Event-driven daemon lifecycle, admission fencing, OS signal handling, and live reload
//! coordination (`docs/CONCURRENCY_DESIGN_PT2.md` Item 11.2).
//!
//! 100% safe Rust: OS signals (`SIGTERM`/`SIGINT`/`SIGHUP` on Unix; Ctrl-C/Break/Close/Shutdown
//! on Windows) are delivered directly into the `hyper-rt` event reactor via [`hyper_rt::signal`],
//! with zero polling and zero `unsafe`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use amphora_api::Refusal;
use amphora_api::replication::ReplicaStatus;
use hyper_rt::RtError;
use hyper_rt::signal::{Signal, SignalStream};

use crate::postgres::wire::{PgError, SqlState};
use crate::replication::ReplicaHandle;

const TARGET: &str = "amphora.lifecycle";

/// PostgreSQL `admin_shutdown` SQLSTATE (`src/backend/utils/errcodes.txt`).
pub const PG_ADMIN_SHUTDOWN: SqlState = SqlState::new("57P01");

/// Explicit lifecycle state machine encoded in a single atomic word (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LifecycleState {
    /// Listeners and storage initializing (`/healthz` = 200, `/readyz` = 503).
    Starting = 0,
    /// Healthy and admitting traffic (`/healthz` = 200, `/readyz` = 200).
    Ready = 1,
    /// Shutdown initiated: rejecting new admissions, draining in-flight commits, handing off
    /// leadership (`/healthz` = 200, `/readyz` = 503).
    Draining = 2,
    /// Storage or replica fenced: refusing traffic (`/healthz` = 200, `/readyz` = 503).
    Fenced = 3,
    /// Fully drained and stopped (`/healthz` = 200, `/readyz` = 503).
    Stopped = 4,
}

impl LifecycleState {
    fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Starting,
            1 => Self::Ready,
            2 => Self::Draining,
            3 => Self::Fenced,
            _ => Self::Stopped,
        }
    }

    /// Lowercase status label for `/readyz` responses and structured logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Draining => "draining",
            Self::Fenced => "fenced",
            Self::Stopped => "stopped",
        }
    }

    /// Whether the daemon is accepting new traffic.
    #[must_use]
    pub const fn is_ready(self) -> bool {
        matches!(self, Self::Ready)
    }

    /// Whether shutdown or fencing has begun.
    #[must_use]
    pub const fn is_stopping(self) -> bool {
        matches!(self, Self::Draining | Self::Fenced | Self::Stopped)
    }
}

/// Typed admission and lifecycle refusals returned to clients across PG wire, native `Q`/`C`, and
/// local owner endpoints.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("daemon is starting")]
    Starting,
    #[error("daemon is shutting down")]
    ShuttingDown,
    #[error("daemon is fenced")]
    Fenced,
    #[error("session capacity full (limit {limit})")]
    Full { limit: u32 },
    #[error("memory budget exceeded ({what})")]
    MemoryBudget { what: &'static str },
}

impl Refused {
    /// Converts this refusal into its PostgreSQL 19 `FATAL` wire error with exact SQLSTATE.
    #[must_use]
    pub fn to_pg_error(&self) -> PgError {
        match self {
            Self::Starting | Self::ShuttingDown => {
                PgError::fatal(PG_ADMIN_SHUTDOWN, "the database system is shutting down")
            }
            Self::Fenced => PgError::fatal(PG_ADMIN_SHUTDOWN, "the database system is fenced"),
            Self::Full { .. } => PgError::fatal(
                SqlState::TOO_MANY_CONNECTIONS,
                "sorry, too many clients already",
            ),
            Self::MemoryBudget { .. } => PgError::fatal(SqlState::OUT_OF_MEMORY, "out of memory"),
        }
    }

    /// Bounded low-cardinality metric label value for `amphora_daemon_connections_refused_total`.
    #[must_use]
    pub const fn metric_reason(&self) -> &'static str {
        match self {
            Self::Starting | Self::ShuttingDown => "shutting_down",
            Self::Fenced => "fenced",
            Self::Full { .. } => "full",
            Self::MemoryBudget { .. } => "memory",
        }
    }
}

impl From<Refused> for Refusal {
    fn from(value: Refused) -> Self {
        match value {
            Refused::Starting => Self::Unavailable("daemon is starting".to_owned()),
            Refused::ShuttingDown => Self::Unavailable("daemon is shutting down".to_owned()),
            Refused::Fenced => Self::Fenced("daemon is fenced".to_owned()),
            Refused::Full { limit } => Self::Full {
                limit: usize::try_from(limit).unwrap_or(usize::MAX),
            },
            Refused::MemoryBudget { what } => Self::Unavailable(format!("memory budget: {what}")),
        }
    }
}

/// Outcome of a coordinated [`graceful_shutdown`] sequence.
#[derive(Debug, Clone)]
pub struct ShutdownReport {
    /// Whether all in-flight operations drained to zero before the deadline.
    pub drained: bool,
    /// Remaining in-flight operations when the drain window ended (0 on clean drain).
    pub remaining_in_flight: u64,
    /// When replicated and leading, the post-transfer status if leadership moved cleanly.
    pub leadership_transferred: Option<ReplicaStatus>,
}

/// Read-mostly lifecycle state isolated on its own 128-byte cache line (Apple Silicon L1/L2
/// cache line size) so steady-state `check_admission` loads stay `Shared` across every shard.
#[repr(align(128))]
struct PaddedState(AtomicU8);

/// 128-byte cache-line-aligned per-shard in-flight operation counter eliminating cross-core
/// atomic cache-line bouncing across `hyper-rt` shards.
#[repr(align(128))]
struct InFlightShard(AtomicU64);

fn in_flight_shard_count() -> usize {
    let cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    cores.clamp(1, hyper_rt::registry::MAX_SHARDS.max(1))
}

fn current_in_flight_shard(len: usize) -> usize {
    if len <= 1 {
        return 0;
    }
    if let Some(shard) = hyper_rt::registry::current_shard() {
        return usize::from(shard).checked_rem(len).unwrap_or(0);
    }
    static NEXT_OFF_SHARD_SLOT: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static THREAD_SLOT: usize = usize::try_from(
            NEXT_OFF_SHARD_SLOT.fetch_add(1, Ordering::Relaxed)
        )
        .unwrap_or(0);
    }
    let slot = THREAD_SLOT.with(|&s| s);
    slot.checked_rem(len).unwrap_or(0)
}

/// Zero-refcount token representing one admitted in-flight operation on a specific shard counter.
/// Callers holding an `Arc<Lifecycle>` avoid per-query `Arc::clone`/`Arc::drop` atomic bouncing
/// by pairing [`Lifecycle::enter_in_flight_token`] with [`Lifecycle::leave_in_flight_token`].
#[must_use]
#[derive(Debug)]
pub struct InFlightToken {
    shard: usize,
}

/// Shared daemon lifecycle state, in-flight admission tracker, and event-driven shutdown bell.
pub struct Lifecycle {
    state: PaddedState,
    in_flight: Box<[InFlightShard]>,
    reloads_ok: AtomicU64,
    reloads_err: AtomicU64,
    shutdown_wakers: Mutex<Vec<Waker>>,
    stop_lock: Mutex<()>,
    stop_cv: Condvar,
    drain_lock: Mutex<()>,
    drain_cv: Condvar,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl Lifecycle {
    #[must_use]
    pub fn new() -> Self {
        let count = in_flight_shard_count();
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(InFlightShard(AtomicU64::new(0)));
        }
        Self {
            state: PaddedState(AtomicU8::new(LifecycleState::Starting as u8)),
            in_flight: shards.into_boxed_slice(),
            reloads_ok: AtomicU64::new(0),
            reloads_err: AtomicU64::new(0),
            shutdown_wakers: Mutex::new(Vec::new()),
            stop_lock: Mutex::new(()),
            stop_cv: Condvar::new(),
            drain_lock: Mutex::new(()),
            drain_cv: Condvar::new(),
        }
    }

    /// Current lifecycle state (wait-free atomic load).
    #[must_use]
    pub fn state(&self) -> LifecycleState {
        LifecycleState::from_u8(self.state.0.load(Ordering::Acquire))
    }

    /// Whether the daemon is currently accepting traffic (`/readyz` = 200).
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.state().is_ready()
    }

    /// Whether shutdown or fencing has been initiated.
    #[must_use]
    pub fn is_stopping(&self) -> bool {
        self.state().is_stopping()
    }

    /// Count of active in-flight operations summed across shard counters.
    #[must_use]
    pub fn in_flight(&self) -> u64 {
        self.in_flight.iter().fold(0u64, |acc, s| {
            acc.saturating_add(s.0.load(Ordering::Acquire))
        })
    }

    fn in_flight_seqcst(&self) -> u64 {
        self.in_flight.iter().fold(0u64, |acc, s| {
            acc.saturating_add(s.0.load(Ordering::SeqCst))
        })
    }

    /// Count of successful live TLS/config reloads.
    #[must_use]
    pub fn reloads_ok(&self) -> u64 {
        self.reloads_ok.load(Ordering::Acquire)
    }

    /// Count of failed live TLS/config reload attempts.
    #[must_use]
    pub fn reloads_err(&self) -> u64 {
        self.reloads_err.load(Ordering::Acquire)
    }

    /// Records the result of a live TLS/config reload.
    pub fn record_reload(&self, ok: bool) {
        if ok {
            self.reloads_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.reloads_err.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Transitions `Starting -> Ready`. Returns `true` if the transition succeeded.
    pub fn mark_ready(&self) -> bool {
        self.state
            .0
            .compare_exchange(
                LifecycleState::Starting as u8,
                LifecycleState::Ready as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Transitions `Starting | Ready -> Draining` and immediately wakes all shutdown waiters.
    /// Returns `true` on the first transition into `Draining`.
    pub fn begin_shutdown(&self) -> bool {
        let transitioned = self
            .state
            .0
            .try_update(
                Ordering::SeqCst,
                Ordering::Acquire,
                |cur| match LifecycleState::from_u8(cur) {
                    LifecycleState::Starting | LifecycleState::Ready => {
                        Some(LifecycleState::Draining as u8)
                    }
                    LifecycleState::Draining | LifecycleState::Fenced | LifecycleState::Stopped => {
                        None
                    }
                },
            )
            .is_ok();
        if transitioned {
            self.wake_shutdown();
            if self.in_flight_seqcst() == 0 {
                self.wake_drained();
            }
        }
        transitioned
    }

    /// Transitions any non-stopped state to `Fenced` and wakes shutdown waiters.
    pub fn mark_fenced(&self) -> bool {
        let transitioned = self
            .state
            .0
            .try_update(
                Ordering::SeqCst,
                Ordering::Acquire,
                |cur| match LifecycleState::from_u8(cur) {
                    LifecycleState::Stopped => None,
                    _ => Some(LifecycleState::Fenced as u8),
                },
            )
            .is_ok();
        if transitioned {
            self.wake_shutdown();
            if self.in_flight_seqcst() == 0 {
                self.wake_drained();
            }
        }
        transitioned
    }

    /// Transitions to terminal `Stopped` state and wakes all waiters.
    pub fn mark_stopped(&self) {
        self.state
            .0
            .store(LifecycleState::Stopped as u8, Ordering::Release);
        self.wake_shutdown();
        self.wake_drained();
    }

    /// Checks whether a new connection or operation may be admitted.
    pub fn check_admission(&self) -> Result<(), Refused> {
        match self.state() {
            LifecycleState::Ready => Ok(()),
            LifecycleState::Starting => Err(Refused::Starting),
            LifecycleState::Draining | LifecycleState::Stopped => Err(Refused::ShuttingDown),
            LifecycleState::Fenced => Err(Refused::Fenced),
        }
    }

    fn check_admission_seqcst(&self) -> Result<(), Refused> {
        match LifecycleState::from_u8(self.state.0.load(Ordering::SeqCst)) {
            LifecycleState::Ready => Ok(()),
            LifecycleState::Starting => Err(Refused::Starting),
            LifecycleState::Draining | LifecycleState::Stopped => Err(Refused::ShuttingDown),
            LifecycleState::Fenced => Err(Refused::Fenced),
        }
    }

    /// Acquires a zero-refcount [`InFlightToken`] tracking one in-flight operation on the caller's
    /// cache-line-isolated shard slot. Must be released with [`Self::leave_in_flight_token`].
    pub fn enter_in_flight_token(&self) -> Result<InFlightToken, Refused> {
        self.check_admission()?;
        let shard = current_in_flight_shard(self.in_flight.len());
        if let Some(slot) = self.in_flight.get(shard) {
            slot.0.fetch_add(1, Ordering::SeqCst);
        }
        if let Err(refused) = self.check_admission_seqcst() {
            if let Some(slot) = self.in_flight.get(shard) {
                let prev = slot.0.fetch_sub(1, Ordering::SeqCst);
                if prev == 1 && self.in_flight_seqcst() == 0 {
                    self.wake_drained();
                }
            }
            return Err(refused);
        }
        Ok(InFlightToken { shard })
    }

    /// Releases an [`InFlightToken`] returned by [`Self::enter_in_flight_token`], waking any
    /// graceful drain waiter when the final in-flight operation completes during shutdown.
    pub fn leave_in_flight_token(&self, token: InFlightToken) {
        if let Some(slot) = self.in_flight.get(token.shard) {
            let prev = slot.0.fetch_sub(1, Ordering::SeqCst);
            if prev == 1
                && LifecycleState::from_u8(self.state.0.load(Ordering::SeqCst)).is_stopping()
                && self.in_flight_seqcst() == 0
            {
                self.wake_drained();
            }
        }
    }

    /// Acquires an RAII guard tracking one in-flight operation. Refuses atomically if the daemon
    /// is not in [`LifecycleState::Ready`].
    pub fn enter_in_flight(self: &Arc<Self>) -> Result<InFlightGuard, Refused> {
        let token = self.enter_in_flight_token()?;
        Ok(InFlightGuard {
            lifecycle: Arc::clone(self),
            token: Some(token),
        })
    }

    /// Async future completing as soon as shutdown or fencing begins (zero polling).
    pub fn shutdown_notified(self: &Arc<Self>) -> ShutdownFuture {
        ShutdownFuture {
            lifecycle: Arc::clone(self),
        }
    }

    /// Blocks the calling plain thread event-driven until shutdown or fencing begins.
    pub fn wait_for_shutdown(&self) {
        if self.is_stopping() {
            return;
        }
        let mut guard = self
            .stop_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while !self.is_stopping() {
            guard = self
                .stop_cv
                .wait(guard)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Blocks the calling plain thread event-driven until `in_flight == 0` or `until` elapses.
    /// Returns `true` if all in-flight operations drained completely.
    pub fn wait_drained(&self, until: Instant) -> bool {
        if self.in_flight_seqcst() == 0 {
            return true;
        }
        let mut guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while self.in_flight_seqcst() > 0 {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            let (next, _) = self
                .drain_cv
                .wait_timeout(guard, left)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next;
        }
        true
    }

    fn wake_shutdown(&self) {
        let wakers: Vec<Waker> = {
            let mut list = self
                .shutdown_wakers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *list)
        };
        for waker in wakers {
            waker.wake();
        }
        let _guard = self
            .stop_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.stop_cv.notify_all();
    }

    fn wake_drained(&self) {
        let _guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.drain_cv.notify_all();
    }
}

/// RAII guard for an admitted in-flight operation; dropping the final guard during drain wakes
/// shutdown immediately.
pub struct InFlightGuard {
    lifecycle: Arc<Lifecycle>,
    token: Option<InFlightToken>,
}

impl std::fmt::Debug for InFlightGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InFlightGuard")
            .field("state", &self.lifecycle.state())
            .field("in_flight", &self.lifecycle.in_flight())
            .finish()
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.lifecycle.leave_in_flight_token(token);
        }
    }
}

/// Event-driven future resolved when [`Lifecycle::begin_shutdown`] or [`Lifecycle::mark_fenced`]
/// fires.
pub struct ShutdownFuture {
    lifecycle: Arc<Lifecycle>,
}

impl Future for ShutdownFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.lifecycle.is_stopping() {
            return Poll::Ready(());
        }
        {
            let mut wakers = self
                .lifecycle
                .shutdown_wakers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            wakers.push(cx.waker().clone());
        }
        if self.lifecycle.is_stopping() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Races `fut` against `lifecycle.shutdown_notified()` without polling, resolving to `None` if
/// shutdown fires first.
pub async fn race_shutdown<F, T>(lifecycle: &Arc<Lifecycle>, fut: F) -> Option<T>
where
    F: Future<Output = T>,
{
    let mut fut = std::pin::pin!(fut);
    let mut stop = std::pin::pin!(lifecycle.shutdown_notified());
    std::future::poll_fn(|cx| {
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(value));
        }
        if stop.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// Platform-native OS lifecycle signals delivered by [`hyper_rt::signal`].
#[must_use]
pub const fn os_lifecycle_signals() -> &'static [Signal] {
    #[cfg(unix)]
    {
        &[Signal::Terminate, Signal::Interrupt, Signal::Hangup]
    }
    #[cfg(windows)]
    {
        &[
            Signal::Interrupt,
            Signal::Break,
            Signal::Close,
            Signal::Shutdown,
        ]
    }
    #[cfg(not(any(unix, windows)))]
    {
        &[]
    }
}

/// Subscribes to the OS lifecycle signals via [`hyper_rt::signal::subscribe`] (100% safe Rust).
pub fn subscribe_signals() -> Result<SignalStream, RtError> {
    hyper_rt::signal::subscribe(os_lifecycle_signals())
}

/// Event-driven signal reactor loop running on a `hyper-rt` shard.
///
/// - `Hangup` (`SIGHUP` on Unix): invokes `on_reload`, updating reload counters while keeping all
///   active connections alive.
/// - `Terminate` / `Interrupt` / `Break` / `Close` / `Shutdown`: transitions [`Lifecycle`] into
///   `Draining` and exits cleanly.
pub async fn run_signal_loop<R>(stream: SignalStream, lifecycle: Arc<Lifecycle>, on_reload: R)
where
    R: Fn() -> anyhow::Result<()>,
{
    while let Some(received) = race_shutdown(&lifecycle, stream.recv()).await {
        let signals = match received {
            Ok(signals) => signals,
            Err(error) => {
                tracing::warn!(target: TARGET, event = "signal_recv_failed", %error);
                break;
            }
        };
        if signals.contains(Signal::Hangup) {
            match on_reload() {
                Ok(()) => {
                    lifecycle.record_reload(true);
                    tracing::info!(target: TARGET, event = "tls_reloaded", "live TLS reload succeeded");
                }
                Err(error) => {
                    lifecycle.record_reload(false);
                    tracing::warn!(target: TARGET, event = "tls_reload_refused", error = %format!("{error:#}"));
                }
            }
        }
        let is_stop = signals.contains(Signal::Terminate)
            || signals.contains(Signal::Interrupt)
            || signals.contains(Signal::Break)
            || signals.contains(Signal::Close)
            || signals.contains(Signal::Shutdown);
        if is_stop {
            tracing::info!(target: TARGET, event = "shutdown_signal", ?signals, "beginning graceful shutdown");
            lifecycle.begin_shutdown();
            break;
        }
    }
}

/// Executes the full graceful shutdown protocol:
/// 1. Refuses new admissions (`Draining` -> `/readyz` returns `503`, PG `57P01`).
/// 2. Waits event-driven for all in-flight operations to drain up to `until`.
/// 3. Transfers Raft leadership cleanly when `replica` is present and leading.
/// 4. Marks [`LifecycleState::Stopped`].
pub fn graceful_shutdown(
    lifecycle: &Lifecycle,
    replica: Option<&ReplicaHandle>,
    until: Instant,
) -> ShutdownReport {
    lifecycle.begin_shutdown();
    let drained = lifecycle.wait_drained(until);
    let remaining_in_flight = lifecycle.in_flight();
    let leadership_transferred = match replica {
        Some(handle) => match handle.transfer_any(until) {
            Ok(transferred) => transferred,
            Err(error) => {
                tracing::warn!(
                    target: TARGET,
                    event = "leadership_transfer_failed",
                    ?error,
                    "graceful leadership transfer did not complete before deadline"
                );
                None
            }
        },
        None => None,
    };
    lifecycle.mark_stopped();
    ShutdownReport {
        drained,
        remaining_in_flight,
        leadership_transferred,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn explicit_state_transitions_and_in_flight_drain_wake() {
        let lc = Arc::new(Lifecycle::new());
        assert_eq!(lc.state(), LifecycleState::Starting);
        assert_eq!(lc.enter_in_flight().err(), Some(Refused::Starting));

        assert!(lc.mark_ready());
        assert!(!lc.mark_ready());
        assert!(lc.is_ready());

        let guard = lc.enter_in_flight().unwrap();
        assert_eq!(lc.in_flight(), 1);
        assert!(lc.begin_shutdown());
        assert!(!lc.begin_shutdown());
        assert_eq!(lc.state(), LifecycleState::Draining);
        assert_eq!(lc.enter_in_flight().err(), Some(Refused::ShuttingDown));

        let waiter_lc = Arc::clone(&lc);
        let waiter = std::thread::spawn(move || {
            waiter_lc.wait_drained(Instant::now() + Duration::from_secs(5))
        });
        drop(guard);
        assert!(waiter.join().unwrap());
        assert_eq!(lc.in_flight(), 0);

        lc.mark_stopped();
        assert_eq!(lc.state(), LifecycleState::Stopped);
        assert!(!lc.mark_fenced());
    }

    #[test]
    fn refused_maps_to_exact_pg_sqlstates_and_api_refusals() {
        assert_eq!(Refused::ShuttingDown.to_pg_error().code.code(), "57P01");
        assert_eq!(Refused::Fenced.to_pg_error().code.code(), "57P01");
        assert_eq!(
            Refused::Full { limit: 4 }.to_pg_error().code.code(),
            "53300"
        );
        assert_eq!(
            Refused::MemoryBudget { what: "frame" }
                .to_pg_error()
                .code
                .code(),
            "53200"
        );
        assert!(matches!(
            Refusal::from(Refused::Full { limit: 4 }),
            Refusal::Full { limit: 4 }
        ));
        assert!(matches!(Refusal::from(Refused::Fenced), Refusal::Fenced(_)));
    }
}
