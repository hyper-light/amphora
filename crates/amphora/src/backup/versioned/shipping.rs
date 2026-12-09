//! Event-driven background shipping and paced continuous restore-and-check driver for `Versioned`
//! storage (`docs/design/backup.md`, "The database's shipping thread", "Continuous restore drills";
//! `T-T1.12.C4`–`C8`, `event-driven`, `no-picked-constants`).
//!
//! Wakes strictly on commit / `PitrClose` / shutdown events (never polling timers). An optional
//! dedicated `amphora-vbackup-check` thread receives round notifications, draws drill seconds via
//! [`Drills`], checks disk headroom via [`admit`], paces every step via [`Pacer`] / [`Foreground`],
//! and exits cleanly with [`Stopped`] on shutdown.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use amphora_api::blobs::Blobs;
use amphora_engine::storage::versioned::switch::Storage;

use super::super::check::{Check, CheckCounters, CheckFailure, check_due};
use super::super::drill::{
    Budget as DiskBudget, CheckPolicy, DrillMeter, Drills, Foreground, Pacer, Stopped, Unpaced,
    admit, next_random,
};
use super::super::ship::{RESTORE_OBJECTIVE_S, Shipped};
use super::base::GenerationSwapped;
use super::check::{CheckRequest, restore_and_check_versioned_within};
use super::format::DialectKind;
use super::plan;
use super::restore::{cleanup_restoring_versioned, remove_versioned};
use super::ship::{VersionedShipper, VersionedShipperConfig};
use super::{ArchiveMode, PitrClose, SecClock, versioned_dir_of};
use crate::memory::Budget as Memory;

/// Callback returning the source database's [`super::super::RowDigest`] at `second` for
/// continuous restore-and-check verification.
pub type SourceDigestFn =
    Arc<dyn Fn(u64) -> anyhow::Result<Option<super::super::RowDigest>> + Send + Sync>;

/// Configuration for running background `Versioned` backup shipping and optional continuous drills.
#[derive(Clone)]
pub struct VersionedArchive {
    pub blobs: Arc<dyn Blobs>,
    pub prefix: String,
    pub mode: ArchiveMode,
    pub dialect: Option<DialectKind>,
    pub clock: Option<SecClock>,
    pub memory_cap: usize,
    pub memory: Arc<Memory>,
    pub patience: Duration,
    pub check: CheckPolicy,
    /// Optional callback returning the source database's [`super::super::RowDigest`] at `second`
    /// for continuous restore-and-check verification.
    pub source_digest: Option<SourceDigestFn>,
    /// Source database path (used to derive `<database>.check` and measure disk headroom).
    pub source_path: Option<PathBuf>,
}

/// Observable progress of a background [`VersionedShipping`] worker.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VersionedStatus {
    pub rounds: u64,
    pub shipped: Shipped,
    pub bases: u64,
    pub failures: u64,
    pub last_failure: Option<String>,
    pub ended: bool,
    pub last_check: Option<Check>,
}

/// Event-driven wakeup and bounded command inbox shared between callers and [`ShipWorker`].
///
/// Coalesces `wake`, `force_base`, and `shutdown` in `O(1)` memory without picked channel sizes,
/// bounds queued `PitrClose` entries strictly by `memory_cap / size_of::<PitrClose>()`, and
/// guarantees `shutdown` can NEVER block or be dropped on [`Drop`].
struct ShipSignal {
    wake: bool,
    force_base: bool,
    shutdown: bool,
    stopped: bool,
    closes: VecDeque<PitrClose>,
    in_flight_closes: usize,
}

#[derive(Clone)]
struct ShipInbox {
    state: Arc<(Mutex<ShipSignal>, Condvar)>,
    closes_cap: usize,
}

impl ShipInbox {
    fn new(memory_cap: usize) -> Self {
        let entry_bytes = std::mem::size_of::<PitrClose>().max(1);
        let closes_cap = memory_cap.checked_div(entry_bytes).unwrap_or(0).max(1);
        Self {
            state: Arc::new((
                Mutex::new(ShipSignal {
                    wake: true,
                    force_base: false,
                    shutdown: false,
                    stopped: false,
                    closes: VecDeque::new(),
                    in_flight_closes: 0,
                }),
                Condvar::new(),
            )),
            closes_cap,
        }
    }

    fn wake(&self) {
        if let Ok(mut sig) = self.state.0.lock()
            && !sig.stopped
        {
            sig.wake = true;
            self.state.1.notify_one();
        }
    }

    fn request_base(&self) -> anyhow::Result<()> {
        let mut sig = self
            .state
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("versioned shipping inbox lock was poisoned"))?;
        if sig.stopped || sig.shutdown {
            anyhow::bail!("versioned shipping thread has stopped");
        }
        sig.force_base = true;
        sig.wake = true;
        self.state.1.notify_one();
        Ok(())
    }

    fn request_mending_base(&self) {
        if let Ok(mut sig) = self.state.0.lock()
            && !sig.stopped
            && !sig.shutdown
        {
            sig.force_base = true;
            sig.wake = true;
            self.state.1.notify_one();
        }
    }

    fn enqueue_pitr_close(&self, close: PitrClose) -> anyhow::Result<()> {
        let mut sig = self
            .state
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("versioned shipping inbox lock was poisoned"))?;
        if sig.stopped || sig.shutdown {
            anyhow::bail!("versioned shipping thread has stopped");
        }
        if sig.closes.len().saturating_add(sig.in_flight_closes) >= self.closes_cap {
            anyhow::bail!(
                "pending PitrClose queue reached memory_cap bound ({} entries)",
                self.closes_cap
            );
        }
        sig.closes.push_back(close);
        sig.wake = true;
        self.state.1.notify_one();
        Ok(())
    }

    fn complete_pitr_close(&self) {
        if let Ok(mut sig) = self.state.0.lock() {
            sig.in_flight_closes = sig.in_flight_closes.saturating_sub(1);
        }
    }

    fn signal_shutdown(&self) {
        if let Ok(mut sig) = self.state.0.lock() {
            sig.shutdown = true;
            sig.wake = true;
            self.state.1.notify_all();
        }
    }

    fn mark_stopped(&self) {
        if let Ok(mut sig) = self.state.0.lock() {
            sig.stopped = true;
            self.state.1.notify_all();
        }
    }

    /// Sleeps until woken, then drains all coalesced flags and queued [`PitrClose`] items into the
    /// worker's persistent state. Returns `Some(shutdown)` or `None` if the lock was poisoned.
    fn wait_and_drain(
        &self,
        pending_force_base: &mut bool,
        pending_closes: &mut VecDeque<PitrClose>,
    ) -> Option<bool> {
        let mut sig = self.state.0.lock().ok()?;
        while !sig.wake && !sig.shutdown && !sig.force_base && sig.closes.is_empty() {
            sig = self.state.1.wait(sig).ok()?;
        }
        sig.wake = false;
        if sig.force_base {
            *pending_force_base = true;
            sig.force_base = false;
        }
        let moved = sig.closes.len();
        sig.in_flight_closes = sig.in_flight_closes.saturating_add(moved);
        pending_closes.extend(sig.closes.drain(..));
        Some(sig.shutdown)
    }
}

/// Cloneable status/metrics handle for a running [`VersionedShipping`] background worker.
#[derive(Clone)]
pub struct VersionedShipping {
    status: Arc<(Mutex<VersionedStatus>, Condvar)>,
    counters: Arc<CheckCounters>,
    meter: Arc<DrillMeter>,
    foreground: Arc<Foreground>,
}

impl VersionedShipping {
    fn locked(&self) -> anyhow::Result<MutexGuard<'_, VersionedStatus>> {
        self.status
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("versioned backup status lock was poisoned"))
    }

    #[must_use]
    pub fn checks(&self) -> &CheckCounters {
        &self.counters
    }

    #[must_use]
    pub fn drills(&self) -> &DrillMeter {
        &self.meter
    }

    #[must_use]
    pub fn foreground(&self) -> &Arc<Foreground> {
        &self.foreground
    }

    pub fn status(&self) -> anyhow::Result<VersionedStatus> {
        Ok(self.locked()?.clone())
    }

    /// Waits on the status condvar until `done(&status)` holds or `until` elapses.
    pub fn wait(
        &self,
        until: Instant,
        done: impl Fn(&VersionedStatus) -> bool,
    ) -> anyhow::Result<VersionedStatus> {
        let mut status = self.locked()?;
        loop {
            if done(&status) {
                return Ok(status.clone());
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                anyhow::bail!("versioned backup status did not satisfy wait condition in time");
            }
            status = self
                .status
                .1
                .wait_timeout(status, left)
                .map_err(|_| anyhow::anyhow!("versioned backup status lock was poisoned"))?
                .0;
        }
    }

    fn record(&self, change: impl FnOnce(&mut VersionedStatus)) {
        if let Ok(mut status) = self.locked() {
            change(&mut status);
        }
        self.status.1.notify_all();
    }
}

/// Owning handle controlling the event-driven background [`VersionedShipping`] and check threads.
pub struct VersionedShippingHandle {
    inbox: ShipInbox,
    shipping: VersionedShipping,
    ship_thread: Option<JoinHandle<()>>,
}

impl VersionedShippingHandle {
    /// Starts the event-driven shipping thread (and optional paced continuous check thread) for
    /// `storage`. Runs one initial shipping/base round immediately without waiting for a commit.
    pub fn start(
        storage: Arc<Storage>,
        archive: VersionedArchive,
        until: Instant,
    ) -> anyhow::Result<Self> {
        let shipper = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: archive.prefix.clone(),
                mode: archive.mode,
                dialect: archive.dialect,
                clock: archive.clock.clone(),
                memory: Arc::clone(&archive.memory),
            },
            &storage,
            archive.blobs.as_ref(),
            until,
        )?;

        let foreground = Arc::new(Foreground::default());
        let counters = Arc::new(CheckCounters::default());
        let meter = Arc::new(DrillMeter::default());
        let shipping = VersionedShipping {
            status: Arc::default(),
            counters: Arc::clone(&counters),
            meter: Arc::clone(&meter),
            foreground: Arc::clone(&foreground),
        };

        let inbox = ShipInbox::new(archive.memory_cap);
        let feed = Arc::new(CheckFeed::default());
        let check_thread = build_checker(
            &archive,
            Arc::clone(&foreground),
            Arc::clone(&counters),
            Arc::clone(&meter),
            inbox.clone(),
        )?
        .map(|checker| {
            let feed_ref = Arc::clone(&feed);
            let ship_ref = shipping.clone();
            std::thread::Builder::new()
                .name("amphora-vbackup-check".to_owned())
                .spawn(move || checker.run(&feed_ref, &ship_ref))
        })
        .transpose()?;

        let worker = ShipWorker {
            storage,
            archive,
            shipper,
            shipping: shipping.clone(),
            feed,
            pending_force_base: false,
            pending_closes: VecDeque::new(),
        };
        let worker_inbox = inbox.clone();
        let ship_thread = std::thread::Builder::new()
            .name("amphora-vbackup".to_owned())
            .spawn(move || worker.run(&worker_inbox, check_thread))?;

        Ok(Self {
            inbox,
            shipping,
            ship_thread: Some(ship_thread),
        })
    }

    #[must_use]
    pub fn shipping(&self) -> VersionedShipping {
        self.shipping.clone()
    }

    /// Wakes the shipping thread after a commit and notifies the check pacer (`T-T1.12.C8`).
    pub fn notify_commit(&self) {
        self.shipping.foreground.committed();
        self.inbox.wake();
    }

    /// Requests an immediate online base export on the next shipping round.
    pub fn request_base(&self) -> anyhow::Result<()> {
        self.inbox.request_base()
    }

    /// Enqueues a quorum-committed replicated [`PitrClose`] to be archived in order.
    pub fn record_pitr_close(&self, close: PitrClose) -> anyhow::Result<()> {
        self.inbox.enqueue_pitr_close(close)
    }

    /// Signals graceful shutdown: ships final durable redo + quiet standalone `through` marker,
    /// stops any check under way cleanly with [`Stopped`], and joins both background threads.
    pub fn shutdown(mut self) -> anyhow::Result<()> {
        self.shipping.foreground.end();
        self.inbox.signal_shutdown();
        if let Some(handle) = self.ship_thread.take() {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("versioned shipping thread panicked"))?;
        }
        Ok(())
    }
}

impl Drop for VersionedShippingHandle {
    fn drop(&mut self) {
        self.shipping.foreground.end();
        self.inbox.signal_shutdown();
        if let Some(handle) = self.ship_thread.take() {
            let _ = handle.join();
        }
    }
}

struct ShipWorker {
    storage: Arc<Storage>,
    archive: VersionedArchive,
    shipper: VersionedShipper,
    shipping: VersionedShipping,
    feed: Arc<CheckFeed>,
    pending_force_base: bool,
    pending_closes: VecDeque<PitrClose>,
}

#[derive(Default)]
struct RoundProgress {
    shipped: Shipped,
    bases: u64,
}

impl ShipWorker {
    fn run(mut self, inbox: &ShipInbox, check_thread: Option<JoinHandle<()>>) {
        let mut shutdown = false;
        while !shutdown {
            let Some(should_shutdown) =
                inbox.wait_and_drain(&mut self.pending_force_base, &mut self.pending_closes)
            else {
                break;
            };
            shutdown = should_shutdown;

            let mut progress = RoundProgress::default();
            let res = self.run_round(inbox, shutdown, &mut progress);
            match res {
                Ok(()) => {
                    self.shipping.record(|s| {
                        s.rounds = s.rounds.saturating_add(1);
                        s.shipped.segments =
                            s.shipped.segments.saturating_add(progress.shipped.segments);
                        s.shipped.bytes = s.shipped.bytes.saturating_add(progress.shipped.bytes);
                        s.bases = s.bases.saturating_add(progress.bases);
                    });
                    let latest_base = self.shipper.latest_base().map(|b| b.id);
                    self.feed
                        .round(latest_base, progress.shipped.bytes, shutdown);
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    tracing::warn!(
                        target: "amphora.backup.versioned",
                        event = "round_failed",
                        error = %msg,
                    );
                    self.shipping.record(|s| {
                        s.shipped.segments =
                            s.shipped.segments.saturating_add(progress.shipped.segments);
                        s.shipped.bytes = s.shipped.bytes.saturating_add(progress.shipped.bytes);
                        s.bases = s.bases.saturating_add(progress.bases);
                        s.failures = s.failures.saturating_add(1);
                        s.last_failure = Some(msg);
                    });
                    if shutdown {
                        self.feed
                            .round(self.shipper.latest_base().map(|b| b.id), 0, true);
                    }
                }
            }
        }

        inbox.mark_stopped();
        self.shipping.foreground.end();
        self.feed
            .round(self.shipper.latest_base().map(|b| b.id), 0, true);
        if let Some(handle) = check_thread {
            let _ = handle.join();
        }
        self.shipping.record(|s| s.ended = true);
    }

    fn run_round(
        &mut self,
        inbox: &ShipInbox,
        final_round: bool,
        progress: &mut RoundProgress,
    ) -> anyhow::Result<()> {
        let until = Instant::now()
            .checked_add(self.archive.patience)
            .unwrap_or_else(Instant::now);
        let first_ship = if final_round {
            self.shipper
                .ship_final_through(&self.storage, self.archive.blobs.as_ref(), until)?
        } else {
            self.shipper
                .ship(&self.storage, self.archive.blobs.as_ref(), until)?
        };
        progress.shipped.segments = progress
            .shipped
            .segments
            .saturating_add(first_ship.segments);
        progress.shipped.bytes = progress.shipped.bytes.saturating_add(first_ship.bytes);

        let due = self.pending_force_base
            || plan::base_due(
                self.shipper.latest_base().map(|b| b.total_bytes),
                self.shipper.redo_bytes_since_base(),
                self.shipper.needs_base(),
                None,
                RESTORE_OBJECTIVE_S,
            );
        if due {
            loop {
                match self.shipper.export_base(
                    &self.storage,
                    self.archive.blobs.as_ref(),
                    self.archive.memory_cap,
                    until,
                ) {
                    Ok(_) => {
                        self.pending_force_base = false;
                        progress.bases = progress.bases.saturating_add(1);
                        break;
                    }
                    Err(e)
                        if e.downcast_ref::<GenerationSwapped>().is_some()
                            && Instant::now() < until =>
                    {
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            if final_round {
                let extra = self.shipper.ship_final_through(
                    &self.storage,
                    self.archive.blobs.as_ref(),
                    until,
                )?;
                progress.shipped.segments =
                    progress.shipped.segments.saturating_add(extra.segments);
                progress.shipped.bytes = progress.shipped.bytes.saturating_add(extra.bytes);
            }
        }

        // Pop each quorum-committed `PitrClose` ONLY AFTER durable archive persistence so
        // transient blob failures never drop a close or allow later closes to leapfrog it.
        while let Some(&close) = self.pending_closes.front() {
            self.shipper.record_pitr_close(
                &self.storage,
                close,
                self.archive.blobs.as_ref(),
                until,
            )?;
            let _ = self.pending_closes.pop_front();
            inbox.complete_pitr_close();
        }

        Ok(())
    }
}

#[derive(Default)]
struct CheckFeed {
    state: Mutex<CheckFeedState>,
    woken: Condvar,
}

#[derive(Default)]
struct CheckFeedState {
    rounds: u64,
    latest_base: Option<u64>,
    shipped_bytes: u64,
    ended: bool,
}

impl CheckFeed {
    fn round(&self, latest_base: Option<u64>, shipped_bytes: u64, ended: bool) {
        if let Ok(mut st) = self.state.lock() {
            st.rounds = st.rounds.saturating_add(1);
            st.latest_base = latest_base;
            st.shipped_bytes = st.shipped_bytes.saturating_add(shipped_bytes);
            st.ended |= ended;
        }
        self.woken.notify_all();
    }

    fn next(&self, seen: u64) -> Option<(u64, Option<u64>, u64)> {
        let mut st = self.state.lock().ok()?;
        loop {
            if st.ended {
                return None;
            }
            if st.rounds != seen {
                let shipped = std::mem::take(&mut st.shipped_bytes);
                return Some((st.rounds, st.latest_base, shipped));
            }
            st = self.woken.wait(st).ok()?;
        }
    }
}

struct VersionedChecker {
    blobs: Arc<dyn Blobs>,
    prefix: String,
    patience: Duration,
    memory_cap: usize,
    memory: Arc<Memory>,
    scratch: PathBuf,
    source_path: Option<PathBuf>,
    source_digest: SourceDigestFn,
    counters: Arc<CheckCounters>,
    meter: Arc<DrillMeter>,
    pacer: Option<Pacer>,
    use_disk_budget: bool,
    inbox: ShipInbox,
    drills: Drills,
    random: u64,
    last_check: Option<(u64, u64)>,
    log_since_check: u64,
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn build_checker(
    archive: &VersionedArchive,
    foreground: Arc<Foreground>,
    counters: Arc<CheckCounters>,
    meter: Arc<DrillMeter>,
    inbox: ShipInbox,
) -> anyhow::Result<Option<VersionedChecker>> {
    let (scratch, use_disk_budget) = match &archive.check {
        CheckPolicy::Off => return Ok(None),
        CheckPolicy::Scratch(Some(path)) => (path.clone(), false),
        CheckPolicy::Scratch(None) => {
            let Some(ref src) = archive.source_path else {
                return Ok(None);
            };
            (suffixed(src, ".check"), false)
        }
        CheckPolicy::Continuous | CheckPolicy::Shared(_) => {
            let Some(ref src) = archive.source_path else {
                return Ok(None);
            };
            (suffixed(src, ".check"), true)
        }
    };
    let Some(ref source_digest) = archive.source_digest else {
        return Ok(None);
    };
    let mut seed = [0u8; 8];
    getrandom::fill(&mut seed).map_err(|e| anyhow::anyhow!("system entropy: {e}"))?;
    let pacer = archive
        .check
        .pace()
        .map(|policy| Pacer::new(Arc::clone(&foreground), Arc::clone(&meter), policy));
    Ok(Some(VersionedChecker {
        blobs: Arc::clone(&archive.blobs),
        prefix: archive.prefix.clone(),
        patience: archive.patience,
        memory_cap: archive.memory_cap,
        memory: Arc::clone(&archive.memory),
        scratch,
        source_path: archive.source_path.clone(),
        source_digest: Arc::clone(source_digest),
        counters,
        meter,
        pacer,
        use_disk_budget,
        inbox,
        drills: Drills::default(),
        random: u64::from_le_bytes(seed),
        last_check: None,
        log_since_check: 0,
    }))
}

impl VersionedChecker {
    fn run(mut self, feed: &CheckFeed, shipping: &VersionedShipping) {
        let mut seen = 0u64;
        while let Some((rounds, latest_base, shipped_bytes)) = feed.next(seen) {
            seen = rounds;
            self.log_since_check = self.log_since_check.saturating_add(shipped_bytes);
            let Some(newest_base) = latest_base else {
                continue;
            };
            if !check_due(self.last_check, newest_base, self.log_since_check) {
                continue;
            }
            if self.use_disk_budget
                && let Some(budget) = self.disk_budget()
                && let Err(why) = admit(&budget)
            {
                self.meter.defer(why);
                tracing::info!(
                    target: "amphora.backup.check",
                    event = "deferred",
                    reason = why.reason(),
                );
                continue;
            }
            let until = Instant::now()
                .checked_add(self.patience)
                .unwrap_or_else(Instant::now);
            let newest_sec = match super::check::newest_versioned_second(
                self.blobs.as_ref(),
                &self.prefix,
                until,
            ) {
                Ok(Some(s)) => s,
                Ok(None) => continue,
                Err(e) => {
                    let why = format!("{e:#}");
                    tracing::warn!(
                        target: "amphora.backup.versioned",
                        event = "check_failed_to_run",
                        prefix = %self.prefix,
                        error = %why,
                    );
                    shipping.record(|s| {
                        s.failures = s.failures.saturating_add(1);
                        s.last_failure = Some(why);
                    });
                    continue;
                }
            };
            if let Ok(Some(rows)) = (self.source_digest)(newest_sec) {
                let draw = next_random(&mut self.random);
                self.drills.offer(newest_sec, rows, self.memory_cap, draw);
            }
            let drill_target = if self.pacer.is_some() {
                self.drills
                    .pick(next_random(&mut self.random))
                    .map(|(s, r)| (*s, r.clone()))
            } else {
                None
            };
            let (second, cached_rows) = match drill_target {
                Some((s, rows)) => {
                    if s < newest_sec {
                        self.meter
                            .older
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    (s, Some(rows))
                }
                None => (newest_sec, None),
            };
            let _ = cleanup_restoring_versioned(&self.scratch);
            let _ = remove_versioned(&self.scratch);
            let began = Instant::now();
            let source_fn = |sec: u64| -> anyhow::Result<Option<super::super::RowDigest>> {
                if let Some(ref rows) = cached_rows
                    && sec == second
                {
                    return Ok(Some(rows.clone()));
                }
                (self.source_digest)(sec)
            };
            let req = CheckRequest {
                blobs: self.blobs.as_ref(),
                prefix: &self.prefix,
                second,
                scratch: &self.scratch,
                source: &source_fn,
                counters: &self.counters,
                memory: &self.memory,
                until,
            };
            let outcome = match self.pacer.as_mut() {
                Some(pacer) => {
                    let res = restore_and_check_versioned_within(req, pacer);
                    pacer.end_check(res.is_ok());
                    res
                }
                None => restore_and_check_versioned_within(req, &mut Unpaced),
            };
            let cost_ns = u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX);
            match outcome {
                Ok(out) => {
                    self.meter.cost(cost_ns);
                    match &out.check {
                        Check::Passed { restored, .. } => {
                            let _ = remove_versioned(&self.scratch);
                            self.last_check = Some((newest_base, restored.log_bytes));
                            self.log_since_check = 0;
                        }
                        Check::Expired { second } => {
                            let _ = remove_versioned(&self.scratch);
                            self.drills.drop_second(*second);
                        }
                        Check::SourceMoved { .. } | Check::Empty => {
                            let _ = remove_versioned(&self.scratch);
                        }
                        Check::Failed { why, .. } => {
                            // Keep failed scratch directory for inspection until next check, and
                            // request a mending base whenever the archive lacks frames/base.
                            if matches!(why, CheckFailure::Lacking { .. }) {
                                self.inbox.request_mending_base();
                            }
                        }
                    }
                    shipping.record(|s| s.last_check = Some(out.check));
                }
                Err(e) if e.downcast_ref::<Stopped>().is_some() => {
                    let _ = cleanup_restoring_versioned(&self.scratch);
                    let _ = remove_versioned(&self.scratch);
                    break;
                }
                Err(e) => {
                    let _ = cleanup_restoring_versioned(&self.scratch);
                    let _ = remove_versioned(&self.scratch);
                    let why = format!("{e:#}");
                    tracing::warn!(
                        target: "amphora.backup.versioned",
                        event = "check_failed_to_run",
                        prefix = %self.prefix,
                        error = %why,
                    );
                    shipping.record(|s| {
                        s.failures = s.failures.saturating_add(1);
                        s.last_failure = Some(why);
                    });
                }
            }
        }
    }

    fn disk_budget(&self) -> Option<DiskBudget> {
        let src = self.source_path.as_ref()?;
        let dir = versioned_dir_of(src);
        let dir_bytes = dir_size_bytes(&dir).ok()?;
        let free = free_disk_bytes(&self.scratch)?;
        Some(DiskBudget {
            free,
            restore: dir_bytes,
            log_headroom: dir_bytes,
        })
    }
}

/// Flat non-recursive walk computing the total byte size of files inside `dir` (`CLAUDE.md` §11).
fn dir_size_bytes(dir: &Path) -> std::io::Result<u64> {
    let mut stack = vec![dir.to_path_buf()];
    let mut total = 0u64;
    while let Some(cur) = stack.pop() {
        let entries = match std::fs::read_dir(&cur) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_dir() {
                stack.push(entry.path());
            } else {
                total = total.saturating_add(meta.len());
            }
        }
    }
    Ok(total)
}

fn free_disk_bytes(path: &Path) -> Option<u64> {
    let mut dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    loop {
        if let Ok(avail) = fs4::available_space(dir) {
            return Some(avail);
        }
        let Some(parent) = dir.parent() else {
            return fs4::available_space(Path::new(".")).ok();
        };
        if parent.as_os_str().is_empty() {
            return fs4::available_space(Path::new(".")).ok();
        }
        dir = parent;
    }
}
