//! Event-driven background shipping and paced continuous restore-and-check driver for `Versioned`
//! storage (`docs/design/backup.md`, "The database's shipping thread", "Continuous restore drills";
//! `T-T1.12.C4`–`C8`, `event-driven`, `no-picked-constants`).
//!
//! Wakes strictly on commit / `PitrClose` / shutdown events (never polling timers). An optional
//! dedicated `amphora-vbackup-check` thread receives round notifications, draws drill seconds via
//! [`Drills`], checks disk headroom via [`admit`], paces every step via [`Pacer`] / [`Foreground`],
//! and exits cleanly with [`Stopped`] on shutdown.

use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use amphora_api::blobs::Blobs;
use amphora_engine::storage::versioned::switch::Storage;

use super::super::check::{Check, CheckCounters, check_due};
use super::super::drill::{
    Budget as DiskBudget, CheckPolicy, DrillMeter, Drills, Foreground, Pacer, Stopped, Unpaced,
    admit, next_random,
};
use super::super::ship::{RESTORE_OBJECTIVE_S, Shipped};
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

/// Event sent to the event-driven background shipping thread (`event-driven`).
enum ShipEvent {
    Wake,
    PitrClose(PitrClose),
    ExportBase,
    Shutdown,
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
    events: SyncSender<ShipEvent>,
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

        // Bounded queue: commits coalesce onto `Wake`, while ordered `PitrClose` / `Shutdown`
        // signals are delivered synchronously without polling.
        let (tx, rx) = mpsc::sync_channel::<ShipEvent>(
            std::thread::available_parallelism()
                .map_or(1, std::num::NonZero::get)
                .saturating_mul(2)
                .max(4),
        );
        let _ = tx.try_send(ShipEvent::Wake);

        let feed = Arc::new(CheckFeed::default());
        let check_thread = build_checker(
            &archive,
            Arc::clone(&foreground),
            Arc::clone(&counters),
            Arc::clone(&meter),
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
        };
        let ship_thread = std::thread::Builder::new()
            .name("amphora-vbackup".to_owned())
            .spawn(move || worker.run(&rx, check_thread))?;

        Ok(Self {
            events: tx,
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
        match self.events.try_send(ShipEvent::Wake) {
            Ok(()) | Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {}
        }
    }

    /// Requests an immediate online base export on the next shipping round.
    pub fn request_base(&self) -> anyhow::Result<()> {
        self.events
            .send(ShipEvent::ExportBase)
            .map_err(|_| anyhow::anyhow!("versioned shipping thread has stopped"))
    }

    /// Enqueues a quorum-committed replicated [`PitrClose`] to be archived in order.
    pub fn record_pitr_close(&self, close: PitrClose) -> anyhow::Result<()> {
        self.events
            .send(ShipEvent::PitrClose(close))
            .map_err(|_| anyhow::anyhow!("versioned shipping thread has stopped"))
    }

    /// Signals graceful shutdown: ships final durable redo + quiet standalone `through` marker,
    /// stops any check under way cleanly with [`Stopped`], and joins both background threads.
    pub fn shutdown(mut self) -> anyhow::Result<()> {
        self.shipping.foreground.end();
        let _ = self.events.send(ShipEvent::Shutdown);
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
        let _ = self.events.try_send(ShipEvent::Shutdown);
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
}

impl ShipWorker {
    fn run(mut self, rx: &Receiver<ShipEvent>, check_thread: Option<JoinHandle<()>>) {
        let mut shutdown = false;
        while !shutdown {
            let Ok(event) = rx.recv() else {
                break;
            };
            let mut force_base = false;
            let mut closes = Vec::new();
            match event {
                ShipEvent::Wake => {}
                ShipEvent::ExportBase => force_base = true,
                ShipEvent::PitrClose(c) => closes.push(c),
                ShipEvent::Shutdown => shutdown = true,
            }
            // Coalesce immediately queued wakes without losing ordered closes or shutdown.
            while let Ok(next) = rx.try_recv() {
                match next {
                    ShipEvent::Wake => {}
                    ShipEvent::ExportBase => force_base = true,
                    ShipEvent::PitrClose(c) => closes.push(c),
                    ShipEvent::Shutdown => shutdown = true,
                }
            }

            let res = self.run_round(force_base, &closes, shutdown);
            match res {
                Ok((shipped, base_exported)) => {
                    self.shipping.record(|s| {
                        s.rounds = s.rounds.saturating_add(1);
                        s.shipped.segments = s.shipped.segments.saturating_add(shipped.segments);
                        s.shipped.bytes = s.shipped.bytes.saturating_add(shipped.bytes);
                        if base_exported {
                            s.bases = s.bases.saturating_add(1);
                        }
                    });
                    let latest_base = self.shipper.latest_base().map(|b| b.id);
                    self.feed.round(latest_base, shipped.bytes, shutdown);
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    tracing::warn!(
                        target: "amphora.backup.versioned",
                        event = "round_failed",
                        error = %msg,
                    );
                    self.shipping.record(|s| {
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
        force_base: bool,
        closes: &[PitrClose],
        final_round: bool,
    ) -> anyhow::Result<(Shipped, bool)> {
        let until = Instant::now()
            .checked_add(self.archive.patience)
            .unwrap_or_else(Instant::now);
        let mut shipped = if final_round {
            self.shipper
                .ship_final_through(&self.storage, self.archive.blobs.as_ref(), until)?
        } else {
            self.shipper
                .ship(&self.storage, self.archive.blobs.as_ref(), until)?
        };

        let mut base_exported = false;
        let due = force_base
            || plan::base_due(
                self.shipper.latest_base().map(|b| b.total_bytes),
                self.shipper.redo_bytes_since_base(),
                self.shipper.needs_base(),
                None,
                RESTORE_OBJECTIVE_S,
            );
        if due {
            let _ = self.shipper.export_base(
                &self.storage,
                self.archive.blobs.as_ref(),
                self.archive.memory_cap,
                until,
            )?;
            base_exported = true;
            if final_round {
                let extra = self.shipper.ship_final_through(
                    &self.storage,
                    self.archive.blobs.as_ref(),
                    until,
                )?;
                shipped.segments = shipped.segments.saturating_add(extra.segments);
                shipped.bytes = shipped.bytes.saturating_add(extra.bytes);
            }
        }

        for &close in closes {
            self.shipper.record_pitr_close(
                &self.storage,
                close,
                self.archive.blobs.as_ref(),
                until,
            )?;
        }

        Ok((shipped, base_exported))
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
) -> anyhow::Result<Option<VersionedChecker>> {
    let scratch = match &archive.check {
        CheckPolicy::Off => return Ok(None),
        CheckPolicy::Scratch(Some(path)) => path.clone(),
        CheckPolicy::Scratch(None) | CheckPolicy::Continuous | CheckPolicy::Shared(_) => {
            let Some(ref src) = archive.source_path else {
                return Ok(None);
            };
            suffixed(src, ".check")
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
            if let Some(budget) = self.disk_budget()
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
                Ok(None) | Err(_) => continue,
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
                        Check::Failed { .. } => {
                            // Keep failed scratch directory for inspection until next check.
                        }
                    }
                    shipping.record(|s| s.last_check = Some(out.check));
                }
                Err(e) if e.downcast_ref::<Stopped>().is_some() => {
                    let _ = cleanup_restoring_versioned(&self.scratch);
                    let _ = remove_versioned(&self.scratch);
                    break;
                }
                Err(_) => {
                    let _ = cleanup_restoring_versioned(&self.scratch);
                    let _ = remove_versioned(&self.scratch);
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
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs4::available_space(dir).ok()
}
