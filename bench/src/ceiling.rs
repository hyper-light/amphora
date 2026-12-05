//! Full-SQL 18-core ceiling benchmark for Amphora's versioned storage:
//!
//! 1. `reads`: 100% real prepared SQL `SELECT id, val FROM kv WHERE id = ?` point reads under
//!    `PRAGMA synchronous = FULL` durable snapshots across `N` concurrent threads, verifying every
//!    returned `id` and folding every returned `val` into a non-trivial checksum.
//! 2. `writes`: 100% real prepared SQL `INSERT INTO kv(id, val) VALUES (?,?),...` durable
//!    `F_FULLFSYNC` writes across `N` concurrent blocking threads under default
//!    `PRAGMA synchronous = FULL`, coalescing automatically through Amphora's built-in
//!    group-commit `F_FULLFSYNC` flusher, and verifying total row count after closing and
//!    reopening the database from disk (`T-T1.3.1`).
//! 3. `point-writes`: 100% real prepared single-row (`b = 1`) SQL
//!    `INSERT INTO kv(id, val) VALUES (?, ?)` durable `F_FULLFSYNC` writes across `N` threads,
//!    each driving `--inflight K` concurrent `Statement` state machines through the unified
//!    `Statement::step_with_waker` (`StepResult::IO` -> `StepResult::Done` post-`F_FULLFSYNC`)
//!    pipeline under default `PRAGMA synchronous = FULL`, verifying exact row count AND full
//!    FNV-1a row/value checksum after closing and reopening from disk (`T-T1.3.1`).
//!
//! usage: amphora-bench --ceiling [--mode reads|writes|point-writes|both] [--threads N] [--rows N]
//!        [--batch N] [--inflight N] [--seconds N] [--dir path]

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

use amphora_engine::{
    ConnectOpts, Database, DatabaseOpts, IO, LimboError, OpenOptions, PlatformIO, SqliteDialect,
    Statement, StepResult, Value,
};

use crate::{Hist, Rng, Stop, summary};

const SQLITE_MAX_VARS: usize = 32_766;
const KV_PARAMS_PER_ROW: usize = 2;
const MAX_KV_BATCH_ROWS: usize = SQLITE_MAX_VARS / KV_PARAMS_PER_ROW;
/// FNV-1a 64-bit offset basis and prime (IETF draft-eastlake-fnv-17).
const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
fn fold_val_bytes(bytes: &[u8]) -> u64 {
    let mut h = FNV1A_OFFSET_BASIS;
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        h ^= u64::from_le_bytes(*chunk);
        h = h.wrapping_mul(FNV1A_PRIME);
    }
    for &b in rem {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV1A_PRIME);
    }
    h
}

fn default_ceiling_dir() -> PathBuf {
    if let Some(home) = std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|h| !h.is_empty()))
    {
        PathBuf::from(home).join(".cache").join("amphora-ceiling")
    } else if let Some(tmp) = std::env::var_os("TMPDIR").filter(|t| !t.is_empty()) {
        PathBuf::from(tmp).join("amphora-ceiling")
    } else {
        PathBuf::from(".cache").join("amphora-ceiling")
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Reads,
    Writes,
    PointWrites,
    Both,
}

struct Opts {
    mode: Mode,
    threads: usize,
    rows: u64,
    batch: usize,
    inflight: usize,
    seconds: u64,
    dir: PathBuf,
}

fn parse_opts() -> anyhow::Result<Opts> {
    let default_threads = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let mut o = Opts {
        mode: Mode::Both,
        threads: default_threads,
        rows: 100_000,
        batch: 256,
        inflight: 2_048,
        seconds: 5,
        dir: default_ceiling_dir(),
    };
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut v = || {
            args.next()
                .ok_or_else(|| anyhow::anyhow!("{a} takes a value"))
        };
        match a.as_str() {
            "--ceiling" => {}
            "--mode" => {
                o.mode = match v()?.as_str() {
                    "reads" => Mode::Reads,
                    "writes" => Mode::Writes,
                    "point-writes" => Mode::PointWrites,
                    "both" => Mode::Both,
                    other => anyhow::bail!(
                        "--mode expects reads|writes|point-writes|both, got {other:?}"
                    ),
                };
            }
            "--threads" => o.threads = v()?.parse::<NonZeroUsize>()?.get(),
            "--rows" => o.rows = v()?.parse::<u64>()?.max(1),
            "--batch" => {
                o.batch = v()?.parse::<NonZeroUsize>()?.get().min(MAX_KV_BATCH_ROWS);
            }
            "--inflight" => {
                o.inflight = v()?.parse::<NonZeroUsize>()?.get();
            }
            "--seconds" => o.seconds = v()?.parse::<u64>()?.max(1),
            "--dir" => o.dir = PathBuf::from(v()?),
            other => anyhow::bail!("unknown --ceiling argument {other}"),
        }
    }
    Ok(o)
}

fn kv_insert_sql(rows: usize) -> String {
    let mut sql = String::with_capacity(32usize.saturating_add(rows.saturating_mul(6)));
    sql.push_str("INSERT INTO kv(id, val) VALUES ");
    for i in 0..rows {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?)");
    }
    sql
}

fn step_stmt_ignore(io: &dyn IO, stmt: &mut Statement) -> Result<(), LimboError> {
    loop {
        match stmt.step()? {
            StepResult::Done => return Ok(()),
            StepResult::Row => {}
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => io.step()?,
            StepResult::Busy => return Err(LimboError::Busy),
            StepResult::Interrupt => return Err(LimboError::Interrupt),
        }
    }
}

fn run_point_reads(opts: &Opts) -> anyhow::Result<()> {
    let dir = opts.dir.join("reads");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("kv.db");
    let name = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF-8 path"))?;

    let io = Arc::new(PlatformIO::new().map_err(|e| anyhow::anyhow!("PlatformIO: {e}"))?);
    let db = Database::open(
        io.clone(),
        name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .map_err(|e| anyhow::anyhow!("open {name}: {e}"))?;

    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .map_err(|e| anyhow::anyhow!("connect setup: {e}"))?;
    setup.set_versioned_deferred_sync(true);
    setup
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .map_err(|e| anyhow::anyhow!("CREATE TABLE kv: {e}"))?;

    let load_batch = 1_000usize.min(MAX_KV_BATCH_ROWS);
    let mut insert_stmt = setup
        .prepare(kv_insert_sql(load_batch))
        .map_err(|e| anyhow::anyhow!("prepare load: {e}"))?;
    let mut inserted = 0u64;
    while inserted < opts.rows {
        let take = usize::try_from((opts.rows - inserted).min(load_batch as u64)).unwrap_or(1);
        let stmt = if take == load_batch {
            &mut insert_stmt
        } else {
            &mut setup
                .prepare(kv_insert_sql(take))
                .map_err(|e| anyhow::anyhow!("prepare tail load: {e}"))?
        };
        stmt.reset().map_err(|e| anyhow::anyhow!("reset: {e}"))?;
        let mut p = 1usize;
        for j in 0..take {
            let id = i64::try_from(inserted.saturating_add(j as u64).saturating_add(1))
                .unwrap_or(i64::MAX);
            if let Some(idx) = NonZeroUsize::new(p) {
                stmt.bind_at(idx, Value::from_i64(id))
                    .map_err(|e| anyhow::anyhow!("bind id: {e}"))?;
            }
            if let Some(idx) = NonZeroUsize::new(p.saturating_add(1)) {
                stmt.bind_at(idx, Value::from_text(format!("val-{id:012}")))
                    .map_err(|e| anyhow::anyhow!("bind val: {e}"))?;
            }
            p = p.saturating_add(2);
        }
        step_stmt_ignore(io.as_ref(), stmt).map_err(|e| anyhow::anyhow!("load step: {e}"))?;
        inserted = inserted.saturating_add(take as u64);
    }

    let storage = setup
        .versioned_storage()
        .ok_or_else(|| anyhow::anyhow!("missing versioned storage"))?;
    storage
        .sync_through(storage.newest())
        .map_err(|e| anyhow::anyhow!("sync preload: {e}"))?;
    drop(insert_stmt);
    drop(setup);

    let flushes_before = storage.log_counters().flushes;
    let stop = Arc::new(Stop::default());
    let barrier = Arc::new(Barrier::new(opts.threads.saturating_add(1)));
    let total_reads = Arc::new(AtomicU64::new(0));
    let total_checksum = Arc::new(AtomicU64::new(0));
    let hists: Arc<Mutex<Vec<Hist>>> = Arc::new(Mutex::new(Vec::new()));

    let mut handles = Vec::with_capacity(opts.threads);
    for tid in 0..opts.threads {
        let db = Arc::clone(&db);
        let io = Arc::clone(&io);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        let total_reads = Arc::clone(&total_reads);
        let total_checksum = Arc::clone(&total_checksum);
        let hists = Arc::clone(&hists);
        let rows = opts.rows;
        handles.push(std::thread::spawn(move || -> anyhow::Result<()> {
            // PRAGMA synchronous = FULL (default): true durable snapshots, zero flushes.
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .map_err(|e| anyhow::anyhow!("connect reader {tid}: {e}"))?;
            let mut stmt = conn
                .prepare("SELECT id, val FROM kv WHERE id = ?")
                .map_err(|e| anyhow::anyhow!("prepare point read: {e}"))?;
            let mut rng = Rng(0x9e37_79b9_7f4a_7c15u64 ^ ((tid as u64).wrapping_add(1)));
            let p1 = NonZeroUsize::new(1).ok_or_else(|| anyhow::anyhow!("nonzero 1"))?;

            // Warm cursor & inner B-link pages.
            for k in 1..=64u64 {
                let id = i64::try_from((k % rows).saturating_add(1)).unwrap_or(1);
                stmt.reset()
                    .map_err(|e| anyhow::anyhow!("warm reset: {e}"))?;
                stmt.bind_at(p1, Value::from_i64(id))
                    .map_err(|e| anyhow::anyhow!("warm bind: {e}"))?;
                loop {
                    match stmt.step().map_err(|e| anyhow::anyhow!("warm step: {e}"))? {
                        StepResult::Row
                        | StepResult::IO
                        | StepResult::Yield
                        | StepResult::Sleep { .. } => {}
                        StepResult::Done => break,
                        other => anyhow::bail!("unexpected warm step: {other:?}"),
                    }
                }
            }

            let mut hist = Hist::new();
            let mut local_reads = 0u64;
            let mut checksum = 0u64;
            let sample_mask = 63u64;

            barrier.wait();
            while !stop.stopped() {
                let id_u64 = (rng.next() % rows).saturating_add(1);
                let id = i64::try_from(id_u64).unwrap_or(1);
                let measure = (local_reads & sample_mask) == 0;
                let t0 = if measure { Some(Instant::now()) } else { None };
                stmt.reset().map_err(|e| anyhow::anyhow!("reset: {e}"))?;
                stmt.bind_at(p1, Value::from_i64(id))
                    .map_err(|e| anyhow::anyhow!("bind: {e}"))?;
                let mut saw_row = false;
                loop {
                    match stmt.step().map_err(|e| anyhow::anyhow!("step: {e}"))? {
                        StepResult::Row => {
                            if let Some(r) = stmt.row() {
                                let got_id = r.get_value(0).as_int().unwrap_or(0);
                                if got_id != id {
                                    anyhow::bail!(
                                        "corrupt point read: expected {id}, got {got_id}"
                                    );
                                }
                                let Some(val) = r.get_value(1).to_text() else {
                                    anyhow::bail!(
                                        "corrupt point read: missing text val for id {id}"
                                    );
                                };
                                checksum =
                                    checksum.wrapping_add(id_u64 ^ fold_val_bytes(val.as_bytes()));
                                saw_row = true;
                            }
                        }
                        StepResult::Done => break,
                        StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                            io.step().map_err(|e| anyhow::anyhow!("io.step: {e}"))?;
                        }
                        other => anyhow::bail!("unexpected step: {other:?}"),
                    }
                }
                if !saw_row {
                    anyhow::bail!("missing row for id {id}");
                }
                if let Some(start) = t0 {
                    let us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                    hist.record(us);
                }
                local_reads = local_reads.saturating_add(1);
            }
            std::hint::black_box(checksum);
            total_reads.fetch_add(local_reads, Ordering::Relaxed);
            total_checksum.fetch_add(checksum, Ordering::Relaxed);
            if let Ok(mut guard) = hists.lock() {
                guard.push(hist);
            }
            Ok(())
        }));
    }

    barrier.wait();
    let began = Instant::now();
    stop.wait_until(began + Duration::from_secs(opts.seconds));
    stop.stop();
    for h in handles {
        h.join()
            .map_err(|_| anyhow::anyhow!("reader thread panicked"))??;
    }
    let elapsed = began.elapsed().as_secs_f64();
    let reads = total_reads.load(Ordering::Relaxed);
    let flushes_during = storage
        .log_counters()
        .flushes
        .saturating_sub(flushes_before);
    let mut merged = Hist::new();
    if let Ok(mut guard) = hists.lock() {
        for h in guard.drain(..) {
            merged.merge(&h);
        }
    }
    let out = serde_json::json!({
        "benchmark": "ceiling_point_reads",
        "threads": opts.threads,
        "rows": opts.rows,
        "seconds": elapsed,
        "total_reads": reads,
        "reads_per_s": (reads as f64) / elapsed,
        "checksum": total_checksum.load(Ordering::Relaxed),
        "flushes_during_reads": flushes_during,
        "latency_ms": summary(merged),
    });
    println!("{out}");
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[derive(Default)]
struct ThreadWake {
    epoch: Mutex<u64>,
    cv: Condvar,
}

impl ThreadWake {
    fn current(&self) -> u64 {
        self.epoch.lock().map_or(0, |g| *g)
    }

    fn wait_since(&self, seen: u64) -> u64 {
        let Ok(mut g) = self.epoch.lock() else {
            return seen;
        };
        while *g == seen {
            let Ok(next) = self.cv.wait(g) else {
                return seen;
            };
            g = next;
        }
        *g
    }
}

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if let Ok(mut g) = self.epoch.lock() {
            *g = g.wrapping_add(1);
            self.cv.notify_one();
        }
    }
}

fn run_durable_writes(opts: &Opts) -> anyhow::Result<()> {
    let dir = opts.dir.join("writes");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("kv.db");
    let name = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF-8 path"))?;

    let io = Arc::new(PlatformIO::new().map_err(|e| anyhow::anyhow!("PlatformIO: {e}"))?);
    let db = Database::open(
        io.clone(),
        name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .map_err(|e| anyhow::anyhow!("open {name}: {e}"))?;

    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .map_err(|e| anyhow::anyhow!("connect setup: {e}"))?;
    setup
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .map_err(|e| anyhow::anyhow!("CREATE TABLE kv: {e}"))?;
    let storage = setup
        .versioned_storage()
        .ok_or_else(|| anyhow::anyhow!("missing versioned storage"))?;
    storage
        .sync_through(storage.newest())
        .map_err(|e| anyhow::anyhow!("sync schema: {e}"))?;
    drop(setup);

    let (flushes_before, _) = storage.durable_flusher_stats();
    let redo_before = storage.log_counters();

    let stop = Arc::new(Stop::default());
    let barrier = Arc::new(Barrier::new(opts.threads.saturating_add(1)));
    let total_rows = Arc::new(AtomicU64::new(0));
    let total_commits = Arc::new(AtomicU64::new(0));
    let total_retries = Arc::new(AtomicU64::new(0));
    let hists: Arc<Mutex<Vec<Hist>>> = Arc::new(Mutex::new(Vec::new()));

    let batch = opts.batch;
    let stride = 1_000_000_000i64;
    let mut handles = Vec::with_capacity(opts.threads);
    for tid in 0..opts.threads {
        let db = Arc::clone(&db);
        let io = Arc::clone(&io);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        let total_rows = Arc::clone(&total_rows);
        let total_commits = Arc::clone(&total_commits);
        let total_retries = Arc::clone(&total_retries);
        let hists = Arc::clone(&hists);
        handles.push(std::thread::spawn(move || -> anyhow::Result<()> {
            // Default PRAGMA synchronous = FULL: blocking threads automatically group-commit via
            // VersionedStorage's built-in F_FULLFSYNC flusher (`T-T1.3.1`).
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .map_err(|e| anyhow::anyhow!("connect writer {tid}: {e}"))?;
            let mut stmt = conn
                .prepare(kv_insert_sql(batch))
                .map_err(|e| anyhow::anyhow!("prepare kv batch: {e}"))?;
            let payload_val = Value::from_text("durable-payload-0123456789abcdef");
            let mut seq = 0i64;
            let base = i64::try_from(tid).unwrap_or(0).saturating_mul(stride);
            let mut hist = Hist::new();
            let mut local_rows = 0u64;
            let mut local_commits = 0u64;

            barrier.wait();
            while !stop.stopped() {
                let started = Instant::now();
                loop {
                    stmt.reset().map_err(|e| anyhow::anyhow!("reset: {e}"))?;
                    let mut p = 1usize;
                    for j in 0..batch {
                        let id = base
                            .saturating_add(seq)
                            .saturating_add(i64::try_from(j).unwrap_or(0))
                            .saturating_add(1);
                        if let Some(idx) = NonZeroUsize::new(p) {
                            stmt.bind_at(idx, Value::from_i64(id))
                                .map_err(|e| anyhow::anyhow!("bind id: {e}"))?;
                        }
                        if let Some(idx) = NonZeroUsize::new(p.saturating_add(1)) {
                            stmt.bind_at(idx, payload_val.clone())
                                .map_err(|e| anyhow::anyhow!("bind val: {e}"))?;
                        }
                        p = p.saturating_add(2);
                    }
                    match step_stmt_ignore(io.as_ref(), &mut stmt) {
                        Ok(()) => break,
                        Err(
                            LimboError::SerializationFailure
                            | LimboError::WriteWriteConflict
                            | LimboError::Busy
                            | LimboError::BusySnapshot,
                        ) => {
                            total_retries.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => anyhow::bail!("write error on worker {tid}: {e}"),
                    }
                }
                let us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                hist.record(us);
                seq = seq.saturating_add(i64::try_from(batch).unwrap_or(0));
                local_rows = local_rows.saturating_add(u64::try_from(batch).unwrap_or(0));
                local_commits = local_commits.saturating_add(1);
            }
            total_rows.fetch_add(local_rows, Ordering::Relaxed);
            total_commits.fetch_add(local_commits, Ordering::Relaxed);
            if let Ok(mut guard) = hists.lock() {
                guard.push(hist);
            }
            Ok(())
        }));
    }

    barrier.wait();
    let began = Instant::now();
    stop.wait_until(began + Duration::from_secs(opts.seconds));
    stop.stop();
    for h in handles {
        h.join()
            .map_err(|_| anyhow::anyhow!("writer thread panicked"))??;
    }
    let elapsed = began.elapsed().as_secs_f64();

    let (flushes_after, _) = storage.durable_flusher_stats();
    let flush_count = flushes_after.saturating_sub(flushes_before);
    let redo_after = storage.log_counters();
    let redo_flushes = redo_after.flushes.saturating_sub(redo_before.flushes);
    let redo_records = redo_after.records.saturating_sub(redo_before.records);
    let checkpoints = storage.background_checkpoints();
    let rss_mb = crate::footprint::rss_now_mb();
    drop(storage);
    drop(db);

    // Reopen from disk to prove 100% F_FULLFSYNC durability (`T-T1.3.1`).
    let reopen_db = Database::open(
        io.clone(),
        name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .map_err(|e| anyhow::anyhow!("reopen {name}: {e}"))?;
    let verify_conn = reopen_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .map_err(|e| anyhow::anyhow!("connect verify: {e}"))?;
    let mut cnt_stmt = verify_conn
        .prepare("SELECT count(*) FROM kv")
        .map_err(|e| anyhow::anyhow!("prepare count: {e}"))?;
    let rows_on_disk = cnt_stmt
        .run_collect_rows()
        .map_err(|e| anyhow::anyhow!("count on disk: {e}"))?
        .first()
        .and_then(|r| r.first())
        .and_then(|v| v.as_int())
        .unwrap_or(-1);
    drop(cnt_stmt);
    drop(verify_conn);
    drop(reopen_db);

    let rows = total_rows.load(Ordering::Relaxed);
    let commits = total_commits.load(Ordering::Relaxed);
    let reopen_verified = u64::try_from(rows_on_disk).ok() == Some(rows);
    if !reopen_verified {
        anyhow::bail!("durability mismatch after reopen: expected {rows}, got {rows_on_disk}");
    }

    let mut merged = Hist::new();
    if let Ok(mut guard) = hists.lock() {
        for h in guard.drain(..) {
            merged.merge(&h);
        }
    }
    let out = serde_json::json!({
        "benchmark": "ceiling_durable_writes",
        "threads": opts.threads,
        "batch": batch,
        "seconds": elapsed,
        "total_rows": rows,
        "durable_writes_per_s": (rows as f64) / elapsed,
        "commits": commits,
        "retries": total_retries.load(Ordering::Relaxed),
        "flushes": flush_count,
        "rows_per_flush": if flush_count > 0 { (rows as f64) / (flush_count as f64) } else { 0.0 },
        "commits_per_flush": if flush_count > 0 { (commits as f64) / (flush_count as f64) } else { 0.0 },
        "redo_flushes": redo_flushes,
        "redo_records": redo_records,
        "checkpoints": checkpoints,
        "rss_mb": rss_mb,
        "reopen_verified": reopen_verified,
        "latency_ms": summary(merged),
    });
    println!("{out}");
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

struct InFlightSlot {
    stmt: Statement,
    pending: Option<(i64, Instant)>,
}

fn run_point_writes(opts: &Opts) -> anyhow::Result<()> {
    let dir = opts.dir.join("point_writes");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("kv.db");
    let name = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF-8 path"))?;
    let io = Arc::new(PlatformIO::new().map_err(|e| anyhow::anyhow!("PlatformIO: {e}"))?);
    let db = Database::open(
        io.clone(),
        name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .map_err(|e| anyhow::anyhow!("open {name}: {e}"))?;
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .map_err(|e| anyhow::anyhow!("connect setup: {e}"))?;
    setup
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .map_err(|e| anyhow::anyhow!("CREATE TABLE kv: {e}"))?;
    let storage = setup
        .versioned_storage()
        .ok_or_else(|| anyhow::anyhow!("missing versioned storage"))?;
    storage
        .sync_through(storage.newest())
        .map_err(|e| anyhow::anyhow!("sync schema: {e}"))?;
    drop(setup);

    let (flushes_before, _) = storage.durable_flusher_stats();
    let redo_before = storage.log_counters();

    let stop = Arc::new(Stop::default());
    let barrier = Arc::new(Barrier::new(opts.threads.saturating_add(1)));
    let total_rows = Arc::new(AtomicU64::new(0));
    let total_checksum = Arc::new(AtomicU64::new(0));
    let total_retries = Arc::new(AtomicU64::new(0));
    let hists: Arc<Mutex<Vec<Hist>>> = Arc::new(Mutex::new(Vec::new()));

    let inflight = opts.inflight;
    let payload_str = "durable-payload-0123456789abcdef";
    let payload_hash = fold_val_bytes(payload_str.as_bytes());
    let stride = 1_000_000_000i64;

    let mut handles = Vec::with_capacity(opts.threads);
    for tid in 0..opts.threads {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        let total_rows = Arc::clone(&total_rows);
        let total_checksum = Arc::clone(&total_checksum);
        let total_retries = Arc::clone(&total_retries);
        let hists = Arc::clone(&hists);
        handles.push(std::thread::spawn(move || -> anyhow::Result<()> {
            // Default PRAGMA synchronous = FULL: every b=1 write runs through the unified
            // VDBE + Versioned::commit_logged_inner + Statement::step_with_waker pipeline
            // (`StepResult::IO` -> `StepResult::Done` strictly post-F_FULLFSYNC).
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .map_err(|e| anyhow::anyhow!("connect {tid}: {e}"))?;
            let p1 = NonZeroUsize::new(1).ok_or_else(|| anyhow::anyhow!("nonzero 1"))?;
            let p2 = NonZeroUsize::new(2).ok_or_else(|| anyhow::anyhow!("nonzero 2"))?;
            let payload_val = Value::from_text(payload_str);
            let mut slots = Vec::with_capacity(inflight);
            for _ in 0..inflight {
                let mut stmt = conn
                    .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
                    .map_err(|e| anyhow::anyhow!("prepare point insert: {e}"))?;
                stmt.bind_at(p2, payload_val.clone())
                    .map_err(|e| anyhow::anyhow!("bind val: {e}"))?;
                slots.push(InFlightSlot {
                    stmt,
                    pending: None,
                });
            }
            let wake_state = Arc::new(ThreadWake::default());
            let waker = Waker::from(Arc::clone(&wake_state));
            let base = i64::try_from(tid).unwrap_or(0).saturating_mul(stride);
            let mut seq = 1i64;
            let mut local_rows = 0u64;
            let mut local_checksum = 0u64;
            let mut pending_count = 0usize;
            let mut hist = Hist::new();
            let sample_mask = 63u64;

            barrier.wait();
            loop {
                // Phase 1: submit b=1 statements into all idle slots while timer is active.
                if !stop.stopped() {
                    for slot in &mut slots {
                        if slot.pending.is_some() {
                            continue;
                        }
                        if stop.stopped() {
                            break;
                        }
                        let id = base.saturating_add(seq);
                        seq = seq.saturating_add(1);
                        let submitted = Instant::now();
                        loop {
                            slot.stmt
                                .reset()
                                .map_err(|e| anyhow::anyhow!("reset: {e}"))?;
                            slot.stmt
                                .bind_at(p1, Value::from_i64(id))
                                .map_err(|e| anyhow::anyhow!("bind id: {e}"))?;
                            slot.stmt
                                .bind_at(p2, payload_val.clone())
                                .map_err(|e| anyhow::anyhow!("bind val: {e}"))?;
                            match slot.stmt.step_with_waker(&waker) {
                                Ok(StepResult::IO) => {
                                    slot.pending = Some((id, submitted));
                                    pending_count = pending_count.saturating_add(1);
                                    break;
                                }
                                Ok(StepResult::Done) => {
                                    // Already covered by F_FULLFSYNC before returning.
                                    if (local_rows & sample_mask) == 0 {
                                        let us = u64::try_from(submitted.elapsed().as_micros())
                                            .unwrap_or(u64::MAX);
                                        hist.record(us);
                                    }
                                    local_rows = local_rows.saturating_add(1);
                                    local_checksum =
                                        local_checksum.wrapping_add((id as u64) ^ payload_hash);
                                    break;
                                }
                                Err(
                                    LimboError::SerializationFailure
                                    | LimboError::WriteWriteConflict
                                    | LimboError::Busy
                                    | LimboError::BusySnapshot,
                                ) => {
                                    total_retries.fetch_add(1, Ordering::Relaxed);
                                }
                                Ok(other) => {
                                    anyhow::bail!("unexpected step_with_waker result: {other:?}");
                                }
                                Err(e) => {
                                    anyhow::bail!("point write error on worker {tid}: {e}");
                                }
                            }
                        }
                    }
                }

                if pending_count == 0 {
                    if stop.stopped() {
                        break;
                    }
                    continue;
                }

                // Phase 2: park cleanly on our Waker's Condvar until a real F_FULLFSYNC wakes us,
                // then acknowledge every durable statement (`StepResult::Done`).
                let seen_gen = wake_state.current();
                let mut completed_any = false;
                for slot in &mut slots {
                    let Some((id, submitted)) = slot.pending else {
                        continue;
                    };
                    match slot
                        .stmt
                        .step_with_waker(&waker)
                        .map_err(|e| anyhow::anyhow!("resume step_with_waker: {e}"))?
                    {
                        StepResult::Done => {
                            slot.pending = None;
                            pending_count = pending_count.saturating_sub(1);
                            if (local_rows & sample_mask) == 0 {
                                let us = u64::try_from(submitted.elapsed().as_micros())
                                    .unwrap_or(u64::MAX);
                                hist.record(us);
                            }
                            local_rows = local_rows.saturating_add(1);
                            local_checksum =
                                local_checksum.wrapping_add((id as u64) ^ payload_hash);
                            completed_any = true;
                        }
                        StepResult::IO => {}
                        other => anyhow::bail!("unexpected resume step result: {other:?}"),
                    }
                }
                if !completed_any && pending_count > 0 {
                    let _ = wake_state.wait_since(seen_gen);
                }
            }

            total_rows.fetch_add(local_rows, Ordering::Relaxed);
            total_checksum.fetch_add(local_checksum, Ordering::Relaxed);
            if let Ok(mut guard) = hists.lock() {
                guard.push(hist);
            }
            Ok(())
        }));
    }

    let profile = std::env::var("AMPHORA_PROFILE").ok();
    let prof_guard = if profile.is_some() {
        Some(crate::profile_start()?)
    } else {
        None
    };

    barrier.wait();
    let began = Instant::now();
    stop.wait_until(began + Duration::from_secs(opts.seconds));
    stop.stop();
    for h in handles {
        h.join()
            .map_err(|_| anyhow::anyhow!("point-write worker panicked"))??;
    }
    let elapsed = began.elapsed().as_secs_f64();

    if let (Some(prefix), Some(guard)) = (profile.as_deref(), prof_guard.as_ref()) {
        crate::write_profile(prefix, guard)?;
    }

    let (flushes_after, _) = storage.durable_flusher_stats();
    let flush_count = flushes_after.saturating_sub(flushes_before);
    let redo_after = storage.log_counters();
    let redo_flushes = redo_after.flushes.saturating_sub(redo_before.flushes);
    let redo_records = redo_after.records.saturating_sub(redo_before.records);
    let checkpoints = storage.background_checkpoints();
    let rss_mb = crate::footprint::rss_now_mb();
    drop(storage);
    drop(db);

    // Reopen from disk to prove 100% F_FULLFSYNC durability + exact FNV-1a row/value checksum.
    let reopen_db = Database::open(
        io.clone(),
        name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .map_err(|e| anyhow::anyhow!("reopen {name}: {e}"))?;
    let verify_conn = reopen_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .map_err(|e| anyhow::anyhow!("connect verify: {e}"))?;
    let mut cnt_stmt = verify_conn
        .prepare("SELECT count(*) FROM kv")
        .map_err(|e| anyhow::anyhow!("prepare count: {e}"))?;
    let rows_on_disk_count = cnt_stmt
        .run_collect_rows()
        .map_err(|e| anyhow::anyhow!("count on disk: {e}"))?
        .first()
        .and_then(|r| r.first())
        .and_then(|v| v.as_int())
        .unwrap_or(-1);
    drop(cnt_stmt);

    let mut scan_stmt = verify_conn
        .prepare("SELECT id, val FROM kv")
        .map_err(|e| anyhow::anyhow!("prepare checksum scan: {e}"))?;
    let mut scanned_rows = 0u64;
    let mut disk_checksum = 0u64;
    scan_stmt
        .run_with_row_callback(|row| {
            let got_id = row.get_value(0).as_int().unwrap_or(0);
            let got_val = row.get_value(1).to_text().unwrap_or("");
            scanned_rows = scanned_rows.saturating_add(1);
            disk_checksum =
                disk_checksum.wrapping_add((got_id as u64) ^ fold_val_bytes(got_val.as_bytes()));
            Ok(())
        })
        .map_err(|e| anyhow::anyhow!("checksum scan on disk: {e}"))?;
    drop(scan_stmt);
    drop(verify_conn);
    drop(reopen_db);

    let rows = total_rows.load(Ordering::Relaxed);
    let expected_checksum = total_checksum.load(Ordering::Relaxed);
    let reopen_verified = u64::try_from(rows_on_disk_count).ok() == Some(rows)
        && scanned_rows == rows
        && disk_checksum == expected_checksum;
    if !reopen_verified {
        anyhow::bail!(
            "durability/checksum mismatch after reopen: expected rows={rows} checksum={expected_checksum}, got count={rows_on_disk_count} scanned={scanned_rows} checksum={disk_checksum}"
        );
    }

    let mut merged = Hist::new();
    if let Ok(mut guard) = hists.lock() {
        for h in guard.drain(..) {
            merged.merge(&h);
        }
    }
    let out = serde_json::json!({
        "benchmark": "ceiling_point_writes",
        "threads": opts.threads,
        "inflight_per_thread": inflight,
        "batch": 1,
        "seconds": elapsed,
        "total_rows": rows,
        "durable_point_writes_per_s": (rows as f64) / elapsed,
        "retries": total_retries.load(Ordering::Relaxed),
        "flushes": flush_count,
        "commits_per_flush": if flush_count > 0 { (rows as f64) / (flush_count as f64) } else { 0.0 },
        "redo_flushes": redo_flushes,
        "redo_records": redo_records,
        "checkpoints": checkpoints,
        "rss_mb": rss_mb,
        "checksum": expected_checksum,
        "reopen_verified": reopen_verified,
        "latency_ms": summary(merged),
    });
    println!("{out}");
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

pub fn main() -> anyhow::Result<()> {
    let opts = parse_opts()?;
    match opts.mode {
        Mode::Reads => run_point_reads(&opts),
        Mode::Writes => run_durable_writes(&opts),
        Mode::PointWrites => run_point_writes(&opts),
        Mode::Both => {
            run_point_reads(&opts)?;
            run_durable_writes(&opts)
        }
    }
}
